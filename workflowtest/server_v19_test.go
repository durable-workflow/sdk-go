package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type identityInput struct {
	Hop int `json:"hop"`
}

type identityReport struct {
	WorkflowID         string `json:"workflow_id"`
	RunID              string `json:"run_id"`
	ActivityWorkflowID string `json:"activity_workflow_id"`
	ActivityRunID      string `json:"activity_run_id"`
}

// Workflow code, a query and an activity read the run's identity on the
// pinned dev server, and a continue-as-new successor reads its own run ID
// with the same workflow ID. Both runs' exports replay offline (SDK v1.19.0,
// sdk-go#447).
func TestPublishedDevServerExposesTheWorkflowIdentity(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-identity"
	flow := dw.Workflow[identityInput, identityReport](queue)
	report := dw.Activity[dw.Unit, identityReport](queue + ".report")
	query := dw.Query[dw.Unit, identityReport](queue + ".identity")
	finish := dw.Signal[dw.Unit](queue + ".finish")
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, report, func(ctx context.Context, _ dw.Unit) (identityReport, error) {
		info, ok := worker.ActivityInfoFromContext(ctx)
		if !ok {
			return identityReport{}, errors.New("activity info is missing")
		}
		return identityReport{ActivityWorkflowID: info.WorkflowID, ActivityRunID: info.RunID}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in identityInput) (identityReport, error) {
		seen, err := workflow.CallActivityWithOptions(ctx, report, dw.Unit{}, oneAttempt)
		if err != nil {
			return identityReport{}, err
		}
		if seen.ActivityWorkflowID != ctx.WorkflowID() || seen.ActivityRunID != ctx.RunID() {
			return identityReport{}, errors.New("the activity saw another identity")
		}
		if in.Hop == 0 {
			return identityReport{}, workflow.ContinueAsNew(ctx, identityInput{Hop: 1})
		}
		if _, err := workflow.AwaitSignal(ctx, finish); err != nil {
			return identityReport{}, err
		}
		seen.WorkflowID, seen.RunID = ctx.WorkflowID(), ctx.RunID()
		return seen, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, finish, func(workflow.Context, dw.Unit) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterQuery(&registry, flow, query, func(ctx workflow.ReadOnlyContext, _ dw.Unit) (identityReport, error) {
		return identityReport{WorkflowID: ctx.WorkflowID(), RunID: ctx.RunID()}, nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)

	first, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "identity-1", TaskQueue: queue}, identityInput{})
	if err != nil {
		t.Fatal(err)
	}
	var successor *client.Handle[identityReport]
	for successor == nil {
		current, err := client.SelectWorkflow[identityReport](ctx, sdk, first.WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		if current.RunID != first.RunID {
			if description, err := current.Describe(ctx); err == nil && description.Status == dw.RunStatusWaiting {
				successor = current
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("the successor run did not reach its signal wait")
		case <-time.After(100 * time.Millisecond):
		}
	}
	answer, err := client.Query(ctx, successor, query, dw.Unit{})
	if err != nil || answer.WorkflowID != "identity-1" || answer.RunID != successor.RunID {
		t.Fatalf("query = %+v, %v; want identity-1 and run %s", answer, err, successor.RunID)
	}
	if err := client.Signal(ctx, successor, finish, dw.Unit{}); err != nil {
		t.Fatal(err)
	}
	result, err := successor.Result(ctx)
	want := identityReport{WorkflowID: "identity-1", RunID: successor.RunID, ActivityWorkflowID: "identity-1", ActivityRunID: successor.RunID}
	if err != nil || result != want {
		t.Fatalf("result = %+v, %v; want %+v", result, err, want)
	}
	if successor.RunID == first.RunID {
		t.Fatal("the successor reused the first run ID")
	}
	exports := map[string][]byte{}
	for name, handle := range map[string]*client.Handle[identityReport]{"first": first, "successor": successor} {
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		exports[name] = export
	}
	if historyEvents(t, exports["first"], "WorkflowContinuedAsNew") == nil {
		t.Fatal("the first run did not continue as new")
	}
	if err := worker.ReplayExport(ctx, &registry, exports["successor"]); err != nil {
		t.Fatalf("replay the successor: %v", err)
	}
}

// describeRun reads a run's description as the Server sends it.
func describeRun(ctx context.Context, t *testing.T, server *DevServer, workflowID, runID string) map[string]json.RawMessage {
	t.Helper()
	response := controlRequest(ctx, t, server, http.MethodGet, "/api/workflows/"+workflowID+"/runs/"+runID, nil)
	defer response.Body.Close()
	var description map[string]json.RawMessage
	if response.StatusCode != http.StatusOK {
		t.Fatalf("describe %s: HTTP %d", runID, response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&description); err != nil {
		t.Fatal(err)
	}
	return description
}

func requireRefusal(t *testing.T, err error, status int, code string) {
	t.Helper()
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.StatusCode != status || refusal.Code != code {
		t.Fatalf("error = %v, want HTTP %d %s", err, status, code)
	}
}

// The start options reach the pinned dev server with its start API's
// fields, and its refusals keep their reasons (SDK v1.19.0, sdk-go#448).
func TestPublishedDevServerAppliesTheStartOptions(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-start-options"
	flow := dw.Workflow[dw.Unit, string](queue)
	release := dw.Signal[dw.Unit](queue + ".release")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		_, err := workflow.AwaitSignal(ctx, release)
		return "released", err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, release, func(workflow.Context, dw.Unit) error { return nil }); err != nil {
		t.Fatal(err)
	}
	// The inbox counts the notes it receives and closes after three.
	inbox := dw.Workflow[dw.Unit, int](queue + ".inbox")
	note := dw.Signal[dw.Unit](queue + ".note")
	type notesKey struct{}
	if err := worker.RegisterWorkflow(&registry, inbox, func(ctx workflow.Context, _ dw.Unit) (int, error) {
		notes := new(int)
		ctx = workflow.WithValue(ctx, notesKey{}, notes)
		_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "notes", Revision: "v1"}, func() bool { return *notes >= 3 })
		return *notes, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, inbox, note, func(ctx workflow.Context, _ dw.Unit) error {
		*ctx.Value(notesKey{}).(*int)++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runWorker(t, server, &registry, queue)

	options := client.StartOptions{
		WorkflowID: "start-options-1", TaskQueue: queue, DuplicatePolicy: client.DuplicatePolicyFail,
		ExecutionTimeout: time.Hour, RunTimeout: 30 * time.Minute,
		Memo:             map[string]any{"customer": "acme", "lines": []any{"a", "b"}},
		SearchAttributes: map[string]any{"Region": "eu", "OrderCount": 3},
	}
	started, err := client.Start(ctx, sdk, flow, options, dw.Unit{})
	if err != nil || started.StartOutcome != client.StartOutcomeStartedNew {
		t.Fatalf("start = %+v, %v", started, err)
	}
	description := describeRun(ctx, t, server, started.WorkflowID, started.RunID)
	for field, want := range map[string]string{
		"memo":              `{"customer":"acme","lines":["a","b"]}`,
		"search_attributes": `{"OrderCount":3,"Region":"eu"}`,
	} {
		var got, expected any
		if json.Unmarshal(description[field], &got) != nil || json.Unmarshal([]byte(want), &expected) != nil ||
			!jsonEqual(got, expected) {
			t.Errorf("described %s = %s, want %s", field, description[field], want)
		}
	}
	for _, field := range []string{"execution_deadline_at", "run_deadline_at"} {
		var deadline time.Time
		if err := json.Unmarshal(description[field], &deadline); err != nil || deadline.IsZero() {
			t.Errorf("described %s = %s", field, description[field])
		}
	}

	_, err = client.Start(ctx, sdk, flow, options, dw.Unit{})
	requireRefusal(t, err, http.StatusConflict, "instance_already_started")
	options.DuplicatePolicy = ""
	_, err = client.Start(ctx, sdk, flow, options, dw.Unit{})
	requireRefusal(t, err, http.StatusConflict, "instance_already_started")
	options.DuplicatePolicy = client.DuplicatePolicyUseExisting
	joined, err := client.Start(ctx, sdk, flow, options, dw.Unit{})
	if err != nil || joined.RunID != started.RunID || joined.StartOutcome != client.StartOutcomeReturnedExistingActive {
		t.Fatalf("use-existing = %+v, %v; want run %s returned", joined, err, started.RunID)
	}
	if err := client.Signal(ctx, joined, release, dw.Unit{}); err != nil {
		t.Fatal(err)
	}
	if result, err := started.Result(ctx); err != nil || result != "released" {
		t.Fatalf("result = %q, %v", result, err)
	}
	// A closed run is refused under either policy. The refusals and the
	// returned start are recorded on the run, and its history replays.
	_, err = client.Start(ctx, sdk, flow, options, dw.Unit{})
	requireRefusal(t, err, http.StatusConflict, "instance_already_started")
	export, err := server.ExportHistory(ctx, started.WorkflowID, started.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if rejected := historyEvents(t, export, "StartRejected"); len(rejected) != 3 {
		t.Fatalf("history holds %d StartRejected events, want 3", len(rejected))
	}
	if err := worker.ReplayExport(ctx, &registry, export); err != nil {
		t.Fatalf("replay the run that refused duplicate starts: %v", err)
	}

	for name, timeouts := range map[string]client.StartOptions{
		"run":       {RunTimeout: 2 * time.Second},
		"execution": {ExecutionTimeout: 2 * time.Second},
	} {
		timeouts.WorkflowID, timeouts.TaskQueue = "start-options-timeout-"+name, queue
		handle, err := client.Start(ctx, sdk, flow, timeouts, dw.Unit{})
		if err != nil {
			t.Fatal(err)
		}
		_, err = handle.Result(ctx)
		requireRefusal(t, err, 0, "failed")
		closed, err := handle.Describe(ctx)
		if err != nil || closed.ClosedReason != "timed_out" {
			t.Fatalf("%s timeout closed the run with %+v, %v", name, closed, err)
		}
	}

	for name, refused := range map[string]struct {
		options client.StartOptions
		code    string
	}{
		"integer memo key":     {client.StartOptions{Memo: map[string]any{"1": "x"}}, "workflow_memo_validation_failed"},
		"long memo key":        {client.StartOptions{Memo: map[string]any{strings.Repeat("a", 65): "x"}}, "workflow_memo_validation_failed"},
		"search attribute key": {client.StartOptions{SearchAttributes: map[string]any{"1region": "eu"}}, "validation_failed"},
		"search attribute map": {client.StartOptions{SearchAttributes: map[string]any{"Region": map[string]any{"a": 1}}}, "validation_failed"},
	} {
		refused.options.WorkflowID, refused.options.TaskQueue = "start-options-refused", queue
		_, err := client.Start(ctx, sdk, flow, refused.options, dw.Unit{})
		requireRefusal(t, err, http.StatusUnprocessableEntity, refused.code)
		t.Logf("%s: %v", name, err)
	}

	// Signal-with-start records the options on the run it starts.
	swsOptions := client.SignalWithStartOptions{StartOptions: client.StartOptions{
		WorkflowID: "start-options-sws", TaskQueue: queue, RunTimeout: time.Hour,
		Memo: map[string]any{"source": "inbox"}, SearchAttributes: map[string]any{"Region": "us"},
	}}
	signalled, receipt, err := client.SignalWithStart(ctx, sdk, inbox, swsOptions, dw.Unit{}, note, dw.Unit{})
	if err != nil || receipt.StartOutcome != client.StartOutcomeStartedNew || signalled.StartOutcome != client.StartOutcomeStartedNew {
		t.Fatalf("signal-with-start = %+v, %+v, %v", signalled, receipt, err)
	}
	description = describeRun(ctx, t, server, signalled.WorkflowID, signalled.RunID)
	var deadline time.Time
	if string(description["memo"]) != `{"source":"inbox"}` || string(description["search_attributes"]) != `{"Region":"us"}` ||
		json.Unmarshal(description["run_deadline_at"], &deadline) != nil || deadline.IsZero() {
		t.Fatalf("signal-with-start run memo %s, search attributes %s, run deadline %s",
			description["memo"], description["search_attributes"], description["run_deadline_at"])
	}
	// The run is open: the default policy signals it, and fail refuses.
	swsOptions.Memo = map[string]any{"source": "ignored"}
	reused, reuse, err := client.SignalWithStart(ctx, sdk, inbox, swsOptions, dw.Unit{}, note, dw.Unit{})
	if err != nil || reused.RunID != signalled.RunID || reuse.StartOutcome != client.StartOutcomeReturnedExistingActive ||
		reused.StartOutcome != client.StartOutcomeReturnedExistingActive {
		t.Fatalf("signal-with-start reuse = %+v, %+v, %v", reused, reuse, err)
	}
	swsOptions.DuplicatePolicy = client.DuplicatePolicyFail
	_, _, err = client.SignalWithStart(ctx, sdk, inbox, swsOptions, dw.Unit{}, note, dw.Unit{})
	requireRefusal(t, err, http.StatusConflict, "instance_already_started")
	if string(describeRun(ctx, t, server, signalled.WorkflowID, signalled.RunID)["memo"]) != `{"source":"inbox"}` {
		t.Fatal("a reused run's memo changed")
	}
	if err := client.Signal(ctx, signalled, note, dw.Unit{}); err != nil {
		t.Fatal(err)
	}
	if result, err := signalled.Result(ctx); err != nil || result != 3 {
		t.Fatalf("signal-with-start result = %d, %v", result, err)
	}
}

func jsonEqual(a, b any) bool {
	left, err := json.Marshal(a)
	if err != nil {
		return false
	}
	right, err := json.Marshal(b)
	return err == nil && string(left) == string(right)
}
