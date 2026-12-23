package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func TestInProcessExecutionReplaysFakesAndSkipsTimer(t *testing.T) {
	const delay = 24 * time.Hour
	type input struct{ Value string }
	type output struct {
		Value   string
		Seconds int64
	}
	flow := dw.Workflow[input, output]("fixture.resume-after-timer")
	fake := dw.Activity[input, string]("echo")
	start := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	for _, value := range []string{"first", "second"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()

			var registry worker.Registry
			var calls int
			if err := worker.RegisterActivity(&registry, fake, func(_ context.Context, args input) (string, error) {
				calls++
				return args.Value + "-fake", nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, args input) (output, error) {
				entered := ctx.Now()
				got, err := workflow.CallActivity(ctx, fake, args)
				if err != nil {
					return output{}, err
				}
				if err := workflow.Sleep(ctx, delay); err != nil {
					return output{}, err
				}
				return output{Value: got, Seconds: int64(ctx.Now().Sub(entered) / time.Second)}, nil
			}); err != nil {
				t.Fatal(err)
			}

			run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, input{Value: value}, start)
			if err != nil {
				t.Fatal(err)
			}
			want := output{Value: value + "-fake", Seconds: int64(delay / time.Second)}
			if run.Result != want || calls != 1 {
				t.Fatalf("completed with %+v and %d fake calls, want %+v and one call", run.Result, calls, want)
			}
			directory := t.TempDir()
			if err := os.WriteFile(filepath.Join(directory, "history.json"), run.History, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := worker.ReplayDirectory(t.Context(), &registry, os.DirFS(directory)); err != nil {
				t.Fatalf("replay of the in-process history directory failed: %v", err)
			}
			if calls != 1 {
				t.Fatalf("offline replay invoked the fake again, %d calls", calls)
			}
		})
	}
}

func TestInProcessExecutionStopsAWorkflowThatNeverEnds(t *testing.T) {
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, dw.Unit]("test.continuing")
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		return dw.Unit{}, workflow.ContinueAsNew(ctx, dw.Unit{})
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if err == nil || !strings.Contains(err.Error(), "didn't end within") {
		t.Fatalf("a workflow that always continues returned err=%v", err)
	}
	stoppedHistory(t, run.History, "StartAccepted", "WorkflowStarted")
	if err := worker.ReplayExport(t.Context(), &registry, run.History); err == nil || !strings.Contains(err.Error(), "complete") {
		t.Fatalf("offline replay accepted a stopped history: %v", err)
	}
}

func TestInProcessExecutionReportsAnActivityFakeError(t *testing.T) {
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, string]("test.fake-error")
	fake := dw.Activity[dw.Unit, string]("test.failing")
	failure := errors.New("fixture operation failed")
	var limit *workflow.ActivityRetryPolicy
	if err := worker.RegisterActivity(&registry, fake, func(context.Context, dw.Unit) (string, error) {
		return "", failure
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, input dw.Unit) (string, error) {
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		return workflow.CallActivityWithOptions(ctx, fake, input, workflow.ActivityOptions{RetryPolicy: limit})
	}); err != nil {
		t.Fatal(err)
	}
	_, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, failure) || !strings.Contains(err.Error(), `"test.failing": fixture operation failed. It failed 100 times in a row`) {
		t.Fatalf("a fake that always fails returned err=%v", err)
	}
	limit = &workflow.ActivityRetryPolicy{MaxAttempts: 1}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, failure) {
		t.Fatalf("failed fake returned err=%v", err)
	}
	if !strings.Contains(err.Error(), `"test.failing": fixture operation failed`) {
		t.Fatalf("the error doesn't name the failed fake: %v", err)
	}
	if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
		t.Fatal(err)
	}
}

// The options of an activity are what a tested workflow is most likely to set,
// and a workflow's handling of a failure is what a test is most likely about.
func TestInProcessExecutionRetriesAndHandlesActivityFailures(t *testing.T) {
	options := workflow.ActivityOptions{
		TaskQueue:           "payments",
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &workflow.ActivityRetryPolicy{
			MaxAttempts: 3, Backoff: []time.Duration{time.Second, time.Minute},
			NonRetryableErrorTypes: []string{"CardRefused"},
		},
	}
	charge := dw.Activity[dw.Unit, string]("test.charge")
	type outcome struct {
		Result  string
		Failure string
		Details string
		Waited  int64
	}
	flow := dw.Workflow[dw.Unit, outcome]("test.handles-failure")
	for _, test := range []struct {
		name  string
		local bool
		fails []error
		calls int
		want  outcome
	}{
		{"succeeds at the third attempt", false, []error{errors.New("busy"), errors.New("busy")}, 3, outcome{Result: "charged at 3", Waited: 61}},
		{"attempts used up", false, []error{errors.New("a"), errors.New("b"), errors.New("c")}, 3, outcome{Failure: "GoActivityFailure: c", Waited: 61}},
		{"type that isn't retried", false, []error{&dw.ApplicationError{Type: "CardRefused", Message: "no funds", Details: "code 51"}}, 1, outcome{Failure: "CardRefused: no funds", Details: "code 51"}},
		{"error that isn't retried", false, []error{&dw.ApplicationError{Type: "Closed", Message: "closed", NonRetryable: true}}, 1, outcome{Failure: "Closed: closed"}},
		{"local, second attempt", true, []error{errors.New("busy")}, 2, outcome{Result: "charged at 2"}},
		{"local, type that isn't retried", true, []error{&dw.ApplicationError{Type: "CardRefused", Message: "no funds", Details: "code 51"}}, 1, outcome{Failure: "CardRefused: no funds", Details: "code 51"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var registry worker.Registry
			calls := 0
			if err := worker.RegisterActivity(&registry, charge, func(ctx context.Context, _ dw.Unit) (string, error) {
				calls++
				if calls <= len(test.fails) {
					return "", test.fails[calls-1]
				}
				info, _ := worker.ActivityInfoFromContext(ctx)
				return "charged at " + strconv.Itoa(info.AttemptNumber), nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (outcome, error) {
				begin := ctx.Now()
				var result string
				var err error
				if test.local {
					result, err = workflow.CallLocalActivityWithOptions(ctx, charge, dw.Unit{}, workflow.LocalActivityOptions{RetryPolicy: options.RetryPolicy})
				} else {
					result, err = workflow.CallActivityWithOptions(ctx, charge, dw.Unit{}, options)
				}
				got := outcome{Result: result, Waited: int64(ctx.Now().Sub(begin) / time.Second)}
				var failed *dw.ActivityError
				if errors.As(err, &failed) {
					got.Failure = failed.Cause.Type + ": " + failed.Cause.Message
					got.Details, _ = failed.Cause.Details.(string)
					err = nil
				}
				return got, err
			}); err != nil {
				t.Fatal(err)
			}
			run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, dw.Unit{}, time.Unix(0, 0))
			if err != nil {
				t.Fatal(err)
			}
			if run.Result != test.want || calls != test.calls {
				t.Fatalf("got %+v after %d calls, want %+v after %d", run.Result, calls, test.want, test.calls)
			}
			if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
				t.Fatal(err)
			}
			if calls != test.calls {
				t.Fatal("the replay ran the fake again")
			}
		})
	}
}

func TestInProcessExecutionRecordsSideEffectsAndMetadata(t *testing.T) {
	var registry worker.Registry
	flow := dw.Workflow[dw.Unit, int]("test.records")
	runs := 0
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (int, error) {
		number, err := workflow.SideEffect(ctx, func() (int, error) { runs++; return runs, nil })
		if err != nil {
			return 0, err
		}
		if err := workflow.UpsertMemo(ctx, map[string]any{"stage": "paid"}); err != nil {
			return 0, err
		}
		if err := workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeKeyword("stage", "paid")); err != nil {
			return 0, err
		}
		return number, workflow.Sleep(ctx, time.Hour)
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, dw.Unit{}, time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if run.Result != 1 || runs != 1 {
		t.Fatalf("side effect ran %d times and returned %d", runs, run.Result)
	}
	if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
		t.Fatal(err)
	}
}

func TestInProcessExecutionCanceledBeforeStart(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	stop()
	var registry worker.Registry
	ref := dw.Workflow[dw.Unit, dw.Unit]("test.canceled-before-start")
	if err := worker.RegisterWorkflow(&registry, ref, func(workflow.Context, dw.Unit) (dw.Unit, error) {
		t.Error("workflow started with a canceled context")
		return dw.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(ctx, &registry, ref, dw.Unit{}, time.Unix(0, 0))
	if err != context.Canceled || run.History != nil {
		t.Fatalf("pre-start cancellation returned history=%v, err=%v", run.History != nil, err)
	}
}

type stoppedBundle struct {
	Complete bool `json:"history_complete"`
	Workflow struct {
		Status string     `json:"status"`
		Closed *time.Time `json:"closed_at"`
		Last   int        `json:"last_history_sequence"`
	} `json:"workflow"`
	Events []struct {
		Kind string `json:"type"`
	} `json:"history_events"`
	Activities []struct {
		Status   string          `json:"status"`
		Result   json.RawMessage `json:"result"`
		Attempts []struct {
			Status string `json:"status"`
		} `json:"attempts"`
	} `json:"activities"`
}

func stoppedHistory(t *testing.T, history []byte, kinds ...string) stoppedBundle {
	t.Helper()
	var bundle stoppedBundle
	if err := json.Unmarshal(history, &bundle); err != nil {
		t.Fatal(err)
	}
	var actual []string
	for _, event := range bundle.Events {
		actual = append(actual, event.Kind)
	}
	if bundle.Complete || bundle.Workflow.Closed != nil || bundle.Workflow.Status != "running" ||
		bundle.Workflow.Last != len(kinds) || !slices.Equal(actual, kinds) {
		t.Fatalf("invalid stopped history: complete=%v workflow=%+v events=%v", bundle.Complete, bundle.Workflow, actual)
	}
	return bundle
}

func TestInProcessExecutionExportsClassifiedWorkflowFailure(t *testing.T) {
	ref := dw.Workflow[dw.Unit, string]("test.classified-failure")
	classified := &dw.ApplicationError{
		Type: "fixture.declined", Message: "declined", Details: map[string]int64{"balance": 7},
	}
	outcome := &dw.ApplicationError{
		Type: "fixture.wrapper", Message: "wrapped", NonRetryable: true, Cause: classified,
	}
	register := func(result error, wait bool) *worker.Registry {
		t.Helper()
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			if wait {
				if err := workflow.Sleep(ctx, 2*time.Hour); err != nil {
					return "", err
				}
			}
			return "", result
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	registry := register(outcome, true)
	run, err := worker.RunWorkflowInProcess(t.Context(), registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, outcome) || run.Result != "" || len(run.History) == 0 {
		t.Fatalf("failed workflow returned result=%q history=%d bytes err=%v", run.Result, len(run.History), err)
	}
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "failed.json"), run.History, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayDirectory(t.Context(), registry, os.DirFS(directory)); err != nil {
		t.Fatal(err)
	}
	trackedRegistry := register(outcome, false)
	tracked, err := worker.RunWorkflowInProcess(t.Context(), trackedRegistry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, outcome) {
		t.Fatalf("expected the classified failure, got %v", err)
	}
	var bundle map[string]any
	if err := json.Unmarshal(tracked.History, &bundle); err != nil {
		t.Fatal(err)
	}
	bundle["schema_version"] = 3
	bundle["workflow_task_turns"] = []map[string]int{{
		"turn_sequence": 1, "history_start_sequence": 2, "history_end_sequence": 3,
	}}
	bundle["workflow_task_turn_inputs"] = []any{}
	data, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(t.Context(), trackedRegistry, data); err != nil {
		t.Fatalf("replay tracked terminal failure: %v", err)
	}
	for _, control := range []struct {
		name string
		err  error
		wait bool
	}{
		{"changed retry decision", classified, true},
		{"changed details", &dw.ApplicationError{Type: classified.Type, Message: classified.Message, NonRetryable: true, Details: map[string]int64{"balance": 8}}, true},
		{"different terminal outcome", nil, true},
		{"unconsumed timer", outcome, false},
	} {
		t.Run(control.name, func(t *testing.T) {
			if err := worker.ReplayExport(t.Context(), register(control.err, control.wait), run.History); err == nil {
				t.Fatal("replay accepted a different failure path")
			}
		})
	}
}

func TestInProcessExecutionExportsUnclassifiedWorkflowFailure(t *testing.T) {
	ref := dw.Workflow[dw.Unit, string]("test.unclassified-failure")
	register := func(result error) *worker.Registry {
		t.Helper()
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			if err := workflow.Sleep(ctx, time.Hour); err != nil {
				return "", err
			}
			return "", result
		}); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	returned := errors.New("fixture inventory unavailable")
	registry := register(returned)
	run, err := worker.RunWorkflowInProcess(t.Context(), registry, ref, dw.Unit{}, time.Unix(0, 0))
	if !errors.Is(err, returned) || len(run.History) == 0 {
		t.Fatalf("failed workflow returned history=%d bytes err=%v", len(run.History), err)
	}
	var bundle struct {
		Workflow struct {
			Status string `json:"status"`
		} `json:"workflow"`
		Events []struct {
			Type    string `json:"type"`
			Payload struct {
				ExceptionType string `json:"exception_type"`
				Message       string `json:"message"`
				NonRetryable  *bool  `json:"non_retryable"`
			} `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(run.History, &bundle); err != nil {
		t.Fatal(err)
	}
	terminal := bundle.Events[len(bundle.Events)-1]
	if bundle.Workflow.Status != "failed" || terminal.Type != "WorkflowFailed" ||
		terminal.Payload.ExceptionType != "GoWorkflowFailure" || terminal.Payload.Message != returned.Error() ||
		terminal.Payload.NonRetryable == nil || *terminal.Payload.NonRetryable {
		t.Fatalf("unexpected failed run: %s %+v", bundle.Workflow.Status, terminal)
	}
	if err := worker.ReplayExport(t.Context(), registry, run.History); err != nil {
		t.Fatalf("replay unclassified failure: %v", err)
	}
	for _, control := range []struct {
		name string
		err  error
	}{
		{"changed text", errors.New("fixture inventory moved")},
		{"classified instead", &dw.ApplicationError{Type: "GoWorkflowFailure", Message: returned.Error(), NonRetryable: true}},
		{"completed instead", nil},
	} {
		t.Run(control.name, func(t *testing.T) {
			if err := worker.ReplayExport(t.Context(), register(control.err), run.History); err == nil {
				t.Fatal("replay accepted a different failure")
			}
		})
	}
}

// A local activity runs its fake inline once, and the history records it
// as Native does, so it replays without running the fake again (sdk-go#290).
func TestInProcessExecutionRunsLocalActivities(t *testing.T) {
	type input struct{ Value string }
	flow := dw.Workflow[input, string]("fixture.in-process-local")
	fake := dw.Activity[input, string]("echo")
	var registry worker.Registry
	calls := 0
	if err := worker.RegisterActivity(&registry, fake, func(_ context.Context, args input) (string, error) {
		calls++
		return args.Value + "-fake", nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, args input) (string, error) {
		first, err := workflow.CallLocalActivity(ctx, fake, input{Value: args.Value + "-1"})
		if err != nil {
			return "", err
		}
		second, err := workflow.CallLocalActivity(ctx, fake, input{Value: args.Value + "-2"})
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		remote, err := workflow.CallActivity(ctx, fake, input{Value: args.Value + "-3"})
		if err != nil {
			return "", err
		}
		third, err := workflow.CallLocalActivity(ctx, fake, input{Value: args.Value + "-4"})
		return strings.Join([]string{first, second, remote, third}, ","), err
	}); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(t.Context(), &registry, flow, input{Value: "x"}, time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if want := "x-1-fake,x-2-fake,x-3-fake,x-4-fake"; run.Result != want || calls != 4 {
		t.Fatalf("completed with %q and %d fake calls, want %q and four", run.Result, calls, want)
	}
	if !strings.Contains(string(run.History), `"execution_mode":"local"`) {
		t.Fatal("history does not mark the local activities")
	}
	if err := worker.ReplayExport(t.Context(), &registry, run.History); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if calls != 4 {
		t.Fatalf("offline replay invoked the fake again, %d calls", calls)
	}

	options := dw.Workflow[input, string]("fixture.in-process-local-options")
	if err := worker.RegisterWorkflow(&registry, options, func(ctx workflow.Context, args input) (string, error) {
		return workflow.CallLocalActivityWithOptions(ctx, fake, args, workflow.LocalActivityOptions{
			StartToCloseTimeout: time.Minute,
			RetryPolicy:         &workflow.ActivityRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Second}},
		})
	}); err != nil {
		t.Fatal(err)
	}
	optioned, err := worker.RunWorkflowInProcess(t.Context(), &registry, options, input{Value: "y"}, time.Unix(0, 0))
	if err != nil || optioned.Result != "y-fake" {
		t.Fatalf("local activity with options = %q, %v", optioned.Result, err)
	}
	if err := worker.ReplayExport(t.Context(), &registry, optioned.History); err != nil {
		t.Fatalf("replay with options: %v", err)
	}
}
