package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker/internal/failure"
	"go.durable-workflow.com/sdk/workflow"
)

const causeDescriptor = `{"version":1,"max_causes":8,"max_encoded_bytes":16384,"max_type_bytes":128,"max_message_bytes":2048}`

// causeFixtureFailure is the shared two-cause failure: the reported type,
// message and Avro details 7 with the fixture's ordered causes below it.
func causeFixtureFailure(nonRetryable bool) error {
	return &dw.ApplicationError{
		Type: "ledger.limit_exceeded", Message: "The ledger limit was exceeded",
		NonRetryable: nonRetryable, Details: int64(7),
		Cause: &dw.FailureCause{
			Type: portableReplayCauses[0].Type, Message: portableReplayCauses[0].Message,
			Cause: &dw.FailureCause{Type: portableReplayCauses[1].Type, Message: portableReplayCauses[1].Message},
		},
	}
}

// failReports runs one activity that fails with failed and returns each
// fail request body. replies answers the reports in order; a report past
// the replies is recorded.
func failReports(t *testing.T, bounds failure.Bounds, failed error, replies ...func(http.ResponseWriter)) ([]map[string]any, error) {
	t.Helper()
	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/fail":
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil || hasDuplicateMember(raw) {
				t.Errorf("invalid or repeated-member fail report %s: %v", raw, err)
			}
			mu.Lock()
			bodies = append(bodies, body)
			count := len(bodies)
			mu.Unlock()
			if count <= len(replies) {
				replies[count-1](w)
				return
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	handler := bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) { return "", failed })
	registration := activityTestRegistration(t, server, handler)
	registration.failureCauses = bounds
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	worked, err := registration.RunOneActivity(ctx)
	if !worked {
		t.Fatal("no activity ran")
	}
	mu.Lock()
	defer mu.Unlock()
	return bodies, err
}

func hasDuplicateMember(raw []byte) bool {
	_, err := decodeHistoryJSON(raw)
	return err != nil
}

func refuse(status int, body string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func reportedCauses(body map[string]any) (any, bool) {
	causes, ok := body["failure"].(map[string]any)["causes"]
	return causes, ok
}

func fixtureCauseList() []any {
	return []any{
		map[string]any{"type": portableReplayCauses[0].Type, "message": portableReplayCauses[0].Message},
		map[string]any{"type": portableReplayCauses[1].Type, "message": portableReplayCauses[1].Message},
	}
}

func TestActivityFailureSendsTheAdvertisedCauseList(t *testing.T) {
	v1 := failure.ParseBounds(json.RawMessage(causeDescriptor))
	bodies, err := failReports(t, v1, causeFixtureFailure(false))
	if err != nil || len(bodies) != 1 {
		t.Fatalf("reports=%d err=%v", len(bodies), err)
	}
	report := bodies[0]["failure"].(map[string]any)
	if causes, _ := reportedCauses(bodies[0]); !reflect.DeepEqual(causes, fixtureCauseList()) {
		t.Fatalf("reported causes %#v", causes)
	}
	details, _ := report["details"].(map[string]any)
	if report["type"] != "ledger.limit_exceeded" || report["message"] != "The ledger limit was exceeded" ||
		report["non_retryable"] != false || details["blob"] != "wwHioz3/VYAiNwQO" {
		t.Fatalf("causes changed the reported failure: %#v", report)
	}

	for name, test := range map[string]struct {
		bounds failure.Bounds
		failed error
	}{
		"no descriptor":       {failed: causeFixtureFailure(true)},
		"unclassified error":  {bounds: v1, failed: fmt.Errorf("wrapped: %w", &dw.FailureCause{Type: "t", Message: "m"})},
		"invalid application": {bounds: v1, failed: &dw.ApplicationError{Message: "m", Cause: &dw.FailureCause{Type: "t", Message: "m"}}},
		"blank first cause":   {bounds: v1, failed: &dw.ApplicationError{Type: "t", Message: "m", Cause: &dw.FailureCause{Type: " ", Message: "m"}}},
	} {
		bodies, err := failReports(t, test.bounds, test.failed)
		if err != nil || len(bodies) != 1 {
			t.Fatalf("%s: reports=%d err=%v", name, len(bodies), err)
		}
		if causes, ok := reportedCauses(bodies[0]); ok {
			t.Errorf("%s: sent causes %#v", name, causes)
		}
	}
}

func TestCauseRefusalsResendTheSameFailureWithoutTheList(t *testing.T) {
	v1 := failure.ParseBounds(json.RawMessage(causeDescriptor))
	for name, refusal := range map[string]func(http.ResponseWriter){
		"reader unavailable": refuse(http.StatusConflict, `{"reason":"activity_failure_causes_reader_unavailable","recorded":false}`),
		"invalid list": refuse(http.StatusUnprocessableEntity,
			`{"reason":"invalid_activity_failure_causes","rule":"blank","path":"failure.causes.0.type","recorded":false}`),
	} {
		bodies, err := failReports(t, v1, causeFixtureFailure(true), refusal)
		if err != nil || len(bodies) != 2 {
			t.Fatalf("%s: reports=%d err=%v", name, len(bodies), err)
		}
		if causes, ok := reportedCauses(bodies[0]); !ok || !reflect.DeepEqual(causes, fixtureCauseList()) {
			t.Fatalf("%s: first report causes %#v", name, causes)
		}
		delete(bodies[0]["failure"].(map[string]any), "causes")
		if !reflect.DeepEqual(bodies[1], bodies[0]) {
			t.Fatalf("%s: resend %#v differs from the report without causes %#v", name, bodies[1], bodies[0])
		}
	}

	for name, refusal := range map[string]func(http.ResponseWriter){
		"stale attempt":          refuse(http.StatusConflict, `{"reason":"stale_attempt"}`),
		"unavailable as 422":     refuse(http.StatusUnprocessableEntity, `{"reason":"activity_failure_causes_reader_unavailable"}`),
		"invalid list as 409":    refuse(http.StatusConflict, `{"reason":"invalid_activity_failure_causes"}`),
		"other validation 422":   refuse(http.StatusUnprocessableEntity, `{"reason":"validation_failed"}`),
		"reader required page":   refuse(http.StatusConflict, `{"reason":"activity_failure_causes_reader_required"}`),
		"unrelated server 500":   refuse(http.StatusInternalServerError, `{"reason":"internal"}`),
		"unrelated plain 409 ":   refuse(http.StatusConflict, `{}`),
		"unrelated plain 422 ":   refuse(http.StatusUnprocessableEntity, `{}`),
		"unrelated invalid body": refuse(http.StatusConflict, `not json`),
	} {
		bodies, err := failReports(t, v1, causeFixtureFailure(true), refusal)
		if err == nil || len(bodies) != 1 {
			t.Fatalf("%s: reports=%d err=%v, want one refused report", name, len(bodies), err)
		}
	}

	// Without causes there is nothing to drop, so a refusal is final.
	bodies, err := failReports(t, failure.Bounds{}, causeFixtureFailure(true),
		refuse(http.StatusConflict, `{"reason":"activity_failure_causes_reader_unavailable"}`))
	if err == nil || len(bodies) != 1 {
		t.Fatalf("report without causes: reports=%d err=%v", len(bodies), err)
	}
}

// causeRegistrationServer answers discovery with the v1 descriptor and
// registration with descriptor, and checks the reader capability.
func causeRegistrationServer(t *testing.T, descriptor string, wantReader bool) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/cluster/info":
			// Discovery alone never enables sending.
			_, _ = io.WriteString(w, `{"version":"3.77.0","worker_protocol":{"version":"1.20","server_capabilities":{
				"activity_failure_cause_chain":`+causeDescriptor+`}}}`)
		case "/api/worker/register":
			var request struct {
				Capabilities []string `json:"capabilities"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
				slices.Contains(request.Capabilities, failure.ReaderCapability) != wantReader {
				t.Errorf("registration capabilities %v, want reader %t", request.Capabilities, wantReader)
			}
			receipt := workerReceipt()
			if descriptor != "" {
				receipt["server_capabilities"] = map[string]any{"activity_failure_cause_chain": json.RawMessage(descriptor)}
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(receipt)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

func causeRegistry(t *testing.T, withWorkflow, withActivity bool) *Registry {
	t.Helper()
	var registry Registry
	if withWorkflow {
		ref := dw.Workflow[dw.Unit, string]("causes.workflow")
		if err := RegisterWorkflow(&registry, ref, func(workflow.Context, dw.Unit) (string, error) { return "", nil }); err != nil {
			t.Fatal(err)
		}
	}
	if withActivity {
		ref := dw.Activity[dw.Unit, string]("causes.activity")
		if err := RegisterActivity(&registry, ref, func(context.Context, dw.Unit) (string, error) { return "", nil }); err != nil {
			t.Fatal(err)
		}
	}
	return &registry
}

func TestRegistrationNegotiatesCauseReadingAndSending(t *testing.T) {
	for _, test := range []struct {
		name                 string
		workflow, activity   bool
		descriptor           string
		wantReader, wantSend bool
	}{
		{name: "activity worker with descriptor", activity: true, descriptor: causeDescriptor, wantSend: true},
		{name: "activity worker without descriptor", activity: true},
		{name: "activity worker with version 2", activity: true, descriptor: `{"version":2,"max_causes":8,"max_encoded_bytes":16384,"max_type_bytes":128,"max_message_bytes":2048}`},
		{name: "workflow worker", workflow: true, descriptor: causeDescriptor, wantReader: true},
		{name: "workflow worker on an older server", workflow: true, wantReader: true},
		{name: "mixed worker", workflow: true, activity: true, descriptor: causeDescriptor, wantReader: true, wantSend: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := causeRegistrationServer(t, test.descriptor, test.wantReader)
			registration, err := Register(t.Context(), causeRegistry(t, test.workflow, test.activity),
				Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
			if err != nil {
				t.Fatal(err)
			}
			if registration.failureCauses.Enabled() != test.wantSend {
				t.Fatalf("cause sending = %+v, want %t", registration.failureCauses, test.wantSend)
			}
		})
	}
	if activityFailureCauses(10, true, json.RawMessage(causeDescriptor)).Enabled() {
		t.Fatal("a payload-protected worker would send cause messages")
	}
	if activityFailureCauses(0, false, json.RawMessage(causeDescriptor)).Enabled() {
		t.Fatal("a workflow-only worker enabled cause sending")
	}
}

func TestReaderRequiredHistoryPageFailsTheWorkflowTask(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.Next, claim.LastSequence = "page-2", 4
	var pages, failures int
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, dw.Unit) (string, error) {
		t.Error("workflow code ran without its history")
		return "", nil
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/history":
			pages++
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"activity_failure_causes_reader_required"}`)
		case workflowFixturePath + "/fail":
			failures++
			var request struct {
				workflowFence
				Failure workflowTaskFailure `json:"failure"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.workflowFence != claim.workflowFence ||
				request.Failure.Type != "GoWorkflowCauseReaderRequired" || request.Failure.Reason != "activity_failure_causes_reader_required" {
				t.Errorf("unexpected workflow task failure %+v, %v", request, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := worker.RunOneWorkflow(t.Context())
	if !worked || pages != 1 || failures != 1 || !causeReaderRequired(err) {
		t.Fatalf("worked=%t pages=%d failures=%d err=%v", worked, pages, failures, err)
	}
}

func TestLiveClaimPresentsRetainedCauses(t *testing.T) {
	body := portableCauseReplayBody(t, false)
	events := body["history_events"].([]map[string]any)[:7]
	claim := newWorkflowClaimFixture(t)
	claim.Events = nil
	for _, event := range events {
		payload, err := json.Marshal(event["payload"])
		if err != nil {
			t.Fatal(err)
		}
		claim.Events = append(claim.Events, historyEvent{
			Sequence: event["sequence"].(int), Kind: event["type"].(string), Recorded: event["recorded_at"].(time.Time), Payload: payload,
		})
	}
	claim.LastSequence = len(claim.Events)
	claim.Clock.Start = body["workflow"].(map[string]any)["started_at"].(time.Time)
	activity := dw.Activity[dw.Unit, string]("echo")
	var completions int
	worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, input dw.Unit) (string, error) {
		_, err := workflow.CallActivity(ctx, activity, input)
		var failed *dw.ActivityError
		if !errors.As(err, &failed) || failed.Cause == nil || failed.Cause.Type != "ledger.limit_exceeded" ||
			!reflect.DeepEqual(failed.Causes, portableReplayCauses) {
			return "", fmt.Errorf("unexpected activity failure %#v", err)
		}
		return failed.Causes[0].Type, nil
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/complete":
			completions++
			var request struct {
				Commands []workflowCommand `json:"commands"`
			}
			var result string
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Commands) != 1 ||
				request.Commands[0].Type != "complete_workflow" || request.Commands[0].Result == nil ||
				decodeTestResult(request.Commands[0].Result.Blob, &result) != nil || result != "ledger.storage_busy" {
				t.Errorf("unexpected completion %+v, %v", request, err)
			}
			_, _ = fmt.Fprintf(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":%d,"recorded":true,"outcome":"completed"}`, claim.Attempt)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || completions != 1 {
		t.Fatalf("worked=%t completions=%d err=%v", worked, completions, err)
	}
}
