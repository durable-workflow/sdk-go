package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

type continuationFixtureInput struct {
	From string `json:"from"`
}

// continuationRegistry registers the workflows that recorded the Native
// continuation exports (workflowtest's continue-with-options test), with
// the given successor options.
func continuationRegistry(t *testing.T, name string, options func(continuationFixtureInput) workflow.ContinueAsNewOptions) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, durableworkflow.Workflow[continuationFixtureInput, string](name),
		func(ctx workflow.Context, in continuationFixtureInput) (string, error) {
			if in.From == "" || in.From == "start" {
				next := "first:" + in.From
				if in.From == "" {
					next = "promoted"
				}
				return "", workflow.ContinueAsNewWithOptions(ctx, options(in), continuationFixtureInput{From: next})
			}
			return in.From, nil
		}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// The Native 3.71.0 exports of a continuation to another workflow type and
// queue, and of a continuation on the promoted build, replay with the code
// that recorded them, and a changed type, queue or target fails replay
// (sdk-go#449). v1.19.0 refused the first pair because the successor's
// workflow type differs.
func TestReplayPublishedNativeContinuationOptions(t *testing.T) {
	const next = "fixture.dev-server-continue.next"
	other := func(options workflow.ContinueAsNewOptions) func(continuationFixtureInput) workflow.ContinueAsNewOptions {
		return func(continuationFixtureInput) workflow.ContinueAsNewOptions { return options }
	}
	recorded := workflow.ContinueAsNewOptions{
		WorkflowType: "fixture.dev-server-continue.second", TaskQueue: next, TargetBuild: workflow.ContinueAsNewTargetBuildInherited,
	}
	for _, test := range []struct {
		name, original, successor string
		matching                  []workflow.ContinueAsNewOptions
		changed                   []workflow.ContinueAsNewOptions
	}{
		{
			name: "fixture.dev-server-continue.first", original: "continue-options", successor: "continue-options-successor",
			matching: []workflow.ContinueAsNewOptions{recorded, {WorkflowType: recorded.WorkflowType, TaskQueue: next}},
			changed: []workflow.ContinueAsNewOptions{
				{TaskQueue: next},
				{WorkflowType: recorded.WorkflowType},
				{WorkflowType: recorded.WorkflowType, TaskQueue: next, TargetBuild: workflow.ContinueAsNewTargetBuildPromoted},
			},
		},
		{
			name: "fixture.dev-server-continue.promoted", original: "continue-promoted", successor: "continue-promoted-successor",
			matching: []workflow.ContinueAsNewOptions{{TargetBuild: workflow.ContinueAsNewTargetBuildPromoted}},
			changed:  []workflow.ContinueAsNewOptions{{}, {TargetBuild: workflow.ContinueAsNewTargetBuildInherited}, {TaskQueue: next, TargetBuild: workflow.ContinueAsNewTargetBuildPromoted}},
		},
	} {
		t.Run(test.original, func(t *testing.T) {
			original, err := os.ReadFile("testdata/native-3.83.0-" + test.original + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			successor, err := os.ReadFile("testdata/native-3.83.0-" + test.successor + "-export.json")
			if err != nil {
				t.Fatal(err)
			}
			for _, options := range test.matching {
				if err := ReplayContinuation(t.Context(), continuationRegistry(t, test.name, other(options)), original, successor); err != nil {
					t.Fatalf("replay with %+v: %v", options, err)
				}
			}
			for _, options := range test.changed {
				var mismatch *ShapeMismatch
				err := ReplayContinuation(t.Context(), continuationRegistry(t, test.name, other(options)), original, successor)
				if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
					t.Fatalf("replay with %+v = %v, want recorded_command_detail_mismatch", options, err)
				}
			}
		})
	}
}

// targetBuildWorker serves one continue-as-new workflow task. complete
// answers the completion, and the test records each request's protocol.
func targetBuildWorker(t *testing.T, target workflow.ContinueAsNewTargetBuild, complete http.HandlerFunc, protocols *[]string) *Registration {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*protocols = append(*protocols, r.URL.Path+" "+r.Header.Get(protocolHeader))
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			_, _ = fmt.Fprintf(w, `{"poll_status":"leased","server_time":%q,"task":{
				"task_id":"task-1","task_kind":"workflow","run_id":"run-1","workflow_type":"fixture.workflow",
				"lease_owner":"owner","workflow_task_attempt":2,"lease_expires_at":%q,
				"payload_codec":"avro","arguments":{"codec":"avro","blob":"wwHioz3/VYAiNwwA"},
				"last_history_sequence":2,"history_events":[
					{"sequence":1,"event_type":"StartAccepted"},{"sequence":2,"event_type":"WorkflowStarted"}
				],"next_history_page_token":null,
				"replay_clock":{"schema":"durable-workflow.worker-replay-clock/v1","source":"run_started_at",
				"workflow_run_id":"run-1","started_at":"2026-12-02T12:00:00Z"}}}`, time.Now().Format(time.RFC3339Nano), time.Now().Add(time.Minute).Format(time.RFC3339Nano))
		case workflowFixturePath + "/complete", workflowFixturePath + "/fail":
			complete(w, r)
		default:
			t.Errorf("unexpected workflow route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Registration{
		http: client, workerID: "owner", taskQueue: "queue", token: fixtureFence,
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1),
		workflowPoll: make(chan struct{}, 1), querySlot: make(chan struct{}, 1),
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": bindHandler(RegistrationSite{},
			func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				return "", workflow.ContinueAsNewWithOptions(ctx, workflow.ContinueAsNewOptions{
					WorkflowType: "fixture.next", TaskQueue: "next", TargetBuild: target,
				}, continuationFixtureInput{From: "a"})
			})},
	}
}

// A target build is sent with the successor fields, and a
// promoted target that Native refuses fails the task with Native's reason.
func TestContinueAsNewSendsTheTargetBuild(t *testing.T) {
	var protocols []string
	var commands []map[string]any
	worker := targetBuildWorker(t, workflow.ContinueAsNewTargetBuildInherited, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Commands []map[string]any `json:"commands"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		commands = body.Commands
		_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
	}, &protocols)
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil {
		t.Fatalf("worked=%t err=%v", worked, err)
	}
	if len(commands) != 1 || commands[0]["type"] != "continue_as_new" || commands[0]["workflow_type"] != "fixture.next" ||
		commands[0]["queue"] != "next" || commands[0]["target_build"] != "inherited" {
		t.Fatalf("commands = %v", commands)
	}
	if fmt.Sprint(protocols) != "["+workflowTaskPath+"/poll "+protocolVersion+" "+workflowFixturePath+"/complete "+targetBuildProtocol+"]" {
		t.Fatalf("protocols = %v", protocols)
	}

	protocols = nil
	var failure struct {
		Failure workflowTaskFailure `json:"failure"`
	}
	var completions atomic.Int32
	worker = targetBuildWorker(t, workflow.ContinueAsNewTargetBuildPromoted, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == workflowFixturePath+"/complete" {
			completions.Add(1)
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"reason":"promoted_build_unavailable","retryable":true,"request_admitted":false}`)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&failure); err != nil {
			t.Error(err)
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","outcome":"failed"}`)
	}, &protocols)
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || completions.Load() != 1 {
		t.Fatalf("worked=%t err=%v", worked, err)
	}
	if failure.Failure.Reason != "promoted_build_unavailable" || failure.Failure.Type != "PromotedBuildUnavailable" ||
		fmt.Sprint(protocols) != "["+workflowTaskPath+"/poll "+protocolVersion+" "+workflowFixturePath+"/complete "+targetBuildProtocol+" "+workflowFixturePath+"/fail "+targetBuildProtocol+"]" {
		t.Fatalf("failure = %+v over %v", failure, protocols)
	}
}

func TestContinueAsNewWithOptionsRefusesInvalidOptions(t *testing.T) {
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input := mustAvro(t, durableworkflow.Unit{})
	for name, options := range map[string]workflow.ContinueAsNewOptions{
		"empty type":   {WorkflowType: " "},
		"long queue":   {TaskQueue: string(make([]byte, 256))},
		"other target": {TargetBuild: "latest"},
	} {
		t.Run(name, func(t *testing.T) {
			result, _ := runWorkflowReplay(t.Context(), history, start, input, bindHandler(RegistrationSite{},
				func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
					return "", workflow.ContinueAsNewWithOptions(ctx, options, continuationFixtureInput{})
				}), replayOptions{})
			if result.err == nil || result.command != nil {
				t.Fatalf("continue-as-new with %+v = %+v, %v", options, result.command, result.err)
			}
		})
	}
}
