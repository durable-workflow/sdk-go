package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/tracecontext"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	testRunParent     = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	testCommandParent = "00-abb92f3577b34da6a3ce929d0e0e4736-15f067aa0ba902b8-01"
	testTraceProfile  = `{"supported":true,"schema":"durable-workflow.trace-context","version":1,
		"max_context_bytes":4096,"carrier_fields":["traceparent"],"operations":["start","signal","update"],
		"claim_types":["workflow"],"poll_header":"x-durable-workflow-observability-context","poll_header_value":"1",
		"registration_token_required":true,"links_schema":"durable-workflow.trace-links","link_kinds":["command"],
		"max_links":1,"max_links_bytes":4096}`
)

func traceEnvelope(parent string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"schema":"durable-workflow.trace-context","version":1,"carrier":{"traceparent":%q}}`, parent))
}

func TestWorkflowTraceNegotiatesTheOrdinaryClaim(t *testing.T) {
	for _, test := range []struct {
		name, profile, parent string
		optIn, wantHeader     bool
		wantTrace             bool
	}{
		{"enabled", testTraceProfile, testRunParent, true, true, true},
		{"not configured", testTraceProfile, testRunParent, false, false, false},
		{"profile disabled", "null", testRunParent, true, false, false},
		{"profile malformed", `{"supported":[]}`, testRunParent, true, false, false},
		{"invalid parent", testTraceProfile, "invalid", true, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			claim.TraceOrigin = traceEnvelope(test.parent)
			var completed atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/api/cluster/info":
					fmt.Fprintf(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{
						"worker_deregistration_fencing":{"supported":true},"observability_context":%s}}}`, test.profile)
				case "/api/worker/register":
					fmt.Fprintf(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default","runtime":"go","registration_token":%q}`, fixtureFence)
				case workflowTaskPath + "/poll":
					var poll map[string]json.RawMessage
					if err := json.NewDecoder(request.Body).Decode(&poll); err != nil {
						t.Errorf("decode poll: %v", err)
					}
					header := request.Header.Get(tracewire.PollHeader)
					token := string(poll["registration_token"])
					if test.wantHeader && (header != tracewire.PollValue || token != `"`+fixtureFence+`"`) {
						t.Error("the trace opt-in did not use the acknowledged registration")
					} else if !test.wantHeader && (header != "" || token != "") {
						t.Error("the worker opted into an unavailable trace profile")
					}
					writeWorkflowClaimFixture(w, claim)
				case workflowTaskPath + "/task-1/complete":
					completed.Add(1)
					var completion map[string]json.RawMessage
					if err := json.NewDecoder(request.Body).Decode(&completion); err != nil || completion["observability_context"] != nil {
						t.Errorf("completion carries trace metadata or malformed JSON: %v", err)
					}
					fmt.Fprint(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"outcome":"completed","recorded":true}`)
				default:
					t.Errorf("unexpected request %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var observed, ended int
			var logs capturedRecords
			config := RegistrationConfig{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Logger: slog.New(captureHandler{store: &logs})}
			if test.optIn {
				config.StartWorkflowTrace = func(ctx context.Context, trace WorkflowTrace) func() {
					observed++
					if trace.TaskID != claim.TaskID || trace.RunID != claim.RunID || trace.TraceParent != testRunParent ||
						tracecontext.TraceParent(ctx) != testRunParent {
						t.Errorf("unexpected workflow trace %+v", trace)
					}
					return func() { ended++ }
				}
			}
			registry := &Registry{}
			if err := RegisterWorkflow(registry, dw.Workflow[dw.Unit, string](claim.Type), func(ctx workflow.Context, _ dw.Unit) (string, error) {
				ctx.Logger().Info("trace fixture")
				return "done", nil
			}); err != nil {
				t.Fatal(err)
			}
			worker, err := Register(t.Context(), registry, config)
			if err != nil {
				t.Fatal(err)
			}
			if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || completed.Load() != 1 {
				t.Fatalf("workflow worked=%t, completed=%d, err=%v", worked, completed.Load(), err)
			}
			wantCalls := 0
			if test.wantTrace {
				wantCalls = 1
			}
			sawWorkflowLog := false
			for _, entry := range logs.records {
				if entry["msg"] != "trace fixture" {
					continue
				}
				sawWorkflowLog = true
				if test.wantTrace {
					expectLogFields(t, entry, map[string]string{"trace_id": testRunParent[3:35], "trace_parent_span_id": testRunParent[36:52]})
				} else if entry["trace_id"] != "" {
					t.Error("the worker logged a parent without a valid trace opt-in")
				}
			}
			if !sawWorkflowLog {
				t.Error("workflow did not log its live execution")
			}
			if observed != wantCalls || ended != wantCalls {
				t.Errorf("trace callback calls = %d, trace end calls = %d, want %d each", observed, ended, wantCalls)
			}
		})
	}
}

func TestCommandTraceLinkMatchesItsApplyingClaim(t *testing.T) {
	var capability tracewire.Capability
	if err := json.Unmarshal([]byte(testTraceProfile), &capability); err != nil {
		t.Fatal(err)
	}
	valid := fmt.Sprintf(`{"schema":"durable-workflow.trace-links","version":1,"task_id":"task",
		"run_id":"run","namespace":"default","links":[{"kind":"command","command_id":"command","context":%s}]}`, traceEnvelope(testCommandParent))
	if parent := capability.CommandParent(json.RawMessage(valid), "default", "run", "task", "command"); parent != testCommandParent {
		t.Errorf("valid link parent = %q", parent)
	}
	for _, field := range []string{"default", "run", "task", "command", testCommandParent} {
		modified := strings.ReplaceAll(valid, fmt.Sprintf("%q", field), `"foreign"`)
		if parent := capability.CommandParent(json.RawMessage(modified), "default", "run", "task", "command"); parent != "" {
			t.Errorf("invalid link binding for %s was used", field)
		}
	}
}

func TestWorkflowTraceBindsPendingCancellationToItsClaim(t *testing.T) {
	client, err := transport.New(transport.Config{Endpoint: "http://127.0.0.1:1", Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	var capability tracewire.Capability
	if err := json.Unmarshal([]byte(testTraceProfile), &capability); err != nil {
		t.Fatal(err)
	}
	capability.Operations = append(capability.Operations, "cancel")

	for _, test := range []struct {
		name, resume, request, link, namespace, want string
		olderProfile                                 bool
	}{
		{name: "cancellation wake", request: `{"request_id":"cancel-1","delivered_at":null}`, link: "cancel-1", want: "cancel-1"},
		{name: "coalesced signal", resume: "workflow_signal", request: `{"request_id":"cancel-1","delivered_at":null}`, link: "cancel-1", want: "cancel-1"},
		{name: "signal fallback", resume: "workflow_signal", request: `{"request_id":"cancel-1"}`, link: "signal-1", want: "signal-1"},
		{name: "update fallback", resume: "workflow_update", request: `{"request_id":"cancel-1"}`, link: "signal-1", want: "signal-1"},
		{name: "already delivered", request: `{"request_id":"cancel-1","delivered_at":"2026-01-01T00:00:00Z"}`, link: "cancel-1"},
		{name: "malformed request", request: `{"request_id":19}`, link: "cancel-1"},
		{name: "wrong request", resume: "workflow_signal", request: `{"request_id":"cancel-2"}`, link: "cancel-1"},
		{name: "wrong namespace", request: `{"request_id":"cancel-1"}`, link: "cancel-1", namespace: "other"},
		{name: "older profile", request: `{"request_id":"cancel-1"}`, link: "cancel-1", olderProfile: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			profile := capability
			if test.olderProfile {
				profile.Operations = []string{"start", "signal", "update"}
			}
			var got WorkflowTrace
			calls := 0
			registration := &Registration{
				http: client, traceCapability: profile,
				workflowTrace: func(ctx context.Context, trace WorkflowTrace) func() {
					calls++
					got = trace
					if tracecontext.TraceParent(ctx) != "" {
						t.Error("a command link was used as the run origin")
					}
					return nil
				},
			}
			namespace := test.namespace
			if namespace == "" {
				namespace = "billing"
			}
			claim := workflowClaim{
				TaskID: "task-1", RunID: "run-1", Type: "order",
				claimedSignal: claimedSignal{Command: "signal-1", ResumeKind: test.resume},
				Cancellation:  json.RawMessage(test.request),
				TraceLinks: json.RawMessage(fmt.Sprintf(`{"schema":"durable-workflow.trace-links","version":1,
                    "namespace":%q,"run_id":"run-1","task_id":"task-1",
                    "links":[{"kind":"command","command_id":%q,"context":%s}]}`,
					namespace, test.link, traceEnvelope(testCommandParent))),
			}
			registration.traceClaim(t.Context(), &claim)
			if test.want == "" {
				if calls != 0 {
					t.Errorf("unexpected trace callback: %+v", got)
				}
			} else if calls != 1 || got.CommandID != test.want || got.CommandTraceParent != testCommandParent {
				t.Errorf("trace callback calls = %d, trace = %+v, want command %q with its parent", calls, got, test.want)
			}
		})
	}
}
