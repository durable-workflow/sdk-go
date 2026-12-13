package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native 3.56.0 external-signal exports in
// testdata. See testdata/README.md.
type externalSignalOrder struct{ ID string }

type externalSignalPlan struct {
	Target, ClosedTarget, ClosedRun, Self string
	Parallel                              bool
}

var (
	externalSignalSender  = dw.Workflow[externalSignalPlan, string]("goparity.sender.plan")
	externalSignalRelease = dw.Signal[externalSignalOrder]("release")
	externalSignalExports = []string{
		"testdata/native-3.56.0-external-signal-export.json",
		"testdata/native-3.56.0-external-signal-turns-export.json",
	}
)

func externalSignalResult(err error) string {
	var failed *workflow.ExternalSignalError
	if errors.As(err, &failed) {
		return fmt.Sprintf("%s/%s(target_run=%s)", failed.Outcome, failed.Reason, failed.TargetRunID)
	}
	if err != nil {
		return "error:" + err.Error()
	}
	return "delivered"
}

// externalSignalWorkflow is the recorded workflow. change, when set, alters
// the call with that label.
func externalSignalWorkflow(change map[string]func(*externalSignalCall)) func(workflow.Context, externalSignalPlan) (string, error) {
	return func(ctx workflow.Context, plan externalSignalPlan) (string, error) {
		if plan.Parallel {
			if _, err := workflow.All(ctx, workflow.PrepareTimer(time.Second), workflow.PrepareTimer(time.Second)); err != nil {
				return "", err
			}
		}
		calls := []externalSignalCall{
			{"unknown-signal", plan.Target, "", "nope", externalSignalOrder{}},
			{"self", plan.Self, "", "release", externalSignalOrder{}},
			{"delivered", plan.Target, "", "release", externalSignalOrder{ID: "from-sender"}},
			{"missing", "goparity-no-such-workflow", "", "release", externalSignalOrder{}},
			{"closed", plan.ClosedTarget, "", "release", externalSignalOrder{}},
			{"closed-run", plan.ClosedTarget, plan.ClosedRun, "release", externalSignalOrder{}},
			{"unknown-run", plan.ClosedTarget, "01NOSUCHRUN", "release", externalSignalOrder{}},
		}
		var results []string
		for _, call := range calls {
			if alter := change[call.label]; alter != nil {
				alter(&call)
			}
			err := workflow.SignalExternalWorkflow(ctx, call.workflowID, call.runID, dw.Signal[externalSignalOrder](call.signal), call.input)
			var failed *workflow.ExternalSignalError
			if err != nil && !errors.As(err, &failed) {
				return "", err
			}
			results = append(results, call.label+"="+externalSignalResult(err))
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return strings.Join(results, " "), nil
	}
}

type externalSignalCall struct {
	label, workflowID, runID, signal string
	input                            externalSignalOrder
}

func externalSignalRegistry(t *testing.T, change map[string]func(*externalSignalCall)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, externalSignalSender, externalSignalWorkflow(change)); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func TestNativeExternalSignalExportsReplay(t *testing.T) {
	registry := externalSignalRegistry(t, nil)
	for _, path := range externalSignalExports {
		t.Run(path, func(t *testing.T) {
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestExternalSignalReplayRefusesAChangedCall(t *testing.T) {
	export, err := os.ReadFile(externalSignalExports[0])
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*externalSignalCall){
		"target":    func(call *externalSignalCall) { call.workflowID += "-other" },
		"run":       func(call *externalSignalCall) { call.runID = "01OTHERRUN" },
		"signal":    func(call *externalSignalCall) { call.signal = "other" },
		"arguments": func(call *externalSignalCall) { call.input.ID = "changed" },
	} {
		t.Run(name, func(t *testing.T) {
			registry := externalSignalRegistry(t, map[string]func(*externalSignalCall){"delivered": change})
			err := ReplayExport(t.Context(), registry, export)
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
				t.Fatalf("changed external signal replayed with %v", err)
			}
		})
	}
}

func TestExternalSignalReplayRefusesChangedHistory(t *testing.T) {
	original, err := os.ReadFile(externalSignalExports[0])
	if err != nil {
		t.Fatal(err)
	}
	registry := externalSignalRegistry(t, nil)
	for _, test := range []struct {
		name  string
		event string
		edit  func(event map[string]any)
		want  string
	}{
		{"unknown outcome", "ExternalSignalFailed", func(event map[string]any) {
			event["payload"].(map[string]any)["outcome"] = "lost"
		}, "unsupported outcome"},
		{"delivered without a run", "ExternalSignalDelivered", func(event map[string]any) {
			event["payload"].(map[string]any)["target_workflow_run_id"] = nil
		}, "unsupported outcome"},
		{"outcome for another target", "ExternalSignalDelivered", func(event map[string]any) {
			event["payload"].(map[string]any)["target_workflow_instance_id"] = "other"
		}, "differs from its request"},
		{"outcome at another sequence", "ExternalSignalFailed", func(event map[string]any) {
			event["payload"].(map[string]any)["sequence"] = 99
		}, "does not follow its request"},
		{"request without a key", "ExternalSignalRequested", func(event map[string]any) {
			delete(event["payload"].(map[string]any), "request_id")
		}, "invalid recorded external signal request"},
		{"request without its outcome", "ExternalSignalDelivered", func(event map[string]any) {
			event["type"] = "RepairRequested"
			event["payload"] = map[string]any{}
		}, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			var bundle map[string]any
			if err := json.Unmarshal(original, &bundle); err != nil {
				t.Fatal(err)
			}
			for _, raw := range bundle["history_events"].([]any) {
				event := raw.(map[string]any)
				if event["type"] == test.event {
					test.edit(event)
					break
				}
			}
			changed, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), registry, changed)
			if err == nil || (test.want != "" && !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("changed history replayed with %v, want %q", err, test.want)
			}
		})
	}
}

func TestExternalSignalCommand(t *testing.T) {
	input, err := avro.Marshal(externalSignalOrder{ID: "order-1"})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	send := func(workflowID, runID, name string) registeredHandler[workflow.Context] {
		return bindHandler(RegistrationSite{}, func(ctx workflow.Context, order externalSignalOrder) (string, error) {
			return "", workflow.SignalExternalWorkflow(ctx, workflowID, runID, dw.Signal[externalSignalOrder](name), order)
		})
	}
	t.Run("advertised", func(t *testing.T) {
		result, _ := runWorkflowReplay(t.Context(), history, start, input, send("order-42", "", " release "), replayOptions{externalSignals: true})
		if result.err != nil || result.command == nil {
			t.Fatalf("result = %+v", result)
		}
		wire, err := json.Marshal(result.command)
		if err != nil {
			t.Fatal(err)
		}
		var command map[string]json.RawMessage
		if err := json.Unmarshal(wire, &command); err != nil {
			t.Fatal(err)
		}
		if len(command) != 4 || string(command["type"]) != `"signal_external_workflow"` ||
			string(command["workflow_id"]) != `"order-42"` || string(command["signal_name"]) != `"release"` {
			t.Fatalf("wire command %s", wire)
		}
		arguments, err := avro.DecodeBlob(result.command.Arguments.Blob)
		if err != nil {
			t.Fatal(err)
		}
		var decoded []externalSignalOrder
		if err := arguments.Decode(&decoded); err != nil || len(decoded) != 1 || decoded[0].ID != "order-1" {
			t.Fatalf("arguments %+v, %v", decoded, err)
		}
	})
	t.Run("run", func(t *testing.T) {
		result, _ := runWorkflowReplay(t.Context(), history, start, input, send("order-42", "run-7", "release"), replayOptions{externalSignals: true})
		if result.err != nil || result.command == nil || result.command.TargetRunID != "run-7" {
			t.Fatalf("result = %+v", result)
		}
	})
	t.Run("not advertised", func(t *testing.T) {
		result, _ := runWorkflowReplay(t.Context(), history, start, input, send("order-42", "", "release"), replayOptions{})
		if result.err == nil || !strings.Contains(result.err.Error(), "signal_external_workflow") {
			t.Fatalf("result = %+v", result)
		}
	})
	for name, call := range map[string][3]string{
		"blank target":   {" ", "", "release"},
		"long target":    {strings.Repeat("x", 192), "", "release"},
		"control target": {"order\n42", "", "release"},
		"long run":       {"order-42", strings.Repeat("r", 192), "release"},
		"empty signal":   {"order-42", "", " "},
		"long signal":    {"order-42", "", strings.Repeat("s", 192)},
	} {
		t.Run(name, func(t *testing.T) {
			result, _ := runWorkflowReplay(t.Context(), history, start, input, send(call[0], call[1], call[2]), replayOptions{externalSignals: true})
			if !result.workflowReturnedError || result.err == nil || !strings.Contains(result.err.Error(), "external signal") {
				t.Fatalf("invalid call produced %+v", result)
			}
		})
	}
}

func TestExternalSignalRefusesPayloadProtection(t *testing.T) {
	registration := &Registration{payloadCodec: payload.Codec{Protector: &commandPayloadProtector{}}}
	err := registration.prepareWorkflowCommands([]workflowCommand{{
		Type: externalSignalCommand, TargetWorkflowID: "order-42", SignalName: "release",
		Arguments: &avroEnvelope{Codec: "avro", Blob: "AA=="},
	}})
	var refusal *avro.Error
	if !errors.As(err, &refusal) || refusal.Code != avro.CodePayloadEnvelopeUnsupported {
		t.Fatalf("protected external signal = %v", err)
	}
}

func TestExternalSignalCapability(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"signal_external_workflow":true,"supported_workflow_task_commands":["signal_external_workflow"]}`:               true,
		`{"signal_external_workflow":{"supported":true},"supported_workflow_task_commands":["signal_external_workflow"]}`: true,
		`{"signal_external_workflow":true,"supported_workflow_task_commands":["start_timer"]}`:                            false,
		`{"signal_external_workflow":false,"supported_workflow_task_commands":["signal_external_workflow"]}`:              false,
		`{"supported_workflow_task_commands":["signal_external_workflow"]}`:                                               false,
	} {
		var capabilities workerSelectionCapabilities
		if err := json.Unmarshal([]byte(raw), &capabilities); err != nil {
			t.Fatal(err)
		}
		if got := capabilities.supportsExternalSignals(); got != want {
			t.Errorf("%s: %v, want %v", raw, got, want)
		}
	}
}
