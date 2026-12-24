package worker

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

func TestAStepThatProtectionDoesNotCoverEndsTheRun(t *testing.T) {
	t.Parallel()
	type order struct {
		ID string `json:"id"`
	}
	input, err := avro.Marshal(order{ID: "o-1"})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	reader := replayPayloadReader{codec: payload.Codec{Protector: &commandPayloadProtector{}}, namespace: "default"}
	for name, step := range map[string]func(workflow.Context, order) error{
		"run local activities": func(ctx workflow.Context, in order) error {
			_, err := workflow.CallLocalActivity(ctx, dw.Activity[order, string]("charge"), in)
			return err
		},
		"send signals to other workflows": func(ctx workflow.Context, in order) error {
			return workflow.SignalExternalWorkflow(ctx, "order-42", "", dw.Signal[order]("release"), in)
		},
		"start Nexus operations": func(ctx workflow.Context, in order) error {
			_, err := workflow.CallServiceOperation(ctx, dw.ServiceOperation[order, string]("pay", "invoices", "create"), in, workflow.ServiceOperationOptions{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			verb, steps, _ := strings.Cut(name, " ")
			want := "Payload protection doesn't cover " + steps + ", so this workflow can't " + verb + " one while protection is on."
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, in order) (string, error) {
				_ = step(ctx, in)
				return "went on", nil
			})
			// A replay of the closed run comes to the same end.
			for _, offline := range []bool{false, true} {
				result, _ := runWorkflowReplay(t.Context(), history, time.Now(), input, handler, replayOptions{reader: reader, offline: offline})
				if !result.workflowReturnedError || result.command != nil || result.err == nil {
					t.Fatalf("offline=%t: result = %+v", offline, result)
				}
				if failed := workflowRunFailure(result.err); failed.Message != want {
					t.Fatalf("offline=%t: the run fails with %q", offline, failed.Message)
				}
			}
			// A query reads the state at the step.
			if result, _ := runWorkflowReplay(t.Context(), history, time.Now(), input, handler, replayOptions{reader: reader, observeContext: true}); result.err != nil {
				t.Fatalf("a query fails with %v", result.err)
			}
		})
	}
}

func TestProtectionLeavesOutTheReasonOfAScopeCancellation(t *testing.T) {
	t.Parallel()
	const secret = "refund for Maria Jones"
	for _, protected := range []bool{true, false} {
		var log bytes.Buffer
		r := Registration{namespace: "default", logger: slog.New(slog.NewTextHandler(&log, nil))}
		if protected {
			r.payloadCodec.Protector = &commandPayloadProtector{}
		}
		for range 2 {
			reason := secret
			commands := []workflowCommand{{Type: scopeRequestCommand, scopeCommand: scopeCommand{ScopeID: "scope-1", Reason: &reason}}}
			if err := r.prepareWorkflowCommands(commands); err != nil {
				t.Fatal(err)
			}
			wire, err := json.Marshal(commands)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(wire), secret) == protected || !strings.Contains(string(wire), "scope-1") {
				t.Fatalf("protected=%t: the worker sends %s", protected, wire)
			}
		}
		lines := strings.Count(log.String(), "without its reason")
		if strings.Contains(log.String(), "Maria") || (lines == 1) != protected || lines > 1 {
			t.Fatalf("protected=%t: the log has %q", protected, log.String())
		}
	}
}

// Before Server 3.77.0, the worker refused these steps in a cleanup.
func TestAStepThatAnOldCleanupRefusedStaysRefused(t *testing.T) {
	t.Parallel()
	external := func(step replayStep) bool { return step.external != nil }
	for name, test := range map[string]struct {
		replay  workflowReplay
		refused bool
	}{
		"another step is recorded": {workflowReplay{cancellationApplied: true, steps: []replayStep{{}}}, true},
		"the step is recorded":     {workflowReplay{cancellationApplied: true, steps: []replayStep{{external: &externalSignalStep{}}}}, false},
		"a new step":               {workflowReplay{cancellationApplied: true}, false},
		"before the cancellation":  {workflowReplay{steps: []replayStep{{}}}, false},
	} {
		if test.replay.refusedInOldCleanup(external) != test.refused {
			t.Errorf("%s: refused = %t", name, !test.refused)
		}
	}
}
