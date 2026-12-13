package worker

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.56.0 parent-close exports in
// testdata. See testdata/README.md.
type parentCloseOrder struct{ ID string }

var (
	parentCloseParent  = dw.Workflow[parentCloseOrder, string]("goparity.parent")
	parentCloseWaiter  = dw.Workflow[parentCloseOrder, string]("goparity.waiter")
	parentCloseRelease = dw.Signal[parentCloseOrder]("release")
	parentCloseExports = map[workflow.ParentClosePolicy]string{
		workflow.ParentCloseRequestCancellation: "testdata/native-3.56.0-parent-close-request-cancellation-export.json",
		workflow.ParentCloseTerminate:           "testdata/native-3.56.0-parent-close-terminate-export.json",
	}
)

func parentCloseRegistry(t *testing.T, policy func(parentCloseOrder) workflow.ParentClosePolicy) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, parentCloseParent, func(ctx workflow.Context, order parentCloseOrder) (string, error) {
		return workflow.CallChildWorkflowWithOptions(ctx, parentCloseWaiter, order, workflow.ChildWorkflowOptions{
			ParentClosePolicy: policy(order),
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(&registry, parentCloseWaiter, func(ctx workflow.Context, _ parentCloseOrder) (string, error) {
		if _, err := workflow.AwaitSignal(ctx, parentCloseRelease); err != nil {
			return "", err
		}
		return "released", nil
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func TestNativeParentCloseExportsReplay(t *testing.T) {
	authored := parentCloseRegistry(t, func(order parentCloseOrder) workflow.ParentClosePolicy {
		return workflow.ParentClosePolicy(order.ID)
	})
	abandoning := parentCloseRegistry(t, func(parentCloseOrder) workflow.ParentClosePolicy { return "" })
	for policy, path := range parentCloseExports {
		t.Run(string(policy), func(t *testing.T) {
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(export, []byte(`"type":"ParentClosePolicyApplied"`)) {
				t.Fatal("fixture lacks the applied parent-close policy")
			}
			if err := ReplayExport(t.Context(), authored, export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			// A workflow that no longer authors the recorded policy is refused.
			err = ReplayExport(t.Context(), abandoning, export)
			if err == nil || !strings.Contains(err.Error(), "child type or options") {
				t.Fatalf("replay with the default policy = %v", err)
			}
		})
	}
}

func TestParentClosePolicyCommand(t *testing.T) {
	input, err := avro.Marshal(parentCloseOrder{ID: "order-1"})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		policy      workflow.ParentClosePolicy
		cooperative bool
		want        string
		refused     string
	}{
		{policy: "", want: ""},
		{policy: workflow.ParentCloseAbandon, want: "abandon"},
		{policy: workflow.ParentCloseRequestCancel, want: "request_cancel"},
		{policy: workflow.ParentCloseTerminate, want: "terminate"},
		{policy: workflow.ParentCloseRequestCancellation, cooperative: true, want: "request_cancellation"},
		{policy: workflow.ParentCloseRequestCancellation, refused: "negotiated cooperative worker"},
		{policy: "close", refused: "invalid child workflow parent-close policy"},
	} {
		t.Run(string(test.policy)+map[bool]string{true: "/cooperative"}[test.cooperative], func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, order parentCloseOrder) (string, error) {
				return workflow.CallChildWorkflowWithOptions(ctx, parentCloseWaiter, order, workflow.ChildWorkflowOptions{ParentClosePolicy: test.policy})
			})
			result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{cooperativeCancellation: test.cooperative})
			if test.refused != "" {
				if result.err == nil || !strings.Contains(result.err.Error(), test.refused) {
					t.Fatalf("result = %+v, want refusal %q", result, test.refused)
				}
				return
			}
			if result.err != nil || result.command == nil || result.command.Type != "start_child_workflow" ||
				result.command.ParentClosePolicy != test.want {
				t.Fatalf("command = %+v, err %v", result.command, result.err)
			}
			wire, err := json.Marshal(result.command)
			if err != nil {
				t.Fatal(err)
			}
			if sent := bytes.Contains(wire, []byte(`"parent_close_policy"`)); sent != (test.want != "") {
				t.Fatalf("wire command %s", wire)
			}
		})
	}
}
