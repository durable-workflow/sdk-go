package worker

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

func TestRunOneUpdateValidationUsesFrozenStateAndFencesVerdict(t *testing.T) {
	type stateKey struct{}
	type input struct{ Value int64 }
	for _, test := range []struct {
		name   string
		value  int64
		owner  string
		action string
	}{
		{name: "approve", value: 20, owner: "worker", action: "approve"},
		{name: "reject", value: 7, owner: "worker", action: "reject"},
		{name: "different owner", value: 20, owner: "another-worker"},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := newWorkflowClaimFixture(t)
			flow := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit](base.Type)
			update := durableworkflow.Update[input, durableworkflow.Unit]("change")
			var registry Registry
			if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
				ctx = workflow.WithValue(ctx, stateKey{}, int64(10))
				return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
			}); err != nil {
				t.Fatal(err)
			}
			if err := RegisterUpdate(&registry, flow, update, func(workflow.Context, input) (durableworkflow.Unit, error) {
				t.Error("validation invoked the update handler")
				return durableworkflow.Unit{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			var callbacks, reports atomic.Int32
			if err := RegisterUpdateValidator(&registry, flow, update, func(ctx workflow.ReadOnlyContext, in input) error {
				callbacks.Add(1)
				if !ctx.Now().Equal(base.Clock.Start) || ctx.Value(stateKey{}) != int64(10) {
					t.Error("validator lost its frozen clock or workflow values")
				}
				if in.Value <= 10 {
					return errors.New("value must exceed 10")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			declaration, err := registry.declaration()
			if err != nil {
				t.Fatal(err)
			}
			validators := declaration.Commands[flow.Name()].UpdateValidators
			if len(validators) != 1 || validators[0] != update.Name() {
				t.Fatalf("declared validators = %v", validators)
			}
			claim := updateValidationClaim{
				updateValidationFence: updateValidationFence{LeaseOwner: test.owner, Attempt: 2},
				workflowObservation: workflowObservation{Run: base.RunID, Workflow: base.Type, Codec: base.PayloadCodec,
					WorkflowArguments: base.Arguments, History: base.Events, LastSequence: base.LastSequence, Clock: base.Clock},
				ID: "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
				Queue: "queue", Lease: base.LeaseExpires,
				Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{input{Value: test.value}}) + `"`),
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.Header.Get(protocolHeader) != protocolVersion {
					t.Error("validation request used the wrong worker protocol")
				}
				if r.URL.Path == updateValidationPath+"/poll" {
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
					return
				}
				reports.Add(1)
				if r.URL.Path != updateValidationPath+"/validation-1/"+test.action {
					t.Errorf("unexpected validation route %s", r.URL.Path)
				}
				var body struct {
					updateValidationFence
					Token   string                   `json:"registration_token"`
					Failure *updateValidationFailure `json:"failure"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.updateValidationFence != claim.updateValidationFence || body.Token != "current-registration" {
					t.Error("verdict did not bind the original claim and registration")
				}
				outcome := "approved"
				if test.action == "reject" {
					outcome = "rejected"
					if body.Failure == nil || body.Failure.Message != "value must exceed 10" {
						t.Error("rejection lost its application message")
					}
				} else if body.Failure != nil {
					t.Error("approval included a failure")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"update_validation_task_id": claim.ID, "update_id": claim.UpdateID,
					"update_validation_attempt": claim.Attempt, "outcome": outcome})
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			registration := Registration{http: client, workerID: "worker", taskQueue: "queue", token: "current-registration",
				validationSlot: make(chan struct{}, 1), workflows: declaration.WorkflowHandlers, validators: declaration.UpdateValidators}
			worked, err := registration.RunOneUpdateValidation(t.Context())
			if test.action == "" {
				if !worked || err == nil || callbacks.Load() != 0 || reports.Load() != 0 {
					t.Fatalf("foreign claim ran: worked=%t, callbacks=%d, reports=%d, err=%v", worked, callbacks.Load(), reports.Load(), err)
				}
				return
			}
			if !worked || err != nil || callbacks.Load() != 1 || reports.Load() != 1 {
				t.Fatalf("validation: worked=%t, callbacks=%d, reports=%d, err=%v", worked, callbacks.Load(), reports.Load(), err)
			}
		})
	}
}
