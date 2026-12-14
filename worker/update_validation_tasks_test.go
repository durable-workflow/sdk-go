package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

func TestProtectedSignalValidationChecksInputWithoutRunningHandler(t *testing.T) {
	type input struct{ Amount int64 }
	handler := bindHandler(RegistrationSite{}, func(workflow.Context, input) (durableworkflow.Unit, error) {
		t.Error("validation invoked the signal handler")
		return durableworkflow.Unit{}, nil
	})
	for _, test := range []struct {
		name    string
		value   avro.Value
		plain   bool
		outcome string
		reason  string
	}{
		{name: "valid protected", value: avro.Map(map[string]avro.Value{"Amount": avro.Long(49)}), outcome: "approved"},
		{name: "wrong Go type", value: avro.String("private input"), outcome: "rejected", reason: "invalid_signal_arguments"},
		{name: "plain frames cannot be approved", value: avro.Map(nil), plain: true, outcome: "failed", reason: "protected_signal_validation_failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
			codec := payload.Codec{Protector: &protector, AllowPlainRead: true}
			blob, err := avro.EncodeBlob(avro.Array(test.value))
			if err != nil {
				t.Fatal(err)
			}
			if !test.plain {
				blob = protector.frame(t, payload.SignalInput, blob)
			}
			arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: blob})
			if err != nil {
				t.Fatal(err)
			}
			claim := updateValidationClaim{
				updateValidationFence: updateValidationFence{LeaseOwner: "worker", Attempt: 2},
				workflowObservation:   workflowObservation{Run: "original-run", Workflow: "flow", Codec: "avro"},
				ID:                    "signal-task", Kind: "update_validation", Queue: "queue", Namespace: replayFixtureNamespace, Lease: time.Now().Add(time.Minute),
				SignalName: "notify", Signal: &protectedSignalValidation{Contract: goSignalContract("notify")}, SignalArguments: arguments,
			}
			var reports atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == updateValidationPath+"/poll" {
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
					return
				}
				var report struct {
					updateValidationFence
					Token   string                   `json:"registration_token"`
					Failure *updateValidationFailure `json:"failure"`
				}
				if err := json.NewDecoder(r.Body).Decode(&report); err != nil || report.updateValidationFence != claim.updateValidationFence ||
					report.Token != "current-registration" {
					t.Error("signal verdict changed the claim fence")
				}
				action := "approve"
				if test.reason != "" {
					action = "reject"
					if report.Failure == nil || report.Failure.Reason != test.reason {
						t.Error("rejection omitted the fixed diagnostic")
					}
				} else if report.Failure != nil {
					t.Error("approval included a failure")
				}
				if r.URL.Path != updateValidationPath+"/signal-task/"+action {
					t.Errorf("unexpected signal verdict route: %s", r.URL.Path)
				}
				reports.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{"update_validation_task_id": claim.ID, "update_id": claim.ID,
					"update_validation_attempt": claim.Attempt, "outcome": test.outcome})
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL, Namespace: replayFixtureNamespace})
			if err != nil {
				t.Fatal(err)
			}
			registration := Registration{
				http: client, workerID: "worker", token: "current-registration", taskQueue: "queue", namespace: replayFixtureNamespace,
				protectedSignals: true, payloadCodec: codec, validationSlot: make(chan struct{}, 1),
				signals: map[string]map[string]registeredHandler[workflow.Context]{"flow": {"notify": handler}},
			}
			if worked, err := registration.RunOneUpdateValidation(t.Context()); err != nil || !worked || reports.Load() != 1 {
				t.Fatalf("signal validation: worked=%t, reports=%d, err=%v", worked, reports.Load(), err)
			}
		})
	}
}

func TestRunOneUpdateValidationUsesFrozenStateAndFencesVerdict(t *testing.T) {
	type stateKey struct{}
	type input struct{ Value int64 }
	for _, test := range []struct {
		name            string
		value           int64
		owner           string
		action          string
		protected       bool
		typeOnly        bool
		changedContract bool
		reason          string
	}{
		{name: "approve", value: 20, owner: "worker", action: "approve"},
		{name: "reject", value: 7, owner: "worker", action: "reject"},
		{name: "different owner", value: 20, owner: "another-worker"},
		{name: "protected approval", value: 20, owner: "worker", action: "approve", protected: true},
		{name: "protected rejection uses fixed diagnostic", value: 7, owner: "worker", action: "reject", protected: true, reason: "update_validator_rejected"},
		{name: "protected type-only approval", value: 7, owner: "worker", action: "approve", protected: true, typeOnly: true},
		{name: "changed retained contract", value: 20, owner: "worker", action: "reject", protected: true, changedContract: true, reason: "update_validation_worker_failed"},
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
			if !test.typeOnly {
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
			}
			declaration, err := registry.declaration()
			if err != nil {
				t.Fatal(err)
			}
			validators := declaration.Commands[flow.Name()].UpdateValidators
			if (!test.typeOnly && (len(validators) != 1 || validators[0] != update.Name())) ||
				(test.typeOnly && len(validators) != 0) {
				t.Fatalf("declared validators = %v", validators)
			}
			blob := encodeHistoryValue(t, []any{input{Value: test.value}})
			claim := updateValidationClaim{
				updateValidationFence: updateValidationFence{LeaseOwner: test.owner, Attempt: 2},
				workflowObservation: workflowObservation{Run: base.RunID, Workflow: base.Type, Codec: base.PayloadCodec,
					WorkflowArguments: base.Arguments, History: base.Events, LastSequence: base.LastSequence, Clock: base.Clock},
				ID: "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
				Queue: "queue", Lease: base.LeaseExpires,
				Arguments: json.RawMessage(`"` + blob + `"`),
			}
			var codec payload.Codec
			if test.protected {
				protector := replayFixtureProtector{frames: make(map[payload.Boundary][]byte)}
				codec = payload.Codec{Protector: &protector, AllowPlainRead: true}
				claim.Namespace = replayFixtureNamespace
				requiresValidator := !test.typeOnly
				claim.Protected = &protectedUpdateValidation{Contract: goProtectedUpdateContract(update.Name()), RequireValidator: &requiresValidator}
				if test.changedContract {
					claim.Protected.Contract.Parameters[0].AllowsNull = false
				}
				claim.Arguments = json.RawMessage(`"` + protector.frame(t, payload.UpdateInput, blob) + `"`)
				if test.typeOnly {
					claim.History = nil
				}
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
					message := "value must exceed 10"
					switch test.reason {
					case "update_validator_rejected":
						message = "The protected update validator rejected the request."
					case "update_validation_worker_failed":
						outcome = "failed"
						message = "Protected update validation failed."
					}
					if body.Failure == nil || body.Failure.Message != message || body.Failure.Reason != test.reason {
						t.Error("unexpected validation diagnostic")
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
				namespace: claim.Namespace, payloadCodec: codec, protectedUpdates: test.protected, updates: declaration.UpdateHandlers,
				validationSlot: make(chan struct{}, 1), workflows: declaration.WorkflowHandlers, validators: declaration.UpdateValidators}
			worked, err := registration.RunOneUpdateValidation(t.Context())
			if test.action == "" {
				if !worked || err == nil || callbacks.Load() != 0 || reports.Load() != 0 {
					t.Fatalf("foreign claim ran: worked=%t, callbacks=%d, reports=%d, err=%v", worked, callbacks.Load(), reports.Load(), err)
				}
				return
			}
			wantCallbacks := int32(1)
			if test.typeOnly || test.changedContract {
				wantCallbacks = 0
			}
			if !worked || err != nil || callbacks.Load() != wantCallbacks || reports.Load() != 1 {
				t.Fatalf("validation: worked=%t, callbacks=%d, reports=%d, err=%v", worked, callbacks.Load(), reports.Load(), err)
			}
		})
	}
}

// #334: Native projects turns onto validation tasks for any flag reader once
// the run has a turn row. A history that needs no turn plan must replay plain,
// as its workflow tasks do, so the validator still runs.
func TestUpdateValidationReplaysPlainHistoryUnderAnUnneededTurnProjection(t *testing.T) {
	type stateKey struct{}
	type input struct{ Value int64 }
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
		return durableworkflow.Unit{}, nil
	}); err != nil {
		t.Fatal(err)
	}
	var callbacks atomic.Int32
	if err := RegisterUpdateValidator(&registry, flow, update, func(ctx workflow.ReadOnlyContext, in input) error {
		callbacks.Add(1)
		limit, _ := ctx.Value(stateKey{}).(int64)
		return validateAbove(in.Value, limit)
	}); err != nil {
		t.Fatal(err)
	}
	declaration, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	registration := Registration{
		updates: declaration.UpdateHandlers, workflows: declaration.WorkflowHandlers, validators: declaration.UpdateValidators,
		turnHistory: true, flagReader: true, childTurnInputs: true,
	}
	end := base.LastSequence
	for _, test := range []struct {
		value int64
		want  string
	}{{value: 20, want: "approved"}, {value: 7, want: "value must exceed 10"}} {
		claim := updateValidationClaim{
			workflowObservation: workflowObservation{Run: base.RunID, Workflow: base.Type, Codec: base.PayloadCodec,
				WorkflowArguments: base.Arguments, History: base.Events, LastSequence: base.LastSequence, Clock: base.Clock,
				workflowTurnProjection: workflowTurnProjection{
					Turns:  []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}},
					Inputs: []workflowTaskTurnInput{},
				}},
			ID: "validation-1", UpdateID: "validation-1", Kind: "update_validation", Name: update.Name(),
			Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{input{Value: test.value}}) + `"`),
		}
		failure, fault, abandoned := registration.executeUpdateValidation(t.Context(), &claim)
		if fault != nil || abandoned {
			t.Fatalf("validation refused a turn projection it does not need: %v, abandoned=%t", fault, abandoned)
		}
		got := "approved"
		if failure != nil {
			got = failure.Message
		}
		if got != test.want {
			t.Fatalf("value %d: validation verdict = %q, want %q", test.value, got, test.want)
		}
	}
	if callbacks.Load() != 2 {
		t.Fatalf("validator ran %d times, want 2", callbacks.Load())
	}
}

func validateAbove(value, limit int64) error {
	if value <= limit {
		return fmt.Errorf("value must exceed %d", limit)
	}
	return nil
}
