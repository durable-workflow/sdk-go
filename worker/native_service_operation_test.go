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

// The caller workflow that recorded the Native 3.64.0 service-operation
// exports in testdata, with the same names and types. See
// testdata/README.md.
type svcOrder struct {
	OrderID string
	Amount  int64
}

type svcReceipt struct {
	Number string
	Amount int64
}

type svcCharge struct{ OrderID string }

type svcAdjustment struct{ Delta int64 }

type svcApproval struct{ By string }

type svcCallerInput struct {
	Case   string
	Target string
}

var (
	svcCaller  = dw.Workflow[svcCallerInput, string]("go295.caller")
	svcInvoice = dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "invoice")
	svcDecline = dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "decline")
	svcHold    = dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "hold")
	svcChargeO = dw.ServiceOperation[svcCharge, string]("pay", "invoices", "charge")
	svcAdjust  = dw.ServiceOperation[svcAdjustment, int64]("pay", "invoices", "adjust")
	svcApprove = dw.ServiceOperation[svcApproval, dw.Unit]("pay", "invoices", "approve")
	svcNotify  = dw.ServiceOperation[svcOrder, dw.Unit]("pay", "invoices", "notify")
	svcMissing = dw.ServiceOperation[svcOrder, dw.Unit]("pay", "invoices", "missing")

	svcCases = []string{"start", "signal-update", "activity", "failure", "accepted", "cancellation", "restart"}
)

func svcExport(name string, turns bool) string {
	if turns {
		return "testdata/native-3.64.0-service-operation-" + name + "-turns-export.json"
	}
	return "testdata/native-3.64.0-service-operation-" + name + "-export.json"
}

func svcFailure(err error) string {
	var failed *workflow.ServiceOperationError
	if errors.As(err, &failed) {
		return fmt.Sprintf("%s:%s/%s/%s(call=%t)", failed.Operation, failed.Status, failed.Outcome, failed.Type, failed.ServiceCallID != "")
	}
	return "error:" + err.Error()
}

// svcChange alters one call of the recorded workflow.
type svcChange struct {
	operation *dw.ServiceOperationRef[svcOrder, svcReceipt]
	order     *svcOrder
	options   *workflow.ServiceOperationOptions
}

func svcCallerWorkflow(change func(*svcChange)) func(workflow.Context, svcCallerInput) (string, error) {
	return func(ctx workflow.Context, in svcCallerInput) (string, error) {
		inBilling := workflow.ServiceOperationOptions{Namespace: "billing"}
		invoice := svcInvoice
		order := svcOrder{OrderID: "o-1", Amount: 1200}
		if change != nil {
			change(&svcChange{operation: &invoice, order: &order, options: &inBilling})
		}
		switch in.Case {
		case "start":
			result, err := workflow.CallServiceOperation(ctx, invoice, order, inBilling)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("receipt=%s amount=%d completed=%t status=%s binding=%s linked=%t call=%t",
				result.Value.Number, result.Value.Amount, result.Completed, result.Status, result.BindingKind,
				result.LinkedWorkflowID != "", result.ServiceCallID != ""), nil
		case "signal-update":
			options := inBilling
			options.TargetWorkflowID = in.Target
			total, err := workflow.CallServiceOperation(ctx, svcAdjust, svcAdjustment{Delta: 50}, options)
			if err != nil {
				return "", err
			}
			approved, err := workflow.CallServiceOperation(ctx, svcApprove, svcApproval{By: "caller"}, options)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("total=%d binding=%s approved=%s binding=%s", total.Value, total.BindingKind, approved.Status, approved.BindingKind), nil
		case "activity":
			result, err := workflow.CallServiceOperation(ctx, svcChargeO, svcCharge{OrderID: "o-3"}, inBilling)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("charge=%s binding=%s", result.Value, result.BindingKind), nil
		case "failure":
			var results []string
			if _, err := workflow.CallServiceOperation(ctx, svcDecline, svcOrder{OrderID: "o-4"}, inBilling); err != nil {
				results = append(results, svcFailure(err))
			}
			if _, err := workflow.CallServiceOperation(ctx, svcNotify, svcOrder{OrderID: "o-4"}, inBilling); err != nil {
				results = append(results, svcFailure(err))
			}
			if _, err := workflow.CallServiceOperation(ctx, svcMissing, svcOrder{OrderID: "o-4"}, inBilling); err != nil {
				results = append(results, svcFailure(err))
			}
			return strings.Join(results, " "), nil
		case "accepted":
			options := inBilling
			options.WaitFor = workflow.ServiceOperationWaitAccepted
			if change != nil {
				change(&svcChange{options: &options})
			}
			result, err := workflow.CallServiceOperation(ctx, svcInvoice, svcOrder{OrderID: "o-5", Amount: 10}, options)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("completed=%t status=%s binding=%s call=%t", result.Completed, result.Status, result.BindingKind, result.ServiceCallID != ""), nil
		case "cancel":
			_, err := workflow.CallServiceOperation(ctx, svcHold, svcOrder{OrderID: "o-6"}, inBilling)
			var cancelled *workflow.CancellationError
			if errors.As(err, &cancelled) {
				return "", err
			}
			if err != nil {
				return "", err
			}
			return "", errors.New("hold completed without cancellation")
		case "restart":
			future, err := workflow.PrepareServiceOperation(svcHold, svcOrder{OrderID: "o-7", Amount: 7}, inBilling)
			if err != nil {
				return "", err
			}
			result, err := future.Get(ctx)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("receipt=%s amount=%d", result.Value.Number, result.Value.Amount), nil
		}
		return "", fmt.Errorf("unknown case %q", in.Case)
	}
}

func svcRegistry(t *testing.T, change func(*svcChange)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, svcCaller, svcCallerWorkflow(change)); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func readSvcExport(t *testing.T, name string, turns bool) []byte {
	t.Helper()
	export, err := os.ReadFile(svcExport(name, turns))
	if err != nil {
		t.Fatal(err)
	}
	return export
}

func TestNativeServiceOperationExportsReplay(t *testing.T) {
	registry := svcRegistry(t, nil)
	for _, name := range svcCases {
		for _, turns := range []bool{false, true} {
			t.Run(svcExport(name, turns), func(t *testing.T) {
				if err := ReplayExport(t.Context(), registry, readSvcExport(t, name, turns)); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// Every workflow task of a recorded caller, replayed live from the history
// it claimed, authors the command its completion recorded next. The restart
// export's second task is the one a fresh worker ran after the first worker
// was killed with the call open.
func TestNativeServiceOperationClaimsReplayTheirRecordedCommands(t *testing.T) {
	for _, name := range svcCases {
		t.Run(name, func(t *testing.T) {
			fixture := loadClaimFixture(t, svcExport(name, false), svcRegistry(t, nil))
			fixture.options.serviceOperations = true
			history := fixture.history
			for end := 2; end < len(history); end++ {
				next := history[end]
				var want string
				switch {
				case next.Kind == "ServiceCallStarted" || (strings.HasPrefix(next.Kind, "ServiceCall") && opensRecordedCall(t, history[:end], next)):
					want = serviceOperationCommand
				case next.Kind == "WorkflowCompleted":
					want = "complete_workflow"
				default:
					continue
				}
				if history[end-1].Kind == "CooperativeCancellationRequested" {
					continue
				}
				result := fixture.replay(t, end, nil)
				if result.err != nil || result.command == nil || result.command.Type != want {
					t.Fatalf("claim after event %d: command %+v, err %v; want %s", end, result.command, result.err, want)
				}
				if want == serviceOperationCommand {
					var recorded serviceCallEvent
					if err := json.Unmarshal(next.Payload, &recorded); err != nil {
						t.Fatal(err)
					}
					fields := result.command.serviceOperationFields
					if fields == nil || fields.Endpoint != recorded.Endpoint || fields.Operation != recorded.Operation ||
						fields.Namespace != recorded.Surface.Namespace || fields.WaitFor != recorded.WaitFor {
						t.Fatalf("claim after event %d authored %+v, history records %+v", end, fields, recorded)
					}
				}
			}
		})
	}
}

// opensRecordedCall reports whether a terminal ServiceCall event at the end
// of prefix admitted its call rather than closing an open one.
func opensRecordedCall(t *testing.T, prefix []historyEvent, event historyEvent) bool {
	t.Helper()
	var recorded serviceCallEvent
	if err := json.Unmarshal(event.Payload, &recorded); err != nil {
		t.Fatal(err)
	}
	for _, earlier := range prefix {
		var admission serviceCallEvent
		if strings.HasPrefix(earlier.Kind, "ServiceCall") && json.Unmarshal(earlier.Payload, &admission) == nil &&
			admission.Sequence == recorded.Sequence {
			return false
		}
	}
	return true
}

func TestServiceOperationReplayRefusesAChangedCall(t *testing.T) {
	for name, change := range map[string]func(*svcChange){
		"endpoint": func(call *svcChange) {
			if call.operation != nil {
				*call.operation = dw.ServiceOperation[svcOrder, svcReceipt]("payments", "invoices", "invoice")
			}
		},
		"operation": func(call *svcChange) {
			if call.operation != nil {
				*call.operation = dw.ServiceOperation[svcOrder, svcReceipt]("pay", "invoices", "decline")
			}
		},
		"request": func(call *svcChange) {
			if call.order != nil {
				call.order.Amount++
			}
		},
		"namespace":     func(call *svcChange) { call.options.Namespace = "ledger" },
		"own namespace": func(call *svcChange) { call.options.Namespace = "" },
		"wait":          func(call *svcChange) { call.options.WaitFor = workflow.ServiceOperationWaitAccepted },
	} {
		t.Run(name, func(t *testing.T) {
			err := ReplayExport(t.Context(), svcRegistry(t, change), readSvcExport(t, "start", false))
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
				t.Fatalf("changed service operation replayed with %v", err)
			}
		})
	}
	t.Run("accepted wait", func(t *testing.T) {
		change := func(call *svcChange) {
			if call.operation == nil {
				call.options.WaitFor = workflow.ServiceOperationWaitCompleted
			}
		}
		err := ReplayExport(t.Context(), svcRegistry(t, change), readSvcExport(t, "accepted", false))
		var mismatch *ShapeMismatch
		if !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_detail_mismatch" {
			t.Fatalf("changed wait replayed with %v", err)
		}
	})
}

func TestServiceOperationReplayRefusesChangedHistory(t *testing.T) {
	registry := svcRegistry(t, nil)
	for _, test := range []struct {
		name  string
		file  string
		event string
		edit  func(event map[string]any)
		want  string
	}{
		{"outcome of another call", "start", "ServiceCallCompleted", func(event map[string]any) {
			event["payload"].(map[string]any)["service_call_id"] = "01other"
			event["payload"].(map[string]any)["service_call"].(map[string]any)["service_call_id"] = "01other"
		}, "differs from its recorded admission"},
		{"outcome for another operation", "start", "ServiceCallCompleted", func(event map[string]any) {
			event["payload"].(map[string]any)["operation_name"] = "decline"
		}, "differs from its recorded admission"},
		{"completion with a failed status", "start", "ServiceCallCompleted", func(event map[string]any) {
			event["payload"].(map[string]any)["status"] = "failed"
		}, "disagrees with its status"},
		{"cancellation with a failed status", "cancellation", "ServiceCallCancelled", func(event map[string]any) {
			event["payload"].(map[string]any)["status"] = "failed"
		}, "disagrees with its status"},
		{"admission without a call ID", "start", "ServiceCallStarted", func(event map[string]any) {
			delete(event["payload"].(map[string]any), "service_call_id")
		}, "invalid recorded service call event"},
		{"conflicting call IDs", "start", "ServiceCallStarted", func(event map[string]any) {
			event["payload"].(map[string]any)["service_call"].(map[string]any)["service_call_id"] = "01other"
		}, "invalid recorded service call event"},
		{"request by reference", "start", "ServiceCallStarted", func(event map[string]any) {
			event["payload"].(map[string]any)["request_payload"] = map[string]any{"codec": "avro", "external_payload": map[string]any{"id": "x"}}
		}, "inline Avro payload"},
		{"result of another type", "start", "ServiceCallCompleted", func(event map[string]any) {
			event["payload"].(map[string]any)["response_payload"] = map[string]any{"codec": "avro", "blob": "wwHioz3/VYAiNwSsAg=="}
		}, "cannot decode Avro long"},
		{"scheduled after commit", "start", "ServiceCallStarted", func(event map[string]any) {
			event["type"] = "ServiceOperationScheduled"
		}, "ServiceOperationScheduled"},
		{"admission without its outcome", "start", "ServiceCallCompleted", func(event map[string]any) {
			event["type"] = "RepairRequested"
			event["payload"] = map[string]any{}
		}, ""},
		{"outcome after an accepted admission", "accepted", "WorkflowCompleted", func(event map[string]any) {
			event["type"] = "ServiceCallCompleted"
		}, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := editPortableEvents(t, readSvcExport(t, test.file, false), func(events []map[string]any) {
				for _, event := range events {
					if event["type"] == test.event {
						test.edit(event)
						return
					}
				}
				t.Fatalf("export has no %s event", test.event)
			})
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil || (test.want != "" && !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("changed history replayed with %v, want %q", err, test.want)
			}
		})
	}
}

func svcCallHandler(options workflow.ServiceOperationOptions) registeredHandler[workflow.Context] {
	return bindHandler(RegistrationSite{}, func(ctx workflow.Context, order svcOrder) (string, error) {
		_, err := workflow.CallServiceOperation(ctx, svcInvoice, order, options)
		return "", err
	})
}

func TestServiceOperationCommand(t *testing.T) {
	input, err := avro.Marshal(svcOrder{OrderID: "o-1", Amount: 5})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	start := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	t.Run("advertised", func(t *testing.T) {
		options := workflow.ServiceOperationOptions{
			Namespace: "billing", WaitFor: workflow.ServiceOperationWaitAccepted, WaitTimeout: 30 * time.Second,
			IdempotencyKey: "order-1", TargetWorkflowID: "ledger-1", TargetRunID: "run-1", TaskQueue: "invoices",
			BusinessKey: "order-1", DuplicateStartPolicy: workflow.ServiceOperationReturnExistingActive,
			Labels: map[string]string{"team": "billing"}, Memo: map[string]any{"note": "first"},
			SearchAttributes: map[string]any{"Region": "eu"}, Metadata: map[string]string{"trace": "t-1"},
		}
		result, _ := runWorkflowReplay(t.Context(), history, start, input, svcCallHandler(options), replayOptions{serviceOperations: true})
		if result.err != nil || result.command == nil {
			t.Fatalf("result = %+v", result)
		}
		wire, err := json.Marshal(result.command)
		if err != nil {
			t.Fatal(err)
		}
		var command map[string]any
		if err := json.Unmarshal(wire, &command); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"type": "start_service_operation", "endpoint_name": "pay", "service_name": "invoices", "operation_name": "invoice",
			"namespace": "billing", "mode_override": "sync", "wait_for": "accepted", "wait_timeout_seconds": float64(30),
			"idempotency_key": "order-1", "target_workflow_instance_id": "ledger-1", "target_workflow_run_id": "run-1",
			"queue": "invoices", "business_key": "order-1", "duplicate_start_policy": "return_existing_active",
			"labels": map[string]any{"team": "billing"}, "memo": map[string]any{"note": "first"},
			"search_attributes": map[string]any{"Region": "eu"},
			"metadata":          map[string]any{"caller_sdk_language": "sdk-go", "trace": "t-1"},
		}
		request, _ := command["request_payload"].(map[string]any)
		delete(command, "request_payload")
		if fmt.Sprint(command) != fmt.Sprint(want) || request["codec"] != "avro" {
			t.Fatalf("wire command %s", wire)
		}
		arguments, err := avro.DecodeBlob(request["blob"].(string))
		if err != nil {
			t.Fatal(err)
		}
		var decoded []svcOrder
		if err := arguments.Decode(&decoded); err != nil || len(decoded) != 1 || decoded[0] != (svcOrder{OrderID: "o-1", Amount: 5}) {
			t.Fatalf("request %+v, %v", decoded, err)
		}
	})
	t.Run("defaults", func(t *testing.T) {
		result, _ := runWorkflowReplay(t.Context(), history, start, input, svcCallHandler(workflow.ServiceOperationOptions{}), replayOptions{serviceOperations: true})
		if result.err != nil || result.command == nil {
			t.Fatalf("result = %+v", result)
		}
		wire, _ := json.Marshal(result.command)
		var command map[string]json.RawMessage
		if err := json.Unmarshal(wire, &command); err != nil {
			t.Fatal(err)
		}
		if len(command) != 8 || string(command["mode_override"]) != `"sync"` || string(command["wait_for"]) != `"completed"` ||
			string(command["metadata"]) != `{"caller_sdk_language":"sdk-go"}` {
			t.Fatalf("wire command %s", wire)
		}
	})
	t.Run("not advertised", func(t *testing.T) {
		result, _ := runWorkflowReplay(t.Context(), history, start, input, svcCallHandler(workflow.ServiceOperationOptions{}), replayOptions{})
		var unavailable *workflow.ServiceOperationsUnavailableError
		if result.command != nil || !errors.As(result.err, &unavailable) || result.workflowReturnedError {
			t.Fatalf("result = %+v", result)
		}
	})
	for name, options := range map[string]workflow.ServiceOperationOptions{
		"wait":         {WaitFor: "never"},
		"timeout":      {WaitTimeout: 61 * time.Second},
		"fraction":     {WaitTimeout: 1500 * time.Millisecond},
		"policy":       {DuplicateStartPolicy: "replace"},
		"namespace":    {Namespace: " billing"},
		"metadata":     {Metadata: map[string]string{"workflow_sequence": "9"}},
		"empty key":    {Metadata: map[string]string{"": "x"}},
		"search value": {SearchAttributes: map[string]any{"bad": func() {}}},
	} {
		t.Run(name, func(t *testing.T) {
			result, _ := runWorkflowReplay(t.Context(), history, start, input, svcCallHandler(options), replayOptions{serviceOperations: true})
			if !result.workflowReturnedError || result.err == nil || !strings.Contains(result.err.Error(), "service operation") {
				t.Fatalf("invalid call produced %+v", result)
			}
		})
	}
}

// Native's scope guard refuses a service call as a scope member, so the
// workflow gets the refusal before anything is sent.
func TestServiceOperationRefusesACancellationScope(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	result := runScopeWorkflow(t, history, replayOptions{cooperativeCancellation: true, cancellationScopes: scopeCapability(), serviceOperations: true},
		func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallServiceOperation(ctx, svcInvoice, svcOrder{OrderID: "o-1"}, workflow.ServiceOperationOptions{})
			return err
		})
	var refused *workflow.CancellationScopeError
	if !errors.As(result.err, &refused) || refused.Reason != workflow.CancellationScopeMemberNotSupported ||
		!result.workflowReturnedError || result.command != nil {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}

func TestServiceOperationFuturesStayOutOfGroups(t *testing.T) {
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(svcOrder{OrderID: "o-1"})
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]func(workflow.Context) error{
		"all": func(ctx workflow.Context) error {
			future, err := workflow.PrepareServiceOperation(svcInvoice, svcOrder{OrderID: "o-1"}, workflow.ServiceOperationOptions{})
			if err != nil {
				return err
			}
			_, err = workflow.All(ctx, future)
			return err
		},
		"select": func(ctx workflow.Context) error {
			future, err := workflow.PrepareServiceOperation(svcInvoice, svcOrder{OrderID: "o-1"}, workflow.ServiceOperationOptions{})
			if err != nil {
				return err
			}
			_, err = workflow.Select(ctx, future, workflow.PrepareTimer(time.Second))
			return err
		},
		"parallel": func(ctx workflow.Context) error {
			_, err := workflow.Parallel(ctx, func(ctx workflow.Context) (string, error) {
				_, err := workflow.CallServiceOperation(ctx, svcInvoice, svcOrder{OrderID: "o-1"}, workflow.ServiceOperationOptions{})
				return "", err
			})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ svcOrder) (string, error) { return "", body(ctx) })
			result, _ := runWorkflowReplay(t.Context(), history, time.Now(), input, handler, replayOptions{serviceOperations: true})
			if result.err == nil || (result.command != nil && result.command.Type == serviceOperationCommand) {
				t.Fatalf("grouped service operation produced %+v", result)
			}
		})
	}
}

func TestServiceOperationRefusesPayloadProtection(t *testing.T) {
	registration := &Registration{payloadCodec: payload.Codec{Protector: &commandPayloadProtector{}}}
	err := registration.prepareWorkflowCommands([]workflowCommand{{
		Type: serviceOperationCommand,
		serviceOperationFields: &serviceOperationFields{Endpoint: "pay", Service: "invoices", Operation: "invoice",
			Request: &avroEnvelope{Codec: "avro", Blob: "AA=="}, Mode: "sync", WaitFor: "completed"},
	}})
	var refusal *avro.Error
	if !errors.As(err, &refusal) || refusal.Code != avro.CodePayloadEnvelopeUnsupported {
		t.Fatalf("protected service operation = %v", err)
	}
}

func TestServiceOperationCapability(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"supported_workflow_task_commands":["start_timer","start_service_operation"]}`: true,
		`{"supported_workflow_task_commands":["start_timer"]}`:                           false,
		`{}`: false,
	} {
		var capabilities workerSelectionCapabilities
		if err := json.Unmarshal([]byte(raw), &capabilities); err != nil {
			t.Fatal(err)
		}
		if got := capabilities.supportsServiceOperations(); got != want {
			t.Errorf("%s: %v, want %v", raw, got, want)
		}
	}
}

func TestServiceOperationCancellationReceipt(t *testing.T) {
	claim := &workflowClaim{TaskID: "task-1", RunID: "run-1"}
	waiting := false
	receipt := cancellationDeliveryReceipt{
		Delivered: &waiting, Released: true, TaskID: "task-1", RunID: "run-1",
		Reason: "cancellation_waiting_for_service_operation",
	}
	if err := receipt.check(claim, "request-1", cancellationBoundary{Operation: 1, Kind: serviceOperationKind}); err != nil {
		t.Fatal(err)
	}
	if err := receipt.check(claim, "request-1", cancellationBoundary{Operation: 1, Kind: "child"}); err == nil {
		t.Fatal("a service-operation wait was accepted for a child boundary")
	}
	if !(cancellationBoundary{Operation: 1, Kind: serviceOperationKind}).supported() {
		t.Fatal("service_operation is not a supported cancellation boundary")
	}
}
