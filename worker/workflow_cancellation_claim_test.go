package worker

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestWorkflowCancellationUsesCanonicalDeliveryOnTheClaim(t *testing.T) {
	tests := []struct {
		name             string
		alreadyDelivered bool
		replacedAttempt  bool
		lostReply        bool
		missingDelivery  bool
		wrongTask        bool
		refused          bool
		wantError        string
	}{
		{name: "durable delivery"},
		{name: "recover a lost acknowledgement", lostReply: true},
		{name: "replacement replays one recorded delivery", alreadyDelivered: true, replacedAttempt: true},
		{name: "receipt alone does not deliver", missingDelivery: true, wantError: "lacks matching committed history"},
		{name: "delivery attributed to another attempt", wrongTask: true, wantError: "lacks matching committed history"},
		{name: "stale attempt cannot deliver", refused: true, wantError: "workflow_task_attempt_mismatch"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claim, pending, delivered, observation := cancellationClaimFixture(t, test.alreadyDelivered, test.wrongTask)
			if test.replacedAttempt {
				claim.Attempt++
			}
			var refreshes, deliveries, completions, cleanups atomic.Int32
			worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
				var cancelled *workflow.CancellationError
				err := workflow.Sleep(ctx, 600*time.Second)
				if !errors.As(err, &cancelled) {
					return dw.Unit{}, err
				}
				if cancelled.RequestID != observation.ID || !ctx.Now().Equal(delivered[len(delivered)-1].Recorded) {
					return dw.Unit{}, errors.New("cancellation uses the wrong identity or clock")
				}
				cleanups.Add(1)
				return dw.Unit{}, err
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/history":
					var body struct {
						workflowFence
						Token string `json:"next_history_page_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence || body.Token != observation.Refresh {
						t.Errorf("wrong history fence or cursor: %+v, %v", body, err)
					}
					refreshes.Add(1)
					history := pending
					if test.alreadyDelivered || (deliveries.Load() != 0 && !test.missingDelivery) {
						history = delivered
					}
					last := len(history)
					_ = json.NewEncoder(w).Encode(workflowHistoryResponse{
						TaskID: claim.TaskID, Attempt: claim.Attempt, LastSequence: &last, workflowHistoryPage: workflowHistoryPage{Events: history},
					})
				case workflowFixturePath + "/deliver-cancellation":
					var body struct {
						workflowFence
						RequestID string `json:"request_id"`
						cancellationBoundary
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
						body.workflowFence != claim.workflowFence || body.RequestID != observation.ID ||
						body.cancellationBoundary != (cancellationBoundary{Operation: 1, Kind: "timer"}) {
						t.Errorf("wrong delivery fence or boundary: %+v, %v", body, err)
					}
					if deliveries.Add(1) != 1 || refreshes.Load() != 1 || cleanups.Load() != 0 {
						t.Error("delivery ran outside the pending claim's replay")
					}
					if test.refused {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"reason":"workflow_task_attempt_mismatch"}`))
						return
					}
					if test.lostReply {
						panic(http.ErrAbortHandler)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"delivered": true, "task_id": claim.TaskID, "workflow_run_id": claim.RunID,
						"request_id": body.RequestID, "sequence": body.Operation, "call_kind": body.Kind,
						"sequence_span": 1, "operation_sequence": nil, "operation_sequence_span": 1, "reason": nil,
					})
				case workflowFixturePath + "/complete":
					var body struct {
						workflowFence
						Commands []workflowCommand `json:"commands"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence ||
						len(body.Commands) != 1 || body.Commands[0].Type != "complete_workflow" || cleanups.Load() != 1 {
						t.Errorf("wrong completion fence or cleanup: %+v, %v", body, err)
					}
					completions.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
						"outcome": "completed", "recorded": true,
					})
				default:
					t.Errorf("unexpected cancellation workflow request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}, workflowTurnsProtocol)
			worker.workflowCancellation = true
			worked, err := worker.RunOneWorkflow(t.Context())
			if !worked {
				t.Fatal("worker did not process the cancellation claim")
			}
			wantRefreshes, wantDeliveries := int32(2), int32(1)
			if test.alreadyDelivered {
				wantRefreshes, wantDeliveries = 1, 0
			} else if test.refused {
				wantRefreshes = 1
			}
			if refreshes.Load() != wantRefreshes || deliveries.Load() != wantDeliveries {
				t.Fatalf("got %d refreshes and %d deliveries", refreshes.Load(), deliveries.Load())
			}
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) || cleanups.Load() != 0 || completions.Load() != 0 {
					t.Fatalf("invalid delivery reached cleanup or completion: %v, cleanups=%d completions=%d", err, cleanups.Load(), completions.Load())
				}
			} else if err != nil || cleanups.Load() != 1 || completions.Load() != 1 {
				t.Fatalf("recorded cancellation did not complete once: %v, cleanups=%d completions=%d", err, cleanups.Load(), completions.Load())
			}
		})
	}
}

func TestCancellationReleaseReceiptRequiresTheClaimAndWait(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	intent := cancellationBoundary{Operation: 2, Kind: "child"}
	delivered := false
	receipt := cancellationDeliveryReceipt{
		Delivered: &delivered, Released: true, TaskID: claim.TaskID, RunID: claim.RunID,
		Reason: "cancellation_waiting_for_child",
	}
	if err := receipt.check(&claim, "cancellation", intent); err != nil {
		t.Fatal(err)
	}
	testcases := []cancellationDeliveryReceipt{receipt, receipt, receipt, receipt}
	testcases[0].Released = false
	testcases[1].RunID = "another-run"
	testcases[2].Reason = "cancellation_waiting_for_activity"
	testcases[3].RequestID = "uncommitted-request"
	for _, wrong := range testcases {
		if err := wrong.check(&claim, "cancellation", intent); err == nil {
			t.Errorf("accepted inconsistent release receipt: %+v", wrong)
		}
	}
}

func cancellationClaimFixture(t *testing.T, alreadyDelivered, wrongTask bool) (workflowClaim, []historyEvent, []historyEvent, cancellationObservation) {
	t.Helper()
	body, err := os.ReadFile("../testdata/replay-regressions/cooperative-cancellation-timer.json")
	if err != nil {
		t.Fatal(err)
	}
	var bundle exportedHistoryBundle
	if err := json.Unmarshal(body, &bundle); err != nil {
		t.Fatal(err)
	}
	claim := newWorkflowClaimFixture(t)
	claim.RunID, claim.Clock.RunID, claim.Clock.Start = bundle.Workflow.RunID, bundle.Workflow.RunID, bundle.Workflow.StartedAt
	var events []historyEvent
	for _, event := range bundle.Events[:6] {
		event.Kind = event.Type
		events = append(events, event.historyEvent)
	}
	original, err := readCancellationHistory(events, claim.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(events[5].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	payload["task"] = cancellationTask{ID: claim.TaskID, Attempt: claim.Attempt, LeaseOwner: claim.LeaseOwner}
	if wrongTask {
		payload["task"] = cancellationTask{ID: claim.TaskID, Attempt: claim.Attempt + 1, LeaseOwner: claim.LeaseOwner}
	}
	events[5].Payload, err = json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	observation := cancellationObservation{
		ID: original.cause.RequestID, RequestedAt: original.cause.RequestedAt, Deadline: original.cause.CleanupDeadline, Refresh: "MA==",
	}
	claim.Events = events[:4]
	if alreadyDelivered {
		claim.Events = events
		observation.Operation, observation.DeliveredAt = &original.Operation, &original.at
	}
	claim.LastSequence = len(claim.Events)
	claim.Cancellation, err = json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	return claim, events[:4], events, observation
}
