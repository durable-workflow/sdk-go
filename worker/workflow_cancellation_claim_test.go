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
	payloadcodec "go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

func TestDescendantCancellationBindsItsOwnAcceptanceTime(t *testing.T) {
	rootAt := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	acceptedAt := rootAt.Add(40 * time.Millisecond)
	deadline := rootAt.Add(time.Minute)
	context := map[string]any{
		"schema": cancellationContextSchema, "request_id": "child-request", "root_request_id": "root-request",
		"parent_request_id": "parent-request", "requested_at": rootAt, "cleanup_deadline_at": deadline,
	}
	command := map[string]any{
		"id": "child-request", "type": "request_cancellation", "resolved_run_id": "child-run", "accepted_at": acceptedAt,
	}
	event := historyEvent{
		ID: "child-cancellation", CommandID: "child-request", Sequence: 4,
		Kind: cancellationRequestedEvent, Recorded: acceptedAt.Add(time.Millisecond),
	}
	var err error
	event.Payload, err = json.Marshal(map[string]any{
		"workflow_run_id": "child-run", "workflow_command_id": "child-request", "command": command, "cancellation": context,
	})
	if err != nil {
		t.Fatal(err)
	}
	observation := cancellationObservation{ID: "child-request", RequestedAt: acceptedAt, Deadline: deadline}
	cancel, err := observation.readHistory([]historyEvent{event}, "child-run")
	if err != nil {
		t.Fatal(err)
	}
	if !cancel.cause.RequestedAt.Equal(rootAt) || cancel.rootID != "root-request" {
		t.Fatal("descendant lost its inherited cancellation context")
	}
	observation.RequestedAt = rootAt
	if _, err := observation.readHistory([]historyEvent{event}, "child-run"); err == nil {
		t.Fatal("descendant claim accepted the root request time in place of its own acceptance")
	}
}

func TestWorkflowCancellationUsesCanonicalDeliveryOnTheClaim(t *testing.T) {
	tests := []struct {
		name             string
		alreadyDelivered bool
		replacedAttempt  bool
		lostReply        bool
		missingDelivery  bool
		wrongTask        bool
		refused          bool
		tracked          bool
		changedTurn      bool
		appliedSignal    bool
		wantError        string
	}{
		{name: "durable delivery"},
		{name: "recover a lost acknowledgement", lostReply: true},
		{name: "replacement replays one recorded delivery", alreadyDelivered: true, replacedAttempt: true},
		{name: "receipt alone does not deliver", missingDelivery: true, wantError: "lacks matching committed history"},
		{name: "delivery attributed to another attempt", wrongTask: true, wantError: "lacks matching committed history"},
		{name: "stale attempt cannot deliver", refused: true, wantError: "workflow_task_attempt_mismatch"},
		{name: "tracked signal preserves its pending input", tracked: true},
		{name: "tracked replacement recovers the same delivery", tracked: true, alreadyDelivered: true, replacedAttempt: true},
		{name: "refresh cannot rewrite a closed turn", tracked: true, changedTurn: true, wantError: "changed the claimed turns"},
		{name: "refresh cannot apply the pending signal", tracked: true, appliedSignal: true, wantError: "changed the claimed turns"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			claim, pending, delivered, observation := cancellationClaimFixture(t, test.alreadyDelivered, test.wrongTask, test.tracked)
			if test.replacedAttempt {
				claim.Attempt++
			}
			kind := "timer"
			if test.tracked {
				kind = "signal"
			}
			var refreshes, deliveries, completions, cleanups atomic.Int32
			worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
				var cancelled *workflow.CancellationError
				var err error
				if test.tracked {
					_, err = workflow.AwaitSignal(ctx, dw.Signal[struct{ Value int }]("finish"))
				} else {
					err = workflow.Sleep(ctx, 600*time.Second)
				}
				if !errors.As(err, &cancelled) {
					if err == nil {
						err = errors.New("ordinary result reached the cancellation wait")
					}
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
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence {
						t.Errorf("wrong history fence: %+v, %v", body, err)
					}
					snapshot := workflowHistoryPage{Events: pending, workflowTurnProjection: claim.workflowTurnProjection}
					if test.alreadyDelivered || (deliveries.Load() != 0 && !test.missingDelivery) {
						snapshot.Events = delivered
					}
					last := len(snapshot.Events)
					if test.tracked {
						switch body.Token {
						case observation.Refresh:
							refreshes.Add(1)
							snapshot.Events = snapshot.Events[:2]
							snapshot.Turns = []workflowTaskTurn{}
							snapshot.Inputs = []workflowTaskTurnInput{}
							snapshot.Next = "turns"
						case "turns":
							snapshot.Events = []historyEvent{}
							snapshot.Next = "events"
							if deliveries.Load() != 0 && test.changedTurn {
								snapshot.Turns = append([]workflowTaskTurn(nil), snapshot.Turns...)
								changedEnd := 2
								snapshot.Turns[0].HistoryEnd = &changedEnd
							}
							if deliveries.Load() != 0 && test.appliedSignal {
								snapshot.Inputs = []workflowTaskTurnInput{*claim.PendingInput}
							}
						case "events":
							snapshot.Events = snapshot.Events[2:]
							snapshot.Turns = []workflowTaskTurn{}
							snapshot.Inputs = []workflowTaskTurnInput{}
						default:
							t.Errorf("unexpected tracked history cursor %q", body.Token)
						}
					} else {
						if body.Token != observation.Refresh {
							t.Errorf("unexpected history cursor %q", body.Token)
						}
						refreshes.Add(1)
					}
					_ = json.NewEncoder(w).Encode(workflowHistoryResponse{
						TaskID: claim.TaskID, Attempt: claim.Attempt, LastSequence: &last, workflowHistoryPage: snapshot,
					})
				case workflowFixturePath + "/deliver-cancellation":
					var body struct {
						workflowFence
						RequestID string `json:"request_id"`
						cancellationBoundary
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
						body.workflowFence != claim.workflowFence || body.RequestID != observation.ID ||
						body.cancellationBoundary != (cancellationBoundary{Operation: 1, Kind: kind}) {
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

func TestTrackedCancellationContinuesAfterACommittedPrefix(t *testing.T) {
	claim, pending, _, observation := cancellationClaimFixture(t, false, false, false)
	request := pending[len(pending)-1]
	request.Sequence = 3
	payload, err := json.Marshal(map[string]any{
		"sequence": 1, "result": avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, 7)},
	})
	if err != nil {
		t.Fatal(err)
	}
	prefix := historyEvent{Sequence: 4, Kind: "SideEffectRecorded", Recorded: request.Recorded.Add(time.Millisecond), Payload: payload}
	events := append(append([]historyEvent{}, pending[:2]...), request, prefix)
	cancellation, err := observation.readHistory(events, claim.RunID)
	if err != nil {
		t.Fatal(err)
	}

	previousEnd := 4
	claim.Turn = &workflowTaskTurn{Sequence: 2, HistoryStart: previousEnd}
	claim.ResumeKind = "cancellation_request"
	claim.ResumeSourceID = observation.ID
	history := workflowHistoryPage{Events: events, workflowTurnProjection: workflowTurnProjection{
		Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 3, HistoryEnd: &previousEnd}, *claim.Turn},
	}}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		value, err := workflow.SideEffect(ctx, func() (int, error) {
			return 0, errors.New("re-executed the committed prefix")
		})
		if err != nil || value != 7 {
			return dw.Unit{}, errors.New("workflow did not replay the committed prefix")
		}
		return dw.Unit{}, workflow.Sleep(ctx, time.Second)
	})
	input, err := (replayPayloadReader{}).handlerArgument(t.Context(), payloadcodec.WorkflowInput, claim.PayloadCodec, claim.Arguments, handler.unitInput)
	if err != nil {
		t.Fatal(err)
	}

	reg := Registration{}
	options, err := reg.claimReplayOptions(&claim, history, cancellation)
	if err != nil {
		t.Fatal(err)
	}
	got, abandoned := runWorkflowReplay(t.Context(), events, claim.Clock.Start, input, handler, options)
	if abandoned || got.err != nil || got.cancellationIntent == nil ||
		*got.cancellationIntent != (cancellationBoundary{Operation: 2, Kind: "timer"}) ||
		len(got.prefix) != 0 || got.command != nil {
		t.Fatalf("did not reach cancellation on the successor: %+v", got)
	}

	claim.ResumeSourceID = "different-request"
	if _, err := reg.claimReplayOptions(&claim, history, cancellation); err == nil {
		t.Fatal("accepted a tracked wake for a different cancellation")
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

func cancellationClaimFixture(t *testing.T, alreadyDelivered, wrongTask, tracked bool) (workflowClaim, []historyEvent, []historyEvent, cancellationObservation) {
	t.Helper()
	name := "cooperative-cancellation-timer.json"
	if tracked {
		name = "cooperative-cancellation-tracked.json"
	}
	body, err := os.ReadFile("../testdata/replay-regressions/" + name)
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
	pending := events[:4]
	if tracked {
		pending = events[:5]
		if err := json.Unmarshal(bundle.Turns, &claim.Turns); err != nil {
			t.Fatal(err)
		}
		claim.Turn = &claim.Turns[len(claim.Turns)-1]
		claim.Turn.HistoryEnd = nil
		claim.Inputs = []workflowTaskTurnInput{}
		claim.PendingInput = &workflowTaskTurnInput{HistorySequence: 4, TurnSequence: claim.Turn.Sequence}
		claim.ResumeKind = "workflow_signal"
	}
	claim.Events = pending
	if alreadyDelivered {
		claim.Events = events
		observation.Operation, observation.DeliveredAt = &original.Operation, &original.at
	}
	claim.LastSequence = len(claim.Events)
	claim.Cancellation, err = json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	return claim, pending, events, observation
}
