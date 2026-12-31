package worker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

type cancellationObservation struct {
	ID          string     `json:"request_id"`
	RequestedAt time.Time  `json:"requested_at"`
	Deadline    time.Time  `json:"cleanup_deadline_at"`
	Operation   *int       `json:"delivery_sequence"`
	DeliveredAt *time.Time `json:"delivered_at"`
	Refresh     string     `json:"history_refresh_page_token"`
}

func readCancellationObservation(raw json.RawMessage) (cancellationObservation, error) {
	var observation cancellationObservation
	if _, err := decodeHistoryJSON(raw); err != nil {
		return observation, err
	}
	if err := json.Unmarshal(raw, &observation); err != nil ||
		observation.ID == "" || observation.RequestedAt.IsZero() ||
		!observation.Deadline.After(observation.RequestedAt) || observation.Refresh == "" ||
		(observation.Operation == nil) != (observation.DeliveredAt == nil) {
		return observation, errors.New("workflow cancellation claim has an invalid observation")
	}
	if at := observation.DeliveredAt; at != nil &&
		(*observation.Operation < 1 || at.Before(observation.RequestedAt) || !at.Before(observation.Deadline)) {
		return observation, errors.New("workflow cancellation claim has an invalid delivery observation")
	}
	return observation, nil
}

func (observation cancellationObservation) readHistory(history []historyEvent, runID string) (*cancellationReplay, error) {
	cancel, err := readCancellationHistory(history, runID)
	if err != nil {
		return nil, err
	}
	if cancel == nil || cancel.cause.RequestID != observation.ID ||
		!cancel.requestAcceptedAt.Equal(observation.RequestedAt) ||
		!cancel.cause.CleanupDeadline.Equal(observation.Deadline) {
		return nil, errors.New("workflow cancellation claim does not match its recorded request")
	}
	if observation.Operation != nil && (cancel.Operation != *observation.Operation || cancel.delivery == 0 || cancel.at.Before(*observation.DeliveredAt)) {
		return nil, errors.New("workflow cancellation claim does not match its recorded delivery")
	}
	return cancel, nil
}

type cancellationDeliveryReceipt struct {
	Delivered *bool  `json:"delivered"`
	Released  bool   `json:"claim_released"`
	TaskID    string `json:"task_id"`
	RunID     string `json:"workflow_run_id"`
	RequestID string `json:"request_id"`
	Reason    string `json:"reason"`
	cancellationBoundary
	Span       *int `json:"sequence_span"`
	Member     *int `json:"operation_sequence"`
	MemberSpan *int `json:"operation_sequence_span"`
}

func (receipt cancellationDeliveryReceipt) check(claim *workflowClaim, requestID string, intent cancellationBoundary) error {
	if receipt.Delivered == nil || receipt.TaskID != claim.TaskID || receipt.RunID != claim.RunID {
		return errors.New("workflow cancellation receipt does not identify this claim")
	}
	if !*receipt.Delivered {
		waiting := (intent.Kind == "child" && receipt.Reason == "cancellation_waiting_for_child") ||
			(intent.Kind == "activity" && receipt.Reason == "cancellation_waiting_for_activity") ||
			(intent.Kind == serviceOperationKind && receipt.Reason == "cancellation_waiting_for_service_operation")
		if waiting && receipt.Released && receipt.RequestID == "" && receipt.cancellationBoundary == (cancellationBoundary{}) &&
			receipt.Span == nil && receipt.Member == nil && receipt.MemberSpan == nil {
			return nil
		}
	} else if boundary, ok := receipt.cancellationBoundary.withSpan(receipt.Span); ok && !receipt.Released &&
		receipt.Reason == "" && receipt.RequestID == requestID && boundary == intent &&
		receipt.Member == nil && receipt.MemberSpan != nil && *receipt.MemberSpan == 1 {
		return nil
	}
	return errors.New("workflow cancellation receipt does not match the attempted delivery")
}

func (r *Registration) replayCancellationClaim(ctx context.Context, path string, claim *workflowClaim, inline workflowHistoryPage,
	replay func(workflowHistoryPage, *cancellationReplay) (replayResult, bool),
) (replayResult, bool) {
	refuse := func(err error) (replayResult, bool) { return replayResult{err: err, skipReport: true}, false }
	observation, err := readCancellationObservation(claim.Cancellation)
	if err != nil {
		return refuse(err)
	}
	history, err := r.refreshCancellationHistory(ctx, path, claim, inline, observation.Refresh)
	if err != nil {
		return refuse(err)
	}
	cancel, err := observation.readHistory(history.Events, claim.RunID)
	if err != nil {
		return refuse(err)
	}
	if cancel.delivery == 0 {
		result, abandoned := replay(history, cancel)
		if abandoned || result.cancellationIntent == nil {
			// The workflow can have got the cancellation in a scope.
			if result.interrupted {
				result.interruption = "cancellation"
				if cancel.cause.Cause == workflow.CancellationTimeout {
					result.interruption = timeoutCleanupCapability
				}
			}
			return result, abandoned
		}
		if result.command != nil || len(result.prefix) != 0 || result.err != nil {
			return refuse(errors.New("workflow cancellation delivery has uncommitted commands"))
		}
		var released bool
		history, cancel, released, err = r.deliverWorkflowCancellation(ctx, path, claim, observation, history, *result.cancellationIntent)
		if err != nil || released {
			return refuse(err)
		}
	}
	result, abandoned := replay(history, cancel)
	if result.interrupted {
		encoded, err := avro.EncodeValue(avro.Null())
		if err != nil {
			return refuse(err)
		}
		result.err, result.workflowReturnedError, result.interrupted = nil, false, false
		result.command = &workflowCommand{
			Type:   "complete_workflow",
			Result: &avroEnvelope{Codec: "avro", Blob: base64.StdEncoding.EncodeToString(encoded)},
		}
	}
	return result, abandoned
}

func (r *Registration) deliverWorkflowCancellation(ctx context.Context, path string, claim *workflowClaim,
	observation cancellationObservation, before workflowHistoryPage, intent cancellationBoundary,
) (workflowHistoryPage, *cancellationReplay, bool, error) {
	input := struct {
		workflowFence
		RequestID string `json:"request_id"`
		cancellationBoundary
	}{workflowFence: claim.workflowFence, RequestID: observation.ID, cancellationBoundary: intent}
	var receipt cancellationDeliveryReceipt
	// Native negotiates 1.24 separately for turn pagination and reports.
	// Cancellation delivery itself is a protocol 1.20 operation.
	deliveryErr := r.http.Request(ctx, "deliver workflow cancellation", http.MethodPost,
		path+"/deliver-cancellation", protocolHeader, protocolVersion, input, &receipt)
	if deliveryErr == nil {
		if err := receipt.check(claim, observation.ID, intent); err != nil {
			return workflowHistoryPage{}, nil, false, err
		}
		if receipt.Released {
			return workflowHistoryPage{}, nil, true, nil
		}
	} else {
		var refusal *transport.Error
		// A lost reply can be recovered from committed history. A Server
		// refusal, including an expired or superseded task, stops the claim.
		if ctx.Err() != nil || !errors.As(deliveryErr, &refusal) || refusal.StatusCode != 0 {
			return workflowHistoryPage{}, nil, false, deliveryErr
		}
	}
	history, err := r.refreshCancellationHistory(ctx, path, claim, before, observation.Refresh)
	if err != nil {
		return workflowHistoryPage{}, nil, false, errors.Join(deliveryErr, err)
	}
	cancel, err := observation.readHistory(history.Events, claim.RunID)
	if err != nil {
		return workflowHistoryPage{}, nil, false, errors.Join(deliveryErr, err)
	}
	expectedTask := cancellationTask{ID: claim.TaskID, Attempt: claim.Attempt, LeaseOwner: claim.LeaseOwner}
	if cancel.cancellationBoundary != intent || cancel.delivery <= len(before.Events) || cancel.deliveryTask != expectedTask {
		return workflowHistoryPage{}, nil, false, errors.Join(deliveryErr, errors.New("workflow cancellation delivery lacks matching committed history"))
	}
	return history, cancel, false, nil
}

func (r *Registration) refreshCancellationHistory(ctx context.Context, path string, claim *workflowClaim,
	prefix workflowHistoryPage, cursor string,
) (workflowHistoryPage, error) {
	if cursor == "" {
		return workflowHistoryPage{}, errors.New("workflow cancellation history has no refresh cursor")
	}
	// The delivery added events, so the first page says where the history ends
	// now. Without logical turns, a later page may name a later end, because
	// the run goes on meanwhile. The read stops at the first one.
	refreshed := claim.history(path, stickyKey{})
	refreshed.last = 0
	refreshed.fits = func(page workflowHistoryResponse) bool {
		if page.TaskID != claim.TaskID || page.Attempt != claim.Attempt || page.LastSequence == nil {
			return false
		}
		if refreshed.last == 0 {
			refreshed.last = *page.LastSequence
		}
		return *page.LastSequence == refreshed.last || claim.Turn == nil && *page.LastSequence > refreshed.last
	}
	first, err := r.readHistoryPage(ctx, refreshed, cursor)
	if err != nil {
		return workflowHistoryPage{}, err
	}
	history, err := r.readHistory(ctx, refreshed, workflowHistoryPage{}, first)
	if err != nil {
		return workflowHistoryPage{}, err
	}
	if len(history.Events) < len(prefix.Events) {
		return workflowHistoryPage{}, errors.New("workflow cancellation history is shorter than the claim's")
	}
	for i, event := range prefix.Events {
		if !sameCancellationHistoryEvent(event, history.Events[i], r.payloadCodec.DecodeOptions) {
			return workflowHistoryPage{}, errors.New("workflow cancellation history replaced an earlier event")
		}
	}
	// This refresh is still on the same open turn. Only the history cut may
	// advance before this worker completes the task.
	if !reflect.DeepEqual(history.Turns, prefix.Turns) || !slices.Equal(history.Inputs, prefix.Inputs) {
		return workflowHistoryPage{}, errors.New("workflow cancellation refresh changed the claimed turns or input applications")
	}
	return history, nil
}

func sameCancellationHistoryEvent(before, after historyEvent, decode avro.DecodeOptions) bool {
	return before.Sequence == after.Sequence && before.ID == after.ID && before.Kind == after.Kind &&
		before.CommandID == after.CommandID && before.Recorded.Equal(after.Recorded) &&
		(sameHistoryPayload(before.Payload, after.Payload, decode) || sameSignalReceiptIgnoringLateSequence(before, after, decode))
}
