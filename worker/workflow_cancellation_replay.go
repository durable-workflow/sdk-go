package worker

import (
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

const cancellationContextSchema = "durable-workflow.cancellation-context/v1"

type cancellationReplay struct {
	cause     *workflow.CancellationError
	request   int
	delivery  int
	operation int
	kind      string
	at        time.Time
}

type cancellationHistoryEvent struct {
	RunID      string          `json:"workflow_run_id"`
	CommandID  string          `json:"workflow_command_id"`
	Context    json.RawMessage `json:"cancellation"`
	Operation  int             `json:"sequence"`
	Kind       string          `json:"call_kind"`
	Span       *int            `json:"sequence_span"`
	Member     *int            `json:"operation_sequence"`
	MemberSpan *int            `json:"operation_sequence_span"`
	Cleanup    struct {
		ID         string    `json:"request_id"`
		Outcome    string    `json:"outcome"`
		Delivery   string    `json:"delivery_history_event_id"`
		Operation  int       `json:"delivery_sequence"`
		Deadline   time.Time `json:"cleanup_deadline_at"`
		FinishedAt time.Time `json:"finished_at"`
	} `json:"cancellation_cleanup"`
}

func readCancellationReplay(bundle *exportedHistoryBundle, terminal exportedHistoryEvent) (*cancellationReplay, error) {
	if output := bundle.Payloads.Output; output.Available || output.Codec != "" ||
		(len(output.Data) != 0 && string(output.Data) != "null") {
		return nil, errors.New("cancelled workflow export has an unexpected output")
	}
	run := bundle.Workflow.RunID
	if run == "" {
		return nil, errors.New("cancelled workflow export requires a run identity")
	}
	var request, delivery exportedHistoryEvent
	for _, event := range bundle.Events[:len(bundle.Events)-1] {
		switch event.Type {
		case "CooperativeCancellationRequested":
			if request.Sequence != 0 {
				return nil, errors.New("cancelled workflow history repeats its cancellation request")
			}
			request = event
		case "CooperativeCancellationDelivered":
			if request.Sequence == 0 || delivery.Sequence != 0 {
				return nil, errors.New("cancelled workflow history has an unordered or duplicate delivery")
			}
			delivery = event
		}
	}
	if request.Sequence < 1 || delivery.Sequence <= request.Sequence || delivery.Sequence >= terminal.Sequence ||
		delivery.ID == "" || request.Recorded.IsZero() || delivery.Recorded.Before(request.Recorded) ||
		request.ID == "" || terminal.Recorded.Before(delivery.Recorded) {
		return nil, errors.New("cancelled workflow history is missing its recorded delivery")
	}

	var requested, delivered, closed cancellationHistoryEvent
	for _, item := range []struct {
		event  exportedHistoryEvent
		target *cancellationHistoryEvent
	}{{request, &requested}, {delivery, &delivered}, {terminal, &closed}} {
		if _, err := decodeHistoryJSON(item.event.Payload); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(item.event.Payload, item.target); err != nil {
			return nil, errors.New("invalid recorded workflow cancellation")
		}
		if item.target.RunID != run || item.target.CommandID == "" || item.target.CommandID != item.event.CommandID {
			return nil, errors.New("workflow cancellation event does not match its run or command")
		}
	}

	var context struct {
		Schema      string    `json:"schema"`
		ID          string    `json:"request_id"`
		Reason      string    `json:"reason"`
		RequestedAt time.Time `json:"requested_at"`
		Deadline    time.Time `json:"cleanup_deadline_at"`
	}
	if err := json.Unmarshal(requested.Context, &context); err != nil ||
		context.Schema != cancellationContextSchema || context.ID == "" ||
		context.RequestedAt.IsZero() || !context.Deadline.After(context.RequestedAt) ||
		delivery.Recorded.Before(context.RequestedAt) || !delivery.Recorded.Before(context.Deadline) {
		return nil, errors.New("workflow cancellation has an invalid recorded context")
	}
	if requested.CommandID != context.ID || delivered.CommandID != context.ID || closed.CommandID != context.ID {
		return nil, errors.New("workflow cancellation request, delivery and outcome identify different commands")
	}
	before, err := decodeHistoryJSON(requested.Context)
	if err != nil {
		return nil, err
	}
	after, err := decodeHistoryJSON(delivered.Context)
	if err != nil || !reflect.DeepEqual(before, after) {
		return nil, errors.New("workflow cancellation context changed at delivery")
	}
	if delivered.Operation < 1 || (delivered.Span != nil && *delivered.Span != 1) ||
		delivered.Member != nil || (delivered.MemberSpan != nil && *delivered.MemberSpan != 1) {
		return nil, errors.New("workflow cancellation does not identify one sequential operation")
	}
	switch delivered.Kind {
	case "timer", "signal":
	default:
		return nil, errors.New("workflow cancellation has an unsupported operation boundary")
	}

	cleanup := closed.Cleanup
	if cleanup.Outcome != "completed" || cleanup.ID != context.ID || cleanup.Delivery != delivery.ID ||
		cleanup.Operation != delivered.Operation || !cleanup.Deadline.Equal(context.Deadline) ||
		cleanup.FinishedAt.Before(delivery.Recorded) || !cleanup.FinishedAt.Before(context.Deadline) ||
		terminal.Recorded.Before(cleanup.FinishedAt) {
		return nil, errors.New("workflow cancellation outcome does not confirm the recorded delivery")
	}
	return &cancellationReplay{
		cause: &workflow.CancellationError{
			RequestID: context.ID, Reason: context.Reason,
			RequestedAt: context.RequestedAt, CleanupDeadline: context.Deadline,
		},
		request: request.Sequence, delivery: delivery.Sequence,
		operation: delivered.Operation, kind: delivered.Kind, at: delivery.Recorded,
	}, nil
}

func (cancel *cancellationReplay) bind(steps []replayStep, timerCancelled bool) error {
	if len(steps) != cancel.operation {
		return errors.New("workflow cancellation does not identify an already recorded wait")
	}
	step := &steps[len(steps)-1]
	if step.kind() != cancel.kind || (step.resolvedAt != 0 && step.resolvedAt < cancel.request) {
		return errors.New("workflow cancellation delivery does not match its pending operation")
	}
	if cancel.kind == "timer" && !timerCancelled && step.resolvedAt == 0 {
		return errors.New("workflow cancellation did not settle its recorded timer")
	}
	step.cancellation = cancel
	return nil
}

func (cancel *cancellationReplay) checkTimer(event historyEvent, payload stepEvent, steps []replayStep) error {
	if cancel.kind != "timer" || event.Sequence <= cancel.request || event.Sequence >= cancel.delivery ||
		event.CommandID != cancel.cause.RequestID || payload.Index != cancel.operation || len(steps) != cancel.operation ||
		payload.TimerKind != "" || event.Recorded.IsZero() || event.Recorded.After(cancel.at) {
		return errors.New("timer cancellation is outside its recorded delivery boundary")
	}
	if _, err := decodeHistoryJSON(event.Payload); err != nil {
		return err
	}
	step := &steps[len(steps)-1]
	if step.kind() != "timer" || step.id != payload.TimerID || step.delay != payload.Delay ||
		step.timerFireAt.IsZero() || !step.timerFireAt.Equal(payload.FireAt) || step.resolvedAt != 0 {
		return errors.New("timer cancellation differs from its recorded schedule")
	}
	return nil
}

func (r *workflowReplay) replayCancellation(cancel *cancellationReplay) error {
	if err := r.advance(cancel.at); err != nil {
		return err
	}
	r.cancellationApplied = true
	return cancel.cause
}

func matchCancelledReplay(replayed replayResult, cancelled *cancellationReplay, sequence int, source workflowcontext.Source) error {
	if replayed.err != nil {
		if replayed.workflowReturnedError && errors.Is(replayed.err, cancelled.cause) {
			return nil
		}
		return replayed.err
	}
	if replayed.command == nil || replayed.command.Type != "complete_workflow" {
		return shapeMismatch(sequence, "workflow cancellation cleanup", "different workflow outcome",
			"recorded_command_mismatch", "workflow did not finish its recorded cancellation cleanup", source)
	}
	return nil
}
