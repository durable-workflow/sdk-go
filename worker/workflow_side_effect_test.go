package worker

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestSideEffectRecordsOnceAndDoesNotRunDuringReplay(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	firstHistory := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	const want = 9007199254740993
	frame := encodeHistoryValue(t, int64(want))
	withMarker := append(firstHistory,
		historyEvent{Sequence: 3, Kind: "SideEffectRecorded", Recorded: start.Add(time.Millisecond),
			Payload: json.RawMessage(`{"sequence":1,"result":{"codec":"avro","blob":"` + frame + `"}}`)},
		timerEvent(4, "TimerScheduled", 2, "timer-2", 1, start.Add(time.Millisecond)),
		timerEvent(5, "TimerFired", 2, "timer-2", 1, start.Add(time.Second)),
	)
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	computations := 0
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		value, err := workflow.SideEffect(ctx, func() (int64, error) {
			computations++
			return want, nil
		})
		if err != nil {
			return 0, err
		}
		if !ctx.Now().Equal(start) {
			return 0, errors.New("a synchronous side effect changed the workflow clock")
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return 0, err
		}
		return value, nil
	})
	initial, abandoned := replayWorkflow(t.Context(), firstHistory, start, input, handler, nil)
	if abandoned || initial.err != nil || computations != 1 || initial.command == nil ||
		initial.command.Type != "start_timer" || initial.command.Sequence != 2 || len(initial.prefix) != 1 {
		t.Fatalf("side effect and timer result=%+v abandoned=%t computations=%d", initial, abandoned, computations)
	}
	marker := initial.prefix[0]
	if marker.Type != "record_side_effect" || marker.Sequence != 0 || marker.Result == nil || marker.Result.Blob != frame {
		t.Fatalf("unexpected side-effect marker %+v", marker)
	}
	completed, abandoned := runWorkflowReplay(t.Context(), withMarker, start, input, handler, replayOptions{offline: true})
	if abandoned || completed.err != nil || computations != 1 || len(completed.prefix) != 0 || completed.command == nil ||
		completed.command.Type != "complete_workflow" || completed.command.Result == nil || completed.command.Result.Blob != frame {
		t.Fatalf("replayed side effect result=%+v abandoned=%t computations=%d", completed, abandoned, computations)
	}
	missing, abandoned := runWorkflowReplay(t.Context(), firstHistory, start, input, handler, replayOptions{offline: true})
	var mismatch *ShapeMismatch
	if abandoned || missing.command != nil || !errors.As(missing.err, &mismatch) || mismatch.Reason != "side_effect_result_missing" || computations != 1 {
		t.Fatalf("missing recorded marker result=%+v abandoned=%t computations=%d", missing, abandoned, computations)
	}
}

func TestSideEffectFaultDoesNotCommitAnUnrecordedDecision(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		observe func(workflow.Context) error
	}{
		{"callback error", func(workflow.Context) error { return errors.New("observation failed") }},
		{"nested workflow command", func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
				_, _ = workflow.SideEffect(ctx, func() (int64, error) { return 1, tc.observe(ctx) })
				return 0, nil
			})
			result, abandoned := replayWorkflow(t.Context(), history, start, input, handler, nil)
			if abandoned || result.err == nil || result.command != nil || len(result.prefix) != 0 {
				t.Fatalf("side effect committed despite its fault: result=%+v abandoned=%t", result, abandoned)
			}
		})
	}
}
