package worker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

func TestRunOneWorkflowBoundsTheSideEffectAndItsCompletion(t *testing.T) {
	const value = "fixture go"
	for _, tc := range []struct {
		name      string
		limits    workerPayloadLimits
		refusedAt string
	}{
		{name: "one byte below the payload limit", limits: workerPayloadLimits{PayloadBytes: 33, CompletionBytes: 1024}},
		{name: "side-effect value exceeds the payload limit", limits: workerPayloadLimits{PayloadBytes: 31, CompletionBytes: 1024}, refusedAt: "side-effect value"},
		{name: "completion exceeds the body limit", limits: workerPayloadLimits{PayloadBytes: 33, CompletionBytes: 100}, refusedAt: "workflow task completion"},
		{name: "completion falls back to the advertised payload limit", limits: workerPayloadLimits{PayloadBytes: 100}, refusedAt: "workflow task completion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			var completions, failures atomic.Int32
			registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				_, err := workflow.SideEffect(ctx, func() (string, error) { return value, nil })
				if err != nil {
					return "", err
				}
				return "", workflow.Sleep(ctx, time.Second)
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/complete":
					completions.Add(1)
					var body struct {
						workflowFence
						Commands []workflowCommand `json:"commands"`
					}
					err := json.NewDecoder(r.Body).Decode(&body)
					if err != nil || body.workflowFence != claim.workflowFence || len(body.Commands) != 2 ||
						body.Commands[0].Type != "record_side_effect" || body.Commands[0].Result == nil ||
						len(body.Commands[0].Result.Blob) != 32 || body.Commands[1].Type != "start_timer" {
						t.Errorf("unexpected side-effect completion: %+v, %v", body, err)
					}
					_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
				case workflowFixturePath + "/fail":
					failures.Add(1)
					var body struct {
						workflowFence
						Failure struct {
							Type    string `json:"type"`
							Message string `json:"message"`
							Reason  string `json:"reason"`
							Stack   string `json:"stack_trace"`
						} `json:"failure"`
					}
					err := json.NewDecoder(r.Body).Decode(&body)
					if err != nil || body.workflowFence != claim.workflowFence ||
						body.Failure.Type != "GoWorkflowPayloadEncodeFailure" || body.Failure.Reason != "payload_encode_failed" ||
						!strings.Contains(body.Failure.Message, "exceeds the Server's limit of ") ||
						!strings.Contains(body.Failure.Stack, tc.refusedAt+" is ") {
						t.Errorf("unexpected side-effect fault: %+v, %v", body, err)
					}
					_, _ = io.WriteString(w, `{"recorded":true}`)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			registration.payloadLimits = tc.limits
			worked, err := registration.RunOneWorkflow(t.Context())
			if tc.refusedAt == "" {
				if !worked || err != nil || completions.Load() != 1 || failures.Load() != 0 {
					t.Fatalf("accepted side effect: worked=%t completions=%d failures=%d error=%v", worked, completions.Load(), failures.Load(), err)
				}
				return
			}
			var oversized *workflowPayloadTooLarge
			if !worked || !errors.As(err, &oversized) || oversized.part != tc.refusedAt ||
				completions.Load() != 0 || failures.Load() != 1 {
				t.Fatalf("refused side effect: worked=%t completions=%d failures=%d error=%v", worked, completions.Load(), failures.Load(), err)
			}
		})
	}
}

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

func TestRandomValuesReplayFromRecordedSideEffects(t *testing.T) {
	type result struct {
		Number int64
		ID     string
	}
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (result, error) {
		number, err := workflow.RandomInt64(ctx)
		if err != nil {
			return result{}, err
		}
		id, err := workflow.RandomUUID(ctx)
		if err != nil {
			return result{}, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return result{}, err
		}
		return result{Number: number, ID: id}, nil
	})
	initial, abandoned := replayWorkflow(t.Context(), history, start, input, handler, nil)
	if abandoned || initial.err != nil || len(initial.prefix) != 2 || initial.command == nil ||
		initial.command.Type != "start_timer" || initial.command.Sequence != 3 {
		t.Fatalf("random values and timer = %+v, abandoned = %t", initial, abandoned)
	}
	for i, marker := range initial.prefix {
		if marker.Type != "record_side_effect" || marker.Result == nil || marker.Result.Codec != "avro" {
			t.Fatalf("marker %d = %+v", i, marker)
		}
		payload, err := json.Marshal(struct {
			Sequence int          `json:"sequence"`
			Result   avroEnvelope `json:"result"`
		}{Sequence: i + 1, Result: *marker.Result})
		if err != nil {
			t.Fatal(err)
		}
		history = append(history, historyEvent{Sequence: i + 3, Kind: "SideEffectRecorded", Recorded: start, Payload: payload})
	}
	var want result
	for i, dest := range []any{&want.Number, &want.ID} {
		value, err := avro.DecodeBlob(initial.prefix[i].Result.Blob)
		if err != nil {
			t.Fatal(err)
		}
		if err := value.Decode(dest); err != nil {
			t.Fatal(err)
		}
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(want.ID) {
		t.Fatalf("recorded UUID %q is not a version 4 UUID", want.ID)
	}
	history = append(history,
		timerEvent(5, "TimerScheduled", 3, "timer-3", 1, start),
		timerEvent(6, "TimerFired", 3, "timer-3", 1, start.Add(time.Second)),
	)
	frame := encodeHistoryValue(t, want)
	for _, offline := range []bool{false, true} {
		replayed, abandoned := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{offline: offline})
		if abandoned || replayed.err != nil || len(replayed.prefix) != 0 || replayed.command == nil ||
			replayed.command.Type != "complete_workflow" || replayed.command.Result == nil || replayed.command.Result.Blob != frame {
			t.Fatalf("offline = %t: replay = %+v, abandoned = %t, want %v", offline, replayed, abandoned, want)
		}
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

// The Server and Waterline show the reason of a failed task.
func TestAValueThatCantBeEncodedIsTheReasonOfTheFailedTask(t *testing.T) {
	type order struct{ Value any }
	for name, code := range map[string]func(workflow.Context) (order, error){
		"argument": func(ctx workflow.Context) (order, error) {
			_, err := workflow.CallActivity(ctx, durableworkflow.Activity[order, int]("ship"), order{func() {}})
			return order{}, err
		},
		"result": func(workflow.Context) (order, error) { return order{func() {}}, nil },
	} {
		t.Run(name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			var reason string
			registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (order, error) {
				return code(ctx)
			}, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == workflowTaskPath+"/poll" {
					writeWorkflowClaimFixture(w, claim)
					return
				}
				var body struct {
					Failure struct {
						Reason string `json:"reason"`
					} `json:"failure"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.URL.Path != workflowFixturePath+"/fail" {
					t.Errorf("unexpected request %s, %v", r.URL.Path, err)
				}
				reason = body.Failure.Reason
				_, _ = io.WriteString(w, `{"recorded":true}`)
			})
			if _, err := registration.RunOneWorkflow(t.Context()); err == nil || reason != "payload_encode_failed" {
				t.Fatalf("reason %q, error %v", reason, err)
			}
		})
	}
}
