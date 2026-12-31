package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

const workflowFixturePath = "/api/worker/workflow-tasks/task-1"

func TestRunOneWorkflowReadsLiteralNativeClaimWithNoArguments(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	leaseExpiry := time.Now().Add(time.Minute).Format(time.RFC3339Nano)
	var completions atomic.Int32
	worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return ctx.Now().Format(time.RFC3339Nano), nil
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			_, _ = fmt.Fprintf(w, `{"poll_status":"leased","task":{
				"task_id":"task-1","task_kind":"workflow","run_id":"run-1","workflow_type":"fixture.workflow",
				"lease_owner":"owner","workflow_task_attempt":2,"lease_expires_at":%q,
				"payload_codec":"avro","arguments":{"codec":"avro","blob":"wwHioz3/VYAiNwwA"},
				"last_history_sequence":2,"history_events":[
					{"sequence":1,"event_type":"StartAccepted"},{"sequence":2,"event_type":"WorkflowStarted"}
				],"next_history_page_token":null,
				"replay_clock":{"schema":"durable-workflow.worker-replay-clock/v1","source":"run_started_at",
				"workflow_run_id":"run-1","started_at":"2026-12-02T12:00:00Z"}}}`, leaseExpiry)
		case workflowFixturePath + "/complete":
			completions.Add(1)
			checkWorkflowCompletionFixture(t, r.Body, workflowFence{LeaseOwner: "owner", Attempt: 2}, start)
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
		default:
			t.Errorf("unexpected workflow route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || completions.Load() != 1 {
		t.Fatalf("literal claim did not complete, worked=%t completions=%d err=%v", worked, completions.Load(), err)
	}
}

func TestRunOneWorkflowPagesHistoryAndChecksCompletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record bool
	}{
		{name: "valid receipt", record: true},
		{name: "mismatched attempt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			start := claim.Clock.Start
			fired := start.Add(time.Second)
			scheduled := timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start)
			resolved := timerEvent(4, "TimerFired", 1, "timer-1", 1, fired)
			claim.Events = claim.Events[:1]
			claim.Next, claim.LastSequence = "page-2", 4
			var pages, completions atomic.Int32
			worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				if !ctx.Now().Equal(start) {
					return "", errors.New("workflow used a different start clock")
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				return ctx.Now().Format(time.RFC3339Nano), nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					var poll struct {
						Worker  string `json:"worker_id"`
						Queue   string `json:"task_queue"`
						Timeout int    `json:"timeout_seconds"`
					}
					if err := json.NewDecoder(r.Body).Decode(&poll); err != nil || poll.Worker != "owner" || poll.Queue != "queue" || poll.Timeout != 1 {
						t.Errorf("unexpected workflow poll %+v, %v", poll, err)
					}
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/history":
					var body struct {
						workflowFence
						Token string `json:"next_history_page_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence {
						t.Errorf("history request lost its workflow fence: %+v, %v", body, err)
					}
					count := pages.Add(1)
					switch {
					case count == 1 && body.Token == "page-2":
						_ = json.NewEncoder(w).Encode(workflowHistoryResponse{TaskID: claim.TaskID, Attempt: claim.Attempt, workflowHistoryPage: workflowHistoryPage{
							Events: []historyEvent{{Sequence: 2, Kind: "WorkflowStarted"}, scheduled}, Next: "page-3",
						}})
					case count == 2 && body.Token == "page-3":
						_ = json.NewEncoder(w).Encode(workflowHistoryResponse{TaskID: claim.TaskID, Attempt: claim.Attempt,
							workflowHistoryPage: workflowHistoryPage{Events: []historyEvent{resolved}}})
					default:
						t.Errorf("unexpected history token %q on request %d", body.Token, count)
						w.WriteHeader(http.StatusBadRequest)
					}
				case workflowFixturePath + "/complete":
					completions.Add(1)
					checkWorkflowCompletionFixture(t, r.Body, claim.workflowFence, fired)
					attempt := claim.Attempt
					if !tc.record {
						attempt++
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": attempt,
						"recorded": true, "outcome": "completed",
					})
				default:
					t.Errorf("unexpected workflow request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			worked, err := worker.RunOneWorkflow(t.Context())
			if !worked || pages.Load() != 2 || completions.Load() != 1 {
				t.Fatalf("worked=%v pages=%d completions=%d err=%v", worked, pages.Load(), completions.Load(), err)
			}
			if tc.record {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				expectTransportCode(t, err, "invalid_workflow_receipt", 0)
			}
		})
	}
}

func TestRunOneWorkflowReadsTurnAndInputOnlyPages(t *testing.T) {
	for _, test := range []struct {
		name string
		bad  string
	}{
		{name: "valid projection"},
		{name: "different history cut", bad: "changed the claim snapshot"},
		{name: "missing turn records", bad: "missing logical turn records"},
		{name: "future turn", bad: "does not match its live turn"},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			start, fired := claim.Clock.Start, claim.Clock.Start.Add(time.Second)
			claim.Events = append(claim.Events, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
				timerEvent(4, "TimerFired", 1, "timer-1", 1, fired))
			claim.LastSequence, claim.Next = 4, "turn-2"
			end, equalCut := 3, 4
			claim.Turn = &workflowTaskTurn{Sequence: 3, HistoryStart: equalCut}
			claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}}
			claim.Inputs = []workflowTaskTurnInput{}
			var calls, completes, failures atomic.Int32
			worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
				calls.Add(1)
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return "", err
				}
				return ctx.Now().Format(time.RFC3339Nano), nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/history":
					var request struct {
						workflowFence
						Next string `json:"next_history_page_token"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.workflowFence != claim.workflowFence {
						t.Errorf("history request lost the claim fence: %+v, %v", request, err)
					}
					page := map[string]any{
						"task_id": claim.TaskID, "workflow_task_attempt": claim.Attempt, "last_history_sequence": claim.LastSequence,
						"history_events": []historyEvent{}, "workflow_task_turns": []workflowTaskTurn{}, "workflow_task_turn_inputs": []workflowTaskTurnInput{},
					}
					switch request.Next {
					case "turn-2":
						page["workflow_task_turns"] = []workflowTaskTurn{{Sequence: 2, HistoryStart: equalCut, HistoryEnd: &equalCut}}
						page["next_history_page_token"] = "turn-3"
						if test.name == "different history cut" {
							page["last_history_sequence"] = claim.LastSequence + 1
						}
						if test.name == "missing turn records" {
							delete(page, "workflow_task_turn_inputs")
						}
					case "turn-3":
						last := *claim.Turn
						if test.name == "future turn" {
							last.Sequence++
						}
						page["workflow_task_turns"] = []workflowTaskTurn{last}
						page["next_history_page_token"] = "timer-input"
					case "timer-input":
						page["workflow_task_turn_inputs"] = []workflowTaskTurnInput{{HistorySequence: 4, TurnSequence: 3}}
					default:
						t.Errorf("unexpected history cursor %q", request.Next)
					}
					_ = json.NewEncoder(w).Encode(page)
				case workflowFixturePath + "/complete":
					completes.Add(1)
					checkWorkflowCompletionFixture(t, r.Body, claim.workflowFence, fired)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
						"recorded": true, "outcome": "completed",
					})
				case workflowFixturePath + "/fail":
					failures.Add(1)
					checkWorkflowFailureFixture(t, r.Body, claim.workflowFence, test.bad, false)
					_, _ = io.WriteString(w, `{"recorded":true}`)
				default:
					t.Errorf("unexpected workflow request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			worked, err := worker.RunOneWorkflow(t.Context())
			if test.bad == "" {
				if !worked || err != nil || calls.Load() != 1 || completes.Load() != 1 || failures.Load() != 0 {
					t.Fatalf("tracked workflow did not complete: worked=%t err=%v", worked, err)
				}
			} else if !worked || err == nil || !strings.Contains(err.Error(), test.bad) || calls.Load() != 0 || completes.Load() != 0 || failures.Load() != 1 {
				t.Fatalf("unexpected workflow history behavior: worked=%t err=%v", worked, err)
			}
		})
	}
}

func checkWorkflowCompletionFixture(t *testing.T, body io.Reader, fence workflowFence, fired time.Time) {
	t.Helper()
	var received struct {
		workflowFence
		Commands []workflowCommand `json:"commands"`
	}
	if err := json.NewDecoder(body).Decode(&received); err != nil || received.workflowFence != fence || len(received.Commands) != 1 {
		t.Errorf("unexpected workflow completion request %+v, %v", received, err)
		return
	}
	command := received.Commands[0]
	var result string
	if command.Type != "complete_workflow" || command.Result == nil || command.Result.Codec != "avro" ||
		decodeTestResult(command.Result.Blob, &result) != nil || result != fired.Format(time.RFC3339Nano) {
		t.Errorf("workflow completion failed to use the timer clock: command=%+v result=%q", command, result)
	}
}

func TestRunOneWorkflowRefusesInvalidClaimClockAndHistory(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*workflowClaim)
		reports      int32
	}{
		{"wrong owner", "invalid_workflow_claim", func(claim *workflowClaim) { claim.LeaseOwner = "other" }, 0},
		{"invalid replay clock", "canonical replay clock", func(claim *workflowClaim) { claim.Clock.Source = "wall_clock" }, 1},
		{"short history", "does not reach the end", func(claim *workflowClaim) { claim.LastSequence++ }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			tc.change(&claim)
			var failures atomic.Int32
			worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
				t.Error("invalid claim entered the workflow callback")
				return "", nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					writeWorkflowClaimFixture(w, claim)
				case workflowFixturePath + "/fail":
					failures.Add(1)
					checkWorkflowFailureFixture(t, r.Body, claim.workflowFence, tc.reason, false)
					_, _ = io.WriteString(w, `{"recorded":true}`)
				default:
					t.Errorf("unexpected workflow request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			worked, err := worker.RunOneWorkflow(t.Context())
			if !worked || err == nil || !strings.Contains(err.Error(), tc.reason) || failures.Load() != tc.reports {
				t.Fatalf("worked=%v fault=%v reports=%d", worked, err, failures.Load())
			}
		})
	}
}

func TestRunOneWorkflowRetiresBlockedClaims(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
		want   error
		fails  int32
	}{
		{"lease expiry", false, context.DeadlineExceeded, 0},
		{"caller cancellation", true, context.Canceled, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			var polls, activityPolls, failures, deregistrations atomic.Int32
			entered, release, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
			defer close(release)
			worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
				close(entered)
				defer close(exited)
				<-release
				return "stopped", nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case workflowTaskPath + "/poll":
					polls.Add(1)
					if !tc.cancel {
						claim.LeaseExpires = time.Now().Add(700 * time.Millisecond)
					}
					writeWorkflowClaimFixture(w, claim)
				case "/api/worker/activity-tasks/poll":
					activityPolls.Add(1)
					_, _ = io.WriteString(w, `{"task":null}`)
				case workflowFixturePath + "/fail":
					failures.Add(1)
					checkWorkflowFailureFixture(t, r.Body, claim.workflowFence, tc.want.Error(), false)
					_, _ = io.WriteString(w, `{"recorded":true}`)
				case "/api/worker/registrations/owner/deregister":
					deregistrations.Add(1)
					_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"owner","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
				default:
					t.Errorf("unexpected workflow request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})
			worker.activities = map[string]registeredHandler[context.Context]{
				"fixture.activity": bindHandler(RegistrationSite{}, func(context.Context, durableworkflow.Unit) (string, error) {
					t.Error("the activity poll returned no task")
					return "", nil
				}),
			}
			ceiling, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(ceiling)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				worked, err := worker.RunOneWorkflow(ctx)
				if !worked {
					t.Error("blocked workflow acquired no claim")
				}
				done <- err
			}()
			select {
			case <-entered:
			case <-ceiling.Done():
				t.Fatal("workflow did not start")
			}
			if tc.cancel {
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) || failures.Load() != tc.fails {
					t.Fatalf("retirement fault=%v failures=%d", err, failures.Load())
				}
			case <-ceiling.Done():
				t.Fatal("workflow slot did not retire")
			}
			if worked, err := worker.RunOneWorkflow(ceiling); worked || !errors.Is(err, errWorkflowSlotRetired) {
				t.Fatalf("retired workflow slot accepted another task, worked=%v err=%v", worked, err)
			}
			if worked, err := worker.RunOneActivity(ceiling); worked || err != nil || activityPolls.Load() != 1 {
				t.Fatalf("activity slot did not poll independently, worked=%v err=%v polls=%d", worked, err, activityPolls.Load())
			}
			if err := worker.Deregister(ceiling); err != nil || deregistrations.Load() != 1 || polls.Load() != 1 {
				t.Fatalf("deregistration err=%v requests=%d polls=%d", err, deregistrations.Load(), polls.Load())
			}
			t.Cleanup(func() {
				select {
				case <-exited:
				case <-time.After(time.Second):
					t.Error("fixture coroutine did not exit after release")
				}
			})
		})
	}
}

func TestRunOneWorkflowFailsRunForReturnedError(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	authoredFailure := errors.New(" fixture declined\n")
	var completed atomic.Bool
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "", fmt.Errorf("charge: %w", authoredFailure)
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/complete":
			var request struct {
				workflowFence
				Commands []workflowCommand `json:"commands"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Commands) != 1 {
				t.Errorf("unexpected completion: %+v, %v", request, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			command := request.Commands[0]
			if command.Type != "fail_workflow" || command.NonRetryable == nil || *command.NonRetryable ||
				command.Exception == nil || command.Exception.Type != "GoWorkflowFailure" ||
				command.Exception.Message != "charge:  fixture declined" || command.Exception.Details != nil {
				t.Errorf("unexpected terminal command: %+v %+v", command, command.Exception)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			completed.Store(true)
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"outcome":"completed","recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := worker.RunOneWorkflow(t.Context())
	if !worked || !completed.Load() || !errors.Is(err, authoredFailure) {
		t.Fatalf("unexpected worker result, worked=%v completed=%v fault=%v", worked, completed.Load(), err)
	}
}

func TestWorkflowRunFailureMapsReturnedErrors(t *testing.T) {
	declined := &durableworkflow.ApplicationError{Type: "fixture.declined", Message: "declined", Details: int64(7)}
	for _, tc := range []struct {
		name         string
		err          error
		kind         string
		message      string
		nonRetryable bool
		details      bool
	}{
		{name: "plain", err: errors.New("plain"), kind: "GoWorkflowFailure", message: "plain"},
		{name: "blank text", err: errors.New(" \n"), kind: "GoWorkflowFailure", message: "*errors.errorString was returned without a message."},
		{
			name: "application without a message", nonRetryable: true, kind: "fixture.empty", message: "fixture.empty was returned without a message.", details: true,
			err: &durableworkflow.ApplicationError{Type: "fixture.empty", Message: "  ", NonRetryable: true, Details: int64(7)},
		},
		{name: "application", err: fmt.Errorf("wrapped: %w", declined), kind: "fixture.declined", message: "declined", details: true},
		{
			name: "non-retryable wrapper", nonRetryable: true, kind: "fixture.declined", message: "declined", details: true,
			err: &durableworkflow.ApplicationError{Type: "outer", Message: "outer", NonRetryable: true, Cause: declined},
		},
		{
			name: "untyped application", nonRetryable: true, kind: "GoWorkflowFailure", message: "missing type",
			err: &durableworkflow.ApplicationError{Message: "missing type", NonRetryable: true},
		},
		{
			name: "unencodable details", kind: "GoWorkflowFailure", message: "details",
			err: &durableworkflow.ApplicationError{Type: "fixture", Message: "details", Details: make(chan int)},
		},
		{
			name: "activity timeout", kind: "ActivityTimedOut", message: "workflow activity failed",
			err: &durableworkflow.ActivityError{TimeoutKind: "start_to_close"},
		},
		{
			name: "activity application", kind: "fixture.declined", message: "declined", details: true,
			err: &durableworkflow.ActivityError{Cause: declined},
		},
		{
			name: "child terminated", kind: "ChildWorkflowTerminated", message: "step: child workflow failed",
			err: fmt.Errorf("step: %w", &durableworkflow.ChildWorkflowError{ClosedReason: "terminated"}),
		},
		{name: "child cancelled", kind: "ChildWorkflowCancelled", message: "child workflow failed", err: &durableworkflow.ChildWorkflowError{ClosedReason: "cancelled"}},
		{name: "child timed out", kind: "ChildWorkflowTimedOut", message: "child workflow failed", err: &durableworkflow.ChildWorkflowError{ClosedReason: "timed_out"}},
		{name: "child failed", kind: "ChildWorkflowFailed", message: "child workflow failed", err: &durableworkflow.ChildWorkflowError{ClosedReason: "failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := workflowRunFailure(tc.err)
			if report.Type != tc.kind || report.Message != tc.message || report.NonRetryable != tc.nonRetryable ||
				(report.Details != nil) != tc.details || report.Kind != "" {
				t.Fatalf("unexpected run failure %+v", report)
			}
		})
	}
}

func TestReturnedPayloadFaultsStayTaskFailures(t *testing.T) {
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	unit, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	encodeFailure := bindHandler(RegistrationSite{}, func(workflow.Context, durableworkflow.Unit) (chan int, error) {
		return make(chan int), nil
	})
	replayed, _ := runWorkflowReplay(t.Context(), history, time.Unix(0, 0), unit, encodeFailure, replayOptions{})
	var output *handlerOutputError
	if replayed.workflowReturnedError || !errors.As(replayed.err, &output) {
		t.Fatalf("result encoding failure became a run outcome: %+v", replayed)
	}
	decodeFailure := bindHandler(RegistrationSite{}, func(workflow.Context, struct{ Value int64 }) (string, error) {
		return "", nil
	})
	text, err := avro.Marshal("not a struct")
	if err != nil {
		t.Fatal(err)
	}
	replayed, _ = runWorkflowReplay(t.Context(), history, time.Unix(0, 0), text, decodeFailure, replayOptions{})
	var input *handlerInputError
	if replayed.workflowReturnedError || !errors.As(replayed.err, &input) {
		t.Fatalf("entry decoding failure became a run outcome: %+v", replayed)
	}
}

func TestRunOneWorkflowCommitsReturnedApplicationFailure(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	cause := &durableworkflow.ApplicationError{
		Type: " fixture.declined ", Message: " declined ", Details: int64(7),
	}
	authored := &durableworkflow.ApplicationError{
		Type: "fixture.wrapper", Message: "wrapped", NonRetryable: true, Cause: cause,
	}
	var completed atomic.Bool
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "", authored
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/complete":
			var request struct {
				workflowFence
				Commands []workflowCommand `json:"commands"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if request.workflowFence != claim.workflowFence || len(request.Commands) != 1 {
				t.Errorf("unexpected completion: %+v", request)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			command := request.Commands[0]
			if command.Type != "fail_workflow" || command.NonRetryable == nil || !*command.NonRetryable ||
				command.Exception == nil || command.Exception.Type != "fixture.declined" ||
				command.Exception.Message != "declined" || command.Exception.Details == nil {
				t.Errorf("unexpected terminal command: %+v", command)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			details := command.Exception.Details
			value, err := avro.DecodeBlob(details.Blob)
			if err != nil || details.Codec != "avro" || !value.Equal(avro.Long(7)) {
				t.Errorf("terminal failure details: %v, %v", value, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			completed.Store(true)
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"outcome":"completed","recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := worker.RunOneWorkflow(t.Context())
	if !worked || !completed.Load() || !errors.Is(err, authored) {
		t.Fatalf("unexpected worker result, worked=%v completed=%v fault=%v", worked, completed.Load(), err)
	}
}

func TestRunOneWorkflowReportsPanicValueAndStack(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	const diagnostic = "fixture panic\n\tcallback detail"
	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
		panic(diagnostic)
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			checkWorkflowFailureFixture(t, r.Body, claim.workflowFence, diagnostic, true)
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := worker.RunOneWorkflow(t.Context())
	var panicFailure *workflowPanicError
	if !worked || !errors.As(err, &panicFailure) || panicFailure.value != diagnostic {
		t.Fatalf("unexpected worker result, worked=%v fault=%v", worked, err)
	}
}

func TestRunOneWorkflowReportsHistoryMismatchThroughTheTypedReason(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.Events = append(claim.Events, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start))
	claim.LastSequence = 3
	var reports atomic.Int32
	worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		return workflow.SideEffect(ctx, func() (string, error) { return "", nil })
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reports.Add(1)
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
				body.Failure.Type != "GoWorkflowTaskFailure" ||
				body.Failure.Message != "Go workflow command does not match history" ||
				body.Failure.Reason != "recorded_command_mismatch" ||
				!strings.Contains(body.Failure.Stack, "side effect") {
				t.Errorf("unexpected workflow failure report %+v, %v", body, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := worker.RunOneWorkflow(t.Context())
	var mismatch *ShapeMismatch
	if !worked || reports.Load() != 1 || !errors.As(err, &mismatch) || mismatch.Reason != "recorded_command_mismatch" {
		t.Fatalf("unexpected worker result, worked=%v reports=%d fault=%v", worked, reports.Load(), err)
	}
}

func checkWorkflowFailureFixture(t *testing.T, body io.Reader, fence workflowFence, diagnostic string, withStack bool) {
	t.Helper()
	var received struct {
		workflowFence
		Failure struct {
			Type    string `json:"type"`
			Message string `json:"message"`
			Stack   string `json:"stack_trace"`
		} `json:"failure"`
	}
	err := json.NewDecoder(body).Decode(&received)
	message := "Go workflow task failed"
	stackMatches := strings.Contains(received.Failure.Stack, diagnostic)
	if withStack {
		message = "Go workflow handler panicked"
		stackMatches = stackMatches && strings.Contains(received.Failure.Stack, "TestRunOneWorkflowReportsPanicValueAndStack")
	}
	if err != nil || received.workflowFence != fence || received.Failure.Type != "GoWorkflowTaskFailure" ||
		received.Failure.Message != message || !stackMatches {
		t.Errorf("unexpected workflow failure report %+v, %v", received, err)
	}
}

func newWorkflowClaimFixture(t *testing.T) workflowClaim {
	t.Helper()
	claim := workflowClaim{
		workflowFence: workflowFence{LeaseOwner: "owner", Attempt: 2},
		TaskID:        "task-1", Kind: "workflow", WorkflowID: "workflow-1", RunID: "run-1", Type: "fixture.workflow",
		LeaseExpires: time.Now().Add(time.Minute), PayloadCodec: "avro", LastSequence: 2,
		Arguments: json.RawMessage(`"` + encodeHistoryValue(t, []any{durableworkflow.Unit{}}) + `"`),
	}
	claim.Events = []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	claim.Clock.Schema = "durable-workflow.worker-replay-clock/v1"
	claim.Clock.Source = "run_started_at"
	claim.Clock.RunID = claim.RunID
	claim.Clock.Start = time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	return claim
}

func writeWorkflowClaimFixture(w http.ResponseWriter, claim workflowClaim) {
	_ = json.NewEncoder(w).Encode(struct {
		Task workflowClaim `json:"task"`
	}{Task: claim})
}

func newWorkflowTaskHTTPWorker[Out any](t *testing.T, callback func(workflow.Context, durableworkflow.Unit) (Out, error), serve http.HandlerFunc) *Registration {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/cluster/info" { // read again before a value is refused
			_, _ = io.WriteString(w, `{}`)
			return
		}
		expected := workflowTurnsProtocol
		if r.URL.Path == workflowFixturePath+"/deliver-cancellation" || !strings.HasPrefix(r.URL.Path, workflowTaskPath) {
			expected = protocolVersion
		}
		if r.Method != http.MethodPost || r.Header.Get(protocolHeader) != expected {
			t.Errorf("unexpected method or worker protocol for %s", r.URL.Path)
		}
		serve(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Registration{
		http: client, workerID: "owner", taskQueue: "queue", token: fixtureFence,
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1), querySlot: make(chan struct{}, 1),
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		workflows: map[string]registeredHandler[workflow.Context]{"fixture.workflow": bindHandler(RegistrationSite{}, callback)},
	}
}
