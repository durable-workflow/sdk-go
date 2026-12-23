package worker_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type messageInput struct {
	Text string `json:"text"`
}

// messageMisread is an input that the handler of ask can't read.
type messageMisread struct {
	Text []int `json:"text"`
}

// messageState is what the handlers of a messages test change.
type messageState struct {
	got   []string
	scope *workflow.CancellationScope
}

type messageStateKey struct{}

// messagesOf returns the state in which the handlers collect their messages.
func messagesOf(ctx workflow.Context) *messageState {
	return ctx.Value(messageStateKey{}).(*messageState)
}

// messageRun is a run on a real Server whose worker can stop and start.
type messageRun struct {
	t        *testing.T
	ctx      context.Context
	endpoint string
	token    string
	queue    string
	registry worker.Registry
	handle   *client.Handle[string]
	stop     func()
}

var (
	messageTell  = dw.Signal[messageInput]("tell")
	messageAsk   = dw.Update[messageInput, string]("ask")
	messageStop  = dw.Update[messageInput, string]("stop")
	messageOther = dw.Update[messageMisread, string]("ask")
	messageStep  = dw.Activity[messageInput, string]("step")
	messageNever = dw.Activity[messageInput, string]("never")
)

func newMessageRun(t *testing.T, code func(workflow.Context) (string, error)) *messageRun {
	t.Helper()
	run := &messageRun{t: t, endpoint: os.Getenv("DW_TEST_SERVER_URL"), token: os.Getenv("DW_TEST_SERVER_TOKEN"), queue: "messages-" + rand.Text()}
	if run.endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	t.Cleanup(cancel)
	run.ctx = ctx
	flow := dw.Workflow[messageInput, string](run.queue)
	tell := func(ctx workflow.Context, in messageInput) string {
		state := messagesOf(ctx)
		state.got = append(state.got, in.Text)
		return strings.Join(state.got, ",")
	}
	if err := errors.Join(
		worker.RegisterWorkflow(&run.registry, flow, func(ctx workflow.Context, _ messageInput) (string, error) {
			return code(workflow.WithValue(ctx, messageStateKey{}, &messageState{}))
		}),
		worker.RegisterSignal(&run.registry, flow, messageTell, func(ctx workflow.Context, in messageInput) error { tell(ctx, in); return nil }),
		worker.RegisterUpdate(&run.registry, flow, messageAsk, func(ctx workflow.Context, in messageInput) (string, error) {
			if in.Text == "panic" {
				panic("the handler panics")
			}
			return tell(ctx, in), nil
		}),
		worker.RegisterUpdate(&run.registry, flow, messageStop, func(ctx workflow.Context, in messageInput) (string, error) {
			return tell(ctx, in), messagesOf(ctx).scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Text})
		}),
		worker.RegisterActivity(&run.registry, messageStep, func(_ context.Context, in messageInput) (string, error) { return in.Text, nil }),
		worker.RegisterActivity(&run.registry, messageNever, func(ctx context.Context, _ messageInput) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}),
	); err != nil {
		t.Fatal(err)
	}
	sdk, err := client.New(client.Config{Endpoint: run.endpoint, Token: run.token})
	if err != nil {
		t.Fatal(err)
	}
	if run.handle, err = client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: run.queue, TaskQueue: run.queue}, messageInput{}); err != nil {
		t.Fatal(err)
	}
	run.work(run.endpoint)
	return run
}

// work starts a worker at endpoint, which can be a proxy.
func (run *messageRun) work(endpoint string) {
	running := worker.New(&run.registry, worker.Config{
		Endpoint: endpoint, Token: run.token, TaskQueue: run.queue, WorkerID: "messages-" + rand.Text(),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = running.Run(ctx) }()
	run.stop = func() { cancel(); <-stopped }
	run.t.Cleanup(func() { run.stop() })
}

type messageEvent struct {
	Kind    string `json:"type"`
	TaskID  string `json:"workflow_task_id"`
	Payload map[string]any
}

// events returns the run's history.
func (run *messageRun) events() []messageEvent {
	run.t.Helper()
	export, err := run.handle.ExportPortableHistory(run.ctx, client.PortableHistoryOptions{})
	if err != nil {
		run.t.Fatal(err)
	}
	var bundle struct {
		Body struct {
			Events []messageEvent `json:"history_events"`
		} `json:"replay_body"`
	}
	if err := json.Unmarshal(export, &bundle); err != nil {
		run.t.Fatal(err)
	}
	return bundle.Body.Events
}

func (run *messageRun) kinds() []string {
	run.t.Helper()
	var kinds []string
	for event, err := range run.handle.HistoryEvents(run.ctx, client.HistoryOptions{}) {
		if err != nil {
			run.t.Fatal(err)
		}
		kinds = append(kinds, event.EventType)
	}
	return kinds
}

// waitFor returns once history has count events of the kind.
func (run *messageRun) waitFor(kind string, count int) {
	run.t.Helper()
	for {
		kinds := run.kinds()
		found := 0
		for _, recorded := range kinds {
			if recorded == kind {
				found++
			}
		}
		if found >= count {
			return
		}
		select {
		case <-run.ctx.Done():
			run.t.Fatalf("no %s in %v", kind, kinds)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (run *messageRun) tell(text string) {
	run.t.Helper()
	if err := client.Signal(run.ctx, run.handle, messageTell, messageInput{text}); err != nil {
		run.t.Fatal(err)
	}
}

func (run *messageRun) ask(ref dw.UpdateRef[messageInput, string], text string) *client.UpdateHandle[string] {
	run.t.Helper()
	handle, err := client.StartUpdate(run.ctx, run.handle, ref, messageInput{text}, client.UpdateOptions{})
	if err != nil {
		run.t.Fatal(err)
	}
	return handle
}

// ends checks the run's result, and that its history replays.
func (run *messageRun) ends(want string) []messageEvent {
	run.t.Helper()
	got, err := run.handle.Result(run.ctx)
	if err != nil || got != want {
		run.t.Fatalf("result %q, %v; want %q\n%v", got, err, want, run.kinds())
	}
	export, err := run.handle.ExportPortableHistory(run.ctx, client.PortableHistoryOptions{})
	if err != nil {
		run.t.Fatal(err)
	}
	if err := worker.ReplayExport(run.ctx, &run.registry, export); err != nil {
		run.t.Fatalf("replay: %v\n%v", err, run.kinds())
	}
	return run.events()
}

func awaitMessages(ctx workflow.Context, count int, limit time.Duration) (bool, error) {
	state := messagesOf(ctx)
	return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: fmt.Sprint("messages-", count), Revision: "v1", Timeout: limit},
		func() bool { return len(state.got) >= count })
}

func messageStepIn(ctx workflow.Context, text string) (string, error) {
	return workflow.CallActivity(ctx, messageStep, messageInput{text})
}

func messageRace(ctx workflow.Context, count int) (int, error) {
	state := messagesOf(ctx)
	ready, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: fmt.Sprint("race-", count), Revision: "v1"},
		func() bool { return len(state.got) >= count })
	if err != nil {
		return 0, err
	}
	won, err := workflow.Select(ctx, workflow.PrepareTimer(time.Hour), ready)
	if err != nil {
		return 0, err
	}
	return won.Index(), won.CancelLosers()
}

// A worker finds a true condition itself, and goes on in the same task. The
// steps after it stand in the task that ends the wait.
func TestPublishedServerConditionGoesOnInTheSameTask(t *testing.T) {
	for name, test := range map[string]struct {
		wait func(workflow.Context) (string, error)
		last string
	}{
		"alone": {func(ctx workflow.Context) (string, error) {
			met, err := awaitMessages(ctx, 2, 0)
			return fmt.Sprint(met), err
		}, "true a,b"},
		"with a time limit": {func(ctx workflow.Context) (string, error) {
			met, err := awaitMessages(ctx, 2, time.Hour)
			return fmt.Sprint(met), err
		}, "true a,b"},
		"in a race": {func(ctx workflow.Context) (string, error) {
			won, err := messageRace(ctx, 2)
			return fmt.Sprint(won), err
		}, "1 a,b"},
		"in a group": {func(ctx workflow.Context) (string, error) {
			met, err := workflow.Parallel(ctx,
				func(ctx workflow.Context) (bool, error) { return awaitMessages(ctx, 1, 0) },
				func(ctx workflow.Context) (bool, error) { return awaitMessages(ctx, 2, 0) })
			return fmt.Sprint(met), err
		}, "[true true] a,b"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				got, err := test.wait(ctx)
				if err != nil {
					return "", err
				}
				return messageStepIn(ctx, got+" "+strings.Join(messagesOf(ctx).got, ","))
			})
			run.waitFor("ConditionWaitOpened", 1)
			run.tell("a")
			run.waitFor("SignalApplied", 1)
			run.stop()
			run.tell("b")
			run.work(run.endpoint)
			events := run.ends(test.last)
			ended := slices.IndexFunc(events, func(event messageEvent) bool { return event.Kind == "ConditionWaitSatisfied" && event.TaskID != "" })
			step := slices.IndexFunc(events, func(event messageEvent) bool { return event.Kind == "ActivityScheduled" })
			if name != "in a group" && events[ended].TaskID != events[step].TaskID {
				t.Errorf("the wait ended in task %s, and the next step began in %s", events[ended].TaskID, events[step].TaskID)
			}
			opened := 0
			for _, event := range events {
				if event.Kind == "ConditionWaitOpened" {
					opened++
				}
			}
			if want := map[bool]int{true: 2, false: 1}[name == "in a group"]; opened != want {
				t.Errorf("%d waits, want %d", opened, want)
			}
		})
	}
}

// A race whose condition is already true starts nothing else.
func TestPublishedServerRaceThatIsDecidedStartsNothing(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if _, err := awaitMessages(ctx, 1, 0); err != nil {
			return "", err
		}
		won, err := messageRace(ctx, 1)
		if err != nil {
			return "", err
		}
		if _, err := messageStepIn(ctx, "after"); err != nil {
			return "", err
		}
		return fmt.Sprint(won), nil
	})
	run.tell("a")
	for _, event := range run.ends("1") {
		if event.Kind == "TimerScheduled" {
			t.Error("the race started its timer")
		}
	}
}

// After a step, one task brings a signal and three updates. Each caller gets
// their own answer, and the workflow goes on.
func TestPublishedServerAnswersEveryMessageOfATask(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if err := workflow.Sleep(ctx, 3*time.Second); err != nil {
			return "", err
		}
		// What arrived before the timer's task is here now (server#2166).
		got := strings.Join(messagesOf(ctx).got, ",")
		return messageStepIn(ctx, got)
	})
	run.waitFor("TimerScheduled", 1)
	run.stop()
	run.tell("a")
	other, err := client.StartUpdate(run.ctx, run.handle, messageOther, messageMisread{[]int{1}}, client.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	broken, works := run.ask(messageAsk, "panic"), run.ask(messageAsk, "b")
	run.waitFor("TimerFired", 1)
	run.work(run.endpoint)
	if got, err := works.Result(run.ctx); err != nil || got != "a,b" {
		t.Errorf("answer %q, %v", got, err)
	}
	for name, handle := range map[string]*client.UpdateHandle[string]{"misread": other, "panicking": broken} {
		if got, err := handle.Result(run.ctx); err == nil {
			t.Errorf("the %s update returned %q", name, got)
		}
	}
	run.ends("a,b")
}

// The worker dies while it completes such a task. The next worker answers the
// same messages, and nothing counts twice.
func TestPublishedServerMessagesSurviveAWorker(t *testing.T) {
	for name, recorded := range map[string]bool{"before the completion is recorded": false, "after it is recorded": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
				if _, err := awaitMessages(ctx, 2, 0); err != nil {
					return "", err
				}
				return messageStepIn(ctx, strings.Join(messagesOf(ctx).got, ","))
			})
			run.waitFor("ConditionWaitOpened", 1)
			run.stop()
			run.tell("a")
			update := run.ask(messageAsk, "b")
			proxy := newOutageProxy(t, run.endpoint)
			died := make(chan struct{}, 1)
			drop := func(r *http.Request) bool {
				if !strings.Contains(r.URL.Path, "/workflow-tasks/") || !strings.HasSuffix(r.URL.Path, "/complete") {
					return false
				}
				select {
				case died <- struct{}{}:
				default:
				}
				return true
			}
			if recorded {
				proxy.lose = func(r *http.Request, _ *http.Response) bool { return drop(r) }
			} else {
				proxy.fault = func(w http.ResponseWriter, r *http.Request) bool {
					if !drop(r) {
						return false
					}
					closeConnection(w)
					return true
				}
			}
			run.work(proxy.URL)
			<-died
			run.stop()
			run.work(run.endpoint)
			if got, err := update.Result(run.ctx); err != nil || got != "a,b" {
				t.Errorf("answer %q, %v", got, err)
			}
			run.ends("a,b")
		})
	}
}

// An update cancels a scope that the workflow waits in.
func TestPublishedServerUpdateCancelsAScope(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			messagesOf(ctx).scope = scope
			_, err := awaitMessages(ctx, 9, time.Hour)
			return err
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) {
			return "", fmt.Errorf("the scope returned %w", err)
		}
		return messageStepIn(ctx, cancelled.Reason+" "+strings.Join(messagesOf(ctx).got, ","))
	})
	run.waitFor("ConditionWaitOpened", 1)
	run.stop()
	run.tell("a")
	stop, after := run.ask(messageStop, "enough"), run.ask(messageAsk, "b")
	run.work(run.endpoint)
	for want, handle := range map[string]*client.UpdateHandle[string]{"a,enough": stop, "a,enough,b": after} {
		if got, err := handle.Result(run.ctx); err != nil || got != want {
			t.Errorf("answer %q, %v; want %q", got, err, want)
		}
	}
	run.ends("enough a,enough,b")
}

// A cancellation waits for the run while its next condition is already true.
func TestPublishedServerCancellationBehindATrueCondition(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return "the timer", err
		}
		if _, err := awaitMessages(ctx, 1, 0); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, time.Hour); err != nil {
			return "", err
		}
		return "not cancelled", nil
	})
	run.waitFor("TimerScheduled", 1)
	run.stop()
	run.tell("a")
	run.waitFor("TimerFired", 1)
	if _, err := run.handle.RequestCancellation(run.ctx, client.CancellationOptions{Reason: "enough"}); err != nil {
		t.Fatal(err)
	}
	run.work(run.endpoint)
	if got, err := run.handle.Result(run.ctx); err == nil || run.ctx.Err() != nil {
		t.Fatalf("result %q, %v: %v", got, err, run.kinds())
	}
	export, err := run.handle.ExportPortableHistory(run.ctx, client.PortableHistoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(run.ctx, &run.registry, export); err != nil {
		t.Fatalf("replay: %v\n%v", err, run.kinds())
	}
	if !slices.Contains(run.kinds(), "ConditionWaitSatisfied") {
		t.Errorf("the condition left no record: %v", run.kinds())
	}
}

// A run that has left its races and groups is cancelled like any other.
func TestPublishedServerCancellationAfterRaces(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if _, err := messageRace(ctx, 1); err != nil {
			return "", err
		}
		if _, err := workflow.Parallel(ctx,
			func(ctx workflow.Context) (bool, error) { return awaitMessages(ctx, 1, 0) },
			func(ctx workflow.Context) (bool, error) { return awaitMessages(ctx, 2, 0) }); err != nil {
			return "", err
		}
		err := workflow.Sleep(ctx, 2*time.Hour)
		if _, failed := messageStepIn(ctx, "cleanup"); failed != nil {
			return "", failed
		}
		return "", err
	})
	run.waitFor("ConditionWaitOpened", 1)
	run.tell("a")
	run.waitFor("ConditionWaitOpened", 2)
	run.tell("b")
	run.waitFor("TimerScheduled", 2)
	if _, err := run.handle.RequestCancellation(run.ctx, client.CancellationOptions{Reason: "enough"}); err != nil {
		t.Fatal(err)
	}
	run.waitFor("WorkflowCancelled", 1)
	if !slices.Contains(run.kinds(), "ActivityCompleted") {
		t.Errorf("the run closed without its cleanup: %v", run.kinds())
	}
}

// Signals that arrive while the workflow waits for something else run their
// handler, and the next AwaitSignal still returns them. A condition takes them.
func TestPublishedServerKeepsSignalsForAwaitSignal(t *testing.T) {
	t.Parallel()
	run := newMessageRun(t, func(ctx workflow.Context) (string, error) {
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return "", err
		}
		var awaited []string
		for range 3 {
			signal, err := workflow.AwaitSignal(ctx, messageTell)
			if err != nil {
				return "", err
			}
			awaited = append(awaited, signal.Text)
		}
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return "", err
		}
		if _, err := awaitMessages(ctx, 3, 0); err != nil {
			return "", err
		}
		last, err := workflow.AwaitSignal(ctx, messageTell)
		return messageStepIn(ctx, fmt.Sprint(awaited, messagesOf(ctx).got, last.Text, err))
	})
	run.waitFor("TimerScheduled", 1)
	run.tell("a")
	run.waitFor("SignalApplied", 1)
	run.stop()
	run.tell("b")
	run.work(run.endpoint)
	run.waitFor("SignalWaitOpened", 1)
	run.tell("c")
	run.waitFor("TimerScheduled", 2)
	run.tell("d")
	run.waitFor("SignalWaitOpened", 2)
	run.tell("e")
	run.ends("[a b c] [a b d]e<nil>")
}
