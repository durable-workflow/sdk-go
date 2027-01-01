package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// recordGate holds the worker's requests to a route while it is closed, or
// loses them.
type recordGate struct {
	mu    sync.Mutex
	route string
	lost  bool
	open  chan struct{}
}

func (g *recordGate) close(route string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.route, g.open = route, make(chan struct{})
}

// refuse loses the requests to the route, like a worker that stops before them.
func (g *recordGate) refuse(route string) {
	g.close(route)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lost = true
}

func (g *recordGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.route != "" {
		g.route, g.lost = "", false
		close(g.open)
	}
}

func (g *recordGate) RoundTrip(request *http.Request) (*http.Response, error) {
	g.mu.Lock()
	open := g.open
	held := g.route != "" && strings.HasSuffix(request.URL.Path, g.route)
	lost := held && g.lost
	g.mu.Unlock()
	if lost {
		return nil, errors.New("the request was lost")
	}
	if held {
		select {
		case <-open:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}
	return http.DefaultTransport.RoundTrip(request)
}

// recording is one run that a live Server records.
type recording struct {
	t      *testing.T
	ctx    context.Context
	server string
	sdk    *client.Client
	gate   *recordGate
	handle *client.Handle[json.RawMessage]
	id     string
}

func (r *recording) request(path string) []byte {
	r.t.Helper()
	request, err := http.NewRequestWithContext(r.ctx, http.MethodGet, r.server+"/api/workflows/"+r.id+path, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+os.Getenv("DW_RECORD_TOKEN"))
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	request.Header.Set("X-Namespace", "default")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		r.t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		r.t.Fatalf("%s: HTTP %d %s %v", path, response.StatusCode, body, err)
	}
	return body
}

func (r *recording) export() []byte {
	r.t.Helper()
	return r.request("/runs/" + r.handle.RunID + "/history/export")
}

// until waits for the event, or for count of them.
func (r *recording) until(kind string, count ...int) {
	r.t.Helper()
	want := 1
	if len(count) != 0 {
		want = count[0]
	}
	var kinds []string
	for deadline := time.Now().Add(50 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		var bundle struct {
			Events []struct{ Type string } `json:"history_events"`
		}
		if err := json.Unmarshal(r.export(), &bundle); err != nil {
			r.t.Fatal(err)
		}
		kinds = kinds[:0]
		found := 0
		for _, event := range bundle.Events {
			kinds = append(kinds, event.Type)
			if event.Type == kind {
				found++
			}
		}
		if found >= want {
			return
		}
	}
	r.t.Fatalf("no %s in %v", kind, kinds)
}

func recordSignal[In any](r *recording, ref dw.SignalRef[In], input In) {
	r.t.Helper()
	if err := client.Signal(r.ctx, r.handle, ref, input); err != nil {
		r.t.Fatal(err)
	}
}

func recordUpdate[In any](r *recording, ref dw.UpdateRef[In, string], input In) {
	r.t.Helper()
	if _, err := client.StartUpdate(r.ctx, r.handle, ref, input, client.UpdateOptions{}); err != nil {
		r.t.Fatal(err)
	}
}

// inWindow cancels the scope, and lets something happen before the worker's request to the route.
func inWindow(route string, update, meanwhile func(*recording)) func(*recording) {
	return func(r *recording) {
		r.gate.close(route)
		update(r)
		r.until("CancellationScopeRequested")
		meanwhile(r)
		r.gate.release()
	}
}

func recordStart[In, Out any](ref dw.WorkflowRef[In, Out], input In) func(*recording) {
	return func(r *recording) {
		r.t.Helper()
		handle, err := client.Start(r.ctx, r.sdk, ref, client.StartOptions{WorkflowID: r.id, TaskQueue: r.id}, input)
		if err != nil {
			r.t.Fatal(err)
		}
		if r.handle, err = client.SelectWorkflow[json.RawMessage](r.ctx, r.sdk, r.id); err != nil || r.handle.RunID != handle.RunID {
			r.t.Fatal(err)
		}
	}
}

const recordedVersion = "3.77.1"

// recordedPath is a history that TestRecordHistories recorded. The version in the path is the Server's.
func recordedPath(name string) string {
	if form, found := strings.CutPrefix(name, "around-"); found {
		return filepath.Join("testdata", "around-a-scope", form+".json")
	}
	version := recordedVersion
	switch {
	case strings.HasPrefix(name, "kids-"):
		version = "3.78.0"
	case strings.HasPrefix(name, "begun-"), name == "group-in-cleanup", name == "zero-timers", name == "odd-durations", name == "scope-abandon-before", name == "late-update", name == "late-cancellation":
		version = "3.84.0"
	}
	return filepath.Join("testdata", "native-"+version, name+".json")
}

func recordedExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile(recordedPath(name))
	if err != nil {
		t.Fatal(err)
	}
	return export
}

// exportKinds are the types of an export's events.
func exportKinds(t *testing.T, export []byte) []string {
	t.Helper()
	var kinds []string
	for _, event := range exportEvents(t, export) {
		kinds = append(kinds, event["type"].(string))
	}
	return kinds
}

// TestRecordHistories records the exports of recordedPath again. It runs only with DW_RECORD_SERVER, the address of a
// live Server of recordedVersion. DW_RECORD_TOKEN is its token, and DW_RECORD_ONLY selects by a part of the name.
func TestRecordHistories(t *testing.T) {
	server := os.Getenv("DW_RECORD_SERVER")
	if server == "" {
		t.Skip("set DW_RECORD_SERVER to record histories")
	}
	type story struct {
		registry func(*testing.T) *Registry
		start    func(*recording)
		drive    func(*recording)
		ends     string
	}
	stories := map[string]story{}

	waits := func(t *testing.T) *Registry { return scopeWaitRegistry(t, scopeWaitScoped) }
	stop := func(r *recording) { recordUpdate(r, scopeWaitCancel, scopeWaitInput{Value: "stop"}) }
	for name, opened := range map[string]string{"signal": "SignalWaitOpened", "condition": "ConditionWaitOpened", "future": "ConditionWaitOpened", "nested": "ConditionWaitOpened"} {
		stories["scope-wait-"+name] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: name}), func(r *recording) { r.until(opened); stop(r) }, "WorkflowCompleted"}
	}
	stories["scope-wait-late"] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: "late"}), func(r *recording) {
		r.until("SignalWaitOpened")
		stop(r)
		r.until("TimerScheduled")
		recordSignal(r, scopeWaitApprove, scopeWaitInput{Value: "late"})
	}, "WorkflowCompleted"}
	stories["scope-wait-kept"] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: "kept"}), func(r *recording) {
		r.until("SignalWaitOpened")
		inWindow("/cancellation-scopes/prepare", stop, func(r *recording) { recordSignal(r, scopeWaitGo, scopeWaitInput{Value: "first"}) })(r)
		r.until("CancellationScopeDelivered")
		recordSignal(r, scopeWaitGo, scopeWaitInput{Value: "second"})
	}, "WorkflowCompleted"}
	cancelRun := func(r *recording) {
		if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "stop"}); err != nil {
			r.t.Fatal(err)
		}
	}
	for _, name := range []string{"self", "timed-out"} {
		stories["scope-wait-"+name] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: name}), func(*recording) {}, "WorkflowCompleted"}
	}
	stories["scope-wait-resolved"] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: "resolved"}), func(r *recording) {
		r.until("SignalWaitOpened")
		recordSignal(r, scopeWaitApprove, scopeWaitInput{Value: "approved"})
	}, "WorkflowCompleted"}
	stories["scope-wait-run"] = story{waits, recordStart(scopeWaitWorkflow, scopeWaitInput{Case: "run"}), func(r *recording) { r.until("ConditionWaitOpened"); cancelRun(r) }, "WorkflowCancelled"}

	window := func(t *testing.T) *Registry {
		registry := windowRegistry(t, windowScoped)
		if err := RegisterActivity(registry, windowEcho, func(_ context.Context, in windowInput) (string, error) { return "echo:" + in.Case, nil }); err != nil {
			t.Fatal(err)
		}
		return registry
	}
	for name, outcome := range windowCases {
		opened := map[string]string{"timer": "TimerScheduled", "signal": "SignalWaitOpened", "condition-timeout": "ConditionWaitOpened", "condition-signal": "ConditionWaitOpened"}[name]
		if opened == "" {
			opened = "ChildRunStarted"
		}
		stories["scope-window-"+name] = story{window, recordStart(windowWorkflow, windowInput{Case: name}), func(r *recording) {
			r.until(opened)
			inWindow("/cancellation-scopes/deliver", func(r *recording) { recordUpdate(r, windowCancel, windowInput{Case: name}) }, func(r *recording) {
				r.until("CancellationScopeDeliveryPrepared")
				if outcome == "SignalReceived" {
					recordSignal(r, windowGo, windowInput{Case: "go"})
				}
				r.until(outcome)
			})(r)
		}, "WorkflowCompleted"}
	}

	abandon := func(t *testing.T) *Registry {
		registry := abandonRegistry(t, abandonScoped)
		slow := func(ctx context.Context, in abandonInput) (string, error) {
			wait := map[string]time.Duration{"before": 2, "after": 4, "open": 12}[in.Case] * time.Second
			select {
			case <-time.After(wait):
			case <-ctx.Done():
			}
			return "slow:" + in.Case, nil
		}
		for _, err := range []error{RegisterActivity(registry, abandonSlow, slow),
			RegisterActivity(registry, abandonEcho, func(_ context.Context, in abandonInput) (string, error) { return "echo:" + in.Case, nil })} {
			if err != nil {
				t.Fatal(err)
			}
		}
		return registry
	}
	cancelAbandoned := func(r *recording) { recordUpdate(r, abandonCancel, abandonInput{Case: "stop"}) }
	for name, drive := range map[string]func(*recording){
		"before": inWindow("/cancellation-scopes/deliver", cancelAbandoned, func(r *recording) { r.until("ActivityCompleted") }),
		"after": func(r *recording) {
			cancelAbandoned(r)
			r.until("ActivityCompleted")
			recordSignal(r, abandonFinish, abandonInput{Case: "finish"})
		},
		"open": cancelAbandoned,
	} {
		stories["scope-abandon-"+name] = story{abandon, recordStart(abandonWorkflow, abandonInput{Case: name}), func(r *recording) { r.until("ActivityStarted"); drive(r) }, "WorkflowCompleted"}
	}

	live := func(t *testing.T) *Registry {
		registry := scopeLiveRegistry(t, scopeLiveScoped)
		for _, err := range []error{
			RegisterActivity(registry, scopeLiveEcho, func(_ context.Context, in scopeLiveInput) (string, error) { return "echo:" + in.Case, nil }),
			RegisterActivity(registry, scopeLiveSlow, func(ctx context.Context, in scopeLiveInput) (string, error) {
				select {
				case <-time.After(time.Duration(in.Wait) * time.Second):
					return "slow:" + in.Case, nil
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
		return registry
	}
	for name, opened := range map[string]string{"activity": "ActivityStarted", "timer": "TimerScheduled", "child": "ChildRunStarted"} {
		stories["scope-"+name] = story{live, recordStart(scopeLiveWorkflow, scopeLiveInput{Case: name}), func(r *recording) {
			r.until(opened)
			recordUpdate(r, scopeLiveCancel, scopeLiveInput{Case: "stop"})
		}, "WorkflowCompleted"}
	}

	for name, ends := range map[string]string{"self": "WorkflowCompleted", "nested": "WorkflowCompleted"} {
		stories["scope-"+name] = story{live, recordStart(scopeLiveWorkflow, scopeLiveInput{Case: name}), func(*recording) {}, ends}
	}
	for _, name := range []string{"run", "shielded"} {
		stories["scope-"+name] = story{live, recordStart(scopeLiveWorkflow, scopeLiveInput{Case: name}), func(r *recording) { r.until("TimerScheduled"); cancelRun(r) }, "WorkflowCancelled"}
	}

	stories["scope-can"] = story{live, recordStart(scopeLiveWorkflow, scopeLiveInput{Case: "can"}), func(r *recording) {
		r.until("WorkflowContinuedAsNew")
		next, err := client.SelectWorkflow[json.RawMessage](r.ctx, r.sdk, r.id)
		if err != nil {
			r.t.Fatal(err)
		}
		r.handle = next
	}, "WorkflowCompleted"}

	brief := func(t *testing.T) *Registry { return finishingRegistry(t, 2*time.Second, new(bool)) }
	stopFinishing := func(r *recording) { recordUpdate(r, finishingStop, finishingStep{}) }
	for name, route := range map[string]string{"scope-before-preparation": "/cancellation-scopes/prepare", "scope-after-preparation": "/cancellation-scopes/deliver"} {
		stories["cancelled-while-finishing-"+name] = story{brief, recordStart(finishingWorkflow, finishingInput{Scope: true}), func(r *recording) {
			r.until("ActivityStarted")
			inWindow(route, stopFinishing, func(r *recording) { r.until("ActivityCompleted") })(r)
		}, "WorkflowCompleted"}
	}

	stories["go-decided-race-conditions"] = story{func(t *testing.T) *Registry {
		registry, err := raceRegistry()
		if err != nil {
			t.Fatal(err)
		}
		return registry
	}, recordStart(raceConditions, raceInput{MS: 1500}), func(r *recording) {
		r.until("ActivityStarted")
		recordSignal(r, raceGo, raceSignal{V: "go"})
	}, "WorkflowCompleted"}
	stories["early-condition-sleep"] = story{bufferedSignalRegistry, recordStart(bufferedSignalCount, bufferedSignalOrder{ID: "sleep-first"}), func(r *recording) {
		recordSignal(r, bufferedSignalNote, bufferedSignalOrder{ID: "one"})
		recordSignal(r, bufferedSignalNote, bufferedSignalOrder{ID: "stop"})
	}, "WorkflowCompleted"}
	stories["left-behind-scope-child-retried"] = story{func(t *testing.T) *Registry { return leftBehindRegistryWith(t, 3*time.Second) }, func(r *recording) {
		recordStart(leftBehindFlow, leftBehindInput{Form: "child", Pol: "abandon", Queue: r.id, Scope: true, Fail: true})(r)
	}, func(r *recording) {
		r.until("ChildRunStarted")
		recordUpdate(r, leftBehindStop, leftBehindWork{})
	}, "WorkflowCompleted"}

	for name, late := range map[string]bool{"cancelled": false, "late-ack": true} {
		stories["go-saga-"+name] = story{func(t *testing.T) *Registry { return liveSagaRegistry(t, late) }, recordStart(goSagaWorkflow, goSagaTrip{Scenario: name}), func(r *recording) {
			r.until("ActivityStarted", 6)
			if _, err := r.handle.Cancel(r.ctx, client.CancelOptions{Reason: "traveller cancelled during compensation"}); err != nil {
				r.t.Fatal(err)
			}
			r.until("WorkflowCancelled")
		}, "ActivityCancellationAcknowledged"}
	}

	kidsStories(func(name string, start, drive func(*recording), ends string) {
		stories[name] = story{kidsRegistry, start, drive, ends}
	})

	aroundStories(func(name string, start, drive func(*recording), ends string) {
		stories[name] = story{func(t *testing.T) *Registry { return aroundRegistry(t, func(string) {}) }, start, drive, ends}
	})

	begunStories(func(name string, start, drive func(*recording), ends string) {
		stories[name] = story{begunRegistry, start, drive, ends}
	})
	groupCleanupStories(func(name string, start, drive func(*recording), ends string) {
		stories[name] = story{groupCleanupRegistry, start, drive, ends}
	})
	stories["odd-durations"] = story{zeroTimersRegistry, recordStart(zeroTimersFlow, aroundStep{"odd"}), func(*recording) {}, "WorkflowCompleted"}
	stories["late-cancellation"] = story{lateUpdateRegistry, recordStart(lateUpdateFlow, aroundStep{"shielded"}), lateCancellation, "WorkflowCompleted"}
	stories["late-update"] = story{lateUpdateRegistry, recordStart(lateUpdateFlow, aroundStep{}), lateUpdates, "UpdateRejected"}
	stories["zero-timers"] = story{zeroTimersRegistry, recordStart(zeroTimersFlow, aroundStep{"group"}), func(*recording) {}, "WorkflowCompleted"}

	for _, name := range sortedNames(stories) {
		if only := os.Getenv("DW_RECORD_ONLY"); only != "" && !strings.Contains(name, only) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
			defer cancel()
			sdk, err := client.New(client.Config{Endpoint: server, Token: os.Getenv("DW_RECORD_TOKEN")})
			if err != nil {
				t.Fatal(err)
			}
			r := &recording{t: t, ctx: ctx, server: server, sdk: sdk, gate: &recordGate{}, id: fmt.Sprintf("record-%s-%d", name, time.Now().UnixNano())}
			registered := make(chan struct{})
			running := New(stories[name].registry(t), Config{Endpoint: server, Token: os.Getenv("DW_RECORD_TOKEN"), WorkerID: r.id, TaskQueue: r.id,
				HTTPClient: &http.Client{Transport: r.gate}, OnRegistered: func(HandlerTypes) { close(registered) }})
			stopped, stopWorker := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- running.Run(stopped) }()
			defer func() {
				r.gate.release()
				stopWorker()
				if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
			select {
			case <-registered:
			case err := <-done:
				done <- nil
				t.Fatal(err)
			}
			stories[name].start(r)
			stories[name].drive(r)
			r.until(stories[name].ends)
			export := r.export()
			if err := os.MkdirAll(filepath.Dir(recordedPath(name)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(recordedPath(name), export, 0o644); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// liveSagaRegistry is the saga with activities. The hotel's compensation runs until it is cancelled.
func liveSagaRegistry(t *testing.T, late bool) *Registry {
	t.Helper()
	registry := registerGoSagaTrip(t, workflow.SagaOptions{ContinueOnError: true}, func(err error) error { return err })
	for _, err := range []error{
		RegisterActivity(registry, goSagaBook, func(_ context.Context, in goSagaStep) (string, error) { return in.Name, nil }),
		RegisterActivity(registry, goSagaCharge, func(context.Context, goSagaStep) (string, error) {
			return "", &dw.ApplicationError{Type: "payment.declined", Message: "the card was declined", NonRetryable: true}
		}),
		RegisterActivity(registry, goSagaCancel, func(ctx context.Context, in goSagaStep) (string, error) {
			if !strings.HasSuffix(in.Name, "/hotel") {
				return in.Name, nil
			}
			<-ctx.Done()
			if late {
				time.Sleep(3 * time.Second)
			}
			return "", ctx.Err()
		}),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return registry
}
