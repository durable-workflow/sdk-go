// The fixture leaves runs open and ends them, once built with the previous
// release of the SDK and once with the next one. replay.py runs both.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type input struct{ Value string }

const (
	patchID     = "qualification.replay.version-marker"
	swapped     = "reorder-after-restart"
	sagaFailure = "ReleaseReplayChildFailure"
)

var (
	greeting   = dw.Activity[input, string]("qualification.release-replay.greet")
	compensate = dw.Activity[input, string]("qualification.release-replay.compensate")
	first      = dw.Activity[input, bool]("fixture.first")
	second     = dw.Activity[input, bool]("fixture.second")
	child      = dw.Workflow[input, string]("qualification.release-replay.saga-child")
	answer     = dw.Signal[input]("qualification.release-replay.answer")
	other      = dw.Signal[input]("qualification.release-replay.other")
	decide     = dw.Update[input, string]("qualification.release-replay.decide")
)

type stateKey struct{}

type state struct{ answered, updated string }

// fixture is one run: what a worker does with it before it stops, and how it
// ends under the next worker.
type fixture struct {
	name string
	// tasks are the tasks that the first worker does: w for a workflow task,
	// a for an activity.
	tasks string
	// checkpoint is the last event before the worker stops.
	checkpoint string
	// message goes to the run while no worker runs, or to the next worker.
	message string
	early   bool
	result  string
	handler func(workflow.Context, input) (string, error)
}

func (f fixture) ref() dw.WorkflowRef[input, string] {
	if f.name == swapped || f.name == "ordered" {
		return dw.Workflow[input, string]("fixture.ordered")
	}
	return dw.Workflow[input, string]("qualification.release-replay." + f.name)
}

// The first six are the shared cases of durable-workflow/.github,
// conformance/cross-release-replay. Their recorded histories hold these names.
var fixtures = []fixture{
	{name: "single-activity", tasks: "wa", checkpoint: "ActivityCompleted", result: "Hello, replay!",
		handler: func(ctx workflow.Context, arg input) (string, error) {
			return workflow.CallActivity(ctx, greeting, arg)
		}},
	{name: "signal-wait", tasks: "w", checkpoint: "SignalWaitOpened", message: "signal", result: "replay signal",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			value, err := workflow.AwaitSignal(ctx, answer)
			return value.Value, err
		}},
	{name: "condition-timeout", tasks: "w", checkpoint: "ConditionWaitOpened", result: "timed out",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "fixture.ready", Revision: "v1", Timeout: time.Second},
				func() bool { return false })
			if ready {
				return "", errors.New("the condition became true")
			}
			return "timed out", err
		}},
	{name: "update-wait", tasks: "w", checkpoint: "UpdateAccepted", message: "update", early: true, result: "replay update",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			_, err := workflow.AwaitSignal(ctx, answer)
			return ctx.Value(stateKey{}).(*state).updated, err
		}},
	{name: "version-marker", tasks: "w", checkpoint: "VersionMarkerRecorded", message: "signal", result: "patched",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			version, err := workflow.GetVersion(ctx, patchID, workflow.DefaultVersion, 1)
			if err != nil {
				return "", err
			}
			if _, err := workflow.AwaitSignal(ctx, answer); err != nil {
				return "", err
			}
			if again, err := workflow.GetVersion(ctx, patchID, workflow.DefaultVersion, 1); err != nil || again != version || version != 1 {
				return "", errors.Join(err, fmt.Errorf("the version was %d and is %d", version, again))
			}
			return "patched", nil
		}},
	{name: "saga-compensation", tasks: "ww", checkpoint: "ChildRunFailed", result: "compensated: replay",
		handler: func(ctx workflow.Context, arg input) (string, error) {
			_, err := workflow.CallChildWorkflow(ctx, child, arg)
			var cause *dw.ApplicationError
			if !errors.As(err, &cause) || cause.Type != sagaFailure {
				return "", fmt.Errorf("expected the child's failure, got %v", err)
			}
			return workflow.CallActivity(ctx, compensate, arg)
		}},
	{name: "early-signal", tasks: "w", checkpoint: "SignalWaitOpened", message: "signal", early: true, result: "replay signal",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			value, err := workflow.AwaitSignal(ctx, answer)
			return value.Value, err
		}},
	{name: "continue-as-new", tasks: "ww", checkpoint: "SignalWaitOpened", message: "signal", result: "continued: replay signal",
		handler: func(ctx workflow.Context, arg input) (string, error) {
			if arg.Value == "replay" {
				return "", workflow.ContinueAsNew(ctx, input{Value: "continued"})
			}
			value, err := workflow.SideEffect(ctx, func() (string, error) { return arg.Value, nil })
			if err != nil {
				return "", err
			}
			signal, err := workflow.AwaitSignal(ctx, answer)
			return value + ": " + signal.Value, err
		}},
	{name: "activity-group", tasks: "wa", checkpoint: "ActivityCompleted", result: "Hello, left! Hello, right!",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			call := func(value string) func(workflow.Context) (string, error) {
				return func(ctx workflow.Context) (string, error) {
					return workflow.CallActivity(ctx, greeting, input{Value: value})
				}
			}
			values, err := workflow.Parallel(ctx, call("left"), call("right"))
			if err != nil {
				return "", err
			}
			return values[0] + " " + values[1], nil
		}},
	{name: "condition-group", tasks: "w", checkpoint: "ConditionWaitOpened", message: "signal", result: "true true",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			wait := func(key string) func(workflow.Context) (bool, error) {
				return func(ctx workflow.Context) (bool, error) {
					return workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: key, Revision: "v1", Timeout: time.Minute}, answered(ctx))
				}
			}
			values, err := workflow.Parallel(ctx, wait("left"), wait("right"))
			if err != nil {
				return "", err
			}
			return fmt.Sprint(values[0], " ", values[1]), nil
		}},
	{name: "timer-group", tasks: "w", checkpoint: "TimerScheduled", result: "slow fast",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			sleep := func(name string, delay time.Duration) func(workflow.Context) (string, error) {
				return func(ctx workflow.Context) (string, error) { return name, workflow.Sleep(ctx, delay) }
			}
			names, err := workflow.Parallel(ctx, sleep("slow", 3*time.Second), sleep("fast", time.Second))
			if err != nil {
				return "", err
			}
			return names[0] + " " + names[1], nil
		}},
	{name: "race-activity", tasks: "wa", checkpoint: "SelectionResolved", result: "Hello, replay!",
		handler: func(ctx workflow.Context, arg input) (string, error) {
			call, err := workflow.PrepareActivity(greeting, arg)
			if err != nil {
				return "", err
			}
			race, err := workflow.Select(ctx, call, workflow.PrepareTimer(time.Hour))
			if err != nil {
				return "", err
			}
			if err := race.CancelLosers(); err != nil {
				return "", err
			}
			return call.Get(ctx)
		}},
	{name: "race-signal", tasks: "w", checkpoint: "SignalWaitOpened", message: "signal", early: true, result: "0",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			one, err := workflow.PrepareSignal(answer)
			if err != nil {
				return "", err
			}
			two, err := workflow.PrepareSignal(other)
			if err != nil {
				return "", err
			}
			race, err := workflow.Select(ctx, one, two)
			return fmt.Sprint(race.Index()), err
		}},
	{name: "race-condition", tasks: "w", checkpoint: "ConditionWaitOpened", message: "signal", result: "1",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			condition, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "answered", Revision: "v1"}, answered(ctx))
			if err != nil {
				return "", err
			}
			race, err := workflow.Select(ctx, workflow.PrepareTimer(time.Hour), condition)
			return fmt.Sprint(race.Index()), err
		}},
	{name: "scope", tasks: "w", checkpoint: "TimerScheduled", result: "left the scope",
		handler: func(ctx workflow.Context, _ input) (string, error) {
			return "left the scope", workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return workflow.Sleep(ctx, time.Second)
				})
		}},
	{name: "ordered", tasks: "wawa", checkpoint: "ActivityCompleted", result: "in order", handler: ordered},
	// replay.py swaps the two recorded results of this run while no worker
	// runs. The next worker has to notice it.
	{name: swapped, tasks: "wawa", checkpoint: "ActivityCompleted", handler: ordered},
}

func ordered(ctx workflow.Context, arg input) (string, error) {
	if ok, err := workflow.CallActivity(ctx, first, arg); err != nil || !ok {
		return "swapped", errors.Join(err, workflow.Sleep(ctx, time.Second))
	}
	_, err := workflow.CallActivity(ctx, second, arg)
	return "in order", errors.Join(err, workflow.Sleep(ctx, time.Second))
}

func answered(ctx workflow.Context) func() bool {
	return func() bool { return ctx.Value(stateKey{}).(*state).answered != "" }
}

func (f fixture) registry() (*worker.Registry, error) {
	var registry worker.Registry
	ref := f.ref()
	err := errors.Join(
		worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, arg input) (string, error) {
			return f.handler(workflow.WithValue(ctx, stateKey{}, new(state)), arg)
		}),
		worker.RegisterWorkflow(&registry, child, func(workflow.Context, input) (string, error) {
			return "", &dw.ApplicationError{Type: sagaFailure, Message: "the child failed", NonRetryable: true}
		}),
		worker.RegisterSignal(&registry, ref, answer, func(ctx workflow.Context, arg input) error {
			ctx.Value(stateKey{}).(*state).answered = arg.Value
			return nil
		}),
		worker.RegisterSignal(&registry, ref, other, func(workflow.Context, input) error { return nil }),
		worker.RegisterActivity(&registry, greeting, func(_ context.Context, arg input) (string, error) { return "Hello, " + arg.Value + "!", nil }),
		worker.RegisterActivity(&registry, compensate, func(_ context.Context, arg input) (string, error) { return "compensated: " + arg.Value, nil }),
		worker.RegisterActivity(&registry, first, func(context.Context, input) (bool, error) { return true, nil }),
		worker.RegisterActivity(&registry, second, func(context.Context, input) (bool, error) { return false, nil }),
	)
	// Go 1.26 refuses a group of conditions in a workflow with an update.
	if f.message == "update" {
		err = errors.Join(err, worker.RegisterUpdate(&registry, ref, decide, func(ctx workflow.Context, arg input) (string, error) {
			ctx.Value(stateKey{}).(*state).updated += arg.Value
			return arg.Value, nil
		}))
	}
	return &registry, err
}

type server struct {
	endpoint, token string
	sdk             *client.Client
}

func connect() (server, error) {
	s := server{endpoint: os.Getenv("DW_ENDPOINT"), token: os.Getenv("DW_AUTH_TOKEN")}
	var err error
	s.sdk, err = client.New(client.Config{Endpoint: s.endpoint, Token: s.token})
	return s, err
}

type history struct {
	Events []struct {
		Kind     string `json:"type"`
		Sequence int    `json:"sequence"`
		Payload  struct {
			ContinuedTo string `json:"continued_to_run_id"`
			ChildID     string `json:"child_workflow_instance_id"`
			ChildRunID  string `json:"child_workflow_run_id"`
		} `json:"payload"`
	} `json:"history_events"`
}

// export writes the run's history to a file.
func (s server) export(ctx context.Context, workflowID, runID, file string) (history, error) {
	var recorded history
	path := "/api/workflows/" + url.PathEscape(workflowID) + "/runs/" + url.PathEscape(runID) + "/history/export"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.endpoint+path, nil)
	if err != nil {
		return recorded, err
	}
	request.Header.Set("Authorization", "Bearer "+s.token)
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return recorded, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		return recorded, errors.Join(err, fmt.Errorf("%s: HTTP %d: %.300s", path, response.StatusCode, data))
	}
	return recorded, errors.Join(json.Unmarshal(data, &recorded), os.WriteFile(file, data, 0o600))
}

func (s server) register(ctx context.Context, f fixture, queue string) (*worker.Registration, error) {
	registry, err := f.registry()
	if err != nil {
		return nil, err
	}
	return worker.Register(ctx, registry, worker.Config{
		Endpoint: s.endpoint, Token: s.token, TaskQueue: queue, WorkerID: fmt.Sprint(queue, "-", os.Getpid()),
		PollTimeout: -1,
	})
}

// do polls until the worker has done one task.
func do(ctx context.Context, step func(context.Context) (bool, error)) error {
	for {
		if worked, err := step(ctx); worked || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Millisecond):
		}
	}
}

type left struct {
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	Checkpoint int    `json:"checkpoint_history_sequence"`
}

func (f fixture) send(ctx context.Context, s server, run left) error {
	handle, err := client.SelectRun[string](s.sdk, run.WorkflowID, run.RunID)
	if err != nil {
		return err
	}
	if f.message == "signal" {
		return client.Signal(ctx, handle, answer, input{Value: "replay signal"})
	}
	_, err = client.StartUpdate(ctx, handle, decide, input{Value: "replay update"}, client.UpdateOptions{RequestID: "replay-update"})
	return err
}

// leave starts the run, does its first tasks and stops the worker.
func (f fixture) leave(ctx context.Context, s server, workflowID, file string) error {
	registration, err := s.register(ctx, f, workflowID)
	if err != nil {
		return err
	}
	defer func() { _ = registration.Deregister(context.WithoutCancel(ctx)) }()
	handle, err := client.Start(ctx, s.sdk, f.ref(), client.StartOptions{WorkflowID: workflowID, TaskQueue: workflowID}, input{Value: "replay"})
	if err != nil {
		return err
	}
	for _, task := range f.tasks {
		step := registration.RunOneWorkflow
		if task == 'a' {
			step = registration.RunOneActivity
		}
		var failed *dw.ApplicationError
		if err := do(ctx, step); err != nil && (!errors.As(err, &failed) || failed.Type != sagaFailure) {
			return err
		}
	}
	run := left{WorkflowID: workflowID, RunID: handle.RunID}
	if f.name == "continue-as-new" {
		recorded, err := s.export(ctx, workflowID, run.RunID, file+".original.json")
		if err != nil {
			return err
		}
		run.RunID = recorded.Events[len(recorded.Events)-1].Payload.ContinuedTo
	}
	if f.message == "update" {
		if err := f.send(ctx, s, run); err != nil {
			return err
		}
	}
	recorded, err := s.export(ctx, workflowID, run.RunID, file+".left.json")
	if err != nil {
		return err
	}
	for _, event := range recorded.Events {
		if event.Kind == f.checkpoint {
			run.Checkpoint = event.Sequence
		}
	}
	if run.Checkpoint == 0 {
		return fmt.Errorf("the run was left without %s", f.checkpoint)
	}
	if f.message == "signal" && f.early {
		if err := f.send(ctx, s, run); err != nil {
			return err
		}
	}
	data, err := json.Marshal(run)
	return errors.Join(err, os.WriteFile(file+".run.json", data, 0o600))
}

func readRun(file string) (run left, err error) {
	data, err := os.ReadFile(file + ".run.json")
	if err == nil {
		err = json.Unmarshal(data, &run)
	}
	return run, err
}

// finish ends a run that another worker has left.
func (f fixture) finish(ctx context.Context, s server, file string) error {
	run, err := readRun(file)
	if err != nil {
		return err
	}
	registration, err := s.register(ctx, f, run.WorkflowID)
	if err != nil {
		return err
	}
	if f.message != "" && !f.early {
		if err := f.send(ctx, s, run); err != nil {
			return err
		}
	}
	handle, err := client.SelectRun[string](s.sdk, run.WorkflowID, run.RunID)
	if err != nil {
		return err
	}
	if f.message == "update" {
		// The update is answered before the signal ends the run.
		if err := do(ctx, registration.RunOneWorkflow); err != nil {
			return err
		}
		if err := client.Signal(ctx, handle, answer, input{Value: "replay signal"}); err != nil {
			return err
		}
	}
	working, stop := context.WithCancel(ctx)
	stopped := make(chan error, 1)
	go func() {
		stopped <- do(working, func(ctx context.Context) (bool, error) {
			_, failed := registration.RunOneWorkflow(ctx)
			_, err := registration.RunOneActivity(ctx)
			return false, errors.Join(failed, err)
		})
		stop()
	}()
	result, err := handle.Result(working)
	stop()
	if failed := <-stopped; err != nil {
		return errors.Join(err, failed)
	}
	if err := registration.Deregister(ctx); err != nil {
		return err
	}
	if result != f.result {
		return fmt.Errorf("the run returned %q, want %q", result, f.result)
	}
	recorded, err := s.export(ctx, run.WorkflowID, run.RunID, file+".history.json")
	if err != nil {
		return err
	}
	for _, event := range recorded.Events {
		if event.Kind == "ChildWorkflowScheduled" {
			_, err = s.export(ctx, event.Payload.ChildID, event.Payload.ChildRunID, file+".child.json")
		}
	}
	return err
}

func (f fixture) replay(ctx context.Context, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	registry, err := f.registry()
	if err != nil {
		return err
	}
	return worker.ReplayExport(ctx, registry, data)
}

// mismatch prints what a worker says about the run whose results were swapped.
func (f fixture) mismatch(ctx context.Context, s server, file string) error {
	run, err := readRun(file)
	if err != nil {
		return err
	}
	registration, err := s.register(ctx, f, run.WorkflowID)
	if err != nil {
		return err
	}
	return errors.Join(report(do(ctx, registration.RunOneWorkflow)), registration.Deregister(ctx))
}

func report(err error) error {
	var mismatch *worker.ShapeMismatch
	if errors.As(err, &mismatch) {
		if report, ok := mismatch.ConformanceReport(); ok {
			return json.NewEncoder(os.Stdout).Encode(report)
		}
	}
	return fmt.Errorf("expected a shape mismatch, got %v", err)
}

func run(ctx context.Context, args []string) error {
	if len(args) == 3 && args[0] == "replay" {
		for _, f := range fixtures {
			if f.name == args[1] && f.name == swapped {
				return report(f.replay(ctx, args[2]))
			} else if f.name == args[1] {
				return f.replay(ctx, args[2])
			}
		}
		return fmt.Errorf("unknown case %q", args[1])
	}
	if len(args) != 2 {
		return errors.New("usage: fixture leave|finish DIRECTORY, or fixture replay CASE FILE")
	}
	s, err := connect()
	if err != nil {
		return err
	}
	for _, f := range fixtures {
		file := filepath.Join(args[1], f.name)
		switch {
		case args[0] == "leave":
			err = f.leave(ctx, s, filepath.Base(args[1])+"-"+f.name, file)
		case args[0] == "finish" && f.name == swapped:
			err = f.mismatch(ctx, s, file)
		case args[0] == "finish":
			err = f.finish(ctx, s, file)
		}
		if err != nil {
			return fmt.Errorf("%s %s: %w", args[0], f.name, err)
		}
	}
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}
