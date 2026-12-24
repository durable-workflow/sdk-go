package dwlaravel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
	"go.durable-workflow.com/sdk/workflowtest"
	laravel "go.laravel.com"
	laravelconfig "go.laravel.com/config"
	"go.laravel.com/console"
)

func TestLocalDefaultsAndCredentialRoles(t *testing.T) {
	cfg := readConfig(laravelconfig.NewEnv(nil))
	if cfg.RuntimeURL != "http://localhost:8080" || cfg.TaskQueue != "default" || cfg.Namespace != "default" ||
		cfg.RequestTimeout != time.Minute || cfg.PollTimeoutSeconds != 5 {
		t.Fatalf("unexpected defaults: %s", cfg)
	}
	for _, host := range []string{"localhost", "127.0.0.1", "[::1]"} {
		cfg.RuntimeURL = "http://" + host + ":8080"
		local, used := cfg.withLocalCredential(laravelconfig.Local)
		if !used || local.Token != "dev-token" {
			t.Errorf("local credential unavailable for %s", host)
		}
	}
	if _, used := cfg.withLocalCredential(laravelconfig.Production); used {
		t.Error("production accepted the development credential")
	}
	cfg.RuntimeURL = "https://runtime.example.com"
	if _, used := cfg.withLocalCredential(laravelconfig.Local); used {
		t.Error("a remote runtime received the development credential")
	}
	cfg.RuntimeURL = "http://localhost:8080"
	cfg.ClientToken, cfg.WorkerToken = "fixture-control", "fixture-worker"
	configured, used := cfg.withLocalCredential(laravelconfig.Local)
	if used || credential(configured.ClientToken, configured.Token) != "fixture-control" || credential(configured.WorkerToken, configured.Token) != "fixture-worker" {
		t.Error("configured role credentials were replaced")
	}
	if strings.Contains(fmt.Sprint(configured), "fixture-") {
		t.Error("configuration logging revealed a credential")
	}
}

func TestInvalidConfigurationStopsLaravelStartup(t *testing.T) {
	for name, value := range map[string]string{
		runtimeVariable:                      "http://localhost:8080/api",
		"DURABLE_WORKFLOW_RUNTIME_URL":       "ftp://localhost:8080",
		namespaceVariable:                    strings.Repeat("n", 256),
		"DURABLE_WORKFLOW_RUNTIME_NAMESPACE": strings.Repeat("n", 256),
		pollTimeoutVariable:                  "61",
		requestTimeoutVariable:               "9999999999999999",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := laravel.New(laravel.Options{
				Env:      laravelconfig.NewEnv(map[string]string{"APP_ENV": "local", name: value}),
				Packages: []laravel.Package{New(nil)},
			})
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("startup error = %v, want the setting name %s", err, name)
			}
		})
	}
}

func TestWorkerRefusesInvalidPollOverrideOrEmptyRegistry(t *testing.T) {
	app, err := laravel.New(laravel.Options{
		Env:      laravelconfig.NewEnv(map[string]string{"APP_ENV": "local", pollTimeoutVariable: "0"}),
		Packages: []laravel.Package{New(nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	terminal := console.New(nil, &output, &output)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"durable-workflow:work", "--poll-timeout=61"}, "--poll-timeout"},
		{[]string{"durable-workflow:work"}, "no workflows or activities are registered"},
	} {
		if err := app.Call(t.Context(), terminal, tc.args...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("worker command = %v, want %q", err, tc.want)
		}
	}
	if strings.Contains(output.String(), "Registered and polling") {
		t.Fatal("a worker without a successful registration announced readiness")
	}
}

// A refused credential ends the command and says what to check. A worker waits
// for a Server that isn't there yet, until it's stopped.
func TestWorkerWithoutARegistrationNeverAnnouncesReadiness(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop bool
		hint string
	}{
		{"refused credential", false, "Check DURABLE_WORKFLOW_WORKER_TOKEN or DURABLE_WORKFLOW_AUTH_TOKEN"},
		{"stopped runtime", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
			}))
			defer server.Close()
			if tc.stop {
				server.Close()
			}
			app, err := laravel.New(laravel.Options{
				Env: laravelconfig.NewEnv(map[string]string{"APP_ENV": "local", runtimeVariable: server.URL}),
				Packages: []laravel.Package{New(func(registry *worker.Registry) error {
					ref := dw.Activity[dw.Unit, string]("fixture.laravel.activity")
					return worker.RegisterActivity(registry, ref, func(context.Context, dw.Unit) (string, error) { return "ok", nil })
				})},
			})
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			terminal := console.New(nil, &output, &output)
			ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
			defer stop()
			err = app.Call(ctx, terminal, "durable-workflow:work")
			if tc.stop && (err != nil || ctx.Err() == nil) {
				t.Fatalf("worker command = %v before it was stopped", err)
			}
			if !tc.stop && (err == nil || !strings.Contains(err.Error(), tc.hint)) {
				t.Fatalf("worker command = %v, want %q", err, tc.hint)
			}
			if strings.Contains(output.String(), "Registered and polling") {
				t.Fatal("a worker with a failed registration announced readiness")
			}
		})
	}
}

func TestTestingEnvironmentRequiresExplicitRuntimeOptIn(t *testing.T) {
	app, err := laravel.New(laravel.Options{
		Env:      laravelconfig.NewEnv(map[string]string{"APP_ENV": "testing"}),
		Packages: []laravel.Package{New(nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Client(app.Context(t.Context())); !errors.Is(err, errTestRuntime) {
		t.Fatalf("client access = %v, want the testing runtime guard", err)
	}
	terminal := console.New(nil, io.Discard, io.Discard)
	if err := app.Call(t.Context(), terminal, "durable-workflow:work"); !errors.Is(err, errTestRuntime) {
		t.Fatalf("worker command = %v, want the testing runtime guard", err)
	}
}

func TestSupervisedShutdownUsesTheFirstForwardedSignal(t *testing.T) {
	if signals := (&workCommand{}).Signals(); len(signals) != 0 {
		t.Fatal("the manual worker must retain the framework's normal signal handling")
	}
	if signals := (&workCommand{supervised: true}).Signals(); len(signals) == 0 {
		t.Fatal("the supervised worker must keep the framework from treating duplicate signals as a forced exit")
	}
	signals := make(chan os.Signal, 2)
	ctx, stopListening := workerShutdownContext(t.Context(), signals)
	defer stopListening()
	signals <- os.Interrupt
	signals <- os.Interrupt
	select {
	case <-ctx.Done():
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatal(ctx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("the first shutdown signal did not start the drain")
	}
}

func TestLaravelWorkerCommandDrainsPublishedCoreWorkflow(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the Laravel worker against the pinned dev Server")
	}
	server := workflowtest.StartDevServer(t)
	type greeting struct{ Name string }
	ref := dw.Workflow[greeting, string]("fixture.laravel.workflow")
	activity := dw.Activity[greeting, string]("fixture.laravel.activity")
	firstStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	firstCancelled := make(chan struct{}, 1)
	app, err := laravel.New(laravel.Options{
		Env: laravelconfig.NewEnv(map[string]string{
			"APP_ENV": "testing", runtimeVariable: server.Endpoint(), "DURABLE_WORKFLOW_TOKEN": server.Token(),
		}),
		Packages: []laravel.Package{New(func(registry *worker.Registry) error {
			if err := worker.RegisterWorkflow(registry, ref, func(ctx workflow.Context, input greeting) (string, error) {
				return workflow.CallActivity(ctx, activity, input)
			}); err != nil {
				return err
			}
			return worker.RegisterActivity(registry, activity, func(ctx context.Context, input greeting) (string, error) {
				if input.Name == "first" {
					firstStarted <- struct{}{}
					select {
					case <-ctx.Done():
						firstCancelled <- struct{}{}
						return "", ctx.Err()
					case <-releaseFirst:
					}
				}
				return "Hello from Laravel Go, " + input.Name, ctx.Err()
			})
		}, func(cfg *Config) { cfg.AllowRuntimeInTests = true })},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, finish := context.WithTimeout(t.Context(), 30*time.Second)
	defer finish()
	var terminalOutput bytes.Buffer
	terminal := console.New(nil, &terminalOutput, &terminalOutput)
	startWorker := func(id string) (context.CancelFunc, <-chan error) {
		commandCtx, stop := context.WithCancel(ctx)
		stopped := make(chan error, 1)
		go func() {
			stopped <- app.Call(commandCtx, terminal, "durable-workflow:work", "--worker-id", id)
		}()
		return stop, stopped
	}
	awaitExit := func(stopped <-chan error) {
		t.Helper()
		select {
		case err := <-stopped:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("Laravel worker did not drain after its command context ended")
		}
	}
	stopOld, oldExited := startWorker("laravel-old")
	defer stopOld()

	sdk, err := Client(app.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	first, err := client.Start(ctx, sdk, ref, client.StartOptions{WorkflowID: "fixture-laravel-first", TaskQueue: "default"}, greeting{"first"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstStarted:
	case err := <-oldExited:
		t.Fatalf("Laravel worker exited before starting the activity: %v", err)
	case <-ctx.Done():
		t.Fatal("Laravel worker did not start the activity")
	}
	stopOld()

	second, err := client.Start(ctx, sdk, ref, client.StartOptions{WorkflowID: "fixture-laravel-second", TaskQueue: "default"}, greeting{"second"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstCancelled:
		t.Fatal("worker shutdown interrupted the accepted activity")
	case err := <-oldExited:
		t.Fatalf("old worker exited while the activity was still running: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	close(releaseFirst)
	awaitExit(oldExited)

	stopNew, newExited := startWorker("laravel-replacement")
	defer stopNew()
	for _, run := range []struct {
		handle *client.Handle[string]
		name   string
		owner  string
	}{
		{first, "first", "laravel-old"},
		{second, "second", "laravel-replacement"},
	} {
		if result, err := run.handle.Result(ctx); err != nil || result != "Hello from Laravel Go, "+run.name {
			t.Fatalf("%s workflow result = %q, %v", run.name, result, err)
		}
		assertOneActivityAttempt(t, ctx, server, run.handle, run.owner)
	}
	stopNew()
	awaitExit(newExited)
	startup := "namespace=default queue=default workflows=[fixture.laravel.workflow] activities=[fixture.laravel.activity] credential_role=worker."
	if got := strings.Count(terminalOutput.String(), startup); got != 2 {
		t.Fatalf("successful registration announcements = %d, want 2", got)
	}
}

func assertOneActivityAttempt(t *testing.T, ctx context.Context, server *workflowtest.DevServer, run *client.Handle[string], owner string) {
	t.Helper()
	body, err := server.ExportHistory(ctx, run.WorkflowID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	type attempt struct {
		ID     string `json:"activity_attempt_id"`
		Number int    `json:"attempt_number"`
		Task   struct {
			Owner string `json:"lease_owner"`
		} `json:"task"`
	}
	var history struct {
		Complete bool `json:"history_complete"`
		Events   []struct {
			Kind    string  `json:"type"`
			Payload attempt `json:"payload"`
		} `json:"history_events"`
	}
	if err := json.Unmarshal(body, &history); err != nil {
		t.Fatal(err)
	}
	var starts, completions []attempt
	for _, event := range history.Events {
		switch event.Kind {
		case "ActivityStarted":
			starts = append(starts, event.Payload)
		case "ActivityCompleted":
			completions = append(completions, event.Payload)
		case "ActivityFailed", "ActivityCancelled", "ActivityTimedOut", "ActivityRetryScheduled":
			t.Fatalf("run %s recorded %s", run.RunID, event.Kind)
		}
	}
	if !history.Complete || len(starts) != 1 || len(completions) != 1 ||
		starts[0].Number != 1 || starts[0].Task.Owner != owner ||
		starts[0].ID == "" || starts[0].ID != completions[0].ID {
		t.Fatalf("run %s did not complete on the original attempt from %s: starts=%+v completions=%+v", run.RunID, owner, starts, completions)
	}
}
