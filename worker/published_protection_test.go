package worker_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// frameProtector has the form of a real protector, without a cipher.
type frameProtector struct{}

func (frameProtector) Seal(_ payload.Context, frame []byte) (avro.ProtectedValue, error) {
	return avro.ProtectedValue{KeyID: "k1", Nonce: make([]byte, 24), Ciphertext: append(make([]byte, 16), frame...)}, nil
}

func (frameProtector) Open(_ payload.Context, value avro.ProtectedValue) ([]byte, error) {
	return value.Ciphertext[16:], nil
}

type lockedBuffer struct {
	lock sync.Mutex
	text bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.text.Write(p)
}

func (b *lockedBuffer) String() string {
	b.lock.Lock()
	defer b.lock.Unlock()
	return b.text.String()
}

// TestPublishedServerWithPayloadProtection runs the steps that payload
// protection doesn't cover and reads what the worker sends.
func TestPublishedServerWithPayloadProtection(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Case string `json:"case"`
	}
	const secret = "refund for Maria Jones"
	echo := dw.Activity[input, string]("echo")
	codec := payload.Codec{Protector: frameProtector{}}
	for name, want := range map[string]string{
		"scope":  "",
		"local":  "Payload protection doesn't cover local activities, so this workflow can't run one while protection is on.",
		"signal": "Payload protection doesn't cover signals to other workflows, so this workflow can't send one while protection is on.",
		"nexus":  "Payload protection doesn't cover Nexus operations, so this workflow can't start one while protection is on.",
		"stream": "Payload protection doesn't cover workflow streams, so this workflow can't write to one while protection is on.",
		"inbox":  "Payload protection doesn't cover message streams, so this workflow can't read from one while protection is on.",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
			defer cancel()
			var sent, logged lockedBuffer
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.ErrorLog = log.New(io.Discard, "", 0)
			wire := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				body, _ := io.ReadAll(request.Body)
				_, _ = sent.Write(append(body, '\n'))
				request.Body = io.NopCloser(bytes.NewReader(body))
				proxy.ServeHTTP(w, request)
			}))
			defer wire.Close()
			queue := "protected-" + strings.ToLower(rand.Text())
			flow := dw.Workflow[input, string](queue)
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
					var err error
					switch in.Case {
					case "scope":
						err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
							if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: secret}); err != nil {
								return err
							}
							return workflow.Sleep(ctx, time.Hour)
						})
						var cancelled *workflow.CancellationError
						if !errors.As(err, &cancelled) {
							return "", err
						}
						text, err := workflow.CallActivity(ctx, echo, in)
						return text + " reason=" + cancelled.Reason, err
					case "local":
						_, err = workflow.CallLocalActivity(ctx, echo, in)
					case "signal":
						err = workflow.SignalExternalWorkflow(ctx, "order-42", "", dw.Signal[input]("release"), in)
					case "nexus":
						_, err = workflow.CallServiceOperation(ctx, dw.ServiceOperation[input, string]("pay", "invoices", "create"), in, workflow.ServiceOperationOptions{})
					case "stream":
						err = workflow.CloseStream(ctx, "progress", time.Hour)
					case "inbox":
						_, err = workflow.ReceiveMessages(ctx, dw.MessageStream[input]("notes"), 1)
					}
					_ = err
					return "went on", nil
				}),
				worker.RegisterActivity(&registry, echo, func(context.Context, input) (string, error) { return "clean", nil }),
			); err != nil {
				t.Fatal(err)
			}
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
			if err != nil {
				t.Fatal(err)
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: name})
			if err != nil {
				t.Fatal(err)
			}
			running := worker.New(&registry, worker.Config{Endpoint: wire.URL, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
				PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			result, err := run.Result(ctx)
			if name != "scope" {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
				}
				return
			}
			if err != nil || result != "clean reason=" {
				t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
			}
			if !strings.Contains(sent.String(), "request_scope_cancellation") || strings.Contains(sent.String(), "Maria") {
				t.Fatalf("the worker sent %s", sent.String())
			}
			if text := logged.String(); strings.Count(text, "without its reason") != 1 || strings.Contains(text, "Maria") {
				t.Fatalf("the worker logged %s", text)
			}
		})
	}
}

// TestPublishedServerCleanupSignalsAndCallsNexus cancels a run whose cleanup
// signals another workflow and calls a Nexus operation.
func TestPublishedServerCleanupSignalsAndCallsNexus(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Role string `json:"role"`
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	queue := "cleanup-" + strings.ToLower(rand.Text())
	flow, release := dw.Workflow[input, string](queue), dw.Signal[input]("release")
	register := func() *worker.Registry {
		var registry worker.Registry
		if err := errors.Join(worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
			if in.Role == "other" {
				got, err := workflow.AwaitSignal(ctx, release)
				return got.Role, err
			}
			cancelled := workflow.Sleep(ctx, time.Hour)
			if err := workflow.SignalExternalWorkflow(ctx, queue+"-other", "", release, input{Role: "released"}); err != nil {
				return "", err
			}
			// No such endpoint exists. The history shows that the Server got the call.
			_, _ = workflow.CallServiceOperation(ctx, dw.ServiceOperation[input, string]("missing", "invoices", "create"), in, workflow.ServiceOperationOptions{})
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
			return "", cancelled
		}), worker.RegisterSignal(&registry, flow, release, func(workflow.Context, input) error { return nil })); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	other, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue + "-other", TaskQueue: queue}, input{Role: "other"})
	if err != nil {
		t.Fatal(err)
	}
	run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Role: "cancelled"})
	if err != nil {
		t.Fatal(err)
	}
	var logged lockedBuffer
	running := worker.New(register(), worker.Config{Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
	workerCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = running.Run(workerCtx) }()
	defer func() { stop(); <-stopped }()
	for waiting := false; !waiting; time.Sleep(100 * time.Millisecond) {
		for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if failed != nil {
				t.Fatal(failed)
			}
			waiting = waiting || event.EventType == "TimerScheduled"
		}
	}
	if _, err := run.Cancel(ctx, client.CancelOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, err := other.Result(ctx); err != nil || got != "released" {
		t.Fatalf("the other workflow got %q, %v\n%s", got, err, logged.String())
	}
	_, err = run.Result(ctx)
	var closed *client.Error
	if !errors.As(err, &closed) || closed.Code != "cancelled" {
		t.Fatalf("the run ended with %v\n%s", err, logged.String())
	}
	called := false
	for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
		if failed != nil {
			t.Fatal(failed)
		}
		called = called || strings.HasPrefix(event.EventType, "ServiceCall")
	}
	if !called {
		t.Fatalf("the Nexus call of the cleanup isn't in history\n%s", logged.String())
	}
	history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.ReplayExport(ctx, register(), history); err != nil {
		t.Fatalf("the replay failed: %v", err)
	}
}

// TestPublishedServerTurnsProtectionOn starts a run without protection and
// finishes it on a worker with protection. The first part uses every step
// that a protected workflow can't.
func TestPublishedServerTurnsProtectionOn(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Text string `json:"text"`
	}
	for name, renamed := range map[string]bool{"goes on": false, "with a new stream name": true} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			var protection atomic.Bool
			queue := "turned-on-" + strings.ToLower(rand.Text())
			flow, proceed := dw.Workflow[input, string](queue), dw.Signal[input]("proceed")
			echo, refuse := dw.Activity[input, string]("echo"), dw.Activity[input, string]("refuse")
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
					local, err := workflow.CallLocalActivity(ctx, echo, in)
					if err != nil {
						return "", err
					}
					_, failed := workflow.CallActivity(ctx, refuse, in)
					signalled := workflow.SignalExternalWorkflow(ctx, "nobody", "", proceed, in)
					_, called := workflow.CallServiceOperation(ctx, dw.ServiceOperation[input, string]("missing", "invoices", "create"), in, workflow.ServiceOperationOptions{})
					if failed == nil || signalled == nil || called == nil {
						return "", errors.New("a step that fails has succeeded")
					}
					if err := workflow.CloseStream(ctx, "progress", time.Hour); err != nil {
						return "", err
					}
					stopped := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
						if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "too slow"}); err != nil {
							return err
						}
						return workflow.Sleep(ctx, time.Hour)
					})
					var cancelled *workflow.CancellationError
					if !errors.As(stopped, &cancelled) {
						return "", stopped
					}
					notes, more := dw.MessageStream[input]("notes"), dw.MessageStream[input]("notes")
					if renamed && protection.Load() {
						more = dw.MessageStream[input]("letters")
					}
					if _, err := workflow.ReceiveMessages(ctx, notes, 1); err != nil {
						return "", err
					}
					if _, err := workflow.ReceiveMessages(ctx, more, 1); err != nil {
						return "", err
					}
					got, err := workflow.AwaitSignal(ctx, proceed)
					if err != nil {
						return "", err
					}
					last, err := workflow.CallActivity(ctx, echo, got)
					return local + ", " + cancelled.Reason + ", " + last, err
				}),
				worker.RegisterSignal(&registry, flow, proceed, func(workflow.Context, input) error { return nil }),
				worker.RegisterActivity(&registry, echo, func(_ context.Context, in input) (string, error) { return in.Text, nil }),
				worker.RegisterActivity(&registry, refuse, func(context.Context, input) (string, error) {
					return "", &dw.ApplicationError{Type: "Refused", Message: "no stock", NonRetryable: true, Details: map[string]any{"left": int64(0)}}
				}),
			); err != nil {
				t.Fatal(err)
			}
			// It returns once the worker has registered. The Server has it check
			// the encrypted signal.
			run := func(codec payload.Codec, logged *lockedBuffer) (*client.Client, func()) {
				sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
				if err != nil {
					t.Fatal(err)
				}
				id := queue + "-" + rand.Text()
				running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: id,
					PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(logged, nil))})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				for {
					if _, err := sdk.DescribeWorker(ctx, id); err == nil {
						break
					}
					if ctx.Err() != nil {
						t.Fatalf("the worker never registered\n%s", logged.String())
					}
					time.Sleep(50 * time.Millisecond)
				}
				return sdk, func() { stop(); <-stopped }
			}
			var logged lockedBuffer
			plain, stop := run(payload.Codec{}, &logged)
			started, err := client.Start(ctx, plain, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Text: "first"})
			if err != nil {
				t.Fatal(err)
			}
			waited := func(waits int) {
				for opened := 0; opened < waits; time.Sleep(100 * time.Millisecond) {
					if ctx.Err() != nil {
						t.Fatalf("the run never opened wait %d\n%s", waits, logged.String())
					}
					opened = 0
					for event, failed := range started.HistoryEvents(ctx, client.HistoryOptions{}) {
						if failed != nil {
							t.Fatalf("%v\n%s", failed, logged.String())
						}
						if event.EventType == "SignalWaitOpened" {
							opened++
						}
					}
				}
			}
			send := func(id string) {
				if _, err := client.AppendMessage(ctx, started, dw.MessageStream[input]("notes"), id, input{Text: id}); err != nil {
					t.Fatal(err)
				}
			}
			waited(1)
			send("m-1")
			waited(2)
			stop()
			protection.Store(true)
			codec := payload.Codec{Protector: frameProtector{}, AllowPlainRead: true}
			protected, stop := run(codec, &logged)
			send("m-2")
			if renamed {
				defer stop()
				_, err := started.Result(ctx)
				if err == nil || !strings.Contains(err.Error(), "Payload protection doesn't cover message streams") {
					t.Fatalf("the run ended with %v\n%s", err, logged.String())
				}
				return
			}
			waited(3)
			stop()
			_, stop = run(codec, &logged)
			defer stop()
			handle, err := client.SelectWorkflow[string](ctx, protected, started.WorkflowID)
			if err != nil {
				t.Fatal(err)
			}
			prepared, err := client.PrepareSignal(handle, proceed, input{Text: "second"}, "s-1")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := prepared.Submit(ctx, protected); err != nil {
				t.Fatal(err)
			}
			if result, err := handle.Result(ctx); err != nil || result != "first, too slow, second" {
				t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
			}
		})
	}
}

// TestPublishedServerReturnsProtectedAnswers reads a query, two updates and
// the workflow's result.
func TestPublishedServerReturnsProtectedAnswers(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Text string `json:"text"`
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	queue := "answers-" + strings.ToLower(rand.Text())
	flow := dw.Workflow[input, string](queue)
	look, change := dw.Query[input, string]("look"), dw.Update[input, string]("change")
	type stateKey struct{}
	var registry worker.Registry
	if err := errors.Join(
		worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
			state := in.Text
			ctx = workflow.WithValue(ctx, stateKey{}, &state)
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "done", Revision: "v1"}, func() bool { return strings.HasSuffix(state, "c") })
			return state, err
		}),
		worker.RegisterQuery(&registry, flow, look, func(ctx workflow.ReadOnlyContext, in input) (string, error) {
			return *ctx.Value(stateKey{}).(*string) + in.Text, nil
		}),
		worker.RegisterUpdate(&registry, flow, change, func(ctx workflow.Context, in input) (string, error) {
			state := ctx.Value(stateKey{}).(*string)
			*state += in.Text
			return *state, nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	codec := payload.Codec{Protector: frameProtector{}}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
	if err != nil {
		t.Fatal(err)
	}
	run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Text: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var logged lockedBuffer
	running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
		PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
	workerCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() { defer close(stopped); _ = running.Run(workerCtx) }()
	defer func() { stop(); <-stopped }()
	for waiting := false; !waiting; time.Sleep(100 * time.Millisecond) {
		for event, failed := range run.HistoryEvents(ctx, client.HistoryOptions{}) {
			if failed != nil {
				t.Fatalf("%v\n%s", failed, logged.String())
			}
			waiting = waiting || event.EventType == "ConditionWaitOpened"
		}
	}
	update := func(text string) *client.UpdateHandle[string] {
		prepared, err := client.PrepareUpdate(run, change, input{Text: text}, client.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		handle, err := prepared.Submit(ctx, sdk)
		if err != nil {
			t.Fatalf("%v\n%s", err, logged.String())
		}
		return handle
	}
	if got, err := update("b").Result(ctx); err != nil || got != "ab" {
		t.Fatalf("the update answered %q, %v\n%s", got, err, logged.String())
	}
	if got, err := client.Query(ctx, run, look, input{Text: "?"}); err != nil || got != "ab?" {
		t.Fatalf("the query answered %q, %v\n%s", got, err, logged.String())
	}
	last := update("c")
	if got, err := run.Result(ctx); err != nil || got != "abc" {
		t.Fatalf("the run ended with %q, %v\n%s", got, err, logged.String())
	}
	if got, err := last.Result(ctx); err != nil || got != "abc" {
		t.Fatalf("the later read answered %q, %v\n%s", got, err, logged.String())
	}
}

// TestPublishedServerLeavesOutProtectedDetails fails activities and a workflow
// with details that would be readable on the Server.
func TestPublishedServerLeavesOutProtectedDetails(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type input struct {
		Case string `json:"case"`
	}
	const secret = "card 4111"
	refused := &dw.ApplicationError{Type: "Refused", Message: "refused", NonRetryable: true, Details: map[string]string{"card": secret}}
	step := dw.Activity[input, string]("step")
	codec := payload.Codec{Protector: frameProtector{}}
	for name, want := range map[string]string{
		"activity":  "The workflow failed. Payload protection",
		"panic":     "The workflow failed. Payload protection",
		"heartbeat": "",
		"workflow":  "The workflow failed. Payload protection",
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			queue := "details-" + strings.ToLower(rand.Text())
			flow := dw.Workflow[input, string](queue)
			var registry worker.Registry
			if err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
					if in.Case == "workflow" {
						return "", refused
					}
					return workflow.CallActivityWithOptions(ctx, step, in, workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: map[string]int{"panic": 1}[in.Case]}})
				}),
				worker.RegisterActivity(&registry, step, func(ctx context.Context, in input) (string, error) {
					switch in.Case {
					case "panic":
						panic("out of paper")
					case "heartbeat":
						return "went on", worker.RecordActivityHeartbeat(ctx, worker.ActivityProgress{Details: []byte(`{"card":"` + secret + `"}`)})
					}
					return "", refused
				}),
			); err != nil {
				t.Fatal(err)
			}
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
			if err != nil {
				t.Fatal(err)
			}
			run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, input{Case: name})
			if err != nil {
				t.Fatal(err)
			}
			var logged lockedBuffer
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
				PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			result, err := run.Result(ctx)
			if want == "" && (err != nil || result != "went on") || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
				t.Fatalf("the run ended with %q, %v\n%s", result, err, logged.String())
			}
			if strings.Count(logged.String(), "without its details") != 1 {
				t.Fatalf("the worker logged %s", logged.String())
			}
			history, err := run.ExportPortableHistory(ctx, client.PortableHistoryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			readable := history
			for _, blob := range regexp.MustCompile(`"wwH[A-Za-z0-9+/]+=*"`).FindAll(history, -1) {
				frame, err := base64.StdEncoding.DecodeString(string(bytes.Trim(blob, `"`)))
				if err != nil {
					t.Fatal(err)
				}
				readable = append(readable, frame...)
			}
			if bytes.Contains(readable, []byte(secret)) || bytes.Contains(history, []byte("out of paper")) || bytes.Contains(readable, []byte("goroutine")) {
				t.Fatalf("the history has the details: %q", readable)
			}
		})
	}
}

// TestPublishedServerNeverGetsAProtectedValueInAFailure quotes a value in the error and in the panic of everything that
// a worker runs, and reads what the worker sends. Without a Protector, the same failures have the value.
func TestPublishedServerNeverGetsAProtectedValueInAFailure(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	target, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	type input struct {
		Fails string `json:"fails"`
		Card  string `json:"card"`
	}
	type number struct {
		Fails string `json:"fails"`
		Card  int8   `json:"card"`
	}
	type cards struct {
		Cards map[string]int `json:"cards"`
	}
	const secret = "card 4111"
	fail := func(in input) error {
		switch in.Fails {
		case "panic":
			panic(in.Card)
		case "error":
			return errors.New("declined: " + in.Card)
		case "application error":
			return &dw.ApplicationError{Type: "Declined", Message: "declined: " + in.Card, NonRetryable: true, Cause: errors.New(in.Card)}
		}
		return nil
	}
	type row struct {
		place, fails string
		protected    bool
	}
	rows := []row{{"workflow", "difference", true}, {"workflow", "difference", false}}
	for _, place := range []string{"workflow", "activity", "signal", "query", "update", "validator"} {
		for _, fails := range []string{"panic", "error", "application error", "input"} {
			rows = append(rows, row{place, fails, true}, row{place, fails, false})
		}
	}
	// What the Server isn't told without a Protector either.
	untold := map[string]bool{
		"query/panic": true, "validator/panic": true, "update/panic": true, "update/error": true,
		"workflow/input": true, "activity/input": true, "signal/input": true, "query/input": true, "update/input": true, "validator/input": true,
	}
	for _, row := range rows {
		place, fails, name := row.place, row.fails, row.place+"/"+row.fails
		codec := payload.Codec{}
		if row.protected {
			codec.Protector = frameProtector{}
		}
		sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
		if err != nil {
			t.Fatal(err)
		}
		{
			t.Run(fmt.Sprintf("%s/protected=%v", name, row.protected), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				var sent, logged lockedBuffer
				waits, reported := make(chan struct{}), make(chan struct{})
				var timer, failure sync.Once
				proxy := httputil.NewSingleHostReverseProxy(target)
				proxy.ErrorLog = log.New(io.Discard, "", 0)
				wire := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
					body, _ := io.ReadAll(request.Body)
					_, _ = sent.Write(append([]byte(request.URL.Path+" "), append(body, '\n')...))
					request.Body = io.NopCloser(bytes.NewReader(body))
					proxy.ServeHTTP(w, request)
					if bytes.Contains(body, []byte("start_timer")) {
						timer.Do(func() { close(waits) })
					}
					if bytes.Contains(body, []byte(`"failure":{`)) || bytes.Contains(body, []byte(`"fail_`)) {
						failure.Do(func() { close(reported) })
					}
				}))
				defer wire.Close()
				queue := "text-" + strings.ToLower(rand.Text())
				flow, step := dw.Workflow[input, string](queue), dw.Activity[input, string]("step")
				note, keys := dw.Signal[input]("note"), dw.Activity[cards, string]("keys")
				look, change := dw.Query[input, string]("look"), dw.Update[input, string]("change")
				at := func(here string, in input) error {
					if here != place {
						return nil
					}
					return fail(in)
				}
				var registry worker.Registry
				var replays atomic.Int32
				body := func(ctx workflow.Context, in input) (string, error) {
					if fails == "difference" {
						_, err := workflow.CallActivity(ctx, keys, cards{Cards: map[string]int{fmt.Sprint(in.Card, " ", replays.Add(1)): 1}})
						return "", err
					}
					if err := at("workflow", in); err != nil {
						return "", err
					}
					if place == "activity" {
						return workflow.CallActivityWithOptions(ctx, step, in, workflow.ActivityOptions{RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1}})
					}
					return "", workflow.Sleep(ctx, time.Hour)
				}
				var register []error
				if place == "workflow" && fails == "input" {
					register = append(register, worker.RegisterWorkflow(&registry, dw.Workflow[number, string](queue), func(ctx workflow.Context, in number) (string, error) { return "", nil }))
				} else {
					register = append(register, worker.RegisterWorkflow(&registry, flow, body))
				}
				register = append(register, worker.RegisterActivity(&registry, keys, func(context.Context, cards) (string, error) { return "", nil }))
				if fails == "input" {
					register = append(register,
						worker.RegisterSignal(&registry, flow, dw.Signal[number]("note"), func(workflow.Context, number) error { return nil }),
						worker.RegisterActivity(&registry, dw.Activity[number, string]("step"), func(context.Context, number) (string, error) { return "", nil }),
						worker.RegisterQuery(&registry, flow, dw.Query[number, string]("look"), func(workflow.ReadOnlyContext, number) (string, error) { return "", nil }),
						worker.RegisterUpdate(&registry, flow, dw.Update[number, string]("change"), func(workflow.Context, number) (string, error) { return "", nil }))
				} else {
					register = append(register,
						worker.RegisterSignal(&registry, flow, note, func(_ workflow.Context, in input) error { return at("signal", in) }),
						worker.RegisterActivity(&registry, step, func(_ context.Context, in input) (string, error) { return "", at("activity", in) }),
						worker.RegisterQuery(&registry, flow, look, func(_ workflow.ReadOnlyContext, in input) (string, error) { return "", at("query", in) }),
						worker.RegisterUpdate(&registry, flow, change, func(_ workflow.Context, in input) (string, error) { return "", at("update", in) }))
				}
				register = append(register, worker.RegisterUpdateValidator(&registry, flow, change, func(_ workflow.ReadOnlyContext, in input) error { return at("validator", in) }))
				if err := errors.Join(register...); err != nil {
					t.Fatal(err)
				}
				in := input{Fails: fails, Card: secret}
				run, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, in)
				if err != nil {
					t.Fatal(err)
				}
				running := worker.New(&registry, worker.Config{Endpoint: wire.URL, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
					PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
				workerCtx, stop := context.WithCancel(context.Background())
				stopped := make(chan struct{})
				go func() { defer close(stopped); _ = running.Run(workerCtx) }()
				defer func() { stop(); <-stopped }()
				if place != "workflow" && place != "activity" {
					select {
					case <-waits:
					case <-ctx.Done():
						t.Fatalf("the run doesn't wait\n%s", logged.String())
					}
				}
				switch place {
				case "signal":
					if err := client.Signal(ctx, run, note, in); err != nil {
						t.Fatal(err)
					}
				case "query":
					_, err = client.Query(ctx, run, look, in)
				case "update", "validator":
					var prepared client.PreparedUpdate[string]
					if prepared, err = client.PrepareUpdate(run, change, in, client.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					var handle *client.UpdateHandle[string]
					if handle, err = prepared.Submit(ctx, sdk); err == nil {
						_, err = handle.Result(ctx)
					}
				}
				if err == nil && (place == "query" || place == "update" || place == "validator") || row.protected && err != nil && strings.Contains(err.Error(), secret) {
					t.Errorf("the caller got %v", err)
				}
				select {
				case <-reported:
				case <-ctx.Done():
					t.Fatalf("the worker reported no failure, and the caller got %v\n%s\n%s", err, sent.String(), logged.String())
				}
				text := sent.String()
				if told := strings.Contains(text, "4111"); told == (row.protected || untold[name]) || row.protected && strings.Contains(text, "goroutine") {
					t.Errorf("told = %v, and the worker sent %s", told, text)
				}
				for deadline := time.Now().Add(5 * time.Second); !strings.Contains(logged.String(), "4111") && fails != "input" && time.Now().Before(deadline); {
					time.Sleep(20 * time.Millisecond)
				}
				if row.protected && fails != "input" && !strings.Contains(logged.String(), "4111") {
					t.Errorf("the worker's log doesn't say why: %s", logged.String())
				}
			})
		}
	}
}
