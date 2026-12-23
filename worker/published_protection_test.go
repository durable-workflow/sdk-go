package worker_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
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
				LocalActivities: true, PayloadCodec: codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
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
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in input) (string, error) {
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
		}); err != nil {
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
