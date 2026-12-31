package worker_test

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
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

// keyProtector has the key k1. A frame that begins with a one was tampered with.
type keyProtector struct {
	frameProtector
	key    string
	forged bool
}

func (protector keyProtector) Seal(at payload.Context, frame []byte) (avro.ProtectedValue, error) {
	value, err := protector.frameProtector.Seal(at, frame)
	value.KeyID = protector.key
	if protector.forged {
		value.Ciphertext[0] = 1
	}
	return value, err
}

func (protector keyProtector) Open(at payload.Context, value avro.ProtectedValue) ([]byte, error) {
	if value.KeyID != protector.key {
		return nil, payload.ErrKeyUnavailable
	}
	if value.Ciphertext[0] == 1 {
		return nil, errors.New("forged")
	}
	return protector.frameProtector.Open(at, value)
}

// The Server withdraws a signal that the workflow can't read, and the run goes
// on as if it hadn't come (durable-workflow/server#2331).
func TestPublishedServerWithdrawsASignalThatDoesNotFit(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	type amount struct{ N int }
	type text struct{ N string }
	const secret = "not a number"
	proceed, wrong, other := dw.Signal[amount]("go"), dw.Signal[text]("go"), dw.Signal[amount]("other")
	charge, slow := dw.Activity[amount, int]("charge"), dw.Workflow[amount, int]("slow")
	key := payload.Codec{Protector: keyProtector{key: "k1"}}
	for name, form := range map[string]struct {
		body    string
		codec   payload.Codec // the worker's
		sender  payload.Codec // the wrong signal's
		fits    bool          // the first signal's type is right
		times   int           // how often it's sent
		waits   bool          // the run waits for a worker that can read the signal
		rejects int
		want    int
	}{
		"wait":                    {body: "wait", times: 1, rejects: 1, want: 7},
		"wait, three times":       {body: "wait", times: 3, rejects: 3, want: 7},
		"race":                    {body: "race", times: 1, rejects: 1, want: 7},
		"race, the child wins":    {body: "slow race", times: 1, rejects: 1, want: 40},
		"condition":               {body: "condition", times: 1, rejects: 1, want: 7},
		"after a local activity":  {body: "local", times: 1, rejects: 1, want: 7},
		"never read":              {body: "never", times: 1, rejects: 1, want: 1},
		"encrypted":               {body: "wait", codec: key, sender: key, times: 1, rejects: 1, want: 7},
		"not encrypted":           {body: "wait", codec: key, fits: true, times: 1, rejects: 1, want: 7},
		"forged":                  {body: "wait", codec: key, sender: payload.Codec{Protector: keyProtector{key: "k1", forged: true}}, fits: true, times: 1, rejects: 1, want: 7},
		"key missing":             {body: "wait", codec: key, sender: payload.Codec{Protector: keyProtector{key: "k2"}}, fits: true, times: 1, waits: true},
		"key missing, condition":  {body: "condition", codec: key, sender: payload.Codec{Protector: keyProtector{key: "k2"}}, fits: true, times: 1, waits: true},
		"key missing, never read": {body: "never", codec: key, sender: payload.Codec{Protector: keyProtector{key: "k2"}}, fits: true, times: 1, want: 1},
		"no keys, never read":     {body: "never", sender: key, fits: true, times: 1, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			queue := "unfit-" + strings.ToLower(rand.Text())
			flow := dw.Workflow[amount, int](queue)
			type state struct{ got []int }
			type stateKey struct{}
			var charged atomic.Int32
			var registry worker.Registry
			handler := func(ctx workflow.Context, in amount) error {
				if held, ok := ctx.Value(stateKey{}).(*state); ok {
					held.got = append(held.got, in.N)
				}
				return nil
			}
			if form.body != "condition" {
				handler = nil
			}
			err := errors.Join(
				worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ amount) (int, error) {
					held := &state{}
					ctx = workflow.WithValue(ctx, stateKey{}, held)
					switch form.body {
					case "race", "slow race":
						signal, err := workflow.PrepareSignal(proceed)
						if err != nil {
							return 0, err
						}
						tenths := 40
						if form.body == "race" {
							tenths = 1000
						}
						child, err := workflow.PrepareChildWorkflow(slow, amount{tenths})
						if err != nil {
							return 0, err
						}
						won, err := workflow.Select(ctx, signal, child)
						if err != nil {
							return 0, err
						}
						if won.Index() == 1 {
							return child.Get(ctx)
						}
						got, err := signal.Get(ctx)
						return got.N, err
					case "condition":
						_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "got", Revision: "1"}, func() bool { return len(held.got) != 0 })
						return held.got[0], err
					}
					if form.body != "wait" {
						if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
							return 0, err
						}
						if form.codec.Protector == nil {
							if _, err := workflow.CallLocalActivity(ctx, charge, amount{}); err != nil {
								return 0, err
							}
						}
					}
					if form.body == "never" {
						_, err := workflow.CallActivity(ctx, charge, amount{})
						return 1, err
					}
					got, err := workflow.AwaitSignal(ctx, proceed)
					return got.N, err
				}),
				worker.RegisterSignal(&registry, flow, proceed, handler),
				worker.RegisterSignal(&registry, flow, other, func(workflow.Context, amount) error { return nil }),
				worker.RegisterActivity(&registry, charge, func(context.Context, amount) (int, error) { return int(charged.Add(1)), nil }),
				worker.RegisterWorkflow(&registry, slow, func(ctx workflow.Context, in amount) (int, error) {
					return in.N, workflow.Sleep(ctx, time.Duration(in.N)*100*time.Millisecond)
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			connect := func(codec payload.Codec) *client.Client {
				sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: "default", PayloadCodec: codec})
				if err != nil {
					t.Fatal(err)
				}
				return sdk
			}
			var logged lockedBuffer
			running := worker.New(&registry, worker.Config{Endpoint: endpoint, Token: token, Namespace: "default", TaskQueue: queue, WorkerID: queue,
				PayloadCodec: form.codec, Logger: slog.New(slog.NewTextHandler(&logged, nil))})
			workerCtx, stop := context.WithCancel(context.Background())
			stopped := make(chan struct{})
			go func() { defer close(stopped); _ = running.Run(workerCtx) }()
			defer func() { stop(); <-stopped }()
			run, err := client.Start(ctx, connect(form.codec), flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, amount{})
			if err != nil {
				t.Fatal(err)
			}
			history := func() (kinds, reasons []string) {
				for event, err := range run.HistoryEvents(t.Context(), client.HistoryOptions{}) {
					if err != nil {
						t.Fatal(err)
					}
					kinds = append(kinds, event.EventType)
					if event.EventType == "SignalRejected" {
						reasons = append(reasons, string(event.Payload))
					}
				}
				return kinds, reasons
			}
			for opened := false; !opened && ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
				kinds, _ := history()
				opened = slices.ContainsFunc(kinds, func(kind string) bool {
					return kind == "SignalWaitOpened" || kind == "ConditionWaitOpened" || kind == "TimerScheduled"
				})
			}
			if ctx.Err() != nil {
				kinds, _ := history()
				t.Fatalf("the workflow doesn't wait: %v\n%s", kinds, logged.String())
			}
			attached, err := client.SelectWorkflow[int](ctx, connect(form.sender), queue)
			if err != nil {
				t.Fatal(err)
			}
			for range form.times {
				if form.fits {
					err = client.Signal(ctx, attached, proceed, amount{5})
				} else {
					err = client.Signal(ctx, attached, wrong, text{secret})
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if form.waits {
				time.Sleep(5 * time.Second)
				kinds, reasons := history()
				if len(reasons) != 0 || slices.Contains(kinds, "WorkflowCompleted") || !strings.Contains(logged.String(), "payload_type_mismatch") {
					t.Fatalf("the run doesn't wait for the key: %v\n%s", kinds, logged.String())
				}
				return
			}
			if form.want == 7 {
				time.Sleep(time.Second)
				if err := client.Signal(ctx, run, proceed, amount{7}); err != nil {
					t.Fatal(err)
				}
			}
			got, err := run.Result(ctx)
			kinds, reasons := history()
			if err != nil || got != form.want {
				t.Errorf("the run ended with %d, %v, not with %d", got, err, form.want)
			}
			if len(reasons) != form.rejects || slices.ContainsFunc(reasons, func(payload string) bool { return !strings.Contains(payload, "invalid_signal_arguments") }) {
				t.Errorf("rejected: %v", reasons)
			}
			if text := logged.String(); strings.Count(text, "A signal doesn't fit") != form.rejects || strings.Contains(text, secret) || strings.Contains(text, "level=ERROR") {
				t.Errorf("the worker logged %s", text)
			}
			if exported, err := run.ExportPortableHistory(t.Context(), client.PortableHistoryOptions{}); err != nil {
				t.Error(err)
			} else if err := worker.ReplayExportWithOptions(t.Context(), &registry, exported, worker.ReplayOptions{PayloadCodec: form.codec, PayloadNamespace: "default"}); err != nil {
				t.Errorf("the replay failed: %v", err)
			}
			if t.Failed() {
				t.Logf("%v\n%s", kinds, logged.String())
			}
		})
	}
}
