package worker

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/workflow"
)

func TestNativeScopedWaitExportsReplay(t *testing.T) {
	registry := scopeWaitRegistry(t, scopeWaitScoped)
	for _, name := range []string{"signal", "condition", "future", "resolved", "late", "self", "nested", "timed-out", "run"} {
		t.Run(name, func(t *testing.T) {
			if err := ReplayExport(t.Context(), registry, scopeWaitExport(t, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A signal received for a scoped wait just before the scope's fence stays
// that wait's on Native 3.63.2 (#402): the wait returns the cancellation,
// and Native applies the signal to the same wait on its own task. The next
// AwaitSignal of its name waits for the next signal, and in kept-next the
// one after it too, rather than taking the kept signal.
func TestNativeKeptScopedSignalExportsReplay(t *testing.T) {
	registry := scopeWaitRegistry(t, scopeWaitScoped)
	for name, waits := range map[string]int{"kept": 2, "kept-next": 3} {
		t.Run(name, func(t *testing.T) {
			export := scopeWaitExportAt(t, "3.63.2", name)
			var bundle struct {
				Events []struct {
					Type    string `json:"type"`
					Payload struct {
						Sequence int    `json:"sequence"`
						WaitID   string `json:"signal_wait_id"`
					} `json:"payload"`
				} `json:"history_events"`
			}
			if err := json.Unmarshal(export, &bundle); err != nil {
				t.Fatal(err)
			}
			// Each wait opens and takes one signal. The first one's is
			// applied after its scope's delivery, without a cancellation.
			var opened, applied []string
			delivered := false
			for _, event := range bundle.Events {
				switch event.Type {
				case "SignalWaitOpened":
					opened = append(opened, event.Payload.WaitID)
				case "SignalApplied":
					applied = append(applied, event.Payload.WaitID)
					if len(applied) == 1 && (!delivered || event.Payload.Sequence != 2) {
						t.Fatalf("the kept signal was applied at sequence %d, delivered=%t", event.Payload.Sequence, delivered)
					}
				case "CancellationScopeDelivered":
					delivered = true
				case "SignalWaitCancelled":
					t.Fatal("the kept wait was cancelled")
				}
			}
			if len(opened) != waits || !slices.Equal(applied, opened) {
				t.Fatalf("opened waits %v, applied signals to %v", opened, applied)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestScopedWaitReplayRefusesAChangedWorkflow(t *testing.T) {
	inScope := func(ctx workflow.Context, body func(workflow.Context) error) error {
		return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{},
			func(ctx workflow.Context, _ *workflow.CancellationScope) error { return body(ctx) })
	}
	for name, test := range map[string]struct {
		export string
		body   func(workflow.Context, scopeWaitInput) (string, error)
	}{
		// The signal wait runs outside the recorded scope.
		"wait outside the scope": {"signal", func(ctx workflow.Context, in scopeWaitInput) (string, error) {
			_, err := workflow.AwaitSignal(ctx, scopeWaitApprove)
			return scopeWaitAfter(ctx, in.Case, err)
		}},
		// A timer replaces the scope's signal wait.
		"timer for the wait": {"signal", func(ctx workflow.Context, in scopeWaitInput) (string, error) {
			err := inScope(ctx, func(ctx workflow.Context) error { return workflow.Sleep(ctx, time.Minute) })
			return scopeWaitAfter(ctx, in.Case, err)
		}},
		// The condition wait lost its timeout.
		"untimed condition": {"condition", func(ctx workflow.Context, in scopeWaitInput) (string, error) {
			err := inScope(ctx, func(ctx workflow.Context) error {
				_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
				return err
			})
			return scopeWaitAfter(ctx, in.Case, err)
		}},
		// The inner scope's condition wait moved to the outer scope.
		"moved wait": {"nested", func(ctx workflow.Context, in scopeWaitInput) (string, error) {
			err := inScope(ctx, func(ctx workflow.Context) error {
				_, err := workflow.AwaitCondition(ctx, scopeWaitOptions, func() bool { return false })
				return err
			})
			return scopeWaitAfter(ctx, in.Case, err)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			err := ReplayExport(t.Context(), scopeWaitRegistry(t, test.body), scopeWaitExport(t, test.export))
			if err == nil {
				t.Fatal("a changed workflow replayed the recorded scoped wait")
			}
			t.Log(err)
		})
	}
}

func TestScopedWaitReplayRefusesChangedHistory(t *testing.T) {
	registry := scopeWaitRegistry(t, scopeWaitScoped)
	for name, test := range map[string]struct {
		export string
		edit   func(map[string]any)
	}{
		"a wait cancellation with another schema": {"signal", func(body map[string]any) {
			editEvent(body, signalWaitCancelledEvent, func(payload map[string]any) {
				payload["cancellation_scope"].(map[string]any)["schema"] = "durable-workflow.scoped-wait-cancellation/v2"
			})
		}},
		"a wait cancellation from another preparation": {"condition", func(body map[string]any) {
			editEvent(body, conditionWaitCancelledEvent, func(payload map[string]any) {
				payload["cancellation_scope"].(map[string]any)["preparation_history_event_id"] = "other"
			})
		}},
		"a wait cancellation of another wait": {"signal", func(body map[string]any) {
			editEvent(body, signalWaitCancelledEvent, func(payload map[string]any) { payload["signal_wait_id"] = "other" })
		}},
		"a wait opened in another scope": {"signal", func(body map[string]any) {
			editEvent(body, "SignalWaitOpened", func(payload map[string]any) { payload["cancellation_scope_id"] = "other" })
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editScopeExport(t, scopeWaitExport(t, test.export), test.edit)
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil {
				t.Fatal("replay accepted the changed scoped wait history")
			}
			t.Log(err)
		})
	}
}

func TestCancellationScopeWaitsJoinTheScope(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	for name, test := range map[string]struct {
		body    func(workflow.Context) error
		command string
	}{
		"signal wait": {func(ctx workflow.Context) error {
			_, err := workflow.AwaitSignal(ctx, scopeTestSignal)
			return err
		}, "open_signal_wait"},
		"condition wait": {func(ctx workflow.Context) error {
			_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1", Timeout: time.Minute},
				func() bool { return false })
			return err
		}, "open_condition_wait"},
		"prepared condition": {func(ctx workflow.Context) error {
			future, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return false })
			if err != nil {
				return err
			}
			_, err = future.Get(ctx)
			return err
		}, "open_condition_wait"},
		"prepared signal": {func(ctx workflow.Context) error {
			future, err := workflow.PrepareSignal(scopeTestSignal)
			if err != nil {
				return err
			}
			_, err = future.Get(ctx)
			return err
		}, "open_signal_wait"},
	} {
		t.Run(name, func(t *testing.T) {
			result := runScopeWorkflow(t, history, replayOptions{},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error { return test.body(ctx) })
			if result.err != nil || result.command == nil || result.command.Type != test.command ||
				result.command.Sequence != 2 || result.command.MemberScope != "scope-1" {
				t.Fatalf("result = %+v, err = %v", result, result.err)
			}
			wire, err := json.Marshal(result.command)
			if err != nil || !strings.Contains(string(wire), `"cancellation_scope_id":"scope-1"`) {
				t.Fatalf("wire command %s, %v", wire, err)
			}
		})
	}
}

func TestCancellationScopeConditionThatHoldsNeedsNoMember(t *testing.T) {
	history := append(scopeTestStart(), scopeOpened(t, 3, 1, "scope-1", rootScope, false))
	result := runScopeWorkflow(t, history, replayOptions{},
		func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			ready, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "ready", Revision: "v1"}, func() bool { return true })
			if err != nil || !ready {
				t.Errorf("condition = %t, %v", ready, err)
			}
			return nil
		})
	var refused *workflow.CancellationScopeError
	if errors.As(result.err, &refused) {
		t.Fatalf("result = %+v, err = %v", result, result.err)
	}
}

func TestScopeWaitReceiptsMatchTheirHistory(t *testing.T) {
	event := func(id, kind string, payload string) historyEvent {
		return historyEvent{ID: id, Kind: kind, Payload: json.RawMessage(payload)}
	}
	stop := `"cancellation_scope":{"schema":"durable-workflow.scoped-wait-cancellation/v1"}`
	history := []historyEvent{
		event("e1", "SignalWaitOpened", `{"signal_wait_id":"w1","sequence":2}`),
		event("e2", "ConditionWaitOpened", `{"condition_wait_id":"w2","sequence":3}`),
		event("e3", "SignalReceived", `{"signal_wait_id":"w1"}`),
		event("e4", conditionWaitCancelledEvent, `{"condition_wait_id":"w2","sequence":3,`+stop+`}`),
		event("e5", signalWaitCancelledEvent, `{"signal_wait_id":"w1","sequence":2}`),
	}
	yes, no := true, false
	kept := scopeWaitReceipt{Kind: "signal", WaitID: "w1", Sequence: 2, Cancelled: &no, EventID: "e3"}
	cancelled := scopeWaitReceipt{Kind: "condition", WaitID: "w2", Sequence: 3, Cancelled: &yes, EventID: "e4"}
	if err := checkWaitReceipts([]scopeWaitReceipt{kept, cancelled}, history); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*scopeWaitReceipt){
		"unknown event":        func(r *scopeWaitReceipt) { r.EventID = "e9" },
		"unknown wait":         func(r *scopeWaitReceipt) { r.WaitID = "w9" },
		"another sequence":     func(r *scopeWaitReceipt) { r.Sequence = 4 },
		"another kind":         func(r *scopeWaitReceipt) { r.Kind = "signal" },
		"no cancelled flag":    func(r *scopeWaitReceipt) { r.Cancelled = nil },
		"cancelled by receipt": func(r *scopeWaitReceipt) { r.EventID = "e2" },
	} {
		t.Run(name, func(t *testing.T) {
			receipt := cancelled
			change(&receipt)
			if err := checkWaitReceipts([]scopeWaitReceipt{receipt}, history); err == nil {
				t.Fatal("a mismatched receipt was accepted")
			}
		})
	}
	unscoped := scopeWaitReceipt{Kind: "signal", WaitID: "w1", Sequence: 2, Cancelled: &yes, EventID: "e5"}
	if err := checkWaitReceipts([]scopeWaitReceipt{unscoped}, history); err == nil {
		t.Fatal("a wait cancellation without a scope block was accepted")
	}
}
