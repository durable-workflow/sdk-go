package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the Native cancellation scope exports in
// testdata (#284), on a Native main build that advertises
// cancellation_scopes version 1. See testdata/README.md.
type scopeLiveInput struct {
	Case string
	Wait int
}

var (
	scopeLiveEcho     = durableworkflow.Activity[scopeLiveInput, string]("scope284.echo")
	scopeLiveSlow     = durableworkflow.Activity[scopeLiveInput, string]("scope284.slow")
	scopeLiveChild    = durableworkflow.Workflow[scopeLiveInput, string]("scope284.child")
	scopeLiveWorkflow = durableworkflow.Workflow[scopeLiveInput, string]("scope284.scoped")
	scopeLiveCancel   = durableworkflow.Update[scopeLiveInput, string]("cancel-scope")
)

func scopeLiveFinish(ctx workflow.Context, err error, tag string) (string, error) {
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		after, err := workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "after"})
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s cancelled scope=%t reason=%s after=%s", tag, cancelled.ScopeID != "", cancelled.Reason, after), nil
	}
	if err != nil {
		return "", err
	}
	return tag + " not cancelled", nil
}

func scopeLiveScoped(ctx workflow.Context, in scopeLiveInput) (string, error) {
	switch in.Case {
	case "child", "activity", "timer":
		// An activity, a timer and a child in one scope. An update handler
		// cancels the scope while the member named by the case is open.
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			wait := map[bool]int{true: 30, false: 0}
			if _, err := workflow.CallActivityWithOptions(ctx, scopeLiveSlow, scopeLiveInput{Case: "a", Wait: wait[in.Case == "activity"]},
				workflow.ActivityOptions{CancellationPolicy: workflow.ActivityCancellationTryCancel}); err != nil {
				return err
			}
			delay := time.Second
			if in.Case == "timer" {
				delay = 60 * time.Second
			}
			if err := workflow.Sleep(ctx, delay); err != nil {
				return err
			}
			_, err := workflow.CallChildWorkflowWithOptions(ctx, scopeLiveChild, scopeLiveInput{Case: "c", Wait: 60},
				workflow.ChildWorkflowOptions{CancellationPolicy: workflow.ChildCancellationTryCancel})
			return err
		})
		return scopeLiveFinish(ctx, err, in.Case)
	case "self":
		// The body cancels its own scope. The next member never starts.
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
			if _, err := workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "first"}); err != nil {
				return err
			}
			if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "self", CleanupTimeout: 10 * time.Second}); err != nil {
				return err
			}
			return workflow.Sleep(ctx, time.Minute)
		})
		return scopeLiveFinish(ctx, err, "self")
	case "nested":
		// The outer scope is cancelled while the inner scope's timer runs.
		// The shielded scope then runs its cleanup.
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, outer *workflow.CancellationScope) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, inner *workflow.CancellationScope) error {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return err
				}
				if err := outer.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "outer"}); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Minute)
			})
		})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) {
			return "", fmt.Errorf("nested: %v", err)
		}
		cleanup := ""
		err = workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			var err error
			cleanup, err = workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "cleanup"})
			return err
		})
		if err != nil {
			return "", err
		}
		return "nested cancelled cleanup=" + cleanup, nil
	case "run":
		// Run cancellation reaches the unshielded scope. The run's own
		// cancellation then reaches the next wait outside every scope, and
		// later waits run the cleanup.
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, time.Minute)
		})
		var scoped *workflow.CancellationError
		if !errors.As(err, &scoped) || scoped.ScopeID == "" {
			return "", fmt.Errorf("run: %v", err)
		}
		_, err = workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "root"})
		var cancelled *workflow.CancellationError
		if !errors.As(err, &cancelled) || cancelled.ScopeID != "" {
			return "", fmt.Errorf("run: root wait returned %v", err)
		}
		// A new scope cannot open after the run's cancellation.
		refused := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(workflow.Context, *workflow.CancellationScope) error { return nil })
		var notActive *workflow.CancellationScopeError
		if !errors.As(refused, &notActive) || notActive.Reason != workflow.CancellationScopeRunNotActive {
			return "", fmt.Errorf("run: late scope returned %v", refused)
		}
		if _, err := workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "cleanup"}); err != nil {
			return "", err
		}
		return "", cancelled
	case "shielded":
		// Run cancellation leaves a shielded scope's timer running. The
		// run's cancellation reaches the wait after it.
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, 8*time.Second)
		})
		if err != nil {
			return "", fmt.Errorf("shielded: %v", err)
		}
		_, err = workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "root"})
		return "", err
	case "can":
		// A completed scope before continue-as-new.
		if in.Wait == 0 {
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "can"})
				return err
			})
			if err != nil {
				return "", err
			}
			return "", workflow.ContinueAsNew(ctx, scopeLiveInput{Case: "can", Wait: 1})
		}
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, time.Second)
		})
		return scopeLiveFinish(ctx, err, "can")
	case "refused-signal":
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.AwaitSignal(ctx, durableworkflow.Signal[scopeLiveInput]("go"))
			return err
		})
		return scopeLiveRefusal(err)
	case "refused-abandon":
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			_, err := workflow.CallActivityWithOptions(ctx, scopeLiveEcho, scopeLiveInput{Case: "x"}, workflow.ActivityOptions{
				CancellationPolicy: workflow.ActivityCancellationAbandon, ScheduleToCloseTimeout: time.Minute,
			})
			return err
		})
		return scopeLiveRefusal(err)
	case "unsupported":
		err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
			return workflow.Sleep(ctx, time.Second)
		})
		return scopeLiveRefusal(err)
	}
	return "", errors.New("unknown case")
}

func scopeLiveRefusal(err error) (string, error) {
	var refused *workflow.CancellationScopeError
	if errors.As(err, &refused) {
		return "refused " + refused.Reason, nil
	}
	return "", fmt.Errorf("expected a refusal, got %v", err)
}

func scopeLiveChildBody(ctx workflow.Context, in scopeLiveInput) (string, error) {
	err := workflow.Sleep(ctx, time.Duration(in.Wait)*time.Second)
	var cancelled *workflow.CancellationError
	if errors.As(err, &cancelled) {
		return "child cleaned up", nil
	}
	return "child slept", err
}

func scopeLiveRegistry(t *testing.T, scoped func(workflow.Context, scopeLiveInput) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, scopeLiveWorkflow, scoped); err != nil {
		t.Fatal(err)
	}
	if err := RegisterWorkflow(&registry, scopeLiveChild, scopeLiveChildBody); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdate(&registry, scopeLiveWorkflow, scopeLiveCancel, func(ctx workflow.Context, in scopeLiveInput) (string, error) {
		scope := workflow.CurrentCancellationScope(ctx)
		if scope == nil {
			return "", errors.New("no scope is waiting")
		}
		return "requested", scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: in.Case})
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// scopeLiveExports are the recorded runs. Each case names a branch of
// scopeLiveScoped.
var scopeLiveExports = []string{"child", "activity", "timer", "self", "nested", "run", "shielded", "can", "refused-signal", "refused-abandon"}

func scopeLiveExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-e36ddb448-scope-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

func TestNativeCancellationScopeExportsReplay(t *testing.T) {
	registry := scopeLiveRegistry(t, scopeLiveScoped)
	for _, name := range scopeLiveExports {
		t.Run(name, func(t *testing.T) {
			if err := ReplayExport(t.Context(), registry, scopeLiveExport(t, name)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Native 3.57.0 does not advertise cancellation_scopes. The workflow saw
// the refusal and returned it as its result.
func TestNative357CancellationScopeRefusalReplays(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.57.0-scope-unsupported-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), scopeLiveRegistry(t, scopeLiveScoped), export); err != nil {
		t.Fatal(err)
	}
}

func TestCancellationScopeReplayRefusesAChangedWorkflow(t *testing.T) {
	for name, test := range map[string]struct {
		export string
		body   func(workflow.Context, scopeLiveInput) (string, error)
	}{
		// The activity runs outside the scope that was recorded.
		"no scope": {"activity", func(ctx workflow.Context, in scopeLiveInput) (string, error) {
			_, err := workflow.CallActivity(ctx, scopeLiveSlow, scopeLiveInput{Case: "a", Wait: 30})
			return scopeLiveFinish(ctx, err, in.Case)
		}},
		// The scope is shielded now.
		"shielded": {"timer", func(ctx workflow.Context, in scopeLiveInput) (string, error) {
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true},
				func(ctx workflow.Context, _ *workflow.CancellationScope) error {
					return workflow.Sleep(ctx, time.Minute)
				})
			return scopeLiveFinish(ctx, err, in.Case)
		}},
		// The body no longer cancels its scope.
		"no request": {"self", func(ctx workflow.Context, in scopeLiveInput) (string, error) {
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				if _, err := workflow.CallActivity(ctx, scopeLiveEcho, scopeLiveInput{Case: "first"}); err != nil {
					return err
				}
				return workflow.Sleep(ctx, time.Minute)
			})
			return scopeLiveFinish(ctx, err, in.Case)
		}},
		// The inner timer moved to the outer scope.
		"moved member": {"nested", func(ctx workflow.Context, in scopeLiveInput) (string, error) {
			err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, outer *workflow.CancellationScope) error {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return err
				}
				return nil
			})
			return scopeLiveFinish(ctx, err, in.Case)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			err := ReplayExport(t.Context(), scopeLiveRegistry(t, test.body), scopeLiveExport(t, test.export))
			if err == nil {
				t.Fatal("a changed workflow replayed the recorded scope")
			}
			t.Log(err)
		})
	}
}

func TestCancellationScopeReplayRefusesChangedHistory(t *testing.T) {
	registry := scopeLiveRegistry(t, scopeLiveScoped)
	for name, test := range map[string]struct {
		export string
		edit   func(map[string]any)
	}{
		"a delivery that names another preparation": {"timer", func(body map[string]any) {
			editEvent(body, "CancellationScopeDelivered", func(payload map[string]any) { payload["preparation_history_event_id"] = "other" })
		}},
		"a request for a scope that was not opened": {"self", func(body map[string]any) {
			editEvent(body, "ScopeCancellationRequested", func(payload map[string]any) { payload["scope_id"] = "other" })
		}},
		"a delivery at another operation": {"child", func(body map[string]any) {
			for _, kind := range []string{"CancellationScopeDeliveryPrepared", "CancellationScopeDelivered"} {
				editEvent(body, kind, func(payload map[string]any) { payload["sequence"] = 3.0 })
			}
		}},
		"a member in an unknown scope": {"activity", func(body map[string]any) {
			for _, raw := range body["history_events"].([]any) {
				event := raw.(map[string]any)
				if event["type"] == "ActivityScheduled" {
					event["payload"].(map[string]any)["activity"].(map[string]any)["cancellation_scope_id"] = "other"
					break
				}
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			changed := editScopeExport(t, scopeLiveExport(t, test.export), test.edit)
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil {
				t.Fatal("replay accepted the changed scope history")
			}
			t.Log(err)
		})
	}
}

func editEvent(body map[string]any, kind string, edit func(map[string]any)) {
	for _, raw := range body["history_events"].([]any) {
		if event := raw.(map[string]any); event["type"] == kind {
			edit(event["payload"].(map[string]any))
			return
		}
	}
}

// editScopeExport edits a Native export's events and refreshes its
// checksum, so replay reaches the edited history.
func editScopeExport(t *testing.T, export []byte, edit func(map[string]any)) []byte {
	t.Helper()
	decoded, err := historyexport.Decode(export)
	if err != nil {
		t.Fatal(err)
	}
	bundle := decoded.(map[string]any)
	edit(bundle)
	integrity := bundle["integrity"].(map[string]any)
	delete(bundle, "integrity")
	canonical, err := historyexport.EncodeCanonical(bundle)
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(canonical)
	integrity["checksum"] = hex.EncodeToString(checksum[:])
	bundle["integrity"] = integrity
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}
