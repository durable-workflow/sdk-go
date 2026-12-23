package worker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.56.0 buffered-signal exports in
// testdata. See testdata/README.md.
type bufferedSignalOrder struct{ ID string }

type bufferedSignalCounterKey struct{}

type bufferedSignalCounter struct {
	n    int
	stop bool
}

var (
	bufferedSignalInbox   = durableworkflow.Workflow[bufferedSignalOrder, string]("goparity.inbox")
	bufferedSignalCount   = durableworkflow.Workflow[bufferedSignalOrder, string]("goparity.counter")
	bufferedSignalNote    = durableworkflow.Signal[bufferedSignalOrder]("note")
	bufferedSignalExports = map[string]string{
		"signal before the first wait and during a timer": "testdata/native-3.56.0-early-sleep-export.json",
		"condition signals before the condition opens":    "testdata/native-3.56.0-early-condition-sleep-export.json",
		"signal-with-start that reuses the open run":      "testdata/native-3.56.0-sws-reuse-export.json",
	}
)

func bufferedSignalRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(RegisterWorkflow(&registry, bufferedSignalInbox, func(ctx workflow.Context, order bufferedSignalOrder) (string, error) {
		seen := 0
		if order.ID == "sleep-first" {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
		}
		for {
			got, err := workflow.AwaitSignal(ctx, bufferedSignalNote)
			if err != nil {
				return "", err
			}
			seen++
			if got.ID == "stop" {
				return fmt.Sprintf("inbox:%s:%d", order.ID, seen), nil
			}
		}
	}))
	must(RegisterSignal(&registry, bufferedSignalInbox, bufferedSignalNote, func(workflow.Context, bufferedSignalOrder) error { return nil }))
	must(RegisterWorkflow(&registry, bufferedSignalCount, func(ctx workflow.Context, order bufferedSignalOrder) (string, error) {
		state := &bufferedSignalCounter{}
		ctx = workflow.WithValue(ctx, bufferedSignalCounterKey{}, state)
		if order.ID == "sleep-first" {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
		}
		_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "stopped", Revision: "v1"}, func() bool { return state.stop })
		return fmt.Sprintf("count:%d", state.n), err
	}))
	must(RegisterSignal(&registry, bufferedSignalCount, bufferedSignalNote, func(ctx workflow.Context, order bufferedSignalOrder) error {
		state := ctx.Value(bufferedSignalCounterKey{}).(*bufferedSignalCounter)
		state.n++
		state.stop = state.stop || order.ID == "stop"
		return nil
	}))
	return &registry
}

func TestNativeBufferedSignalExportsReplay(t *testing.T) {
	registry := bufferedSignalRegistry(t)
	for name, path := range bufferedSignalExports {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("replay %s: %v", path, err)
			}
		})
	}
}

func TestBufferedSignalReplayRefusesChangedHistory(t *testing.T) {
	registry := bufferedSignalRegistry(t)
	for _, tc := range []struct {
		name, path, from, to, want string
	}{
		{name: "repeated start with another outcome", path: bufferedSignalExports["signal-with-start that reuses the open run"],
			from: `"outcome":"returned_existing_active"`, to: `"outcome":"started_new"`, want: "repeats its start"},
		{name: "wait takes an unknown buffered receipt", path: bufferedSignalExports["signal before the first wait and during a timer"],
			from: `"type":"SignalWaitOpened"`, want: "outside sequential replay order"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			export, err := os.ReadFile(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(export, []byte(tc.from)) {
				t.Fatalf("fixture lacks %s", tc.from)
			}
			changed := bytes.Replace(export, []byte(tc.from), []byte(tc.to), 1)
			if tc.to == "" {
				changed = retargetFirstSignalWait(t, export)
			}
			err = ReplayExport(t.Context(), registry, changed)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("changed history replayed with %v, want %q", err, tc.want)
			}
		})
	}
}

// retargetFirstSignalWait points the first opened signal wait at a buffered
// identity that no receipt has.
func retargetFirstSignalWait(t *testing.T, export []byte) []byte {
	t.Helper()
	var bundle map[string]any
	if err := json.Unmarshal(export, &bundle); err != nil {
		t.Fatal(err)
	}
	for _, raw := range bundle["history_events"].([]any) {
		event := raw.(map[string]any)
		if event["type"] == "SignalWaitOpened" {
			event["payload"].(map[string]any)["signal_wait_id"] = "signal-command:unknown"
			changed, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			return changed
		}
	}
	t.Fatal("export has no signal wait")
	return nil
}
