package worker

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

type serverCloseNote struct {
	Text string `json:"text"`
}

// serverCloseRegistry registers the workflow that recorded the Native
// cancel and terminate exports (workflowtest's cancel test).
func serverCloseRegistry(t *testing.T, changed bool) *Registry {
	t.Helper()
	const name = "fixture.dev-server-cancel"
	flow := durableworkflow.Workflow[durableworkflow.Unit, string](name)
	release := durableworkflow.Signal[serverCloseNote](name + ".release")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if changed {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
		}
		released, err := workflow.AwaitSignal(ctx, release)
		return released.Text, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterSignal(&registry, flow, release, func(workflow.Context, serverCloseNote) error { return nil }); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// An immediate cancel or a terminate closes the run in one Server
// transaction, so replay checks the history before the request. v1.19.0
// refused these exports: a cancelled one as missing its cooperative
// delivery, and a terminated one as an unsupported outcome (sdk-go#449).
func TestReplayPublishedNativeServerCloses(t *testing.T) {
	for _, file := range []string{
		"native-3.71.0-cancel-export.json", "native-3.71.0-cancel-turns-export.json",
		"native-3.71.0-terminate-export.json", "native-3.71.0-terminate-turns-export.json",
	} {
		t.Run(file, func(t *testing.T) {
			export, err := os.ReadFile("testdata/" + file)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), serverCloseRegistry(t, false), export); err != nil {
				t.Fatalf("replay: %v", err)
			}
			var mismatch *ShapeMismatch
			if err := ReplayExport(t.Context(), serverCloseRegistry(t, true), export); !errors.As(err, &mismatch) ||
				mismatch.Reason != "recorded_command_mismatch" {
				t.Fatalf("replay with a changed workflow = %v, want recorded_command_mismatch", err)
			}
		})
	}
}

// Only a close request bound to the terminal event's command is a Server
// close. A cancelled export without one still needs a cooperative delivery.
func TestReplayRequiresTheServerCloseRequest(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.71.0-cancel-export.json")
	if err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(event map[string]any){
		"other command": func(event map[string]any) { event["payload"].(map[string]any)["workflow_command_id"] = "other" },
		"no request":    func(event map[string]any) { event["type"] = "SignalReceived" },
	} {
		t.Run(name, func(t *testing.T) {
			var bundle map[string]any
			if err := json.Unmarshal(export, &bundle); err != nil {
				t.Fatal(err)
			}
			for _, event := range bundle["history_events"].([]any) {
				if event := event.(map[string]any); event["type"] == "CancelRequested" {
					edit(event)
				}
			}
			edited, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), serverCloseRegistry(t, false), edited)
			if err == nil || !strings.Contains(err.Error(), "missing its recorded delivery") {
				t.Fatalf("replay = %v", err)
			}
		})
	}
}
