package worker

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type childOptionsMode struct {
	Text string `json:"text"`
}

const (
	childOptionsQueue = "fixture.dev-server-child-options"
	// childOptionsArguments is the child's Avro input {"text":"id"}.
	childOptionsArguments = `{"codec":"avro","blob":"wwHioz3/VYAiNwwCDgIIdGV4dAoEaWQAAA=="}`
)

var childOptionsChild = dw.Workflow[childOptionsMode, string](childOptionsQueue + ".child")

// childOptionsFixture returns the options with which workflowtest's child
// options test started each child.
func childOptionsFixture() map[string]workflow.ChildWorkflowOptions {
	children := childOptionsQueue + ".children"
	return map[string]workflow.ChildWorkflowOptions{
		"id":      {WorkflowID: "child-options-named", TaskQueue: children},
		"retry":   {TaskQueue: children, RetryPolicy: &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 2, Backoff: []time.Duration{time.Second}}},
		"timeout": {TaskQueue: children, ExecutionTimeout: 10 * time.Second, RunTimeout: 3 * time.Second},
		"cleanup": {WorkflowID: "child-options-cleaned", TaskQueue: children, RunTimeout: 5 * time.Second, TimeoutCleanup: 2 * time.Second},
	}
}

// childOptionsRegistry registers the parent that recorded the Native child
// options exports, with change applied to its child options.
func childOptionsRegistry(t *testing.T, change func(*workflow.ChildWorkflowOptions)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, dw.Workflow[childOptionsMode, string](childOptionsQueue), func(ctx workflow.Context, mode childOptionsMode) (string, error) {
		options := childOptionsFixture()[mode.Text]
		if change != nil {
			change(&options)
		}
		result, err := workflow.CallChildWorkflowWithOptions(ctx, childOptionsChild, mode, options)
		var failed *dw.ChildWorkflowError
		if errors.As(err, &failed) {
			return "child failed: " + failed.Error(), nil
		}
		return result, err
	}); err != nil {
		t.Fatal(err)
	}
	return &registry
}

// Native 3.71.0 exports of parents whose children took a workflow ID, a task
// queue, a retry policy, timeouts and timeout cleanup replay, and replay
// checks the recorded requested child ID (sdk-go#452).
func TestReplayPublishedNativeChildOptions(t *testing.T) {
	for _, name := range []string{"id", "retry", "timeout", "cleanup"} {
		for _, suffix := range []string{"", "-turns"} {
			t.Run(name+suffix, func(t *testing.T) {
				export, err := os.ReadFile("testdata/native-3.71.0-child-options-" + name + suffix + "-export.json")
				if err != nil {
					t.Fatal(err)
				}
				if err := ReplayExport(t.Context(), childOptionsRegistry(t, nil), export); err != nil {
					t.Fatalf("replay: %v", err)
				}
				changed := childOptionsRegistry(t, func(options *workflow.ChildWorkflowOptions) {
					options.WorkflowID = map[string]string{"": "child-options-renamed"}[options.WorkflowID]
				})
				var mismatch *ShapeMismatch
				if err := ReplayExport(t.Context(), changed, export); !errors.As(err, &mismatch) ||
					mismatch.Reason != "recorded_command_detail_mismatch" {
					t.Fatalf("replay with a changed child ID = %v", err)
				}
			})
		}
	}
}

// A child call sends its options on start_child_workflow, and a worker
// refuses an option the Server doesn't advertise before sending anything.
func TestChildOptionsCommand(t *testing.T) {
	input, err := avro.Marshal(childOptionsMode{Text: "id"})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	start := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	advertised := childCapabilities{explicitID: true, timeoutCleanup: true}
	for name, test := range map[string]struct {
		options      workflow.ChildWorkflowOptions
		capabilities childCapabilities
		want         string
		refused      string
	}{
		"defaults": {capabilities: advertised, want: `{"type":"start_child_workflow","sequence":1,"workflow_type":"fixture.dev-server-child-options.child","arguments":` + childOptionsArguments + `}`},
		"all options": {
			options: workflow.ChildWorkflowOptions{
				WorkflowID: "child-1", TaskQueue: "children",
				RetryPolicy:      &workflow.ChildWorkflowRetryPolicy{MaxAttempts: 3, Backoff: []time.Duration{time.Second, 5 * time.Second}, NonRetryableErrorTypes: []string{"Invalid", "Invalid"}},
				ExecutionTimeout: time.Minute, RunTimeout: 30 * time.Second, TimeoutCleanup: 10 * time.Second,
			},
			capabilities: advertised,
			want: `{"execution_timeout_seconds":60,"run_timeout_seconds":30,"timeout_cleanup_seconds":10,"queue":"children",` +
				`"retry_policy":{"max_attempts":3,"backoff_seconds":[1,5],"non_retryable_error_types":["Invalid"]},` +
				`"type":"start_child_workflow","sequence":1,"workflow_type":"fixture.dev-server-child-options.child",` +
				`"arguments":` + childOptionsArguments + `,"workflow_id":"child-1"}`,
		},
		"an ID without the capability": {
			options:      workflow.ChildWorkflowOptions{WorkflowID: "child-1"},
			capabilities: childCapabilities{timeoutCleanup: true},
			refused:      "child_workflow_explicit_id_unavailable",
		},
		"cleanup without the capability": {
			options:      workflow.ChildWorkflowOptions{RunTimeout: time.Minute, TimeoutCleanup: time.Second},
			capabilities: childCapabilities{explicitID: true},
			refused:      "timeout_cleanup_unavailable",
		},
	} {
		t.Run(name, func(t *testing.T) {
			handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, mode childOptionsMode) (string, error) {
				return workflow.CallChildWorkflowWithOptions(ctx, childOptionsChild, mode, test.options)
			})
			result, _ := runWorkflowReplay(t.Context(), history, start, input, handler, replayOptions{children: test.capabilities})
			if test.refused != "" {
				if result.err == nil || !strings.Contains(result.err.Error(), test.refused) || result.command != nil {
					t.Fatalf("result = %+v, want refusal %q", result, test.refused)
				}
				return
			}
			if result.err != nil || result.command == nil {
				t.Fatalf("result = %+v", result)
			}
			wire, err := json.Marshal(result.command)
			if err != nil {
				t.Fatal(err)
			}
			if string(wire) != test.want {
				t.Fatalf("command %s", wire)
			}
		})
	}
}

func TestChildExplicitIDAdvertised(t *testing.T) {
	for raw, want := range map[string]bool{
		`true`: true, `{"supported":true}`: true, `false`: false, `{"supported":false}`: false, `null`: false, ``: false, `"yes"`: false,
	} {
		if got := childExplicitIDAdvertised(json.RawMessage(raw)); got != want {
			t.Errorf("child_workflow_explicit_id %s = %t", raw, got)
		}
	}
}
