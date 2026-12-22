package worker

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayActivityRequiresOfflineContextAndPreservesPositionalArguments(t *testing.T) {
	var calls int
	var actual string
	ctx := workflowcontext.WithRuntime(nil, nil,
		func(_, arguments string, _ workflowcontext.ActivityOptions, result any, _ workflowcontext.Source) error {
			calls++
			actual = arguments
			*result.(*avro.Value) = avro.Long(7)
			return nil
		}, nil, nil, nil, nil)
	if _, err := interop.ReplayActivity(workflow.Context(ctx), "recorded.activity"); err == nil || !strings.Contains(err.Error(), "offline workflow context") || calls != 0 {
		t.Fatalf("live context returned %v and invoked the activity %d times", err, calls)
	}
	ctx = workflowcontext.WithOfflineReplay(ctx, true)
	for _, tc := range []struct {
		name string
		args []avro.Value
	}{
		{name: "empty positional list"},
		{name: "one null argument", args: []avro.Value{avro.Null()}},
		{name: "ordered arguments", args: []avro.Value{avro.String("given"), avro.Long(2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := interop.ReplayActivity(workflow.Context(ctx), "recorded.activity", tc.args...)
			if err != nil || !result.Equal(avro.Long(7)) {
				t.Fatalf("replay returned %v, %v", result, err)
			}
			decoded, err := avro.DecodeBlob(actual)
			if err != nil || !decoded.Equal(avro.Array(tc.args...)) {
				t.Fatalf("arguments decoded as %v, %v", decoded, err)
			}
		})
	}
}

func positionalActivityBundle(t *testing.T) (string, []byte) {
	t.Helper()
	raw, err := os.ReadFile("../testdata/replay-regressions/empty-positional-activity-arguments.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct{ Type, Arguments string }
		History  []exportedHistoryEvent
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || len(fixture.History) != 6 {
		t.Fatalf("invalid positional activity history: %v", err)
	}
	var terminal struct{ Output avroEnvelope }
	if err := json.Unmarshal(fixture.History[5].Payload, &terminal); err != nil {
		t.Fatal(err)
	}
	bundle, err := json.Marshal(map[string]any{
		"schema": "durable-workflow.v2.history-export", "schema_version": 2, "history_complete": true,
		"redaction": map[string]bool{"applied": false},
		"workflow": map[string]any{
			"workflow_type": fixture.Workflow.Type, "status": "completed",
			"started_at": fixture.History[1].Recorded, "last_history_sequence": len(fixture.History),
		},
		"payloads": map[string]any{
			"codec":     "avro",
			"arguments": map[string]any{"available": true, "data": fixture.Workflow.Arguments},
			"output":    map[string]any{"available": true, "codec": "avro", "data": terminal.Output.Blob},
		},
		"history_events": fixture.History,
	})
	if err != nil {
		t.Fatal(err)
	}
	return fixture.Workflow.Type, bundle
}

func TestReplayExportPreservesAnEmptyActivityArgumentList(t *testing.T) {
	workflowType, bundle := positionalActivityBundle(t)
	ref := dw.Workflow[dw.Unit, avro.Value](workflowType)
	for _, tc := range []struct {
		name string
		call func(workflow.Context, dw.Unit) (avro.Value, error)
	}{
		{"empty positional list", func(ctx workflow.Context, _ dw.Unit) (avro.Value, error) {
			return interop.ReplayActivity(workflow.Context(ctx), "fixture.no-arguments")
		}},
		{"single unit argument", func(ctx workflow.Context, unit dw.Unit) (avro.Value, error) {
			return workflow.CallActivity(ctx, dw.Activity[dw.Unit, avro.Value]("fixture.no-arguments"), unit)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var registry Registry
			if err := RegisterWorkflow(&registry, ref, tc.call); err != nil {
				t.Fatal(err)
			}
			err := ReplayExport(t.Context(), &registry, bundle)
			if tc.name == "empty positional list" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var mismatch *ShapeMismatch
			if !errors.As(err, &mismatch) || mismatch.Reason != "activity_identity_mismatch" {
				t.Fatalf("expected a positional arity mismatch, got %v", err)
			}
			if err := ReplayExportWithOptions(t.Context(), &registry, bundle, ReplayOptions{AcceptChangedArguments: []string{"fixture.no-arguments"}}); err != nil {
				t.Fatalf("an accepted change = %v", err)
			}
		})
	}
}
