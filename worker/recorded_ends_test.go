package worker

import (
	"errors"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// TestReplayExportComparesHowARunEnded follows conformance/recorded-ends in
// durable-workflow/.github, which holds the rule and the files.
func TestReplayExportComparesHowARunEnded(t *testing.T) {
	ends := durableworkflow.Workflow[avro.Value, string]("ends")
	fails := func(kind, message string) func(workflow.Context) (string, error) {
		return func(workflow.Context) (string, error) {
			return "", &durableworkflow.ApplicationError{Type: kind, Message: message}
		}
	}
	returns := func(result string) func(workflow.Context) (string, error) {
		return func(workflow.Context) (string, error) { return result, nil }
	}
	continues := func(ctx workflow.Context) (string, error) { return "", workflow.ContinueAsNew(ctx, struct{}{}) }
	waits := func(ctx workflow.Context) (string, error) { return "done", workflow.Sleep(ctx, time.Second) }
	holds := func(ctx workflow.Context) (string, error) {
		_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "true", Revision: "v1"}, func() bool { return true })
		return "done", err
	}
	records := func(ctx workflow.Context) (string, error) {
		return workflow.SideEffect(ctx, func() (string, error) { return "done", nil })
	}
	indexes := func(ctx workflow.Context) (string, error) {
		return "done", workflow.UpsertSearchAttributes(ctx, workflow.SearchAttributeInt("Stage", 1))
	}
	patched := func(ctx workflow.Context) (string, error) {
		if workflow.Patched(ctx, "later") {
			return "the new code", nil
		}
		return "done", nil
	}
	for name, test := range map[string]struct {
		file    string
		now     func(workflow.Context) (string, error)
		differs bool
	}{
		"complete":                    {"complete", returns("done"), false},
		"fail":                        {"fail", fails("Refused", "not today"), false},
		"fail with another message":   {"fail", fails("Refused", "not on day 12"), false},
		"continue":                    {"continue", continues, false},
		"another result":              {"complete", returns("changed"), true},
		"a timer before the end":      {"complete", waits, true},
		"a patch takes the old code":  {"complete", patched, false},
		"a side effect":               {"complete", records, true},
		"a search attribute":          {"complete", indexes, true},
		"a condition that holds":      {"complete", holds, true},
		"a failure, not a result":     {"complete", fails("Refused", "not today"), true},
		"another failure":             {"fail", fails("Declined", "not today"), true},
		"a result, not a failure":     {"fail", returns("done"), true},
		"a timer before the failure":  {"fail", waits, true},
		"a result, not the next run":  {"continue", returns("done"), true},
		"a failure, not the next run": {"continue", fails("Refused", "not today"), true},
		"a timer before the next run": {"continue", waits, true},
	} {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile("testdata/recorded-ends/" + test.file + ".json")
			if err != nil {
				t.Fatal(err)
			}
			var registry Registry
			if err := RegisterWorkflow(&registry, ends, func(ctx workflow.Context, _ avro.Value) (string, error) { return test.now(ctx) }); err != nil {
				t.Fatal(err)
			}
			err = ReplayExport(t.Context(), &registry, export)
			var mismatch *ShapeMismatch
			var failed *durableworkflow.ApplicationError // of a workflow that didn't fail when it was recorded
			if !test.differs && err != nil || test.differs && !errors.As(err, &mismatch) && !errors.As(err, &failed) {
				t.Fatalf("the replay said %v", err)
			}
		})
	}
}
