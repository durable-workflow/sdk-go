package worker

import (
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// A mistake in the code can be corrected, so the run waits for that. The
// workflow can't catch the error, and the error names the value.
func TestAnImpossibleOptionLetsTheRunWait(t *testing.T) {
	condition := func(options workflow.ConditionOptions) func(workflow.Context) {
		return func(ctx workflow.Context) { _ = workflow.AwaitCondition(ctx, options, func() bool { return true }) }
	}
	for want, step := range map[string]func(workflow.Context){
		"condition key must be 1 to 191 characters":                        condition(workflow.ConditionOptions{Key: "ready ", Revision: "v1"}),
		`begin with a letter or digit, not "" (impossible_option_test.go:`: condition(workflow.ConditionOptions{Key: "ready"}),
	} {
		history := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
		result, _ := runWorkflowReplay(t.Context(), history, time.Now(), workflowUpdateTestInput(t), bindHandler(RegistrationSite{},
			func(ctx workflow.Context, _ dw.Unit) (string, error) { step(ctx); return "went on", nil }), replayOptions{})
		if result.err == nil || result.workflowReturnedError || result.command != nil || !strings.Contains(result.err.Error(), want) {
			t.Errorf("%s: %v, fails the run: %t, command %+v", want, result.err, result.workflowReturnedError, result.command)
		}
	}
}
