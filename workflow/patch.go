package workflow

import "go.durable-workflow.com/sdk/internal/workflowcontext"

// Patched reports whether changeID selects the patched branch. The workflow
// keeps its first decision every time it reaches the same ID. A recorded
// marker controls replay, and committed turns without a marker take the
// legacy branch.
func Patched(ctx Context, changeID string) bool {
	defer workflowcontext.Pause(ctx.state())()
	patched, _ := workflowcontext.PatchDecision(ctx.state(), changeID, workflowcontext.Caller())
	return patched
}

// DeprecatePatch preserves the version marker at a patch site after the
// workflow no longer needs the legacy branch. Keep the call at the position
// of the original Patched call until histories containing that marker retire.
func DeprecatePatch(ctx Context, changeID string) {
	defer workflowcontext.Pause(ctx.state())()
	_, _ = workflowcontext.PatchDecision(ctx.state(), changeID, workflowcontext.Caller())
}
