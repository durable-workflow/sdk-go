package worker

import (
	"encoding/json"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// RecordedVersion returns the exact numeric version from an untracked offline
// replay. Call it from a replay workflow at the original marker position.
// Repeated calls reuse the recorded decision. For workflow authoring, use
// [workflow.Patched].
func RecordedVersion(ctx workflow.Context, changeID string) (int, error) {
	defer workflowcontext.Pause(ctx)()
	return workflowcontext.RecordedVersion(ctx, changeID, workflowcontext.Caller())
}

func hasNumericVersionFields(payload json.RawMessage) bool {
	var fields struct {
		Version *int `json:"version"`
		Minimum *int `json:"min_supported"`
		Maximum *int `json:"max_supported"`
		Staged  bool `json:"staged_workflow_patch"`
	}
	return json.Unmarshal(payload, &fields) == nil && !fields.Staged &&
		fields.Version != nil && fields.Minimum != nil && fields.Maximum != nil
}

func (r *workflowReplay) readRecordedVersion(changeID string, source workflowcontext.Source) (int, error) {
	if err := r.canRun(); err != nil {
		return 0, err
	}
	retained, known := r.versionDecisions[changeID]
	if r.cursor == len(r.steps) || r.steps[r.cursor].patch == nil || r.steps[r.cursor].patch.ChangeID != changeID {
		if known {
			return retained, nil
		}
		if r.cursor < len(r.steps) {
			return 0, r.wrongCommand("numeric version marker "+changeID, r.steps[r.cursor].kind(), source)
		}
		r.fault = shapeMismatch(r.cursor+1, "numeric version marker "+changeID, "end of history",
			"recorded_command_mismatch", "workflow has no recorded numeric version marker", source)
		return 0, r.fault
	}
	step := r.steps[r.cursor]
	marker := step.patch
	if !step.numericVersion || marker.Version < marker.MinSupported || marker.Version > marker.MaxSupported ||
		(known && retained != marker.Version) {
		fault := shapeMismatch(r.cursor+1, "numeric version marker "+changeID, "recorded version marker",
			"version_marker_incompatible_range", "recorded numeric version has invalid bounds or differs from its first decision", source)
		fault.HistorySequence = step.openedAt
		r.fault = fault
		return 0, r.fault
	}
	if err := r.advance(step.resolved); err != nil {
		return 0, err
	}
	if r.versionDecisions == nil {
		r.versionDecisions = make(map[string]int)
	}
	r.versionDecisions[changeID] = marker.Version
	return marker.Version, nil
}
