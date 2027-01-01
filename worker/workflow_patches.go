package worker

import (
	"errors"
	"fmt"
	"strings"

	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

const legacyPatchVersion = -1
const activePatchVersion = 1

func validChangeID(id string) bool {
	return id != "" && names.Text(id) && strings.Trim(id, " \t\n\r\v\x00") == id
}

type workflowPatchMarker struct {
	ChangeID     string `json:"change_id,omitempty"`
	Version      int    `json:"version,omitempty"`
	MinSupported int    `json:"min_supported,omitempty"`
	MaxSupported int    `json:"max_supported,omitempty"`
}

func recordedPatchMarker(event historyEvent, marker *workflowPatchMarker) (replayStep, error) {
	if marker == nil || marker.ChangeID == "" || event.Recorded.IsZero() {
		return replayStep{}, errors.New("invalid workflow patch history")
	}
	return replayStep{resolved: event.Recorded, patch: marker, historySeq: event.Sequence}, nil
}

// patched decides about a change ID at the replay's position. A recorded
// marker decides it. Without one, code that ran before the marker existed
// takes the old branch, and new code records the marker of the new one.
func (r *workflowReplay) patched(changeID string, source workflowcontext.Source) (bool, error) {
	if err := r.canRun(); err != nil {
		return false, err
	}
	if !validChangeID(changeID) {
		r.fault = workflowcontext.WrongAt(source, "a workflow patch requires a nonempty change ID of UTF-8 without surrounding whitespace and NUL characters", changeID)
		return false, r.fault
	}
	if active, known := r.patchDecisions[changeID]; known {
		return active, nil
	}
	if _, ranged := r.versionDecisions[changeID]; ranged {
		r.fault = fmt.Errorf("change ID %q has a ranged version, so Patched can't select it", changeID)
		return false, r.fault
	}
	if r.cursor < len(r.steps) {
		if marker := r.steps[r.cursor].patch; marker != nil && marker.ChangeID == changeID {
			return r.applyRecordedPatch(marker, source)
		}
	}
	if r.cursor < len(r.steps) || r.offline {
		return r.rememberPatch(changeID, false), nil
	}
	r.prefix = append(r.prefix, workflowCommand{
		Type: versionMarkerCommand, workflowPatchMarker: workflowPatchMarker{
			ChangeID: changeID, Version: activePatchVersion, MinSupported: legacyPatchVersion, MaxSupported: activePatchVersion,
		},
	})
	return r.rememberPatch(changeID, true), nil
}

func (r *workflowReplay) rememberPatch(changeID string, active bool) bool {
	if r.patchDecisions == nil {
		r.patchDecisions = make(map[string]bool)
	}
	r.patchDecisions[changeID] = active
	return active
}

func (r *workflowReplay) applyRecordedPatch(marker *workflowPatchMarker, source workflowcontext.Source) (bool, error) {
	if marker.MinSupported != legacyPatchVersion || marker.MaxSupported != activePatchVersion ||
		(marker.Version != legacyPatchVersion && marker.Version != activePatchVersion) {
		r.fault = shapeMismatch(r.cursor+1, "patch", "recorded patch",
			"version_marker_incompatible_range", "recorded patch does not support the version range of a patch", source)
		return false, r.fault
	}
	r.advanceReplayCursor()
	return r.rememberPatch(marker.ChangeID, marker.Version == activePatchVersion), nil
}
