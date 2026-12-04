package worker

import (
	"encoding/json"
	"errors"
	"strings"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type workflowTaskTurn struct {
	Sequence     int  `json:"turn_sequence"`
	HistoryStart int  `json:"history_start_sequence"`
	HistoryEnd   *int `json:"history_end_sequence"`
}

func (turn *workflowTaskTurn) UnmarshalJSON(data []byte) error {
	var fields struct {
		Sequence     int             `json:"turn_sequence"`
		HistoryStart *int            `json:"history_start_sequence"`
		HistoryEnd   json.RawMessage `json:"history_end_sequence"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields.Sequence < 1 || fields.HistoryStart == nil || len(fields.HistoryEnd) == 0 {
		return errors.New("workflow turn is missing its ordinal or history cut")
	}
	var end *int
	if err := json.Unmarshal(fields.HistoryEnd, &end); err != nil {
		return err
	}
	*turn = workflowTaskTurn{Sequence: fields.Sequence, HistoryStart: *fields.HistoryStart, HistoryEnd: end}
	return nil
}

type stagedPatchState uint8

const (
	stagedPatchUnready stagedPatchState = iota
	stagedPatchInactive
	stagedPatchActive
)

const legacyPatchVersion = -1
const activePatchVersion = 1

type workflowPatchMarker struct {
	ChangeID     string `json:"change_id,omitempty"`
	Version      int    `json:"version,omitempty"`
	MinSupported int    `json:"min_supported,omitempty"`
	MaxSupported int    `json:"max_supported,omitempty"`
}

func recordedPatchMarker(event historyEvent, marker *workflowPatchMarker) (replayStep, error) {
	if marker == nil || marker.ChangeID == "" || event.Recorded.IsZero() {
		return replayStep{}, errors.New("invalid staged workflow patch history")
	}
	return replayStep{resolved: event.Recorded, patch: marker, historySeq: event.Sequence}, nil
}

// stagedPatch makes a decision in the logical turn selected by the caller.
// A committed turn can have more code after its final recorded command.
func (r *workflowReplay) stagedPatch(changeID string, turn workflowTaskTurn, state stagedPatchState, source workflowcontext.Source) (bool, error) {
	if err := r.canRun(); err != nil {
		return false, err
	}
	if strings.TrimSpace(changeID) == "" {
		r.fault = errors.New("a staged workflow patch requires a change ID")
		return false, r.fault
	}
	if active, known := r.patchDecisions[changeID]; known {
		return active, nil
	}
	if r.cursor < len(r.steps) {
		step := r.steps[r.cursor]
		marker := step.patch
		if marker != nil && marker.ChangeID == changeID &&
			(turn.HistoryEnd == nil || step.historySeq <= *turn.HistoryEnd) {
			return r.applyRecordedPatch(marker, source)
		}
	}
	if turn.HistoryEnd != nil || state == stagedPatchUnready {
		return r.rememberPatch(changeID, false), nil
	}
	version := legacyPatchVersion
	if state == stagedPatchActive {
		version = activePatchVersion
	}
	marker := workflowPatchMarker{
		ChangeID: changeID, Version: version, MinSupported: legacyPatchVersion, MaxSupported: activePatchVersion,
	}
	r.prefix = append(r.prefix, workflowCommand{
		Type: "record_version_marker", workflowPatchMarker: marker,
	})
	return r.rememberPatch(changeID, version == activePatchVersion), nil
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
		r.fault = shapeMismatch(r.cursor+1, "stageable patch", "recorded patch",
			"version_marker_incompatible_range", "recorded patch does not support the staged version range", source)
		return false, r.fault
	}
	r.cursor++
	return r.rememberPatch(marker.ChangeID, marker.Version == activePatchVersion), nil
}
