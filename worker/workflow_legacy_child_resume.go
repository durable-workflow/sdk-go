package worker

import "encoding/json"

type legacyChildResumeEvidence struct {
	bundle     *exportedHistoryBundle
	wire       []byte
	signingKey string
	tasks      map[string]json.RawMessage
}

type legacyChildResumeIdentity struct {
	CallID string `json:"child_call_id"`
	RunID  string `json:"child_workflow_run_id"`
}

func (e *legacyChildResumeEvidence) matches(projection workflowTurnProjection, history []historyEvent, result, nextCommand, resumeTurn int) bool {
	if result <= 0 || result > len(history) || nextCommand <= result || nextCommand > len(history) {
		return false
	}
	turn := projection.Turns[resumeTurn]
	if turn.HistoryEnd == nil || nextCommand <= turn.HistoryStart || nextCommand > *turn.HistoryEnd {
		return false
	}
	event := history[result-1]
	if !projection.acceptsChildInput(event, resumeTurn) {
		return false
	}
	var taskID string
	if json.Unmarshal(e.bundle.Events[nextCommand-1].WorkflowTaskID, &taskID) != nil || taskID == "" {
		return false
	}
	if e.wire != nil {
		e.loadTasks()
	}
	var outcome struct {
		legacyChildResumeIdentity
		Sequence int `json:"sequence"`
	}
	var resume struct {
		legacyChildResumeIdentity
		WaitKind          string          `json:"workflow_wait_kind"`
		WaitID            string          `json:"open_wait_id"`
		SourceKind        string          `json:"resume_source_kind"`
		SourceID          string          `json:"resume_source_id"`
		Sequence          int             `json:"workflow_sequence"`
		EventKind         string          `json:"workflow_event_type"`
		ExplicitChildWake json.RawMessage `json:"child_resume_event_id"`
	}
	return json.Unmarshal(event.Payload, &outcome) == nil && json.Unmarshal(e.tasks[taskID], &resume) == nil &&
		resume.legacyChildResumeIdentity == outcome.legacyChildResumeIdentity &&
		resume.WaitKind == "child" && resume.WaitID == "child:"+outcome.CallID &&
		resume.SourceKind == "child_workflow_run" && resume.SourceID == outcome.RunID &&
		resume.Sequence == outcome.Sequence && outcome.Sequence > 0 && resume.EventKind == event.Kind &&
		len(resume.ExplicitChildWake) == 0
}

func (e *legacyChildResumeEvidence) loadTasks() {
	// Reuse the canonical checksum and signature checks for the entire export
	// before treating previously unused task fields as replay evidence.
	decoded, err := decodeHistoryJSON(e.wire)
	e.wire = nil
	if err != nil {
		return
	}
	outer, _ := decoded.(map[string]any)
	integrity, ok := outer["integrity"].(map[string]any)
	if !ok {
		return
	}
	delete(outer, "integrity")
	canonical, err := encodeHistoryCanonicalJSON(outer)
	if err != nil || verifyPortableReplayIntegrity(integrity, canonical, e.signingKey) != nil {
		return
	}
	var tasks []struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Status  string          `json:"status"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(e.bundle.Tasks, &tasks); err != nil {
		return
	}
	e.tasks = make(map[string]json.RawMessage, len(tasks))
	for _, task := range tasks {
		if _, duplicate := e.tasks[task.ID]; duplicate {
			e.tasks[task.ID] = nil
			continue
		}
		e.tasks[task.ID] = nil
		if task.Type == "workflow" && task.Status == "completed" {
			e.tasks[task.ID] = task.Payload
		}
	}
}
