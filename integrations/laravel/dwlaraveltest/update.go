package dwlaraveltest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
)

// Update records an update admitted by the fake to one workflow run.
type Update struct {
	Name       string
	WorkflowID string
	RunID      string
	RequestID  string
	UpdateID   string
	Input      avro.Value
}

type recordedUpdate struct {
	update Update
	result *inputEnvelope
}

// SetUpdateResult supplies the result for later admissions of ref.
func (f *Fake) SetUpdateResult[In, Out any](ref dw.UpdateRef[In, Out], result Out) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	blob := f.encodeResult(name, result)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updateResults[name] = blob
}

// Updates returns admitted updates in order. Retries keep one admission.
func (f *Fake) Updates() []Update {
	f.mu.Lock()
	defer f.mu.Unlock()
	updates := make([]Update, 0, len(f.updates))
	for _, record := range f.updates {
		updates = append(updates, record.update)
	}
	return updates
}

// AssertUpdated checks for an admission matching ref and every input predicate.
func (f *Fake) AssertUpdated[In, Out any](ref dw.UpdateRef[In, Out], predicates ...func(In) bool) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	for _, update := range f.Updates() {
		if update.Name != name {
			continue
		}
		matched, err := matchesInput(update.Input, predicates)
		if err != nil {
			f.t.Errorf("dwlaraveltest: decode update %q: %v", name, err)
			return
		}
		if matched {
			return
		}
	}
	f.t.Errorf("dwlaraveltest: expected a matching update %q", name)
}

func (f *Fake) update(body io.Reader, workflowID, runID, name string) (*http.Response, error) {
	var request struct {
		Input     inputEnvelope `json:"input"`
		RequestID string        `json:"request_id"`
	}
	if err := json.NewDecoder(body).Decode(&request); err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow update: %w", err)
	}
	input, err := request.Input.singleArgument("update")
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	retained := slices.IndexFunc(f.updates, func(record recordedUpdate) bool {
		return record.update.WorkflowID == workflowID && record.update.RequestID == request.RequestID
	})
	if retained >= 0 {
		update := f.updates[retained].update
		if update.RunID != runID || update.Name != name || !update.Input.Equal(input) {
			return jsonResponse(http.StatusConflict, map[string]string{"code": "request_id_conflict"})
		}
		return updateAdmissionResponse(update, true)
	}
	if status, code := f.currentRunRefusal(workflowID, runID); status != 0 {
		return jsonResponse(status, map[string]string{"code": code})
	}
	update := Update{
		Name: name, WorkflowID: workflowID, RunID: runID, RequestID: request.RequestID,
		UpdateID: "fake-update-" + strconv.Itoa(len(f.updates)+1), Input: input,
	}
	record := recordedUpdate{update: update}
	if blob, found := f.updateResults[name]; found {
		record.result = &inputEnvelope{Codec: "avro", Blob: blob}
	}
	f.updates = append(f.updates, record)
	return updateAdmissionResponse(update, false)
}

func updateAdmissionResponse(update Update, retained bool) (*http.Response, error) {
	return jsonResponse(http.StatusAccepted, map[string]any{
		"workflow_id": update.WorkflowID, "run_id": update.RunID, "update_name": update.Name,
		"update_id": update.UpdateID, "request_id": update.RequestID, "update_status": "accepted", "retained": retained,
	})
}

func (f *Fake) updateResult(workflowID, updateID string) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, record := range f.updates {
		update := record.update
		if update.WorkflowID != workflowID || update.UpdateID != updateID {
			continue
		}
		if record.result == nil {
			return jsonResponse(http.StatusConflict, map[string]string{"code": "fake_update_result_unconfigured"})
		}
		return jsonResponse(http.StatusOK, map[string]any{
			"workflow_id": workflowID, "run_id": update.RunID, "update_id": updateID,
			"update_status": "completed", "result_envelope": record.result,
		})
	}
	return jsonResponse(http.StatusNotFound, map[string]string{"code": "fake_update_unknown"})
}
