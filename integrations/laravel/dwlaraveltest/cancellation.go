package dwlaraveltest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"

	"go.durable-workflow.com/sdk/client"
)

// Cancellation records the first cancellation request admitted to a run.
type Cancellation struct {
	WorkflowID string
	RunID      string
	Options    client.CancellationOptions
	Receipt    client.CancellationReceipt
}

// Cancellations returns admitted cancellation requests in order. Duplicate
// requests to a run retain the original receipt and do not add a record.
func (f *Fake) Cancellations() []Cancellation {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cancellations)
}

// AssertCancellationRequested checks the selected run and any supplied predicates.
func (f *Fake) AssertCancellationRequested(workflowID, runID string, predicates ...func(Cancellation) bool) {
	f.t.Helper()
	for _, cancellation := range f.Cancellations() {
		if cancellation.WorkflowID == workflowID && cancellation.RunID == runID &&
			!slices.ContainsFunc(predicates, func(predicate func(Cancellation) bool) bool {
				return !predicate(cancellation)
			}) {
			return
		}
	}
	f.t.Errorf("dwlaraveltest: expected a matching cancellation request for workflow %q run %q", workflowID, runID)
}

// AssertCancellationNotRequested checks that the selected run has no admitted
// cancellation request.
func (f *Fake) AssertCancellationNotRequested(workflowID, runID string) {
	f.t.Helper()
	for _, cancellation := range f.Cancellations() {
		if cancellation.WorkflowID == workflowID && cancellation.RunID == runID {
			f.t.Errorf("dwlaraveltest: unexpected cancellation request for workflow %q run %q", workflowID, runID)
			return
		}
	}
}

func (f *Fake) requestCancellation(body io.Reader, workflowID, runID string) (*http.Response, error) {
	var request struct {
		Reason         string `json:"reason"`
		CleanupSeconds int64  `json:"cleanup_timeout_seconds"`
	}
	if err := json.NewDecoder(body).Decode(&request); err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow cancellation: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if status, code := f.currentRunRefusal(workflowID, runID); status != 0 {
		if status == http.StatusConflict {
			status, code = http.StatusNotFound, "run_not_found"
			if slices.ContainsFunc(f.starts, func(start Start) bool {
				return start.WorkflowID == workflowID && start.RunID == runID
			}) {
				status, code = http.StatusConflict, "selected_run_not_current"
			}
		}
		return jsonResponse(status, map[string]string{"code": code})
	}
	for _, admitted := range f.cancellations {
		if admitted.WorkflowID == workflowID && admitted.RunID == runID {
			return cancellationResponse(admitted, true)
		}
	}
	cleanupTimeout := time.Duration(request.CleanupSeconds) * time.Second
	budget := cleanupTimeout
	if budget == 0 {
		budget = 10 * time.Minute
	}
	now := time.Now().UTC()
	cancellation := Cancellation{
		WorkflowID: workflowID,
		RunID:      runID,
		Options:    client.CancellationOptions{Reason: request.Reason, CleanupTimeout: cleanupTimeout},
		Receipt: client.CancellationReceipt{
			RequestID:       "fake-cancellation-" + strconv.Itoa(len(f.cancellations)+1),
			RequestedAt:     now,
			CleanupDeadline: now.Add(budget),
		},
	}
	f.cancellations = append(f.cancellations, cancellation)
	return cancellationResponse(cancellation, false)
}

func cancellationResponse(cancellation Cancellation, duplicate bool) (*http.Response, error) {
	status := http.StatusAccepted
	if duplicate {
		status = http.StatusOK
	}
	return jsonResponse(status, map[string]any{
		"workflow_id": cancellation.WorkflowID, "run_id": cancellation.RunID,
		"accepted": true, "duplicate": duplicate,
		"cancellation_request": map[string]any{
			"request_id":          cancellation.Receipt.RequestID,
			"requested_at":        cancellation.Receipt.RequestedAt,
			"cleanup_deadline_at": cancellation.Receipt.CleanupDeadline,
		},
	})
}
