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

// Signal is a signal admitted by the fake for one workflow run.
type Signal struct {
	Name       string
	WorkflowID string
	RunID      string
	RequestID  string
	CommandID  string
	Input      avro.Value
}

// Signals returns the application's admitted signals in order. A retained
// response for a repeated request ID does not add another signal.
func (f *Fake) Signals() []Signal {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.signals)
}

// AssertSignalSent checks for a signal matching ref and every input predicate.
func (f *Fake) AssertSignalSent[In any](ref dw.SignalRef[In], predicates ...func(In) bool) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	for _, signal := range f.Signals() {
		if signal.Name != name {
			continue
		}
		matched, err := matchesInput(signal.Input, predicates)
		if err != nil {
			f.t.Errorf("dwlaraveltest: decode signal %q: %v", ref.Name(), err)
			return
		}
		if matched {
			return
		}
	}
	f.t.Errorf("dwlaraveltest: expected a matching signal %q", ref.Name())
}

// AssertSignalNotSent checks that the application admitted no signal of ref.
func (f *Fake) AssertSignalNotSent[In any](ref dw.SignalRef[In]) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	for _, signal := range f.Signals() {
		if signal.Name == name {
			f.t.Errorf("dwlaraveltest: unexpected signal %q to run %q", ref.Name(), signal.RunID)
			return
		}
	}
}

func (f *Fake) signal(body io.Reader, workflowID, runID, name string) (*http.Response, error) {
	var request struct {
		Input     inputEnvelope `json:"input"`
		RequestID string        `json:"request_id"`
	}
	if err := json.NewDecoder(body).Decode(&request); err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow signal: %w", err)
	}
	input, err := request.Input.singleArgument("signal")
	if err != nil {
		return nil, err
	}
	signal := Signal{Name: name, WorkflowID: workflowID, RunID: runID, RequestID: request.RequestID, Input: input}
	f.mu.Lock()
	defer f.mu.Unlock()
	retained := slices.IndexFunc(f.signals, func(admitted Signal) bool {
		return signal.RequestID != "" && admitted.WorkflowID == workflowID && admitted.RequestID == signal.RequestID
	})
	if retained >= 0 {
		admitted := f.signals[retained]
		if admitted.RunID != runID || admitted.Name != name || !admitted.Input.Equal(signal.Input) {
			return jsonResponse(http.StatusConflict, map[string]string{"code": "request_id_conflict"})
		}
		return signalResponse(admitted, true)
	}
	if status, code := f.currentRunRefusal(workflowID, runID); status != 0 {
		return jsonResponse(status, map[string]string{"code": code})
	}
	signal.CommandID = "fake-signal-" + strconv.Itoa(len(f.signals)+1)
	f.signals = append(f.signals, signal)
	return signalResponse(signal, false)
}

func signalResponse(signal Signal, retained bool) (*http.Response, error) {
	return jsonResponse(http.StatusAccepted, map[string]any{
		"command_id": signal.CommandID, "workflow_id": signal.WorkflowID, "run_id": signal.RunID,
		"signal_name": signal.Name, "request_id": signal.RequestID, "intent_verified": true, "retained": retained,
	})
}
