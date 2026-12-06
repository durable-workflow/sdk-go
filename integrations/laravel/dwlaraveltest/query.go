package dwlaraveltest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
)

// Query records a request to observe a current workflow run.
type Query struct {
	Name       string
	WorkflowID string
	RunID      string
	Input      avro.Value
}

// SetQueryResult supplies the result of a query identified by ref.
func (f *Fake) SetQueryResult[In, Out any](ref dw.QueryRef[In, Out], result Out) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	blob := f.encodeResult(name, result)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queryResults[name] = blob
}

// Queries returns the application's query requests in order, including those
// that did not have a configured result. Refused run selections are omitted.
func (f *Fake) Queries() []Query {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.queries)
}

// AssertQueried checks for a query matching ref and every input predicate.
func (f *Fake) AssertQueried[In, Out any](ref dw.QueryRef[In, Out], predicates ...func(In) bool) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	for _, query := range f.Queries() {
		if query.Name != name {
			continue
		}
		matched, err := matchesInput(query.Input, predicates)
		if err != nil {
			f.t.Errorf("dwlaraveltest: decode query %q: %v", name, err)
			return
		}
		if matched {
			return
		}
	}
	f.t.Errorf("dwlaraveltest: expected a matching query %q", name)
}

func (f *Fake) query(body io.Reader, workflowID, runID, name string) (*http.Response, error) {
	var request struct {
		Input inputEnvelope `json:"input"`
	}
	if err := json.NewDecoder(body).Decode(&request); err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow query: %w", err)
	}
	input, err := request.Input.singleArgument("query")
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if status, code := f.currentRunRefusal(workflowID, runID); status != 0 {
		return jsonResponse(status, map[string]string{"code": code})
	}
	f.queries = append(f.queries, Query{Name: name, WorkflowID: workflowID, RunID: runID, Input: input})
	blob, found := f.queryResults[name]
	if !found {
		return jsonResponse(http.StatusConflict, map[string]string{"code": "fake_query_result_unconfigured"})
	}
	return jsonResponse(http.StatusOK, map[string]any{
		"workflow_id": workflowID, "run_id": runID, "query_name": name,
		"result_envelope": inputEnvelope{Codec: "avro", Blob: blob},
	})
}
