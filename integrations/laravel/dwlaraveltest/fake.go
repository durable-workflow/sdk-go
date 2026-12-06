// Package dwlaraveltest provides an app-scoped Durable Workflow client fake
// for Laravel Go request tests.
package dwlaraveltest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/integrations/laravel/internal/testclient"
	"go.durable-workflow.com/sdk/internal/names"
	laravel "go.laravel.com"
)

// Start records the wire identity and input admitted by the fake.
type Start struct {
	WorkflowType string
	WorkflowID   string
	RunID        string
	TaskQueue    string
	Arguments    []avro.Value
}

// Fake records workflow requests and serves results configured by the test.
type Fake struct {
	t             testing.TB
	mu            sync.Mutex
	starts        []Start
	signals       []Signal
	queries       []Query
	updates       []recordedUpdate
	cancellations []Cancellation
	results       map[string]string
	queryResults  map[string]string
	updateResults map[string]string
}

// New installs a fake on an application created with APP_ENV=testing.
// Pass the Laravel test client for that app. Installation is app-scoped,
// and calls outside the fake's supported operations return an error.
func New(t testing.TB, app interface{ Context() context.Context }) *Fake {
	t.Helper()
	slot := laravel.ServicesOf[*testclient.Slot](app.Context())
	if !slot.Allowed {
		t.Fatal("dwlaraveltest: New requires APP_ENV=testing")
	}
	fake := &Fake{
		t: t, results: make(map[string]string), queryResults: make(map[string]string), updateResults: make(map[string]string),
	}
	sdk, err := client.New(client.Config{
		Endpoint: "https://durable-workflow.invalid", Namespace: slot.Namespace,
		HTTPClient: &http.Client{Transport: roundTripFunc(fake.roundTrip)},
	})
	if err != nil {
		t.Fatalf("dwlaraveltest: create fake client: %v", err)
	}
	if !slot.Client.CompareAndSwap(nil, sdk) {
		t.Fatal("dwlaraveltest: the app already has a fake")
	}
	return fake
}

// Starts returns the application's recorded starts in admission order.
func (f *Fake) Starts() []Start {
	f.mu.Lock()
	defer f.mu.Unlock()
	starts := slices.Clone(f.starts)
	for i := range starts {
		starts[i].Arguments = slices.Clone(starts[i].Arguments)
	}
	return starts
}

// SetResult supplies the successful result for runs of ref.
func (f *Fake) SetResult[In, Out any](ref dw.WorkflowRef[In, Out], result Out) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	blob := f.encodeResult(name, result)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.results[name] = blob
}

func (f *Fake) encodeResult(name string, result any) string {
	f.t.Helper()
	value, err := avro.ValueOf(result)
	if err != nil {
		f.t.Fatalf("dwlaraveltest: encode result for %q: %v", name, err)
	}
	blob, err := avro.EncodeBlob(value)
	if err != nil {
		f.t.Fatalf("dwlaraveltest: encode result for %q: %v", name, err)
	}
	return blob
}

// AssertStarted checks that ref was started with input matching every predicate.
func (f *Fake) AssertStarted[In, Out any](ref dw.WorkflowRef[In, Out], predicates ...func(In) bool) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	for _, start := range f.Starts() {
		if start.WorkflowType != name {
			continue
		}
		if len(predicates) == 0 {
			return
		}
		var input In
		if len(start.Arguments) != 1 {
			continue
		}
		if err := start.Arguments[0].Decode(&input); err != nil {
			f.t.Errorf("dwlaraveltest: decode input for %q: %v", ref.Name(), err)
			return
		}
		matched := true
		for _, predicate := range predicates {
			if !predicate(input) {
				matched = false
				break
			}
		}
		if matched {
			return
		}
	}
	f.t.Errorf("dwlaraveltest: expected a matching start of %q", ref.Name())
}

// AssertStartedTimes checks the number of starts of ref.
func (f *Fake) AssertStartedTimes[In, Out any](ref dw.WorkflowRef[In, Out], want int) {
	f.t.Helper()
	name := names.TrimWire(ref.Name())
	got := 0
	for _, start := range f.Starts() {
		if start.WorkflowType == name {
			got++
		}
	}
	if got != want {
		f.t.Errorf("dwlaraveltest: %q started %d times, want %d", ref.Name(), got, want)
	}
}

// AssertNotStarted checks that ref was never started.
func (f *Fake) AssertNotStarted[In, Out any](ref dw.WorkflowRef[In, Out]) {
	f.t.Helper()
	f.AssertStartedTimes(ref, 0)
}

// AssertNothingStarted checks that the application started no workflows.
func (f *Fake) AssertNothingStarted() {
	f.t.Helper()
	if got := len(f.Starts()); got != 0 {
		f.t.Errorf("dwlaraveltest: expected no workflows to start, got %d", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func (f *Fake) roundTrip(request *http.Request) (*http.Response, error) {
	if request.Body != nil {
		defer request.Body.Close()
	}
	if err := request.Context().Err(); err != nil {
		return nil, err
	}
	path := request.URL.Path
	switch {
	case request.Method == http.MethodPost && path == "/api/workflows" && request.Body != nil:
		return f.start(request.Body)
	case request.Method == http.MethodGet && path == "/api/cluster/info":
		return jsonResponse(http.StatusOK, map[string]any{
			"capabilities": map[string]bool{"command_request_keys": true, "update_outcome_reads": true},
		})
	}
	if suffix, found := strings.CutPrefix(request.URL.EscapedPath(), "/api/workflows/"); found {
		return f.runRequest(request, suffix)
	}
	return nil, fmt.Errorf("dwlaraveltest: unsupported request %s %s", request.Method, path)
}

func (f *Fake) runRequest(request *http.Request, suffix string) (*http.Response, error) {
	parts := strings.Split(suffix, "/")
	if len(parts) >= 3 {
		// EscapedPath supplies valid escapes even for operation names with slashes.
		workflowID, _ := url.PathUnescape(parts[0])
		identity, _ := url.PathUnescape(parts[2])
		switch {
		case request.Method == http.MethodGet && len(parts) == 3 && parts[1] == "runs":
			return f.result(workflowID, identity)
		case request.Method == http.MethodGet && len(parts) == 3 && parts[1] == "updates":
			return f.updateResult(workflowID, identity)
		case request.Method == http.MethodPost && request.Body != nil && len(parts) == 4 &&
			parts[1] == "runs" && parts[3] == "request-cancellation":
			return f.requestCancellation(request.Body, workflowID, identity)
		case request.Method == http.MethodPost && request.Body != nil && len(parts) == 5 && parts[1] == "runs":
			name, _ := url.PathUnescape(parts[4])
			switch parts[3] {
			case "signal":
				return f.signal(request.Body, workflowID, identity, name)
			case "query":
				return f.query(request.Body, workflowID, identity, name)
			case "update":
				return f.update(request.Body, workflowID, identity, name)
			}
		}
	}
	return nil, fmt.Errorf("dwlaraveltest: unsupported request %s %s", request.Method, request.URL.Path)
}

type inputEnvelope struct {
	Codec string `json:"codec"`
	Blob  string `json:"blob"`
}

func (input inputEnvelope) arguments() ([]avro.Value, error) {
	value, err := avro.DecodeBlob(input.Blob)
	if err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow arguments: %w", err)
	}
	arguments, ok := value.Items()
	if !ok || input.Codec != "avro" {
		return nil, fmt.Errorf("dwlaraveltest: workflow arguments must be an Avro array")
	}
	return arguments, nil
}

func (input inputEnvelope) singleArgument(operation string) (avro.Value, error) {
	arguments, err := input.arguments()
	if err != nil {
		return avro.Value{}, err
	}
	if len(arguments) != 1 {
		return avro.Value{}, fmt.Errorf("dwlaraveltest: a %s requires one input argument", operation)
	}
	return arguments[0], nil
}

func matchesInput[In any](value avro.Value, predicates []func(In) bool) (bool, error) {
	if len(predicates) == 0 {
		return true, nil
	}
	var input In
	if err := value.Decode(&input); err != nil {
		return false, err
	}
	return !slices.ContainsFunc(predicates, func(predicate func(In) bool) bool { return !predicate(input) }), nil
}

// currentRunRefusal checks a command target while the fake is locked.
func (f *Fake) currentRunRefusal(workflowID, runID string) (int, string) {
	for _, start := range slices.Backward(f.starts) {
		if start.WorkflowID != workflowID {
			continue
		}
		if start.RunID == runID {
			return 0, ""
		}
		return http.StatusConflict, "historical_run_command_rejected"
	}
	return http.StatusNotFound, "instance_not_found"
}

func (f *Fake) start(body io.Reader) (*http.Response, error) {
	var request struct {
		WorkflowType string        `json:"workflow_type"`
		WorkflowID   string        `json:"workflow_id"`
		TaskQueue    string        `json:"task_queue"`
		Input        inputEnvelope `json:"input"`
	}
	if err := json.NewDecoder(body).Decode(&request); err != nil {
		return nil, fmt.Errorf("dwlaraveltest: decode workflow start: %w", err)
	}
	arguments, err := request.Input.arguments()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	runID := "fake-run-" + strconv.Itoa(len(f.starts)+1)
	f.starts = append(f.starts, Start{
		WorkflowType: request.WorkflowType, WorkflowID: request.WorkflowID,
		RunID: runID, TaskQueue: request.TaskQueue, Arguments: arguments,
	})
	return jsonResponse(http.StatusCreated, map[string]string{"workflow_id": request.WorkflowID, "run_id": runID})
}

func (f *Fake) result(workflowID, runID string) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, start := range f.starts {
		if start.WorkflowID != workflowID || start.RunID != runID {
			continue
		}
		blob, found := f.results[start.WorkflowType]
		if !found {
			return jsonResponse(http.StatusConflict, map[string]string{"code": "fake_result_unconfigured"})
		}
		return jsonResponse(http.StatusOK, map[string]any{
			"status": "completed", "closed_reason": "completed",
			"output_envelope": map[string]string{"codec": "avro", "blob": blob},
		})
	}
	return jsonResponse(http.StatusNotFound, map[string]string{"code": "fake_run_unknown"})
}

func jsonResponse(status int, value any) (*http.Response, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(body)),
	}, nil
}
