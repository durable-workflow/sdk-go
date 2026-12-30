package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
)

type invoiceInput struct {
	OrderID string `json:"order_id"`
}

type invoiceResult struct {
	Tax int64 `json:"tax"`
}

func TestStartAndReadSelectedRun(t *testing.T) {
	t.Parallel()

	blob, err := avro.EncodeBlob(avro.Map(map[string]avro.Value{"tax": avro.Long(21)}))
	if err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Durable-Workflow-Control-Plane-Version"); got != "2" {
			t.Errorf("control plane version = %q, want 2", got)
		}
		if got := r.Header.Get("X-Namespace"); got != "billing" {
			t.Errorf("namespace = %q, want billing", got)
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/runtime/api/workflows":
			if !validStartRequest(t, r) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"workflow_id":"invoice:42","run_id":"run/42"}`)
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/runtime/api/workflows/invoice:42/runs/run%2F42":
			if reads.Add(1) == 1 {
				_, _ = io.WriteString(w, `{"status":"running"}`)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":          "completed",
				"output_envelope": map[string]string{"codec": "avro", "blob": blob},
			})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL + "/runtime/", Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	handle, err := client.Start(
		ctx, sdk, durableworkflow.Workflow[invoiceInput, invoiceResult]("\u00a0billing.invoice "),
		client.StartOptions{WorkflowID: "invoice:42", TaskQueue: "billing-worker\u200b"},
		invoiceInput{OrderID: "42"},
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := handle.Result(ctx)
	if handle.RunID != "run/42" || err != nil || result.Tax != 21 || reads.Load() != 2 {
		t.Fatalf("handle run %q returned %+v, %v after %d reads", handle.RunID, result, err, reads.Load())
	}
}

func TestSelectRunReadsResultFromSavedIdentity(t *testing.T) {
	t.Parallel()

	blob, err := avro.EncodeBlob(avro.Long(21))
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/runtime/api/workflows/invoice:42/runs/run%2F42" ||
			r.Header.Get("X-Namespace") != "billing" {
			t.Errorf("unexpected result request %s %s in namespace %q", r.Method, r.URL.EscapedPath(), r.Header.Get("X-Namespace"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":          "completed",
			"output_envelope": map[string]string{"codec": "avro", "blob": blob},
		})
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL + "/runtime", Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.SelectRun[int64](sdk, "invoice:42", "run/42")
	if err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 0 || handle.WorkflowID != "invoice:42" || handle.RunID != "run/42" {
		t.Fatalf("select run = %+v after %d requests", handle, requests.Load())
	}
	if result, err := handle.Result(t.Context()); err != nil || result != 21 || requests.Load() != 1 {
		t.Fatalf("run result = %d, %v after %d requests", result, err, requests.Load())
	}
}

func TestSelectRunValidatesItsInputs(t *testing.T) {
	t.Parallel()

	for _, sdk := range []*client.Client{nil, {}} {
		if _, err := client.SelectRun[any](sdk, "invoice:42", "run-42"); err == nil {
			t.Fatal("select run accepted an unconfigured client")
		}
	}
	sdk, err := client.New(client.Config{Endpoint: "http://127.0.0.1:8080"})
	if err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][2]string{{"", "run-42"}, {"invoice/42", "run-42"}, {"invoice:42", ""}, {"invoice:42", "."}, {"invoice:42", ".."}} {
		_, err := client.SelectRun[any](sdk, ids[0], ids[1])
		var refusal *client.Error
		if !errors.As(err, &refusal) || refusal.Code != "invalid_execution_identity" {
			t.Errorf("select run %v = %v, want invalid execution identity", ids, err)
		}
	}
}

func validStartRequest(t *testing.T, r *http.Request) bool {
	t.Helper()
	var body struct {
		Type  string `json:"workflow_type"`
		ID    string `json:"workflow_id"`
		Queue string `json:"task_queue"`
		Input struct {
			Codec string `json:"codec"`
			Blob  string `json:"blob"`
		} `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("start payload: %v", err)
		return false
	}
	if body.Type != "billing.invoice" || body.ID != "invoice:42" || body.Queue != "billing-worker" || body.Input.Codec != "avro" {
		t.Errorf("unexpected start payload: %+v", body)
	}
	value, err := avro.DecodeBlob(body.Input.Blob)
	want := avro.Array(avro.Map(map[string]avro.Value{"order_id": avro.String("42")}))
	if err != nil || !value.Equal(want) {
		t.Errorf("workflow input = %#v, %v", value, err)
	}
	return true
}

func TestStartNamedReportsServerRefusalAndContextErrors(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"reason":"duplicate_workflow"}`)
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	options := client.StartOptions{WorkflowID: "requested-run", TaskQueue: "queue"}
	_, err = sdk.StartNamed(context.Background(), "polyglot.invoice", options, "42", int64(21))
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.StatusCode != http.StatusConflict || refusal.Code != "duplicate_workflow" {
		t.Fatalf("start refusal: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = sdk.StartNamed(ctx, "polyglot.invoice", options)
	if !errors.As(err, &refusal) || !errors.Is(err, context.Canceled) || requests.Load() != 1 {
		t.Fatalf("cancelled request count %d and error %v", requests.Load(), err)
	}
}

func TestResultDistinguishesMissingContinuedAndExternalOutput(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  string
		code  string
		codec bool
	}{
		{"missing", `{"status":"completed","output_envelope":null}`, "workflow_output_unavailable", false},
		{"continued", `{"status":"completed","closed_reason":"continued","output_envelope":null}`, "continued_as_new", false},
		{"external", `{"status":"completed","output_envelope":{"codec":"avro","external_payload":{"reference_id":"fixture"}}}`, "external_payload_unsupported", false},
		{"legacy external storage", `{"status":"completed","output_envelope":{"codec":"avro","external_storage":{"key":"fixture"}}}`, "external_payload_unsupported", false},
		{"invalid Avro", `{"status":"completed","output_envelope":{"codec":"avro","blob":"AA=="}}`, "invalid_workflow_output", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method == http.MethodPost {
					_, _ = io.WriteString(w, `{"workflow_id":"example","run_id":"run-1"}`)
					return
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()
			sdk, err := client.New(client.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			h, err := sdk.StartNamed(ctx, "fixture.echo", client.StartOptions{WorkflowID: "example", TaskQueue: "queue"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.Result(ctx)
			var resultError *client.Error
			var codecError *avro.Error
			if !errors.As(err, &resultError) || resultError.Code != tc.code || errors.As(err, &codecError) != tc.codec {
				t.Fatalf("result error = %v, want %s", err, tc.code)
			}
		})
	}
}

func TestInvalidIdentitiesAndNilClientDoNotSendRequests(t *testing.T) {
	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("invalid input reached the server")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	sdk, err := client.New(client.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	valid := client.StartOptions{WorkflowID: "invoice:42", TaskQueue: "queue"}
	for _, tc := range []struct {
		name    string
		options client.StartOptions
	}{
		{"invoice", client.StartOptions{WorkflowID: "invoice/42", TaskQueue: "queue"}},
		{"invoice", client.StartOptions{WorkflowID: strings.Repeat("a", 129), TaskQueue: "queue"}},
		{"invoice", client.StartOptions{WorkflowID: "invoicé", TaskQueue: "queue"}},
		{strings.Repeat("a", 256), valid},
		{string([]byte{255}), valid},
	} {
		if _, err := sdk.StartNamed(ctx, tc.name, tc.options); err == nil {
			t.Error("invalid workflow identity was accepted")
		}
	}
	if _, err := client.Start(ctx, nil, durableworkflow.Workflow[durableworkflow.Unit, string]("invoice"), valid, durableworkflow.Unit{}); err == nil {
		t.Error("nil client was accepted")
	}
	var h *client.Handle[string]
	if _, err := h.Result(ctx); err == nil {
		t.Error("nil handle was accepted")
	}
	if _, err := (new(client.Handle[string])).Result(ctx); err == nil {
		t.Error("zero handle was accepted")
	}
}
