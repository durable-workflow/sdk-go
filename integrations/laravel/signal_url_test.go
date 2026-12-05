package dwlaravel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
	laravel "go.laravel.com"
	"go.laravel.com/config"
)

type signedApproval struct {
	Amount int64  `json:"amount"`
	Proof  []byte `json:"proof"`
}

var signedApprovalRef = dw.Signal[signedApproval]("order.approve")

func signalApplication(t *testing.T, endpoint, token string, enabled bool) *laravel.App {
	t.Helper()
	app, err := laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "APP_URL": "https://approval.example.com", "APP_KEY": strings.Repeat("k", 32),
			"DURABLE_WORKFLOW_RUNTIME_URL": endpoint, "DURABLE_WORKFLOW_TOKEN": token,
		}),
		Packages: []laravel.Package{New(nil, func(cfg *Config) {
			cfg.AllowRuntimeInTests = true
			cfg.SignalRoutes = enabled
		})},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	return app
}

func signalRequest(t *testing.T, app *laravel.App, method, link, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	response := httptest.NewRecorder()
	app.ServeHTTP(response, httptest.NewRequest(method, link, strings.NewReader(body)))
	if response.Code != status {
		t.Fatalf("%s confirmation status = %d, want %d", method, response.Code, status)
	}
	return response
}

func TestSignalURLConfirmationAndExactSubmission(t *testing.T) {
	const exactAmount int64 = 9007199254740993
	var supported atomic.Bool
	supported.Store(true)
	var calls atomic.Int32
	var requestID atomic.Pointer[string]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/cluster/info" {
			_ = json.NewEncoder(w).Encode(map[string]any{"capabilities": map[string]bool{"command_request_keys": supported.Load()}})
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/workflows/order-42/runs/selected-run/signal/order.approve" {
			t.Error("the confirmation addressed an unexpected run or operation")
			http.NotFound(w, r)
			return
		}
		var body struct {
			Input struct {
				Codec string `json:"codec"`
				Blob  string `json:"blob"`
			} `json:"input"`
			RequestID string `json:"request_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input.Codec != "avro" || body.RequestID == "" {
			t.Error("the signal was missing its Avro envelope or request ID")
			http.Error(w, "invalid envelope", http.StatusBadRequest)
			return
		}
		value, err := avro.DecodeBlob(body.Input.Blob)
		var arguments []signedApproval
		if err != nil || value.Decode(&arguments) != nil || len(arguments) != 1 ||
			arguments[0].Amount != exactAmount || string(arguments[0].Proof) != "\x00\xff" {
			t.Error("the confirmation did not preserve the typed signal input")
		}
		if existing := requestID.Load(); existing == nil {
			requestID.Store(&body.RequestID)
		} else if body.RequestID != *existing {
			t.Error("the repeated confirmation used another request ID")
		}
		call := calls.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"command_id": "same-command", "workflow_id": "order-42", "run_id": "selected-run", "signal_name": "order.approve",
			"request_id": body.RequestID, "intent_verified": true, "retained": call > 1,
		})
	}))
	t.Cleanup(server.Close)
	app := signalApplication(t, server.URL, "", true)
	ctx := app.Context(t.Context())
	input := signedApproval{Amount: exactAmount, Proof: []byte("\x00\xff")}
	link, err := SignalURL(ctx, "order-42", "selected-run", signedApprovalRef, input, Expires(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if parsed, err := url.Parse(link); err != nil || parsed.Path != signalRoutePath || parsed.Query().Get("expires") == "" {
		t.Fatal("minting did not produce a temporary confirmation URL")
	}
	view := signalRequest(t, app, http.MethodGet, link, "", http.StatusOK)
	if view.Header().Get("Cache-Control") != "no-store" || view.Header().Get("Referrer-Policy") != "no-referrer" ||
		!strings.Contains(view.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") ||
		!strings.Contains(view.Body.String(), `<form method="post">`) {
		t.Fatal("confirmation did not render an uncached POST form")
	}
	if head := signalRequest(t, app, http.MethodHead, link, "", http.StatusOK); head.Body.Len() != 0 {
		t.Fatal("HEAD returned a response body")
	}
	if calls.Load() != 0 {
		t.Fatal("opening the link sent a signal")
	}
	signalRequest(t, app, http.MethodPost, link, strings.Repeat("x", maxSignalBody+1), http.StatusRequestEntityTooLarge)
	signalRequest(t, app, http.MethodPost, link, "", http.StatusOK)
	signalRequest(t, app, http.MethodPost, link, "", http.StatusOK)
	supported.Store(false)
	signalRequest(t, app, http.MethodPost, link, "", http.StatusNotImplemented)
	if calls.Load() != 2 {
		t.Fatalf("got %d signal calls, want the two keyed submissions", calls.Load())
	}
	if _, err := SignalURL(ctx, "order-42", "selected-run", signedApprovalRef, input, Expires(-time.Hour)); err == nil {
		t.Error("minting accepted an expired link")
	}
	if _, err := SignalURL(ctx, "order-42", "selected-run", signedApprovalRef, signedApproval{Proof: make([]byte, maxSignalInput)}, Expires(time.Hour)); err == nil {
		t.Error("minting accepted an input above the JSON budget")
	}
	appWithoutRoutes := signalApplication(t, server.URL, "", false)
	if ok, err := SignalURLsSupported(appWithoutRoutes.Context(t.Context())); err != nil || ok {
		t.Fatalf("disabled confirmation routes: supported = %v, error = %v", ok, err)
	}
	signalRequest(t, appWithoutRoutes, http.MethodGet, link, "", http.StatusNotFound)
}

func TestSignedSignalURLOnPublishedNative(t *testing.T) {
	endpoint := os.Getenv("DW_TEST_SIGNAL_RUNTIME_URL")
	if endpoint == "" {
		t.Skip("set DW_TEST_SIGNAL_RUNTIME_URL for the disposable Native Server acceptance run")
	}
	token := os.Getenv("DW_TEST_SIGNAL_RUNTIME_TOKEN")
	ctx, done := context.WithTimeout(t.Context(), 20*time.Second)
	defer done()
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	run, err := sdk.StartNamed(ctx, "fixture.signed-approval", client.StartOptions{WorkflowID: "signed-approval", TaskQueue: "signed-approval"})
	if err != nil {
		t.Fatal(err)
	}
	app := signalApplication(t, endpoint, token, true)
	link, err := SignalURL(app.Context(ctx), run.WorkflowID, run.RunID, signedApprovalRef, signedApproval{Amount: 42}, Expires(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	signalRequest(t, app, http.MethodGet, link, "", http.StatusOK)
	signalRequest(t, app, http.MethodHead, link, "", http.StatusOK)
	if count := signalReceipts(t, ctx, endpoint, token, run.WorkflowID, run.RunID); count != 0 {
		t.Fatalf("opening the link recorded %d signals", count)
	}
	signalRequest(t, app, http.MethodPost, link, "", http.StatusOK)
	signalRequest(t, app, http.MethodPost, link, "", http.StatusOK)
	if count := signalReceipts(t, ctx, endpoint, token, run.WorkflowID, run.RunID); count != 1 {
		t.Fatalf("repeated confirmation recorded %d signals on the selected run", count)
	}
}

func signalReceipts(t *testing.T, ctx context.Context, endpoint, token, workflowID, runID string) int {
	t.Helper()
	path := "/api/workflows/" + url.PathEscape(workflowID) + "/runs/" + url.PathEscape(runID) + "/history/export"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Namespace", "default")
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("export status = %d", response.StatusCode)
	}
	var history struct {
		Events []struct{ Type string } `json:"history_events"`
	}
	if err := json.NewDecoder(response.Body).Decode(&history); err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range history.Events {
		if event.Type == "SignalReceived" {
			count++
		}
	}
	return count
}
