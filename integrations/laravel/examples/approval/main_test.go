package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/integrations/laravel"
	"go.durable-workflow.com/sdk/workflowtest"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/console"
)

func TestApprovalAcrossLaravelRequests(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the Laravel HTTP example")
	}
	runtime := workflowtest.StartDevServer(t)
	app, err := laravel.New(laravel.Options{
		Env: config.NewEnv(map[string]string{
			"APP_ENV": "testing", "DURABLE_WORKFLOW_RUNTIME_URL": runtime.Endpoint(),
			"DURABLE_WORKFLOW_TOKEN": runtime.Token(), "DURABLE_WORKFLOW_TASK_QUEUE": "approvals",
		}),
		Packages: []laravel.Package{dwlaravel.New(registerApproval, func(cfg *dwlaravel.Config) { cfg.AllowRuntimeInTests = true })},
		Routes:   laravel.Routes{API: approvalRoutes},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	webServer := httptest.NewServer(app)
	defer webServer.Close()
	ctx, finish := context.WithTimeout(t.Context(), 30*time.Second)
	defer finish()
	workerContext, stop := context.WithCancel(ctx)
	defer stop()
	ready := make(chan struct{})
	exited := make(chan error, 1)
	go func() {
		terminal := console.New(nil, registrationNotice{ready}, io.Discard)
		exited <- app.Call(workerContext, terminal, "durable-workflow:work", "--worker-id", "laravel-approval")
	}()
	select {
	case <-ready:
	case err := <-exited:
		t.Fatalf("Laravel worker exited before it registered: %v", err)
	case <-ctx.Done():
		t.Fatal("Laravel worker did not register")
	}

	run := laravelRequest[runIdentity](t, ctx, webServer, http.MethodPost, "/api/approvals", nil, http.StatusCreated)
	path := fmt.Sprintf("/api/approvals/%s/%s", run.WorkflowID, run.RunID)
	updated := laravelRequest[amount](t, ctx, webServer, http.MethodPost, path+"/amount", amount{Cents: 1200}, http.StatusOK)
	if updated.Cents != 1200 {
		t.Fatalf("update result = %+v", updated)
	}
	if signalled := laravelRequest[runIdentity](t, ctx, webServer, http.MethodPost, path+"/approve", nil, http.StatusOK); signalled != run {
		t.Fatalf("signal selected %+v, want %+v", signalled, run)
	}
	if result := laravelRequest[approval](t, ctx, webServer, http.MethodGet, path, nil, http.StatusOK); result != (approval{Amount: 1200, Approved: true}) {
		t.Fatalf("workflow result = %+v", result)
	}
	stop()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Laravel worker did not stop")
	}
}

type registrationNotice struct{ ready chan<- struct{} }

func (notice registrationNotice) Write(message []byte) (int, error) {
	if bytes.Contains(message, []byte("Registered and polling:")) {
		close(notice.ready)
	}
	return len(message), nil
}

func laravelRequest[Out any](t *testing.T, ctx context.Context, server *httptest.Server, method, path string, input any, status int) (result Out) {
	t.Helper()
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, server.URL+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != status {
		t.Fatalf("%s %s = HTTP %d, want %d", method, path, response.StatusCode, status)
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	return result
}
