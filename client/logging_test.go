package client_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/client"
)

func TestClientRequestLogsOnlyOperationalFields(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"reason":"backend_unavailable","retry_after_seconds":1}`)
	}))
	defer server.Close()
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sdk, err := client.New(client.Config{Endpoint: server.URL, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Start(t.Context(), sdk, durableworkflow.Workflow[invoiceInput, invoiceResult]("billing.invoice"),
		client.StartOptions{WorkflowID: "billing.fixture", TaskQueue: "billing-worker"}, invoiceInput{OrderID: "order fixture"})
	var refused *client.Error
	if !errors.As(err, &refused) || refused.StatusCode != http.StatusServiceUnavailable {
		t.Fatal("the expected refusal did not reach the caller")
	}
	var event map[string]any
	if err := json.NewDecoder(&logs).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event["level"] != "DEBUG" || event["operation"] != "start workflow" ||
		event["status"] != float64(http.StatusServiceUnavailable) || event["failed"] != true {
		t.Error("the debug record did not describe the failed operation")
	}
	for _, name := range []string{"time", "level", "msg", "operation", "method", "status", "duration", "failed"} {
		delete(event, name)
	}
	if len(event) != 0 {
		t.Error("the debug record contains unexpected fields")
	}
}
