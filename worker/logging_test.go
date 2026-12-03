package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestActivityLoggerIncludesTheClaimIdentity(t *testing.T) {
	var logs bytes.Buffer
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		ActivityLogger(ctx).InfoContext(ctx, "Finished collecting records")
		return in.Value, nil
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			claim := activityClaimFixture(t, time.Now().Add(time.Minute))
			claim["run_id"] = "fixture-run"
			claim["workflow_type"] = "fixture.workflow"
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/complete":
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","outcome":"completed","recorded":true}`)
		default:
			t.Errorf("unexpected activity request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	registration.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity worked=%t, err=%v", worked, err)
	}
	var event map[string]any
	if err := json.NewDecoder(&logs).Decode(&event); err != nil {
		t.Fatal(err)
	}
	if event["workflow_run_id"] != "fixture-run" || event["workflow_type"] != "fixture.workflow" ||
		event["activity_type"] != "example.echo" || event["activity_task_id"] != "task-1" ||
		event["activity_attempt_id"] != "attempt-1" {
		t.Errorf("activity logger lost its identity: %v", event)
	}
}
