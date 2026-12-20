package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
)

// resumeClaim is an activity claim that Native 3.71.0 offers a worker that
// declared activity_heartbeat_resume.
func resumeClaim(t *testing.T, attempt int, details, at any) map[string]any {
	t.Helper()
	claim := activityClaimFixture(t, time.Now().Add(time.Minute))
	for key, value := range map[string]any{
		"activity_execution_id": "execution-1", "attempt_number": attempt, "workflow_id": "workflow-1",
		"run_id": "run-1", "namespace": "default", "task_queue": "queue",
		"last_heartbeat_details": details, "last_heartbeat_at": at,
	} {
		claim[key] = value
	}
	return claim
}

func TestActivityHeartbeatResumeReadsTheClaim(t *testing.T) {
	const at = "2026-12-20T19:30:01.123456Z"
	for name, test := range map[string]struct {
		claim    map[string]any
		want     string
		invalid  bool
		withheld bool
	}{
		"retry with a checkpoint": {claim: resumeClaim(t, 2, map[string]any{"copied": 3}, at), want: `{"copied":3}`},
		"retry without one":       {claim: resumeClaim(t, 2, nil, nil)},
		"first attempt":           {claim: resumeClaim(t, 1, nil, nil)},
		"details on a first try":  {claim: resumeClaim(t, 1, []any{1}, at), invalid: true},
		"details without a time":  {claim: resumeClaim(t, 2, []any{1}, nil), invalid: true},
		"a time without details":  {claim: resumeClaim(t, 2, nil, at), invalid: true},
		"scalar details":          {claim: resumeClaim(t, 2, "copied", at), invalid: true},
		"another time format":     {claim: resumeClaim(t, 2, []any{1}, "20 December"), invalid: true},
		"another queue": {claim: func() map[string]any {
			claim := resumeClaim(t, 2, nil, nil)
			claim["task_queue"] = "other"
			return claim
		}(), invalid: true},
		"another namespace": {claim: func() map[string]any {
			claim := resumeClaim(t, 2, nil, nil)
			claim["namespace"] = "billing"
			return claim
		}(), invalid: true},
		"one field only": {claim: func() map[string]any {
			claim := resumeClaim(t, 2, nil, nil)
			delete(claim, "last_heartbeat_at")
			return claim
		}(), invalid: true},
		"neither field": {claim: func() map[string]any {
			claim := resumeClaim(t, 2, nil, nil)
			delete(claim, "last_heartbeat_at")
			delete(claim, "last_heartbeat_details")
			return claim
		}(), withheld: true},
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(test.claim)
			if err != nil {
				t.Fatal(err)
			}
			var claim activityClaim
			if err := json.Unmarshal(raw, &claim); err != nil {
				t.Fatal(err)
			}
			resume, err := claim.heartbeatResume("default", "queue")
			if test.invalid {
				if err == nil {
					t.Fatalf("resume = %+v, want an invalid claim", resume)
				}
				return
			}
			if err != nil || (resume == nil) != test.withheld {
				t.Fatalf("resume = %+v, %v", resume, err)
			}
			if resume == nil {
				return
			}
			ctx := context.WithValue(t.Context(), activityHeartbeatResumeKey{}, resume)
			checkpoint, err := LastActivityHeartbeat(ctx)
			if err != nil || (checkpoint == nil) != (test.want == "") {
				t.Fatalf("checkpoint = %+v, %v", checkpoint, err)
			}
			if checkpoint != nil && (string(checkpoint.Details) != test.want ||
				!checkpoint.RecordedAt.Equal(time.Date(2026, 12, 20, 19, 30, 1, 123456000, time.UTC))) {
				t.Fatalf("checkpoint = %s at %v", checkpoint.Details, checkpoint.RecordedAt)
			}
		})
	}
	if _, err := LastActivityHeartbeat(t.Context()); !errors.Is(err, ErrActivityHeartbeatResumeUnavailable) {
		t.Fatalf("outside an activity = %v", err)
	}
}

// An attempt whose checkpoint is inconsistent is refused before its
// callback runs, and the worker reports nothing for it.
func TestActivityHeartbeatResumeRefusesAnInconsistentClaim(t *testing.T) {
	var called atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/worker/activity-tasks/poll" {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"task": resumeClaim(t, 1, map[string]any{"copied": 3}, "2026-12-20T19:30:01Z")})
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
		called.Store(true)
		return "", nil
	}))
	registration.heartbeatResume = true
	worked, err := registration.RunOneActivity(t.Context())
	var refusal *transport.Error
	if !worked || !errors.As(err, &refusal) || refusal.Code != "invalid_activity_heartbeat_resume" || called.Load() {
		t.Fatalf("worked=%t err=%v called=%t", worked, err, called.Load())
	}
}

// An activity worker declares activity_heartbeat_resume where the Server
// advertises version 1.
func TestActivityWorkerDeclaresHeartbeatResume(t *testing.T) {
	for name, test := range map[string]struct {
		advertised string
		want       bool
	}{
		"advertised":      {`{"supported":true,"version":1}`, true},
		"another version": {`{"supported":true,"version":2}`, false},
		"not advertised":  {`null`, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{
						"worker_deregistration_fencing":{"supported":true},"activity_heartbeat_resume":`+test.advertised+`}}}`)
				case "/api/worker/register":
					var request struct {
						Capabilities []string `json:"capabilities"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil ||
						slices.Contains(request.Capabilities, heartbeatResumeCapability) != test.want {
						t.Errorf("registration offered %v", request.Capabilities)
					}
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(workerReceipt())
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"),
				func(context.Context, input) (string, error) { return "", nil }); err != nil {
				t.Fatal(err)
			}
			registration, err := Register(t.Context(), &registry, Config{Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue"})
			if err != nil {
				t.Fatal(err)
			}
			if registration.heartbeatResume != test.want {
				t.Fatalf("heartbeat resume = %t", registration.heartbeatResume)
			}
		})
	}
}
