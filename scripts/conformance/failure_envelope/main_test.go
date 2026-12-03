package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker"
)

func TestPublishedWorkerReportsFailureDetails(t *testing.T) {
	for _, tc := range []struct {
		name       string
		arguments  avro.Value
		wantType   string
		wantDetail string
	}{
		{"one map", avro.Array(avro.Map(nil)), "ledger.period_closed", "wwHioz3/VYAiNwQO"},
		{"no arguments", avro.Array(), "ActivityCodecError", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			arguments, err := avro.EncodeBlob(tc.arguments)
			if err != nil {
				t.Fatal(err)
			}
			const fence = "00112233445566778899aabbccddeeff"
			reported := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
				case "/api/worker/register":
					_, _ = io.WriteString(w, `{"registered":true,"worker_id":"producer","namespace":"default","task_queue":"fixture","runtime":"go","registration_token":"`+fence+`"}`)
				case "/api/worker/activity-tasks/poll":
					_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
						"task_id": "task", "activity_attempt_id": "attempt", "lease_owner": "producer",
						"lease_expires_at": time.Now().Add(time.Minute), "payload_codec": "avro",
						"activity_type": activity.Name(), "arguments": arguments,
					}})
				case "/api/worker/activity-tasks/task/fail":
					var report struct {
						AttemptID  string `json:"activity_attempt_id"`
						LeaseOwner string `json:"lease_owner"`
						Failure    struct {
							Type         string `json:"type"`
							Message      string `json:"message"`
							NonRetryable bool   `json:"non_retryable"`
							Details      *struct {
								Codec string `json:"codec"`
								Blob  string `json:"blob"`
							} `json:"details"`
						} `json:"failure"`
					}
					if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
						t.Error(err)
					} else {
						failure := report.Failure
						if report.AttemptID != "attempt" || report.LeaseOwner != "producer" || failure.Type != tc.wantType || !failure.NonRetryable {
							t.Errorf("unexpected failure report: %+v", report)
						}
						if tc.wantDetail != "" {
							if failure.Message != "The ledger period is closed" || failure.Details == nil ||
								failure.Details.Codec != "avro" || failure.Details.Blob != tc.wantDetail {
								t.Errorf("unexpected classified failure: %+v, details %+v", failure, failure.Details)
							}
						} else if failure.Details != nil {
							t.Errorf("codec refusal unexpectedly included details: %+v", failure.Details)
						}
					}
					reported <- struct{}{}
					_, _ = io.WriteString(w, `{"task_id":"task","activity_attempt_id":"attempt","outcome":"failed","recorded":true}`)
				default:
					t.Errorf("unexpected worker request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			var registry worker.Registry
			if err := worker.RegisterActivity(&registry, activity, failWithClassifiedError); err != nil {
				t.Fatal(err)
			}
			registration, err := worker.Register(t.Context(), &registry, worker.RegistrationConfig{
				Endpoint: server.URL, WorkerID: "producer", TaskQueue: "fixture",
			})
			if err != nil {
				t.Fatal(err)
			}
			if worked, err := registration.RunOneActivity(t.Context()); err != nil || !worked || len(reported) != 1 {
				t.Fatalf("activity poll = %v, %v, reports %d", worked, err, len(reported))
			}
		})
	}
}
