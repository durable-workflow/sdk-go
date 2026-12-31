package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

type manyValues struct{ Values []any }

func nulls(count int) manyValues { return manyValues{make([]any, count)} }

// A payload with more values than a worker decodes would stop the run for good
// once it's in the history.
func TestTooManyValuesFailTheWorkflowTask(t *testing.T) {
	const limit = 32
	ship := durableworkflow.Activity[manyValues, int]("ship")
	for name, code := range map[string]func(workflow.Context, manyValues) error{
		"argument": func(ctx workflow.Context, values manyValues) error {
			_, err := workflow.CallActivity(ctx, ship, values)
			return err
		},
		"side effect": func(ctx workflow.Context, values manyValues) error {
			_, err := workflow.SideEffect(ctx, func() (manyValues, error) { return values, nil })
			return err
		},
		"signal": func(ctx workflow.Context, values manyValues) error {
			return workflow.SignalExternalWorkflow(ctx, "other", "", durableworkflow.Signal[manyValues]("note"), values)
		},
		"memo": func(ctx workflow.Context, values manyValues) error {
			return workflow.UpsertMemo(ctx, map[string]any{"note": values.Values})
		},
		"result": nil,
	} {
		for _, count := range []int{5, limit + 1} {
			claim := newWorkflowClaimFixture(t)
			var reported, reason string
			registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (manyValues, error) {
				if code == nil {
					return nulls(count), nil
				}
				_ = code(ctx, nulls(count)) // The workflow handles the error.
				return manyValues{}, nil
			}, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == workflowTaskPath+"/poll" {
					writeWorkflowClaimFixture(w, claim)
					return
				}
				var body struct {
					Failure struct {
						Reason string `json:"reason"`
					} `json:"failure"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				reported, reason = r.URL.Path, body.Failure.Reason
				_, _ = io.WriteString(w, `{"task_id":"task","run_id":"run","workflow_task_attempt":1,"outcome":"completed","recorded":true}`)
			})
			registration.payloadCodec.DecodeOptions = avro.DecodeOptions{MaxValues: limit}
			_, err := registration.RunOneWorkflow(t.Context())
			if count < limit {
				if reported != workflowFixturePath+"/complete" {
					t.Errorf("%s, %d values: %s with %q, %v", name, count, reported, reason, err)
				}
			} else if reported != workflowFixturePath+"/fail" || reason != "payload_encode_failed" {
				t.Errorf("%s, %d values: %s with %q, %v", name, count, reported, reason, err)
			}
		}
	}
}

func TestTooManyValuesInAResultFailTheActivity(t *testing.T) {
	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	var action, kind string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			var report struct {
				Failure struct {
					Type string `json:"type"`
				} `json:"failure"`
			}
			_ = json.NewDecoder(r.Body).Decode(&report)
			action, kind = r.URL.Path, report.Failure.Type
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(context.Context, input) (manyValues, error) {
		return nulls(avro.DefaultMaxValues), nil
	}))
	if _, err := registration.RunOneActivity(t.Context()); err != nil || action != "/api/worker/activity-tasks/task-1/fail" || kind != "ActivityCodecError" {
		t.Fatalf("%s with %q, %v", action, kind, err)
	}
}
