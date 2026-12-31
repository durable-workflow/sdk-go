package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/workflow"
)

// large is a result whose encoded form is above the default limit of 2 MiB.
var large = strings.Repeat("x", 1_600_000)

// The worker sent no report before, and the run waited for ever.
func TestAnActivityWithTooLargeAResultFailsOnce(t *testing.T) {
	argument, err := avro.EncodeBlob(avro.Array(avro.Null()))
	if err != nil {
		t.Fatal(err)
	}
	var failures atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo", "payload_codec": "avro",
				"arguments": avroEnvelope{Codec: "avro", Blob: argument},
			}})
		case "/api/cluster/info": // the storage could have been set up meanwhile
			_, _ = io.WriteString(w, `{}`)
		case "/api/worker/activity-tasks/task-1/fail":
			failures.Add(1)
			var body struct {
				Failure struct {
					Type         string `json:"type"`
					Message      string `json:"message"`
					NonRetryable bool   `json:"non_retryable"`
				} `json:"failure"`
			}
			err := json.NewDecoder(r.Body).Decode(&body)
			if err != nil || body.Failure.Type != "ActivityResultTooLarge" || !body.Failure.NonRetryable ||
				!strings.Contains(body.Failure.Message, "exceeds the Server's limit of 2097152 bytes") {
				t.Errorf("failure = %+v, %v", body, err)
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(context.Context, *string) (string, error) {
		return large, nil
	}))
	if _, err := registration.RunOneActivity(t.Context()); err != nil || failures.Load() != 1 {
		t.Fatalf("error = %v, failures = %d", err, failures.Load())
	}
}

// The Server would refuse the report, and the activity would run again when its lease ends.
func TestAFailureLeavesOutTooLargeDetails(t *testing.T) {
	var failures atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failures.Add(1)
		body, _ := io.ReadAll(r.Body)
		if len(body) > 1000 || !strings.Contains(string(body), `"type":"shop.closed"`) || strings.Contains(string(body), "details") {
			t.Errorf("failure = %.1000s", body)
		}
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, registeredHandler[context.Context]{})
	claim := &activityClaim{TaskID: "task-1", AttemptID: "attempt-1", LeaseOwner: "owner"}
	err := registration.failActivity(t.Context(), claim, &durableworkflow.ApplicationError{Type: "shop.closed", Message: "closed", Details: large}, false)
	if err != nil || failures.Load() != 1 {
		t.Fatalf("error = %v, failures = %d", err, failures.Load())
	}
}

func TestALocalActivityWithTooLargeAReportFailsOnce(t *testing.T) {
	for _, tc := range []struct {
		name, kind, says string
		run              func(context.Context) (string, error)
	}{
		{"result", "ActivityResultTooLarge", "limit of 2097152 bytes", func(context.Context) (string, error) { return large, nil }},
		{"heartbeats", "ActivityCodecError", "together exceed the limit of 16777216 bytes", func(ctx context.Context) (string, error) {
			// Each one fits, but together they may take half of a completion.
			for range 32 {
				if err := RecordActivityHeartbeat(ctx, ActivityProgress{Message: large[:1_000_000]}); err != nil {
					return "", err
				}
			}
			return "", nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs := 0
			server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
				_, err := workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{}, workflow.LocalActivityOptions{
					RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3},
				})
				var failed *durableworkflow.ApplicationError
				if !errors.As(err, &failed) {
					t.Errorf("error = %v", err)
					return "", nil
				}
				if !strings.Contains(failed.Message, tc.says) {
					t.Errorf("message = %q", failed.Message)
				}
				return failed.Type, nil
			}, func(ctx context.Context, _ localInput) (string, error) {
				runs++
				return tc.run(ctx)
			})
			if err != nil || runs != 1 {
				t.Fatalf("error = %v, runs = %d", err, runs)
			}
			commands := server.completion["commands"].([]any)
			if got := commands[0].(map[string]any)["exception_type"]; got != tc.kind || len(commands) != 2 {
				t.Fatalf("type = %v, commands = %d", got, len(commands))
			}
		})
	}
}

// No request outgrows the Server's limit, however many local activities run.
func TestLocalActivitiesAreRecordedInBetween(t *testing.T) {
	for _, tc := range []struct {
		name   string
		input  localInput
		result string
		next   func(workflow.Context) error
	}{
		{"for their arguments", localInput{Order: large[:1_000_000]}, "", func(ctx workflow.Context) error {
			_, err := workflow.CallLocalActivity(ctx, localRef, localInput{})
			return err
		}},
		{"before another", localInput{}, large[:1_000_000], func(ctx workflow.Context) error {
			_, err := workflow.CallLocalActivity(ctx, localRef, localInput{})
			return err
		}},
		{"before a scope", localInput{}, large[:1_000_000], func(ctx workflow.Context) error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := workflow.CallLocalActivity(ctx, localRef, localInput{})
				return err
			})
		}},
		{"before a group", localInput{}, large[:1_000_000], func(ctx workflow.Context) error {
			member := func(ctx workflow.Context) (string, error) {
				return workflow.CallLocalActivity(ctx, localRef, localInput{})
			}
			_, err := workflow.Parallel(ctx, member, member)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs := 0
			server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
				for range 2 {
					if _, err := workflow.CallLocalActivity(ctx, localRef, tc.input); err != nil {
						return "", err
					}
				}
				return "", tc.next(ctx)
			}, func(context.Context, localInput) (string, error) {
				runs++
				return tc.result, nil
			})
			// The task goes on from the history with the checkpoint, which this Server doesn't have.
			if err == nil || runs != 2 || len(server.checkpoints) != 1 || len(server.checkpoints[0]) != 2 || server.completion != nil {
				t.Fatalf("error = %v, runs = %d, checkpoints = %d", err, runs, len(server.checkpoints))
			}
		})
	}
}

// The Server writes at most 5,000 events at once, and a local activity makes three.
func TestManyStepsAreRecordedInBetween(t *testing.T) {
	runs := 0
	server, _ := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		for range 1000 {
			if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
				return "", err
			}
		}
		return "", nil
	}, func(context.Context, localInput) (string, error) { runs++; return "", nil })
	if runs != 334 || len(server.checkpoints) != 1 || len(server.checkpoints[0]) != 334 {
		t.Fatalf("runs = %d, checkpoints = %d", runs, len(server.checkpoints))
	}
}

// The Server takes 1,000 heartbeats for all attempts together.
func TestTheNewestOfTooManyHeartbeatsIsKept(t *testing.T) {
	runs := 0
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivityWithOptions(ctx, localRef, localInput{}, workflow.LocalActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3},
		})
	}, func(ctx context.Context, _ localInput) (string, error) {
		runs++
		for at := range []int{0, 400, 1200, 1200}[runs] {
			if err := RecordActivityHeartbeat(ctx, ActivityProgress{Message: fmt.Sprint(at)}); err != nil {
				t.Error(err)
			}
		}
		if runs < 3 {
			return "", errors.New("again")
		}
		return "done", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	attempts := server.completion["commands"].([]any)[0].(map[string]any)["attempts"].([]any)
	for index, want := range []int{400, 600, 0} {
		beats := attempts[index].(map[string]any)["heartbeats"].([]any)
		if len(beats) != want {
			t.Fatalf("attempt %d has %d heartbeats", index+1, len(beats))
		}
		if index == 1 && beats[599].(map[string]any)["details"].(map[string]any)["message"] != "1199" {
			t.Fatalf("the last heartbeat = %v", beats[599])
		}
	}
}

// The mistake is in the workflow's code, so the task fails and names it.
func TestATooLargeCheckpointIsAValueThatIsTooLarge(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		_, _ = io.WriteString(w, `{"reason":"payload_too_large","message":"too large"}`)
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, registeredHandler[context.Context]{})
	registration.payloadLimits = workerPayloadLimits{PayloadBytes: 10, CompletionBytes: 1000}
	err := registration.checkpoint(t.Context(), &workflowClaim{}, "admit local activity group", "/group", map[string]string{"a": "0123456789"}, nil)
	var fault *workflowPayloadTooLarge
	if !errors.As(err, &fault) || err.Error() != "the request to admit local activity group is 18 bytes and exceeds the Server's limit of 1000 bytes" {
		t.Fatalf("error = %v", err)
	}
}

func TestAPreparedLocalActivityWithTooLargeAResultFailsOnce(t *testing.T) {
	server, runs := &preparedServer{limit: 1000}, 0
	err := runPreparedAttempts(t, server, func(context.Context, localInput) (string, error) {
		runs++
		return large[:1000], nil
	}, preparedTestCall(t, 3, "42", ""))
	report := server.reports["attempt-3"]
	if err != nil || runs != 1 || report["exception_type"] != "ActivityResultTooLarge" || report["non_retryable"] != true {
		t.Fatalf("error = %v, runs = %d, report = %v", err, runs, report)
	}
}

// What ran is recorded without the large value, and no local activity starts behind it.
func TestALocalActivityIsRecordedWhileALargeValueCantBe(t *testing.T) {
	for _, tc := range []struct {
		name string
		next func(workflow.Context) error
	}{
		{"at the end of the task", func(workflow.Context) error { return nil }},
		{"before a local activity", func(ctx workflow.Context) error {
			_, err := workflow.CallLocalActivity(ctx, localRef, localInput{})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &storageServer{status: "available", away: true, threshold: 1000, holds: 64 << 20}
			ran := 0
			server, err := runLocalWorkflow(t, &localServer{storage: storage}, func(ctx workflow.Context) (string, error) {
				if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
					return "", err
				}
				if _, err := workflow.SideEffect(ctx, func() (string, error) { return large, nil }); err != nil {
					return "", err
				}
				return "", tc.next(ctx)
			}, func(context.Context, localInput) (string, error) { ran++; return large[:100_000], nil })
			if err == nil || ran != 1 || len(server.checkpoints) != 1 || len(server.checkpoints[0]) != 1 || server.failure == nil || server.completion != nil {
				t.Fatalf("error = %v, ran = %d, checkpoints = %d, failure = %v", err, ran, len(server.checkpoints), server.failure)
			}
		})
	}
}

// Its arguments have to be in the storage before the code runs.
func TestALocalActivityWaitsForItsLargeArguments(t *testing.T) {
	for _, away := range []bool{false, true} {
		storage := &storageServer{status: "available", away: away, threshold: 1000, holds: 64 << 20}
		ran := 0
		server, err := runLocalWorkflow(t, &localServer{storage: storage}, func(ctx workflow.Context) (string, error) {
			if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
				return "", err
			}
			return workflow.CallLocalActivity(ctx, localRef, localInput{Order: large})
		}, func(context.Context, localInput) (string, error) { ran++; return "done", nil })
		if away {
			if err == nil || ran != 1 || len(server.checkpoints) != 1 || server.failure == nil {
				t.Fatalf("away: error = %v, ran = %d, checkpoints = %d", err, ran, len(server.checkpoints))
			}
			continue
		}
		if err != nil || ran != 2 {
			t.Fatalf("error = %v, ran = %d", err, ran)
		}
		sent := server.completion["commands"].([]any)[1].(map[string]any)["arguments"].(map[string]any)
		if sent["external_payload"] == nil {
			t.Fatalf("arguments = %.200v", sent)
		}
	}
}

// The first fault is the one to correct, also if the checkpoint is refused.
func TestAFailedTaskRecordsWhatRanAndNamesItsFault(t *testing.T) {
	for _, refused := range []bool{false, true} {
		server, _ := runLocalWorkflow(t, &localServer{refuseCheckpoints: refused}, func(ctx workflow.Context) (string, error) {
			if _, err := workflow.CallLocalActivity(ctx, localRef, localInput{}); err != nil {
				return "", err
			}
			return workflow.SideEffect(ctx, func() (string, error) { return large, nil })
		}, func(context.Context, localInput) (string, error) { return "done", nil })
		if len(server.checkpoints) != 1 || len(server.checkpoints[0]) != 1 || server.completion != nil ||
			server.failure["failure"].(map[string]any)["reason"] != "payload_encode_failed" {
			t.Fatalf("refused = %v, checkpoints = %d, failure = %v", refused, len(server.checkpoints), server.failure)
		}
	}
}

func TestALocalActivityWithATooLargeInputNeverRuns(t *testing.T) {
	server, err := runLocalWorkflow(t, &localServer{}, func(ctx workflow.Context) (string, error) {
		return workflow.CallLocalActivity(ctx, localRef, localInput{Order: large})
	}, func(context.Context, localInput) (string, error) {
		t.Error("the activity ran")
		return "", nil
	})
	var fault *workflowPayloadTooLarge
	if !errors.As(err, &fault) || server.failure["failure"].(map[string]any)["reason"] != "payload_encode_failed" {
		t.Fatalf("error = %v, failure = %v", err, server.failure)
	}
}
