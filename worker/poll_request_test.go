package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/alpha"
	"go.durable-workflow.com/sdk/workflow"
)

func TestAPollKeepsItsRequestIDUntilItIsAnswered(t *testing.T) {
	t.Parallel()
	answers := []reportAnswer{
		answerReport(200, `{"task":null}`),
		loseAnswer,
		answerReport(503, `{"reason":"backend_unavailable"}`),
		answerReport(429, `{"reason":"long_poll_capacity_exhausted"}`),
		answerReport(200, `{"task":null}`),
		answerReport(409, `{"reason":"worker_registration_lost_authority"}`),
		answerReport(200, `{"task":null}`),
		// The Server leased a task to the lost poll, and then took the worker for gone.
		loseAnswer,
		answerReport(200, `{"task":null,"poll_status":"stale_worker_registration"}`),
		answerReport(200, `{"task":null}`),
		answerReport(200, `{"task":null}`),
	}
	want := []int{0, 1, 1, 1, 1, 2, 3, 4, 4, 4, 5}
	for name, poll := range map[string]func(*Registration, context.Context) (bool, error){
		"activity": (*Registration).RunOneActivity,
		"workflow": (*Registration).RunOneWorkflow,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var sent []string
			var stale time.Time
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					ID string `json:"poll_request_id"`
				}
				data, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(data, &body); err != nil {
					t.Error(err)
				}
				sent = append(sent, body.ID)
				if len(sent) == 9 {
					stale = time.Now()
				} else if len(sent) == 10 && time.Since(stale) < stalePollDelay {
					t.Errorf("the next poll came %s after a stale answer", time.Since(stale))
				}
				answers[len(sent)-1](w)
			}))
			defer server.Close()
			r := activityTestRegistration(t, server, registeredHandler[context.Context]{})
			r.workflows = map[string]registeredHandler[workflow.Context]{"example": {}}
			for range answers {
				if worked, _ := poll(r, t.Context()); worked {
					t.Fatal("an empty poll reported a task")
				}
			}
			ids := map[string]int{}
			for index, id := range sent {
				if _, seen := ids[id]; !seen {
					ids[id] = len(ids)
				}
				if id == "" || ids[id] != want[index] {
					t.Fatalf("poll %d sent %q; all: %q", index, id, sent)
				}
			}
		})
	}
}

func TestAWorkerGoesOnAfterTheTaskOfALostAnswerHasExpired(t *testing.T) {
	t.Parallel()
	type pollOnce = func(context.Context, context.Context, *claimedTask) (bool, error)
	for name, runOne := range map[string]func(*Registration) pollOnce{
		"activity": func(r *Registration) pollOnce {
			return func(pollContext, taskContext context.Context, task *claimedTask) (bool, error) {
				return r.runOneActivity(pollContext, taskContext, nil, task)
			}
		},
		"workflow": func(r *Registration) pollOnce { return r.runOneWorkflow },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
			defer stop()
			answers := []reportAnswer{loseAnswer, answerReport(409, `{"reason":"poll_cached_task_expired"}`), answerReport(200, `{"task":null}`)}
			var polls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if polls++; polls == len(answers) {
					stop()
				}
				answers[min(polls, len(answers))-1](w)
			}))
			defer server.Close()
			r := activityTestRegistration(t, server, registeredHandler[context.Context]{})
			r.workflows = map[string]registeredHandler[workflow.Context]{"example": {}}
			r.logger = slog.New(slog.DiscardHandler)
			if err := r.poll(ctx, t.Context(), &tokenGate{}, runOne(r)); err != nil || polls < len(answers) {
				t.Fatalf("the worker ended after %d polls: %v", polls, err)
			}
		})
	}
}

func TestAPollEndsSoonAfterTheServersWait(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name               string
		wait, client, want time.Duration
	}{
		{"the default wait", 0, 0, 31 * time.Second},
		{"the longest wait", time.Minute, 0, 90 * time.Second},
		{"no wait", -1, 0, 30 * time.Second},
		{"a client with its own timeout", 0, 10 * time.Second, 10 * time.Second},
		{"a client timeout shorter than the wait", time.Minute, 10 * time.Second, 65 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			polls := 0
			client := &http.Client{Timeout: tc.client, Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				answer := httptest.NewRecorder()
				switch {
				case r.URL.Path == "/api/cluster/info":
					_, _ = io.WriteString(answer, clusterInfo)
				case r.URL.Path == "/api/worker/register":
					_ = json.NewEncoder(answer).Encode(workerReceipt())
				default:
					polls++
					deadline, _ := r.Context().Deadline()
					if left := time.Until(deadline); left > tc.want || left < tc.want-5*time.Second {
						t.Errorf("%s may take %s, want %s", r.URL.Path, left, tc.want)
					}
					_, _ = io.WriteString(answer, `{"task":null}`)
				}
				return answer.Result(), nil
			})}
			var registry Registry
			if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
				t.Fatal(err)
			}
			registerInvoiceWorkflow(t, &registry)
			r, err := Register(t.Context(), &registry, Config{
				Endpoint: "http://server.test", WorkerID: "fixture-worker", TaskQueue: "queue", PollTimeout: tc.wait, HTTPClient: client,
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, poll := range []func(context.Context) (bool, error){r.RunOneWorkflow, r.RunOneActivity} {
				if _, err := poll(t.Context()); err != nil {
					t.Error(err)
				}
			}
			if polls != 2 {
				t.Errorf("%d polls, want 2", polls)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestEveryPollCarriesTheRegistrationToken(t *testing.T) {
	t.Parallel()
	tokens := map[string]string{}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		answer := httptest.NewRecorder()
		switch r.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(answer, clusterInfo)
		case "/api/worker/register":
			answer.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(answer).Encode(workerReceipt())
		default:
			var body struct {
				Token string `json:"registration_token"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("decode %s: %v", r.URL.Path, err)
			}
			tokens[r.URL.Path] = body.Token
			_, _ = io.WriteString(answer, `{"task":null}`)
		}
		return answer.Result(), nil
	})}
	var registry Registry
	wf := durableworkflow.Workflow[input, string]("billing.poll-token")
	if err := RegisterWorkflow(&registry, wf, func(workflow.Context, input) (string, error) { return "ok", nil }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("billing.charge"), alpha.Run); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, wf, durableworkflow.Query[input, string]("billing.status"), func(workflow.ReadOnlyContext, input) (string, error) { return "ok", nil }); err != nil {
		t.Fatal(err)
	}
	upd := durableworkflow.Update[input, string]("billing.adjust")
	if err := RegisterUpdate(&registry, wf, upd, func(workflow.Context, input) (string, error) { return "ok", nil }); err != nil {
		t.Fatal(err)
	}
	if err := RegisterUpdateValidator(&registry, wf, upd, func(workflow.ReadOnlyContext, input) error { return nil }); err != nil {
		t.Fatal(err)
	}
	r, err := Register(t.Context(), &registry, Config{
		Endpoint: "http://server.test", WorkerID: "fixture-worker", TaskQueue: "queue", HTTPClient: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, poll := range []func(context.Context) (bool, error){
		r.RunOneWorkflow, r.RunOneActivity, r.RunOneQuery, r.RunOneUpdateValidation,
	} {
		if _, err := poll(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{
		workflowTaskPath + "/poll",
		"/api/worker/activity-tasks/poll",
		queryTaskPath + "/poll",
		updateValidationPath + "/poll",
	} {
		if tokens[path] != fixtureFence {
			t.Errorf("%s sent registration_token %q, want %q", path, tokens[path], fixtureFence)
		}
	}
}
