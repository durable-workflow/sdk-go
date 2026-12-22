package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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
	}
	want := []int{0, 1, 1, 1, 1, 2, 3}
	for name, poll := range map[string]func(*Registration, context.Context) (bool, error){
		"activity": (*Registration).RunOneActivity,
		"workflow": (*Registration).RunOneWorkflow,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var sent []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					ID string `json:"poll_request_id"`
				}
				data, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(data, &body); err != nil {
					t.Error(err)
				}
				sent = append(sent, body.ID)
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
