package worker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.durable-workflow.com/sdk/internal/transport"
)

func TestARefusedCompletionIsReportedOnlyWhileTheTaskIsOurs(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status   int
		reason   string
		reported bool
	}{
		"a command a cancelled run may not start": {422, "cancellation_cleanup_command_not_available", true},
		"an invalid command":                      {422, "invalid_command", true},
		"a conflict about the command":            {409, "cancellation_delivery_required", true},
		"an expired lease":                        {409, "lease_expired", false},
		"another attempt":                         {409, "workflow_task_attempt_mismatch", false},
		"a closed run":                            {409, "run_closed", false},
		"a lost registration":                     {409, "worker_registration_superseded", false},
		"another registration's lease":            {409, "lease_credential_mismatch", false},
		"an unknown task":                         {404, "task_not_found", false},
		"refused credentials":                     {401, "unauthenticated", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var failures []json.RawMessage
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/complete") {
					w.WriteHeader(tc.status)
					_, _ = fmt.Fprintf(w, `{"reason":%q}`, tc.reason)
					return
				}
				var request struct {
					Failure json.RawMessage `json:"failure"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil || !strings.HasSuffix(r.URL.Path, "/fail") {
					t.Errorf("%s: %v", r.URL.Path, err)
				}
				failures = append(failures, request.Failure)
				_, _ = fmt.Fprint(w, `{"recorded":true}`)
			}))
			defer server.Close()
			client, err := transport.New(transport.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			r := Registration{http: client}
			claim := workflowClaim{TaskID: "task", RunID: "run", workflowFence: workflowFence{LeaseOwner: "worker", Attempt: 1}}
			err = r.completeWorkflowTask(t.Context(), "/task", &claim, replayResult{command: &workflowCommand{Type: "start_timer"}})
			var refused *transport.Error
			if !errors.As(err, &refused) || refused.Code != tc.reason {
				t.Fatalf("the caller must still see the refusal, got %v", err)
			}
			if !tc.reported {
				if len(failures) != 0 {
					t.Fatalf("unexpected report %s", failures[0])
				}
				return
			}
			want := fmt.Sprintf(`{"type":"WorkflowTaskCompletionRefused","message":"The Server refused the workflow task's completion: %s (HTTP %d)","reason":"workflow_task_completion_refused"}`, tc.reason, tc.status)
			if len(failures) != 1 || string(failures[0]) != want {
				t.Fatalf("reports %s, want one %s", failures, want)
			}
		})
	}
}
