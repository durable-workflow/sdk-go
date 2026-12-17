package transport

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestLeaseRequestsCarryTheRegistrationToken(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	client := &HTTP{}
	body := []byte(`{"lease_owner":"worker-a","workflow_task_attempt":1}`)
	unchanged, err := client.withLeaseCredential(http.MethodPost, "/api/worker/workflow-tasks/t-1/complete", body)
	if err != nil || string(unchanged) != string(body) {
		t.Fatalf("a client without a token changed the body: %s, %v", unchanged, err)
	}
	client.SetLeaseRegistrationToken(token)
	for _, path := range []string{
		"/api/worker/workflow-tasks/t-1/complete", "/api/worker/workflow-tasks/t-1/fail",
		"/api/worker/workflow-tasks/t-1/heartbeat", "/api/worker/workflow-tasks/t-1/history",
		"/api/worker/workflow-tasks/t-1/deliver-cancellation",
		"/api/worker/workflow-tasks/t-1/cancellation-scopes/open", "/api/worker/workflow-tasks/t-1/cancellation-scopes/prepare",
		"/api/worker/workflow-tasks/t-1/cancellation-scopes/deliver", "/api/worker/workflow-tasks/t-1/cancellation-scopes/checkpoint",
		"/api/worker/workflow-tasks/t-1/local-activities/checkpoint", "/api/worker/workflow-tasks/t-1/local-activities/checkpoint-group",
		"/api/worker/workflow-tasks/t-1/local-activities/prepare", "/api/worker/workflow-tasks/t-1/local-activities/recover",
		"/api/worker/workflow-tasks/t-1/local-activities/a-1/control", "/api/worker/workflow-tasks/t-1/local-activities/a-1/heartbeat",
		"/api/worker/workflow-tasks/t-1/local-activities/a-1/outcome",
		"/api/worker/workflow-tasks/t-1/local-activities/a-1/acknowledge-cancellation",
		"/api/worker/activity-tasks/t-1/complete", "/api/worker/activity-tasks/t-1/fail",
		"/api/worker/activity-tasks/t-1/heartbeat", "/api/worker/activity-tasks/t-1/renew-lease",
		"/api/worker/activity-tasks/t-1/acknowledge-cancellation",
		"/api/worker/activity-tasks/t-1/continuation/history", "/api/worker/activity-tasks/t-1/continuation/complete",
		"/api/worker/query-tasks/q-1/complete", "/api/worker/query-tasks/q-1/fail",
		"/api/worker/update-validation-tasks/t-1/approve", "/api/worker/update-validation-tasks/t-1/reject",
		"/api/worker/heartbeat",
	} {
		proven, err := client.withLeaseCredential(http.MethodPost, path, body)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(proven, &fields); err != nil || fields["registration_token"] != token || fields["lease_owner"] != "worker-a" {
			t.Errorf("%s: got %s, %v", path, proven, err)
		}
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/worker/workflow-tasks/poll"},
		{http.MethodPost, "/api/worker/activity-tasks/poll"},
		{http.MethodPost, "/api/worker/activity-tasks/t-1/status"},
		{http.MethodGet, "/api/worker/workflow-tasks/t-1/history"},
	} {
		got, err := client.withLeaseCredential(tc.method, tc.path, body)
		if err != nil || string(got) != string(body) {
			t.Errorf("%s %s: got %s, %v", tc.method, tc.path, got, err)
		}
	}
	explicit := []byte(`{"lease_owner":"worker-a","registration_token":"ffffffffffffffffffffffffffffffff"}`)
	if got, err := client.withLeaseCredential(http.MethodPost, "/api/worker/activity-tasks/t-1/complete", explicit); err != nil || string(got) != string(explicit) {
		t.Errorf("an explicit token was replaced: %s, %v", got, err)
	}
	client.SetLeaseRegistrationToken("")
	if got, _ := client.withLeaseCredential(http.MethodPost, "/api/worker/workflow-tasks/t-1/complete", body); string(got) != string(body) {
		t.Errorf("a cleared token was still sent: %s", got)
	}
}
