package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"testing"
)

func TestDrainReceiptRequiresOriginalAttemptCompletion(t *testing.T) {
	const started = `{"type":"ActivityStarted","payload":{"activity_execution_id":"activity-1","activity_attempt_id":"attempt-1","attempt_number":1,"task":{"lease_owner":"owner"}}}`
	const completed = `{"type":"ActivityCompleted","payload":{"activity_execution_id":"activity-1","activity_attempt_id":"attempt-1"}}`
	const retried = `{"type":"ActivityRetryScheduled","payload":{"activity_execution_id":"activity-1","activity_attempt_id":"attempt-1"}}`
	export := func(events ...string) string {
		return `{"history_complete":true,"history_events":[` + strings.Join(events, ",") + `]}`
	}

	tests := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "original attempt completed", status: http.StatusOK, body: export(started, completed)},
		{name: "history export refused", status: http.StatusNotFound, want: "HTTP 404"},
		{name: "incomplete history", status: http.StatusOK, body: `{"history_complete":false}`, want: "incomplete lifecycle history"},
		{name: "malformed history", status: http.StatusOK, body: `{"history_events":`, want: "unexpected EOF"},
		{name: "retry recorded", status: http.StatusOK, body: export(started, retried, completed), want: "ActivityRetryScheduled"},
		{name: "replacement completed", status: http.StatusOK, body: export(started, strings.Replace(completed, "attempt-1", "attempt-2", 1)), want: "one original-attempt completion"},
		{name: "duplicate completion", status: http.StatusOK, body: export(started, completed, completed), want: "one original-attempt completion"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/workflows/workflow-1/runs/run-1/history/export" || r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
					t.Errorf("unexpected history export request: %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer runtime.Close()

			var receipt drainReceipt
			err := receipt.readHistory(t.Context(), runtime.URL, "", "workflow-1", "run-1", "owner")
			if test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("readHistory = %v, want %q", err, test.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if receipt.RunID != "run-1" || receipt.Original.Number != 1 || receipt.Original.Owner != "owner" || len(receipt.Outcomes) != 1 || receipt.Outcomes[0].AttemptID != receipt.Original.ID {
				t.Fatalf("receipt did not identify the original attempt: %+v", receipt)
			}
		})
	}
}

func TestTerminalReceiptRequiresRetainedFailureAndRetryPolicy(t *testing.T) {
	const start = `{"type":"ActivityStarted","payload":{"activity_execution_id":"a","activity_attempt_id":"attempt","attempt_number":1,"task":{"lease_owner":"owner"}}}`
	const failure = `{"type":"ActivityFailed","payload":{"activity_execution_id":"a","activity_attempt_id":"attempt","exception_type":"ledger.closed","non_retryable":true,"activity":{"retry_policy":{"max_attempts":2,"non_retryable_error_types":[]}}}}`
	terminal := terminalCase{
		policy:   retryPolicy{MaxAttempts: 2, ExcludedTypes: []string{}},
		expected: failureClass{Type: "ledger.closed", NonRetryable: true},
	}
	for _, test := range []struct{ name, event, want string }{
		{"original failure", failure, ""},
		{"unclassified", strings.Replace(failure, `"non_retryable":true`, `"non_retryable":false`, 1), "retry decision"},
		{"single attempt", strings.Replace(failure, `"max_attempts":2`, `"max_attempts":1`, 1), "unexpected activity retry policy"},
		{"retry scheduled", failure + `,{"type":"ActivityRetryScheduled"}`, "ActivityRetryScheduled"},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, `{"history_complete":true,"history_events":[`+start+","+test.event+`]}`)
			}))
			defer runtime.Close()
			var out bytes.Buffer
			err := terminal.writeReceipt(t.Context(), &out, runtime.URL, "", "workflow", "run", "owner", drainReceipt{})
			if test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) || out.Len() != 0 {
					t.Fatalf("writeReceipt produced %q and %v, want only %q", out.String(), err, test.want)
				}
				return
			}
			if err != nil || !strings.Contains(out.String(), `"kind":"failed","exception_type":"ledger.closed","non_retryable":true`) {
				t.Fatalf("writeReceipt produced %q and %v", out.String(), err)
			}
		})
	}
}

func TestSDKBuildInfoIdentifiesPublicModuleAndRedactsReplacementPath(t *testing.T) {
	const sdkPath = "go.durable-workflow.com/sdk"
	info := &debug.BuildInfo{
		Main: debug.Module{Path: "example.com/scenario"},
		Deps: []*debug.Module{{Path: "example.com/other"}, {Path: sdkPath, Version: "v0.1.0", Sum: "h1:fixture"}},
	}
	var output bytes.Buffer
	if err := writeSDKModule(&output, info); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(output.String()); got != `{"path":"go.durable-workflow.com/sdk","version":"v0.1.0","sum":"h1:fixture"}` {
		t.Fatalf("unexpected build identity: %s", got)
	}

	output.Reset()
	info.Deps[1].Replace = &debug.Module{Path: "./local-sdk"}
	if err := writeSDKModule(&output, info); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "local-sdk") || !strings.Contains(output.String(), `"replace":{}`) {
		t.Fatalf("replacement identity disclosed a path or omitted its marker: %s", output.String())
	}
	if err := writeSDKModule(io.Discard, &debug.BuildInfo{Main: debug.Module{Path: sdkPath}}); err == nil {
		t.Fatal("build with the SDK as main module supplied a dependency identity")
	}
	if err := writeSDKModule(io.Discard, &debug.BuildInfo{}); err == nil {
		t.Fatal("build without the SDK dependency supplied an identity")
	}
}
