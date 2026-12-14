package client

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func redriveServer(t *testing.T, status int, response string, check func(*http.Request, map[string]any)) *Handle[string] {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			t.Errorf("redrive body: %v", err)
		}
		if check != nil {
			check(request, body)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Handle[string]{WorkflowID: "invoice-42", RunID: "failed-run", client: sdk}
}

const acceptedRedrive = `{"workflow_run_id":"next-run","continued_from_run_id":"failed-run","resume_step_sequence":3,` +
	`"task_id":"task-1","reason":null,"run_id":"next-run","command_status":"accepted","outcome":"redriven","workflow_id":"invoice-42"}`

func TestRedriveSelectsTheNewRun(t *testing.T) {
	handle := redriveServer(t, http.StatusAccepted, acceptedRedrive, func(request *http.Request, body map[string]any) {
		if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/failed-run/redrive" ||
			request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("redrive request %s %s lost its run or control-plane version", request.Method, request.URL.Path)
		}
		if len(body) != 1 || body["request_id"] != "retry-after-fix" {
			t.Errorf("redrive body = %v", body)
		}
	})
	next, receipt, err := handle.Redrive(t.Context(), RedriveOptions{RequestID: "retry-after-fix"})
	if err != nil {
		t.Fatal(err)
	}
	if next.WorkflowID != "invoice-42" || next.RunID != "next-run" || next.client != handle.client ||
		receipt != (RedriveReceipt{SourceRunID: "failed-run", ResumeStepSequence: 3}) {
		t.Fatalf("redrive = %+v, %+v", next, receipt)
	}
}

func TestRedriveOmitsAnEmptyRequestID(t *testing.T) {
	handle := redriveServer(t, http.StatusOK, acceptedRedrive, func(_ *http.Request, body map[string]any) {
		if len(body) != 0 {
			t.Errorf("redrive body = %v", body)
		}
	})
	if _, _, err := handle.Redrive(t.Context(), RedriveOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestRedriveReportsServerRefusals(t *testing.T) {
	for _, reason := range []string{"run_not_failed", "service_redrive_history_not_qualified", "request_id_already_used"} {
		t.Run(reason, func(t *testing.T) {
			body := `{"workflow_run_id":null,"continued_from_run_id":"failed-run","resume_step_sequence":null,"task_id":null,` +
				`"reason":"` + reason + `","run_id":"failed-run","command_status":"rejected","outcome":"rejected","accepted":false,"workflow_id":"invoice-42"}`
			handle := redriveServer(t, http.StatusConflict, body, nil)
			next, _, err := handle.Redrive(t.Context(), RedriveOptions{})
			var failure *Error
			if next != nil || !errors.As(err, &failure) || failure.Code != reason || failure.StatusCode != http.StatusConflict {
				t.Fatalf("redrive = %v, %v", next, err)
			}
		})
	}
}

func TestRedriveRefusesAReceiptForAnotherRun(t *testing.T) {
	for name, edit := range map[string][2]string{
		"another workflow":    {`"workflow_id":"invoice-42"`, `"workflow_id":"invoice-43"`},
		"another source":      {`"continued_from_run_id":"failed-run"`, `"continued_from_run_id":"other-run"`},
		"same run":            {`"run_id":"next-run"`, `"run_id":"failed-run"`},
		"no resume sequence":  {`"resume_step_sequence":3`, `"resume_step_sequence":null`},
		"not redriven":        {`"outcome":"redriven"`, `"outcome":"rejected"`},
		"not accepted":        {`"command_status":"accepted"`, `"command_status":"rejected"`},
		"zero resume":         {`"resume_step_sequence":3`, `"resume_step_sequence":0`},
		"missing workflow ID": {`,"workflow_id":"invoice-42"`, ``},
	} {
		t.Run(name, func(t *testing.T) {
			handle := redriveServer(t, http.StatusAccepted, strings.Replace(acceptedRedrive, edit[0], edit[1], 1), nil)
			_, _, err := handle.Redrive(t.Context(), RedriveOptions{})
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != "invalid_redrive_receipt" {
				t.Fatalf("redrive error = %v", err)
			}
		})
	}
}

func TestRedriveChecksOptionsBeforeSending(t *testing.T) {
	handle := redriveServer(t, http.StatusAccepted, acceptedRedrive, func(*http.Request, map[string]any) {
		t.Error("redrive sent a request with invalid options")
	})
	for _, id := range []string{strings.Repeat("x", 192), " ", "\xff"} {
		if _, _, err := handle.Redrive(t.Context(), RedriveOptions{RequestID: id}); err == nil {
			t.Fatalf("redrive accepted request ID %q", id)
		}
	}
	if _, _, err := (&Handle[string]{WorkflowID: "invoice-42"}).Redrive(t.Context(), RedriveOptions{}); err == nil {
		t.Fatal("redrive accepted a handle without a client and run")
	}
}
