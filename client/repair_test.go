package client

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func repairServer(t *testing.T, status int, response string, check func(*http.Request, string)) *Handle[string] {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if check != nil {
			check(request, string(body))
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
	return &Handle[string]{WorkflowID: "invoice-42", RunID: "selected-run", client: sdk}
}

func TestRepairTargetsTheSelectedRun(t *testing.T) {
	for _, outcome := range []RepairOutcome{RepairDispatched, RepairNotNeeded} {
		t.Run(string(outcome), func(t *testing.T) {
			handle := repairServer(t, http.StatusOK, `{"workflow_id":"invoice-42","run_id":"selected-run","workflow_type":"invoice",`+
				`"command_id":"command-9","command_sequence":4,"command_status":"accepted","command_source":"control_plane",`+
				`"outcome":"`+string(outcome)+`","requested_run_id":null,"resolved_run_id":"selected-run","target_scope":"instance",`+
				`"reason":null,"rejection_reason":null,"validation_errors":[],"definition_routing":{}}`,
				func(request *http.Request, body string) {
					if request.Method != http.MethodPost || request.URL.Path != "/api/workflows/invoice-42/runs/selected-run/repair" ||
						request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
						t.Errorf("repair request %s %s lost its selected run or control-plane version", request.Method, request.URL.Path)
					}
					if body != "{}" {
						t.Errorf("repair body = %s", body)
					}
				})
			receipt, err := handle.Repair(t.Context())
			if err != nil || receipt != (RepairReceipt{CommandID: "command-9", Outcome: outcome}) {
				t.Fatalf("repair = %+v, %v", receipt, err)
			}
		})
	}
}

func TestRepairReportsServerRefusals(t *testing.T) {
	for _, test := range []struct {
		name, body string
		status     int
		code       string
	}{
		{"closed run", `{"accepted":false,"workflow_id":"invoice-42","run_id":"selected-run","command_status":"rejected",` +
			`"outcome":"rejected_not_active","reason":"run_not_active","rejection_reason":"run_not_active"}`, http.StatusConflict, "run_not_active"},
		{"historical run", `{"workflow_id":"invoice-42","run_id":"selected-run","target_scope":"run","reason":"historical_run_command_rejected"}`,
			http.StatusConflict, "historical_run_command_rejected"},
		{"unknown workflow", `{"reason":"instance_not_found","message":"Workflow not found."}`, http.StatusNotFound, "instance_not_found"},
		{"cancellation pending", `{"reason":"development_workflow_task_repair_active_work_unqualified"}`, http.StatusUnprocessableEntity,
			"development_workflow_task_repair_active_work_unqualified"},
		{"other run receipt", `{"workflow_id":"invoice-42","run_id":"successor","command_id":"c","command_status":"accepted","outcome":"repair_dispatched"}`,
			http.StatusOK, "invalid_repair_receipt"},
		{"unknown outcome", `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"c","command_status":"accepted","outcome":"repaired"}`,
			http.StatusOK, "invalid_repair_receipt"},
		{"missing command", `{"workflow_id":"invoice-42","run_id":"selected-run","command_status":"accepted","outcome":"repair_not_needed"}`,
			http.StatusOK, "invalid_repair_receipt"},
		{"unaccepted receipt", `{"workflow_id":"invoice-42","run_id":"selected-run","command_id":"c","command_status":"rejected","outcome":"repair_not_needed"}`,
			http.StatusOK, "invalid_repair_receipt"},
	} {
		t.Run(test.name, func(t *testing.T) {
			handle := repairServer(t, test.status, test.body, nil)
			_, err := handle.Repair(t.Context())
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != test.code || refusal.Operation != "repair workflow run" {
				t.Fatalf("repair error = %v, want code %s", err, test.code)
			}
			if test.status != http.StatusOK && refusal.StatusCode != test.status {
				t.Fatalf("repair status = %d, want %d", refusal.StatusCode, test.status)
			}
		})
	}
}

func TestRepairRequiresASelectedRun(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("a repair without a selected run reached the Server")
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for name, handle := range map[string]*Handle[string]{
		"nil handle": nil,
		"no run":     {WorkflowID: "invoice-42", client: sdk},
		"no client":  {WorkflowID: "invoice-42", RunID: "run"},
		"invalid ID": {WorkflowID: "", RunID: "run", client: sdk},
	} {
		if _, err := handle.Repair(t.Context()); err == nil {
			t.Errorf("%s: repair accepted an unselected run", name)
		}
	}
}
