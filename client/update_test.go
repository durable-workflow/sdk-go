package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

func TestSelectedRunUpdateReadsTheOutcomeWithoutResubmitting(t *testing.T) {
	type input struct{ Value int64 }
	const value = 9007199254740993
	const requestID = "fixture-update-1"
	frame, err := avro.EncodeBlob(avro.Long(value))
	if err != nil {
		t.Fatal(err)
	}
	var posts, reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.Method + " " + request.URL.Path {
		case "POST /api/workflows/fixture.invoice/runs/run-1/update/approve":
			posts.Add(1)
			var body struct {
				RequestID string          `json:"request_id"`
				Input     payloadEnvelope `json:"input"`
			}
			err := json.NewDecoder(request.Body).Decode(&body)
			if err != nil || body.RequestID != requestID || body.Input.Codec != "avro" {
				t.Error("update did not send its request identity and Avro input")
			}
			decoded, err := avro.DecodeBlob(body.Input.Blob)
			items, _ := decoded.Items()
			var got input
			if err != nil || len(items) != 1 || items[0].Decode(&got) != nil || got.Value != value {
				t.Error("update lost the exact signed integer input")
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-1","requested_run_id":"run-1",
				"update_id":"update-1","update_name":"approve","update_status":"accepted"}`)
		case "GET /api/cluster/info":
			_, _ = io.WriteString(w, `{"capabilities":{"update_outcome_reads":true}}`)
		case "GET /api/workflows/fixture.invoice/updates/update-1":
			if reads.Add(1) == 1 {
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-2",
					"update_id":"update-1","update_status":"accepted"}`)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_id": "fixture.invoice", "run_id": "run-2", "update_id": "update-1", "update_status": "completed",
				"result_envelope": payloadEnvelope{Codec: "avro", Blob: frame},
			})
		default:
			t.Errorf("unexpected update request %s %s", request.Method, request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	update, err := StartUpdate(t.Context(), run, durableworkflow.Update[input, int64]("\u00a0approve "),
		input{Value: value}, UpdateOptions{RequestID: requestID})
	if err != nil {
		t.Fatal(err)
	}
	if update.RequestID != requestID || update.UpdateID != "update-1" || update.RunID != "run-1" {
		t.Fatalf("update lost its admitted identity: %+v", update)
	}
	result, err := update.Result(t.Context())
	if err != nil || result != value || posts.Load() != 1 || reads.Load() != 2 {
		t.Fatalf("result=%d, err=%v, submissions=%d, outcome reads=%d", result, err, posts.Load(), reads.Load())
	}
}

func TestUpdateFailureRetainsTheSubmissionKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"reason":"request_id_conflict"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	_, err = StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, string]("approve"),
		durableworkflow.Unit{}, UpdateOptions{RequestID: "fixture-update-1"})
	var requestFailure *UpdateRequestError
	var refusal *Error
	if !errors.As(err, &requestFailure) || requestFailure.RequestID != "fixture-update-1" ||
		!errors.As(err, &refusal) || refusal.Code != "request_id_conflict" {
		t.Fatalf("update failure lost its request or transport cause: %v", err)
	}
}

func TestRetainedCompletedUpdateReturnsIndependentValues(t *testing.T) {
	frame, err := avro.EncodeBlob(avro.Map(map[string]avro.Value{"state": avro.String("original")}))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			t.Error("reading a retained completed result made a request")
		}
		_ = json.NewEncoder(w).Encode(updateReceipt{
			WorkflowID: "fixture.invoice", RunID: "run-1", UpdateID: "update-1", Name: "approve",
			Status: "completed", Retained: true, Result: &payloadEnvelope{Codec: "avro", Blob: frame},
		})
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	handle, err := StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, map[string]string]("approve"),
		durableworkflow.Unit{}, UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := handle.Result(t.Context())
	if err != nil || first["state"] != "original" {
		t.Fatalf("retained result = %v, %v", first, err)
	}
	first["state"] = "changed by the caller"
	second, err := handle.Result(t.Context())
	if err != nil || second["state"] != "original" {
		t.Fatalf("second read shared a mutable result: %v, %v", second, err)
	}
}

func TestStartUpdateRefusesInvalidLocalInputWithoutSending(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		t.Errorf("invalid local input sent %s %s", request.Method, request.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	selected := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	for _, tc := range []struct {
		name      string
		run       *Handle[string]
		update    string
		requestID string
	}{
		{name: "nil handle", update: "approve"},
		{name: "unselected", run: &Handle[string]{WorkflowID: "fixture.invoice", client: sdk}, update: "approve"},
		{name: "invalid name", run: selected, update: "\u200b "},
		{name: "long request ID", run: selected, update: "approve", requestID: strings.Repeat("é", 256)},
		{name: "blank request ID", run: selected, update: "approve", requestID: "  "},
		{name: "reserved request ID", run: selected, update: "approve", requestID: "dw-bridge:fixture"},
		{name: "reserved request ID ignores case and whitespace", run: selected, update: "approve", requestID: " DW-BRIDGE:fixture"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			update, err := StartUpdate(t.Context(), tc.run, durableworkflow.Update[durableworkflow.Unit, string](tc.update),
				durableworkflow.Unit{}, UpdateOptions{RequestID: tc.requestID})
			if err == nil || update != nil {
				t.Fatalf("invalid input returned handle %v, error %v", update, err)
			}
		})
	}
}

func TestStartUpdateRefusesMismatchedReceipts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*updateReceipt)
	}{
		{name: "workflow", change: func(r *updateReceipt) { r.WorkflowID = "fixture.other" }},
		{name: "selected run", change: func(r *updateReceipt) { r.RequestedRunID = "run-other" }},
		{name: "missing resolved run", change: func(r *updateReceipt) { r.RunID = "" }},
		{name: "update name", change: func(r *updateReceipt) { r.Name = "decline" }},
		{name: "request id", change: func(r *updateReceipt) { r.RequestID = "request-other" }},
		{name: "no update id", change: func(r *updateReceipt) { r.UpdateID = "" }},
		{name: "result with accepted status", change: func(r *updateReceipt) { r.Result = &payloadEnvelope{} }},
		{name: "completed without result", change: func(r *updateReceipt) { r.Status = "completed" }},
		{name: "failed without identity", change: func(r *updateReceipt) { r.Status = "failed" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				receipt := updateReceipt{
					WorkflowID: "fixture.invoice", RunID: "run-1", RequestedRunID: "run-1",
					UpdateID: "update-1", Name: "approve", Status: "accepted", RequestID: "fixture-update-1",
				}
				tc.change(&receipt)
				_ = json.NewEncoder(w).Encode(receipt)
			}))
			defer server.Close()
			sdk, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
			_, err = StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, string]("approve"),
				durableworkflow.Unit{}, UpdateOptions{RequestID: "fixture-update-1"})
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != "invalid_update_receipt" {
				t.Fatalf("mismatched receipt returned %v", err)
			}
		})
	}
}

func TestUpdateFailedOutcomeKeepsItsIdentity(t *testing.T) {
	const failureMessage = "fixture application rejected the proposed value"
	const requestID = "fixture-update-1"
	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.Method + " " + request.URL.Path {
		case "GET /api/cluster/info":
			_, _ = io.WriteString(w, `{"capabilities":{"update_outcome_reads":true}}`)
			return
		case "POST /api/workflows/fixture.invoice/runs/run-1/update/approve":
			if posts.Add(1) == 1 {
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-1","update_id":"update-1",
					"update_name":"approve","update_status":"accepted"}`)
				return
			}
		case "GET /api/workflows/fixture.invoice/updates/update-1":
		default:
			t.Errorf("unexpected update request %s %s", request.Method, request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, `{"workflow_id":"fixture.invoice","run_id":"run-1","update_id":"update-1",
			"update_name":"approve","update_status":"failed","failure_id":"failure-1","reason":null,
			"failure_message":"`+failureMessage+`","result_envelope":null}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	ref := durableworkflow.Update[durableworkflow.Unit, string]("approve")
	options := UpdateOptions{RequestID: requestID}
	handle, err := StartUpdate(t.Context(), run, ref, durableworkflow.Unit{}, options)
	if err != nil {
		t.Fatal(err)
	}
	checkFailure := func(err error) {
		t.Helper()
		var outcome *UpdateFailedError
		if !errors.As(err, &outcome) || outcome.WorkflowID != run.WorkflowID || outcome.UpdateID != handle.UpdateID ||
			outcome.FailureID != "failure-1" || outcome.FailureMessage != failureMessage || err.Error() != "workflow update failed" {
			t.Fatalf("failed outcome lost typed receipt data: %v", err)
		}
	}
	_, err = handle.Result(t.Context())
	checkFailure(err)
	_, err = StartUpdate(t.Context(), run, ref, durableworkflow.Unit{}, options)
	checkFailure(err)
	var submission *UpdateRequestError
	if !errors.As(err, &submission) || submission.RequestID != requestID {
		t.Fatalf("failed retained receipt lost the submission key: %v", err)
	}
}

func TestUpdateResultRefusals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		capable   bool
		status    int
		reply     string
		want      string
		wantReads int32
	}{
		{name: "outcome unavailable", want: "update_outcome_reads_unavailable"},
		{name: "update not found", capable: true, status: http.StatusNotFound, reply: `{"reason":"update_not_found"}`,
			want: "update_not_found", wantReads: 1},
		{name: "other update", capable: true, status: http.StatusOK,
			reply: `{"workflow_id":"fixture.invoice","update_id":"update-other","run_id":"run-1","update_status":"accepted"}`,
			want:  "invalid_update_receipt", wantReads: 1},
		{name: "other failed update", capable: true, status: http.StatusUnprocessableEntity,
			reply: `{"workflow_id":"fixture.invoice","update_id":"update-other","run_id":"run-1","update_status":"failed","failure_id":"failure-1","failure_message":"fixture"}`,
			want:  "invalid_update_receipt", wantReads: 1},
		{name: "validation refusal", capable: true, status: http.StatusUnprocessableEntity, reply: `{"reason":"invalid_update_request"}`,
			want: "invalid_update_request", wantReads: 1},
		{name: "rejected update", capable: true, status: http.StatusUnprocessableEntity,
			reply: `{"workflow_id":"fixture.invoice","update_id":"update-1","run_id":"run-1","update_status":"rejected","reason":"update_validator_rejected","rejection_reason":"update_validator_rejected","message":null,"validation_errors":{}}`,
			want:  "update_validator_rejected", wantReads: 1},
		{name: "other rejected update", capable: true, status: http.StatusUnprocessableEntity,
			reply: `{"workflow_id":"fixture.invoice","update_id":"update-other","run_id":"run-1","update_status":"rejected","reason":"update_validator_rejected"}`,
			want:  "invalid_update_receipt", wantReads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				switch request.URL.Path {
				case "/api/cluster/info":
					if tc.capable {
						_, _ = io.WriteString(w, `{"capabilities":{"update_outcome_reads":true}}`)
					} else {
						_, _ = io.WriteString(w, `{"capabilities":{}}`)
					}
				case "/api/workflows/fixture.invoice/updates/update-1":
					reads.Add(1)
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.reply)
				default:
					t.Errorf("unexpected update request %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			sdk, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			handle := &UpdateHandle[string]{WorkflowID: "fixture.invoice", UpdateID: "update-1", client: sdk}
			_, err = handle.Result(t.Context())
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != tc.want || reads.Load() != tc.wantReads {
				t.Fatalf("outcome read returned %v after %d reads", err, reads.Load())
			}
		})
	}
}

func TestUpdateResultKeepsTheContextDeadline(t *testing.T) {
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/api/cluster/info" {
			_, _ = io.WriteString(w, `{"capabilities":{"update_outcome_reads":true}}`)
			return
		}
		reads.Add(1)
		<-request.Context().Done()
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	handle := &UpdateHandle[string]{WorkflowID: "fixture.invoice", UpdateID: "update-1", client: sdk}
	_, err = handle.Result(ctx)
	var refusal *Error
	if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &refusal) ||
		refusal.Code != "request_ended" || reads.Load() == 0 {
		t.Fatalf("deadline lost its cause or code: %v, reads=%d", err, reads.Load())
	}
}

func TestUpdateRejectionKeepsTheValidatorMessageAndUpdateID(t *testing.T) {
	const message = "deposit must be positive, got -3"
	for _, tc := range []struct {
		name, reply, reason, wantMessage string
		status                           int
		wantErrors                       map[string][]string
	}{
		{name: "validator", status: http.StatusUnprocessableEntity, reason: "update_validator_rejected", wantMessage: message,
			reply: `{"approved":false,"workflow_id":"fixture.invoice","run_id":"run-1","update_name":"approve","update_id":"update-9",
				"update_status":"rejected","outcome":"rejected_invalid_arguments","reason":"update_validator_rejected",
				"rejection_reason":"update_validator_rejected","message":"` + message + `","retryable":false,"accepted":false}`},
		{name: "unknown update", status: http.StatusNotFound, reason: "unknown_update",
			reply: `{"workflow_id":"fixture.invoice","run_id":"run-1","update_name":"approve","update_id":"update-9",
				"update_status":"rejected","outcome":"rejected_unknown_update","reason":"unknown_update",
				"rejection_reason":"unknown_update","validation_errors":[]}`},
		{name: "closed run", status: http.StatusConflict, reason: "run_not_active",
			reply: `{"workflow_id":"fixture.invoice","run_id":"run-1","update_name":"approve","update_id":"update-9",
				"update_status":"rejected","outcome":"rejected_not_active","reason":"run_not_active"}`},
		{name: "invalid arguments", status: http.StatusUnprocessableEntity, reason: "invalid_update_arguments",
			wantErrors: map[string][]string{"input": {"The input field is required."}},
			reply: `{"workflow_id":"fixture.invoice","run_id":"run-1","update_name":"approve","update_id":"update-9",
				"update_status":"rejected","reason":"invalid_update_arguments","rejection_reason":"invalid_update_arguments",
				"validation_errors":{"input":["The input field is required."]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method+" "+request.URL.Path != "POST /api/workflows/fixture.invoice/runs/run-1/update/approve" {
					t.Errorf("unexpected update request %s %s", request.Method, request.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.reply)
			}))
			defer server.Close()
			sdk, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
			_, err = StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, string]("approve"),
				durableworkflow.Unit{}, UpdateOptions{RequestID: "fixture-update-9"})
			var rejected *UpdateRejectedError
			if !errors.As(err, &rejected) || rejected.WorkflowID != "fixture.invoice" || rejected.RunID != "run-1" ||
				rejected.UpdateID != "update-9" || rejected.Reason != tc.reason || rejected.Message != tc.wantMessage ||
				!reflect.DeepEqual(rejected.ValidationErrors, tc.wantErrors) {
				t.Fatalf("rejection lost its receipt: %#v", rejected)
			}
			if strings.Contains(err.Error(), message) || err.Error() != "workflow update rejected: "+tc.reason {
				t.Fatalf("rejection error text = %q", err.Error())
			}
			var refusal *Error
			if !errors.As(err, &refusal) || refusal.Code != tc.reason || refusal.StatusCode != tc.status {
				t.Fatalf("rejection hid the Server refusal: %v", err)
			}
			var submission *UpdateRequestError
			if !errors.As(err, &submission) || submission.RequestID != "fixture-update-9" {
				t.Fatalf("rejection lost the request ID: %v", err)
			}
		})
	}
}

func TestUpdateRejectionForAnotherWorkflowIsInvalid(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = io.WriteString(w, `{"workflow_id":"fixture.other","run_id":"run-1","update_id":"update-9","update_status":"rejected","reason":"update_validator_rejected"}`)
	}))
	defer server.Close()
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	run := &Handle[string]{WorkflowID: "fixture.invoice", RunID: "run-1", client: sdk}
	_, err = StartUpdate(t.Context(), run, durableworkflow.Update[durableworkflow.Unit, string]("approve"),
		durableworkflow.Unit{}, UpdateOptions{})
	var rejected *UpdateRejectedError
	var refusal *Error
	if errors.As(err, &rejected) || !errors.As(err, &refusal) || refusal.Code != "invalid_update_receipt" {
		t.Fatalf("mismatched rejection returned %v", err)
	}
}
