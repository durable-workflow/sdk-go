package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"testing"

	"go.durable-workflow.com/sdk/client"
)

func TestSelectWorkflowResolvesTheCurrentRun(t *testing.T) {
	t.Parallel()

	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/runtime/api/workflows/order:42":
			if r.Header.Get("X-Namespace") != "billing" || r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
				t.Errorf("describe headers = namespace %q, version %q", r.Header.Get("X-Namespace"), r.Header.Get("X-Durable-Workflow-Control-Plane-Version"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"workflow_id": "order:42", "run_id": "run/2", "status": "waiting"})
		case r.Method == http.MethodGet && r.URL.EscapedPath() == "/runtime/api/workflows/order:42/runs/run%2F2":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workflow_id": "order:42", "run_id": "run/2", "workflow_type": "orders.approval",
				"task_queue": "orders", "status": "completed", "closed_reason": "completed",
				"is_terminal": true, "is_current_run": true,
			})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL + "/runtime", Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.SelectWorkflow[any](context.Background(), sdk, "order:42")
	if err != nil {
		t.Fatal(err)
	}
	if handle.WorkflowID != "order:42" || handle.RunID != "run/2" {
		t.Fatalf("handle = %s/%s, want order:42/run/2", handle.WorkflowID, handle.RunID)
	}
	description, err := handle.Describe(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := client.Description{
		WorkflowID: "order:42", RunID: "run/2", WorkflowType: "orders.approval", TaskQueue: "orders",
		Status: "completed", ClosedReason: "completed", Closed: true, CurrentRun: true,
	}
	if description != want {
		t.Fatalf("description = %+v, want %+v", description, want)
	}
}

func TestSelectWorkflowReportsAnUnknownWorkflow(t *testing.T) {
	t.Parallel()

	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{"reason": "instance_not_found", "message": "Workflow not found."})
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.SelectWorkflow[any](context.Background(), sdk, "order-missing")
	var refusal *client.Error
	if !errors.As(err, &refusal) || refusal.Code != "instance_not_found" || refusal.StatusCode != http.StatusNotFound {
		t.Fatalf("select unknown workflow = %v, want instance_not_found 404", err)
	}
}

func TestSelectWorkflowRefusesAMismatchedOrInvalidIdentity(t *testing.T) {
	t.Parallel()

	server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"workflow_id": "someone-else", "run_id": "run-1"})
	}))
	defer server.Close()

	sdk, err := client.New(client.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"order-42", "", "order/42"} {
		_, err := client.SelectWorkflow[any](context.Background(), sdk, id)
		var refusal *client.Error
		if !errors.As(err, &refusal) || refusal.Code != "invalid_execution_identity" {
			t.Errorf("select workflow %q = %v, want invalid execution identity", id, err)
		}
	}
	for _, unconfigured := range []*client.Client{nil, {}} {
		if _, err := client.SelectWorkflow[any](context.Background(), unconfigured, "order-42"); err == nil {
			t.Error("select workflow accepted an unconfigured client")
		}
	}
	var empty *client.Handle[any]
	if _, err := empty.Describe(context.Background()); err == nil {
		t.Error("describe accepted a nil handle")
	}
}

func TestDescribeReturnsTheMemoAndSearchAttributes(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		memo, attributes string
		wantMemo         map[string]any
		wantAttributes   map[string]any
	}{
		"set": {
			`{"customer":"acme","lines":["a","b"]}`, `{"Region":"eu","OrderCount":3}`,
			map[string]any{"customer": "acme", "lines": []any{"a", "b"}}, map[string]any{"Region": "eu", "OrderCount": float64(3)},
		},
		"empty lists":   {`[]`, `[]`, nil, nil},
		"empty objects": {`{}`, `{}`, nil, nil},
		"absent":        {`null`, `null`, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			server := client.ServerWithoutStorage(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"workflow_id":"order-1","run_id":"run-1","status":"running","memo":` + test.memo +
					`,"search_attributes":` + test.attributes + `}`))
			}))
			defer server.Close()
			sdk, err := client.New(client.Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			handle, err := client.SelectRun[any](sdk, "order-1", "run-1")
			if err != nil {
				t.Fatal(err)
			}
			description, err := handle.Describe(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if memo, attributes := description.Memo(), description.SearchAttributes(); !reflect.DeepEqual(memo, test.wantMemo) ||
				!reflect.DeepEqual(attributes, test.wantAttributes) {
				t.Fatalf("memo = %#v, search attributes = %#v", memo, attributes)
			}
			again, err := handle.Describe(context.Background())
			if err != nil || again != description {
				t.Fatalf("a second description differs: %+v, %v", again, err)
			}
			if memo := description.Memo(); memo != nil {
				memo["customer"] = "changed"
				if description.Memo()["customer"] != "acme" {
					t.Fatal("Memo returned shared state")
				}
			}
		})
	}
}
