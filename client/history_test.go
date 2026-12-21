package client

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHistoryReadsPagesAndFollowsTokens(t *testing.T) {
	var queries []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/workflows/order-42/runs/run-1/history" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		queries = append(queries, r.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("next_page_token") {
		case "":
			_, _ = w.Write([]byte(`{
				"workflow_id": "order-42",
				"run_id": "run-1",
				"events": [
					{
						"sequence": 1,
						"event_type": "StartAccepted",
						"timestamp": "2026-12-21T15:00:00Z",
						"principal": {"type": "token", "id": "ops-1", "label": "operator"},
						"payload": {"outcome": "started_new"}
					},
					{
						"sequence": 2,
						"event_type": "WorkflowStarted",
						"timestamp": "2026-12-21T15:00:01Z",
						"principal": null,
						"payload": {"workflow_type": "orders.process"}
					}
				],
				"next_page_token": "Mg=="
			}`))
		case "Mg==":
			_, _ = w.Write([]byte(`{
				"workflow_id": "order-42",
				"run_id": "run-1",
				"events": [
					{
						"sequence": 3,
						"event_type": "WorkflowCompleted",
						"timestamp": "2026-12-21T15:00:02Z",
						"principal": null,
						"payload": {"result": {"codec": "avro", "blob": ""}}
					}
				],
				"next_page_token": null
			}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	c, err := New(Config{Endpoint: server.URL, Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := SelectRun[string](c, "order-42", "run-1")
	if err != nil {
		t.Fatal(err)
	}

	page, err := handle.History(t.Context(), HistoryOptions{PageSize: 2, WaitNewEvent: true})
	if err != nil {
		t.Fatal(err)
	}
	if page.WorkflowID != "order-42" || page.RunID != "run-1" || !page.Complete || page.DetailsState != "" {
		t.Fatalf("unexpected page metadata: %+v", page)
	}
	if page.NextPageToken != "Mg==" || len(page.Events) != 2 {
		t.Fatalf("unexpected first page: %+v", page)
	}
	wantTime := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)
	if page.Events[0].Sequence != 1 || page.Events[0].EventType != "StartAccepted" || !page.Events[0].Timestamp.Equal(wantTime) {
		t.Fatalf("unexpected first event: %+v", page.Events[0])
	}
	if page.Events[0].Principal == nil || *page.Events[0].Principal != (HistoryPrincipal{Type: "token", ID: "ops-1", Label: "operator"}) {
		t.Fatalf("unexpected principal: %+v", page.Events[0].Principal)
	}
	if page.Events[1].Principal != nil {
		t.Fatalf("expected nil principal on second event, got %+v", page.Events[1].Principal)
	}
	if queries[0] != "page_size=2&wait_new_event=1" {
		t.Fatalf("unexpected first query %q", queries[0])
	}

	var seen []int64
	for event, err := range handle.HistoryEvents(t.Context(), HistoryOptions{PageSize: 2}) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, event.Sequence)
	}
	if len(seen) != 3 || seen[0] != 1 || seen[1] != 2 || seen[2] != 3 {
		t.Fatalf("unexpected sequences from HistoryEvents: %v", seen)
	}
}

func TestHistoryReportsPrunedDetails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"workflow_id": "order-99",
			"run_id": "run-old",
			"events": [],
			"next_page_token": null,
			"history_complete": false,
			"details_state": "pruned"
		}`))
	}))
	defer server.Close()

	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := SelectRun[string](c, "order-99", "run-old")
	if err != nil {
		t.Fatal(err)
	}
	page, err := handle.History(t.Context(), HistoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if page.Complete || page.DetailsState != "pruned" || len(page.Events) != 0 {
		t.Fatalf("expected pruned empty page, got %+v", page)
	}
}

func TestHistoryRefusesMalformedResponsesAndBadInputs(t *testing.T) {
	if _, err := (&Handle[string]{WorkflowID: "order-1"}).History(t.Context(), HistoryOptions{}); err == nil {
		t.Fatal("expected error for unconfigured handle")
	}
	for _, err := range (&Handle[string]{}).HistoryEvents(t.Context(), HistoryOptions{}) {
		if err == nil {
			t.Fatal("expected error from HistoryEvents on unconfigured handle")
		}
	}

	for name, body := range map[string]string{
		"wrong run":         `{"workflow_id":"order-1","run_id":"other","events":[],"next_page_token":null}`,
		"missing token":     `{"workflow_id":"order-1","run_id":"run-1","events":[]}`,
		"non-monotonic seq": `{"workflow_id":"order-1","run_id":"run-1","events":[{"sequence":2,"event_type":"A"},{"sequence":2,"event_type":"B"}],"next_page_token":null}`,
		"missing type":      `{"workflow_id":"order-1","run_id":"run-1","events":[{"sequence":1,"event_type":""}],"next_page_token":null}`,
		"bad timestamp":     `{"workflow_id":"order-1","run_id":"run-1","events":[{"sequence":1,"event_type":"A","timestamp":"not-a-date"}],"next_page_token":null}`,
		"oversized page":    `{"workflow_id":"order-1","run_id":"run-1","events":[{"sequence":1,"event_type":"A"},{"sequence":2,"event_type":"B"}],"next_page_token":null}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			c, err := New(Config{Endpoint: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			handle, err := SelectRun[string](c, "order-1", "run-1")
			if err != nil {
				t.Fatal(err)
			}
			_, err = handle.History(t.Context(), HistoryOptions{PageSize: 1})
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != "invalid_history_page" {
				t.Fatalf("expected invalid_history_page, got %v", err)
			}
		})
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"workflow_id":"order-1","run_id":"run-1","events":[{"sequence":1,"event_type":"A"}],"next_page_token":"loop"}`))
	}))
	defer server.Close()
	c, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := SelectRun[string](c, "order-1", "run-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle.History(t.Context(), HistoryOptions{PageSize: 1001}); err == nil {
		t.Fatal("expected error for PageSize > 1000")
	}
	var loopErr error
	for _, err := range handle.HistoryEvents(t.Context(), HistoryOptions{}) {
		if err != nil {
			loopErr = err
			break
		}
	}
	var failure *Error
	if !errors.As(loopErr, &failure) || failure.Code != "repeated_page_token" {
		t.Fatalf("expected repeated_page_token, got %v", loopErr)
	}
}
