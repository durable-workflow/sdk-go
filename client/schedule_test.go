package client_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/client"
)

type scheduleRequest struct {
	method, path, query string
	body                map[string]any
}

// scheduleServer records each request and answers from replies, keyed by
// "METHOD path".
func scheduleServer(t *testing.T, replies map[string]string) (*client.Client, func() []scheduleRequest) {
	t.Helper()
	var mu sync.Mutex
	var seen []scheduleRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("%s %s lost the control-plane version", r.Method, r.URL.Path)
		}
		request := scheduleRequest{method: r.Method, path: r.URL.EscapedPath(), query: r.URL.RawQuery}
		if raw, _ := io.ReadAll(r.Body); len(raw) > 0 {
			if err := json.Unmarshal(raw, &request.body); err != nil {
				t.Errorf("%s %s body %s: %v", r.Method, r.URL.Path, raw, err)
			}
		}
		mu.Lock()
		seen = append(seen, request)
		mu.Unlock()
		reply, ok := replies[r.Method+" "+r.URL.EscapedPath()]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"reason":"schedule_not_found"}`)
			return
		}
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(server.Close)
	sdk, err := client.New(client.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return sdk, func() []scheduleRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]scheduleRequest(nil), seen...)
	}
}

func TestCreateScheduleSendsTheSpecActionAndPolicies(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"POST /api/schedules": `{"schedule_id":"nightly-invoices","outcome":"created"}`,
	})
	action, err := client.ScheduleWorkflow(durableworkflow.Workflow[invoiceInput, invoiceResult]("billing.invoice"), "billing-worker", invoiceInput{OrderID: "42"})
	if err != nil {
		t.Fatal(err)
	}
	action.ExecutionTimeout = time.Hour
	handle, err := sdk.CreateSchedule(t.Context(), client.ScheduleOptions{
		ID: "nightly-invoices",
		Spec: client.ScheduleSpec{
			CronExpressions: []string{"0 3 * * *"},
			Intervals:       []client.ScheduleInterval{{Every: 12 * time.Hour, Offset: 30 * time.Minute}},
			Timezone:        "Europe/Budapest",
		},
		Action:        action,
		OverlapPolicy: client.ScheduleOverlapBufferOne,
		Jitter:        30 * time.Second,
		MaxRuns:       10,
		Memo:          map[string]any{"team": "billing"},
		Paused:        true,
		Note:          "created by the nightly job",
	})
	if err != nil || handle.ID != "nightly-invoices" {
		t.Fatalf("create = %+v, %v", handle, err)
	}
	sent := requests()
	if len(sent) != 1 {
		t.Fatalf("requests = %+v", sent)
	}
	body := sent[0].body
	wantSpec := map[string]any{
		"cron_expressions": []any{"0 3 * * *"},
		"intervals":        []any{map[string]any{"every": "PT43200S", "offset": "PT1800S"}},
		"timezone":         "Europe/Budapest",
	}
	if got, _ := json.Marshal(body["spec"]); string(got) != mustJSON(t, wantSpec) {
		t.Errorf("spec = %s", got)
	}
	for field, want := range map[string]any{
		"schedule_id": "nightly-invoices", "overlap_policy": "buffer_one", "jitter_seconds": 30.0,
		"max_runs": 10.0, "paused": true, "note": "created by the nightly job",
	} {
		if body[field] != want {
			t.Errorf("%s = %#v, want %#v", field, body[field], want)
		}
	}
	if memo, _ := body["memo"].(map[string]any); memo["team"] != "billing" {
		t.Errorf("memo = %#v", body["memo"])
	}
	wire, _ := body["action"].(map[string]any)
	if wire["workflow_type"] != "billing.invoice" || wire["task_queue"] != "billing-worker" ||
		wire["execution_timeout_seconds"] != 3600.0 || wire["run_timeout_seconds"] != nil {
		t.Errorf("action = %#v", wire)
	}
	input, _ := wire["input"].(map[string]any)
	blob, _ := input["blob"].(string)
	value, err := avro.DecodeBlob(blob)
	want := avro.Array(avro.Map(map[string]avro.Value{"order_id": avro.String("42")}))
	if input["codec"] != "avro" || err != nil || !value.Equal(want) {
		t.Errorf("action input = %#v, %v", input, err)
	}
}

func TestCreateScheduleLetsTheServerNameItAndSendsAnEmptyInput(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"POST /api/schedules": `{"schedule_id":"01JSERVERNAMED","outcome":"created"}`,
	})
	handle, err := sdk.CreateSchedule(t.Context(), client.ScheduleOptions{
		Spec:   client.ScheduleSpec{Intervals: []client.ScheduleInterval{{Every: time.Minute}}},
		Action: client.ScheduleAction{WorkflowType: "reports.daily"},
	})
	if err != nil || handle.ID != "01JSERVERNAMED" {
		t.Fatalf("create = %+v, %v", handle, err)
	}
	body := requests()[0].body
	for _, field := range []string{"schedule_id", "overlap_policy", "jitter_seconds", "max_runs", "paused", "note", "memo"} {
		if _, ok := body[field]; ok {
			t.Errorf("%s sent for a zero option: %#v", field, body[field])
		}
	}
	wire, _ := body["action"].(map[string]any)
	input, _ := wire["input"].(map[string]any)
	value, err := avro.DecodeBlob(input["blob"].(string))
	if _, queued := wire["task_queue"]; queued || err != nil || !value.Equal(avro.Array()) {
		t.Errorf("action = %#v, input %#v, %v", wire, value, err)
	}
	if got, _ := json.Marshal(body["spec"]); string(got) != `{"intervals":[{"every":"PT60S"}]}` {
		t.Errorf("spec = %s", got)
	}
}

func TestCreateScheduleRefusesInvalidOptionsWithoutARequest(t *testing.T) {
	sdk, requests := scheduleServer(t, nil)
	every := client.ScheduleSpec{Intervals: []client.ScheduleInterval{{Every: time.Minute}}}
	named := client.ScheduleAction{WorkflowType: "reports.daily"}
	for name, options := range map[string]client.ScheduleOptions{
		"no rules":          {Action: named},
		"no workflow type":  {Spec: every},
		"padded id":         {ID: " nightly", Spec: every, Action: named},
		"long id":           {ID: strings.Repeat("x", 129), Spec: every, Action: named},
		"sub-second every":  {Spec: client.ScheduleSpec{Intervals: []client.ScheduleInterval{{Every: 1500 * time.Millisecond}}}, Action: named},
		"negative offset":   {Spec: client.ScheduleSpec{Intervals: []client.ScheduleInterval{{Every: time.Minute, Offset: -time.Second}}}, Action: named},
		"blank cron":        {Spec: client.ScheduleSpec{CronExpressions: []string{" "}}, Action: named},
		"jitter over hour":  {Spec: every, Action: named, Jitter: 61 * time.Minute},
		"negative max runs": {Spec: every, Action: named, MaxRuns: -1},
		"long note":         {Spec: every, Action: named, Note: strings.Repeat("n", 1001)},
		"partial timeout":   {Spec: every, Action: client.ScheduleAction{WorkflowType: "reports.daily", RunTimeout: 1500 * time.Millisecond}},
	} {
		if _, err := sdk.CreateSchedule(t.Context(), options); err == nil {
			t.Errorf("%s: created", name)
		}
	}
	if _, err := client.ScheduleWorkflow(durableworkflow.Workflow[string, string]("scalar"), "q", "x"); err == nil {
		t.Error("ScheduleWorkflow accepted a non-struct input")
	}
	if sent := requests(); len(sent) != 0 {
		t.Fatalf("requests = %+v", sent)
	}
}

func TestCreateScheduleRefusesAnotherScheduleID(t *testing.T) {
	sdk, _ := scheduleServer(t, map[string]string{"POST /api/schedules": `{"schedule_id":"other"}`})
	_, err := sdk.CreateSchedule(t.Context(), client.ScheduleOptions{
		ID: "nightly", Spec: client.ScheduleSpec{CronExpressions: []string{"0 3 * * *"}},
		Action: client.ScheduleAction{WorkflowType: "reports.daily"},
	})
	var failure *client.Error
	if !errors.As(err, &failure) || failure.Code != "invalid_schedule_identity" {
		t.Fatalf("create error = %v", err)
	}
}

func TestDescribeScheduleReadsTheServerView(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"GET /api/schedules/billing%2Fnightly": `{"schedule_id":"billing/nightly","status":"paused",
			"spec":{"cron_expressions":["0 3 * * *"],"intervals":[{"every":"P1DT2H","offset":"PT30M"},{"every":"P1Y2M1W"}],"timezone":"UTC"},
			"action":{"workflow_type":"billing.invoice","task_queue":"billing-worker","execution_timeout_seconds":3600,"input":{"codec":"avro","blob":"AA"}},
			"overlap_policy":"skip","note":"paused for the audit","jitter_seconds":5,"max_runs":10,"remaining_actions":7,
			"fires_count":3,"failures_count":1,"next_fire_at":null,"last_fired_at":"2026-12-16T03:00:00.123456Z",
			"paused_at":"2026-12-16T04:00:00Z","created_at":"2026-12-01T00:00:00Z","updated_at":"2026-12-16T04:00:00Z",
			"latest_workflow_instance_id":"billing/nightly:3","memo":{"team":"billing"},"search_attributes":{"Region":"eu"},"info":{}}`,
	})
	handle, err := sdk.Schedule("billing/nightly")
	if err != nil {
		t.Fatal(err)
	}
	got, err := handle.Describe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	day := 24 * time.Hour
	want := client.ScheduleDescription{
		ID: "billing/nightly", Status: client.ScheduleStatusPaused, OverlapPolicy: client.ScheduleOverlapSkip,
		Spec: client.ScheduleSpec{CronExpressions: []string{"0 3 * * *"}, Timezone: "UTC", Intervals: []client.ScheduleInterval{
			{Every: 26 * time.Hour, Offset: 30 * time.Minute}, {Every: 365*day + 60*day + 7*day},
		}},
		Action: client.ScheduleActionDescription{WorkflowType: "billing.invoice", TaskQueue: "billing-worker", ExecutionTimeout: time.Hour},
		Note:   "paused for the audit", Jitter: 5 * time.Second, MaxRuns: 10, RemainingActions: 7, FiresCount: 3, FailuresCount: 1,
		LastFiredAt:      time.Date(2026, 12, 16, 3, 0, 0, 123456000, time.UTC),
		PausedAt:         time.Date(2026, 12, 16, 4, 0, 0, 0, time.UTC),
		CreatedAt:        time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		UpdatedAt:        time.Date(2026, 12, 16, 4, 0, 0, 0, time.UTC),
		LatestWorkflowID: "billing/nightly:3",
		Memo:             map[string]any{"team": "billing"},
		SearchAttributes: map[string]any{"Region": "eu"},
	}
	if mustJSON(t, got) != mustJSON(t, want) {
		t.Errorf("describe =\n%s\nwant\n%s", mustJSON(t, got), mustJSON(t, want))
	}
	if sent := requests(); len(sent) != 1 || sent[0].method != http.MethodGet {
		t.Errorf("requests = %+v", sent)
	}
}

func TestDescribeScheduleReportsAMissingSchedule(t *testing.T) {
	sdk, _ := scheduleServer(t, nil)
	handle, _ := sdk.Schedule("gone")
	var failure *client.Error
	if _, err := handle.Describe(t.Context()); !errors.As(err, &failure) || failure.StatusCode != http.StatusNotFound || failure.Code != "schedule_not_found" {
		t.Fatalf("describe error = %v", err)
	}
}

func TestListSchedulesSendsFiltersAndReadsThePage(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"GET /api/schedules": `{"schedules":[{"schedule_id":"a","status":"active","fires_count":2},{"schedule_id":"b","status":"paused"}],"next_page_token":"tok-2"}`,
	})
	page, err := sdk.ListSchedules(t.Context(), client.ScheduleListOptions{
		Status: client.ScheduleStatusActive, WorkflowType: "billing.invoice", Query: `ScheduleId = "a"`, PageSize: 2, NextPageToken: "tok-1",
	})
	if err != nil || len(page.Schedules) != 2 || page.Schedules[0].ID != "a" || page.Schedules[0].FiresCount != 2 ||
		page.Schedules[1].Status != client.ScheduleStatusPaused || page.NextPageToken != "tok-2" {
		t.Fatalf("list = %+v, %v", page, err)
	}
	if query := requests()[0].query; query != "next_page_token=tok-1&page_size=2&query=ScheduleId+%3D+%22a%22&status=active&workflow_type=billing.invoice" {
		t.Errorf("query = %s", query)
	}
	if _, err := sdk.ListSchedules(t.Context(), client.ScheduleListOptions{PageSize: 201}); err == nil {
		t.Error("listed with page size 201")
	}
}

func TestListSchedulesEndsOnANullToken(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{"GET /api/schedules": `{"schedules":[],"next_page_token":null}`})
	page, err := sdk.ListSchedules(t.Context(), client.ScheduleListOptions{})
	if err != nil || len(page.Schedules) != 0 || page.NextPageToken != "" || requests()[0].query != "" {
		t.Fatalf("list = %+v, %v, %+v", page, err, requests())
	}
}

func TestScheduleUpdateSendsOnlySetFieldsIncludingZeroValues(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{"PUT /api/schedules/nightly": `{"schedule_id":"nightly","outcome":"updated"}`})
	handle, _ := sdk.Schedule("nightly")
	jitter, note, overlap := time.Duration(0), "", client.ScheduleOverlapAllowAll
	if err := handle.Update(t.Context(), client.ScheduleUpdate{
		Spec: &client.ScheduleSpec{CronExpressions: []string{"*/5 * * * *"}}, Jitter: &jitter, Note: &note, OverlapPolicy: &overlap,
	}); err != nil {
		t.Fatal(err)
	}
	if got := mustJSON(t, requests()[0].body); got != `{"jitter_seconds":0,"note":"","overlap_policy":"allow_all","spec":{"cron_expressions":["*/5 * * * *"]}}` {
		t.Errorf("update body = %s", got)
	}
	zero := 0
	if err := handle.Update(t.Context(), client.ScheduleUpdate{MaxRuns: &zero}); err == nil {
		t.Error("updated max runs to zero")
	}
}

func TestScheduleUpdateEncodesANewAction(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{"PUT /api/schedules/nightly": `{"schedule_id":"nightly","outcome":"updated"}`})
	handle, _ := sdk.Schedule("nightly")
	action := client.ScheduleNamedWorkflow("reports.daily", "reports", "eu", 3)
	if err := handle.Update(t.Context(), client.ScheduleUpdate{Action: &action}); err != nil {
		t.Fatal(err)
	}
	wire, _ := requests()[0].body["action"].(map[string]any)
	input, _ := wire["input"].(map[string]any)
	value, err := avro.DecodeBlob(input["blob"].(string))
	if wire["workflow_type"] != "reports.daily" || err != nil || !value.Equal(avro.Array(avro.String("eu"), avro.Long(3))) {
		t.Errorf("action = %#v, input %#v, %v", wire, value, err)
	}
}

func TestScheduleControlsSendTheirRequests(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"POST /api/schedules/nightly/pause":    `{"schedule_id":"nightly","outcome":"paused"}`,
		"POST /api/schedules/nightly/resume":   `{"schedule_id":"nightly","outcome":"resumed"}`,
		"POST /api/schedules/nightly/trigger":  `{"schedule_id":"nightly","outcome":"triggered","workflow_id":"nightly:4","run_id":"run-4"}`,
		"POST /api/schedules/nightly/backfill": `{"schedule_id":"nightly","outcome":"backfill_started","fires_attempted":3,"results":[]}`,
		"DELETE /api/schedules/nightly":        `{"schedule_id":"nightly","outcome":"deleted"}`,
	})
	handle, _ := sdk.Schedule("nightly")
	ctx := t.Context()
	if err := handle.Pause(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
	if err := handle.Resume(ctx, ""); err != nil {
		t.Fatal(err)
	}
	triggered, err := handle.Trigger(ctx, client.ScheduleOverlapAllowAll)
	if err != nil || triggered != (client.ScheduleTriggerResult{Outcome: "triggered", WorkflowID: "nightly:4", RunID: "run-4"}) {
		t.Fatalf("trigger = %+v, %v", triggered, err)
	}
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.FixedZone("CET", 3600))
	backfilled, err := handle.Backfill(ctx, start, start.Add(72*time.Hour), "")
	if err != nil || backfilled != (client.ScheduleBackfillResult{Outcome: "backfill_started", FiresAttempted: 3}) {
		t.Fatalf("backfill = %+v, %v", backfilled, err)
	}
	if _, err := handle.Backfill(ctx, start, start, ""); err == nil {
		t.Error("backfilled an empty range")
	}
	if err := handle.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, request := range requests() {
		got = append(got, request.method+" "+request.path+" "+mustJSON(t, request.body))
	}
	want := []string{
		`POST /api/schedules/nightly/pause {"note":"audit"}`,
		`POST /api/schedules/nightly/resume {}`,
		`POST /api/schedules/nightly/trigger {"overlap_policy":"allow_all"}`,
		`POST /api/schedules/nightly/backfill {"end_time":"2026-12-16T23:00:00Z","start_time":"2026-12-13T23:00:00Z"}`,
		`DELETE /api/schedules/nightly null`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("requests =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestScheduleHistoryPages(t *testing.T) {
	sdk, requests := scheduleServer(t, map[string]string{
		"GET /api/schedules/nightly/history": `{"schedule_id":"nightly","namespace":"default","has_more":true,"next_cursor":7,
			"events":[{"id":"e7","sequence":7,"event_type":"ScheduleTriggered","recorded_at":"2026-12-16T03:00:00Z",
			"workflow_instance_id":"nightly:4","workflow_run_id":"run-4","payload":{"outcome":"triggered"}}]}`,
	})
	handle, _ := sdk.Schedule("nightly")
	page, err := handle.History(t.Context(), client.ScheduleHistoryOptions{Limit: 1, AfterSequence: 6})
	if err != nil || !page.HasMore || page.NextCursor != 7 || len(page.Events) != 1 {
		t.Fatalf("history = %+v, %v", page, err)
	}
	event := page.Events[0]
	if event.Sequence != 7 || event.EventType != "ScheduleTriggered" || event.WorkflowRunID != "run-4" ||
		!event.RecordedAt.Equal(time.Date(2026, 12, 16, 3, 0, 0, 0, time.UTC)) || event.Payload["outcome"] != "triggered" {
		t.Errorf("event = %+v", event)
	}
	if query := requests()[0].query; query != "after_sequence=6&limit=1" {
		t.Errorf("query = %s", query)
	}
	if _, err := handle.History(t.Context(), client.ScheduleHistoryOptions{Limit: 501}); err == nil {
		t.Error("read history with limit 501")
	}
}

func TestScheduleHandleNeedsAConfiguredClientAndID(t *testing.T) {
	var unconfigured *client.Client
	if _, err := unconfigured.Schedule("nightly"); err == nil {
		t.Error("bound a schedule to a nil client")
	}
	sdk, _ := scheduleServer(t, nil)
	if _, err := sdk.Schedule(""); err == nil {
		t.Error("bound an empty schedule ID")
	}
	var handle *client.ScheduleHandle
	if err := handle.Delete(t.Context()); err == nil {
		t.Error("deleted through a nil handle")
	}
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
