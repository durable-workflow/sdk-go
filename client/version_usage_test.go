package client

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

const versionUsagePage = `{"schema_version":1,"namespace":"default","workflow_type":"orders.flow","change_id":"pricing",` +
	`"min_version":2,"state":null,"consistency":"live","through_run_id":"run-c",` +
	`"counts":{"total":3,"legacy":1,"current":1,"unknown":1},"runs":[` +
	`{"instance_id":"order-1","run_id":"run-a","status":"waiting","state":"legacy","recorded_version":1,"unknown_reason":null},` +
	`{"instance_id":"order-2","run_id":"run-b","status":"running","state":"current","recorded_version":2,"unknown_reason":null}],` +
	`"limit":2,"returned_count":2,"has_more":true,"next_cursor":"cursor-1"}`

func versionUsageServer(t *testing.T, capability, page string, check func(*http.Request)) (*Client, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if request.URL.Path == "/api/cluster/info" {
			_, _ = io.WriteString(w, `{"capabilities":{"workflow_version_usage":`+capability+`}}`)
			return
		}
		reads.Add(1)
		if check != nil {
			check(request)
		}
		_, _ = io.WriteString(w, page)
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return sdk, &reads
}

func TestWorkflowVersionUsageReadsAPage(t *testing.T) {
	sdk, _ := versionUsageServer(t, "true", versionUsagePage, func(request *http.Request) {
		query := request.URL.Query()
		if request.Method != http.MethodGet || request.URL.Path != "/api/workflow-version-usage" ||
			query.Get("workflow_type") != "orders.flow" || query.Get("change_id") != "pricing" ||
			query.Get("min_version") != "2" || query.Get("limit") != "2" || query.Has("state") || query.Has("cursor") {
			t.Errorf("version usage request = %s %s", request.Method, request.URL)
		}
	})
	page, err := sdk.WorkflowVersionUsage(t.Context(), VersionUsageOptions{
		WorkflowType: "orders.flow", ChangeID: "pricing", MinVersion: 2, PageSize: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if page.Namespace != "default" || page.ThroughRunID != "run-c" || page.NextPageToken != "cursor-1" ||
		page.Counts != (VersionUsageCounts{Total: 3, Legacy: 1, Current: 1, Unknown: 1}) || len(page.Runs) != 2 {
		t.Fatalf("page = %+v", page)
	}
	legacy, current := page.Runs[0], page.Runs[1]
	if legacy.WorkflowID != "order-1" || legacy.State != VersionUsageLegacy || *legacy.RecordedVersion != 1 ||
		current.RunID != "run-b" || current.State != VersionUsageCurrent || *current.RecordedVersion != 2 || current.Status != "running" {
		t.Fatalf("runs = %+v %+v", legacy, current)
	}
}

func TestWorkflowVersionUsageContinuesAFilteredReport(t *testing.T) {
	last := `{"schema_version":1,"namespace":"default","workflow_type":"orders.flow","change_id":"pricing",` +
		`"min_version":2,"state":"unknown","consistency":"live","through_run_id":"run-c",` +
		`"counts":{"total":3,"legacy":1,"current":1,"unknown":1},"runs":[` +
		`{"instance_id":"order-3","run_id":"run-c","status":"pending","state":"unknown","recorded_version":null,"unknown_reason":"marker_absent"}],` +
		`"limit":50,"returned_count":1,"has_more":false,"next_cursor":null}`
	sdk, _ := versionUsageServer(t, "true", last, func(request *http.Request) {
		query := request.URL.Query()
		if query.Get("state") != "unknown" || query.Get("cursor") != "cursor-1" || query.Get("limit") != "50" {
			t.Errorf("version usage request = %s", request.URL)
		}
	})
	page, err := sdk.WorkflowVersionUsage(t.Context(), VersionUsageOptions{
		WorkflowType: "orders.flow", ChangeID: "pricing", MinVersion: 2, State: VersionUsageUnknown, NextPageToken: "cursor-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if page.NextPageToken != "" || len(page.Runs) != 1 || page.Runs[0].RecordedVersion != nil ||
		page.Runs[0].UnknownReason != "marker_absent" {
		t.Fatalf("page = %+v", page)
	}
}

func TestWorkflowVersionUsageNeedsTheCapability(t *testing.T) {
	for _, capability := range []string{"false", "null", `"true"`, "1"} {
		sdk, reads := versionUsageServer(t, capability, versionUsagePage, nil)
		_, err := sdk.WorkflowVersionUsage(t.Context(), VersionUsageOptions{WorkflowType: "orders.flow", ChangeID: "pricing"})
		var failure *Error
		if !errors.As(err, &failure) || failure.Code != "workflow_version_usage_unavailable" || reads.Load() != 0 {
			t.Fatalf("capability %s: %v after %d reads", capability, err, reads.Load())
		}
	}
}

func TestWorkflowVersionUsageRefusesAnInconsistentPage(t *testing.T) {
	for name, edit := range map[string][2]string{
		"another namespace":       {`"namespace":"default"`, `"namespace":"other"`},
		"another type":            {`"workflow_type":"orders.flow"`, `"workflow_type":"orders.other"`},
		"another minimum":         {`"min_version":2`, `"min_version":3`},
		"another filter":          {`"state":null`, `"state":"legacy"`},
		"another schema":          {`"schema_version":1`, `"schema_version":2`},
		"not live":                {`"consistency":"live"`, `"consistency":"snapshot"`},
		"counts do not add up":    {`"total":3`, `"total":4`},
		"returned count":          {`"returned_count":2`, `"returned_count":1`},
		"more without a cursor":   {`"next_cursor":"cursor-1"`, `"next_cursor":null`},
		"legacy at the minimum":   {`"recorded_version":1`, `"recorded_version":2`},
		"current below":           {`"state":"current","recorded_version":2`, `"state":"current","recorded_version":1`},
		"unordered runs":          {`"run_id":"run-a"`, `"run_id":"run-z"`},
		"beyond the upper bound":  {`"run_id":"run-b"`, `"run_id":"run-d"`},
		"closed run":              {`"status":"running"`, `"status":"completed"`},
		"more runs than counted":  {`"current":1,"unknown":1`, `"current":0,"unknown":2`},
		"known with a reason":     {`"recorded_version":1,"unknown_reason":null`, `"recorded_version":1,"unknown_reason":"marker_absent"`},
		"different page size":     {`"limit":2`, `"limit":3`},
		"no upper bound for runs": {`"through_run_id":"run-c"`, `"through_run_id":null`},
	} {
		t.Run(name, func(t *testing.T) {
			changed := strings.Replace(versionUsagePage, edit[0], edit[1], 1)
			if changed == versionUsagePage {
				t.Fatalf("edit %q did not apply", edit[0])
			}
			sdk, _ := versionUsageServer(t, "true", changed, nil)
			_, err := sdk.WorkflowVersionUsage(t.Context(), VersionUsageOptions{
				WorkflowType: "orders.flow", ChangeID: "pricing", MinVersion: 2, PageSize: 2,
			})
			var failure *Error
			if !errors.As(err, &failure) || failure.Code != "invalid_version_usage" {
				t.Fatalf("version usage error = %v", err)
			}
		})
	}
}

func TestWorkflowVersionUsageChecksOptionsBeforeSending(t *testing.T) {
	sdk, reads := versionUsageServer(t, "true", versionUsagePage, nil)
	for name, options := range map[string]VersionUsageOptions{
		"no type":        {ChangeID: "pricing"},
		"blank change":   {WorkflowType: "orders.flow", ChangeID: "  "},
		"long type":      {WorkflowType: strings.Repeat("t", 256), ChangeID: "pricing"},
		"long change":    {WorkflowType: "orders.flow", ChangeID: strings.Repeat("c", 1025)},
		"large minimum":  {WorkflowType: "orders.flow", ChangeID: "pricing", MinVersion: 1 << 31},
		"unknown state":  {WorkflowType: "orders.flow", ChangeID: "pricing", State: "retired"},
		"large page":     {WorkflowType: "orders.flow", ChangeID: "pricing", PageSize: 201},
		"negative page":  {WorkflowType: "orders.flow", ChangeID: "pricing", PageSize: -1},
		"non-UTF-8 type": {WorkflowType: "\xff", ChangeID: "pricing"},
	} {
		if _, err := sdk.WorkflowVersionUsage(t.Context(), options); err == nil {
			t.Fatalf("%s: version usage accepted %+v", name, options)
		}
	}
	if reads.Load() != 0 {
		t.Fatal("version usage sent a request with invalid options")
	}
}
