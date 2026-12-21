package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

const describedNamespace = `{"name":"billing","description":"Invoices","retention_mode":"bounded","retention_days":14,"status":"active",` +
	`"external_payload_storage":{"driver":"local","enabled":true,"threshold_bytes":4096,"config":{"uri":"file:///srv/payloads"}},` +
	`"default_activity_start_to_close_timeout_seconds":600,"max_workflow_execution_timeout_seconds":7200,"max_workflow_run_timeout_seconds":3600,` +
	`"created_at":"2026-12-21T10:00:00+00:00","updated_at":"2026-12-21T11:00:00+00:00"}`

func billingNamespace() NamespaceDescription {
	return NamespaceDescription{
		Name: "billing", Description: "Invoices", Status: "active", RetentionMode: NamespaceRetentionBounded, RetentionDays: 14,
		DefaultActivityStartToCloseTimeout: 10 * time.Minute, MaxWorkflowExecutionTimeout: 2 * time.Hour, MaxWorkflowRunTimeout: time.Hour,
		ExternalPayloadStorage: &NamespaceExternalStorage{
			Driver: "local", Enabled: true, ThresholdBytes: 4096, Config: map[string]any{"uri": "file:///srv/payloads"},
		},
		CreatedAt: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC), UpdatedAt: time.Date(2026, 12, 21, 11, 0, 0, 0, time.UTC),
	}
}

func sameNamespace(got, want NamespaceDescription) bool {
	if !got.CreatedAt.Equal(want.CreatedAt) || !got.UpdatedAt.Equal(want.UpdatedAt) {
		return false
	}
	got.CreatedAt, got.UpdatedAt = want.CreatedAt, want.UpdatedAt
	return reflect.DeepEqual(got, want)
}

type namespaceRequest struct{ method, path, body string }

// namespaceServer answers every request with status and response, and records
// the requests it gets.
func namespaceServer(t *testing.T, status int, response string) (*Client, *[]namespaceRequest) {
	t.Helper()
	requests := &[]namespaceRequest{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if request.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" {
			t.Errorf("%s %s lost the control-plane version", request.Method, request.URL.Path)
		}
		*requests = append(*requests, namespaceRequest{request.Method, request.URL.EscapedPath(), string(body)})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(server.Close)
	sdk, err := New(Config{Endpoint: server.URL, Token: "admin"})
	if err != nil {
		t.Fatal(err)
	}
	return sdk, requests
}

func TestNamespaceReads(t *testing.T) {
	sdk, requests := namespaceServer(t, http.StatusOK, `{"namespaces":[`+describedNamespace+
		`,{"name":"audit","description":null,"retention_mode":"forever","retention_days":null,"status":"active",`+
		`"external_payload_storage":null,"default_activity_start_to_close_timeout_seconds":9223372036854775807,"created_at":null,"updated_at":null}]}`)
	namespaces, err := sdk.ListNamespaces(t.Context())
	if err != nil || len(namespaces) != 2 || !sameNamespace(namespaces[0], billingNamespace()) {
		t.Fatalf("namespaces = %+v, %v", namespaces, err)
	}
	if want := (NamespaceDescription{
		Name: "audit", Status: "active", RetentionMode: NamespaceRetentionForever,
		DefaultActivityStartToCloseTimeout: 1<<63 - 1,
	}); !sameNamespace(namespaces[1], want) {
		t.Fatalf("namespace without optional settings = %+v", namespaces[1])
	}

	sdk, described := namespaceServer(t, http.StatusOK, describedNamespace)
	// The Server folds names to lower case.
	namespace, err := sdk.DescribeNamespace(t.Context(), "Billing")
	if err != nil || !sameNamespace(namespace, billingNamespace()) {
		t.Fatalf("namespace = %+v, %v", namespace, err)
	}
	want := []namespaceRequest{{http.MethodGet, "/api/namespaces", ""}, {http.MethodGet, "/api/namespaces/Billing", ""}}
	if got := append(*requests, *described...); !reflect.DeepEqual(got, want) {
		t.Fatalf("requests = %+v", got)
	}
}

func TestNamespaceWritesSendOnlyTheChosenSettings(t *testing.T) {
	zero := time.Duration(0)
	empty := ""
	text := "Invoices"
	timeout := 90 * time.Second
	update := func(change NamespaceUpdate) func(context.Context, *Client) error {
		return func(ctx context.Context, sdk *Client) error {
			_, err := sdk.UpdateNamespace(ctx, "billing", change)
			return err
		}
	}
	for _, test := range []struct {
		name string
		call func(context.Context, *Client) error
		want namespaceRequest
	}{
		{"create with defaults", func(ctx context.Context, sdk *Client) error {
			_, err := sdk.CreateNamespace(ctx, "billing", CreateNamespaceOptions{})
			return err
		}, namespaceRequest{http.MethodPost, "/api/namespaces", `{"name":"billing","description":null,"retention_days":30}`}},
		{"create with every setting", func(ctx context.Context, sdk *Client) error {
			_, err := sdk.CreateNamespace(ctx, "billing", CreateNamespaceOptions{
				Description: "Invoices", RetentionDays: 14, DefaultActivityStartToCloseTimeout: 10 * time.Minute,
				MaxWorkflowExecutionTimeout: maxNamespaceTimeoutSeconds * time.Second, MaxWorkflowRunTimeout: time.Hour,
			})
			return err
		}, namespaceRequest{http.MethodPost, "/api/namespaces", `{"name":"billing","description":"Invoices","retention_days":14,` +
			`"default_activity_start_to_close_timeout_seconds":600,"max_workflow_execution_timeout_seconds":3153600000,"max_workflow_run_timeout_seconds":3600}`}},
		{"update nothing", update(NamespaceUpdate{}), namespaceRequest{http.MethodPut, "/api/namespaces/billing", `{}`}},
		{"update every setting", update(NamespaceUpdate{
			Description: &text, RetentionDays: 7, DefaultActivityStartToCloseTimeout: &timeout,
			MaxWorkflowExecutionTimeout: &timeout, MaxWorkflowRunTimeout: &timeout,
		}), namespaceRequest{http.MethodPut, "/api/namespaces/billing", `{"description":"Invoices","retention_days":7,` +
			`"default_activity_start_to_close_timeout_seconds":90,"max_workflow_execution_timeout_seconds":90,"max_workflow_run_timeout_seconds":90}`}},
		{"reset settings", update(NamespaceUpdate{
			Description: &empty, DefaultActivityStartToCloseTimeout: &zero, MaxWorkflowExecutionTimeout: &zero, MaxWorkflowRunTimeout: &zero,
		}), namespaceRequest{http.MethodPut, "/api/namespaces/billing", `{"description":"","default_activity_start_to_close_timeout_seconds":null,` +
			`"max_workflow_execution_timeout_seconds":null,"max_workflow_run_timeout_seconds":null}`}},
		{"enable storage", func(ctx context.Context, sdk *Client) error {
			_, err := sdk.SetNamespaceExternalStorage(ctx, "billing", NamespaceExternalStorageOptions{
				Driver: "local", ThresholdBytes: 4096, Config: map[string]any{"uri": "file:///srv/payloads"},
			})
			return err
		}, namespaceRequest{http.MethodPut, "/api/namespaces/billing/external-storage",
			`{"driver":"local","enabled":true,"threshold_bytes":4096,"config":{"uri":"file:///srv/payloads"}}`}},
		{"disable storage", func(ctx context.Context, sdk *Client) error {
			_, err := sdk.SetNamespaceExternalStorage(ctx, "billing", NamespaceExternalStorageOptions{Driver: "local", Disabled: true})
			return err
		}, namespaceRequest{http.MethodPut, "/api/namespaces/billing/external-storage", `{"driver":"local","enabled":false}`}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sdk, requests := namespaceServer(t, http.StatusOK, describedNamespace)
			if err := test.call(t.Context(), sdk); err != nil {
				t.Fatal(err)
			}
			if len(*requests) != 1 {
				t.Fatalf("requests = %+v", *requests)
			}
			got := (*requests)[0]
			var gotBody, wantBody map[string]any
			if json.Unmarshal([]byte(got.body), &gotBody) != nil || json.Unmarshal([]byte(test.want.body), &wantBody) != nil {
				t.Fatalf("body = %s", got.body)
			}
			if got.method != test.want.method || got.path != test.want.path || !reflect.DeepEqual(gotBody, wantBody) {
				t.Fatalf("request = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestDeleteNamespaceReportsWhatItDeleted(t *testing.T) {
	for _, test := range []struct {
		name, body string
		status     int
		want       NamespaceDeletion
	}{
		{"empty namespace", `{"name":"billing","status":"deleted","deleted":{},"external_payload_cleanup":{"pending":0,"failed":0,"blocked":0}}`,
			http.StatusOK, NamespaceDeletion{Name: "billing", Deleted: map[string]int64{}}},
		{"empty PHP object", `{"name":"billing","status":"deleted","deleted":[]}`,
			http.StatusOK, NamespaceDeletion{Name: "billing", Deleted: map[string]int64{}}},
		{"payloads still pending", `{"name":"billing","status":"deleted","deleted":{"workflow_runs":3},"external_payload_cleanup":{"pending":2,"failed":1,"blocked":1}}`,
			http.StatusMultiStatus, NamespaceDeletion{
				Name: "billing", Deleted: map[string]int64{"workflow_runs": 3},
				PayloadCleanup: NamespacePayloadCleanup{Pending: 2, Failed: 1, Blocked: 1},
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sdk, requests := namespaceServer(t, test.status, test.body)
			deletion, err := sdk.DeleteNamespace(t.Context(), "billing")
			if err != nil || deletion.Name != test.want.Name || deletion.PayloadCleanup != test.want.PayloadCleanup ||
				deletion.Deleted == nil || !maps.Equal(deletion.Deleted, test.want.Deleted) {
				t.Fatalf("deletion = %+v, %v", deletion, err)
			}
			if want := (namespaceRequest{http.MethodDelete, "/api/namespaces/billing", ""}); len(*requests) != 1 || (*requests)[0] != want {
				t.Fatalf("requests = %+v", *requests)
			}
		})
	}
}

// namespaceCalls runs every namespace operation on the namespace name.
func namespaceCalls(name string) map[string]func(context.Context, *Client) error {
	return map[string]func(context.Context, *Client) error{
		"describe": func(ctx context.Context, sdk *Client) error {
			_, err := sdk.DescribeNamespace(ctx, name)
			return err
		},
		"create": func(ctx context.Context, sdk *Client) error {
			_, err := sdk.CreateNamespace(ctx, name, CreateNamespaceOptions{})
			return err
		},
		"update": func(ctx context.Context, sdk *Client) error {
			_, err := sdk.UpdateNamespace(ctx, name, NamespaceUpdate{RetentionDays: 7})
			return err
		},
		"external storage": func(ctx context.Context, sdk *Client) error {
			_, err := sdk.SetNamespaceExternalStorage(ctx, name, NamespaceExternalStorageOptions{Driver: "local"})
			return err
		},
		"delete": func(ctx context.Context, sdk *Client) error {
			_, err := sdk.DeleteNamespace(ctx, name)
			return err
		},
	}
}

func TestNamespaceOperationsRefuseBadInputBeforeARequest(t *testing.T) {
	sdk, requests := namespaceServer(t, http.StatusOK, describedNamespace)
	for _, name := range []string{"", ".", "..", "a/b", "über", "a b", "a%2e", strings.Repeat("n", 129)} {
		for operation, call := range namespaceCalls(name) {
			if call(t.Context(), sdk) == nil {
				t.Errorf("%s accepted the name %q", operation, name)
			}
		}
	}
	for operation, call := range namespaceCalls("billing") {
		if call(t.Context(), nil) == nil || call(t.Context(), &Client{}) == nil {
			t.Errorf("%s accepted an unconfigured client", operation)
		}
	}
	if _, err := (*Client)(nil).ListNamespaces(t.Context()); err == nil {
		t.Error("list accepted an unconfigured client")
	}
	for name, options := range map[string]CreateNamespaceOptions{
		"long description":    {Description: strings.Repeat("d", 1001)},
		"invalid description": {Description: "\xff"},
		"negative retention":  {RetentionDays: -1},
		"negative timeout":    {DefaultActivityStartToCloseTimeout: -time.Second},
		"fractional timeout":  {MaxWorkflowRunTimeout: 1500 * time.Millisecond},
		"excessive maximum":   {MaxWorkflowExecutionTimeout: (maxNamespaceTimeoutSeconds + 1) * time.Second},
	} {
		if _, err := sdk.CreateNamespace(t.Context(), "billing", options); err == nil {
			t.Errorf("create accepted a %s", name)
		}
		if _, err := sdk.UpdateNamespace(t.Context(), "billing", NamespaceUpdate{
			Description: &options.Description, RetentionDays: options.RetentionDays,
			DefaultActivityStartToCloseTimeout: &options.DefaultActivityStartToCloseTimeout,
			MaxWorkflowExecutionTimeout:        &options.MaxWorkflowExecutionTimeout, MaxWorkflowRunTimeout: &options.MaxWorkflowRunTimeout,
		}); err == nil {
			t.Errorf("update accepted a %s", name)
		}
	}
	for name, options := range map[string]NamespaceExternalStorageOptions{
		"missing driver": {}, "negative threshold": {Driver: "local", ThresholdBytes: -1},
	} {
		if _, err := sdk.SetNamespaceExternalStorage(t.Context(), "billing", options); err == nil {
			t.Errorf("external storage accepted a %s", name)
		}
	}
	if len(*requests) != 0 {
		t.Fatalf("refused input was sent: %+v", *requests)
	}
}

func TestNamespaceOperationsReportServerRefusals(t *testing.T) {
	for _, test := range []struct {
		status int
		code   string
	}{
		{http.StatusNotFound, "namespace_not_found"},
		{http.StatusConflict, "namespace_already_exists"},
		{http.StatusUnprocessableEntity, "invalid_namespace_definition"},
		{http.StatusForbidden, "forbidden"},
	} {
		sdk, _ := namespaceServer(t, test.status, `{"reason":"`+test.code+`","message":"refused"}`)
		calls := namespaceCalls("billing")
		calls["list"] = func(ctx context.Context, sdk *Client) error {
			_, err := sdk.ListNamespaces(ctx)
			return err
		}
		for operation, call := range calls {
			var failure *Error
			if err := call(t.Context(), sdk); !errors.As(err, &failure) || failure.StatusCode != test.status || failure.Code != test.code {
				t.Errorf("%s = %v, want %s", operation, err, test.code)
			}
		}
	}
}

func TestNamespaceOperationsRefuseMismatchedResponses(t *testing.T) {
	for name, body := range map[string]string{
		"another namespace":  strings.Replace(describedNamespace, `"billing"`, `"payroll"`, 1),
		"no namespace":       `{}`,
		"bad time":           strings.Replace(describedNamespace, "2026-12-21T10:00:00+00:00", "yesterday", 1),
		"negative timeout":   strings.Replace(describedNamespace, ":600,", ":-600,", 1),
		"unfinished delete":  `{"name":"billing","status":"active","deleted":{}}`,
		"malformed deletion": `{"name":"billing","status":"deleted","deleted":"all"}`,
	} {
		sdk, _ := namespaceServer(t, http.StatusOK, body)
		for operation, call := range namespaceCalls("billing") {
			if name == "unfinished delete" || name == "malformed deletion" {
				if operation != "delete" {
					continue
				}
			}
			var failure *Error
			if err := call(t.Context(), sdk); !errors.As(err, &failure) || failure.Code != "invalid_namespace_response" {
				t.Errorf("%s with %s = %v", operation, name, err)
			}
		}
	}
	for _, body := range []string{`{}`, `{"namespaces":null}`, `{"namespaces":[{"name":""}]}`} {
		sdk, _ := namespaceServer(t, http.StatusOK, body)
		var failure *Error
		if _, err := sdk.ListNamespaces(t.Context()); !errors.As(err, &failure) || failure.Code != "invalid_namespace_response" {
			t.Errorf("list with %s = %v", body, err)
		}
	}
}

func TestNamespaceOperationsExposeCancellation(t *testing.T) {
	sdk, requests := namespaceServer(t, http.StatusOK, describedNamespace)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for operation, call := range namespaceCalls("billing") {
		if err := call(ctx, sdk); !errors.Is(err, context.Canceled) {
			t.Errorf("%s = %v, want a cancellation", operation, err)
		}
	}
	if len(*requests) != 0 {
		t.Fatalf("a cancelled call was sent: %+v", *requests)
	}
}
