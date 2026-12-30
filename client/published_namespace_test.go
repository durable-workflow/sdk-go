package client_test

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
)

// Creates, changes, uses and deletes a namespace on a real Native Server when
// DW_TEST_SERVER_URL is set (durable-workflow/.github#836).
func TestPublishedServerAdministersNamespaces(t *testing.T) {
	endpoint := os.Getenv("DW_TEST_SERVER_URL")
	if endpoint == "" {
		t.Skip("DW_TEST_SERVER_URL is not set")
	}
	token := os.Getenv("DW_TEST_SERVER_TOKEN")
	if token == "" {
		token = "local-it-token"
	}
	admin, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("go-live-%d", time.Now().UnixNano())
	refused := func(err error, status int, code string) {
		t.Helper()
		var failure *client.Error
		if !errors.As(err, &failure) || failure.StatusCode != status || failure.Code != code {
			t.Fatalf("error = %v, want HTTP %d (%s)", err, status, code)
		}
	}
	_, err = admin.DescribeNamespace(t.Context(), name)
	refused(err, http.StatusNotFound, "namespace_not_found")

	created, err := admin.CreateNamespace(t.Context(), name, client.CreateNamespaceOptions{
		Description: "Go live test", RetentionDays: 7, DefaultActivityStartToCloseTimeout: 2 * time.Minute, MaxWorkflowRunTimeout: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.Name != name || created.Description != "Go live test" || created.Status != "active" || created.RetentionMode != client.NamespaceRetentionBounded ||
		created.RetentionDays != 7 || created.DefaultActivityStartToCloseTimeout != 2*time.Minute || created.MaxWorkflowRunTimeout != time.Hour ||
		created.MaxWorkflowExecutionTimeout != 0 || created.ExternalPayloadStorage != nil || created.CreatedAt.IsZero() {
		t.Fatalf("created = %+v", created)
	}
	_, err = admin.CreateNamespace(t.Context(), name, client.CreateNamespaceOptions{})
	refused(err, http.StatusConflict, "namespace_already_exists")
	_, err = admin.UpdateNamespace(t.Context(), name, client.NamespaceUpdate{RetentionDays: 366})
	refused(err, http.StatusUnprocessableEntity, "invalid_namespace_definition")

	execution, reset := 2*time.Hour, time.Duration(0)
	updated, err := admin.UpdateNamespace(t.Context(), name, client.NamespaceUpdate{
		RetentionDays: 14, DefaultActivityStartToCloseTimeout: &reset, MaxWorkflowExecutionTimeout: &execution, MaxWorkflowRunTimeout: &reset,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Description != "Go live test" || updated.RetentionDays != 14 || updated.DefaultActivityStartToCloseTimeout != time.Hour ||
		updated.MaxWorkflowExecutionTimeout != execution || updated.MaxWorkflowRunTimeout != 0 {
		t.Fatalf("updated = %+v", updated)
	}

	stored, err := admin.SetNamespaceExternalStorage(t.Context(), name, client.NamespaceExternalStorageOptions{Driver: "local", ThresholdBytes: 4096})
	if err != nil || stored.ExternalPayloadStorage == nil || !stored.ExternalPayloadStorage.Enabled ||
		stored.ExternalPayloadStorage.Driver != "local" || stored.ExternalPayloadStorage.ThresholdBytes != 4096 {
		t.Fatalf("external storage = %+v, %v", stored.ExternalPayloadStorage, err)
	}
	_, err = admin.SetNamespaceExternalStorage(t.Context(), name, client.NamespaceExternalStorageOptions{Driver: "s3"})
	refused(err, http.StatusUnprocessableEntity, "development_external_storage_driver_unqualified")

	described, err := admin.DescribeNamespace(t.Context(), name)
	if err != nil || described.MaxWorkflowExecutionTimeout != execution || described.ExternalPayloadStorage == nil {
		t.Fatalf("described = %+v, %v", described, err)
	}
	listed, err := admin.ListNamespaces(t.Context())
	if err != nil || !slices.ContainsFunc(listed, func(n client.NamespaceDescription) bool { return n.Name == name }) {
		t.Fatalf("listed = %+v, %v", listed, err)
	}

	// A workflow in the new namespace is deleted with it.
	inside, err := client.New(client.Config{Endpoint: endpoint, Token: token, Namespace: name})
	if err != nil {
		t.Fatal(err)
	}
	if info, err := inside.ClusterInfo(t.Context()); err != nil || info.Namespace != (client.ClusterNamespace{Name: name, Exists: true, Status: "active"}) {
		t.Fatalf("cluster info namespace = %+v, %v", info.Namespace, err)
	}
	type input struct{}
	handle, err := client.Start(t.Context(), inside, dw.Workflow[input, string]("go.live.namespace"),
		client.StartOptions{WorkflowID: name, TaskQueue: name}, input{})
	if err != nil {
		t.Fatal(err)
	}
	if page, err := handle.History(t.Context(), client.HistoryOptions{WaitNewEvent: true}); err != nil || len(page.Events) == 0 || page.NextPageToken == "" {
		t.Fatalf("history = %+v, %v", page, err)
	}
	deletion, err := admin.DeleteNamespace(t.Context(), name)
	if err != nil || deletion.Name != name || deletion.PayloadCleanup != (client.NamespacePayloadCleanup{}) || len(deletion.Deleted) == 0 {
		t.Fatalf("deletion = %+v, %v", deletion, err)
	}
	t.Logf("deleted %v", slices.Sorted(maps.Keys(deletion.Deleted)))
	_, err = admin.DeleteNamespace(t.Context(), name)
	refused(err, http.StatusNotFound, "namespace_not_found")
	if info, err := inside.ClusterInfo(t.Context()); err != nil || info.Namespace != (client.ClusterNamespace{Name: name}) {
		t.Fatalf("cluster info after the deletion = %+v, %v", info.Namespace, err)
	}
}
