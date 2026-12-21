package workflowtest

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// ClusterInfo, HistoryEvents and Repair give a tool discovery, diagnosis and
// repair of a waiting run on the pinned dev server (sdk-go#454).
func TestPublishedDevServerDiagnosesARun(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	info, err := sdk.ClusterInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Version == "" || info.ControlPlaneVersion != "2" || info.Namespace != (client.ClusterNamespace{Name: "default", Exists: true, Status: "active"}) ||
		!info.HasCapability("targeted_workflow_retry_repair") || !info.HasCapability("timeout_cleanup") || info.HasCapability("payload_codecs") {
		t.Fatalf("cluster info = %+v", info)
	}

	const queue = "fixture.dev-server-diagnose"
	flow := dw.Workflow[dw.Unit, string](queue)
	decline := dw.Activity[note, string](queue + ".decline")
	release := dw.Signal[note](queue + ".release")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
		// The failure stays in the run's history for the reader to find.
		if _, err := workflow.CallActivity(ctx, decline, note{Text: "card"}); err == nil {
			return "", &dw.ApplicationError{Type: "CardAccepted", Message: "the card was not declined", NonRetryable: true}
		}
		released, err := workflow.AwaitSignal(ctx, release)
		return released.Text, err
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterSignal(&registry, flow, release, ignoreNote); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterActivity(&registry, decline, func(context.Context, note) (string, error) {
		return "", &dw.ApplicationError{Type: "CardDeclined", Message: "declined", NonRetryable: true}
	}); err != nil {
		t.Fatal(err)
	}
	runRegisteredWorker(t, server, &registry, queue)
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "diagnose-1", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}

	// The run also waits while the activity runs, so read until it opens the
	// signal wait. One event to a page follows a token for every event.
	var events []client.HistoryEvent
	named := func(name string) int {
		return slices.IndexFunc(events, func(event client.HistoryEvent) bool { return event.EventType == name })
	}
	for named("SignalWaitOpened") < 0 {
		events = nil
		for event, err := range handle.HistoryEvents(ctx, client.HistoryOptions{PageSize: 1}) {
			if err != nil {
				t.Fatal(err)
			}
			if event.Sequence != int64(len(events)+1) || event.Timestamp.IsZero() || len(event.Payload) == 0 {
				t.Fatalf("event %d = %+v", len(events)+1, event)
			}
			events = append(events, event)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if failed := named("ActivityFailed"); failed < 0 || events[failed].FailureType != "CardDeclined" {
		t.Fatalf("history lost the activity failure: %+v", events)
	}
	page, err := handle.History(ctx, client.HistoryOptions{})
	if err != nil || len(page.Events) != len(events) || page.NextPageToken != "" || !page.Complete {
		t.Fatalf("whole history = %+v, %v", page, err)
	}

	if receipt, err := handle.Repair(ctx); err != nil || receipt.Outcome != client.RepairNotNeeded {
		t.Fatalf("repair = %+v, %v", receipt, err)
	}
	if err := client.Signal(ctx, handle, release, note{Text: "released"}); err != nil {
		t.Fatal(err)
	}
	if result, err := handle.Result(ctx); err != nil || result != "released" {
		t.Fatalf("result = %q, %v", result, err)
	}
	unknown, err := client.SelectRun[string](sdk, handle.WorkflowID, "01JZZZZZZZZZZZZZZZZZZZZZZZ")
	if err != nil {
		t.Fatal(err)
	}
	_, err = unknown.History(ctx, client.HistoryOptions{})
	requireRefusal(t, err, http.StatusNotFound, "run_not_found")
}

// The namespace methods create, change and delete a namespace on the pinned
// dev server, and its limits apply to runs started in it
// (durable-workflow/.github#836).
func TestPublishedDevServerAdministersNamespaces(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	created, err := sdk.CreateNamespace(ctx, "Billing", client.CreateNamespaceOptions{Description: "Invoices", MaxWorkflowRunTimeout: time.Hour})
	if err != nil || created.Name != "billing" || created.RetentionDays != 30 || created.DefaultActivityStartToCloseTimeout != time.Hour ||
		created.MaxWorkflowRunTimeout != time.Hour {
		t.Fatalf("created = %+v, %v", created, err)
	}
	_, err = sdk.CreateNamespace(ctx, "billing", client.CreateNamespaceOptions{})
	requireRefusal(t, err, http.StatusConflict, "namespace_already_exists")

	billing, err := client.New(client.Config{Endpoint: server.Endpoint(), Token: server.Token(), Namespace: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	flow := dw.Workflow[dw.Unit, string]("fixture.dev-server-namespace")
	handle, err := client.Start(ctx, billing, flow, client.StartOptions{WorkflowID: "invoice-1", TaskQueue: "billing"}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if page, err := handle.History(ctx, client.HistoryOptions{}); err != nil ||
		!slices.ContainsFunc(page.Events, func(event client.HistoryEvent) bool {
			return strings.Contains(string(event.Payload), `"run_timeout_seconds":3600`)
		}) {
		t.Fatalf("the namespace's maximum run timeout did not apply: %+v, %v", page, err)
	}

	activity, unlimited, description := 5*time.Minute, time.Duration(0), ""
	updated, err := sdk.UpdateNamespace(ctx, "billing", client.NamespaceUpdate{
		Description: &description, RetentionDays: 7, DefaultActivityStartToCloseTimeout: &activity, MaxWorkflowRunTimeout: &unlimited,
	})
	if err != nil || updated.Description != "" || updated.RetentionDays != 7 || updated.DefaultActivityStartToCloseTimeout != activity ||
		updated.MaxWorkflowRunTimeout != 0 {
		t.Fatalf("updated = %+v, %v", updated, err)
	}
	stored, err := sdk.SetNamespaceExternalStorage(ctx, "billing", client.NamespaceExternalStorageOptions{Driver: "local", ThresholdBytes: 2048})
	if err != nil || stored.ExternalPayloadStorage == nil || !stored.ExternalPayloadStorage.Enabled || stored.ExternalPayloadStorage.ThresholdBytes != 2048 {
		t.Fatalf("stored = %+v, %v", stored, err)
	}
	stored, err = sdk.SetNamespaceExternalStorage(ctx, "billing", client.NamespaceExternalStorageOptions{Driver: "local", Disabled: true})
	if err != nil || stored.ExternalPayloadStorage == nil || stored.ExternalPayloadStorage.Enabled {
		t.Fatalf("disabled storage = %+v, %v", stored, err)
	}
	names := func() []string {
		t.Helper()
		namespaces, err := sdk.ListNamespaces(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, namespace := range namespaces {
			names = append(names, namespace.Name)
		}
		return names
	}
	if got := names(); !slices.Equal(got, []string{"default", "billing"}) {
		t.Fatalf("namespaces = %v", got)
	}

	deletion, err := sdk.DeleteNamespace(ctx, "billing")
	if err != nil || deletion.Deleted["workflow_runs"] != 1 || deletion.PayloadCleanup.Pending != 0 {
		t.Fatalf("deletion = %+v, %v", deletion, err)
	}
	_, err = sdk.DescribeNamespace(ctx, "billing")
	requireRefusal(t, err, http.StatusNotFound, "namespace_not_found")
	if got := names(); !slices.Equal(got, []string{"default"}) {
		t.Fatalf("namespaces after the deletion = %v", got)
	}
}
