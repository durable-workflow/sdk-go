package workflowtest

import (
	"errors"
	"fmt"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// workflow.GetVersion records a ranged version marker on the pinned dev
// server, returns DefaultVersion to a run that passed the change point
// before it existed, and replays both runs (sdk-go#449).
func TestPublishedDevServerSelectsRangedVersions(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	const queue = "fixture.dev-server-version"
	flow := dw.Workflow[dw.Unit, string](queue)
	release := dw.Signal[note](queue + ".release")
	type change struct {
		versioned      bool
		id             string
		minimum, maxim int
	}
	register := func(c change) *worker.Registry {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (string, error) {
			version := workflow.DefaultVersion
			if c.versioned {
				var err error
				if version, err = workflow.GetVersion(ctx, c.id, c.minimum, c.maxim); err != nil {
					return "", err
				}
			}
			released, err := workflow.AwaitSignal(ctx, release)
			if err != nil || !c.versioned {
				return released.Text, err
			}
			zero, err := workflow.GetVersion(ctx, "zero", 0, 0)
			if err != nil {
				return "", err
			}
			again, err := workflow.GetVersion(ctx, c.id, c.minimum, c.maxim)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("%d/%d/%d/%s", version, zero, again, released.Text), nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterSignal(&registry, flow, release, ignoreNote); err != nil {
			t.Fatal(err)
		}
		return &registry
	}
	current := change{versioned: true, id: "pricing", minimum: workflow.DefaultVersion, maxim: 2}

	// A run that the earlier deploy started passes the change point first.
	stop := startStoppableWorker(t, server, register(change{}), queue, queue+".v1")
	legacy, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "version-legacy", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, legacy, dw.RunStatusWaiting)
	stop()
	startStoppableWorker(t, server, register(current), queue, queue+".v2")
	fresh, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: "version-new", TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	waitForStatus(ctx, t, fresh, dw.RunStatusWaiting)
	for handle, want := range map[*client.Handle[string]]string{legacy: "-1/0/-1/a", fresh: "2/0/2/b"} {
		if err := client.Signal(ctx, handle, release, note{Text: want[len(want)-1:]}); err != nil {
			t.Fatal(err)
		}
		if result, err := handle.Result(ctx); err != nil || result != want {
			t.Fatalf("%s result = %q, %v, want %q", handle.WorkflowID, result, err, want)
		}
	}
	for name, handle := range map[string]*client.Handle[string]{"version-legacy": legacy, "version-new": fresh} {
		export := exportRun(ctx, t, server, handle.WorkflowID, handle.RunID)
		keepExport(t, name, export)
		if err := worker.ReplayExport(ctx, register(current), export); err != nil {
			t.Fatalf("replay %s: %v", name, err)
		}
		// A deploy that drops support for the recorded version can't replay.
		dropped := change{versioned: true, id: "pricing", minimum: 3, maxim: 3}
		var mismatch *worker.ShapeMismatch
		if err := worker.ReplayExport(ctx, register(dropped), export); !errors.As(err, &mismatch) ||
			mismatch.Reason != "version_marker_incompatible_range" {
			t.Fatalf("replay %s without its version = %v", name, err)
		}
	}
	markers := historyEvents(t, exportRun(ctx, t, server, fresh.WorkflowID, fresh.RunID), "VersionMarkerRecorded")
	if len(markers) != 2 {
		t.Fatalf("the new run recorded %d version markers, want 2: %v", len(markers), markers)
	}
	renamed := change{versioned: true, id: "pricing-v2", minimum: workflow.DefaultVersion, maxim: 2}
	var mismatch *worker.ShapeMismatch
	if err := worker.ReplayExport(ctx, register(renamed), exportRun(ctx, t, server, fresh.WorkflowID, fresh.RunID)); !errors.As(err, &mismatch) ||
		mismatch.Reason != "version_change_id_mismatch" {
		t.Fatalf("replay with a renamed change ID = %v", err)
	}
}
