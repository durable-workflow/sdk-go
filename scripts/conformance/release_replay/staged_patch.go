package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func versionMarkerHandler(ctx workflow.Context, _ input) (string, error) {
	patched := workflow.Patched(ctx, releasePatchID)
	if _, err := workflow.AwaitSignal(ctx, answer); err != nil {
		return "", err
	}
	if workflow.Patched(ctx, releasePatchID) != patched {
		return "", errors.New("the recorded patch decision changed across the wait")
	}
	if patched {
		return "patched", nil
	}
	return "legacy", nil
}

func deprecatedPatchHandler(ctx workflow.Context, _ input) (string, error) {
	workflow.DeprecatePatch(ctx, releasePatchID)
	if _, err := workflow.AwaitSignal(ctx, answer); err != nil {
		return "", err
	}
	workflow.DeprecatePatch(ctx, releasePatchID)
	return "patched", nil
}

func (fixture scenario) patchVersion() int {
	if fixture.legacyPatch {
		return -1
	}
	return 1
}

func verifyStagedPatchHistory(export history, changeID string, version int, complete bool) error {
	if export.Version != 3 || export.Complete != complete {
		return errors.New("staged patch history did not have the expected tracked checkpoint")
	}
	var marker, wait event
	for _, recorded := range export.Events {
		switch recorded.Kind {
		case "VersionMarkerRecorded":
			if marker.Sequence != 0 {
				return errors.New("the run wrote multiple patch markers")
			}
			marker = recorded
		case "SignalWaitOpened":
			wait = recorded
		}
	}
	if marker.Payload.ChangeID != changeID || marker.Payload.Version != version || !marker.Payload.StagedPatch ||
		marker.Sequence <= 0 || marker.Sequence >= wait.Sequence {
		return fmt.Errorf("expected staged patch %s at version %d before the signal wait", changeID, version)
	}
	return nil
}

func runActivePatchControl(ctx context.Context, sdk *client.Client, registration *worker.Registration, endpoint, token, queue, path string, fixture scenario) error {
	handle, err := client.Start(ctx, sdk, fixture.ref, client.StartOptions{
		WorkflowID: queue + "-activated", TaskQueue: queue,
	}, input{Value: "replay"})
	if err != nil {
		return err
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	if err := client.Signal(ctx, handle, answer, input{Value: "replay signal"}); err != nil {
		return err
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	result, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if result != "patched" {
		return fmt.Errorf("a new run on the activated queue returned %q, want patched", result)
	}
	selected := checkpoint{WorkflowID: handle.WorkflowID, RunID: handle.RunID}
	wire, export, err := fetchHistory(ctx, endpoint, token, selected, true)
	if err != nil {
		return err
	}
	if err := verifyStagedPatchHistory(export, fixture.patchID, 1, true); err != nil {
		return err
	}
	return os.WriteFile(path+".activated.history.json", wire, 0600)
}
