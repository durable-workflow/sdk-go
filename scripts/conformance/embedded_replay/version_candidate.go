//go:build replay_candidate

package main

import (
	"context"
	"maps"
	"slices"

	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/worker/interop"
)

var readVersion = interop.RecordedVersion

func replayWithBindings(ctx context.Context, registry *worker.Registry, history []byte, workflowType, revision string, fingerprints map[string]string) error {
	var bindings []interop.ConditionBinding
	for _, key := range slices.Sorted(maps.Keys(fingerprints)) {
		bindings = append(bindings, interop.ConditionBinding{
			WorkflowType: workflowType, Key: key, GoRevision: revision, RecordedFingerprint: fingerprints[key],
		})
	}
	return worker.ReplayExportWithOptions(ctx, registry, history, worker.ReplayOptions{ConditionBindings: bindings})
}
