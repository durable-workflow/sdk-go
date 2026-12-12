//go:build !replay_candidate

package main

import (
	"context"
	"errors"
	"maps"
	"slices"

	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func readVersion(workflow.Context, string) (int, error) {
	return 0, errors.New("numeric marker replay requires a build with -tags replay_candidate")
}

func replayWithBindings(ctx context.Context, registry *worker.Registry, history []byte, workflowType, revision string, fingerprints map[string]string) error {
	var bindings []worker.ReplayConditionBinding
	for _, key := range slices.Sorted(maps.Keys(fingerprints)) {
		bindings = append(bindings, worker.ReplayConditionBinding{
			WorkflowType: workflowType, Key: key, GoRevision: revision, RecordedFingerprint: fingerprints[key],
		})
	}
	return worker.ReplayExport(ctx, registry, history, worker.ReplayOptions{ConditionBindings: bindings})
}
