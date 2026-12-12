//go:build replay_candidate

package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/worker/interop"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	sagaFamily      = "saga-compensation"
	sagaType        = "release-replay." + sagaFamily
	sagaChildType   = "release-replay.charge-customer"
	sagaHistorySHA  = "ca59437798eb6573e3ce23ab700bf97ac226456580aac6c024b440a819645a5d"
	sagaManifestSHA = "b44473031197634364916275718caad0c69c20cbafb9e1e63d48dd2ee3837f82"
)

func replayPythonSaga(root string) error {
	directory := filepath.Join(root, "python/durable-workflow/2.39.0/sqlite")
	arguments, err := retainedSagaChildArguments(directory)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(directory, sagaFamily+".json"))
	if err != nil {
		return err
	}
	if digest := fmt.Sprintf("%x", sha256.Sum256(raw)); digest != sagaHistorySHA {
		return fmt.Errorf("history checksum differs: got %s, want %s", digest, sagaHistorySHA)
	}
	var registry worker.Registry
	ref := dw.Workflow[avro.Value, result](sagaType)
	if err := worker.RegisterWorkflow(&registry, ref, func(ctx workflow.Context, order avro.Value) (result, error) {
		return pythonSaga(ctx, order, arguments)
	}); err != nil {
		return err
	}
	if err := worker.RegisterSignal(&registry, ref, dw.Signal[dw.Unit]("resume"), resume[dw.Unit]); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := worker.ReplayExportWithOptions(ctx, &registry, raw, worker.ReplayOptions{
		ConditionBindings: []interop.ConditionBinding{{
			WorkflowType: sagaType, Key: "resume", GoRevision: conditionRevision,
			RecordedOccurrence:  "python:condition-wait:0",
			RecordedFingerprint: "dwpy2:sha256:e07e2bdd13c1b9fef41c5f58b785f79bedbdb7ff0c517673c1d50a58388f5fe1",
		}},
	}); err != nil {
		return err
	}
	fmt.Printf("PASS python %s sha256:%s\n", sagaFamily, sagaHistorySHA)
	return nil
}

func retainedSagaChildArguments(directory string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(directory, "manifest.json"))
	if err != nil {
		return "", err
	}
	if digest := fmt.Sprintf("%x", sha256.Sum256(raw)); digest != sagaManifestSHA {
		return "", fmt.Errorf("manifest checksum differs: got %s, want %s", digest, sagaManifestSHA)
	}
	var manifest struct {
		Cases map[string]struct {
			SHA256    string `json:"sha256"`
			Decisions []struct {
				Commands []struct {
					Type     string `json:"command_type"`
					Sequence int    `json:"sequence"`
					Authored struct {
						Workflow  string `json:"workflow_type"`
						Arguments struct{ Codec, Blob string }
					} `json:"authored"`
				} `json:"commands"`
			} `json:"decisions"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return "", err
	}
	history := manifest.Cases[sagaFamily]
	if history.SHA256 != sagaHistorySHA {
		return "", errors.New("manifest does not identify the saga history")
	}
	for _, decision := range history.Decisions {
		for _, command := range decision.Commands {
			args := command.Authored.Arguments
			if command.Type == "start_child_workflow" && command.Sequence == 2 &&
				command.Authored.Workflow == sagaChildType && args.Codec == "avro" && args.Blob != "" {
				return args.Blob, nil
			}
		}
	}
	return "", errors.New("manifest is missing the saga child call")
}

func pythonSaga(ctx workflow.Context, order avro.Value, retainedArguments string) (result, error) {
	reservation, err := interop.ReplayActivity(ctx, "golden.reserve-inventory", order)
	if err != nil {
		return result{}, err
	}
	arguments := []avro.Value{order, reservation}
	encoded, err := avro.EncodeBlob(avro.Array(arguments...))
	if err != nil {
		return result{}, err
	}
	if encoded != retainedArguments {
		return result{}, errors.New("saga child arguments differ from the retained command")
	}
	outcome, err := interop.ReplayChildWorkflow(ctx, sagaChildType, arguments...)
	var childFailure *dw.ChildWorkflowError
	if errors.As(err, &childFailure) {
		outcome, err = interop.ReplayActivity(ctx, "golden.release-inventory", order, reservation, avro.String("charge failed"))
	}
	if err != nil {
		return result{}, err
	}
	ready := new(bool)
	ctx = workflow.WithValue(ctx, readyKey{}, ready)
	if _, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{
		Key: "resume", Revision: conditionRevision,
	}, func() bool { return *ready }); err != nil {
		return result{}, err
	}
	after, err := interop.ReplayActivity(ctx, "release-replay.after-checkpoint", outcome)
	return result{Outcome: outcome, After: after}, err
}
