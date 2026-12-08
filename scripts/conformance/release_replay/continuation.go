package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"

	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	continuationFamily = "continue-as-new"
	continuationInput  = "continued replay"
	continuationResult = continuationInput + ": replay signal"
)

func continuationHandler(callbacks *atomic.Int32) func(workflow.Context, input) (string, error) {
	return func(ctx workflow.Context, arg input) (string, error) {
		switch arg.Value {
		case "replay":
			return "", workflow.ContinueAsNew(ctx, input{Value: continuationInput})
		case continuationInput:
			value, err := workflow.SideEffect(ctx, func() (string, error) {
				callbacks.Add(1)
				return arg.Value, nil
			})
			if err != nil {
				return "", err
			}
			signal, err := workflow.AwaitSignal(ctx, answer)
			if err != nil {
				return "", err
			}
			return value + ": " + signal.Value, nil
		default:
			return "", fmt.Errorf("unexpected continuation input %q", arg.Value)
		}
	}
}

func writeContinuation(ctx context.Context, registration *worker.Registration, endpoint, token, path string, fixture scenario, original checkpoint) error {
	originalWire, history, err := fetchHistory(ctx, endpoint, token, original, true)
	if err != nil {
		return err
	}
	if !history.Complete || len(history.Events) == 0 {
		return errors.New("the original run did not export a complete continuation")
	}
	terminal := history.Events[len(history.Events)-1]
	if terminal.Kind != "WorkflowContinuedAsNew" || terminal.Payload.ContinuedTo == "" ||
		terminal.Payload.ContinuedTo == original.RunID || terminal.Payload.WorkflowLinkID == "" {
		return errors.New("the original history does not name one linked successor")
	}
	selected := checkpoint{
		WorkflowID: original.WorkflowID, RunID: terminal.Payload.ContinuedTo,
		Original: original.RunID, LinkID: terminal.Payload.WorkflowLinkID,
	}
	if err := advance(ctx, registration.RunOneWorkflow); err != nil {
		return err
	}
	prefixWire, prefix, err := fetchHistory(ctx, endpoint, token, selected, true)
	if err != nil {
		return err
	}
	if err := checkContinuationStart(prefix, selected); err != nil {
		return err
	}
	var sideEffect int64
	for _, event := range prefix.Events {
		switch event.Kind {
		case "SideEffectRecorded":
			sideEffect = event.Sequence
		case "SignalWaitOpened":
			selected.Sequence = event.Sequence
		case "WorkflowCompleted", "WorkflowContinuedAsNew":
			return errors.New("the successor closed before the handoff")
		}
	}
	if sideEffect <= 0 || selected.Sequence <= sideEffect || fixture.continuation.Load() != 1 {
		return errors.New("the writer did not record one side effect before the successor wait")
	}
	events, err := continuationEvents(prefixWire)
	if err != nil {
		return err
	}
	prefixJSON, err := json.Marshal(events)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".original.json", originalWire, 0600); err != nil {
		return err
	}
	if err := os.WriteFile(path+".prefix.json", prefixJSON, 0600); err != nil {
		return err
	}
	return saveCheckpoint(path, selected)
}

func checkContinuationStart(export history, selected checkpoint) error {
	if selected.Original == "" || selected.LinkID == "" || len(export.Events) == 0 {
		return errors.New("missing continuation lineage")
	}
	start := export.Events[0]
	if start.Kind != "WorkflowStarted" || start.Payload.ContinuedFrom != selected.Original ||
		start.Payload.WorkflowLinkID != selected.LinkID {
		return errors.New("successor history does not begin with the original continuation link")
	}
	return nil
}

func continuationEvents(wire []byte) ([]json.RawMessage, error) {
	var export struct {
		Events []json.RawMessage `json:"history_events"`
	}
	err := json.Unmarshal(wire, &export)
	return export.Events, err
}

func verifyContinuation(path string, selected checkpoint, wire []byte, export history, fixture scenario) error {
	if err := checkContinuationStart(export, selected); err != nil {
		return err
	}
	if fixture.continuation.Load() != 0 {
		return errors.New("the replacement worker reran a recorded side effect")
	}
	prefixWire, err := os.ReadFile(path + ".prefix.json")
	if err != nil {
		return err
	}
	var prefix []json.RawMessage
	if err := json.Unmarshal(prefixWire, &prefix); err != nil {
		return err
	}
	events, err := continuationEvents(wire)
	if err != nil {
		return err
	}
	if len(prefix) == 0 || len(prefix) >= len(events) {
		return errors.New("the completed successor did not extend the writer's history")
	}
	for index, original := range prefix {
		if !bytes.Equal(original, events[index]) {
			return fmt.Errorf("the replacement worker changed successor history at position %d", index+1)
		}
	}
	return nil
}

func replayContinuation(ctx context.Context, path string, successor []byte, fixture scenario) error {
	base, ok := strings.CutSuffix(path, ".history.json")
	if !ok {
		return errors.New("expected a successor .history.json export")
	}
	original, err := os.ReadFile(base + ".original.json")
	if err != nil {
		return err
	}
	if err := worker.ReplayContinuation(ctx, fixture.registry, original, successor); err != nil {
		return fmt.Errorf("replay continuation: %w", err)
	}
	if err := worker.ReplayExport(ctx, fixture.registry, successor); err != nil {
		return fmt.Errorf("replay successor: %w", err)
	}
	if fixture.continuation.Load() != 0 {
		return errors.New("offline replay reran a recorded side effect")
	}
	return nil
}
