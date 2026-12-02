package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
)

type exportedHistoryEvent struct {
	historyEvent
	Type string `json:"type"`
}

type exportedPayload struct {
	Available bool            `json:"available"`
	Codec     string          `json:"codec"`
	Data      json.RawMessage `json:"data"`
}

// ReplayDirectory replays the JSON bundles in the root of a filesystem in
// filename order. Use os.DirFS to replay a local directory. The first failure
// includes the bundle name and retains the underlying replay error.
func ReplayDirectory(ctx context.Context, registry *Registry, directory fs.FS) error {
	if directory == nil {
		return errors.New("workflow replay requires a directory")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	entries, err := fs.ReadDir(directory, ".")
	if err != nil {
		return err
	}
	found := false
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasSuffix(name, ".json") {
			continue
		}
		found = true
		if err := ctx.Err(); err != nil {
			return err
		}
		bundle, err := fs.ReadFile(directory, name)
		if err != nil {
			return fmt.Errorf("read history export %q: %w", name, err)
		}
		if err := ReplayExport(ctx, registry, bundle); err != nil {
			return fmt.Errorf("replay history export %q: %w", name, err)
		}
	}
	if !found {
		return errors.New("workflow replay directory contains no JSON history exports")
	}
	return nil
}

// ReplayExport cold-replays a complete, unredacted history export using the
// same Registry and ordered command matcher as the worker. The sequential
// runtime supports ordinary successful runs with remote activities and timers.
func ReplayExport(ctx context.Context, registry *Registry, export []byte) error {
	var bundle struct {
		Schema   string `json:"schema"`
		Version  int    `json:"schema_version"`
		Complete bool   `json:"history_complete"`
		Workflow struct {
			Type      string    `json:"workflow_type"`
			Status    string    `json:"status"`
			StartedAt time.Time `json:"started_at"`
			Last      int       `json:"last_history_sequence"`
		} `json:"workflow"`
		Redaction *struct {
			Applied bool `json:"applied"`
		} `json:"redaction"`
		Payloads struct {
			Codec     string          `json:"codec"`
			Arguments exportedPayload `json:"arguments"`
			Output    exportedPayload `json:"output"`
		} `json:"payloads"`
		Events []exportedHistoryEvent `json:"history_events"`
	}
	if err := json.Unmarshal(export, &bundle); err != nil {
		return err
	}
	if bundle.Schema != "durable-workflow.v2.history-export" || bundle.Version != 2 {
		return errors.New("unsupported workflow history export version")
	}
	if !bundle.Complete || bundle.Redaction == nil || bundle.Redaction.Applied || bundle.Workflow.Status != "completed" {
		return errors.New("workflow replay requires a complete, unredacted successful history export")
	}
	if len(bundle.Events) < 2 || bundle.Workflow.Last != len(bundle.Events) {
		return errors.New("workflow history export is incomplete")
	}
	terminal := bundle.Events[len(bundle.Events)-1]
	if terminal.Type != "WorkflowCompleted" || terminal.Sequence != bundle.Workflow.Last {
		return errors.New("workflow history export is missing its recorded completion")
	}
	var completed struct {
		Output avroEnvelope `json:"output"`
	}
	var outputBlob string
	if err := json.Unmarshal(bundle.Payloads.Output.Data, &outputBlob); err != nil {
		return err
	}
	if err := json.Unmarshal(terminal.Payload, &completed); err != nil {
		return err
	}
	if !bundle.Payloads.Output.Available || bundle.Payloads.Output.Codec != "avro" ||
		completed.Output.Codec != "avro" || outputBlob == "" || outputBlob != completed.Output.Blob {
		return errors.New("workflow history export has an inconsistent Avro completion")
	}
	if _, err := avro.DecodeBlob(outputBlob); err != nil {
		return err
	}
	if !bundle.Payloads.Arguments.Available {
		return errors.New("workflow history export is missing its input")
	}
	input, err := decodeSingleArgument(bundle.Payloads.Codec, bundle.Payloads.Arguments.Data)
	if err != nil {
		return err
	}
	if bundle.Workflow.StartedAt.IsZero() {
		return errors.New("workflow history export is missing its start time")
	}
	if registry == nil {
		return errors.New("workflow replay requires a registry")
	}
	declaration, err := registry.declaration()
	if err != nil {
		return err
	}
	handler, found := declaration.WorkflowHandlers[bundle.Workflow.Type]
	if !found {
		return errors.New("exported workflow type is not registered")
	}
	history := make([]historyEvent, 0, len(bundle.Events)-1)
	for _, event := range bundle.Events[:len(bundle.Events)-1] {
		event.Kind = event.Type
		history = append(history, event.historyEvent)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	replayed, _ := runWorkflowReplay(ctx, history, bundle.Workflow.StartedAt, input, handler, replayOptions{offline: true})
	if replayed.err != nil {
		return replayed.err
	}
	source := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
	if replayed.command == nil {
		return shapeMismatch(bundle.Workflow.Last, "complete_workflow", "workflow completion",
			"recorded_command_mismatch", "workflow suspended before replaying its completion", source)
	}
	if replayed.command.Type != "complete_workflow" {
		return shapeMismatch(bundle.Workflow.Last, replayed.command.Type, "complete_workflow",
			"recorded_command_mismatch", "workflow emitted a new command before its recorded completion", replayed.command.source)
	}
	if replayed.command.Result.Blob != outputBlob {
		return shapeMismatch(bundle.Workflow.Last, "workflow result", "workflow result",
			"recorded_command_detail_mismatch", "workflow result differs from its recorded completion", source)
	}
	return nil
}
