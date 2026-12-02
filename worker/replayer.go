package worker

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/internal/workflowcontext"
	"github.com/durable-workflow/sdk-go/worker/internal/failure"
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

// ReplayExport cold-replays a complete, unredacted history export using the
// same Registry and ordered command matcher as the worker. The sequential
// runtime supports successful runs and recorded classified failures.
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
	if !bundle.Complete || bundle.Redaction == nil || bundle.Redaction.Applied {
		return errors.New("workflow replay requires a complete, unredacted history export")
	}
	if len(bundle.Events) < 3 || bundle.Workflow.Last != len(bundle.Events) {
		return errors.New("workflow history export is incomplete")
	}
	terminal := bundle.Events[len(bundle.Events)-1]
	if terminal.Sequence != bundle.Workflow.Last {
		return errors.New("workflow history export is missing its recorded outcome")
	}
	recorded, err := readTerminalCommand(bundle.Workflow.Status, terminal, bundle.Payloads.Output)
	if err != nil {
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
	replayed, _ := replayWorkflow(ctx, history, bundle.Workflow.StartedAt, input, handler, nil, nil)
	if replayed.err != nil {
		return replayed.err
	}
	source := workflowcontext.Source{File: handler.site.File, Line: handler.site.Line}
	if replayed.command == nil {
		return shapeMismatch(bundle.Workflow.Last, "pending workflow", recorded.Type,
			"recorded_command_mismatch", "workflow suspended before replaying its recorded outcome", source)
	}
	if replayed.command.Type != recorded.Type {
		if replayed.command.source.File != "" {
			source = replayed.command.source
		}
		return shapeMismatch(bundle.Workflow.Last, replayed.command.Type, recorded.Type,
			"recorded_command_mismatch", "workflow command differs from its recorded outcome", source)
	}
	if replayed.command.Message != recorded.Message ||
		!reflect.DeepEqual(replayed.command.Result, recorded.Result) ||
		!reflect.DeepEqual(replayed.command.Exception, recorded.Exception) ||
		!reflect.DeepEqual(replayed.command.NonRetryable, recorded.NonRetryable) {
		return shapeMismatch(bundle.Workflow.Last, replayed.command.Type, recorded.Type,
			"recorded_command_detail_mismatch", "workflow result or failure differs from its recorded outcome", source)
	}
	return nil
}

func readTerminalCommand(status string, terminal exportedHistoryEvent, output exportedPayload) (workflowCommand, error) {
	switch {
	case status == "completed" && terminal.Type == "WorkflowCompleted":
		var event struct {
			Output avroEnvelope `json:"output"`
		}
		if err := json.Unmarshal(terminal.Payload, &event); err != nil {
			return workflowCommand{}, err
		}
		var blob string
		if err := json.Unmarshal(output.Data, &blob); err != nil {
			return workflowCommand{}, err
		}
		if !output.Available || output.Codec != "avro" || event.Output.Codec != "avro" || blob == "" || blob != event.Output.Blob {
			return workflowCommand{}, errors.New("workflow history export has an inconsistent Avro completion")
		}
		if _, err := avro.DecodeBlob(blob); err != nil {
			return workflowCommand{}, err
		}
		return workflowCommand{Type: "complete_workflow", Result: &event.Output}, nil
	case status == "failed" && terminal.Type == "WorkflowFailed":
		return readTerminalFailure(terminal)
	default:
		return workflowCommand{}, errors.New("workflow history export has an unsupported run outcome")
	}
}

func readTerminalFailure(terminal exportedHistoryEvent) (workflowCommand, error) {
	var event struct {
		Type         string `json:"exception_type"`
		Message      string `json:"message"`
		NonRetryable *bool  `json:"non_retryable"`
		Exception    struct {
			Details *failure.Details `json:"details"`
		} `json:"exception"`
	}
	if err := json.Unmarshal(terminal.Payload, &event); err != nil {
		return workflowCommand{}, err
	}
	if event.Type == "" || event.Message == "" || event.NonRetryable == nil {
		return workflowCommand{}, errors.New("workflow export is missing its classified failure")
	}
	if details := event.Exception.Details; details != nil {
		if details.Codec != "avro" {
			return workflowCommand{}, errors.New("workflow failure details require the Avro codec")
		}
		if _, err := avro.DecodeBlob(details.Blob); err != nil {
			return workflowCommand{}, err
		}
	}
	application := failure.Application{
		Type: event.Type, Message: event.Message, NonRetryable: *event.NonRetryable, Details: event.Exception.Details,
	}
	return workflowCommand{
		Type: "fail_workflow", Message: event.Message, Exception: &application, NonRetryable: event.NonRetryable,
	}, nil
}
