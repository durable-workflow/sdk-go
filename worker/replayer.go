package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"strings"
	"time"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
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

const defaultReplayBundleLimit = 64 << 20
const defaultReplayTimeout = 30 * time.Second

// ReplayOptions controls offline replay limits. A zero MaxBundleBytes uses
// the default maximum of 64 MiB per export.
type ReplayOptions struct {
	MaxBundleBytes int64
	// ExternalPayloads supplies the exact stored bytes of referenced activity
	// results, keyed by runtime reference ID. Keep the map and its slices
	// unchanged while replay runs. Replay does not make network requests.
	ExternalPayloads map[string][]byte
	// ConditionBindings associate recorded predicates with equivalent Go
	// predicates for this offline replay. Each binding matches one occurrence
	// and its recorded fingerprint.
	ConditionBindings []ReplayConditionBinding
}

// ReplayConditionBinding identifies the same condition in two workflow
// implementations. GoOccurrence is the zero-based ordinal of the call to
// workflow.AwaitCondition, including calls that resolve immediately.
// GoRevision is the revision passed to workflow.AwaitCondition.
type ReplayConditionBinding struct {
	WorkflowType        string
	Key                 string
	GoRevision          string
	GoOccurrence        uint64
	RecordedFingerprint string
	RecordedOccurrence  string
}

// ExportTooLarge reports an export that exceeds the configured byte limit.
// File is set when replaying a directory.
type ExportTooLarge struct {
	File  string
	Limit int64
}

func (err *ExportTooLarge) Error() string {
	if err.File != "" {
		return fmt.Sprintf("export_too_large: history export %q exceeds %d bytes", err.File, err.Limit)
	}
	return fmt.Sprintf("export_too_large: history export exceeds %d bytes", err.Limit)
}

// ReplayDirectory replays the JSON bundles in the root of a filesystem in
// filename order. For a local directory, open it with os.OpenRoot and pass its
// FS to keep resolution within that directory. Each bundle has the limits
// documented by ReplayExport. The first error includes the bundle name.
func ReplayDirectory(ctx context.Context, registry *Registry, directory fs.FS, options ...ReplayOptions) error {
	if directory == nil {
		return errors.New("workflow replay requires a directory")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	limit, err := replayBundleLimit(options)
	if err != nil {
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
		bundle, err := readReplayBundle(directory, name, limit)
		if err != nil {
			return err
		}
		if err := replayExport(ctx, registry, bundle, options); err != nil {
			return fmt.Errorf("replay history export %q: %w", name, err)
		}
	}
	if !found {
		return errors.New("workflow replay directory contains no JSON history exports")
	}
	return nil
}

func readReplayBundle(directory fs.FS, name string, limit int64) ([]byte, error) {
	file, err := directory.Open(name)
	if err != nil {
		return nil, fmt.Errorf("open history export %q: %w", name, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat history export %q: %w", name, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("history export %q is not a regular file", name)
	}
	if info.Size() > limit {
		return nil, &ExportTooLarge{File: name, Limit: limit}
	}
	bundle, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read history export %q: %w", name, err)
	}
	if int64(len(bundle)) > limit {
		return nil, &ExportTooLarge{File: name, Limit: limit}
	}
	return bundle, nil
}

func replayBundleLimit(options []ReplayOptions) (int64, error) {
	if len(options) > 1 {
		return 0, errors.New("workflow replay accepts one ReplayOptions value")
	}
	if len(options) == 0 || options[0].MaxBundleBytes == 0 {
		return defaultReplayBundleLimit, nil
	}
	limit := options[0].MaxBundleBytes
	if limit < 0 || limit == math.MaxInt64 {
		return 0, errors.New("invalid workflow replay bundle limit")
	}
	return limit, nil
}

// ReplayExport cold-replays a complete, unredacted history export using the
// same Registry and ordered command matcher as the worker. The sequential
// runtime supports ordinary successful runs with remote activities and timers.
// Tracked exports require closed turns and an application for each durable
// wait the workflow replays.
// The default input limit is 64 MiB, configurable with ReplayOptions. Replay
// uses a 30-second execution deadline when ctx has none. Verify the bundle's
// integrity before invoking replay if its origin requires validation.
func ReplayExport(ctx context.Context, registry *Registry, export []byte, options ...ReplayOptions) error {
	limit, err := replayBundleLimit(options)
	if err != nil {
		return err
	}
	if int64(len(export)) > limit {
		return &ExportTooLarge{Limit: limit}
	}
	return replayExport(ctx, registry, export, options)
}

func replayExport(ctx context.Context, registry *Registry, export []byte, options []ReplayOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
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
		Turns  json.RawMessage        `json:"workflow_task_turns"`
		Inputs json.RawMessage        `json:"workflow_task_turn_inputs"`
	}
	if err := json.Unmarshal(export, &bundle); err != nil {
		return err
	}
	if bundle.Schema != "durable-workflow.v2.history-export" || (bundle.Version != 2 && bundle.Version != 3) {
		return errors.New("unsupported workflow history export version")
	}
	var turns *replayTurnPlan
	if bundle.Version == 3 {
		turns = &replayTurnPlan{}
		if err := json.Unmarshal(bundle.Turns, &turns.projection.Turns); err != nil || len(turns.projection.Turns) == 0 {
			return errors.New("tracked workflow export requires recorded turns")
		}
		if err := json.Unmarshal(bundle.Inputs, &turns.projection.Inputs); err != nil || turns.projection.Inputs == nil {
			return errors.New("tracked workflow export requires recorded input applications")
		}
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
	recordedOutput, err := avro.DecodeBlob(outputBlob)
	if err != nil {
		return err
	}
	if !bundle.Payloads.Arguments.Available {
		return errors.New("workflow history export is missing its input")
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
	input, err := decodeHandlerArgument(bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
	if err != nil {
		return err
	}
	events := bundle.Events
	if turns == nil {
		events = events[:len(events)-1]
	}
	history := make([]historyEvent, 0, len(events))
	for _, event := range events {
		event.Kind = event.Type
		history = append(history, event.historyEvent)
	}
	var flags *replayBehaviorFlags
	if turns != nil {
		flags, err = turns.projection.completedBehaviorFlags(history)
		if err != nil {
			return err
		}
	}
	start, err := workflowStartLength(history)
	if err != nil {
		return err
	}
	redrive, err := readRedriveStart(history[start-1])
	if err != nil {
		return err
	}
	startedAt := bundle.Workflow.StartedAt
	if redrive != nil {
		startedAt = redrive.Anchor
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	execution, cancel := replayExecutionContext(ctx)
	defer cancel()
	var fetch externalPayloadFetch
	if len(options) == 1 && options[0].ExternalPayloads != nil {
		fetch = func(_ context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
			body, found := options[0].ExternalPayloads[ref.ID]
			if !found {
				return nil, errors.New("external_payload_not_found")
			}
			return body, ref.Verify(body)
		}
	}
	var conditionBindings []ReplayConditionBinding
	if len(options) == 1 {
		for _, binding := range options[0].ConditionBindings {
			if binding.WorkflowType == bundle.Workflow.Type {
				conditionBindings = append(conditionBindings, binding)
			}
		}
	}
	replayed, _ := runWorkflowReplay(execution, history, startedAt, input, handler, replayOptions{
		offline: true, behaviorFlags: flags, updateHandlers: declaration.UpdateHandlers[bundle.Workflow.Type],
		signalHandlers: declaration.SignalHandlers[bundle.Workflow.Type],
		fetchExternal:  fetch, turnPlan: turns, conditionBindings: conditionBindings, readConditionClock: true,
	})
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
		// Writers can encode equivalent Avro maps in different key orders.
		output, err := avro.DecodeBlob(replayed.command.Result.Blob)
		if err != nil {
			return err
		}
		if !output.Equal(recordedOutput) {
			return shapeMismatch(bundle.Workflow.Last, "workflow result", "workflow result",
				"recorded_command_detail_mismatch", "workflow result differs from its recorded completion", source)
		}
	}
	return nil
}

func replayExecutionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, bounded := ctx.Deadline(); bounded {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, defaultReplayTimeout)
}
