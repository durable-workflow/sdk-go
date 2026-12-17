package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/historyexport"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflows that recorded the Native 3.57.0 signal delivery exports in
// testdata (#306). See testdata/README.md.
type deliveryNote struct{ ID string }

type deliveryStateKey struct{}

type deliveryState struct {
	n   int
	ids []string
}

var (
	deliveryFlow   = durableworkflow.Workflow[deliveryNote, string]("live306.flow")
	deliveryInbox  = durableworkflow.Workflow[deliveryNote, string]("live306.inbox")
	deliveryPhases = durableworkflow.Workflow[deliveryNote, string]("live306.phases")
	deliveryAct    = durableworkflow.Activity[deliveryNote, string]("live306.act")
	deliverySlow   = durableworkflow.Activity[deliveryNote, string]("live306.slow")
	deliveryNoteIn = durableworkflow.Signal[deliveryNote]("note")
	deliveryMail   = durableworkflow.Signal[deliveryNote]("mail")
	deliveryBump   = durableworkflow.Update[deliveryNote, int]("bump")

	deliveryExports = map[string]string{
		"signals while the first activity runs":                  "testdata/native-3.57.0-signal-delivery-flow-export.json",
		"AwaitSignal input delivered while a timer runs":         "testdata/native-3.57.0-signal-delivery-inbox-export.json",
		"signals while an activity runs after a satisfied wait":  "testdata/native-3.57.0-signal-delivery-phases-export.json",
		"update applied in the wait before its claimed signal":   "testdata/native-3.57.0-claimed-condition-signal-update-export.json",
		"AwaitSignal input delivered during a timer, with turns": "testdata/native-3.57.0-signal-delivery-inbox-turns-export.json",
		"signals during an activity, with turns":                 "testdata/native-3.57.0-signal-delivery-phases-turns-export.json",
	}
)

func deliveryRegistry(t *testing.T) *Registry {
	t.Helper()
	var registry Registry
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	counter := func(ctx workflow.Context) (workflow.Context, *deliveryState) {
		state := &deliveryState{}
		return workflow.WithValue(ctx, deliveryStateKey{}, state), state
	}
	must(RegisterWorkflow(&registry, deliveryFlow, func(ctx workflow.Context, in deliveryNote) (string, error) {
		ctx, state := counter(ctx)
		if _, err := workflow.CallActivity(ctx, deliveryAct, in); err != nil {
			return "", err
		}
		_, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "enough", Revision: "v1"}, func() bool { return state.n >= 4 })
		return fmt.Sprintf("n=%d", state.n), err
	}))
	must(RegisterWorkflow(&registry, deliveryInbox, func(ctx workflow.Context, _ deliveryNote) (string, error) {
		if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
			return "", err
		}
		var got []string
		for range 3 {
			message, err := workflow.AwaitSignal(ctx, deliveryMail)
			if err != nil {
				return "", err
			}
			got = append(got, message.ID)
		}
		return strings.Join(got, ","), nil
	}))
	must(RegisterWorkflow(&registry, deliveryPhases, func(ctx workflow.Context, in deliveryNote) (string, error) {
		ctx, state := counter(ctx)
		if _, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "first", Revision: "v1"}, func() bool { return state.n >= 1 }); err != nil {
			return "", err
		}
		if _, err := workflow.CallActivity(ctx, deliverySlow, in); err != nil {
			return "", err
		}
		if _, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "rest", Revision: "v1"}, func() bool { return state.n >= 3 }); err != nil {
			return "", err
		}
		return strings.Join(state.ids, ","), nil
	}))
	for _, ref := range []durableworkflow.WorkflowRef[deliveryNote, string]{deliveryFlow, deliveryPhases} {
		must(RegisterSignal(&registry, ref, deliveryNoteIn, func(ctx workflow.Context, message deliveryNote) error {
			if state, ok := ctx.Value(deliveryStateKey{}).(*deliveryState); ok {
				state.n++
				state.ids = append(state.ids, message.ID)
			}
			return nil
		}))
	}
	must(RegisterSignal(&registry, deliveryInbox, deliveryMail, func(workflow.Context, deliveryNote) error { return nil }))
	must(RegisterUpdate(&registry, deliveryFlow, deliveryBump, func(ctx workflow.Context, _ deliveryNote) (int, error) {
		state, ok := ctx.Value(deliveryStateKey{}).(*deliveryState)
		if !ok {
			return 0, nil
		}
		state.n++
		return state.n, nil
	}))
	return &registry
}

func TestNativeSignalDeliveryExportsReplay(t *testing.T) {
	registry := deliveryRegistry(t)
	for name, path := range deliveryExports {
		t.Run(name, func(t *testing.T) {
			export, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), registry, export); err != nil {
				t.Fatalf("replay %s: %v", path, err)
			}
		})
	}
}

// deliveryFixture is a recorded run prepared for live workflow-task replays
// of its history prefixes.
type deliveryFixture struct {
	history  []historyEvent
	start    time.Time
	input    []byte
	handler  registeredHandler[workflow.Context]
	options  replayOptions
	receipts map[int]claimedSignal
}

func loadDeliveryFixture(t *testing.T, path string) deliveryFixture {
	t.Helper()
	return loadClaimFixture(t, path, deliveryRegistry(t))
}

// loadClaimFixture reads an export of a workflow in registry for replaying
// its signal claims.
func loadClaimFixture(t *testing.T, path string, registry *Registry) deliveryFixture {
	t.Helper()
	export, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	bundle, _, err := decodeReplayExport(export, nil)
	if err != nil {
		t.Fatal(err)
	}
	declaration, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	handler := declaration.WorkflowHandlers[bundle.Workflow.Type]
	reader := offlineTestReader()
	input, err := reader.handlerArgument(t.Context(), payload.WorkflowInput, bundle.Payloads.Codec, bundle.Payloads.Arguments.Data, handler.unitInput)
	if err != nil {
		t.Fatal(err)
	}
	fixture := deliveryFixture{
		start: bundle.Workflow.StartedAt, input: input, handler: handler, receipts: make(map[int]claimedSignal),
		options: replayOptions{
			updateHandlers: declaration.UpdateHandlers[bundle.Workflow.Type],
			signalHandlers: declaration.SignalHandlers[bundle.Workflow.Type],
			reader:         reader, readConditionClock: true, runID: bundle.Workflow.RunID,
		},
	}
	for _, event := range bundle.Events {
		event.Kind = event.Type
		event.TaskID = event.WorkflowTaskID
		fixture.history = append(fixture.history, event.historyEvent)
		if event.Type != "SignalReceived" {
			continue
		}
		var receipt signalPayload
		if err := json.Unmarshal(event.Payload, &receipt); err != nil {
			t.Fatal(err)
		}
		fixture.receipts[event.Sequence] = claimedSignal{
			ResumeKind: "workflow_signal", Name: receipt.SignalName, ID: receipt.SignalID,
			Command: receipt.CommandID, Arguments: receipt.Arguments, Run: receipt.RunID,
		}
	}
	return fixture
}

func offlineTestReader() replayPayloadReader {
	reader, err := offlineReplayReader(nil)
	if err != nil {
		panic(err)
	}
	return reader
}

func (fixture deliveryFixture) replay(t *testing.T, end int, claim *claimedSignal) replayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	options := fixture.options
	options.signal = claim
	result, abandoned := runWorkflowReplay(ctx, fixture.history[:end], fixture.start, fixture.input, fixture.handler, options)
	if abandoned {
		t.Fatal("replay abandoned its coroutine")
	}
	return result
}

// appliedSignals returns each recorded SignalApplied sequence with the
// sequence of the receipt it applies.
func (fixture deliveryFixture) appliedSignals(t *testing.T) map[int]int {
	t.Helper()
	receipts := make(map[string]int)
	applied := make(map[int]int)
	for _, event := range fixture.history {
		var identity struct {
			SignalID string `json:"signal_id"`
		}
		if err := json.Unmarshal(event.Payload, &identity); err != nil {
			t.Fatal(err)
		}
		switch event.Kind {
		case "SignalReceived":
			receipts[identity.SignalID] = event.Sequence
		case "SignalApplied":
			applied[event.Sequence] = receipts[identity.SignalID]
		}
	}
	return applied
}

// Each recorded signal application came from a workflow task that claimed the
// signal and read history up to the cursor advance before it. Replaying that
// task now produces the same command as replaying the history that records
// its completion, and never fails the task.
func TestSignalClaimWithoutAnOpenWaitMatchesItsRecordedApplication(t *testing.T) {
	for name, path := range deliveryExports {
		t.Run(name, func(t *testing.T) {
			fixture := loadDeliveryFixture(t, path)
			applications := fixture.appliedSignals(t)
			if len(applications) == 0 {
				t.Fatal("fixture records no signal application")
			}
			for applied, receipt := range applications {
				cursor := applied - 1
				if fixture.history[cursor-1].Kind != "MessageCursorAdvanced" {
					t.Fatalf("application %d has no cursor advance before it", applied)
				}
				claim := fixture.receipts[receipt]
				// The task read history up to the last event before the
				// cursor advance. A later receipt can follow the claim.
				end := cursor - 1
				for end > 0 && fixture.history[end-1].Kind == "SignalReceived" && fixture.history[end-1].Sequence > receipt {
					end--
				}
				live := fixture.replay(t, end, &claim)
				if live.err != nil {
					t.Fatalf("claim of receipt %d at history %d failed the task: %v", receipt, end, live.err)
				}
				recorded := nextCommandEnd(fixture.history, applied)
				offline := fixture.replay(t, recorded, nil)
				if offline.err != nil {
					t.Fatalf("history through %d: %v", recorded, offline.err)
				}
				if !sameCommandType(live.command, offline.command) {
					t.Fatalf("claim of receipt %d produced %+v, recorded history produced %+v", receipt, live.command, offline.command)
				}
			}
		})
	}
}

// nextCommandEnd is the history length through the events the claiming task's
// completion recorded: the application and the conditions it satisfied.
func nextCommandEnd(history []historyEvent, applied int) int {
	end := applied
	for end < len(history) && history[end].Kind == "ConditionWaitSatisfied" {
		end++
	}
	return end
}

func sameCommandType(left, right *workflowCommand) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Type == right.Type && left.Sequence == right.Sequence && reflect.DeepEqual(left.Result, right.Result)
}

// Before #306, a condition wait resolved by a live claim took the receipt's
// sequence as its close, so an update Native applied inside the wait after
// that receipt appeared to belong to no open wait. The task failed on every
// attempt and the run never closed.
func TestClaimedConditionSignalKeepsTheWaitOpenForItsUpdates(t *testing.T) {
	fixture := loadDeliveryFixture(t, deliveryExports["update applied in the wait before its claimed signal"])
	if fixture.history[18].Kind != "UpdateApplied" || fixture.history[9].Kind != "SignalReceived" {
		t.Fatal("fixture lost its update-inside-the-wait shape")
	}
	claim := fixture.receipts[10]
	live := fixture.replay(t, 21, &claim)
	if live.err != nil || live.command == nil || live.command.Type != "complete_workflow" {
		t.Fatalf("claimed signal after an applied update produced %+v", live)
	}
	var result string
	if err := decodeTestResult(live.command.Result.Blob, &result); err != nil || result != "n=4" {
		t.Fatalf("result = %q, %v", result, err)
	}
}

func TestSignalDeliveryRefusesChangedHistory(t *testing.T) {
	registry := deliveryRegistry(t)
	export, err := os.ReadFile(deliveryExports["AwaitSignal input delivered while a timer runs"])
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(events []map[string]any)
		want string
	}{
		{name: "application without its cursor advance", want: "has no input cursor", edit: func(events []map[string]any) {
			events[6]["type"] = "RepairRequested"
		}},
		{name: "cursor on another stream", want: "input cursor does not match", edit: func(events []map[string]any) {
			events[6]["payload"].(map[string]any)["stream_key"] = "instance:another"
		}},
		{name: "applied value differs from the receipt", want: "differs from its receipt", edit: func(events []map[string]any) {
			applied := events[7]["payload"].(map[string]any)
			applied["value"] = events[9]["payload"].(map[string]any)["value"]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := editPortableEvents(t, export, tc.edit)
			err := ReplayExport(t.Context(), registry, changed)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("changed history replayed with %v, want %q", err, tc.want)
			}
		})
	}
}

func editPortableEvents(t *testing.T, export []byte, edit func([]map[string]any)) []byte {
	t.Helper()
	decoded, err := historyexport.Decode(export)
	if err != nil {
		t.Fatal(err)
	}
	bundle := decoded.(map[string]any)
	body := bundle["replay_body"].(map[string]any)
	raw := body["history_events"].([]any)
	events := make([]map[string]any, len(raw))
	for i, event := range raw {
		events[i] = event.(map[string]any)
	}
	edit(events)
	// Seal the edited body again so replay reaches the history checks.
	integrity := bundle["integrity"].(map[string]any)
	delete(bundle, "integrity")
	canonical, err := historyexport.EncodeCanonical(bundle)
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(canonical)
	integrity["checksum"] = hex.EncodeToString(checksum[:])
	bundle["integrity"] = integrity
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	return changed
}
