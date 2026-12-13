package worker

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/workflow"
)

const nativeSagaExport = "testdata/native-3.35.0-saga-compensation-export.json"
const nativeSagaExportSHA256 = "0cb478febd8ebd403fb5b850d9890a7c7be6d6ccb358cdaf5fa23ea0c71bd795"

func TestReplayPublishedNativeSagaAfterChildFailure(t *testing.T) {
	data, err := os.ReadFile(nativeSagaExport)
	if err != nil {
		t.Fatal(err)
	}
	registry := &Registry{}
	parent := durableworkflow.Workflow[durableworkflow.Unit, map[string]string]("saga-compensation")
	child := durableworkflow.Workflow[durableworkflow.Unit, string]("release-replay.failing-child")
	// The published Rust writer used strings for the activity and signal
	// inputs. Dispatch those exact wire shapes through the shared matcher.
	callActivity := func(ctx workflow.Context, name, value string) (string, error) {
		blob, err := avro.EncodeBlob(avro.Array(avro.String(value)))
		if err != nil {
			return "", err
		}
		var result string
		err = workflowcontext.CallActivity(workflowcontext.Context(ctx), name, blob, workflowcontext.ActivityOptions{}, &result, workflowcontext.Source{})
		return result, err
	}
	err = RegisterWorkflow(registry, parent, func(ctx workflow.Context, _ durableworkflow.Unit) (map[string]string, error) {
		_, err := workflow.CallChildWorkflow(ctx, child, durableworkflow.Unit{})
		var failure *durableworkflow.ChildWorkflowError
		var cause *durableworkflow.ApplicationError
		if !errors.As(err, &failure) || failure.ClosedReason != "failed" ||
			!errors.As(err, &cause) || cause.Type != "RustWorkflowError" {
			return nil, fmt.Errorf("expected the recorded child application failure: %v", err)
		}
		result, err := callActivity(ctx, "release-replay.echo", "compensated")
		if err != nil {
			return nil, err
		}
		var resume string
		if err := workflowcontext.AwaitSignal(workflowcontext.Context(ctx), "resume", &resume, workflowcontext.Source{}); err != nil {
			return nil, err
		}
		result, err = callActivity(ctx, "release-replay.after-checkpoint", result)
		if err != nil {
			return nil, err
		}
		return map[string]string{"outcome": result}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), registry, data); err != nil {
		t.Fatal(err)
	}
}

// TestReplayPublishedNativeSagaWithSagaHelper writes the same workflow with
// workflow.Saga. The recorded Rust history replays unchanged, so the helper
// adds no command or history of its own.
func TestReplayPublishedNativeSagaWithSagaHelper(t *testing.T) {
	data, err := os.ReadFile(nativeSagaExport)
	if err != nil {
		t.Fatal(err)
	}
	for _, options := range []workflow.SagaOptions{{}, {ContinueOnError: true}} {
		registry := &Registry{}
		parent := durableworkflow.Workflow[durableworkflow.Unit, map[string]string]("saga-compensation")
		child := durableworkflow.Workflow[durableworkflow.Unit, string]("release-replay.failing-child")
		callActivity := func(ctx workflow.Context, name, value string) (string, error) {
			blob, err := avro.EncodeBlob(avro.Array(avro.String(value)))
			if err != nil {
				return "", err
			}
			var result string
			err = workflowcontext.CallActivity(workflowcontext.Context(ctx), name, blob, workflowcontext.ActivityOptions{}, &result, workflowcontext.Source{})
			return result, err
		}
		compensations := 0
		err = RegisterWorkflow(registry, parent, func(ctx workflow.Context, _ durableworkflow.Unit) (map[string]string, error) {
			saga := workflow.NewSaga(options)
			var result string
			saga.AddCompensation("release-replay.echo", func(ctx workflow.Context) error {
				compensations++
				var err error
				result, err = callActivity(ctx, "release-replay.echo", "compensated")
				return err
			})
			_, forward := workflow.CallChildWorkflow(ctx, child, durableworkflow.Unit{})
			if forward == nil {
				return nil, errors.New("expected the recorded child failure")
			}
			err := saga.Compensate(ctx, forward)
			var failure *durableworkflow.ChildWorkflowError
			var cause *durableworkflow.ApplicationError
			if err != forward || !errors.As(err, &failure) || failure.ClosedReason != "failed" ||
				!errors.As(err, &cause) || cause.Type != "RustWorkflowError" || result != "compensated" {
				return nil, fmt.Errorf("expected the compensated child application failure: %v", err)
			}
			var resume string
			if err := workflowcontext.AwaitSignal(workflowcontext.Context(ctx), "resume", &resume, workflowcontext.Source{}); err != nil {
				return nil, err
			}
			result, err = callActivity(ctx, "release-replay.after-checkpoint", result)
			if err != nil {
				return nil, err
			}
			return map[string]string{"outcome": result}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := ReplayExport(t.Context(), registry, data); err != nil {
			t.Fatalf("replay with %+v: %v", options, err)
		}
		if compensations != 1 {
			t.Fatalf("replay ran the compensation %d times", compensations)
		}
	}
}

type nativeSagaChild struct {
	CallID     string `json:"child_call_id"`
	LinkID     string `json:"workflow_link_id"`
	InstanceID string `json:"child_workflow_instance_id"`
	RunID      string `json:"child_workflow_run_id"`
	Type       string `json:"child_workflow_type"`
}

func TestPublishedNativeSagaFixtureWireContract(t *testing.T) {
	data, err := os.ReadFile(nativeSagaExport)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", sha256.Sum256(data)); got != nativeSagaExportSHA256 {
		t.Fatalf("saga export digest = %s, want %s", got, nativeSagaExportSHA256)
	}
	var fixture struct {
		Schema   string                 `json:"schema"`
		Complete bool                   `json:"history_complete"`
		Events   []exportedHistoryEvent `json:"history_events"`
		Workflow struct {
			ID     string `json:"instance_id"`
			Run    string `json:"run_id"`
			Type   string `json:"workflow_type"`
			Status string `json:"status"`
			Queue  string `json:"queue"`
		} `json:"workflow"`
		Payloads struct {
			Codec     string          `json:"codec"`
			Arguments exportedPayload `json:"arguments"`
			Output    exportedPayload `json:"output"`
		} `json:"payloads"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	const queue = "cross-release-replay"
	if fixture.Schema != "durable-workflow.v2.history-export" || !fixture.Complete ||
		fixture.Workflow.ID != "saga-compensation-e7b8064d7b" || fixture.Workflow.Run != "01M8Y2QCHSXFA9FHZAV2BEW78R" ||
		fixture.Workflow.Type != "saga-compensation" || fixture.Workflow.Status != "completed" || fixture.Workflow.Queue != queue {
		t.Fatalf("unexpected saga run: %+v", fixture.Workflow)
	}
	wantTypes := []string{
		"StartAccepted", "WorkflowStarted", "ChildWorkflowScheduled", "ChildRunStarted", "ChildRunFailed",
		"ActivityScheduled", "ActivityStarted", "ActivityCompleted", "SignalWaitOpened", "SignalReceived",
		"MessageCursorAdvanced", "SignalApplied", "ActivityScheduled", "ActivityStarted", "ActivityCompleted",
		"WorkflowCompleted",
	}
	if len(fixture.Events) != len(wantTypes) {
		t.Fatalf("saga event count = %d, want %d", len(fixture.Events), len(wantTypes))
	}
	for index, event := range fixture.Events {
		if event.Sequence != index+1 || event.Type != wantTypes[index] {
			t.Fatalf("saga event %d = %s at %d, want %s", index+1, event.Type, event.Sequence, wantTypes[index])
		}
	}
	if !fixture.Payloads.Arguments.Available || fixture.Payloads.Codec != "avro" {
		t.Fatal("saga export lost its Avro input")
	}
	var entryBlob string
	if err := json.Unmarshal(fixture.Payloads.Arguments.Data, &entryBlob); err != nil {
		t.Fatal(err)
	}
	checkSagaValue(t, avroEnvelope{Codec: "avro", Blob: entryBlob}, avro.Array())
	checkSagaChild(t, fixture.Events[2:5])
	checkSagaActivity(t, fixture.Events[5:8], "release-replay.echo", "01M8Y2QCKA699QQWGFKWFX2BFW", queue, 2)
	checkSagaResume(t, fixture.Events[8:12])
	checkSagaActivity(t, fixture.Events[12:15], "release-replay.after-checkpoint", "01M8Y2QCVH7788AWQXB67EF9KK", queue, 4)

	var terminal struct {
		Output avroEnvelope `json:"output"`
	}
	var outputBlob string
	if err := json.Unmarshal(fixture.Events[15].Payload, &terminal); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(fixture.Payloads.Output.Data, &outputBlob); err != nil {
		t.Fatal(err)
	}
	if fixture.Payloads.Output.Codec != "avro" || !fixture.Payloads.Output.Available || outputBlob != terminal.Output.Blob {
		t.Fatal("exported saga result differs from its terminal event")
	}
	checkSagaValue(t, terminal.Output, avro.Map(map[string]avro.Value{"outcome": avro.String("compensated")}))
}

func checkSagaChild(t *testing.T, events []exportedHistoryEvent) {
	t.Helper()
	want := nativeSagaChild{
		CallID: "01M8Y2QCJ8DCA62R0G5Y5HS7DY", LinkID: "01M8Y2QCJ8DCA62R0G5Y5HS7DY",
		InstanceID: "01M8Y2QCJ8DCA62R0G5Y5HS7DW", RunID: "01M8Y2QCJ8DCA62R0G5Y5HS7DX",
		Type: "release-replay.failing-child",
	}
	for _, event := range events {
		var row struct {
			nativeSagaChild
			Sequence           int             `json:"sequence"`
			RunNumber          int             `json:"child_run_number"`
			ParentClosePolicy  string          `json:"parent_close_policy"`
			CancellationPolicy string          `json:"cancellation_policy"`
			Arguments          json.RawMessage `json:"arguments"`
			Status             string          `json:"child_status"`
			ClosedReason       string          `json:"closed_reason"`
			Category           string          `json:"failure_category"`
			FailureID          string          `json:"failure_id"`
			Type               string          `json:"exception_type"`
			Message            string          `json:"message"`
		}
		if err := json.Unmarshal(event.Payload, &row); err != nil {
			t.Fatal(err)
		}
		if row.nativeSagaChild != want || row.Sequence != 1 {
			t.Fatalf("%s lost the original child link, run or command sequence", event.Type)
		}
		switch event.Type {
		case "ChildWorkflowScheduled":
			if len(row.Arguments) != 0 || row.ParentClosePolicy != "abandon" || row.CancellationPolicy != "abandon" {
				t.Fatal("recorded child start has a different wire shape")
			}
		case "ChildRunStarted":
			if row.RunNumber != 1 {
				t.Fatal("the child must start on run number 1")
			}
		case "ChildRunFailed":
			if row.RunNumber != 1 || row.Status != "failed" || row.ClosedReason != "failed" ||
				row.Category != "application" || row.FailureID != "01M8Y2QCJR57NDSFD5HG3AXKC4" ||
				row.Type != "RustWorkflowError" || row.Message != "worker loop error: fixture child failure" {
				t.Fatal("recorded child failure changed")
			}
		}
	}
}

func checkSagaActivity(t *testing.T, events []exportedHistoryEvent, name, executionID, queue string, sequence int) {
	t.Helper()
	for _, event := range events {
		var row struct {
			Name     string `json:"activity_type"`
			ID       string `json:"activity_execution_id"`
			Sequence int    `json:"sequence"`
			Activity struct {
				Arguments avroEnvelope `json:"arguments"`
				Queue     string       `json:"queue"`
				Local     bool         `json:"local_activity"`
			} `json:"activity"`
			Result avroEnvelope `json:"result"`
		}
		if err := json.Unmarshal(event.Payload, &row); err != nil {
			t.Fatal(err)
		}
		if row.Name != name || row.ID != executionID || row.Sequence != sequence ||
			row.Activity.Queue != queue || row.Activity.Local {
			t.Fatalf("%s lost the recorded activity identity or routing", event.Type)
		}
		checkSagaValue(t, row.Activity.Arguments, avro.Array(avro.String("compensated")))
		if event.Type == "ActivityCompleted" {
			checkSagaValue(t, row.Result, avro.String("compensated"))
		}
	}
}

func checkSagaResume(t *testing.T, events []exportedHistoryEvent) {
	t.Helper()
	const waitID = "01M8Y2QCMGZ28TR9Y6BRTQYS6F"
	const signalID = "01M8Y2QCTSEMCD2AS41YYCAJPJ"
	for _, event := range events {
		if event.Type == "MessageCursorAdvanced" {
			continue
		}
		var row struct {
			Name      string       `json:"signal_name"`
			WaitID    string       `json:"signal_wait_id"`
			SignalID  string       `json:"signal_id"`
			Sequence  int          `json:"sequence"`
			Arguments avroEnvelope `json:"arguments"`
			Value     avroEnvelope `json:"value"`
		}
		if err := json.Unmarshal(event.Payload, &row); err != nil {
			t.Fatal(err)
		}
		if row.Name != "resume" || row.WaitID != waitID {
			t.Fatal("resume signal belongs to a different wait")
		}
		switch event.Type {
		case "SignalWaitOpened":
			if row.Sequence != 3 {
				t.Fatal("the resume checkpoint must keep command sequence 3")
			}
		case "SignalReceived":
			if row.SignalID != signalID {
				t.Fatal("received the wrong resume signal")
			}
			checkSagaValue(t, row.Arguments, avro.Array(avro.String("signal-result")))
		case "SignalApplied":
			if row.SignalID != signalID || row.Sequence != 3 {
				t.Fatal("the recorded resume signal did not resolve its original command")
			}
			checkSagaValue(t, row.Value, avro.String("signal-result"))
		}
	}
}

func checkSagaValue(t *testing.T, envelope avroEnvelope, want avro.Value) {
	t.Helper()
	got, err := avro.DecodeBlob(envelope.Blob)
	if envelope.Codec != "avro" || err != nil || !got.Equal(want) {
		t.Fatalf("saga payload %v does not match the fixture value: %v", envelope, err)
	}
}

func TestNativeSagaGoEntryBinding(t *testing.T) {
	// Go's typed Unit occupies one argument slot. Use this input when a Go
	// author records the equivalent scenario, leaving the producer export intact.
	const goUnitArguments = "wwHioz3/VYAiNwwCDgAA"
	input, err := (replayPayloadReader{}).handlerArgument(t.Context(), payload.WorkflowInput, "avro", json.RawMessage(`"`+goUnitArguments+`"`), false)
	if err != nil {
		t.Fatal(err)
	}
	unit, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(input, unit) {
		t.Fatal("the Go saga entry input must be one typed Unit")
	}
}
