package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/avro"
	"github.com/durable-workflow/sdk-go/workflow"
)

func TestRunOneWorkflowReportsSignalWaitIdentityMismatch(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.Events = append(claim.Events, historyEvent{
		Sequence: 3, Kind: "SignalWaitOpened", Recorded: claim.Clock.Start,
		Payload: json.RawMessage(`{"sequence":1,"signal_name":"approved","signal_wait_id":"wait-1"}`),
	})
	claim.LastSequence = 3
	var reports atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		_, err := workflow.AwaitSignal(ctx, durableworkflow.Signal[durableworkflow.Unit]("confirmed"))
		return "", err
	}, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reports.Add(1)
			var report struct {
				workflowFence
				Failure struct {
					Type    string `json:"type"`
					Message string `json:"message"`
					Reason  string `json:"reason"`
				} `json:"failure"`
			}
			err := json.NewDecoder(request.Body).Decode(&report)
			if err != nil || report.workflowFence != claim.workflowFence ||
				report.Failure.Type != "GoWorkflowTaskFailure" ||
				report.Failure.Message != "Go workflow command does not match history" ||
				report.Failure.Reason != "signal_wait_identity_mismatch" {
				t.Errorf("unexpected signal identity report: %+v, %v", report, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	recorder := &metricRecorder{}
	registration.metrics = recorder
	worked, err := registration.RunOneWorkflow(t.Context())
	var mismatch *ShapeMismatch
	if !worked || reports.Load() != 1 || !errors.As(err, &mismatch) || mismatch.Reason != "signal_wait_identity_mismatch" {
		t.Fatalf("signal wait mismatch worked=%t reports=%d err=%v", worked, reports.Load(), err)
	}
	assertTaskMetric(t, recorder, "workflow", "failed")
}

func TestWorkflowSignalNeedsTheClaimOrItsAppliedHistory(t *testing.T) {
	type signalInput struct{ Value int64 }
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	receive := start.Add(time.Second)
	input := signalInput{Value: 9007199254740993}
	args := avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{input})}
	value := avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, input)}
	event := func(kind string, i int, at time.Time, payload any) historyEvent {
		t.Helper()
		b, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return historyEvent{Sequence: i, Kind: kind, Recorded: at, Payload: b}
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"},
		{Sequence: 2, Kind: "WorkflowStarted"},
		event("SignalWaitOpened", 3, start, map[string]any{"sequence": 1, "signal_name": "advance", "signal_wait_id": "wait-1"}),
		event("SignalReceived", 4, receive, map[string]any{
			"signal_id": "signal-1", "signal_name": "advance", "signal_wait_id": "wait-1", "workflow_command_id": "command-1",
			"workflow_run_id": "run-1", "workflow_instance_id": "instance-1", "arguments": args,
		}),
		event("MessageCursorAdvanced", 5, receive.Add(time.Second), map[string]any{
			"stream_key": "instance:instance-1", "previous_position": 0, "new_position": 1,
		}),
		event("SignalApplied", 6, receive.Add(time.Second), map[string]any{
			"sequence": 1, "signal_id": "signal-1", "signal_name": "advance", "signal_wait_id": "wait-1",
			"workflow_command_id": "command-1", "value": value,
		}),
	}

	ref := durableworkflow.Signal[signalInput]("advance")
	wfInput, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (signalInput, error) {
		got, err := workflow.AwaitSignal(ctx, ref)
		if err == nil && !ctx.Now().Equal(receive) {
			return signalInput{}, errors.New("signal incorrectly changed its replay time")
		}
		return got, err
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	replay := func(events []historyEvent, signal *claimedSignal) replayResult {
		got, abandoned := runWorkflowReplay(ctx, events, start, wfInput, handler, replayOptions{signal: signal})
		if abandoned {
			t.Fatal("fixture abandoned its coroutine")
		}
		return got
	}
	opened := replay(history[:2], nil)
	if opened.err != nil || opened.command == nil || opened.command.Type != "open_signal_wait" || opened.command.SignalName != "advance" {
		t.Fatalf("first wait produced %+v", opened)
	}
	unclaimed := replay(history[:4], nil)
	if unclaimed.err != nil || unclaimed.command != nil {
		t.Fatalf("received signal without claim advanced the workflow: %+v", unclaimed)
	}
	claim := &claimedSignal{Run: "run-1", Name: "advance", ID: "signal-1", Command: "command-1", Arguments: args}
	live := replay(history[:4], claim)
	offline := replay(history, nil)
	if live.err != nil || offline.err != nil || live.command == nil || !reflect.DeepEqual(live.command, offline.command) {
		t.Fatalf("live and offline results differ: %+v and %+v", live, offline)
	}
	var got signalInput
	if err := decodeTestResult(live.command.Result.Blob, &got); err != nil || got != input {
		t.Fatalf("signal input = %+v, %v", got, err)
	}
	wrongRef := durableworkflow.Signal[struct{ Value string }]("advance")
	wrong := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		_, _ = workflow.AwaitSignal(ctx, wrongRef)
		return "ignored the conversion failure", nil
	})
	refused, abandoned := runWorkflowReplay(ctx, history[:4], start, wfInput, wrong, replayOptions{signal: claim})
	var fault *workflowHistoryDecodeError
	if abandoned || refused.command != nil || !errors.As(refused.err, &fault) || fault.reason != "payload_type_mismatch" || fault.sequence != 4 {
		t.Fatalf("wrong Go signal destination produced %+v, abandoned=%t", refused, abandoned)
	}
	claim.ID = "unrelated-signal"
	if bad := replay(history[:4], claim); bad.err == nil || bad.command != nil {
		t.Fatalf("mismatched claim advanced the workflow: %+v", bad)
	}
}

func TestRecordedSignalDecodeFaultIdentifiesOriginalReceipt(t *testing.T) {
	data, err := os.ReadFile("../testdata/replay-regressions/recorded-signal-decode-receipt.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		History  []historyEvent
		Expected struct {
			Event      string
			Sequence   int
			Reason     string
			CodecError avro.Code `json:"codec_error"`
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 6 {
		t.Fatalf("invalid recorded signal fixture: %v", err)
	}
	type incompatibleInput struct {
		Zero int64  `json:"0"`
		One  string `json:"1"`
	}
	ref := durableworkflow.Signal[incompatibleInput]("input")
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (incompatibleInput, error) {
		return workflow.AwaitSignal(ctx, ref)
	})
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	result, abandoned := runWorkflowReplay(t.Context(), fixture.History, fixture.History[1].Recorded, input, handler, replayOptions{offline: true})
	var fault *workflowHistoryDecodeError
	if abandoned || result.command != nil || !errors.As(result.err, &fault) ||
		fault.event != fixture.Expected.Event || fault.sequence != fixture.Expected.Sequence || fault.reason != fixture.Expected.Reason ||
		!errors.Is(result.err, &avro.Error{Code: fixture.Expected.CodecError}) {
		t.Fatalf("recorded signal mismatch returned %v, command=%+v, abandoned=%t", result.err, result.command, abandoned)
	}
}
