package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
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
	args := inlineSignalTestEnvelope(encodeHistoryValue(t, []any{input}))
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

	ref := durableworkflow.Signal[signalInput]("\u200badvance ")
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

func TestReferencedSignalWaitReplaysTheRecordedApplication(t *testing.T) {
	raw, err := os.ReadFile("../testdata/replay-regressions/referenced-signal-application.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		History  []historyEvent    `json:"history"`
		Objects  map[string]string `json:"objects"`
		Expected int64             `json:"expected"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || len(fixture.History) != 6 {
		t.Fatalf("invalid referenced signal fixture: %v", err)
	}
	var received signalPayload
	if err := json.Unmarshal(fixture.History[3].Payload, &received); err != nil {
		t.Fatal(err)
	}
	claim := &claimedSignal{
		Run: "run-1", ID: received.SignalID, Name: received.SignalName, Command: received.CommandID, Arguments: received.Arguments,
	}
	type signalInput struct{ Value int64 }
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, _ durableworkflow.Unit) (int64, error) {
		value, err := workflow.AwaitSignal(ctx, durableworkflow.Signal[signalInput]("input"))
		return value.Value, err
	})
	for _, tc := range []struct {
		name      string
		claim     *claimedSignal
		history   []historyEvent
		corrupt   string
		wantFault int
		wantFetch int
	}{
		{name: "live", claim: claim, history: fixture.History[:4], wantFetch: 1},
		{name: "replay", history: fixture.History, wantFetch: 2},
		{name: "corrupt application", history: fixture.History, corrupt: "ep_01M6AMBC6WGHS4SECC1QCWFC40", wantFault: 6, wantFetch: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fetches := 0
			reader := replayPayloadReader{fetchExternal: func(_ context.Context, ref transport.ExternalPayloadReference) ([]byte, error) {
				fetches++
				body := []byte(fixture.Objects[ref.ID])
				if ref.ID == tc.corrupt {
					body[0] ^= 1
				}
				return body, ref.Verify(body)
			}}
			result, abandoned := runWorkflowReplay(t.Context(), tc.history, tc.history[0].Recorded, workflowUpdateTestInput(t), handler,
				replayOptions{signal: tc.claim, reader: reader})
			if abandoned || fetches != tc.wantFetch {
				t.Fatalf("abandoned=%v, fetched %d objects, want %d", abandoned, fetches, tc.wantFetch)
			}
			if tc.wantFault != 0 {
				var fault *workflowHistoryDecodeError
				if !errors.As(result.err, &fault) || fault.sequence != tc.wantFault || result.command != nil {
					t.Fatalf("corrupt application became a replay outcome: %+v", result)
				}
				return
			}
			var output int64
			if result.err != nil || result.command == nil || result.command.Result == nil ||
				decodeTestResult(result.command.Result.Blob, &output) != nil || output != fixture.Expected {
				t.Fatalf("verified signal result = %d, replay error %v", output, result.err)
			}
		})
	}
}

type decodeRecoveryFailure struct {
	Sequence   int
	Reason     string
	CodecError string `json:"codec_error"`
}

func pinnedSignalDecodeFault(t *testing.T) (string, decodeRecoveryFailure, avroEnvelope) {
	t.Helper()
	const expectedDigest = "14870e1ce672fe54ff26c3bb57ec6401152bdb019c1385ebc07350cc5d451852"
	data, err := os.ReadFile("testdata/payload-decode-recovery-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	if digest := fmt.Sprintf("%x", sha256.Sum256(data)); digest != expectedDigest {
		t.Fatalf("pinned decode corpus digest = %s, want %s", digest, expectedDigest)
	}
	var matrix struct {
		Cases []struct {
			ID            string
			ExpectedFault struct {
				Event   string `json:"event_type"`
				Failure decodeRecoveryFailure
			} `json:"expected_fault"`
			Repair struct {
				Payload avroEnvelope `json:"recovered_payload"`
			}
		}
	}
	if err := json.Unmarshal(data, &matrix); err != nil {
		t.Fatal(err)
	}
	for _, entry := range matrix.Cases {
		if entry.ID == "signal_input" {
			return entry.ExpectedFault.Event, entry.ExpectedFault.Failure, entry.Repair.Payload
		}
	}
	t.Fatal("pinned decode corpus has no signal input case")
	return "", decodeRecoveryFailure{}, avroEnvelope{}
}

func decodeRecoveryCodecError(err error) string {
	var codecError *avro.Error
	if errors.As(err, &codecError) && codecError.Code == avro.CodeUnsupportedValueType {
		// The decoder's kind-mismatch message distinguishes this from a Go
		// type with no Avro mapping, which uses the same native error code.
		if kinds, ok := strings.CutPrefix(codecError.Message, "cannot decode Avro "); ok && strings.Contains(kinds, " into ") {
			return "value_kind_mismatch"
		}
	}
	return ""
}

func TestDecodeRecoveryKeepsOtherCodecErrorsDistinct(t *testing.T) {
	_, unsupported := avro.ValueOf(make(chan int))
	for _, test := range []struct {
		name string
		err  error
		code avro.Code
	}{
		{name: "unsupported mapping", err: unsupported, code: avro.CodeUnsupportedValueType},
		{name: "integer overflow", err: avro.Long(128).Decode(new(int8)), code: avro.CodeIntegerOverflow},
		{name: "array length", err: avro.Array(avro.String("one")).Decode(new([2]string)), code: avro.CodeUnsupportedValueType},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !errors.Is(test.err, &avro.Error{Code: test.code}) {
				t.Fatalf("expected native codec error %s, got %v", test.code, test.err)
			}
			if got := decodeRecoveryCodecError(test.err); got != "" {
				t.Fatalf("normalized %v as %q, want no value-kind classification", test.err, got)
			}
		})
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
			Event string
			decodeRecoveryFailure
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.History) != 6 {
		t.Fatalf("invalid recorded signal fixture: %v", err)
	}
	sharedEvent, sharedFailure, sharedPayload := pinnedSignalDecodeFault(t)
	var applied struct {
		Value avroEnvelope `json:"value"`
	}
	if err := json.Unmarshal(fixture.History[5].Payload, &applied); err != nil {
		t.Fatal(err)
	}
	if fixture.Expected.Event != sharedEvent || fixture.Expected.decodeRecoveryFailure != sharedFailure || !reflect.DeepEqual(applied.Value, sharedPayload) {
		t.Fatal("recorded signal fixture differs from the pinned shared case")
	}
	type incompatibleInput struct {
		Zero int64  `json:"0"`
		One  string `json:"1"`
	}
	ref := durableworkflow.Signal[incompatibleInput]("input")
	callback := func(ctx workflow.Context, _ durableworkflow.Unit) (incompatibleInput, error) {
		return workflow.AwaitSignal(ctx, ref)
	}
	handler := bindHandler(RegistrationSite{}, callback)
	input, err := avro.Marshal(durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	assertFault := func(t *testing.T, err error) {
		t.Helper()
		var fault *workflowHistoryDecodeError
		if !errors.As(err, &fault) || fault.event != sharedEvent {
			t.Fatalf("expected a decode fault from %s, got %v", sharedEvent, err)
		}
		got := decodeRecoveryFailure{Sequence: fault.sequence, Reason: fault.reason, CodecError: decodeRecoveryCodecError(err)}
		if got != sharedFailure {
			t.Fatalf("normalized fault = %+v, want %+v (%v)", got, sharedFailure, err)
		}
	}
	t.Run("offline replay", func(t *testing.T) {
		result, abandoned := runWorkflowReplay(t.Context(), fixture.History, fixture.History[1].Recorded, input, handler, replayOptions{offline: true})
		if abandoned || result.command != nil {
			t.Fatalf("recorded signal mismatch produced command=%+v, abandoned=%t", result.command, abandoned)
		}
		assertFault(t, result.err)
	})
	t.Run("live workflow claim", func(t *testing.T) {
		claim := newWorkflowClaimFixture(t)
		claim.Events, claim.LastSequence = fixture.History[:4], 4
		claim.Clock.Start = fixture.History[1].Recorded
		var received signalPayload
		if err := json.Unmarshal(claim.Events[3].Payload, &received); err != nil {
			t.Fatal(err)
		}
		claim.claimedSignal = claimedSignal{ResumeKind: "workflow_signal", ID: received.SignalID,
			Name: received.SignalName, Command: received.CommandID, Arguments: received.Arguments}
		var reports atomic.Int32
		registration := newWorkflowTaskHTTPWorker(t, callback, func(w http.ResponseWriter, request *http.Request) {
			switch request.URL.Path {
			case workflowTaskPath + "/poll":
				writeWorkflowClaimFixture(w, claim)
			case workflowFixturePath + "/fail":
				reports.Add(1)
				var report struct {
					workflowFence
					Failure workflowTaskFailure `json:"failure"`
				}
				if err := json.NewDecoder(request.Body).Decode(&report); err != nil || report.workflowFence != claim.workflowFence ||
					report.Failure.Sequence != sharedFailure.Sequence || report.Failure.Reason != sharedFailure.Reason {
					t.Errorf("unexpected fenced signal decode report: %+v, %v", report, err)
				}
				_, _ = io.WriteString(w, `{"recorded":true}`)
			default:
				t.Errorf("unexpected workflow route %s", request.URL.Path)
				w.WriteHeader(http.StatusNotFound)
			}
		})
		worked, err := registration.RunOneWorkflow(t.Context())
		if !worked || reports.Load() != 1 {
			t.Fatalf("workflow claim worked=%t, reports=%d, error=%v", worked, reports.Load(), err)
		}
		assertFault(t, err)
	})
}
