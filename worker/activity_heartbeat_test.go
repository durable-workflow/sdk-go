package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
)

func TestActivityHeartbeatRecordsProgressAndRefreshesTheLease(t *testing.T) {
	original := time.Now().Add(650 * time.Millisecond)
	extended := original.Add(3 * time.Second)
	hardDeadline := original.Add(time.Second).Round(time.Microsecond)
	var heartbeats, completions atomic.Int32
	var formerContext context.Context
	handler := func(ctx context.Context, in input) (string, error) {
		formerContext = context.WithoutCancel(ctx)
		if err := RecordActivityHeartbeat(ctx, ActivityProgress{Details: json.RawMessage(`"scalar"`)}); err == nil {
			t.Error("heartbeat accepted scalar details")
		}
		escaped := strings.Repeat("\n", 128)
		if err := RecordActivityHeartbeat(ctx, ActivityProgress{Message: escaped}); !errors.Is(err, ErrActivityHeartbeatTooLarge) ||
			!strings.Contains(err.Error(), "256 bytes") {
			t.Errorf("oversized encoded heartbeat = %v", err)
		} else if report, _, _ := classifyActivityFailure(slog.Default(), avro.DecodeOptions{}, err); report.Type != "ActivityHeartbeatTooLarge" || !report.NonRetryable {
			t.Errorf("an activity that returns it reports %+v", report)
		}
		current, total := 0.0, 8.0
		progress := ActivityProgress{
			Message: "Reading source records", Current: &current, Total: &total,
			Unit: "records", Details: json.RawMessage(`{"source":"fixture"}`),
		}
		if err := RecordActivityHeartbeat(ctx, progress); err != nil {
			return "", err
		}
		if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(hardDeadline) {
			t.Errorf("attempt deadline = %v, want %v", deadline, hardDeadline)
		}
		timer := time.NewTimer(time.Until(original.Add(10 * time.Millisecond)))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return "", context.Cause(ctx)
		case <-timer.C:
			return in.Value, nil
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"version":"`+minimumServerVersion+`","limits":{"max_payload_bytes":256},"worker_protocol":{"version":"1.20",
				"server_capabilities":{}}}`)
		case "/api/worker/register":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue","namespace":"default",
				"runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case "/api/worker/activity-tasks/poll":
			claim := activityClaimFixture(t, original)
			claim["deadlines"] = map[string]time.Time{"start_to_close": hardDeadline}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
		case "/api/worker/activity-tasks/task-1/heartbeat":
			heartbeats.Add(1)
			var body map[string]any
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil ||
				len(body) != 8 || body["registration_token"] != fixtureFence || body["activity_attempt_id"] != "attempt-1" || body["lease_owner"] != "owner" ||
				body["message"] != "Reading source records" || body["unit"] != "records" ||
				body["current"] != float64(0) || body["total"] != float64(8) {
				t.Errorf("unexpected heartbeat request %#v", body)
			}
			if details, ok := body["details"].(map[string]any); !ok || details["source"] != "fixture" {
				t.Error("heartbeat omitted the original progress details")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"can_continue": true, "heartbeat_recorded": true, "lease_expires_at": extended,
				"last_heartbeat_at": time.Now(),
			})
		case "/api/worker/activity-tasks/task-1/complete":
			completions.Add(1)
			if !time.Now().After(original) {
				t.Error("expected completion after the original lease")
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected activity request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), handler); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	registration, err := Register(ctx, &registry, Config{Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue"})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil ||
		heartbeats.Load() != 1 || completions.Load() != 1 {
		t.Fatalf("worked=%t, err=%v, heartbeats=%d, completions=%d", worked, err, heartbeats.Load(), completions.Load())
	}
	if err := RecordActivityHeartbeat(formerContext, ActivityProgress{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired callback heartbeat = %v", err)
	}
}

func TestActivityHeartbeatStopCompletesTheCanonicalAcknowledgement(t *testing.T) {
	var heartbeatSent, callbackStopped, acknowledged atomic.Bool
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		err := RecordActivityHeartbeat(ctx, ActivityProgress{})
		if !errors.Is(err, ErrActivityCancelled) || !errors.Is(context.Cause(ctx), ErrActivityCancelled) {
			t.Errorf("heartbeat error = %v, callback cause = %v", err, context.Cause(ctx))
		}
		callbackStopped.Store(true)
		return "", err
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/worker/activity-tasks/poll":
			writeObservableActivityClaim(t, w)
		case "/api/worker/activity-tasks/task-1/status":
			if !heartbeatSent.Load() {
				_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
					"can_continue":true,"cancel_requested":false,"heartbeat_recorded":false}`)
				return
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"can_continue":false,"cancel_requested":true,"heartbeat_recorded":false,"reason":"attempt_closed",
				"cancellation_acknowledgement":{"request_id":"request-1","cancellation_history_event_id":"event-1","callback_state":"unknown"}}`)
		case "/api/worker/activity-tasks/task-1/heartbeat":
			heartbeatSent.Store(true)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"can_continue":false,"cancel_requested":true,"heartbeat_recorded":false,"reason":"attempt_closed"}`)
		case "/api/worker/activity-tasks/task-1/acknowledge-cancellation":
			if !callbackStopped.Load() {
				t.Error("attempt acknowledged cancellation before the callback stopped")
			}
			acknowledged.Store(true)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner",
				"acknowledged":true,"request_id":"request-1","history_event_id":"event-2","heartbeat_recorded":false}`)
		default:
			t.Errorf("unexpected activity request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	registration := activityTestRegistration(t, server, handler)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil || !acknowledged.Load() {
		t.Fatalf("worked=%t, err=%v, acknowledged=%t", worked, err, acknowledged.Load())
	}
}

func TestActivityHeartbeatRefusesWhatTheNextAttemptCouldNotRead(t *testing.T) {
	nested := func(levels int) json.RawMessage {
		return json.RawMessage(strings.Repeat(`{"in":[`, levels/2) + strings.Repeat("]}", levels/2))
	}
	number, notANumber, infinite := 1.5, math.NaN(), math.Inf(1)
	nulls := func(count int) json.RawMessage { return json.RawMessage("[" + strings.Repeat("0,", count-1) + "0]") }
	for name, progress := range map[string]ActivityProgress{
		"nothing": {}, "progress": {Current: &number, Details: json.RawMessage(` {"cursor":[1,null,"a"]} `)},
		"16 levels": {Details: nested(16)}, "1,048,576 values": {Details: nulls(1<<20 - 1)},
	} {
		if err := progress.check(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, progress := range map[string]ActivityProgress{
		"NaN": {Current: &notANumber}, "infinite": {Total: &infinite},
		"a scalar": {Details: json.RawMessage(`1`)}, "no JSON": {Details: json.RawMessage(`{"cursor":NaN}`)}, "no UTF-8": {Details: json.RawMessage("[\"\xff\"]")}, "only spaces": {Details: json.RawMessage(" ")},
		"17 levels": {Details: json.RawMessage("[" + string(nested(16)) + "]")}, "1,048,577 values": {Details: nulls(1 << 20)},
	} {
		var refused *durableworkflow.ApplicationError
		if err := progress.check(); !errors.As(err, &refused) || refused.Type != "ActivityCodecError" || !refused.NonRetryable {
			t.Errorf("%s: %v", name, err)
		}
	}
}
