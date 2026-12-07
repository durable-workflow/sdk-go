package workflow

import (
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
)

func TestInvalidActivityOptionsAreRejectedBeforeDispatch(t *testing.T) {
	ref := dw.Activity[dw.Unit, string]("activity")
	for _, row := range []struct {
		name    string
		options ActivityOptions
		message string
	}{
		{"whitespace queue", ActivityOptions{TaskQueue: " \t\u200b"}, "task queue"},
		{"oversized queue", ActivityOptions{TaskQueue: strings.Repeat("ö", 128)}, "task queue"},
		{"negative deadline", ActivityOptions{StartToCloseTimeout: -time.Second}, "start-to-close timeout"},
		{"fractional deadline", ActivityOptions{HeartbeatTimeout: time.Millisecond}, "heartbeat timeout"},
		{"heartbeat exceeds attempt", ActivityOptions{StartToCloseTimeout: time.Second, HeartbeatTimeout: 2 * time.Second}, "heartbeat timeout exceeds"},
		{"attempt exceeds whole activity", ActivityOptions{StartToCloseTimeout: 2 * time.Second, ScheduleToCloseTimeout: time.Second}, "exceeds schedule-to-close"},
		{"queue wait exceeds whole activity", ActivityOptions{ScheduleToStartTimeout: 2 * time.Second, ScheduleToCloseTimeout: time.Second}, "exceeds schedule-to-close"},
		{"unknown cancellation policy", ActivityOptions{CancellationPolicy: "unknown"}, "cancellation policy"},
		{"abandon without deadline", ActivityOptions{CancellationPolicy: ActivityCancellationAbandon}, "requires a schedule-to-close timeout"},
		{"negative attempts", ActivityOptions{RetryPolicy: &ActivityRetryPolicy{MaxAttempts: -1}}, "max attempts"},
		{"too many entries", ActivityOptions{RetryPolicy: &ActivityRetryPolicy{Backoff: make([]time.Duration, 1001)}}, "limited to 1000"},
		{"negative backoff", ActivityOptions{RetryPolicy: &ActivityRetryPolicy{Backoff: []time.Duration{-time.Second}}}, "retry backoff"},
		{"fractional backoff", ActivityOptions{RetryPolicy: &ActivityRetryPolicy{Backoff: []time.Duration{time.Millisecond}}}, "retry backoff"},
		{"bad retry type", ActivityOptions{RetryPolicy: &ActivityRetryPolicy{NonRetryableErrorTypes: []string{" \t\u00a0"}}}, "non-retryable error types"},
	} {
		t.Run(row.name, func(t *testing.T) {
			_, err := CallActivityWithOptions(Context{}, ref, dw.Unit{}, row.options)
			if err == nil || !strings.Contains(err.Error(), row.message) {
				t.Fatalf("expected %q error, got %v", row.message, err)
			}
		})
	}
}

func TestBlankActivityWireTypeIsRejectedBeforeDispatch(t *testing.T) {
	ref := dw.Activity[dw.Unit, string]("\u200b ")
	if _, err := CallActivity(Context{}, ref, dw.Unit{}); err == nil ||
		!strings.Contains(err.Error(), "requires a name") {
		t.Fatalf("blank activity type = %v", err)
	}
}
