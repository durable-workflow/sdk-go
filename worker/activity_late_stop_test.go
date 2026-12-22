package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
)

// An activity can end between two looks at its claim, so that the worker
// learns of the cancellation only from the refused outcome.
func TestARefusedOutcomeAcknowledgesTheCancellationThatItMissed(t *testing.T) {
	const fence = `"task_id":"task-1","activity_attempt_id":"attempt-1","lease_owner":"owner"`
	for name, row := range map[string]struct {
		failure   error
		cancelled bool
		outages   int
	}{
		"a result":                           {nil, true, 0},
		"a failure":                          {errors.New("the activity failed"), true, 0},
		"a Server that is away for a moment": {nil, true, 2},
		"a lost lease":                       {nil, false, 0},
		"a lease lost, failure":              {errors.New("the activity failed"), false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			var refused atomic.Bool
			var acknowledged atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/api/worker/activity-tasks/poll":
					writeObservableActivityClaim(t, w)
				case "/api/worker/activity-tasks/task-1/complete", "/api/worker/activity-tasks/task-1/fail":
					refused.Store(true)
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{`+fence+`,"recorded":false,"reason":"stale_attempt","activity_status":"cancelled"}`)
				case "/api/worker/activity-tasks/task-1/status":
					switch {
					case !refused.Load():
						_, _ = io.WriteString(w, `{`+fence+`,"can_continue":true,"cancel_requested":false,"heartbeat_recorded":false}`)
					case row.cancelled:
						_, _ = io.WriteString(w, `{`+fence+`,"can_continue":false,"cancel_requested":true,"heartbeat_recorded":false,"reason":"attempt_closed",
							"cancellation_acknowledgement":{"request_id":"request-1","cancellation_history_event_id":"event-1","callback_state":"unknown","cleanup_deadline_at":"2099-01-01T00:00:30.000000Z"}}`)
					default:
						_, _ = io.WriteString(w, `{`+fence+`,"can_continue":false,"cancel_requested":false,"heartbeat_recorded":false,"reason":"stale_attempt"}`)
					}
				case "/api/worker/activity-tasks/task-1/acknowledge-cancellation":
					if acknowledged.Add(1) <= int32(row.outages) {
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, `{"reason":"storage_unavailable","message":"storage unavailable"}`)
						return
					}
					_, _ = io.WriteString(w, `{`+fence+`,"request_id":"request-1","acknowledged":true,"history_event_id":"event-2","heartbeat_recorded":false}`)
				default:
					t.Errorf("unexpected request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			registration := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
				return "done", row.failure
			}))
			recorder := &metricRecorder{}
			registration.metrics = recorder
			registration.observeActivity = true
			registration.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			worked, err := registration.RunOneActivity(ctx)
			if row.cancelled {
				if !worked || err != nil || acknowledged.Load() != int32(row.outages)+1 {
					t.Fatalf("worked=%t, err=%v, acknowledgements=%d", worked, err, acknowledged.Load())
				}
				assertTaskMetric(t, recorder, "activity", "cancelled")
				return
			}
			var refusal *transport.Error
			if !worked || !errors.As(err, &refusal) || refusal.Code != "stale_attempt" || acknowledged.Load() != 0 {
				t.Fatalf("worked=%t, err=%v, acknowledgements=%d", worked, err, acknowledged.Load())
			}
		})
	}
}
