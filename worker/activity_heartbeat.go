package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"
	"unicode/utf8"

	durableworkflow "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
)

// ActivityProgress is optional progress to record for the current activity
// attempt. Current and Total can point to zero. Details accepts a JSON object
// or array with at most 16 levels. A zero ActivityProgress records a heartbeat with no progress fields.
// With a payload Protector, Details stays in the worker, because it would be
// readable on the Server; a later attempt then finds none.
type ActivityProgress struct {
	Message string          `json:"message,omitempty"`
	Current *float64        `json:"current,omitempty"`
	Total   *float64        `json:"total,omitempty"`
	Unit    string          `json:"unit,omitempty"`
	Details json.RawMessage `json:"details,omitempty"`
}

// ErrActivityHeartbeatUnavailable indicates that the supplied context isn't
// an activity's.
var ErrActivityHeartbeatUnavailable = errors.New("activity heartbeat unavailable")

// ErrActivityHeartbeatTooLarge indicates that an encoded heartbeat would
// exceed the Server's request limit, including the attempt fence. An activity
// that returns it fails without another attempt, which would send the same.
var ErrActivityHeartbeatTooLarge = errors.New("activity heartbeat exceeds the payload limit")

// maxHeartbeatLevels is how deep Details nest, the outermost object or array
// included. The Server refuses requests with much deeper JSON.
const maxHeartbeatLevels = 16

func heartbeatTooLarge(problem string, maxBytes int) error {
	return &durableworkflow.ApplicationError{
		Type: "ActivityCodecError", Message: fmt.Sprintf("%s of %d bytes", problem, maxBytes),
		NonRetryable: true, Cause: ErrActivityHeartbeatTooLarge,
	}
}

type activityHeartbeatKey struct{}

type activityHeartbeats struct {
	activity  context.Context
	fence     activityFence
	requests  chan<- activityHeartbeatRequest
	missed    *atomic.Pointer[json.RawMessage]
	maxBytes  int
	protected bool
	// detailsLeftOut logs that a protected heartbeat leaves without its details.
	detailsLeftOut func()
	// local collects the reports of a local activity attempt, which the
	// worker sends with its workflow task.
	local *localHeartbeats
	// prepared records a prepared local attempt's heartbeats as they
	// happen.
	prepared *preparedHeartbeats
}

// heartbeatWait is how long an activity waits for the answer to a heartbeat.
// If none comes, the activity goes on, and the worker repeats the newest
// heartbeat while the lease lasts. The activity waits for no other one until
// the Server has answered.
const heartbeatWait = time.Second

type activityHeartbeatRequest struct {
	ctx    context.Context
	ends   time.Time
	body   json.RawMessage
	result chan error
}

// RecordActivityHeartbeat sends progress using the current attempt's fence.
// Pass the context from an activity callback or a context derived from it.
// Progress that can't be encoded, such as invalid JSON or a Current of NaN, is
// returned as an ActivityCodecError before anything is sent. An activity that
// returns that error fails without another attempt.
// It waits for the Server's response, for about a second at most. If the
// Server can't be reached, the call returns no error: the activity goes on
// while its lease lasts, and the worker repeats the newest heartbeat until the
// Server answers. If the attempt is over, the activity's context ends.
// A heartbeat can refresh the task lease
// and heartbeat timeout while the attempt's execution deadline stays fixed.
// The encoded request is limited to the Server's payload size, or 2 MiB
// if the Server doesn't name one.
func RecordActivityHeartbeat(ctx context.Context, progress ActivityProgress) error {
	heartbeats, ok := ctx.Value(activityHeartbeatKey{}).(activityHeartbeats)
	if !ok {
		return ErrActivityHeartbeatUnavailable
	}
	if err := progress.check(); err != nil {
		return err
	}
	if heartbeats.local != nil {
		return heartbeats.local.record(progress)
	}
	if heartbeats.prepared != nil {
		return heartbeats.prepared.record(ctx, progress)
	}
	if heartbeats.protected && len(progress.Details) != 0 {
		progress.Details = nil
		heartbeats.detailsLeftOut()
	}
	body, err := encodeActivityHeartbeat(heartbeats.fence, progress, heartbeats.maxBytes)
	if err != nil {
		return err
	}
	if ctx.Err() == nil && heartbeats.activity.Err() == nil && heartbeats.missed.Load() != nil {
		heartbeats.missed.Store((*json.RawMessage)(&body))
		return nil
	}
	heartbeat := activityHeartbeatRequest{ctx: ctx, ends: time.Now().Add(heartbeatWait), body: body, result: make(chan error, 1)}
	wait := time.NewTimer(heartbeatWait)
	defer wait.Stop()
	select {
	case heartbeats.requests <- heartbeat:
	case <-wait.C: // The worker itself waits for the Server.
		heartbeats.missed.Store(&heartbeat.body)
		return nil
	case <-heartbeats.activity.Done():
		return context.Cause(heartbeats.activity)
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	select {
	case err := <-heartbeat.result:
		return err
	case <-heartbeats.activity.Done():
		return context.Cause(heartbeats.activity)
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// check refuses progress that the next attempt couldn't read as it is: Details
// have the size of a payload at most, and fewer levels. Another attempt would only fail in the same way.
func (progress ActivityProgress) check() error {
	refuse := func(problem string) error {
		return &durableworkflow.ApplicationError{
			Type: "ActivityCodecError", Message: "the activity's heartbeat can't be encoded: " + problem, NonRetryable: true,
		}
	}
	for name, number := range map[string]*float64{"Current": progress.Current, "Total": progress.Total} {
		if number != nil && (math.IsNaN(*number) || math.IsInf(*number, 0)) {
			return refuse(name + " must be finite")
		}
	}
	if len(progress.Details) == 0 {
		return nil
	}
	details := bytes.TrimSpace(progress.Details)
	if !json.Valid(details) || !utf8.Valid(details) || (details[0] != '{' && details[0] != '[') {
		return refuse("Details must be a JSON object or array")
	}
	tokens := json.NewDecoder(bytes.NewReader(details))
	tokens.UseNumber()
	for values, depth := 0, 0; ; {
		token, err := tokens.Token()
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return refuse(err.Error())
		case token == json.Delim(']') || token == json.Delim('}'):
			depth--
			continue
		case token == json.Delim('[') || token == json.Delim('{'):
			depth++
		}
		values++ // map keys count too
		if depth > maxHeartbeatLevels {
			return refuse(fmt.Sprintf("Details are nested more than %d levels deep", maxHeartbeatLevels))
		}
		if values > avro.DefaultMaxValues {
			return refuse(fmt.Sprintf("Details hold more than %d values", avro.DefaultMaxValues))
		}
	}
}

func encodeActivityHeartbeat(fence activityFence, progress ActivityProgress, maxBytes int) ([]byte, error) {
	if len(progress.Details) > maxBytes || len(progress.Message) > maxBytes || len(progress.Unit) > maxBytes {
		return nil, heartbeatTooLarge(ErrActivityHeartbeatTooLarge.Error(), maxBytes)
	}
	body, err := json.Marshal(struct {
		activityFence
		ActivityProgress
	}{activityFence: fence, ActivityProgress: progress})
	if len(body) > maxBytes {
		return nil, heartbeatTooLarge(ErrActivityHeartbeatTooLarge.Error(), maxBytes)
	}
	return body, err
}

func (r *Registration) sendActivityHeartbeat(ctx context.Context, claim *activityClaim, prior time.Time, heartbeat activityHeartbeatRequest) (time.Time, activityStop, error) {
	const operation = "record activity heartbeat"
	var unchanged time.Time
	if err := heartbeat.ctx.Err(); err != nil {
		return unchanged, activityStop{}, context.Cause(heartbeat.ctx)
	}
	budget := heartbeat.ends
	if prior.Before(budget) {
		budget = prior
	}
	request, cancel := context.WithDeadline(ctx, budget)
	defer cancel()
	stopCancellation := context.AfterFunc(heartbeat.ctx, cancel)
	defer stopCancellation()
	path := "/api/worker/activity-tasks/" + url.PathEscape(claim.TaskID) + "/heartbeat"
	var receipt struct {
		activityStatus
		LeaseExpires time.Time `json:"lease_expires_at"`
		LastRecorded time.Time `json:"last_heartbeat_at"`
	}
	if err := r.http.Request(request, operation, http.MethodPost, path, protocolHeader, protocolVersion, heartbeat.body, &receipt); err != nil {
		var refused *transport.Error
		if errors.As(err, &refused) && refused.StatusCode == http.StatusConflict {
			stop := r.heartbeatStop(ctx, claim, prior, false, refused.Code)
			stop.cause = errors.Join(stop.cause, err)
			return unchanged, stop, stop.cause
		}
		return unchanged, activityStop{}, err
	}
	if receipt.TaskID == claim.TaskID && receipt.activityFence == claim.fence() &&
		receipt.CanContinue != nil && receipt.HeartbeatRecorded != nil {
		if !*receipt.CanContinue && !*receipt.HeartbeatRecorded {
			stop := r.heartbeatStop(ctx, claim, prior, receipt.CancelRequested, receipt.Reason)
			return unchanged, stop, stop.cause
		}
		if *receipt.CanContinue && *receipt.HeartbeatRecorded && !receipt.CancelRequested &&
			!receipt.LastRecorded.IsZero() && receipt.LeaseExpires.After(receipt.LastRecorded) {
			return claim.local(receipt.LeaseExpires), activityStop{}, nil
		}
	}
	err := errors.Join(ErrActivityWorkerLost, &transport.Error{
		Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_activity_heartbeat_receipt",
	})
	return unchanged, activityStop{cause: err}, err
}

func (r *Registration) heartbeatStop(ctx context.Context, claim *activityClaim, prior time.Time, cancelled bool, reason string) activityStop {
	if stop := r.observeActivityBefore(ctx, claim, prior); stop.cause != nil {
		return stop
	}
	if cancelled {
		return activityStop{cause: ErrActivityCancelled}
	}
	return activityStop{cause: activityStopCause(reason)}
}
