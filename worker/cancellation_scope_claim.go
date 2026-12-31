package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

// scopeClaimLimit bounds the scope protocol calls of one workflow task.
const scopeClaimLimit = 32

// scopeReceipt is the answer of the open, prepare and deliver routes.
type scopeReceipt struct {
	Opened    *bool  `json:"opened"`
	Prepared  *bool  `json:"prepared"`
	Delivered *bool  `json:"delivered"`
	Released  bool   `json:"claim_released"`
	TaskID    string `json:"task_id"`
	RunID     string `json:"workflow_run_id"`
	ScopeID   string `json:"scope_id"`
	Sequence  int    `json:"sequence"`
	Reason    string `json:"reason"`
	Refresh   string `json:"history_refresh_page_token"`
	// Waits are the deliver route's receipts for the scope's signal and
	// condition waits.
	Waits []scopeWaitReceipt `json:"wait_cancellations"`
}

// scopeWaitReceipt is one frozen wait's outcome at a scope delivery.
type scopeWaitReceipt struct {
	Kind      string `json:"kind"`
	WaitID    string `json:"wait_id"`
	Sequence  int    `json:"sequence"`
	Cancelled *bool  `json:"cancelled"`
	EventID   string `json:"history_event_id"`
}

type scopeCheckpointReceipt struct {
	Checkpointed bool   `json:"checkpointed"`
	TaskID       string `json:"task_id"`
	RunID        string `json:"workflow_run_id"`
	Start        int    `json:"start_sequence"`
	Next         int    `json:"next_sequence"`
	Reason       string `json:"reason"`
	Refresh      string `json:"history_refresh_page_token"`
}

// errScopeWaiting ends a task whose scope delivery waits for a child to
// close. The child's close wakes the run again.
var errScopeWaiting = errors.New("cancellation scope delivery waits for its members")

// replayScopes runs the replay and makes the scope and prepared local
// activity calls it asks for, replaying again on the refreshed history
// after each one.
func (r *Registration) replayScopes(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	cancel *cancellationReplay, local *localActivities, replay func(workflowHistoryPage, *cancellationReplay) (replayResult, bool),
) (replayResult, bool) {
	// asCancelled goes on with the run's cancellation, which arrived during this
	// claim. The claim delivers it, as a new claim would.
	asCancelled := func(request json.RawMessage) (replayResult, bool) {
		claim.Cancellation = request
		return r.replayCancellationClaim(ctx, path, claim, history,
			func(history workflowHistoryPage, cancel *cancellationReplay) (replayResult, bool) {
				return r.replayScopes(ctx, path, claim, history, cancel, local, replay)
			})
	}
	stopped := func() (replayResult, bool) {
		request := local.request
		local.request = nil
		return asCancelled(request)
	}
	result, abandoned := replay(history, cancel)
	scopeCalls, preparedCalls := 0, 0
	for (result.scopeIntent != nil || result.preparedIntent != nil) && !abandoned {
		if result.err != nil {
			break
		}
		var refreshed workflowHistoryPage
		var err error
		if intent := result.preparedIntent; intent != nil {
			if preparedCalls == preparedClaimLimit {
				return replayResult{err: errors.New("workflow task exceeded its prepared local activity calls")}, false
			}
			preparedCalls++
			refreshed, err = r.runPrepared(ctx, path, claim, history, intent, local)
		} else {
			if scopeCalls == scopeClaimLimit {
				return replayResult{err: errors.New("workflow task exceeded its cancellation scope calls")}, false
			}
			if result.scopeIntent.route != settleRoute {
				scopeCalls++ // Settling always records something, so it ends by itself.
			}
			refreshed, err = r.callScopeRoute(ctx, path, claim, history, result.scopeIntent)
			if cancel != nil && cancel.delivery == 0 && result.scopeIntent.route == "open" && scopeRunNotActive(err) {
				// The workflow gets the refusal at this scope and goes on.
				cancel.scopeRefused = result.scopeIntent.sequence
				err = nil
			}
		}
		if errors.Is(err, errScopeWaiting) || errors.Is(err, errPreparedWaiting) {
			// The claim ends without commands, as at any open wait.
			return replayResult{}, false
		}
		if errors.Is(err, errPreparedReleased) || conditionEndedBefore(err) {
			// The Server completed the claim when it scheduled the retry, or
			// it hands the task out again with the end it recorded first.
			return replayResult{skipReport: true}, false
		}
		if errors.Is(err, errLocalCancelled) {
			return stopped()
		}
		if errors.Is(err, errLocalClaimLost) {
			// The Server's repair reclaims the task; report nothing.
			return replayResult{err: err, skipReport: true}, false
		}
		var unsent *unsentCheckpoint
		if errors.As(err, &unsent) {
			return replayResult{err: err, prefix: unsent.commands, start: unsent.start}, false
		}
		if err != nil {
			return replayResult{err: err}, false
		}
		history = refreshed
		if cancel == nil && slices.ContainsFunc(history.Events, func(event historyEvent) bool {
			return event.Kind == cancellationRequestedEvent
		}) {
			// The run's cancellation arrived during one of these calls. The claim
			// continues as a cancellation claim, as a new claim would.
			observation, err := r.requestedCancellation(ctx, path, claim)
			if err != nil {
				return replayResult{err: err, skipReport: true}, false
			}
			return asCancelled(observation)
		}
		result, abandoned = replay(history, cancel)
	}
	if errors.Is(result.err, errLocalCancelled) && !abandoned {
		return stopped()
	}
	return result, abandoned
}

// requestedCancellation renews the workflow task's lease and returns the
// request to cancel the run, which is newer than the claim.
func (r *Registration) requestedCancellation(ctx context.Context, path string, claim *workflowClaim) (json.RawMessage, error) {
	var response struct {
		LeaseExpires time.Time       `json:"lease_expires_at"`
		Renewed      bool            `json:"renewed"`
		Cancellation json.RawMessage `json:"cancellation_request"`
	}
	err := r.http.Request(ctx, "heartbeat workflow task", http.MethodPost, path+"/heartbeat",
		protocolHeader, protocolVersion, claim.workflowFence, &response)
	if err != nil {
		return nil, err
	}
	if !response.Renewed || response.LeaseExpires.IsZero() {
		return nil, errors.New("the Server didn't renew the workflow task's lease")
	}
	if claim.lease != nil {
		claim.lease.extend(response.LeaseExpires)
	}
	claim.LeaseExpires = response.LeaseExpires
	if len(response.Cancellation) == 0 || string(response.Cancellation) == "null" {
		return nil, errors.New("workflow history has a cancellation request that the Server doesn't report")
	}
	return response.Cancellation, nil
}

// scopeRunNotActive reports the Server's refusal of a new scope in a run that
// is being cancelled or is past its deadline.
func scopeRunNotActive(err error) bool {
	var refusal *transport.Error
	return errors.As(err, &refusal) && refusal.StatusCode == http.StatusConflict &&
		refusal.Code == workflow.CancellationScopeRunNotActive
}

// conditionEndedBefore reports a checkpoint that names a condition whose race,
// group or time limit ended first.
func conditionEndedBefore(err error) bool {
	var refusal *transport.Error
	return errors.As(err, &refusal) && refusal.StatusCode == http.StatusConflict && refusal.Code == "condition_wait_ended"
}

// callScopeRoute returns the history after the call. When the Server refuses
// it, that is the history up to the refusal, with the turn's earlier commands
// if they were committed first.
func (r *Registration) callScopeRoute(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	intent *scopeIntent,
) (workflowHistoryPage, error) {
	if len(intent.checkpoint) != 0 {
		refreshed, err := r.checkpointScopePrefix(ctx, path, claim, history, intent)
		if err != nil {
			return history, err
		}
		history = refreshed
	}
	if intent.route == settleRoute {
		return history, nil
	}
	var body any
	operation := intent.route + " cancellation scope"
	switch intent.route {
	case "open":
		body = struct {
			workflowFence
			Sequence int    `json:"sequence"`
			Parent   string `json:"parent_scope_id"`
			Shield   bool   `json:"shield_parent"`
		}{claim.workflowFence, intent.sequence, intent.parent, intent.shielded}
	default:
		body = struct {
			workflowFence
			ScopeID   string `json:"scope_id"`
			RequestID string `json:"request_id"`
			Sequence  int    `json:"sequence"`
			Kind      string `json:"call_kind"`
			Span      int    `json:"sequence_span"`
			Operation *int   `json:"operation_sequence"`
			Members   int    `json:"operation_sequence_span"`
			// AcceptsCleanupEnds asks a Server from 3.79.0 on to record when the cleanup time ends.
			AcceptsCleanupEnds bool `json:"accepts_cleanup_ends_at"`
		}{
			claim.workflowFence, intent.scopeID, intent.requestID, intent.boundary.Operation, intent.boundary.Kind, 1, nil, 1, true,
		}
	}
	route := path + "/cancellation-scopes/" + intent.route
	deadline := claim.LeaseExpires.Add(-5 * time.Second)
	for wait := 100 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		var receipt scopeReceipt
		err := r.http.Request(ctx, operation, http.MethodPost, route, protocolHeader, protocolVersion, body, &receipt)
		var refusal *transport.Error
		if err != nil && errors.As(err, &refusal) && refusal.Code == "cancellation_scope_child_completion_not_established" {
			return workflowHistoryPage{}, errScopeWaiting
		}
		if err != nil {
			return history, err
		}
		if receipt.TaskID != claim.TaskID || receipt.Released {
			return workflowHistoryPage{}, fmt.Errorf("%s receipt does not keep this claim", operation)
		}
		switch intent.route {
		case "open":
			if receipt.Opened == nil || !*receipt.Opened || receipt.Sequence != intent.sequence || receipt.ScopeID == "" {
				return workflowHistoryPage{}, fmt.Errorf("%s receipt does not match the request", operation)
			}
		case "prepare":
			if receipt.Prepared == nil || !*receipt.Prepared {
				return workflowHistoryPage{}, fmt.Errorf("%s receipt does not match the request", operation)
			}
		case "deliver":
			if receipt.Reason == "cancellation_scope_activity_stop_not_acknowledged" {
				// The activity has not stopped yet. Its worker acknowledges
				// the stop at its next heartbeat.
				if time.Now().Add(wait).After(deadline) {
					return workflowHistoryPage{}, errScopeWaiting
				}
				select {
				case <-ctx.Done():
					return workflowHistoryPage{}, ctx.Err()
				case <-time.After(wait):
				}
				continue
			}
			if receipt.Delivered == nil || !*receipt.Delivered {
				return workflowHistoryPage{}, fmt.Errorf("%s receipt does not match the request", operation)
			}
		}
		token := receipt.Refresh
		if token == "" {
			token = "MA=="
		}
		refreshed, err := r.refreshCancellationHistory(ctx, path, claim, history, token)
		if err == nil && intent.route == "deliver" {
			err = checkWaitReceipts(receipt.Waits, refreshed.Events)
		}
		return refreshed, err
	}
}

// checkWaitReceipts refuses a delivery whose wait receipts do not name the
// outcomes recorded in the refreshed history. A cancelled wait names its
// SignalWaitCancelled or ConditionWaitCancelled event. A wait that kept its
// own outcome names that event.
func checkWaitReceipts(receipts []scopeWaitReceipt, history []historyEvent) error {
	invalid := errors.New("cancellation scope delivery receipt does not match the recorded wait outcomes")
	byID := make(map[string]historyEvent, len(history))
	opened := make(map[string]int)
	for _, event := range history {
		byID[event.ID] = event
		if kind := map[string]string{"SignalWaitOpened": "signal", "ConditionWaitOpened": "condition"}[event.Kind]; kind != "" {
			var wait struct {
				Signal    string `json:"signal_wait_id"`
				Condition string `json:"condition_wait_id"`
				Sequence  int    `json:"sequence"`
			}
			if json.Unmarshal(event.Payload, &wait) == nil {
				opened[kind+":"+wait.Signal+wait.Condition] = wait.Sequence
			}
		}
	}
	for _, receipt := range receipts {
		event, recorded := byID[receipt.EventID]
		sequence, open := opened[receipt.Kind+":"+receipt.WaitID]
		if receipt.EventID == "" || !recorded || receipt.Cancelled == nil || receipt.WaitID == "" || !open ||
			receipt.Sequence < 1 || sequence != receipt.Sequence {
			return invalid
		}
		if !*receipt.Cancelled {
			continue
		}
		var stop scopedWaitStopEvent
		want := map[string]string{"signal": signalWaitCancelledEvent, "condition": conditionWaitCancelledEvent}[receipt.Kind]
		if event.Kind != want || json.Unmarshal(event.Payload, &stop) != nil || stop.Stop == nil ||
			stop.SignalWait+stop.ConditionWait != receipt.WaitID || stop.Sequence != receipt.Sequence {
			return invalid
		}
	}
	return nil
}

// checkpointID names a checkpoint after its content. A repeat has the same ID,
// and any other checkpoint another one: the Server refuses an ID that it has
// seen with other commands. The first step alone doesn't identify a checkpoint,
// because the answer to an update takes none.
func checkpointID(claim *workflowClaim, start int, commands []workflowCommand) (string, error) {
	content, err := json.Marshal([]any{claim.TaskID, claim.workflowFence, start, commands})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:]), nil
}

// checkpoint commits commands under the claim. They can hold the outcome of a
// local activity, which a new claim would run again, so it is repeated like a
// report. Native knows a repeated checkpoint by its ID.
func (r *Registration) checkpoint(ctx context.Context, claim *workflowClaim, operation, route string, body, receipt any) error {
	err := r.deliverReport(ctx, operation, (&claimedTask{workflow: claim}).attrs(), func(ctx context.Context, _ bool) error {
		return r.http.Request(ctx, operation, http.MethodPost, route, protocolHeader, protocolVersion, body, receipt)
	})
	var refusal *transport.Error
	if !errors.As(err, &refusal) || refusal.StatusCode != http.StatusRequestEntityTooLarge {
		return err
	}
	frame, invalid := json.Marshal(body)
	if invalid != nil {
		return err
	}
	return &workflowPayloadTooLarge{part: "the request to " + operation, bytes: len(frame), limit: r.payloadLimits.completion()}
}

// unsentCheckpoint is a checkpoint that failed before it was sent. Its local
// activities ran, so the failed task still records them.
type unsentCheckpoint struct {
	error
	commands []workflowCommand
	start    int
}

func (fault *unsentCheckpoint) Unwrap() error { return fault.error }

func (r *Registration) checkpointScopePrefix(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	intent *scopeIntent,
) (workflowHistoryPage, error) {
	token, err := r.checkpointCommands(ctx, path, claim, intent)
	if err != nil {
		return workflowHistoryPage{}, err
	}
	return r.refreshCancellationHistory(ctx, path, claim, history, token)
}

// checkpointCommands commits the intent's commands and returns the token for
// the history with them.
func (r *Registration) checkpointCommands(ctx context.Context, path string, claim *workflowClaim, intent *scopeIntent) (string, error) {
	commands := append([]workflowCommand{}, intent.checkpoint...)
	err := r.prepareWorkflowCommands(commands)
	if err == nil {
		err = r.storeWorkflowPayloads(ctx, claim, commands, false)
	}
	if err != nil {
		return "", &unsentCheckpoint{err, intent.checkpoint, intent.start}
	}
	id, err := checkpointID(claim, intent.start, commands)
	if err != nil {
		return "", err
	}
	body := struct {
		workflowFence
		ID       string            `json:"checkpoint_id"`
		Start    int               `json:"start_sequence"`
		Local    bool              `json:"checkpoint_local_activities"`
		Commands []workflowCommand `json:"commands"`
	}{claim.workflowFence, id, intent.start, true, commands}
	var receipt scopeCheckpointReceipt
	if err := r.checkpoint(ctx, claim, "checkpoint cancellation scope prefix", path+"/cancellation-scopes/checkpoint", body, &receipt); err != nil {
		return "", err
	}
	if !receipt.Checkpointed || receipt.TaskID != claim.TaskID || receipt.Start != intent.start {
		return "", errors.New("cancellation scope checkpoint receipt does not match the request")
	}
	token := receipt.Refresh
	if token == "" {
		token = "MA=="
	}
	return token, nil
}
