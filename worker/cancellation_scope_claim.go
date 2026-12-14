package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.durable-workflow.com/sdk/internal/transport"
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

// replayScopes runs the replay and makes the scope protocol calls it asks
// for, replaying again on the refreshed history after each one.
func (r *Registration) replayScopes(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	cancel *cancellationReplay, replay func(workflowHistoryPage, *cancellationReplay) (replayResult, bool),
) (replayResult, bool) {
	result, abandoned := replay(history, cancel)
	for calls := 0; result.scopeIntent != nil && !abandoned; calls++ {
		if result.err != nil {
			return result, abandoned
		}
		if calls == scopeClaimLimit {
			return replayResult{err: errors.New("workflow task exceeded its cancellation scope calls")}, false
		}
		intent := result.scopeIntent
		refreshed, err := r.callScopeRoute(ctx, path, claim, history, intent)
		if errors.Is(err, errScopeWaiting) {
			// The claim ends without commands, as at any open wait.
			return replayResult{}, false
		}
		if err != nil {
			return replayResult{err: err}, false
		}
		history = refreshed
		result, abandoned = replay(history, cancel)
	}
	return result, abandoned
}

func (r *Registration) callScopeRoute(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	intent *scopeIntent,
) (workflowHistoryPage, error) {
	if len(intent.checkpoint) != 0 {
		refreshed, err := r.checkpointScopePrefix(ctx, path, claim, history, intent)
		if err != nil {
			return workflowHistoryPage{}, err
		}
		history = refreshed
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
		}{claim.workflowFence, intent.scopeID, intent.requestID, intent.boundary.Operation, intent.boundary.Kind, 1, nil, 1}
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
			return workflowHistoryPage{}, err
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
		return r.refreshCancellationHistory(ctx, path, claim, history, token)
	}
}

func (r *Registration) checkpointScopePrefix(ctx context.Context, path string, claim *workflowClaim, history workflowHistoryPage,
	intent *scopeIntent,
) (workflowHistoryPage, error) {
	commands := append([]workflowCommand{}, intent.checkpoint...)
	if err := r.prepareWorkflowCommands(commands); err != nil {
		return workflowHistoryPage{}, err
	}
	if err := r.uploadWorkflowResults(ctx, commands); err != nil {
		return workflowHistoryPage{}, err
	}
	body := struct {
		workflowFence
		ID       string            `json:"checkpoint_id"`
		Start    int               `json:"start_sequence"`
		Commands []workflowCommand `json:"commands"`
	}{claim.workflowFence, fmt.Sprintf("%s:%d:%d", claim.TaskID, claim.Attempt, intent.start), intent.start, commands}
	var receipt scopeCheckpointReceipt
	if err := r.http.Request(ctx, "checkpoint cancellation scope prefix", http.MethodPost, path+"/cancellation-scopes/checkpoint",
		protocolHeader, protocolVersion, body, &receipt); err != nil {
		return workflowHistoryPage{}, err
	}
	if !receipt.Checkpointed || receipt.TaskID != claim.TaskID || receipt.Start != intent.start {
		return workflowHistoryPage{}, errors.New("cancellation scope checkpoint receipt does not match the request")
	}
	token := receipt.Refresh
	if token == "" {
		token = "MA=="
	}
	return r.refreshCancellationHistory(ctx, path, claim, history, token)
}
