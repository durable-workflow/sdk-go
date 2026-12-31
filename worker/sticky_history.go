package worker

import (
	"context"
	"errors"

	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/metrics"
)

func (r *Registration) stickyKey(claim *workflowClaim) stickyKey {
	return stickyKey{workflowID: claim.WorkflowID, runID: claim.RunID, buildID: r.stickyBuild}
}

// loadClaimHistory returns the claim's whole history, and keeps a copy of it
// for the sticky cache.
func (r *Registration) loadClaimHistory(ctx context.Context, path string, claim *workflowClaim) (workflowHistoryPage, error) {
	key := r.stickyKey(claim)
	task := claim.history(path, key)
	if r.sticky == nil {
		history, _, err := r.loadHistory(ctx, task, noKeptEvents)
		return history, err
	}
	history, reason, err := r.loadHistory(ctx, task, r.sticky.take)
	if task.after != 0 && reason != "" {
		// The events don't fit, so drop what this worker kept for the run.
		r.sticky.evict(key, reason)
	}
	if err != nil {
		// The task fails, and settleStickyClaim drops the run's entry.
		return history, err
	}
	forced := task.after != 0 || claim.StickyMode == stickyForcedCold
	if task.after == 0 && claim.StickyMode != "" {
		// A cold claim, or one the Server already replays cold because another
		// worker took the run or its affinity expired.
		reason = claim.StickyMode
	}
	r.sticky.replayed(key, reason == "", reason != "" && forced, reason)
	if key.valid() {
		// Keep a private copy: the cache must hold what was delivered, not
		// what a replay might do to its own copy.
		claim.sticky = &stickySnapshot{key: key, events: cloneHistoryEvents(history.Events)}
	}
	return history, nil
}

func noKeptEvents(stickyKey, int) ([]historyEvent, string) { return nil, "not_cached" }

func isTransportError(err error) bool {
	var request *transport.Error
	return errors.As(err, &request)
}

// stickyCompletionClaim keeps the claim's history and returns the completion's
// sticky_cache member, or nil when the completion closes the run or the
// history can't be kept.
func (r *Registration) stickyCompletionClaim(claim *workflowClaim, commands []workflowCommand) *stickyClaim {
	if r.sticky == nil || claim.sticky == nil {
		return nil
	}
	snapshot := claim.sticky
	if stickyClosesRun(commands) {
		snapshot.closed = true
		return nil
	}
	if !r.sticky.remember(snapshot.key, snapshot.events) {
		return nil
	}
	counts, _, _ := r.sticky.snapshot()
	return &stickyClaim{
		WorkerID: r.workerID, WorkflowID: snapshot.key.workflowID, RunID: snapshot.key.runID,
		BuildID: snapshot.key.buildID, TTLSeconds: int(stickyCacheTTL.Seconds()),
		LastSequence: len(snapshot.events), Metrics: counts,
	}
}

// settleStickyClaim drops the run's history unless the task's completion
// kept it.
func (r *Registration) settleStickyClaim(claim *workflowClaim) {
	if r.sticky == nil || claim.stickyKept {
		return
	}
	key := r.stickyKey(claim)
	if !key.valid() {
		return
	}
	reason := "task_not_completed"
	if claim.sticky != nil && claim.sticky.closed {
		reason = "run_closed"
	}
	r.sticky.evict(key, reason)
}

func (r *Registration) observeSticky(note stickyNote) {
	if r.metrics != nil {
		r.metrics.Increment(context.Background(), metrics.WorkerStickyCache, 1,
			metrics.Tag{Key: "task_queue", Value: r.taskQueue}, metrics.Tag{Key: "outcome", Value: note.outcome})
	}
	if r.logger != nil {
		r.logger.Debug("Sticky workflow history cache", "outcome", note.outcome, "reason", note.reason,
			"workflow_id", note.key.workflowID, "run_id", note.key.runID, "worker_id", r.workerID)
	}
}
