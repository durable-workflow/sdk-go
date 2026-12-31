package worker

import (
	"context"
	"errors"
	"net/http"
)

// workflowHistoryPage is a part of a run's history. Only a workflow task's
// pages have turns.
type workflowHistoryPage struct {
	workflowTurnProjection
	Events []historyEvent `json:"history_events"`
	Next   string         `json:"next_history_page_token"`
}

// historyClaim is what a task says about the history that it replays. A
// workflow task, a query and an update validation all read it the same way.
type historyClaim struct {
	path string
	// request is the body that asks for the page at a token. Without a token,
	// the Server starts at the first event.
	request func(token *string) any
	// fits, if set, reports whether a page still belongs to the task.
	fits func(workflowHistoryResponse) bool
	turn *workflowTaskTurn

	// first is the page that came with the task. It starts after the event
	// after, which the worker may still have (sticky_cache.go).
	first       workflowHistoryPage
	last, after int
	through     *int
	mode        string
	key         stickyKey
}

type workflowHistoryResponse struct {
	workflowHistoryPage
	TaskID       string `json:"task_id"`
	Attempt      int    `json:"workflow_task_attempt"`
	LastSequence *int   `json:"last_history_sequence"`
}

func (claim *workflowClaim) history(path string, key stickyKey) *historyClaim {
	task := &historyClaim{
		path: path, turn: claim.Turn, first: claim.workflowHistoryPage,
		last: claim.LastSequence, through: claim.HistoryLast, mode: claim.StickyMode, key: key,
		request: func(token *string) any {
			return struct {
				workflowFence
				Token *string `json:"next_history_page_token"`
			}{claim.workflowFence, token}
		},
		fits: func(page workflowHistoryResponse) bool {
			return page.TaskID == claim.TaskID && page.Attempt == claim.Attempt &&
				(claim.Turn == nil || page.LastSequence != nil && *page.LastSequence == claim.LastSequence)
		},
	}
	if claim.HistoryAfter != nil {
		task.after = *claim.HistoryAfter
	}
	return task
}

// loadHistory returns the task's whole history. If the worker still has its
// first events, only the ones after them are read. Otherwise reason says why
// every event was read: what the worker keeps is never the only evidence for
// a replay.
func (r *Registration) loadHistory(ctx context.Context, task *historyClaim, kept func(stickyKey, int) ([]historyEvent, string)) (history workflowHistoryPage, reason string, err error) {
	if task.after == 0 {
		history, err = r.readHistory(ctx, task, history, &task.first)
		return history, "full_history", err
	}
	var events []historyEvent
	switch {
	case !task.key.valid():
		reason = "claim_identity"
	case task.mode != stickyHitExpected:
		reason = "replay_mode"
	case task.after < 0 || task.after > task.last || task.through == nil || *task.through != task.last:
		reason = "history_position"
	default:
		events, reason = kept(task.key, task.after)
	}
	if reason == "" {
		history, err = r.readHistory(ctx, task, workflowHistoryPage{Events: events}, &task.first)
		if err == nil || ctx.Err() != nil || isTransportError(err) {
			return history, "", err
		}
		reason = "suffix_discontinuous"
	}
	history, err = r.readHistory(ctx, task, workflowHistoryPage{}, nil)
	return history, reason, err
}

// readHistory appends the task's pages to history, from page on or, without
// one, from the first event.
//
// A page that is missing, at the end or in between, is an error: no code ever
// runs on a part of a history.
func (r *Registration) readHistory(ctx context.Context, task *historyClaim, history workflowHistoryPage, page *workflowHistoryPage) (workflowHistoryPage, error) {
	whole := page == nil
	var err error
	if whole {
		if page, err = r.readHistoryPage(ctx, task, ""); err != nil {
			return workflowHistoryPage{}, err
		}
	}
	for {
		next := page.Next
		if remaining := task.last - len(history.Events); whole && task.turn == nil && len(page.Events) >= remaining {
			// The run may have gone on since the claim.
			page.Events, next = page.Events[:max(remaining, 0)], ""
		}
		if err := history.appendPage(*page, task); err != nil {
			return workflowHistoryPage{}, err
		}
		if next == "" {
			break
		}
		if page, err = r.readHistoryPage(ctx, task, next); err != nil {
			return workflowHistoryPage{}, err
		}
	}
	if len(history.Events) != task.last || !contiguousHistory(history.Events) {
		return workflowHistoryPage{}, errors.New("workflow history does not reach the end of the claim")
	}
	return history, nil
}

func (r *Registration) readHistoryPage(ctx context.Context, task *historyClaim, token string) (*workflowHistoryPage, error) {
	var at *string
	if token != "" {
		at = &token
	}
	var page workflowHistoryResponse
	if err := r.http.Request(ctx, "get workflow history page", http.MethodPost, task.path+"/history",
		protocolHeader, workflowTurnsProtocol, task.request(at), &page); err != nil {
		return nil, err
	}
	if task.fits != nil && !task.fits(page) {
		return nil, errors.New("workflow history page changed the claim snapshot")
	}
	if len(page.Events)+len(page.Turns)+len(page.Inputs) == 0 || page.Next != "" && page.Next == token {
		return nil, errHistoryStalled
	}
	return &page.workflowHistoryPage, nil
}

func (history *workflowHistoryPage) appendPage(page workflowHistoryPage, task *historyClaim) error {
	if len(page.Events) > task.last-len(history.Events) {
		return errHistoryStalled
	}
	if task.turn == nil {
		if page.Turns != nil || page.Inputs != nil {
			return errors.New("workflow history projection requires a live turn")
		}
	} else {
		if page.Turns == nil || page.Inputs == nil {
			return errors.New("workflow history page is missing logical turn records")
		}
		if len(page.Turns) > task.turn.Sequence-len(history.Turns) || len(page.Inputs) > task.last-len(history.Inputs) {
			return errors.New("workflow history page crossed a logical claim boundary")
		}
	}
	history.Events = append(history.Events, page.Events...)
	history.Turns = append(history.Turns, page.Turns...)
	history.Inputs = append(history.Inputs, page.Inputs...)
	return nil
}

func contiguousHistory(events []historyEvent) bool {
	_, complete := stickyHistorySize(events)
	return complete
}

var errHistoryStalled = errors.New("workflow history pagination did not advance within the claim")
