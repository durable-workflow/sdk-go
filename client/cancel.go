package client

import "context"

// CancelOptions configures an immediate cancellation.
type CancelOptions struct {
	// Reason is recorded with the cancellation and shown by the Server and
	// Waterline. It must be valid UTF-8 of at most 1000 characters and may be
	// empty.
	Reason string
}

// CancelReceipt identifies the Server's cancel command.
type CancelReceipt struct {
	CommandID string
}

// Cancel closes the selected run immediately with status cancelled. The
// Server records CancelRequested and WorkflowCancelled in one step, so the
// workflow runs no cleanup code. Pending activities, timers and child
// workflows are abandoned according to their own policies. Result then
// returns an *Error with Code "cancelled". To let the workflow observe the
// cancellation and clean up first, use RequestCancellation.
//
// The run must still be current and open. A run that already closed is
// refused with Code "run_not_active", and a run that is no longer the
// workflow's current run with "historical_run_command_rejected", both with
// HTTP status 409. Cancel sends one request and doesn't retry it.
func (h *Handle[Out]) Cancel(ctx context.Context, options CancelOptions) (CancelReceipt, error) {
	commandID, err := h.closeRun(ctx, "cancel", "cancelled", "cancellation", options.Reason)
	return CancelReceipt{CommandID: commandID}, err
}
