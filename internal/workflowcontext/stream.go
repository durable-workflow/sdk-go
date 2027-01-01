package workflowcontext

import "errors"

// StreamItem is one encoded item of a workflow stream append.
type StreamItem struct {
	Blob        string
	ItemType    string
	ContentType string
}

// StreamDirective is a workflow stream append, close or error, recorded
// with a side effect.
type StreamDirective struct {
	Operation        string
	Name             string
	Items            []StreamItem
	MaxPendingItems  int
	ErrorReason      string
	RetentionSeconds int64
}

// WithStreamRuntime provides the replay's workflow stream boundary.
func WithStreamRuntime(ctx Context, emit func(StreamDirective, Source) error) Context {
	ctx.stream = emit
	return ctx
}

// EmitStream records or replays a workflow stream directive.
func EmitStream(ctx Context, directive StreamDirective, source Source) error {
	if ctx.stream == nil {
		return Refuse(ctx, errors.New("workflow streams require an executing workflow outside parallel branches"))
	}
	defer ctx.operation()()
	return ctx.stream(directive, source)
}
