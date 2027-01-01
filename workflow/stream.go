package workflow

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/streamname"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

// MaxStreamAppendItems is the most items one workflow stream append takes.
const MaxStreamAppendItems = 100

// StreamItem is one item a workflow emits to a run-scoped stream.
type StreamItem struct {
	Payload any
	// ItemType tags the item for readers, up to 64 bytes.
	ItemType string
	// ContentType describes the payload, up to 191 bytes.
	ContentType string
}

// StreamAppendOptions bound an append. MaxPendingItems, when positive, makes
// the Server refuse the task's completion with stream_full once the stream's
// unread backlog would pass it. It is at most 10000, the Server's default.
type StreamAppendOptions struct {
	MaxPendingItems int
}

// AppendStream emits items to the run's named output stream, opening it
// on the first append. Readers see them through client.WorkflowStream.
//
// The append is recorded with the workflow task, like SideEffect, and
// replay does not emit it again. Each item's idempotency key derives from
// the task and the append's position, so a retried task keeps its offsets.
// An append does not wait and does not advance Now.
func AppendStream(ctx Context, name string, items ...StreamItem) error {
	return appendStream(ctx, workflowcontext.Caller(), name, StreamAppendOptions{}, items)
}

// AppendStreamWithOptions is AppendStream with a backlog limit.
func AppendStreamWithOptions(ctx Context, name string, options StreamAppendOptions, items ...StreamItem) error {
	return appendStream(ctx, workflowcontext.Caller(), name, options, items)
}

func appendStream(ctx Context, source workflowcontext.Source, name string, options StreamAppendOptions, items []StreamItem) error {
	if err := streamname.Check(name); err != nil {
		return workflowcontext.Refuse(ctx.state(), err)
	}
	if len(items) == 0 || len(items) > MaxStreamAppendItems {
		return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong(fmt.Sprintf("a workflow stream append takes 1 to %d items", MaxStreamAppendItems), len(items)))
	}
	if options.MaxPendingItems < 0 || options.MaxPendingItems > 10000 {
		return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong("max pending items must be 1 to 10000", options.MaxPendingItems))
	}
	directive := workflowcontext.StreamDirective{Operation: "append", Name: name, MaxPendingItems: options.MaxPendingItems}
	for index, item := range items {
		encoded := workflowcontext.StreamItem{ItemType: item.ItemType, ContentType: item.ContentType}
		if len(item.ItemType) > 64 || len(item.ContentType) > 191 || !names.Text(item.ItemType+item.ContentType) {
			return workflowcontext.Refuse(ctx.state(), workflowcontext.Wrong(fmt.Sprintf("workflow stream item %d: item type is at most 64 bytes, content type at most 191, both of UTF-8 without NUL", index),
				[]string{item.ItemType, item.ContentType}))
		}
		value, err := avro.ValueOf(item.Payload)
		if err == nil {
			encoded.Blob, err = avro.EncodeBlob(value)
		}
		if err != nil {
			return workflowcontext.Refuse(ctx.state(), &workflowcontext.UnencodableValue{Use: fmt.Sprintf("workflow stream item %d", index), Cause: err})
		}
		directive.Items = append(directive.Items, encoded)
	}
	return workflowcontext.EmitStream(ctx.state(), directive, source)
}

// CloseStream ends the run's named stream normally. Readers can read its
// items until retention passes; zero keeps the Server's default of one
// hour, and the longest is 30 days.
func CloseStream(ctx Context, name string, retention time.Duration) error {
	return finishStream(ctx, workflowcontext.Caller(), name, "", retention)
}

// FailStream ends the run's named stream with an error reason readers see,
// up to 191 bytes. In place of a NUL or a byte that isn't UTF-8, they see "�".
func FailStream(ctx Context, name, reason string, retention time.Duration) error {
	reason = repaired(reason)
	if err := streamname.Reason(reason); err != nil {
		return workflowcontext.Refuse(ctx.state(), err)
	}
	return finishStream(ctx, workflowcontext.Caller(), name, reason, retention)
}

// repaired puts "�" in place of a NUL and of each byte that isn't UTF-8.
func repaired(text string) string {
	return strings.Map(func(ch rune) rune {
		if ch == 0 {
			return utf8.RuneError
		}
		return ch
	}, text)
}

func finishStream(ctx Context, source workflowcontext.Source, name, reason string, retention time.Duration) error {
	if err := streamname.Check(name); err != nil {
		return workflowcontext.Refuse(ctx.state(), err)
	}
	directive := workflowcontext.StreamDirective{Operation: "close", Name: name, ErrorReason: reason}
	if reason != "" {
		directive.Operation = "error"
	}
	if retention != 0 {
		seconds, err := streamname.Retention(retention)
		if err != nil {
			return workflowcontext.Refuse(ctx.state(), err)
		}
		directive.RetentionSeconds = seconds
	}
	return workflowcontext.EmitStream(ctx.state(), directive, source)
}
