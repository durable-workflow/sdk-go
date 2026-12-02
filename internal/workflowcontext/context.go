// Package workflowcontext holds the context state supplied by the workflow engine.
package workflowcontext

import (
	"errors"
	"reflect"
	"runtime"
	"time"

	"github.com/durable-workflow/sdk-go/avro"
)

type value struct {
	key, data any
	parent    *value
}

// ReadOnlyContext contains replayed observations and workflow-scoped values.
type ReadOnlyContext struct {
	now    time.Time
	clock  func() time.Time
	values *value
}

// Context is the writable context assigned to an executing workflow or handler.
type Context struct {
	view     ReadOnlyContext
	sleep    func(time.Duration, Source) error
	activity func(string, string, Source) (avro.Value, error)
	signal   func(string, Source) (avro.Value, error)
	pause    func() func()
}

// Source identifies the workflow call that authored a durable command.
type Source struct {
	File string
	Line int
}

// Caller returns the call site above the public workflow operation.
func Caller() Source {
	_, file, line, _ := runtime.Caller(2)
	return Source{File: file, Line: line}
}

// New constructs a context at the workflow's replayed time.
func New(now time.Time) Context {
	return Context{view: ReadOnlyContext{now: now}}
}

// WithRuntime provides the observations and yield point owned by a replay.
func WithRuntime(clock func() time.Time, sleep func(time.Duration, Source) error, activity func(string, string, Source) (avro.Value, error), signal func(string, Source) (avro.Value, error), pause func() func()) Context {
	return Context{view: ReadOnlyContext{clock: clock}, sleep: sleep, activity: activity, signal: signal, pause: pause}
}

// Pause pauses workflow diagnostics while an SDK operation runs.
func Pause(ctx Context) func() {
	if ctx.pause == nil {
		return func() {}
	}
	return ctx.pause()
}

// CallActivity dispatches a prepared Avro argument list and returns the result.
func CallActivity(ctx Context, name, arguments string, source Source) (avro.Value, error) {
	if ctx.activity == nil {
		return avro.Value{}, errors.New("workflow activities require an executing workflow")
	}
	return ctx.activity(name, arguments, source)
}

// AwaitSignal reads one received signal through the replay.
func AwaitSignal(ctx Context, name string, source Source) (avro.Value, error) {
	if ctx.signal == nil {
		return avro.Value{}, errors.New("await signal requires an executing workflow")
	}
	return ctx.signal(name, source)
}

// Sleep calls the replay-owned yield point.
func Sleep(ctx Context, duration time.Duration, source Source) error {
	if ctx.sleep == nil {
		return errors.New("workflow sleep requires an executing workflow")
	}
	return ctx.sleep(duration, source)
}

// WithValue returns a child context with one additional workflow-scoped value.
func WithValue(ctx Context, key, data any) Context {
	if key == nil || !reflect.ValueOf(key).Comparable() {
		panic("workflow context key must be non-nil and comparable")
	}
	ctx.view.values = &value{key: key, data: data, parent: ctx.view.values}
	return ctx
}

// ReadOnly returns the observation view used by query handlers.
func (ctx Context) ReadOnly() ReadOnlyContext {
	return ctx.view
}

// Now returns the replayed workflow time.
func (ctx Context) Now() time.Time {
	return ctx.view.Now()
}

// Value looks up a workflow-scoped value.
func (ctx Context) Value(key any) any {
	return ctx.view.Value(key)
}

// Now returns the replayed workflow time.
func (ctx ReadOnlyContext) Now() time.Time {
	if ctx.clock != nil {
		return ctx.clock()
	}
	return ctx.now
}

// Value looks up a workflow-scoped value.
func (ctx ReadOnlyContext) Value(key any) any {
	if key == nil || !reflect.ValueOf(key).Comparable() {
		return nil
	}
	for current := ctx.values; current != nil; current = current.parent {
		if current.key == key {
			return current.data
		}
	}
	return nil
}
