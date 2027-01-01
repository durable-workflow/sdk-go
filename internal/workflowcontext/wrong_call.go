package workflowcontext

import (
	"errors"
	"fmt"
	"path"
	"runtime"
	"strings"
	"time"
)

// WrongCall is a mistake in a call of the workflow's code, such as an option
// that the call doesn't take. The run waits for corrected code.
type WrongCall struct {
	// Rule names the call and what it takes.
	Rule string
	// Value is what the call got, if one value is wrong.
	Value any
	// Cause is the error that the call returns, if it has a type of its own.
	Cause error
	site  Source
}

// Wrong returns the error of a call that doesn't take value.
func Wrong(rule string, value any) error { return &WrongCall{Rule: rule, Value: value} }

// WrongAt is Wrong for a runtime that knows where the call is.
func WrongAt(site Source, rule string, value any) error {
	return &WrongCall{Rule: rule, Value: value, site: site}
}

func (e *WrongCall) Error() string {
	text := e.Rule
	switch value := e.Value.(type) {
	case nil:
	case time.Duration:
		text += ", not " + value.String()
	default:
		got := fmt.Sprintf("%q", fmt.Sprint(value))
		if len(got) > 200 {
			got = strings.ToValidUTF8(got[:200], "") + "…"
		}
		text += ", not " + got
	}
	return text + e.at()
}

// WithoutValue is the error's text for a report that must not hold the value.
func (e *WrongCall) WithoutValue() string { return e.Rule + e.at() }

func (e *WrongCall) Unwrap() error { return e.Cause }

func (e *WrongCall) at() string {
	if e.site.File == "" {
		return ""
	}
	return fmt.Sprintf(" (%s:%d)", path.Base(e.site.File), e.site.Line)
}

// Refusal adds to a mistake where the workflow made the call. Any error that
// isn't a mistake of its own kind is one in the call.
func Refusal(err error) error {
	var unencodable *UnencodableValue
	if errors.As(err, &unencodable) {
		return err
	}
	var wrong *WrongCall
	if !errors.As(err, &wrong) {
		wrong = &WrongCall{Rule: err.Error(), Cause: err}
	}
	if wrong.site.File == "" {
		located := *wrong
		located.site = caller()
		wrong = &located
	}
	return wrong
}

// caller is the first call site outside the packages that make up the calls. A
// closure can have the name of the package that it's inlined in, so the file counts.
func caller() Source {
	frames := make([]uintptr, 32)
	iterator := runtime.CallersFrames(frames[:runtime.Callers(1, frames)])
	frame, more := iterator.Next()
	own := path.Dir(frame.File)
	public := path.Join(path.Dir(path.Dir(own)), "workflow")
	for more {
		frame, more = iterator.Next()
		if dir := path.Dir(frame.File); dir != own && dir != public || strings.HasSuffix(frame.File, "_test.go") {
			return Source{File: frame.File, Line: frame.Line}
		}
	}
	return Source{}
}

// WithRefusal supplies the function that gets the workflow's mistakes.
func WithRefusal(ctx Context, refuse func(error) error) Context {
	ctx.refuse = refuse
	return ctx
}

// Refuse fails the workflow task, whatever the workflow does with the error:
// err is a mistake in its code, so the run waits for corrected code. A signal
// handler goes on, and the task fails once it returns. In an update handler, err
// is an ordinary error: the update's caller gets the handler's answer.
func Refuse(ctx Context, err error) error {
	if ctx.refuse == nil {
		return err
	}
	End(ctx)
	defer End(ctx)
	return ctx.refuse(Refusal(err))
}
