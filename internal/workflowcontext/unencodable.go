package workflowcontext

import "errors"

// UnencodableValue is a value of the workflow's code that no payload can hold.
type UnencodableValue struct {
	// Use names the value, such as `the input of activity "charge"`.
	Use   string
	Cause error
}

func (e *UnencodableValue) Error() string { return "encode " + e.Use + ": " + e.Cause.Error() }

func (e *UnencodableValue) Unwrap() error { return e.Cause }

// WithRefusal supplies the function that fails the workflow task.
func WithRefusal(ctx Context, refuse func(error) error) Context {
	ctx.refuse = refuse
	return ctx
}

// Refuse fails the workflow task if err is about a value that can't be
// encoded, whatever the workflow does with the error. That is a mistake in its
// code, so the run waits for corrected code. It returns any other error as it is.
func Refuse(ctx Context, err error) error {
	var unencodable *UnencodableValue
	if ctx.refuse == nil || !errors.As(err, &unencodable) {
		return err
	}
	End(ctx)
	defer End(ctx)
	return ctx.refuse(err)
}
