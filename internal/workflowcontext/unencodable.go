package workflowcontext

// UnencodableValue is a value of the workflow's code that no payload can hold.
type UnencodableValue struct {
	// Use names the value, such as `the input of activity "charge"`.
	Use   string
	Cause error
}

func (e *UnencodableValue) Error() string { return "encode " + e.Use + ": " + e.Cause.Error() }

func (e *UnencodableValue) Unwrap() error { return e.Cause }
