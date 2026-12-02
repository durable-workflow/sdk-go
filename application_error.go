package durableworkflow

// ApplicationError is a failure with a portable type and retry decision.
// Details use the SDK payload mapping. Cause is available through Go's
// errors.Is and errors.As within the process.
type ApplicationError struct {
	Type         string
	Message      string
	NonRetryable bool
	Details      any
	Cause        error
}

func (err *ApplicationError) Error() string {
	return err.Message
}

// Unwrap returns the local cause of the application error.
func (err *ApplicationError) Unwrap() error {
	return err.Cause
}
