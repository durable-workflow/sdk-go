package durableworkflow

// ActivityError is a terminal failure returned by a recorded workflow activity.
// Cause carries the application failure from Server history. A terminal timeout
// sets TimeoutKind and leaves Cause nil.
type ActivityError struct {
	ActivityType        string
	ActivityExecutionID string
	AttemptID           string
	FailureID           string
	// TimeoutKind is the recorded deadline kind for a terminal timeout.
	TimeoutKind string
	Cause       *ApplicationError
}

func (*ActivityError) Error() string { return "workflow activity failed" }

// Unwrap exposes the recorded application failure to errors.As.
func (err *ActivityError) Unwrap() error {
	if err == nil || err.Cause == nil {
		return nil
	}
	return err.Cause
}
