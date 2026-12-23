package worker

// InProcessInputClock opens the condition waits that the next release opens.
func InProcessInputClock() InProcessOption {
	return func(plan *inProcessPlan) error {
		plan.inputClock = true
		return nil
	}
}
