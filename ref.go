package durableworkflow

// Unit is the result type for operations that return no value.
type Unit struct{}

// Ref identifies an operation with input type In and result type Out.
// The wire name is part of the durable contract and must remain stable when
// a Go function moves or is renamed.
type Ref[In, Out any] struct {
	name string
}

// Name returns the explicit wire name of the operation.
func (r Ref[In, Out]) Name() string {
	return r.name
}

// WorkflowRef is a typed reference to a workflow.
type WorkflowRef[In, Out any] struct{ Ref[In, Out] }

// ActivityRef is a typed reference to an activity.
type ActivityRef[In, Out any] struct{ Ref[In, Out] }

// SignalRef is a typed reference to a workflow signal.
type SignalRef[In any] struct{ Ref[In, Unit] }

// QueryRef is a typed reference to a read-only workflow query.
type QueryRef[In, Out any] struct{ Ref[In, Out] }

// UpdateRef is a typed reference to a workflow update.
type UpdateRef[In, Out any] struct{ Ref[In, Out] }

// Workflow names a workflow with one input struct and one result.
func Workflow[In, Out any](name string) WorkflowRef[In, Out] {
	return WorkflowRef[In, Out]{Ref[In, Out]{name: name}}
}

// Activity names an activity with one input struct and one result.
func Activity[In, Out any](name string) ActivityRef[In, Out] {
	return ActivityRef[In, Out]{Ref[In, Out]{name: name}}
}

// Signal names a signal with one input struct and no result.
func Signal[In any](name string) SignalRef[In] {
	return SignalRef[In]{Ref[In, Unit]{name: name}}
}

// Query names a query with one input struct and one result.
func Query[In, Out any](name string) QueryRef[In, Out] {
	return QueryRef[In, Out]{Ref[In, Out]{name: name}}
}

// Update names an update with one input struct and one result.
func Update[In, Out any](name string) UpdateRef[In, Out] {
	return UpdateRef[In, Out]{Ref[In, Out]{name: name}}
}
