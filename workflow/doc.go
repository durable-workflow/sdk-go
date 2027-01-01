// Package workflow is what workflow code uses: steps, waits, groups and
// cancellation.
//
// A workflow is a Go function that takes a [Context] and an input struct. The
// Server records each step it takes. When a worker restarts, the function runs
// again from the start and gets the recorded results, so it must take the same
// steps each time. Use [Context.Now] and [SideEffect] instead of the clock and
// random values, and put everything else that touches the outside world into an
// activity.
//
// # Steps
//
//   - [CallActivity] runs an activity and waits for it. [ActivityOptions] sets
//     its queue, deadlines and retries.
//   - [CallLocalActivity] runs a short activity inside the workflow's worker.
//   - [CallChildWorkflow] starts another workflow and waits for it.
//   - [Sleep] waits for a time.
//   - [AwaitSignal] waits for the next input of a signal, and [AwaitCondition]
//     until something in the workflow's state is true.
//
// An activity that fails runs again, with growing waits, until it succeeds. Its
// error reaches the workflow only if it's final: the activity returns a
// [durableworkflow.ApplicationError] with NonRetryable, or an
// [ActivityRetryPolicy] limits the attempts. A step that must not run twice
// needs MaxAttempts: 1.
//
// Return an error of a step right away, or handle it. A failed activity gives a
// [durableworkflow.ActivityError], and a failed child a
// [durableworkflow.ChildWorkflowError].
//
// A mistake in a call, such as an option that it doesn't take, isn't an error of
// the step. The workflow task fails with it, whatever the workflow does with the
// error, and the run waits for corrected code. In an update handler, only that
// update fails.
//
// # Waiting
//
// At a step that has to wait, the worker ends the function's goroutine and frees
// it for other runs. Once the result is there, the function runs again and goes
// on. Code behind the step doesn't run in between, so a loop that tries a failed
// step again is ordinary code. Deferred functions do run at every wait: use them
// only for what belongs to this process, such as closing a span, and don't
// compensate there.
//
// # Several steps at once
//
// [Parallel] runs branches, each with one step, and returns their results in
// order. [ParallelOptions] says what happens when one of them fails, and
// [ParallelSettled] returns every result and every error.
//
// The Prepare functions, such as [PrepareActivity] and [PrepareTimer], return a
// [Future]: a step that hasn't started. [Future.Get] starts it and waits, and
// [All] does so for several at once.
//
// # The first of two
//
// [Select] starts two futures and waits for the first one to finish. It lists
// the pairs it accepts. If one of the two is already decided, because its signal
// has arrived or its condition is true, it wins at once and nothing starts. If a
// step has to run in any case, call it after Select.
//
// # Cancellation
//
// When a run is asked to stop, the step it waits for returns a
// [CancellationError]. Clean up, then return the error, also wrapped with %w.
// Any other error says that the cleanup failed, and so does the cancellation of a
// scope that the workflow cancelled itself. With
// [WithCancellationScope] you can cancel some steps and go on with others.
//
// Put the cleanup, also [Saga.Compensate], after the scope, as in the example of
// [WithCancellationScope]. When the run is cancelled inside the scope, the run's
// own cancellation arrives together with the error that the scope returns, so it
// doesn't interrupt the cleanup. RunCancelled in the error tells you whether the
// whole run is being cancelled or only the scope.
//
// # Tests
//
// [go.durable-workflow.com/sdk/worker.RunWorkflowInProcess] runs a workflow
// without a Server, and its waits take no time. The examples on this page use
// it.
package workflow
