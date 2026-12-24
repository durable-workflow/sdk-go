Go's part of https://github.com/durable-workflow/.github/issues/989: a command that can never be accepted has to fail the run, with the name of the field.

**Before:** a timer of zero, a negative one or one of 1.5 seconds, a condition with such a time limit, or a condition key with a space at its end made the worker refuse the workflow task. No other try can help, so the run stood still.

**Now** the call returns an error, as an activity with impossible options does. This also holds in a race and in a parallel group. A workflow that returns the error fails:

> timer duration must be whole seconds from 1s, not 1.5s

A workflow that handles it goes on. Nothing is recorded for the step, and every replay comes to the same error, because it depends only on the options.

**Tests:** 12 mistakes, each with a workflow that returns the error and one that goes on with another step. With the old code, 11 of them fail; one in a parallel group already behaved. On a live Server 3.77.1, the runs with a wrong timer and a wrong key failed with their text, and the one that handled the error completed.

If the history already has a step at this place, the task is still refused, with the same text: then the workflow's code has changed, and that must not end the run.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
