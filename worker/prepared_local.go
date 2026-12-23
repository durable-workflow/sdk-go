package worker

import (
	"errors"
	"slices"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

// Native's prepared local activities (Server #1808 and #1827). The Server
// admits each attempt before its callback runs and records its outcome as
// it happens, so a local activity can join a cancellation scope or a
// parallel group.
const (
	preparedLocalCapability         = "prepared_local_activities"
	preparedLocalGroupsCapability   = "prepared_local_activity_groups"
	preparedLocalPoliciesCapability = "prepared_local_activity_cancellation_policies"
	// preparedLocalGroupCommand is a local member of a group checkpoint.
	preparedLocalGroupCommand = "prepare_local_activity"
	// localActivityKind is the call kind Native uses for a local activity
	// boundary.
	localActivityKind = "local_activity"
)

// preparedLocalSupport is what a registration negotiated for prepared local
// activities.
type preparedLocalSupport struct {
	// groups admits local members of a Parallel group.
	groups bool
	// policies are the cancellation policies a scoped local activity can
	// use.
	policies []string
}

// preparedLocalOffer returns the prepared local support a registration
// offers, or nil. eligible requires local activities and a cooperative
// workflow claim.
func preparedLocalOffer(eligible, advertised, groups bool, policies []string) *preparedLocalSupport {
	if !eligible || !advertised {
		return nil
	}
	support := &preparedLocalSupport{groups: groups}
	for _, policy := range policies {
		if (policy == "try_cancel" || policy == "wait_cancellation_completed") && !slices.Contains(support.policies, policy) {
			support.policies = append(support.policies, policy)
		}
	}
	return support
}

// preparedCall is a local activity attempt that the claim must admit and
// run, or recover after a lost claim.
type preparedCall struct {
	sequence int
	// descriptor is the record_local_activity descriptor. Native
	// fingerprints it, so every attempt sends the same one.
	descriptor workflowCommand
	// attempt is the number of the attempt to prepare.
	attempt int
	// recover marks an attempt that a lost claim left running.
	recover bool
}

// preparedIntent is the prepared local work a claim must do before the
// workflow can continue: commit the turn's commands, admit a group, or
// run or recover attempts.
type preparedIntent struct {
	// checkpoint holds the commands of this turn that must commit first,
	// from start.
	checkpoint []workflowCommand
	start      int
	// group holds a Parallel group's commands to admit from groupStart.
	group      []workflowCommand
	groupStart int
	calls      []preparedCall
}

// localDescriptor is the record_local_activity descriptor of a call.
func localDescriptor(name, arguments string, options workflowcontext.ActivityOptions, scope string) workflowCommand {
	return workflowCommand{
		Type: localActivityCommand, ActivityType: name, Arguments: &avroEnvelope{Codec: "avro", Blob: arguments},
		ActivityTimeouts: options.ActivityTimeouts, RetryPolicy: options.RetryPolicy,
		CancellationPolicy: options.CancellationPolicy, scopeCommand: memberScope(scope),
	}
}

// preparedGroups reports whether local activities can join Parallel.
func (r *workflowReplay) preparedGroups() bool {
	return r.prepared != nil && r.prepared.groups
}

// localPolicy refuses a cancellation policy that a new local activity
// cannot use.
func (r *workflowReplay) localPolicy(scope, policy string) error {
	if policy == "" || r.cursor < len(r.steps) || r.offline {
		return nil
	}
	if scope == rootScope {
		return nil
	}
	if r.prepared == nil || !slices.Contains(r.prepared.policies, policy) {
		return r.refuseStep(workflow.CancellationScopePolicyNotSupported,
			"the Server does not list cancellation policy "+policy+" for a scoped local activity")
	}
	return nil
}

// prepareLocal asks the claim to admit and run a scoped local activity at
// the frontier.
func (r *workflowReplay) prepareLocal(name, arguments string, options workflowcontext.ActivityOptions, scope string) error {
	if r.claimedUpdate != nil {
		return r.yield(nil)
	}
	if err := r.checkpointable(); err != nil {
		return err
	}
	r.preparedIntent = &preparedIntent{
		checkpoint: slices.Clone(r.prefix), start: len(r.steps) + 1,
		calls: []preparedCall{{sequence: r.nextSequence(), descriptor: localDescriptor(name, arguments, options, scope), attempt: 1}},
	}
	return r.yield(nil)
}

// resumeLocal asks the claim to run the next attempt of a recorded local
// activity that has no outcome, or to recover the attempt a lost claim
// left running.
func (r *workflowReplay) resumeLocal(step replayStep, descriptor workflowCommand) error {
	if r.claimedUpdate != nil {
		return r.yield(nil)
	}
	if r.prepared == nil {
		r.fault = errors.New("a recorded local activity has no outcome, and this worker did not negotiate prepared_local_activities")
		return r.fault
	}
	r.preparedIntent = &preparedIntent{calls: []preparedCall{r.pendingLocal(step, r.cursor+1, descriptor)}}
	return r.yield(nil)
}

func (r *workflowReplay) pendingLocal(step replayStep, sequence int, descriptor workflowCommand) preparedCall {
	activity := step.activity
	if activity.inlineArguments != "" && descriptor.Arguments != nil {
		// A further attempt gets the recorded arguments, like a remote
		// activity's.
		descriptor.Arguments = &avroEnvelope{Codec: descriptor.Arguments.Codec, Blob: activity.inlineArguments}
	}
	if policy := activity.schedule.CancellationPolicy; policy != "" {
		descriptor.CancellationPolicy = policy
	}
	if recorded := activity.schedule.Policy.ActivityRetryPolicy; recorded.MaxAttempts > 0 {
		descriptor.RetryPolicy = &recorded
	}
	return preparedCall{
		sequence: sequence, descriptor: descriptor, attempt: activity.started + 1, recover: activity.attempt != "",
	}
}

// admitLocalGroup asks the claim to admit a Parallel group with local
// members at the frontier. Native schedules the group's remote members
// and admits its local members together.
func (r *workflowReplay) admitLocalGroup(base int, commands []workflowCommand) error {
	if r.observing || r.offline {
		r.prefix = append(r.prefix, commands...)
		return r.yield(nil)
	}
	if r.claimedUpdate != nil {
		return r.yield(nil)
	}
	if !r.preparedGroups() {
		r.fault = errors.New("local activities in Parallel need a Server that advertises prepared_local_activity_groups")
		return r.fault
	}
	if err := r.checkpointable(); err != nil {
		return err
	}
	r.preparedIntent = &preparedIntent{
		checkpoint: slices.Clone(r.prefix), start: len(r.steps) + 1, group: commands, groupStart: base,
	}
	return r.yield(nil)
}
