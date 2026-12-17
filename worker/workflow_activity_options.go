package worker

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"

	"go.durable-workflow.com/sdk/internal/workflowcontext"
)

type activitySchedule struct {
	Arguments          json.RawMessage `json:"arguments"`
	Queue              string          `json:"queue"`
	CancellationPolicy string          `json:"cancellation_policy"`
	// WorkerSession is the session routing Native records for a session
	// activity (server#1655). It is absent for other activities.
	WorkerSession json.RawMessage `json:"worker_session"`
	Policy        struct {
		workflowcontext.ActivityRetryPolicy
		workflowcontext.ActivityTimeouts
	} `json:"retry_policy"`
}

// matches checks explicit options against the effective schedule recorded by
// the Server. Older histories can omit both the queue and the policy.
func (schedule activitySchedule) matches(options workflowcontext.ActivityOptions) bool {
	if options.TaskQueue != "" && options.TaskQueue != schedule.Queue {
		return false
	}
	if !schedule.sessionMatches(options.WorkerSession) {
		return false
	}
	if options.CancellationPolicy != "" {
		recorded := schedule.CancellationPolicy
		if recorded == "" {
			recorded = "try_cancel"
		}
		if options.CancellationPolicy != recorded {
			return false
		}
	}
	recorded := schedule.Policy
	if (options.StartToClose != 0 && options.StartToClose != recorded.StartToClose) ||
		(options.ScheduleToStart != 0 && options.ScheduleToStart != recorded.ScheduleToStart) ||
		(options.ScheduleToClose != 0 && options.ScheduleToClose != recorded.ScheduleToClose) ||
		(options.Heartbeat != 0 && options.Heartbeat != recorded.Heartbeat) {
		return false
	}
	policy := options.RetryPolicy
	return policy == nil ||
		(policy.MaxAttempts == max(1, recorded.MaxAttempts) &&
			slices.Equal(policy.BackoffSeconds, recorded.BackoffSeconds) &&
			slices.Equal(policy.NonRetryableErrorTypes, recorded.NonRetryableErrorTypes))
}

func validActivityTimeout(kind string) bool {
	switch kind {
	case "schedule_to_start", "start_to_close", "schedule_to_close", "heartbeat", "deadline_exceeded":
		return true
	default:
		return false
	}
}

// sessionMatches compares the authored session with the recorded one. A
// history without the field, from Native before server#1655 or for an
// activity scheduled without a session, accepts any session. A recorded
// session must be authored again with the same options, and an explicit
// null only without one.
func (schedule activitySchedule) sessionMatches(authored *workflowcontext.WorkerSession) bool {
	raw := bytes.TrimSpace(schedule.WorkerSession)
	if len(raw) == 0 {
		return true
	}
	if bytes.Equal(raw, []byte("null")) {
		return authored == nil
	}
	recorded, ok := recordedWorkerSession(raw)
	return ok && authored.Equal(recorded)
}

// recordedWorkerSession reads Native's activity_options.worker_session
// snapshot, where omitted options are null, with the Server's defaults.
func recordedWorkerSession(raw json.RawMessage) (*workflowcontext.WorkerSession, bool) {
	var snapshot struct {
		ID           string   `json:"session_id"`
		Connection   *string  `json:"connection"`
		Queue        *string  `json:"queue"`
		Requirements []string `json:"requirements"`
		Lease        *int64   `json:"lease_seconds"`
		TTL          *int64   `json:"ttl_seconds"`
		Activities   *int     `json:"max_concurrent_activities"`
		Create       *bool    `json:"create_if_missing"`
		Reacquire    *bool    `json:"allow_reacquire_after_failure"`
	}
	if json.Unmarshal(raw, &snapshot) != nil {
		return nil, false
	}
	// A Go workflow cannot route a session through a queue connection.
	if snapshot.Connection != nil && strings.TrimSpace(*snapshot.Connection) != "" {
		return nil, false
	}
	session := &workflowcontext.WorkerSession{
		ID: strings.TrimSpace(snapshot.ID), Requirements: []string{},
		LeaseSeconds: 120, TTLSeconds: 1800, MaxConcurrentActivities: 1,
		CreateIfMissing: true, AllowReacquireAfterFailure: true,
	}
	if session.ID == "" {
		return nil, false
	}
	if snapshot.Queue != nil {
		session.Queue = strings.TrimSpace(*snapshot.Queue)
	}
	for _, requirement := range snapshot.Requirements {
		if requirement = strings.TrimSpace(requirement); requirement != "" {
			session.Requirements = append(session.Requirements, requirement)
		}
	}
	slices.Sort(session.Requirements)
	session.Requirements = slices.Compact(session.Requirements)
	if snapshot.Lease != nil && *snapshot.Lease > 0 {
		session.LeaseSeconds = *snapshot.Lease
	}
	if snapshot.TTL != nil && *snapshot.TTL > 0 {
		session.TTLSeconds = *snapshot.TTL
	}
	if snapshot.Activities != nil && *snapshot.Activities > 0 {
		session.MaxConcurrentActivities = *snapshot.Activities
	}
	if snapshot.Create != nil {
		session.CreateIfMissing = *snapshot.Create
	}
	if snapshot.Reacquire != nil {
		session.AllowReacquireAfterFailure = *snapshot.Reacquire
	}
	return session, true
}
