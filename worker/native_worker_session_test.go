package worker

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The workflow that recorded the native-3.62.0-worker-session-*-export.json
// files (sdk-go#294). See testdata/README.md.
const sessionLiveQueue = "fixture.dev-server-session"

type sessionLiveJob struct {
	ID   string `json:"id"`
	Mode string `json:"mode"`
}

var (
	sessionLiveFlow    = dw.Workflow[sessionLiveJob, string](sessionLiveQueue)
	sessionLiveUse     = dw.Activity[sessionLiveJob, string](sessionLiveQueue + ".use")
	sessionLiveRelease = dw.Activity[sessionLiveJob, string](sessionLiveQueue + ".release")
)

var sessionLiveExports = []string{"several", "closed", "lost", "taken-over"}

type sessionOptions = workflow.WorkerSessionOptions

// sessionChange edits a call's session in replay, and returning nil drops it.
type sessionChange func(*sessionOptions) *sessionOptions

// sessionLiveWorkflow is the recorded workflow. change, when set, edits the
// session of every activity call.
func sessionLiveWorkflow(change sessionChange) func(workflow.Context, sessionLiveJob) (string, error) {
	return func(ctx workflow.Context, job sessionLiveJob) (string, error) {
		session := &workflow.WorkerSessionOptions{
			ID: "documents:" + job.ID, Requirements: []string{"fs:documents"},
			LeaseDuration: 4 * time.Second, TTL: 10 * time.Minute,
		}
		options := workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
			WorkerSession: session,
		}
		call := func(ref dw.ActivityRef[sessionLiveJob, string], scheduleToStart time.Duration) (string, error) {
			current := options
			current.ScheduleToStartTimeout = scheduleToStart
			if change != nil {
				edited := *session
				current.WorkerSession = change(&edited)
			}
			return workflow.CallActivityWithOptions(ctx, ref, job, current)
		}
		refused := func(err error, label string) (string, error) {
			var activity *dw.ActivityError
			if !errors.As(err, &activity) {
				return "", fmt.Errorf("activity returned %v", err)
			}
			return label + string(activity.TimeoutKind), nil
		}
		switch job.Mode {
		case "several":
			first, err := call(sessionLiveUse, 0)
			if err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, 6*time.Second); err != nil {
				return "", err
			}
			second, err := call(sessionLiveUse, 0)
			if err != nil {
				return "", err
			}
			third, err := call(sessionLiveRelease, 0)
			if err != nil {
				return "", err
			}
			return strings.Join([]string{first, second, third}, ","), nil
		case "closed":
			first, err := call(sessionLiveRelease, 0)
			if err != nil {
				return "", err
			}
			_, err = call(sessionLiveUse, 5*time.Second)
			label, err := refused(err, ",refused:")
			return first + label, err
		case "lost":
			session.NoReacquire = true
			first, err := call(sessionLiveUse, 0)
			if err != nil {
				return "", err
			}
			_, err = call(sessionLiveUse, 5*time.Second)
			label, err := refused(err, ",lost:")
			return first + label, err
		case "taken-over":
			session.LeaseDuration = 0
			first, err := call(sessionLiveUse, 0)
			if err != nil {
				return "", err
			}
			second, err := call(sessionLiveUse, 0)
			if err != nil {
				return "", err
			}
			return first + "," + second, nil
		}
		return "", errors.New("unknown mode")
	}
}

func sessionLiveRegistry(t *testing.T, change sessionChange) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterWorkflow(&registry, sessionLiveFlow, sessionLiveWorkflow(change)); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func readSessionExport(t *testing.T, name string) []byte {
	t.Helper()
	export, err := os.ReadFile("testdata/native-3.62.0-worker-session-" + name + "-export.json")
	if err != nil {
		t.Fatal(err)
	}
	return export
}

func TestNativeWorkerSessionExportsReplay(t *testing.T) {
	for _, name := range sessionLiveExports {
		if err := ReplayExport(t.Context(), sessionLiveRegistry(t, nil), readSessionExport(t, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A changed or removed session applies to later activities. A recorded
// activity keeps the session it was scheduled with.
func TestNativeWorkerSessionExportsReplayAChangedSession(t *testing.T) {
	edit := func(change func(*sessionOptions)) sessionChange {
		return func(session *sessionOptions) *sessionOptions {
			change(session)
			return session
		}
	}
	for field, change := range map[string]sessionChange{
		"ID":           edit(func(s *sessionOptions) { s.ID += "-2" }),
		"lease":        edit(func(s *sessionOptions) { s.LeaseDuration += time.Second }),
		"TTL":          edit(func(s *sessionOptions) { s.TTL = time.Hour }),
		"requirements": edit(func(s *sessionOptions) { s.Requirements = nil }),
		"concurrency":  edit(func(s *sessionOptions) { s.MaxConcurrentActivities = 2 }),
		"must exist":   edit(func(s *sessionOptions) { s.MustExist = true }),
		"reacquire":    edit(func(s *sessionOptions) { s.NoReacquire = !s.NoReacquire }),
		"queue":        edit(func(s *sessionOptions) { s.TaskQueue = sessionLiveQueue }),
		"removed":      func(*sessionOptions) *sessionOptions { return nil },
	} {
		t.Run(field, func(t *testing.T) {
			for _, name := range sessionLiveExports {
				if err := ReplayExport(t.Context(), sessionLiveRegistry(t, change), readSessionExport(t, name)); err != nil {
					t.Errorf("%s: %v", name, err)
				}
			}
		})
	}
}

// Requirements are a set: their order and repeats do not change the session.
func TestNativeWorkerSessionExportsReplayEqualRequirements(t *testing.T) {
	same := func(s *sessionOptions) *sessionOptions {
		s.Requirements = []string{" fs:documents", "fs:documents"}
		return s
	}
	if err := ReplayExport(t.Context(), sessionLiveRegistry(t, same), readSessionExport(t, "several")); err != nil {
		t.Fatal(err)
	}
}
