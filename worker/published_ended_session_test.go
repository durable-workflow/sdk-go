package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

// From Server 3.86.0 on, an activity fails before any attempt if its worker
// session has ended for good.
var (
	sessionUse   = dw.Activity[messageInput, string]("use")
	sessionClose = dw.Activity[messageInput, string]("close")
)

// inClosedSession closes its session and then uses it in each kind of step. It
// returns the type of each failure.
func inClosedSession(ctx workflow.Context) (string, error) {
	options := workflow.ActivityOptions{WorkerSession: &workflow.WorkerSessionOptions{ID: ctx.WorkflowID()}}
	if _, err := workflow.CallActivityWithOptions(ctx, sessionClose, messageInput{}, options); err != nil {
		return "", err
	}
	use := func(ctx workflow.Context) (string, error) {
		return workflow.CallActivityWithOptions(ctx, sessionUse, messageInput{}, options)
	}
	step := func(ctx workflow.Context) (string, error) {
		return workflow.CallActivity(ctx, sessionUse, messageInput{})
	}
	var failures []string
	for _, run := range []func() error{
		func() error { _, err := use(ctx); return err },
		func() error {
			return workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				_, err := use(ctx)
				return err
			})
		},
		func() error { _, err := workflow.Parallel(ctx, step, use); return err },
		func() error {
			outcomes, err := workflow.ParallelSettled(ctx, use, step)
			if err == nil && outcomes[1].Err == nil {
				err = outcomes[0].Err
			}
			return err
		},
		func() error {
			future := workflow.PrepareActivityWithOptions(sessionUse, messageInput{}, options)
			if _, err := workflow.Select(ctx, future, workflow.PrepareTimer(time.Hour)); err != nil {
				return err
			}
			_, err := future.Get(ctx)
			return err
		},
	} {
		failure, err := sessionEnded(run())
		if err != nil {
			return "", err
		}
		failures = append(failures, failure)
	}
	return strings.Join(failures, ","), nil
}

const inClosedSessionFails = "worker_session_ended,worker_session_ended,worker_session_ended,worker_session_ended,worker_session_ended"

// sessionEnded returns the type of an activity's failure.
func sessionEnded(err error) (string, error) {
	var activity *dw.ActivityError
	var failure *dw.ApplicationError
	if !errors.As(err, &activity) || activity.AttemptID != "" || !errors.As(err, &failure) || failure.Message == "" {
		return "", errors.Join(errors.New("the activity didn't fail before its first attempt"), err)
	}
	return failure.Type, nil
}

func TestReplayOfActivitiesThatFailBeforeAnAttempt(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.86.0/closed-session.json")
	if err != nil {
		t.Fatal(err)
	}
	var recorded struct {
		Workflow struct {
			Type string `json:"workflow_type"`
		} `json:"workflow"`
	}
	if err := json.Unmarshal(export, &recorded); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]string{"handled": "", "another result": "changed"} {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, dw.Workflow[messageInput, string](recorded.Workflow.Type), func(ctx workflow.Context, _ messageInput) (string, error) {
			result, err := inClosedSession(ctx)
			return result + change, err
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.ReplayExport(t.Context(), &registry, export); (err != nil) != (change != "") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestPublishedServerFailsTheActivitiesOfAClosedSession(t *testing.T) {
	run := newSessionRun(t, inClosedSession)
	run.ends(inClosedSessionFails)
}

// The worker that holds the session is lost, and no other one may go on with
// it. A failure that the workflow doesn't handle ends the run.
func TestPublishedServerFailsTheActivityOfALostSession(t *testing.T) {
	for name, running := range map[string]bool{"between two activities": false, "in the activity's first attempt": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newSessionRun(t, func(ctx workflow.Context) (string, error) {
				options := workflow.ActivityOptions{
					WorkerSession:    &workflow.WorkerSessionOptions{ID: ctx.WorkflowID(), LeaseDuration: 3 * time.Second, NoReacquire: true},
					HeartbeatTimeout: 2 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 3},
				}
				if _, err := workflow.CallActivityWithOptions(ctx, sessionUse, messageInput{}, options); err != nil {
					return "", err
				}
				if _, err := awaitMessages(ctx, 1); err != nil {
					return "", err
				}
				return workflow.CallActivityWithOptions(ctx, sessionUse, messageInput{"wait"}, options)
			})
			run.waitFor("ActivityCompleted", 1)
			if running {
				run.tell("go on")
				run.waitFor("ActivityStarted", 2)
			}
			run.lost.Store(true)
			run.stop()
			run.lost.Store(false)
			time.Sleep(4 * time.Second)
			if !running {
				run.tell("go on")
			}
			run.work(run.endpoint)
			_, err := run.handle.Result(run.ctx)
			var failed *client.Error
			if !errors.As(err, &failed) || !strings.Contains(failed.Detail, "session") {
				t.Fatalf("the run ended with %v: %v", err, run.kinds())
			}
			if export, err := run.handle.ExportPortableHistory(run.ctx, client.PortableHistoryOptions{}); err != nil {
				t.Fatal(err)
			} else if err := worker.ReplayExport(run.ctx, &run.registry, export); err != nil {
				t.Fatalf("replay: %v: %v", err, run.kinds())
			}
		})
	}
}

// sessionRun can lose its worker: while lost is set, no request gets through,
// so nobody hears that the worker stops.
type sessionRun struct {
	*messageRun
	lost atomic.Bool
}

func (run *sessionRun) RoundTrip(request *http.Request) (*http.Response, error) {
	if run.lost.Load() {
		return nil, io.ErrUnexpectedEOF
	}
	return http.DefaultTransport.RoundTrip(request)
}

func newSessionRun(t *testing.T, code func(workflow.Context) (string, error)) *sessionRun {
	t.Helper()
	run := &sessionRun{messageRun: newMessageRun(t, code)}
	run.stop()
	sdk, err := client.New(client.Config{Endpoint: run.endpoint, Token: run.token})
	if err != nil {
		t.Fatal(err)
	}
	server, err := sdk.ClusterInfo(run.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(server.Version, "3.84.") || strings.HasPrefix(server.Version, "3.85.") {
		t.Skip("before Server 3.86.0, such an activity waits")
	}
	if err := errors.Join(
		worker.RegisterActivity(&run.registry, sessionUse, func(ctx context.Context, in messageInput) (string, error) {
			if in.Text == "wait" {
				<-ctx.Done()
			}
			return "used", ctx.Err()
		}),
		worker.RegisterActivity(&run.registry, sessionClose, func(ctx context.Context, _ messageInput) (string, error) { return "", worker.CloseWorkerSession(ctx) }),
	); err != nil {
		t.Fatal(err)
	}
	run.http = &http.Client{Transport: run}
	run.work(run.endpoint)
	return run
}
