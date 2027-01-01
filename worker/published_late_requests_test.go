package worker

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/workflow"
)

// TestPublishedServerReplaysRunsThatNeverGotTheirCancellation requests a
// cancellation that the workflow never gets: it's in a shielded scope, or it's
// about to end. However such a run ends, its history replays, and it answers
// queries.
func TestPublishedServerReplaysRunsThatNeverGotTheirCancellation(t *testing.T) {
	endpoint, token := os.Getenv("DW_TEST_SERVER_URL"), os.Getenv("DW_TEST_SERVER_TOKEN")
	if endpoint == "" {
		t.Skip("set DW_TEST_SERVER_URL and DW_TEST_SERVER_TOKEN to run against a published Server image")
	}
	const (
		atOnce     = "before the first step"
		last       = "after the last step"
		update     = "with an update behind the end"
		shielded   = "in a shielded scope"
		scopes     = "before a scope's cancellation"
		child      = "with a child behind the end"
		fails      = "the workflow fails"
		continues  = "the workflow continues as new"
		terminated = "the run is terminated"
		timedOut   = "the run times out"
		cleanupEnd = "the time for the cleanup ends"
	)
	ends := map[string]string{fails: "WorkflowFailed", continues: "WorkflowContinuedAsNew", terminated: "WorkflowTerminated",
		timedOut: "WorkflowTimedOut", cleanupEnd: "WorkflowCancelled"}
	for _, form := range []string{atOnce, last, update, shielded, scopes, child, fails, continues, terminated, timedOut, cleanupEnd} {
		t.Run(form, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			queue := "late-requests-" + rand.Text()
			flow, long := dw.Workflow[aroundStep, string](queue), dw.Workflow[aroundStep, string](queue+".long")
			note, state := dw.Update[aroundStep, string]("note"), dw.Query[aroundStep, string]("state")
			type place struct{ at string }
			type placeKey struct{}
			body := func(ctx workflow.Context, _ *workflow.CancellationScope) error {
				if err := workflow.Sleep(ctx, 2*time.Second); err != nil {
					return err
				}
				switch form {
				case scopes:
					var cancelled *workflow.CancellationError
					err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{}, func(ctx workflow.Context, scope *workflow.CancellationScope) error {
						if err := scope.Cancel(ctx, workflow.ScopeCancelOptions{Reason: "enough"}); err != nil {
							return err
						}
						return workflow.Sleep(ctx, time.Hour)
					})
					if !errors.As(err, &cancelled) {
						return errors.Join(errors.New("the scope wasn't cancelled"), err)
					}
				case terminated, timedOut, cleanupEnd:
					return workflow.Sleep(ctx, time.Hour)
				}
				return workflow.Sleep(ctx, time.Second)
			}
			var registry Registry
			must(errors.Join(
				RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in aroundStep) (string, error) {
					now := &place{"started"}
					ctx = workflow.WithValue(ctx, placeKey{}, now)
					switch form {
					case atOnce:
						return "done", nil
					case last, update:
						return "done", workflow.Sleep(ctx, 2*time.Second)
					}
					if in.What == "again" {
						return "done", nil
					}
					if form == child {
						left, err := workflow.PrepareChildWorkflow(long, aroundStep{})
						if err != nil {
							return "", err
						}
						if _, err := workflow.Select(ctx, workflow.PrepareTimer(time.Second), left); err != nil {
							return "", err
						}
					}
					if err := workflow.WithCancellationScope(ctx, workflow.CancellationScopeOptions{Shielded: true}, body); err != nil {
						return "", err
					}
					now.at = "after the scope"
					switch form {
					case fails:
						return "", errors.New("no more")
					case continues:
						return "", workflow.ContinueAsNew(ctx, aroundStep{"again"})
					}
					return "done", nil
				}),
				RegisterWorkflow(&registry, long, func(ctx workflow.Context, _ aroundStep) (string, error) {
					return "", workflow.Sleep(ctx, time.Hour)
				}),
				RegisterUpdate(&registry, flow, note, func(_ workflow.Context, in aroundStep) (string, error) { return in.What, nil }),
				RegisterQuery(&registry, flow, state, func(ctx workflow.ReadOnlyContext, _ aroundStep) (string, error) {
					now, began := ctx.Value(placeKey{}).(*place)
					if !began {
						return "no step", nil
					}
					return now.at, nil
				}),
			))

			gate := &recordGate{}
			working, stop := context.WithCancel(ctx)
			stopped := make(chan error, 1)
			running := New(&registry, Config{Endpoint: endpoint, Token: token, WorkerID: queue, TaskQueue: queue, HTTPClient: &http.Client{Transport: gate}})
			go func() { stopped <- running.Run(working) }()
			defer func() {
				gate.release()
				stop()
				if err := <-stopped; err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
			sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
			must(err)
			if form == atOnce {
				gate.close("/complete")
			}
			options := client.StartOptions{WorkflowID: queue, TaskQueue: queue}
			if form == timedOut {
				options.RunTimeout = 6 * time.Second
			}
			handle, err := client.Start(ctx, sdk, flow, options, aroundStep{})
			must(err)
			kinds := func() (kinds []string) {
				for event, err := range handle.HistoryEvents(context.WithoutCancel(ctx), client.HistoryOptions{}) {
					must(err)
					kinds = append(kinds, event.EventType)
				}
				return kinds
			}
			until := func(kind string, count int) {
				t.Helper()
				for found := 0; found < count; time.Sleep(50 * time.Millisecond) {
					if ctx.Err() != nil {
						t.Fatalf("no %s in %v", kind, kinds())
					}
					found = len(slices.DeleteFunc(kinds(), func(other string) bool { return other != kind }))
				}
			}

			until("WorkflowStarted", 1)
			switch form {
			case atOnce:
				time.Sleep(time.Second) // The worker has the task by then.
			case child:
				until("TimerScheduled", 2)
			default:
				until("TimerScheduled", 1)
			}
			if form == last || form == update {
				gate.close("/complete")
				until("TimerFired", 1)
			}
			stopping := client.CancelOptions{Reason: "stop"}
			if form == cleanupEnd {
				stopping.CleanupTimeout = 5 * time.Second
			}
			_, err = handle.Cancel(ctx, stopping)
			must(err)
			if form == update {
				_, err := client.StartUpdate(ctx, handle, note, aroundStep{"late"}, client.UpdateOptions{})
				must(err)
			}
			gate.release()
			if form == terminated {
				until("TimerScheduled", 2)
				_, err := handle.Terminate(ctx, client.TerminationOptions{Reason: "stop"})
				must(err)
			}
			end := ends[form]
			if end == "" {
				end = "WorkflowCompleted"
			}
			until(end, 1)
			if form == update {
				until("UpdateCompleted", 1)
			}
			if got := kinds(); slices.Contains(got, "CooperativeCancellationDelivered") || !slices.Contains(got, "CooperativeCancellationRequested") {
				t.Fatalf("history = %v", got)
			}
			export := lateExport(ctx, t, endpoint, token, handle.WorkflowID, handle.RunID)
			if err := ReplayExport(ctx, &registry, export); err != nil {
				t.Errorf("replay: %v; history = %v", err, kinds())
			}
			if form == continues {
				page, err := sdk.ListRuns(ctx, queue, client.RunListOptions{})
				must(err)
				for _, run := range page.Runs {
					if run.RunID != handle.RunID {
						must(ReplayContinuation(ctx, &registry, export, lateExport(ctx, t, endpoint, token, queue, run.RunID)))
					}
				}
				return
			}
			want := "after the scope"
			if form == atOnce {
				want = "no step"
			} else if slices.Contains([]string{last, update, terminated, timedOut, cleanupEnd}, form) {
				want = "started"
			}
			if got, err := client.Query(ctx, handle, state, aroundStep{}); err != nil || got != want {
				t.Errorf("query: %q, %v; want %q", got, err, want)
			}
		})
	}
}

func lateExport(ctx context.Context, t *testing.T, endpoint, token, id, run string) []byte {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(endpoint, "/")+"/api/workflows/"+id+"/runs/"+run+"/history/export", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	request.Header.Set("X-Namespace", "default")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var export json.RawMessage
	if err := json.NewDecoder(response.Body).Decode(&export); err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("export: HTTP %d, %v", response.StatusCode, err)
	}
	return export
}
