package worker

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

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/workflowcontext"
	"go.durable-workflow.com/sdk/workflow"
)

func identityOf(ctx workflow.Context) string { return ctx.WorkflowID() + "|" + ctx.RunID() }

// Workflow code reads the workflow and run IDs of the claimed task (#447).
func TestRunOneWorkflowReadsTheClaimedWorkflowIdentity(t *testing.T) {
	var completions atomic.Int32
	claim := newWorkflowClaimFixture(t)
	worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if view := ctx.ReadOnly(); view.WorkflowID() != ctx.WorkflowID() || view.RunID() != ctx.RunID() {
			t.Error("the read-only view lost the run identity")
		}
		return identityOf(ctx), nil
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/complete":
			completions.Add(1)
			var received struct {
				Commands []workflowCommand `json:"commands"`
			}
			var result string
			if err := json.NewDecoder(r.Body).Decode(&received); err != nil || len(received.Commands) != 1 ||
				received.Commands[0].Result == nil || decodeTestResult(received.Commands[0].Result.Blob, &result) != nil ||
				result != "workflow-1|run-1" {
				t.Errorf("completion = %+v, result %q, err %v", received, result, err)
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
		default:
			t.Errorf("unexpected workflow route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil || completions.Load() != 1 {
		t.Fatalf("worked=%t completions=%d err=%v", worked, completions.Load(), err)
	}
}

// A continue-as-new successor reads its own run ID and the same workflow ID,
// and each replay of a run sees the identity its task names.
func TestWorkflowIdentityFollowsContinueAsNew(t *testing.T) {
	type input struct{ Count int64 }
	start := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	seen := map[string]int{}
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, in input) (string, error) {
		seen[identityOf(ctx)]++
		if in.Count == 0 {
			if err := workflow.Sleep(ctx, time.Second); err != nil {
				return "", err
			}
			if identityOf(ctx) != "order-42|run-1" {
				t.Errorf("identity after a durable wait = %q", identityOf(ctx))
			}
			return "", workflow.ContinueAsNew(ctx, input{Count: 1})
		}
		return identityOf(ctx), nil
	})
	first, err := avro.Marshal(input{})
	if err != nil {
		t.Fatal(err)
	}
	history := []historyEvent{
		{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"},
		timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start),
		timerEvent(4, "TimerFired", 1, "timer-1", 1, start.Add(time.Second)),
	}
	original := workflowcontext.Identity{WorkflowID: "order-42", RunID: "run-1"}
	for range 2 {
		continued, _ := runWorkflowReplay(t.Context(), history, start, first, handler, replayOptions{identity: original})
		if continued.err != nil || continued.command == nil || continued.command.Type != "continue_as_new" {
			t.Fatalf("first run = %+v, %v", continued.command, continued.err)
		}
	}
	second, err := avro.Marshal(input{Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	successorStart := start.Add(2 * time.Second)
	successor := []historyEvent{{
		Sequence: 1, Kind: "WorkflowStarted", Recorded: successorStart,
		Payload: json.RawMessage(`{"workflow_run_id":"run-2","continued_from_run_id":"run-1","workflow_link_id":"link"}`),
	}}
	completed, _ := runWorkflowReplay(t.Context(), successor, successorStart, second, handler,
		replayOptions{identity: workflowcontext.Identity{WorkflowID: "order-42", RunID: "run-2"}})
	var result string
	if completed.err != nil || completed.command == nil || completed.command.Result == nil ||
		decodeTestResult(completed.command.Result.Blob, &result) != nil || result != "order-42|run-2" {
		t.Fatalf("successor = %+v, result %q, err %v", completed.command, result, completed.err)
	}
	if seen["order-42|run-1"] != 2 || seen["order-42|run-2"] != 1 || len(seen) != 2 {
		t.Fatalf("identities seen = %v", seen)
	}
}

// A query reads the identity of the run it observes, even before the
// workflow reaches its first durable operation.
func TestQueryReadsTheObservedWorkflowIdentity(t *testing.T) {
	start := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	query := durableworkflow.Query[durableworkflow.Unit, string]("identity")
	ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.identity")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
		return durableworkflow.Unit{}, workflow.Sleep(ctx, time.Second)
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterQuery(&registry, ref, query, func(ctx workflow.ReadOnlyContext, _ durableworkflow.Unit) (string, error) {
		return ctx.WorkflowID() + "|" + ctx.RunID(), nil
	}); err != nil {
		t.Fatal(err)
	}
	decl, err := registry.declaration()
	if err != nil {
		t.Fatal(err)
	}
	worker := Registration{queries: decl.QueryHandlers, workflows: decl.WorkflowHandlers}
	arguments, err := json.Marshal(avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, []any{durableworkflow.Unit{}})})
	if err != nil {
		t.Fatal(err)
	}
	var decoded queryClaim
	if err := json.Unmarshal([]byte(`{"workflow_id":"order-42","run_id":"run-1"}`), &decoded); err != nil ||
		decoded.WorkflowID != "order-42" || decoded.Run != "run-1" {
		t.Fatalf("query claim identity = %q %q, %v", decoded.WorkflowID, decoded.Run, err)
	}
	opening := []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}
	for _, history := range [][]historyEvent{opening, append(opening, timerEvent(3, "TimerScheduled", 1, "timer-1", 1, start))} {
		claim := &queryClaim{
			Name: query.Name(), QueryArguments: arguments,
			workflowObservation: workflowObservation{
				WorkflowID: "order-42", Run: "run-1", Workflow: ref.Name(), Codec: "avro",
				Clock: replayClock{
					Schema: "durable-workflow.worker-replay-clock/v1", Source: "run_started_at", RunID: "run-1", Start: start,
				},
				WorkflowArguments: arguments, LastSequence: len(history), History: history,
			},
		}
		frame, err, abandoned := worker.executeQuery(t.Context(), claim)
		var got string
		if err != nil || abandoned || avro.Unmarshal(frame, &got) != nil || got != "order-42|run-1" {
			t.Fatalf("query over %d events = %q, err %v, abandoned %t", len(history), got, err, abandoned)
		}
	}
}

// An in-process run and the offline replay of its export read the same
// synthetic identity, so workflow code that branches on it replays.
func TestInProcessRunAndItsReplayReadTheSameIdentity(t *testing.T) {
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.identity")
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(ctx workflow.Context, _ durableworkflow.Unit) (string, error) {
		if ctx.WorkflowID() == "" || ctx.RunID() == "" {
			return "", context.Canceled
		}
		return identityOf(ctx), nil
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	run, err := RunWorkflowInProcess(t.Context(), &registry, ref, durableworkflow.Unit{}, start)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(run.Result, "in-process-") || run.Result != run.Result[:len(run.Result)/2]+"|"+run.Result[len(run.Result)/2+1:] {
		t.Fatalf("in-process identity = %q", run.Result)
	}
	if err := ReplayExport(t.Context(), &registry, run.History); err != nil {
		t.Fatalf("the export did not replay with its recorded identity: %v", err)
	}
	var export map[string]any
	if err := json.Unmarshal(run.History, &export); err != nil {
		t.Fatal(err)
	}
	export["workflow"].(map[string]any)["run_id"] = "another-run"
	changed, err := json.Marshal(export)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, changed); err == nil ||
		!strings.Contains(err.Error(), "workflow result differs from its recorded completion") {
		t.Fatalf("an export with another run ID replayed with %v", err)
	}
}

type identityFixtureInput struct {
	Hop int `json:"hop"`
}

type identityFixtureReport struct {
	WorkflowID         string `json:"workflow_id"`
	RunID              string `json:"run_id"`
	ActivityWorkflowID string `json:"activity_workflow_id"`
	ActivityRunID      string `json:"activity_run_id"`
}

// The Native 3.70.1 export of a continue-as-new successor replays offline
// with the identity it records. Workflow code compares the identity the
// activity recorded with its own, so another identity fails the replay.
func TestReplayPublishedNativeIdentityExport(t *testing.T) {
	export, err := os.ReadFile("testdata/native-3.70.1-identity-successor-export.json")
	if err != nil {
		t.Fatal(err)
	}
	const queue = "fixture.dev-server-identity"
	flow := durableworkflow.Workflow[identityFixtureInput, identityFixtureReport](queue)
	report := durableworkflow.Activity[durableworkflow.Unit, identityFixtureReport](queue + ".report")
	finish := durableworkflow.Signal[durableworkflow.Unit](queue + ".finish")
	var registry Registry
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in identityFixtureInput) (identityFixtureReport, error) {
		seen, err := workflow.CallActivityWithOptions(ctx, report, durableworkflow.Unit{}, workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second, RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 1},
		})
		if err != nil {
			return identityFixtureReport{}, err
		}
		if seen.ActivityWorkflowID != ctx.WorkflowID() || seen.ActivityRunID != ctx.RunID() {
			return identityFixtureReport{}, errors.New("the activity saw another identity")
		}
		if in.Hop == 0 {
			return identityFixtureReport{}, workflow.ContinueAsNew(ctx, identityFixtureInput{Hop: 1})
		}
		if _, err := workflow.AwaitSignal(ctx, finish); err != nil {
			return identityFixtureReport{}, err
		}
		seen.WorkflowID, seen.RunID = ctx.WorkflowID(), ctx.RunID()
		return seen, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, export); err != nil {
		t.Fatalf("replay the recorded identity: %v", err)
	}
	var bundle map[string]any
	if err := json.Unmarshal(export, &bundle); err != nil {
		t.Fatal(err)
	}
	bundle["workflow"].(map[string]any)["instance_id"] = "identity-2"
	changed, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, changed); err == nil {
		t.Fatal("an export with another workflow ID replayed")
	}
}
