package worker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func childTurnHistoryEvent(t *testing.T, kind string, seq, runNumber int, at time.Time) historyEvent {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"sequence": 1, "workflow_link_id": "child-link", "child_call_id": "child-link",
		"child_workflow_instance_id": "child-instance", "child_workflow_run_id": "child-run",
		"child_workflow_type": "fixture.child", "child_run_number": runNumber,
	})
	if err != nil {
		t.Fatal(err)
	}
	return historyEvent{Kind: kind, Sequence: seq, Recorded: at, Payload: payload}
}

const legacyResumeSigningKey = "test-legacy-signing-key"

func TestReplayTrackedPlainChild(t *testing.T) {
	var registry Registry
	parent := dw.Workflow[dw.Unit, string]("fixture.child-parent")
	child := dw.Workflow[dw.Unit, string]("fixture.child")
	if err := RegisterWorkflow(&registry, parent, func(ctx workflow.Context, input dw.Unit) (string, error) {
		return workflow.CallChildWorkflow(ctx, child, input)
	}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		edit   func(*workflowTurnProjection, map[string]any)
		legacy string
		key    string
		want   string
	}{
		{name: "result applied in the successor"},
		{name: "wrong child", edit: func(_ *workflowTurnProjection, payload map[string]any) {
			payload["child_workflow_run_id"] = "unrelated"
		}, want: "child outcome differs from its active run"},
		{name: "grouped result", edit: func(_ *workflowTurnProjection, payload map[string]any) {
			payload["parallel_group_id"] = "group-1"
		}, want: "invalid or unsupported parallel group metadata"},
		{name: "startup event is not a result", edit: func(p *workflowTurnProjection, _ map[string]any) {
			p.Inputs[0].HistorySequence = 4
		}, want: "does not name a recorded application"},
		{name: "result already inside the previous turn", edit: func(p *workflowTurnProjection, _ map[string]any) {
			previousEnd := 5
			p.Turns[0].HistoryEnd = &previousEnd
		}, want: "does not name a recorded application"},
		{name: "legacy tracked export lacks the application", edit: func(p *workflowTurnProjection, _ map[string]any) {
			p.Inputs = []workflowTaskTurnInput{}
		}, want: "has no input application on a later workflow turn"},
		{name: "completed legacy resume task proves the application", legacy: "match"},
		{name: "signed legacy resume evidence", legacy: "signed", key: legacyResumeSigningKey},
		{name: "legacy resume evidence requires the configured signature", legacy: "match", key: legacyResumeSigningKey, want: "has no input application"},
		{name: "legacy resume task has the wrong child run", legacy: "wrong child", want: "has no input application"},
		{name: "legacy resume task did not author the completion", legacy: "wrong writer", want: "has no input application"},
		{name: "legacy resume task is duplicated", legacy: "duplicate", want: "has no input application"},
		{name: "marked child task is missing its explicit application", legacy: "marked", want: "has no input application"},
		{name: "legacy task evidence has an invalid checksum", legacy: "tampered", want: "has no input application"},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
			finished := start.Add(time.Second)
			childBlob := encodeHistoryValue(t, "same")
			scheduled := childTurnHistoryEvent(t, "ChildWorkflowScheduled", 3, 0, start)
			started := childTurnHistoryEvent(t, "ChildRunStarted", 4, 1, start)
			result := childTurnHistoryEvent(t, "ChildRunCompleted", 5, 1, finished)
			var bundle, resultPayload map[string]any
			if err := json.Unmarshal(timerResultBundle(t, start, scheduled, started, childBlob), &bundle); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(result.Payload, &resultPayload); err != nil {
				t.Fatal(err)
			}
			resultPayload["child_status"], resultPayload["closed_reason"] = "completed", "completed"
			resultPayload["result"] = avroEnvelope{Codec: "avro", Blob: childBlob}
			firstEnd, finalEnd := 4, 6
			projection := workflowTurnProjection{
				Turns: []workflowTaskTurn{
					{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd},
					{Sequence: 2, HistoryStart: 5, HistoryEnd: &finalEnd},
				},
				Inputs: []workflowTaskTurnInput{{HistorySequence: 5, TurnSequence: 2}},
			}
			if test.edit != nil {
				test.edit(&projection, resultPayload)
			}
			bundle["schema_version"] = 3
			bundle["workflow_task_turns"], bundle["workflow_task_turn_inputs"] = projection.Turns, projection.Inputs
			run := bundle["workflow"].(map[string]any)
			run["workflow_type"], run["last_history_sequence"] = "fixture.child-parent", finalEnd
			events := bundle["history_events"].([]any)
			completion := events[4].(map[string]any)
			completion["sequence"], completion["recorded_at"] = finalEnd, finished
			bundle["history_events"] = append(events[:4], map[string]any{
				"type": result.Kind, "sequence": result.Sequence, "recorded_at": result.Recorded, "payload": resultPayload,
			}, completion)
			if test.legacy != "" {
				addLegacyChildTask(t, bundle, completion, test.legacy)
			}
			raw, err := json.Marshal(bundle)
			if err != nil {
				t.Fatal(err)
			}
			err = ReplayExportWithOptions(t.Context(), &registry, raw, ReplayOptions{SigningKey: test.key})
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Fatalf("replay error = %v, want %q", err, test.want)
			}
		})
	}
}

func addLegacyChildTask(t *testing.T, bundle, completion map[string]any, mode string) {
	t.Helper()
	bundle["workflow_task_turn_inputs"] = []workflowTaskTurnInput{}
	bundle["workflow"].(map[string]any)["source_runtime"] = "standalone_server"
	completion["workflow_task_id"] = "child-resume"
	payload := map[string]any{
		"workflow_wait_kind": "child", "open_wait_id": "child:child-link", "child_call_id": "child-link",
		"child_workflow_run_id": "child-run", "resume_source_kind": "child_workflow_run", "resume_source_id": "child-run",
		"workflow_sequence": json.Number("1"), "workflow_event_type": "ChildRunCompleted",
	}
	task := map[string]any{"id": "child-resume", "type": "workflow", "status": "completed", "payload": payload}
	bundle["tasks"] = []any{task}
	switch mode {
	case "wrong child":
		payload["child_workflow_run_id"] = "unrelated"
	case "wrong writer":
		completion["workflow_task_id"] = "unrelated"
	case "duplicate":
		bundle["tasks"] = []any{task, task}
	case "marked":
		payload["child_resume_event_id"] = "result"
	}
	// Normalize fixture structs and times into the same JSON values used by
	// an actual export before computing its checksum.
	delete(bundle, "integrity")
	raw, err := json.Marshal(bundle)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeHistoryJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := encodeHistoryCanonicalJSON(decoded)
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(canonical)
	integrity := map[string]any{
		"canonicalization": "json-recursive-ksort-v1", "checksum_algorithm": "sha256", "checksum": hex.EncodeToString(checksum[:]),
	}
	if mode == "signed" {
		mac := hmac.New(sha256.New, []byte(legacyResumeSigningKey))
		_, _ = mac.Write(canonical)
		integrity["signature_algorithm"] = "hmac-sha256"
		integrity["signature"] = hex.EncodeToString(mac.Sum(nil))
	}
	bundle["integrity"] = integrity
	if mode == "tampered" {
		task["created_at"] = "2026-12-06T00:00:01Z"
	}
}

func TestClaimWithPlainChildInputDoesNotRequireStagedPatches(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	start := claim.Clock.Start
	outcome := childTurnHistoryEvent(t, "ChildRunCompleted", 5, 1, start.Add(time.Second))
	var payload map[string]any
	if err := json.Unmarshal(outcome.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	payload["child_status"], payload["closed_reason"] = "completed", "completed"
	payload["result"] = avroEnvelope{Codec: "avro", Blob: encodeHistoryValue(t, "same")}
	var err error
	outcome.Payload, err = json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	claim.Events = append(claim.Events, childTurnHistoryEvent(t, "ChildWorkflowScheduled", 3, 0, start),
		childTurnHistoryEvent(t, "ChildRunStarted", 4, 1, start), outcome)
	end := 4
	claim.LastSequence = 5
	claim.Turn = &workflowTaskTurn{Sequence: 2, HistoryStart: 5}
	claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, *claim.Turn}
	claim.Inputs = []workflowTaskTurnInput{}
	claim.PendingInput = &workflowTaskTurnInput{HistorySequence: 5, TurnSequence: 2}
	called := false
	worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, input dw.Unit) (string, error) {
		called = true
		ctx.Logger().Info("before child")
		result, err := workflow.CallChildWorkflow(ctx, dw.Workflow[dw.Unit, string]("fixture.child"), input)
		ctx.Logger().Info("after child")
		return result, err
	}, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request %s", r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}, workflowTurnsProtocol)
	var logs capturedRecords
	worker.logger = slog.New(captureHandler{store: &logs})
	if result, _ := worker.replayClaim(t.Context(), "/api/worker/workflow-tasks/task-1", &claim, nil); result.err == nil || called {
		t.Fatalf("unacknowledged child inputs reached workflow code: %v", result.err)
	}
	worker.childTurnInputs = true
	replayed, abandoned := worker.replayClaim(t.Context(), "/api/worker/workflow-tasks/task-1", &claim, nil)
	if abandoned || !called || replayed.err != nil || replayed.command == nil ||
		replayed.command.Type != "complete_workflow" || replayed.command.Result == nil ||
		replayed.command.Result.Blob != encodeHistoryValue(t, "same") {
		t.Fatalf("child input did not complete workflow replay: %+v", replayed)
	}
	if len(logs.records) != 1 || logs.records[0]["msg"] != "after child" {
		t.Fatalf("tracked workflow logs = %v, want only the open turn", logs.records)
	}

}

func TestTrackedChildPendingInputBindsToOpenTurn(t *testing.T) {
	for _, outcome := range []string{"ChildRunCompleted", "ChildRunFailed", "ChildRunCancelled", "ChildRunTerminated", "ChildRunStarted"} {
		t.Run(outcome, func(t *testing.T) {
			history := turnFixtureHistory("StartAccepted", "WorkflowStarted", "ChildWorkflowScheduled", "ChildRunStarted", outcome)
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link","child_workflow_run_id":"child-run"}`)
			firstEnd := 4
			current := workflowTaskTurn{Sequence: 2, HistoryStart: 5}
			plan := replayTurnPlan{
				projection: workflowTurnProjection{
					Turns: []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &firstEnd}, current},
				},
				current: &current,
				pending: &workflowTaskTurnInput{HistorySequence: 5, TurnSequence: 2},
			}
			step := []replayStep{{child: &childStep{}, openedAt: 3, resolvedAt: 5, resolved: time.Unix(1, 0)}}
			err := plan.bind(history, step)
			if outcome == "ChildRunStarted" {
				if err == nil {
					t.Fatal("child startup was accepted as a pending terminal outcome")
				}
				return
			}
			if err != nil || step[0].resumeTurn != 1 {
				t.Fatalf("resume turn = %d, error = %v", step[0].resumeTurn, err)
			}
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link","child_workflow_run_id":"child-run","parallel_group_id":"group"}`)
			if err := plan.bind(history, step); err == nil {
				t.Fatal("grouped outcome was accepted as a plain child's pending input")
			}
			history[4].Payload = json.RawMessage(`{"child_call_id":"child-link"}`)
			if err := plan.bind(history, step); err == nil {
				t.Fatal("outcome without a child run was accepted as a pending input")
			}
		})
	}
}
