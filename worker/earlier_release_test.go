package worker

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestRunOfAnEarlierReleaseIsRefusedBeforeItsWorkflowRuns(t *testing.T) {
	run := func(rows ...historyEvent) (error, bool) {
		started := false
		history := append([]historyEvent{{Kind: "StartAccepted"}, {Kind: "WorkflowStarted"}}, rows...)
		for index := range history {
			history[index].Sequence = index + 1
		}
		result, _ := runWorkflowReplay(t.Context(), history, history[0].Recorded, workflowUpdateTestInput(t), bindHandler(RegistrationSite{},
			func(workflow.Context, dw.Unit) (string, error) { started = true; return "", nil }), replayOptions{})
		return result.err, started
	}
	row := func(kind, payload string) historyEvent {
		return historyEvent{Kind: kind, Payload: json.RawMessage(payload)}
	}
	for name, rows := range map[string][]historyEvent{
		"a condition's occurrence":          {row("ConditionWaitOpened", `{"condition_wait_occurrence_id":"1"}`)},
		"a signal's value":                  {row("SignalApplied", `{"value":{"codec":"avro"}}`)},
		"an update's order":                 {row("UpdateAccepted", `{"ordering_state":"pending"}`)},
		"a stream's cursor before a signal": {row("MessageCursorAdvanced", `{"stream_key":"message-stream:orders"}`)},
	} {
		if err, started := run(rows...); !errors.Is(err, errRunOfEarlierRelease) || started {
			t.Errorf("%s: started=%t, %v", name, started, err)
		}
	}
	if err, _ := run(row("MessageCursorAdvanced", `{"stream_key":"instance:orders"}`)); errors.Is(err, errRunOfEarlierRelease) {
		t.Error("the cursor of the instance's messages is no mark")
	}
}

func TestNoRunOfTheServerNowIsTakenForAnEarlierOne(t *testing.T) {
	paths, err := filepath.Glob(recordedPath("*"))
	if err != nil || len(paths) < 30 {
		t.Fatalf("%d recordings, %v", len(paths), err)
	}
	for _, path := range paths {
		export, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var bundle struct {
			Events []struct {
				Type    string
				Payload json.RawMessage
			} `json:"history_events"`
		}
		if err := json.Unmarshal(export, &bundle); err != nil {
			t.Fatal(err)
		}
		var history []historyEvent
		for _, event := range bundle.Events {
			history = append(history, historyEvent{Kind: event.Type, Payload: event.Payload})
		}
		if len(history) == 0 || ofEarlierRelease(history) {
			t.Errorf("%s has %d events and is refused", path, len(history))
		}
	}
}
