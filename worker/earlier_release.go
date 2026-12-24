package worker

import (
	"encoding/json"
	"errors"
	"strings"
)

// errRunOfEarlierRelease keeps a run from going on with other commands than it
// began with. Its task comes back, so a worker on the release before can end it.
var errRunOfEarlierRelease = errors.New("this run began before Durable Workflow Server 3.77.1, and this SDK can't read what it recorded then. " +
	"Your workflow's code isn't the reason. Let the run end with a worker on SDK 1.27.0, or continue it as new there, and update the SDK afterwards")

// ofEarlierRelease reports whether a history has a mark that Server 3.77.1 and later never write.
func ofEarlierRelease(history []historyEvent) bool {
	applied := false
	for _, event := range history {
		var row struct {
			Occurrence *string          `json:"condition_wait_occurrence_id"`
			Value      *json.RawMessage `json:"value"`
			Ordering   *string          `json:"ordering_state"`
			Stream     string           `json:"stream_key"`
		}
		switch event.Kind {
		case "ConditionWaitOpened", "SignalApplied", "UpdateAccepted", "MessageCursorAdvanced":
			if json.Unmarshal(event.Payload, &row) != nil {
				continue
			}
		}
		switch event.Kind {
		case "ConditionWaitOpened":
			if row.Occurrence != nil {
				return true
			}
		case "SignalApplied":
			applied = true
			if row.Value != nil {
				return true
			}
		case "UpdateAccepted":
			if row.Ordering != nil {
				return true
			}
		case "MessageCursorAdvanced":
			// The Server now applies a stream's message before it moves that stream's cursor.
			if !applied && !strings.HasPrefix(row.Stream, "instance:") {
				return true
			}
		}
	}
	return false
}
