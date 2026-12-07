package worker

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Embedded revision 2 exports store Avro blobs beside their codec. Bind the
// two fields for the shared command matcher and preserve all other event data.
func readEmbeddedAvro(event *exportedHistoryEvent) error {
	var field string
	switch event.Type {
	case "ActivityScheduled", "ActivityStarted", "ActivityCompleted", "ActivityHeartbeatRecorded",
		"ActivityRetryScheduled", "ActivityFailed", "ActivityTimedOut":
		field = "result"
	case "SignalReceived", "UpdateAccepted", "UpdateApplied":
		field = "arguments"
	case "SignalApplied":
		field = "value"
	case "UpdateCompleted":
		field = "result"
	case "WorkflowCompleted":
		field = "output"
	default:
		return nil
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return err
	}
	if raw := payload["activity"]; field == "result" && event.Type != "UpdateCompleted" && len(raw) != 0 {
		var activity map[string]json.RawMessage
		if err := json.Unmarshal(raw, &activity); err != nil {
			return err
		}
		if err := readEmbeddedBlob(activity, "arguments", activity["payload_codec"]); err != nil {
			return fmt.Errorf("activity %w", err)
		}
		encoded, err := json.Marshal(activity)
		if err != nil {
			return err
		}
		payload["activity"] = encoded
	}
	codec := payload["payload_codec"]
	switch event.Type {
	case "SignalApplied", "UpdateAccepted", "UpdateApplied", "UpdateCompleted":
		var command struct {
			Codec json.RawMessage `json:"payload_codec"`
		}
		if len(payload["command"]) != 0 {
			if err := json.Unmarshal(payload["command"], &command); err != nil {
				return err
			}
			if event.Type == "SignalApplied" {
				codec = command.Codec
			} else if len(command.Codec) != 0 {
				if len(codec) != 0 && string(codec) != string(command.Codec) {
					return errors.New("embedded command and event declare different payload codecs")
				}
				codec = command.Codec
			}
		}
	}
	if err := readEmbeddedBlob(payload, field, codec); err != nil {
		return err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	event.Payload = encoded
	return nil
}

// The embedded engine can settle a condition after recording the update's
// completion and advancing its message cursor, without an explicit input
// receipt sequence on the condition event.
func embeddedConditionUpdateReceipt(prefix []historyEvent, admissions map[string]int) (int, error) {
	if len(prefix) < 2 || prefix[len(prefix)-2].Kind != "UpdateCompleted" ||
		prefix[len(prefix)-1].Kind != "MessageCursorAdvanced" {
		return 0, nil
	}
	var outcome struct {
		acceptedWorkflowUpdate
		InstanceID string        `json:"workflow_instance_id"`
		Result     *avroEnvelope `json:"result"`
		Command    struct {
			ID              string `json:"id"`
			Type            string `json:"type"`
			Name            string `json:"target_name"`
			RunID           string `json:"resolved_run_id"`
			MessageSequence int    `json:"message_sequence"`
		} `json:"command"`
	}
	var cursor signalPayload
	if err := json.Unmarshal(prefix[len(prefix)-2].Payload, &outcome); err != nil {
		return 0, err
	}
	if err := json.Unmarshal(prefix[len(prefix)-1].Payload, &cursor); err != nil {
		return 0, err
	}
	admitted := admissions[outcome.ID]
	command := outcome.Command
	if admitted == 0 || outcome.Result == nil || outcome.InstanceID == "" ||
		command.ID == "" || command.ID != outcome.CommandID || command.Type != "update" ||
		command.Name == "" || command.Name != outcome.Name || command.RunID == "" || command.RunID != outcome.RunID ||
		cursor.Stream != "instance:"+outcome.InstanceID || cursor.Previous == nil ||
		cursor.Position <= *cursor.Previous || cursor.Position != command.MessageSequence {
		return 0, errors.New("embedded condition wake does not match its admitted update and message cursor")
	}
	return admitted, nil
}

func readEmbeddedBlob(payload map[string]json.RawMessage, field string, codec json.RawMessage) error {
	raw := payload[field]
	if len(raw) == 0 || raw[0] != '"' {
		return nil
	}
	var name, blob string
	if err := json.Unmarshal(codec, &name); err != nil || name != "avro" {
		return fmt.Errorf("%s has no Avro codec", field)
	}
	if err := json.Unmarshal(raw, &blob); err != nil || blob == "" {
		return fmt.Errorf("%s has no Avro blob", field)
	}
	encoded, err := json.Marshal(avroEnvelope{Codec: name, Blob: blob})
	if err != nil {
		return err
	}
	payload[field] = encoded
	return nil
}
