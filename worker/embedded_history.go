package worker

import (
	"encoding/json"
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
	case "SignalReceived":
		field = "arguments"
	case "SignalApplied":
		field = "value"
	case "WorkflowCompleted":
		field = "output"
	default:
		return nil
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return err
	}
	if raw := payload["activity"]; field == "result" && len(raw) != 0 {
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
	if event.Type == "SignalApplied" && len(payload["command"]) != 0 {
		var command struct {
			Codec json.RawMessage `json:"payload_codec"`
		}
		if err := json.Unmarshal(payload["command"], &command); err != nil {
			return err
		}
		codec = command.Codec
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
