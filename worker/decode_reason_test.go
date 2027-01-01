package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/avro"
)

// Without a reason, the Server searches the failure's text for one.
func TestEveryUnreadableHistoryPayloadHasAReason(t *testing.T) {
	for name, test := range map[string]struct {
		reason string
		read   func(event historyEvent) error
		kind   string
		body   string
	}{
		"activity failure": {"payload_type_mismatch", func(event historyEvent) error {
			_, err := recordedActivityCauses(event, event.Payload)
			return err
		}, "ActivityFailed", `{}`},
		"external signal": {"payload_type_mismatch", func(event historyEvent) error {
			_, err := recordedExternalSignal(context.Background(), event, replayPayloadReader{})
			return err
		}, "ExternalSignalRequested", `{"sequence":1,"target_workflow_instance_id":"other","signal_name":"go","request_id":"one","arguments":7}`},
		"service call": {"payload_type_mismatch", func(event historyEvent) error {
			_, err := recordedServiceCall(context.Background(), event, replayPayloadReader{})
			return err
		}, "ServiceCallStarted", `{"sequence":1,"service_call_id":"one","endpoint_name":"a","service_name":"b","operation_name":"c","request_payload":7}`},
		"memo": {"memo_entries_invalid", func(event historyEvent) error {
			_, err := recordedMetadata(event, avro.DecodeOptions{})
			return err
		}, "MemoUpserted", `{"sequence":1,"entries":{"codec":"avro","blob":""}}`},
	} {
		t.Run(name, func(t *testing.T) {
			err := test.read(historyEvent{Kind: test.kind, Sequence: 4, Recorded: time.Unix(1, 0), Payload: json.RawMessage(test.body)})
			var fault *workflowHistoryDecodeError
			if !errors.As(err, &fault) || fault.code() != test.reason || fault.sequence != 4 {
				t.Fatalf("got %v, want an unreadable payload with the reason %s", err, test.reason)
			}
		})
	}
}
