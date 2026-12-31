package worker

import (
	"encoding/base64"
	"fmt"

	durableworkflow "go.durable-workflow.com/sdk"
)

type workerPayloadLimits struct {
	PayloadBytes    int `json:"max_payload_bytes"`
	CompletionBytes int `json:"max_workflow_task_completion_bytes"`
}

func (limits workerPayloadLimits) payload() int {
	if limits.PayloadBytes > 0 {
		return limits.PayloadBytes
	}
	return 2 << 20
}

func (limits workerPayloadLimits) completion() int {
	if limits.CompletionBytes > 0 {
		return limits.CompletionBytes
	}
	return limits.payload()
}

type workflowPayloadTooLarge struct {
	part  string
	bytes int
	limit int
}

func (err *workflowPayloadTooLarge) Error() string {
	return fmt.Sprintf("%s is %d bytes and exceeds the Server's limit of %d bytes", err.part, err.bytes, err.limit)
}

const storageLifts = "; external payload storage for the namespace takes larger ones"

// activityResultTooLarge fails an activity whose result no request can hold.
// Another attempt would return the same.
func activityResultTooLarge(fault *workflowPayloadTooLarge, advice string) error {
	return &durableworkflow.ApplicationError{
		Type: "ActivityResultTooLarge", Message: fault.Error() + advice,
		NonRetryable: true, Cause: fault,
	}
}

// checkLocalResult refuses an encoded result that the Server neither takes
// inline nor stores by reference.
func (r *Registration) checkLocalResult(result []byte) error {
	limit, size := r.payloadLimits.payload(), base64.StdEncoding.EncodedLen(len(result))
	if storage := r.payloadStorage.Storage; size <= limit || (storage.Configured && storage.Enabled) {
		return nil
	}
	return activityResultTooLarge(&workflowPayloadTooLarge{part: "the activity's result", bytes: size, limit: limit}, storageLifts)
}
