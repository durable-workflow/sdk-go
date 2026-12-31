package worker

import (
	"context"
	"encoding/base64"
	"errors"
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

// inline refuses a value that needs external payload storage.
func (limits workerPayloadLimits) inline(_ context.Context, part string, size int) (stored bool, err error) {
	if limit := limits.payload(); size > limit {
		return false, &workflowPayloadTooLarge{part: part, bytes: size, limit: limit}
	}
	return false, nil
}

type workflowPayloadTooLarge struct {
	part  string
	bytes int
	limit int
	// storable is set where external payload storage would take the value,
	// and stored where the limit is the storage's own.
	storable, stored bool
}

func (err *workflowPayloadTooLarge) Error() string {
	owner, advice := "Server", ""
	if err.stored {
		owner = "external payload storage"
	}
	if err.storable {
		advice = "; external payload storage for the namespace takes larger ones"
	}
	return fmt.Sprintf("%s is %d bytes and exceeds the %s's limit of %d bytes%s", err.part, err.bytes, owner, err.limit, advice)
}

// activityResultTooLarge fails an activity whose result no request can hold.
// Another attempt would return the same.
func activityResultTooLarge(fault *workflowPayloadTooLarge) error {
	return &durableworkflow.ApplicationError{
		Type: "ActivityResultTooLarge", Message: fault.Error(), NonRetryable: true, Cause: fault,
	}
}

// checkLocalResult refuses an encoded result that the Server neither takes
// inline nor stores by reference. While the storage is away, a result that
// needs it waits in the report.
func (r *Registration) checkLocalResult(ctx context.Context, result []byte) error {
	_, err := r.storesPayload(ctx, "the activity's result", base64.StdEncoding.EncodedLen(len(result)))
	var fault *workflowPayloadTooLarge
	if errors.As(err, &fault) {
		return activityResultTooLarge(fault)
	}
	return nil
}
