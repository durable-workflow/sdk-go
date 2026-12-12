package worker

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// The portable envelope Native exported for a Go producer and Go reader of
// the shared two-cause fixture with cause admission on (server#1477). See
// testdata/failures/README.md for its provenance.
const nativeCauseEnvelope = "../testdata/failures/native-activity-causes-envelope.json"

type nativeCauseRequest struct {
	ActivityQueue string `json:"activity_queue"`
}

type nativeCauseObservation struct {
	ExceptionType string `json:"exception_type"`
	Message       string `json:"message"`
	NonRetryable  bool   `json:"non_retryable"`
	DetailsValue  int64  `json:"details_value"`
	Causes        []struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"causes"`
}

func nativeCauseRegistry(t *testing.T, observed *[]dw.ActivityFailureCause) *Registry {
	t.Helper()
	registry := &Registry{}
	activity := dw.Activity[dw.Unit, dw.Unit]("conformance.failure.causes.activity")
	ref := dw.Workflow[nativeCauseRequest, nativeCauseObservation]("conformance.failure.causes.workflow")
	if err := RegisterWorkflow(registry, ref, func(ctx workflow.Context, input nativeCauseRequest) (nativeCauseObservation, error) {
		_, err := workflow.CallActivityWithOptions(ctx, activity, dw.Unit{}, workflow.ActivityOptions{
			TaskQueue: input.ActivityQueue, StartToCloseTimeout: 10 * time.Second,
			RetryPolicy: &workflow.ActivityRetryPolicy{
				MaxAttempts: 3, Backoff: []time.Duration{0}, NonRetryableErrorTypes: []string{"ledger.storage_busy"},
			},
		})
		var failed *dw.ActivityError
		if !errors.As(err, &failed) || failed.Cause == nil {
			return nativeCauseObservation{}, errors.New("expected the recorded activity failure")
		}
		*observed = failed.Causes
		result := nativeCauseObservation{
			ExceptionType: failed.Cause.Type, Message: failed.Cause.Message,
			NonRetryable: failed.Cause.NonRetryable, DetailsValue: failed.Cause.Details.(int64),
		}
		for _, cause := range failed.Causes {
			result.Causes = append(result.Causes, struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			}{cause.Type, cause.Message})
		}
		return result, nil
	}); err != nil {
		t.Fatal(err)
	}
	return registry
}

func TestNativeCauseEnvelopeReplaysWithBothCauses(t *testing.T) {
	envelope, err := os.ReadFile(nativeCauseEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	var observed []dw.ActivityFailureCause
	if err := ReplayExport(t.Context(), nativeCauseRegistry(t, &observed), envelope); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(observed, portableReplayCauses) {
		t.Fatalf("replayed causes %#v", observed)
	}

	changed := bytes.Replace(envelope, []byte("Storage busy"), []byte("Storage idle"), 1)
	if bytes.Equal(changed, envelope) {
		t.Fatal("the envelope does not carry the fixture cause text")
	}
	observed = nil
	err = ReplayExport(t.Context(), nativeCauseRegistry(t, &observed), changed)
	if err == nil || !strings.Contains(err.Error(), "checksum verification") || observed != nil {
		t.Fatalf("a changed cause replayed: %v", err)
	}
}
