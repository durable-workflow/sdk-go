package durableworkflow_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/durable-workflow/sdk-go"
)

func TestApplicationErrorPreservesLocalCause(t *testing.T) {
	cause := errors.New("local ledger error")
	classified := &durableworkflow.ApplicationError{
		Type: "ledger.unavailable", Message: "The ledger is unavailable", Cause: cause,
	}
	wrapped := fmt.Errorf("billing activity: %w", classified)

	var found *durableworkflow.ApplicationError
	if !errors.As(wrapped, &found) || found != classified || !errors.Is(wrapped, cause) {
		t.Fatalf("application error did not preserve its identity and cause: %v", wrapped)
	}
	if got := found.Error(); got != classified.Message {
		t.Fatalf("message = %q, want %q", got, classified.Message)
	}
}
