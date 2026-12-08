package durableworkflow_test

import (
	"errors"
	"fmt"
	"testing"

	"go.durable-workflow.com/sdk"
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

func TestIsApplicationErrorTypeUsesTheRecordedTypeExactly(t *testing.T) {
	const kind = "ledger.period_closed"
	cause := &durableworkflow.ApplicationError{Type: kind}
	activity := &durableworkflow.ActivityError{Cause: cause}
	child := &durableworkflow.ChildWorkflowError{Cause: cause}
	for _, test := range []struct {
		name string
		err  error
		kind string
		want bool
	}{
		{name: "application", err: cause, kind: kind, want: true},
		{name: "wrapped activity", err: fmt.Errorf("prepare report: %w", activity), kind: kind, want: true},
		{name: "joined child", err: errors.Join(errors.New("diagnostic"), child), kind: kind, want: true},
		{name: "short name", err: child, kind: "period_closed"},
		{name: "case mismatch", err: activity, kind: "Ledger.period_closed"},
		{name: "different type", err: activity, kind: "ledger.conflict"},
		{name: "first classification", err: errors.Join(&durableworkflow.ApplicationError{Type: "ledger.other"}, child), kind: kind},
		{name: "empty type", err: &durableworkflow.ApplicationError{}, kind: ""},
		{name: "missing application error", err: &durableworkflow.ActivityError{TimeoutKind: "heartbeat"}, kind: kind},
	} {
		t.Run(test.name, func(t *testing.T) {
			if matched := durableworkflow.IsApplicationErrorType(test.err, test.kind); matched != test.want {
				t.Fatalf("matched %q = %t, want %t", test.kind, matched, test.want)
			}
		})
	}
}
