package worker

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestReplayExportDeliversRecordedCancellation(t *testing.T) {
	tests := []struct {
		name, fixture, requestID, requestedAt, deadline, deliveredAt string
		wait                                                         func(workflow.Context) error
		original, invalid                                            string
	}{
		{
			name: "before coalesced signal", fixture: "cooperative-cancellation.json",
			requestID:   "01M969TMP4K7BCZ3EV0AF1BQVK",
			requestedAt: "2026-12-06T18:28:28.484Z", deadline: "2026-12-06T18:30:28.484Z",
			deliveredAt: "2026-12-06T18:28:28.509Z",
			wait: func(ctx workflow.Context) error {
				_, err := workflow.AwaitSignal(ctx, dw.Signal[struct{ Value int }]("finish"))
				return err
			},
			original: `"call_kind": "signal"`, invalid: `"call_kind": "timer"`,
		},
		{
			name: "tracked before coalesced signal", fixture: "cooperative-cancellation-tracked.json",
			requestID:   "01M96BPWHN9JG47X99Y00D2T9Q",
			requestedAt: "2026-12-06T19:01:22.613Z", deadline: "2026-12-06T19:03:22.613Z",
			deliveredAt: "2026-12-06T19:01:22.669Z",
			wait: func(ctx workflow.Context) error {
				_, err := workflow.AwaitSignal(ctx, dw.Signal[struct{ Value int }]("finish"))
				return err
			},
			original: `"history_start_sequence": 4`, invalid: `"history_start_sequence": 6`,
		},
		{
			name: "after settling timer", fixture: "cooperative-cancellation-timer.json",
			requestID:   "01M96ABP0MCHKCB6GR51FNPKNX",
			requestedAt: "2026-12-06T18:37:46.9Z", deadline: "2026-12-06T18:39:46.9Z",
			deliveredAt: "2026-12-06T18:37:46.957Z",
			wait: func(ctx workflow.Context) error {
				return workflow.Sleep(ctx, 600*time.Second)
			},
			original: `"timer_id": "01M96ABNZZN0ZXB5F59WSF6NCR"`, invalid: `"timer_id": "different-timer"`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bundle, err := os.ReadFile("../testdata/replay-regressions/" + test.fixture)
			if err != nil {
				t.Fatal(err)
			}
			var registry Registry
			if err := RegisterWorkflow(&registry, dw.Workflow[dw.Unit, dw.Unit]("echo"), func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
				var cancellation *workflow.CancellationError
				if err := test.wait(ctx); !errors.As(err, &cancellation) {
					return dw.Unit{}, errors.New("durable wait missed the typed cancellation")
				}
				if cancellation.RequestID != test.requestID || cancellation.Reason != "fixture cleanup" ||
					cancellation.RequestedAt.Format(time.RFC3339Nano) != test.requestedAt ||
					cancellation.CleanupDeadline.Format(time.RFC3339Nano) != test.deadline ||
					ctx.Now().Format(time.RFC3339Nano) != test.deliveredAt {
					return dw.Unit{}, errors.New("replay changed the cancellation identity, context or clock")
				}
				out, err := workflow.SideEffect(ctx, func() (int, error) {
					return 0, errors.New("cold replay executed the cleanup side effect")
				})
				if err != nil {
					return dw.Unit{}, err
				}
				if out != 7 {
					return dw.Unit{}, errors.New("cold replay missed the recorded cleanup")
				}
				return dw.Unit{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := ReplayExport(t.Context(), &registry, bundle); err != nil {
				t.Fatal(err)
			}

			changed := strings.Replace(string(bundle), test.original, test.invalid, 1)
			if changed == string(bundle) {
				t.Fatal("negative control did not change the bundle")
			}
			if err := ReplayExport(t.Context(), &registry, []byte(changed)); err == nil {
				t.Fatal("replay accepted a cancellation with a conflicting operation")
			}
		})
	}
}
