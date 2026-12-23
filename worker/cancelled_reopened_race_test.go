package worker

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

// Server 3.76.0 recorded a race's condition again after each signal, so the
// race takes a third step. Server 3.77.0 took over the run and cancelled it in
// the race.
func TestReplaysTheCancellationOfAReopenedRace(t *testing.T) {
	type input struct {
		Kind string `json:"kind"`
	}
	flow, tell := dw.Workflow[input, string]("up.flow"), dw.Signal[input]("tell")
	var registry Registry
	type key struct{}
	if err := errors.Join(
		RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ input) (string, error) {
			told := new(int)
			ctx = workflow.WithValue(ctx, key{}, told)
			ready, err := workflow.PrepareCondition(workflow.ConditionOptions{Key: "race3", Revision: "v1"}, func() bool { return *told >= 3 })
			if err != nil {
				return "", err
			}
			_, err = workflow.Select(ctx, workflow.PrepareTimer(time.Hour), ready)
			return "", err
		}),
		RegisterSignal(&registry, flow, tell, func(ctx workflow.Context, _ input) error { *ctx.Value(key{}).(*int)++; return nil }),
	); err != nil {
		t.Fatal(err)
	}
	export, err := os.ReadFile("testdata/native-3.77.0-cancelled-reopened-race-export.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(context.Background(), &registry, export); err != nil {
		t.Fatal(err)
	}
}
