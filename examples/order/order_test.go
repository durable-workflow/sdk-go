package main

import (
	"context"
	"testing"
	"time"

	"go.durable-workflow.com/sdk/worker"
)

func TestAnOrderIsChargedAndShippedAfterTheWait(t *testing.T) {
	var registry worker.Registry
	if err := register(&registry); err != nil {
		t.Fatal(err)
	}
	run, err := worker.RunWorkflowInProcess(context.Background(), &registry, orders, Order{ID: "1001"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if run.Result != "TRACK-1001" {
		t.Errorf("result = %q, want TRACK-1001", run.Result)
	}
}
