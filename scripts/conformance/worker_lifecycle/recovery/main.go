package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

var (
	workflowRef = dw.Workflow[dw.Unit, string]("lifecycle.shutdown-recovery")
	activityRef = dw.Activity[dw.Unit, string]("lifecycle.shutdown-recovery.activity")
)

const (
	result      = "replacement completed"
	deregCase   = "shutdown_deregistration"
	expiryCase  = "shutdown_expiry"
	releaseCase = "fenced_worker_release"
	staleCase   = "stale_report"
)

func main() {
	endpoint, token := os.Getenv("DW_ENDPOINT"), os.Getenv("DW_AUTH_TOKEN")
	if endpoint == "" || token == "" {
		log.Fatal("disposable Native endpoint and fixture token are required")
	}
	var err error
	switch {
	case len(os.Args) == 3 && (os.Args[1] == "worker" || os.Args[1] == "release-worker" || os.Args[1] == "stale-worker"):
		err = runOriginal(endpoint, token, os.Args[2], os.Args[1])
	case len(os.Args) == 2 && (os.Args[1] == deregCase || os.Args[1] == expiryCase || os.Args[1] == releaseCase || os.Args[1] == staleCase):
		err = qualify(endpoint, token, os.Args[1])
	case len(os.Args) == 2 && os.Args[1] == cancellationCase:
		err = qualifyCancellation(endpoint, token)
	case len(os.Args) == 2 && os.Args[1] == negotiationCase:
		err = qualifyNegotiation(endpoint, token)
	case len(os.Args) == 2 && (os.Args[1] == provisionalCase || os.Args[1] == provisionalExpiryCase):
		err = qualifyProvisional(endpoint, token, os.Args[1])
	default:
		err = errors.New("expected shutdown_deregistration, shutdown_expiry, shutdown_provisional_delivery, " +
			"shutdown_provisional_expiry, fenced_worker_release, stale_report, cancellation_latency or negotiation")
	}
	if err != nil {
		log.Fatal(err)
	}
}

func qualify(endpoint, token, mode string) (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	origin := time.Now()
	elapsed := func() int64 { return time.Since(origin).Milliseconds() }
	queue := "lifecycle-recovery-" + rand.Text()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token, HTTPClient: httpClient})
	if err != nil {
		return err
	}
	var workflows worker.Registry
	if err := worker.RegisterWorkflow(&workflows, workflowRef, func(wctx workflow.Context, _ dw.Unit) (string, error) {
		return workflow.CallActivityWithOptions(wctx, activityRef, dw.Unit{}, workflow.ActivityOptions{
			RetryPolicy: &workflow.ActivityRetryPolicy{MaxAttempts: 2},
		})
	}); err != nil {
		return err
	}
	driver, err := register(ctx, endpoint, token, queue, queue+"-driver", &workflows)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, deregister(ctx, driver)) }()
	handle, err := client.Start(ctx, sdk, workflowRef, client.StartOptions{
		WorkflowID: queue, TaskQueue: queue,
	}, dw.Unit{})
	if err != nil {
		return err
	}
	if err := runOne(ctx, driver.RunOneWorkflow); err != nil {
		return fmt.Errorf("schedule recovery activity: %w", err)
	}
	var (
		claim    heldClaim
		timeline map[string]int64
		proxy    *staleProxy
	)
	if mode == staleCase {
		var proxyURL string
		var closeProxy func()
		proxy, proxyURL, closeProxy, err = newStaleProxy(endpoint)
		if err != nil {
			return err
		}
		defer closeProxy()
		var stop func() error
		claim, stop, err = observeStale(ctx, queue, proxyURL)
		if err != nil {
			return err
		}
		if err := proxy.awaitSelected(ctx, claim); err != nil {
			_ = stop()
			return err
		}
		// The original worker selected its outcome; stop it before the report
		// reaches the Server so it can neither renew nor deregister.
		if err := stop(); err != nil {
			return err
		}
	} else {
		claim, timeline, err = observeShutdown(ctx, queue, mode, elapsed)
		if err != nil {
			return err
		}
	}
	if claim.Owner != queue+"-original" || claim.RunID != handle.RunID || claim.AttemptID == "" || claim.ActivityID == "" {
		return errors.New("original poll did not identify the workflow and attempt")
	}
	expected := "worker_deregistered"
	switch mode {
	case releaseCase:
		expected = "worker_lost"
	case staleCase:
		expected = "lease_expired"
	case expiryCase:
		expected = "lease_expired"
		remaining := time.Until(claim.Expires)
		if remaining <= 0 || remaining > 10*time.Second {
			return fmt.Errorf("unexpected fixture lease remaining %s", remaining)
		}
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		select {
		case <-timer.C:
			timeline["lease_expired"] = elapsed()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := waitForRetry(ctx, httpClient, endpoint, token, handle.WorkflowID, handle.RunID, claim, expected); err != nil {
		return err
	}
	var stale staleResult
	if mode == staleCase {
		// The Server has retried the attempt. Now deliver the late report.
		if stale, err = proxy.deliverStale(ctx); err != nil {
			return err
		}
		if stale.AttemptID != claim.AttemptID || stale.Status != http.StatusConflict {
			return fmt.Errorf("the stale report was not refused (HTTP %d)", stale.Status)
		}
		if stale.Recorded != nil && *stale.Recorded {
			return errors.New("the Server recorded the stale report")
		}
		fmt.Fprintf(os.Stderr, "stale report refused: HTTP %d reason=%q recorded_field_present=%t\n",
			stale.Status, stale.Reason, stale.Recorded != nil)
	} else {
		timeline["retry"] = elapsed()
	}

	var activities worker.Registry
	var replacementCalls atomic.Int64
	if err := worker.RegisterActivity(&activities, activityRef, func(context.Context, dw.Unit) (string, error) {
		replacementCalls.Add(1)
		return result, nil
	}); err != nil {
		return err
	}
	replacementOwner := queue + "-replacement"
	replacement, err := register(ctx, endpoint, token, queue, replacementOwner, &activities)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, deregister(ctx, replacement)) }()
	if err := runOne(ctx, replacement.RunOneActivity); err != nil {
		return fmt.Errorf("replacement could not recover original activity: %w", err)
	}
	if err := runOne(ctx, driver.RunOneWorkflow); err != nil {
		return fmt.Errorf("finish recovered workflow: %w", err)
	}
	output, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	if output != result || replacementCalls.Load() != 1 {
		return errors.New("replacement did not produce the one expected result")
	}
	receipt, err := readHistory(ctx, httpClient, endpoint, token, handle.WorkflowID, handle.RunID, claim, replacementOwner, expected)
	if err != nil {
		return err
	}
	if mode == staleCase {
		receipt.Original.Callbacks = 1
		receipt.StaleReport = &staleReport{AttemptID: stale.AttemptID, Recorded: false}
	}
	if mode == releaseCase {
		receipt.Original.Callbacks = 1
		recorded := true
		receipt.Retry.Recorded = &recorded
	}
	receipt.Timeline = timeline
	return json.NewEncoder(os.Stdout).Encode(receipt)
}

func register(ctx context.Context, endpoint, token, queue, id string, registry *worker.Registry) (*worker.Registration, error) {
	return worker.Register(ctx, registry, pollImmediately(workerConfig{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: id,
	}))
}

func deregister(ctx context.Context, worker *worker.Registration) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 4*time.Second)
	defer cancel()
	return worker.Deregister(cleanup)
}

func runOne(ctx context.Context, poll func(context.Context) (bool, error)) error {
	for {
		worked, err := poll(ctx)
		if worked || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(80 * time.Millisecond):
		}
	}
}
