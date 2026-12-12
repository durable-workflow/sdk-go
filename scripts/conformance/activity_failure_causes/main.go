// Command activity-failure-causes runs the Go roles for the cross-SDK
// activity failure cause qualification in durable-workflow/server#1477.
//
// Commands (set DW_REPLAY_ENDPOINT and DW_REPLAY_TOKEN_FILE):
//
//	worker activity QUEUE
//	worker workflow QUEUE
//	run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
//	export WORKFLOW_ID RUN_ID OUT_FILE
//	replay ENVELOPE_FILE
//	fail-invalid ACTIVITY_QUEUE
//
// The activity reports ledger.limit_exceeded with Avro details 7 and the two
// portable causes of the shared fixture. Its first attempt is retryable and
// later attempts are not. The workflow schedules it with three attempts, one
// zero backoff interval, a ten-second start-to-close timeout and
// ledger.storage_busy as a non-retryable type, and returns the observed
// failure. Workers stop on SIGTERM. Set DW_HISTORY_SIGNING_KEY when the
// Server signs history exports.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type request struct {
	ActivityQueue string `json:"activity_queue"`
}

type observedCause struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

type observation struct {
	ExceptionType string          `json:"exception_type"`
	Message       string          `json:"message"`
	NonRetryable  bool            `json:"non_retryable"`
	DetailsValue  int64           `json:"details_value"`
	Causes        []observedCause `json:"causes"`
}

var (
	observer = dw.Workflow[request, observation]("conformance.failure.causes.workflow")
	activity = dw.Activity[dw.Unit, dw.Unit]("conformance.failure.causes.activity")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	switch {
	case len(args) == 3 && args[0] == "worker" && (args[1] == "activity" || args[1] == "workflow") && args[2] != "":
		return runWorker(ctx, args[1], args[2])
	case len(args) == 4 && args[0] == "run":
		return startObserver(ctx, args[1], args[2], args[3])
	case len(args) == 4 && args[0] == "export":
		return exportHistory(ctx, args[1], args[2], args[3])
	case len(args) == 2 && args[0] == "replay":
		return replayHistory(ctx, args[1])
	case len(args) == 2 && args[0] == "fail-invalid" && args[1] != "":
		return failInvalid(ctx, args[1])
	}
	return errors.New("usage: activity-failure-causes worker activity|workflow QUEUE | run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID | export WORKFLOW_ID RUN_ID OUT_FILE | replay ENVELOPE_FILE | fail-invalid ACTIVITY_QUEUE")
}

// failWithPortableCauses is the producer: the shared fixture's failure.
func failWithPortableCauses(ctx context.Context, _ dw.Unit) (dw.Unit, error) {
	info, _ := worker.ActivityInfoFromContext(ctx)
	return dw.Unit{}, &dw.ApplicationError{
		Type: "ledger.limit_exceeded", Message: "The ledger limit was exceeded",
		NonRetryable: info.AttemptNumber >= 2, Details: int64(7),
		Cause: &dw.FailureCause{
			Type: "ledger.storage_busy", Message: "Storage busy at \"café/账本\".",
			Cause: &dw.FailureCause{Type: "ledger.connection_reset", Message: "Connection reset at worker\\pool.\nRetry later."},
		},
	}
}

// observeCauses is the reader: it returns what the workflow observed.
func observeCauses(ctx workflow.Context, input request) (observation, error) {
	_, err := workflow.CallActivityWithOptions(ctx, activity, dw.Unit{}, workflow.ActivityOptions{
		TaskQueue:           input.ActivityQueue,
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &workflow.ActivityRetryPolicy{
			MaxAttempts: 3, Backoff: []time.Duration{0}, NonRetryableErrorTypes: []string{"ledger.storage_busy"},
		},
	})
	var failed *dw.ActivityError
	if !errors.As(err, &failed) || failed.Cause == nil {
		return observation{}, fmt.Errorf("expected an application activity failure, got %w", err)
	}
	details, ok := failed.Cause.Details.(int64)
	if !ok {
		return observation{}, errors.New("the activity failure did not carry Avro long details")
	}
	causes := make([]observedCause, 0, len(failed.Causes))
	for _, cause := range failed.Causes {
		causes = append(causes, observedCause{Type: cause.Type, Message: cause.Message})
	}
	return observation{
		ExceptionType: failed.Cause.Type, Message: failed.Cause.Message,
		NonRetryable: failed.Cause.NonRetryable, DetailsValue: details, Causes: causes,
	}, nil
}

func connection() (string, string, error) {
	endpoint := os.Getenv("DW_REPLAY_ENDPOINT")
	if endpoint == "" {
		return "", "", errors.New("DW_REPLAY_ENDPOINT must name the isolated Server")
	}
	token, err := readToken(os.Getenv("DW_REPLAY_TOKEN_FILE"))
	return endpoint, token, err
}

func logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

func runWorker(ctx context.Context, role, queue string) error {
	endpoint, token, err := connection()
	if err != nil {
		return err
	}
	var registry worker.Registry
	if role == "activity" {
		err = worker.RegisterActivity(&registry, activity, failWithPortableCauses)
	} else {
		err = worker.RegisterWorkflow(&registry, observer, observeCauses)
	}
	if err != nil {
		return err
	}
	runner := worker.New(&registry, worker.Config{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: "go-causes-" + rand.Text(), Logger: logger(),
	})
	err = runner.Run(ctx)
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return runner.Stop(context.WithoutCancel(ctx))
	}
	return err
}

func newClient() (*client.Client, error) {
	endpoint, token, err := connection()
	if err != nil {
		return nil, err
	}
	return client.New(client.Config{Endpoint: endpoint, Token: token})
}

func startObserver(ctx context.Context, workflowQueue, activityQueue, workflowID string) error {
	sdk, err := newClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	handle, err := client.Start(ctx, sdk, observer, client.StartOptions{WorkflowID: workflowID, TaskQueue: workflowQueue},
		request{ActivityQueue: activityQueue})
	if err != nil {
		return err
	}
	observed, err := handle.Result(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		WorkflowID string      `json:"workflow_id"`
		RunID      string      `json:"run_id"`
		Observed   observation `json:"observed"`
	}{handle.WorkflowID, handle.RunID, observed})
}

func exportHistory(ctx context.Context, workflowID, runID, out string) error {
	sdk, err := newClient()
	if err != nil {
		return err
	}
	handle, err := client.SelectRun[observation](sdk, workflowID, runID)
	if err != nil {
		return err
	}
	envelope, err := handle.ExportPortableHistory(ctx, client.PortableHistoryOptions{SigningKey: os.Getenv("DW_HISTORY_SIGNING_KEY")})
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, envelope, 0o600); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]bool{"ok": true})
}

func replayHistory(ctx context.Context, path string) error {
	envelope, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var observed *observation
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, observer, func(ctx workflow.Context, input request) (observation, error) {
		result, err := observeCauses(ctx, input)
		if err == nil {
			observed = &result
		}
		return result, err
	}); err != nil {
		return err
	}
	// The replayer compares the re-emitted completion with the recorded
	// output as decoded Avro values, so another SDK's key order is accepted.
	if err := worker.ReplayExportWithOptions(ctx, &registry, envelope,
		worker.ReplayOptions{SigningKey: os.Getenv("DW_HISTORY_SIGNING_KEY")}); err != nil {
		return err
	}
	if observed == nil {
		return errors.New("replay did not reach the workflow's observation")
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"observed": observed})
}

// failInvalid is the live 422 control. The SDK never sends a list the Server
// refuses, so this worker's transport blanks the first cause type of its
// first cause-bearing fail report. The SDK logs the Server's refusal and
// reports the same failure again without causes. It handles one attempt.
func failInvalid(ctx context.Context, queue string) error {
	endpoint, token, err := connection()
	if err != nil {
		return err
	}
	var registry worker.Registry
	if err := worker.RegisterActivity(&registry, activity, failWithPortableCauses); err != nil {
		return err
	}
	corrupt := &blankFirstCause{next: http.DefaultTransport}
	registration, err := worker.Register(ctx, &registry, worker.Config{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: "go-causes-invalid-" + rand.Text(),
		Logger: logger(), HTTPClient: &http.Client{Transport: corrupt, Timeout: 30 * time.Second},
	})
	if err != nil {
		return err
	}
	defer func() { _ = registration.Deregister(context.WithoutCancel(ctx)) }()
	for {
		worked, err := registration.RunOneActivity(ctx)
		if err != nil {
			return err
		}
		if worked {
			break
		}
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"ok": true, "corrupted_reports": corrupt.count.Load()})
}

type blankFirstCause struct {
	next  http.RoundTripper
	count atomic.Int32
}

func (transport *blankFirstCause) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Body == nil || !strings.HasSuffix(request.URL.Path, "/fail") || !strings.Contains(request.URL.Path, "/activity-tasks/") {
		return transport.next.RoundTrip(request)
	}
	raw, err := io.ReadAll(request.Body)
	_ = request.Body.Close()
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if json.Unmarshal(raw, &body) == nil {
		failure, _ := body["failure"].(map[string]any)
		causes, _ := failure["causes"].([]any)
		if len(causes) > 0 && transport.count.Add(1) == 1 {
			causes[0].(map[string]any)["type"] = " "
			if changed, err := json.Marshal(body); err == nil {
				raw = changed
			}
		}
	}
	clone := request.Clone(request.Context())
	clone.Body = io.NopCloser(bytes.NewReader(raw))
	clone.ContentLength = int64(len(raw))
	return transport.next.RoundTrip(clone)
}

func readToken(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", errors.New("open DW_REPLAY_TOKEN_FILE")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("DW_REPLAY_TOKEN_FILE must be a private regular file")
	}
	const maxTokenLength = 4096
	data, err := io.ReadAll(io.LimitReader(file, maxTokenLength+1))
	if err != nil || len(data) > maxTokenLength {
		return "", errors.New("read DW_REPLAY_TOKEN_FILE")
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", errors.New("DW_REPLAY_TOKEN_FILE is empty")
	}
	return token, nil
}
