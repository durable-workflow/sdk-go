package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

func TestDevServerCommandSuppliesCredentialOnStdin(t *testing.T) {
	const fixture = "fixture-dev-credential"
	t.Setenv("DW_AUTH_TOKEN", "parent-sdk-fixture")
	t.Setenv("DURABLE_WORKFLOW_AUTH_TOKEN", "parent-cli-fixture")
	cmd := devServerCommand("dw", t.TempDir(), fixture, "0")
	if !slices.Contains(cmd.Args, "--token-file=-") {
		t.Fatal("dw command did not select standard input")
	}
	for _, arg := range cmd.Args {
		if strings.Contains(arg, fixture) || strings.HasPrefix(arg, "--token=") {
			t.Fatal("dw command placed its credential in the arguments")
		}
	}
	for _, entry := range cmd.Env {
		if strings.HasPrefix(entry, "DW_AUTH_TOKEN=") || strings.HasPrefix(entry, "DURABLE_WORKFLOW_AUTH_TOKEN=") {
			t.Fatal("dw command inherited a client credential")
		}
	}
	if cmd.WaitDelay != stopTimeout {
		t.Fatal("dw command must bound output copying during shutdown")
	}
	body, err := io.ReadAll(cmd.Stdin)
	if err != nil || string(body) != fixture+"\n" {
		t.Fatal("dw command did not supply its credential on standard input")
	}
}

func TestStartupStderrReportsCompleteRecentLinesWithCredentialsRedacted(t *testing.T) {
	const generated = "generated-fixture-value"
	const inherited = "inherited-fixture-value"
	const cli = "cli-fixture-value"
	stderr := &startupStderr{credentials: []string{generated, inherited, cli}}
	_, _ = stderr.Write([]byte(strings.Repeat("earlier diagnostic\n", maxStartupStderr)))
	_, _ = stderr.Write([]byte("bind failed with generated-"))
	_, _ = stderr.Write([]byte("fixture-value and " + inherited + " and " + cli + "\n"))
	_, _ = stderr.Write([]byte("incomplete fragment generated-"))
	if len(stderr.tail) > maxStartupStderr {
		t.Fatal("startup diagnostics exceeded the stderr bound")
	}
	note := stderr.suffix()
	if !strings.Contains(note, "bind failed with [redacted] and [redacted] and [redacted]") ||
		strings.Contains(note, generated) || strings.Contains(note, inherited) || strings.Contains(note, cli) ||
		strings.Contains(note, "incomplete fragment") {
		t.Fatal("startup diagnostic lost the final complete error or exposed a credential")
	}

	stderr = &startupStderr{credentials: []string{generated}}
	last := "\nlast failure\n"
	line := strings.Repeat("x", maxStartupStderr-len(last)-len(generated)/2) + generated + last
	_, _ = stderr.Write([]byte(line))
	if note := stderr.suffix(); note != ` (dw stderr tail "last failure")` {
		t.Fatal("a line with a truncated credential was exposed")
	}
}

func TestPinnedAssetIsVerifiedBeforeCaching(t *testing.T) {
	directory := t.TempDir()
	asset := cliAsset{"dw-test", 3, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}
	var downloads atomic.Int32
	release := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/dw-test" {
			t.Errorf("download path = %s", r.URL.Path)
		}
		if downloads.Add(1) == 1 {
			_, _ = fmt.Fprint(w, "xyz")
			return
		}
		_, _ = fmt.Fprint(w, "abc")
	}))
	defer release.Close()

	if _, err := installAsset(t.Context(), directory, release.URL+"/", asset); err == nil {
		t.Fatal("accepted binary with a mismatched digest")
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("files after rejected download = %v, err = %v", entries, err)
	}
	verified, err := installAsset(t.Context(), directory, release.URL+"/", asset)
	if err != nil {
		t.Fatal(err)
	}
	cached, err := installAsset(t.Context(), directory, release.URL+"/", asset)
	if err != nil || cached != verified || downloads.Load() != 2 {
		t.Fatalf("cache path = %q, requests = %d, err = %v", cached, downloads.Load(), err)
	}
	if err := os.WriteFile(cached, []byte("xyz"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := installAsset(t.Context(), directory, release.URL+"/", asset); err == nil {
		t.Fatal("accepted a changed cached binary")
	}
}

func TestStartupEndpoint(t *testing.T) {
	for _, tc := range []struct {
		line string
		want string
	}{
		{startupPrefix + "127.0.0.1:40237", "http://127.0.0.1:40237"},
		{startupPrefix + "[::1]:40237", "http://[::1]:40237"},
		{startupPrefix + "127.0.0.1:0", ""},
		{startupPrefix + "192.0.2.1:40237", ""},
		{"dw running", ""},
	} {
		if got := startupEndpoint(tc.line); got != tc.want {
			t.Errorf("startupEndpoint(%q) = %q, want %q", tc.line, got, tc.want)
		}
	}
}

func TestWaitUntilReadyRetriesAndObservesCancellation(t *testing.T) {
	var attempts atomic.Int32
	var available atomic.Bool
	available.Store(true)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/ready" {
			t.Error("incorrect readiness route")
		}
		if attempts.Add(1) == 1 || !available.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprint(w, `{"status":"ready","development":false}`)
	}))
	defer endpoint.Close()
	server := DevServer{endpoint: endpoint.URL, client: endpoint.Client()}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan struct{})
	if err := server.waitUntilReady(ctx, done); err != nil || attempts.Load() != 2 {
		t.Fatalf("readiness attempts = %d, err = %v", attempts.Load(), err)
	}
	cancel()
	if err := server.waitUntilReady(ctx, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled readiness = %v", err)
	}
	close(done)
	available.Store(false)
	if err := server.waitUntilReady(t.Context(), done); err == nil {
		t.Fatal("readiness accepted an exited process")
	}
}

func TestExportHistoryUsesSelectedRunAndReturnsBundleBytes(t *testing.T) {
	const bundle = `{"schema":"durable-workflow.v2.history-export","schema_version":2}`
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet ||
			r.URL.Path != "/api/workflows/order-1/runs/run-2/history/export" ||
			r.Header.Get("X-Durable-Workflow-Control-Plane-Version") != "2" ||
			r.Header.Get("X-Namespace") != "default" ||
			r.Header.Get("Authorization") != "Bearer test-local" {
			t.Error("incorrect selected-run export request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprint(w, bundle)
	}))
	defer endpoint.Close()
	server := DevServer{endpoint: endpoint.URL, token: "test-local", client: endpoint.Client()}
	if _, err := server.ExportHistory(t.Context(), "order-1", ""); err == nil {
		t.Fatal("accepted history export without a selected run ID")
	}
	got, err := server.ExportHistory(t.Context(), "order-1", "run-2")
	if err != nil || string(got) != bundle {
		t.Fatalf("history bundle = %q, err = %v", got, err)
	}
}

func TestPublishedDevServer(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	first := StartDevServer(t)
	second := StartDevServer(t)
	if first.Endpoint() == second.Endpoint() || first.Token() == second.Token() {
		t.Fatal("dev servers shared an endpoint or credential")
	}
	sdk, err := client.New(client.Config{Endpoint: first.Endpoint(), Token: first.Token()})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := sdk.StartNamed(t.Context(), "fixture.dev-server", client.StartOptions{
		WorkflowID: "test-dev-server", TaskQueue: "test-dev-server",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.ExportHistory(t.Context(), handle.WorkflowID, handle.RunID); err != nil {
		t.Fatalf("export the selected run from its Server: %v", err)
	}
	_, err = second.ExportHistory(t.Context(), handle.WorkflowID, handle.RunID)
	if err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("export the selected run from another Server = %v, want HTTP 404", err)
	}
}

func TestPublishedDevServerRunsFirstWorkflow(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	program := filepath.Join(t.TempDir(), "firstworkflow.exe")
	args := []string{"build", "-buildvcs=false", "-o", program}
	coverageDir := os.Getenv("DW_TEST_EXAMPLE_COVERAGE_DIR")
	if coverageDir != "" {
		args = append(args, "-cover", "-covermode=atomic", "-coverpkg=go.durable-workflow.com/sdk/examples/firstworkflow")
	}
	build := exec.CommandContext(ctx, "go", append(args, "./examples/firstworkflow")...)
	build.Dir = ".."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build the first workflow: %v\n%s", err, output)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	missing := "http://" + listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		endpoint string
		token    string
		fails    bool
		legacy   bool
		want     []string
	}{
		{name: "result", endpoint: server.Endpoint(), token: server.Token(), want: []string{"Hello, Durable Workflow!"}},
		{name: "legacy names", endpoint: server.Endpoint(), token: server.Token(), legacy: true,
			want: []string{"Hello, Durable Workflow!"}},
		{name: "missing server", endpoint: missing, token: server.Token(), fails: true,
			want: []string{missing, "dw server:start-dev", "DURABLE_WORKFLOW_SERVER_URL", "Connection error"}},
		{name: "missing token", endpoint: server.Endpoint(), fails: true,
			want: []string{"DURABLE_WORKFLOW_AUTH_TOKEN is empty", "HTTP 401", "Set DURABLE_WORKFLOW_AUTH_TOKEN to the contents"}},
		{name: "wrong token", endpoint: server.Endpoint(), token: "fixture-invalid-credential", fails: true,
			want: []string{"HTTP 401", "Set DURABLE_WORKFLOW_AUTH_TOKEN to the contents"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := exec.CommandContext(ctx, program)
			run.Env = append(os.Environ(), "DURABLE_WORKFLOW_SERVER_URL="+tc.endpoint, "DURABLE_WORKFLOW_AUTH_TOKEN="+tc.token,
				"DW_ENDPOINT=", "DW_AUTH_TOKEN=")
			if tc.legacy {
				run.Env = append(os.Environ(), "DURABLE_WORKFLOW_SERVER_URL=", "DURABLE_WORKFLOW_AUTH_TOKEN=",
					"DW_ENDPOINT="+tc.endpoint, "DW_AUTH_TOKEN="+tc.token)
			}
			if coverageDir != "" {
				run.Env = append(run.Env, "GOCOVERDIR="+coverageDir)
			}
			output, err := run.CombinedOutput()
			message := string(output)
			if strings.Contains(message, server.Token()) {
				t.Fatal("sample output contained the dev credential")
			}
			if (err != nil) != tc.fails {
				t.Fatalf("sample exit = %v\n%s", err, message)
			}
			for _, want := range tc.want {
				if !strings.Contains(message, want) {
					t.Errorf("sample output omitted %q\n%s", want, message)
				}
			}
		})
	}
}

func TestPublishedDevServerSuppliesQueryReplayClock(t *testing.T) {
	if os.Getenv("DW_TEST_DEV_SERVER") != "1" {
		t.Skip("set DW_TEST_DEV_SERVER=1 to run the pinned native dev server")
	}
	server := StartDevServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	const queue = "fixture.dev-server-query"
	flow := dw.Workflow[dw.Unit, dw.Unit](queue)
	query := dw.Query[dw.Unit, string]("workflow-time")
	var registry worker.Registry
	if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, _ dw.Unit) (dw.Unit, error) {
		return dw.Unit{}, workflow.Sleep(ctx, time.Hour)
	}); err != nil {
		t.Fatal(err)
	}
	if err := worker.RegisterQuery(&registry, flow, query, func(ctx workflow.ReadOnlyContext, _ dw.Unit) (string, error) {
		if ctx.Now().IsZero() {
			return "", errors.New("query context has no replay time")
		}
		return ctx.Now().UTC().Format(time.RFC3339Nano), nil
	}); err != nil {
		t.Fatal(err)
	}
	endpoint, token := server.Endpoint(), server.Token()
	sdk, err := client.New(client.Config{Endpoint: endpoint, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	registration, err := worker.Register(ctx, &registry, worker.Config{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: queue,
	})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneWorkflow(ctx); err != nil || !worked {
		t.Fatalf("commit the workflow's timer: worked = %v, err = %v", worked, err)
	}

	processed := make(chan error, 1)
	go func() {
		for {
			worked, err := registration.RunOneQuery(ctx)
			if worked || err != nil {
				processed <- err
				return
			}
		}
	}()
	result, err := client.Query(ctx, handle, query, dw.Unit{})
	if workerErr := <-processed; workerErr != nil {
		t.Fatalf("run the dev server's query task: %v", workerErr)
	}
	if err != nil {
		t.Fatalf("query the checkpointed workflow: %v", err)
	}
	if _, err := time.Parse(time.RFC3339Nano, result); err != nil {
		t.Fatalf("query did not return the workflow time: %q", result)
	}
	if err := registration.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
}
