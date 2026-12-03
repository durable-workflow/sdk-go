package workflowtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDevServerCommandSuppliesCredentialOnStdin(t *testing.T) {
	const fixture = "fixture-dev-credential"
	cmd := devServerCommand("dw", t.TempDir(), fixture)
	if !slices.Contains(cmd.Args, "--token-file=-") {
		t.Fatal("dw command did not select standard input")
	}
	for _, arg := range cmd.Args {
		if strings.Contains(arg, fixture) || strings.HasPrefix(arg, "--token=") {
			t.Fatal("dw command placed its credential in the arguments")
		}
	}
	body, err := io.ReadAll(cmd.Stdin)
	if err != nil || string(body) != fixture+"\n" {
		t.Fatal("dw command did not supply its credential on standard input")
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
		_, _ = fmt.Fprint(w, `{"development":true}`)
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
	_, err := first.ExportHistory(t.Context(), "missing-workflow", "missing-run")
	if err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("missing selected run = %v", err)
	}
}
