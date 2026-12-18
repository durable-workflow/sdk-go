package workflowtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

const capabilitiesDigestHeader = "X-Durable-Workflow-Server-Capabilities-Digest"

// answerMeter counts the uncompressed bytes of each worker answer, by route.
// With strip set it removes the capabilities digest header, so the Server
// answers as it does for an SDK that never sends it.
type answerMeter struct {
	strip bool
	base  http.RoundTripper

	sentDigest atomic.Bool
	mu         sync.Mutex
	answers    map[string]int
	bytes      map[string]int
}

func newAnswerMeter(strip bool) *answerMeter {
	return &answerMeter{
		strip:   strip,
		base:    &http.Transport{DisableCompression: true},
		answers: map[string]int{},
		bytes:   map[string]int{},
	}
}

func (m *answerMeter) RoundTrip(request *http.Request) (*http.Response, error) {
	if value := request.Header.Get(capabilitiesDigestHeader); value != "" {
		if m.strip {
			request = request.Clone(request.Context())
			request.Header.Del(capabilitiesDigestHeader)
		} else if value != "none" {
			m.sentDigest.Store(true)
		}
	}
	response, err := m.base.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	response.Body = &meteredBody{ReadCloser: response.Body, meter: m, route: answerRoute(request)}
	return response, nil
}

// totals sums the worker-plane answers: every route but discovery, which
// never carries a digest. With afterRegistration it also leaves out the
// registration answer, the first one, which carries the full object.
func (m *answerMeter) totals(afterRegistration bool) (answers, bytes int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for route, count := range m.answers {
		if route == "GET cluster/info" || (afterRegistration && route == "POST worker/register") {
			continue
		}
		answers += count
		bytes += m.bytes[route]
	}
	return answers, bytes
}

func (m *answerMeter) report(t *testing.T, label string) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	routes := make([]string, 0, len(m.answers))
	for route := range m.answers {
		routes = append(routes, route)
	}
	sort.Strings(routes)
	for _, route := range routes {
		t.Logf("%s %-32s %3d answers %8d bytes (%d per answer)", label, route, m.answers[route], m.bytes[route],
			m.bytes[route]/max(1, m.answers[route]))
	}
}

// answerRoute names a worker route without its task IDs.
func answerRoute(request *http.Request) string {
	parts := strings.Split(strings.TrimPrefix(request.URL.Path, "/api/"), "/")
	if len(parts) >= 3 && parts[0] == "worker" && strings.HasSuffix(parts[1], "-tasks") && parts[2] != "poll" {
		parts[2] = "{task}"
	}
	return request.Method + " " + strings.Join(parts, "/")
}

type meteredBody struct {
	io.ReadCloser
	meter   *answerMeter
	route   string
	counted int
	once    sync.Once
}

func (body *meteredBody) Read(buffer []byte) (int, error) {
	n, err := body.ReadCloser.Read(buffer)
	body.counted += n
	return n, err
}

func (body *meteredBody) Close() error {
	body.once.Do(func() {
		body.meter.mu.Lock()
		body.meter.answers[body.route]++
		body.meter.bytes[body.route] += body.counted
		body.meter.mu.Unlock()
	})
	return body.ReadCloser.Close()
}

// The worker sends the capabilities digest header (sdk-go#416), so the
// pinned dev server elides server_capabilities from its answers. The same
// one-activity workflow runs once with the header removed, as an SDK that
// never sends it, and once with it. The worker's results and histories match,
// and the answers it reads are far smaller.
func TestPublishedDevServerElidesServerCapabilitiesForTheDigest(t *testing.T) {
	server, sdk, ctx := requireDevServer(t)
	type outcome struct {
		result string
		events []string
		meter  *answerMeter
	}
	run := func(label string, strip bool) outcome {
		queue := "fixture.capabilities-digest." + label
		flow := dw.Workflow[item, string](queue)
		greet := dw.Activity[item, string](queue + ".greet")
		var greeted atomic.Int32
		var registry worker.Registry
		if err := worker.RegisterActivity(&registry, greet, func(_ context.Context, in item) (string, error) {
			greeted.Add(1)
			return "Hello, " + in.Name, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := worker.RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in item) (string, error) {
			return workflow.CallActivityWithOptions(ctx, greet, in, oneAttempt)
		}); err != nil {
			t.Fatal(err)
		}
		meter := newAnswerMeter(strip)
		workerCtx, stop := context.WithCancel(context.Background())
		running := worker.New(&registry, worker.Config{
			Endpoint: server.Endpoint(), Token: server.Token(), TaskQueue: queue, WorkerID: queue,
			HTTPClient: &http.Client{
				Transport:     meter,
				CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			},
		})
		stopped := make(chan error, 1)
		go func() { stopped <- running.Run(workerCtx) }()
		handle, err := client.Start(ctx, sdk, flow, client.StartOptions{WorkflowID: queue, TaskQueue: queue}, item{Name: "Ada"})
		if err != nil {
			stop()
			t.Fatal(err)
		}
		result, err := handle.Result(ctx)
		stop()
		if stopErr := <-stopped; stopErr != nil && !errors.Is(stopErr, context.Canceled) {
			t.Errorf("worker %s: %v", label, stopErr)
		}
		if err != nil {
			t.Fatalf("%s result: %v", label, err)
		}
		if greeted.Load() != 1 {
			t.Fatalf("%s ran the activity %d times, want once", label, greeted.Load())
		}
		export, err := server.ExportHistory(ctx, handle.WorkflowID, handle.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.ReplayExport(ctx, &registry, export); err != nil {
			t.Fatalf("%s replay: %v", label, err)
		}
		var bundle struct {
			Events []struct {
				Type string `json:"type"`
			} `json:"history_events"`
		}
		if err := json.Unmarshal(export, &bundle); err != nil {
			t.Fatal(err)
		}
		events := make([]string, 0, len(bundle.Events))
		for _, event := range bundle.Events {
			events = append(events, event.Type)
		}
		meter.report(t, label)
		return outcome{result: result, events: events, meter: meter}
	}

	before := run("without-header", true)
	after := run("with-header", false)
	if before.result != "Hello, Ada" || after.result != before.result {
		t.Fatalf("results = %q and %q, want both Hello, Ada", before.result, after.result)
	}
	if len(before.events) == 0 || !slices.Equal(before.events, after.events) {
		t.Fatalf("histories differ:\nwithout the header %v\nwith the header    %v", before.events, after.events)
	}
	beforeAnswers, beforeBytes := before.meter.totals(false)
	afterAnswers, afterBytes := after.meter.totals(false)
	t.Logf("worker answers, registration included: %d B in %d answers without the header, %d B in %d answers with it",
		beforeBytes, beforeAnswers, afterBytes, afterAnswers)
	beforeAnswers, beforeBytes = before.meter.totals(true)
	afterAnswers, afterBytes = after.meter.totals(true)
	summary := fmt.Sprintf("worker answers after registration: %d B in %d answers without the header, %d B in %d answers with it",
		beforeBytes, beforeAnswers, afterBytes, afterAnswers)
	t.Log(summary)
	if !after.meter.sentDigest.Load() {
		// workflowtest requires the published SDK; this measures the
		// candidate only when it is built against an SDK with sdk-go#416.
		t.Skip("the SDK under test does not send " + capabilitiesDigestHeader + "; " + summary)
	}
	// After registration each answer drops the ~19 KB object, so the average
	// answer is several times smaller even though idle polls vary between
	// the two runs.
	if afterBytes*beforeAnswers*4 > beforeBytes*afterAnswers {
		t.Fatalf("answers did not shrink: %s", summary)
	}
}
