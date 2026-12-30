package worker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/internal/transport"
	"log/slog"
)

// outage answers through the runtime unless broken takes the request.
type outage struct {
	runtime *forgetfulRuntime
	broken  atomic.Pointer[func(http.ResponseWriter, *http.Request) bool]
}

func (o *outage) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if broken := o.broken.Load(); broken != nil && (*broken)(w, request) {
		return
	}
	o.runtime.ServeHTTP(w, request)
}

func (o *outage) breaks(broken func(http.ResponseWriter, *http.Request) bool) {
	o.broken.Store(&broken)
}

// breakAnswer sends half of an answer and resets the connection.
func breakAnswer(t *testing.T, w http.ResponseWriter, status int) {
	connection, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Error(err)
		return
	}
	_, _ = fmt.Fprintf(connection, "HTTP/1.1 %d X\r\nContent-Type: application/json\r\nContent-Length: 200\r\n\r\n{\"half\":", status)
	time.Sleep(5 * time.Millisecond)
	_ = connection.(*net.TCPConn).SetLinger(0)
	_ = connection.Close()
}

func startOutageWorker(t *testing.T, server *outage, activity func(context.Context, input) (string, error)) (*Worker, <-chan error, *lockedBuffer) {
	t.Helper()
	logs := &lockedBuffer{}
	listener := httptest.NewServer(server)
	t.Cleanup(listener.Close)
	var registry Registry
	if err := RegisterActivity(&registry, durableworkflow.Activity[input, string]("example.echo"), activity); err != nil {
		t.Fatal(err)
	}
	w := New(&registry, Config{
		Endpoint: listener.URL, Token: "token", WorkerID: "owner", TaskQueue: "queue", MaxConcurrentActivityTasks: 4,
		ShutdownTimeout: time.Second, Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	finished := make(chan error, 1)
	go func() { finished <- w.Run(t.Context()) }()
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	return w, finished, logs
}

func TestABrokenAnswerDoesNotEndTheWorker(t *testing.T) {
	runtime := &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}
	server := &outage{runtime: runtime}
	var registrations, polls, reports atomic.Int64
	server.breaks(func(w http.ResponseWriter, request *http.Request) bool {
		var count *atomic.Int64
		switch path := request.URL.Path; {
		case strings.HasSuffix(path, "/worker/register"):
			count = &registrations
		case strings.HasSuffix(path, "/poll"):
			count = &polls
		case strings.HasSuffix(path, "/activity-tasks/task-1/complete"):
			count = &reports
		default:
			return false
		}
		if count.Add(1) > 2 {
			return false
		}
		breakAnswer(t, w, http.StatusOK)
		return true
	})
	w, finished, logs := startOutageWorker(t, server, func(context.Context, input) (string, error) { return "done", nil })
	runtime.await(t, "the activity's result", func() bool { return runtime.completions == 1 && runtime.polls > 3 })
	if err := w.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := awaitRunEnd(t, finished); err != nil {
		t.Fatal(err)
	}
	if text := logs.String(); !strings.Contains(text, "The Server answers the Go worker again") {
		t.Error("nothing says that the Server is back")
	}
}

func TestALostServerIsNamedOnceAndOnceWhenItIsBack(t *testing.T) {
	for name, lose := range map[string]func(http.ResponseWriter, *http.Request) bool{
		"unavailable": func(w http.ResponseWriter, _ *http.Request) bool {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		},
		"broken": func(w http.ResponseWriter, _ *http.Request) bool { breakAnswer(t, w, http.StatusOK); return true },
	} {
		t.Run(name, func(t *testing.T) {
			runtime := &forgetfulRuntime{}
			server := &outage{runtime: runtime}
			w, finished, logs := startOutageWorker(t, server, func(context.Context, input) (string, error) { return "", nil })
			runtime.await(t, "polls", func() bool { return runtime.polls > 3 })
			var asked atomic.Int64
			server.breaks(func(w http.ResponseWriter, request *http.Request) bool { asked.Add(1); return lose(w, request) })
			time.Sleep(2 * time.Second)
			// Four pollers, each with a growing pause. A fixed pause of 250 ms
			// would ask 32 times.
			if count := asked.Load(); count < 4 || count > 60 {
				t.Error("requests while the Server was lost:", count)
			}
			var before int
			runtime.locked(func() { before = runtime.polls })
			server.broken.Store(nil)
			runtime.await(t, "polls after the outage", func() bool { return runtime.polls > before+8 })
			if err := w.Stop(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := awaitRunEnd(t, finished); err != nil {
				t.Fatal(err)
			}
			text := logs.String()
			if strings.Count(text, "lost the Server") != 1 || strings.Count(text, "answers the Go worker again") != 1 {
				t.Error("log lines")
			}
		})
	}
}

// A poll answer that conflicts with something else, or that can't be read, can
// be about one task. The other runs of the queue go on.
func TestAPollAnswerAboutOneTaskDoesNotEndTheWorker(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]struct {
		status int
		body   string
	}{
		"an ability that a run needs": {409, `{"reason":"worker_capability_not_supported"}`},
		"a task that isn't an object": {200, `{"task":[7]}`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := &outage{runtime: &forgetfulRuntime{offer: true, arguments: encodeHistoryValue(t, []any{input{}})}}
			var polls atomic.Int32
			server.breaks(func(w http.ResponseWriter, request *http.Request) bool {
				if !strings.HasSuffix(request.URL.Path, "/activity-tasks/poll") || polls.Add(1) > 2 {
					return false
				}
				w.WriteHeader(answer.status)
				_, _ = fmt.Fprint(w, answer.body)
				return true
			})
			ran := make(chan struct{}, 8)
			_, stopped, logs := startOutageWorker(t, server, func(context.Context, input) (string, error) {
				ran <- struct{}{}
				return "", nil
			})
			select {
			case <-ran:
			case err := <-stopped:
				t.Fatalf("the worker ended with %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("no activity ran after the answers")
			}
			if !strings.Contains(logs.String(), "the worker keeps running") {
				t.Errorf("the log doesn't name the answer: %s", logs.String())
			}
		})
	}
}

func TestARefusalWithABrokenTextIsStillARefusal(t *testing.T) {
	runtime := &forgetfulRuntime{}
	server := &outage{runtime: runtime}
	_, finished, _ := startOutageWorker(t, server, func(context.Context, input) (string, error) { return "", nil })
	runtime.await(t, "polls", func() bool { return runtime.polls > 3 })
	server.breaks(func(w http.ResponseWriter, request *http.Request) bool {
		if !strings.HasSuffix(request.URL.Path, "/poll") {
			return false
		}
		breakAnswer(t, w, http.StatusUnprocessableEntity)
		return true
	})
	var refused *transport.Error
	if err := awaitRunEnd(t, finished); !errors.As(err, &refused) || refused.StatusCode != http.StatusUnprocessableEntity {
		t.Fatal(err)
	}
}

func TestServerLost(t *testing.T) {
	for _, test := range []struct {
		status int
		code   string
		lost   bool
	}{
		{0, "request_failed", true}, {0, "invalid_workflow_claim", false},
		{200, "response_read_failed", true}, {200, "invalid_response", false},
		{502, "request_refused", true}, {503, "storage_unavailable", true}, {504, "response_read_failed", true},
		{401, "response_read_failed", false}, {409, "worker_not_registered", false}, {429, "request_refused", false},
	} {
		if lost := serverLost(fmt.Errorf("poll: %w", &transport.Error{StatusCode: test.status, Code: test.code})); lost != test.lost {
			t.Error(test, lost)
		}
	}
	if serverLost(context.Canceled) {
		t.Error("a cancelled request")
	}
}
