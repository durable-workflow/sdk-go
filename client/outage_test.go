package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAWaitingClientOutlastsAnOutage(t *testing.T) {
	t.Parallel()
	const closed = `{"status":"completed","output_envelope":{"codec":"avro","blob":""}}`
	for name, row := range map[string]struct {
		answers []int
		timeout time.Duration
		code    string
		reads   int32
		warning int
		text    string
	}{
		"Server comes back":    {[]int{503, 502, 200}, 20 * time.Second, "invalid_workflow_output", 3, 1, ""},
		"connection lost":      {[]int{0, 200}, 20 * time.Second, "invalid_workflow_output", 2, 1, ""},
		"without a deadline":   {[]int{504, 200}, 0, "invalid_workflow_output", 2, 1, ""},
		"token refused":        {[]int{503, 401}, 20 * time.Second, "gone", 2, 1, ""},
		"run is gone":          {[]int{404}, 20 * time.Second, "gone", 1, 0, ""},
		"another Server error": {[]int{500}, 20 * time.Second, "gone", 1, 0, ""},
		"Server stays away":    {[]int{503}, 1200 * time.Millisecond, "gone", 2, 1, "the Server hasn't answered for 1s"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var count atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				answer := row.answers[min(int(count.Add(1)), len(row.answers))-1]
				if answer == 0 {
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(answer)
				if answer == 200 {
					_, _ = io.WriteString(w, closed)
				} else {
					_, _ = io.WriteString(w, `{"reason":"gone"}`)
				}
			}))
			defer server.Close()
			var logs bytes.Buffer
			c, err := New(Config{Endpoint: server.URL, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			if row.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, row.timeout)
				defer cancel()
			}
			_, err = (&Handle[string]{WorkflowID: "order", RunID: "run", client: c}).Result(ctx)
			var failed *Error
			if !errors.As(err, &failed) || failed.Code != row.code || count.Load() != row.reads || !strings.Contains(err.Error(), row.text) {
				t.Errorf("%v after %d reads, want %s after %d reads and %q", err, count.Load(), row.code, row.reads, row.text)
			}
			if row.text != "" && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%v doesn't match the caller's deadline", err)
			}
			if got := strings.Count(logs.String(), "the client keeps asking"); got != row.warning {
				t.Errorf("%d warnings, want %d:\n%s", got, row.warning, logs.String())
			}
		})
	}
}

func TestAWaitWithoutADeadlineEndsAfterALongOutage(t *testing.T) {
	t.Parallel()
	c, err := New(Config{Endpoint: "http://127.0.0.1:1", Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	reads := newWaitingReads(c, `workflow "order"`)
	reads.answered = time.Now().Add(-outageLimit)
	err = reads.do(t.Context(), func(ctx context.Context) error {
		return c.request(ctx, "read workflow result", http.MethodGet, "/api/workflows/order/runs/run", nil, nil)
	})
	if err == nil || !strings.Contains(err.Error(), "the Server hasn't answered for 5m") {
		t.Fatalf("got %v", err)
	}
}
