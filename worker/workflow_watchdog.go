package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const workflowCoroutineLabel = "durable_workflow_go_coroutine"

var workflowCoroutineCount atomic.Uint64

type workflowWatch struct {
	ctx      context.Context
	logger   *slog.Logger
	after    time.Duration
	workflow string
	runID    string
	label    string

	mu     sync.Mutex
	timer  *time.Timer
	serial uint64
	closed bool
}

func newWorkflowWatch(ctx context.Context, logger *slog.Logger, after time.Duration, workflow, runID string) *workflowWatch {
	if after == 0 {
		return nil
	}
	return &workflowWatch{
		ctx: ctx, logger: logger, after: after, workflow: workflow, runID: runID,
		label: strconv.FormatUint(workflowCoroutineCount.Add(1), 10),
	}
}

func (w *workflowWatch) run(callback func()) {
	if w == nil {
		callback()
		return
	}
	pprof.Do(w.ctx, pprof.Labels(workflowCoroutineLabel, w.label), func(context.Context) {
		w.arm()
		defer w.disarm()
		callback()
	})
}

func (w *workflowWatch) pause() func() {
	if w != nil {
		w.disarm()
	}
	return w.arm
}

func (w *workflowWatch) arm() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.stopTimer()
	serial := w.serial
	w.timer = time.AfterFunc(w.after, func() { w.warn(serial) })
}

func (w *workflowWatch) disarm() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopTimer()
}

func (w *workflowWatch) stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	w.stopTimer()
}

func (w *workflowWatch) stopTimer() {
	w.serial++
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

func (w *workflowWatch) warn(serial uint64) {
	if !w.running(serial) {
		return
	}
	stack := workflowStack(w.label)
	if !w.running(serial) {
		return
	}
	w.logger.WarnContext(w.ctx, "Go workflow code has not yielded",
		"workflow_type", w.workflow, "run_id", w.runID, "branch", "root",
		"threshold", w.after, "stack", stack)
}

func (w *workflowWatch) running(serial uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.closed && w.timer != nil && serial == w.serial
}

func workflowStack(label string) string {
	var profile bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&profile, 1); err != nil {
		return ""
	}
	// The readable goroutine profile labels each stack group. Filter by the
	// callback label to keep other task stacks out of the log.
	for group := range strings.SplitSeq(profile.String(), "\n\n") {
		for line := range strings.SplitSeq(group, "\n") {
			encoded, ok := strings.CutPrefix(line, "# labels: ")
			if !ok {
				continue
			}
			var values map[string]string
			if json.Unmarshal([]byte(encoded), &values) == nil && values[workflowCoroutineLabel] == label {
				return strings.TrimSpace(group)
			}
			break
		}
	}
	return ""
}
