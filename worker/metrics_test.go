package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/durable-workflow/sdk-go"
	"github.com/durable-workflow/sdk-go/client"
	"github.com/durable-workflow/sdk-go/metrics"
	"github.com/durable-workflow/sdk-go/workflow"
)

type metricSample struct {
	name  string
	kind  string
	value float64
	tags  []metrics.Tag
}

type metricRecorder struct {
	mu      sync.Mutex
	samples []metricSample
}

func (r *metricRecorder) Increment(_ context.Context, name string, count int64, tags ...metrics.Tag) {
	r.append(metricSample{name, "counter", float64(count), slices.Clone(tags)})
}

func (r *metricRecorder) Record(_ context.Context, name string, value float64, tags ...metrics.Tag) {
	r.append(metricSample{name, "histogram", value, slices.Clone(tags)})
}

func (r *metricRecorder) append(sample metricSample) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.samples = append(r.samples, sample)
}

func TestClientAndWorkerEmitTheSharedInstruments(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.ReadyAgeMS = json.RawMessage(`1250`)
	const run = "run-1"
	const workflowID = "sample-workflow-specific-id"
	var polls atomic.Int32
	result := encodeHistoryValue(t, "recorded")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{
				"claimed_task_ready_age":true,"worker_deregistration_fencing":{"supported":true}}}}`)
		case "/api/worker/register":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"owner","task_queue":"queue",
				"namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		case workflowTaskPath + "/poll":
			switch polls.Add(1) {
			case 1:
				_, _ = io.WriteString(w, `{"task":null}`)
			case 2:
				writeWorkflowClaimFixture(w, claim)
			default:
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"reason":"long_poll_capacity_exhausted","retry_after_seconds":1}`)
			}
		case workflowFixturePath + "/complete":
			_, _ = io.WriteString(w, `{"task_id":"task-1","run_id":"run-1","workflow_task_attempt":2,"recorded":true,"outcome":"completed"}`)
		case "/api/workflows":
			_, _ = io.WriteString(w, `{"workflow_id":"`+workflowID+`","run_id":"`+run+`"}`)
		case "/api/workflows/" + workflowID + "/runs/" + run:
			_, _ = io.WriteString(w, `{"status":"completed","output_envelope":{"codec":"avro","blob":"`+result+`"}}`)
		default:
			t.Errorf("unknown test route %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	recorder := &metricRecorder{}
	sdk, err := client.New(client.Config{Endpoint: server.URL, Metrics: recorder})
	if err != nil {
		t.Fatal(err)
	}
	ref := durableworkflow.Workflow[durableworkflow.Unit, string](claim.Type)
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (string, error) {
		return "recorded", nil
	}); err != nil {
		t.Fatal(err)
	}
	handle, err := client.Start(t.Context(), sdk, ref, client.StartOptions{WorkflowID: workflowID, TaskQueue: "queue"}, durableworkflow.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := Register(t.Context(), &registry, RegistrationConfig{
		Endpoint: server.URL, WorkerID: "owner", TaskQueue: "queue", Metrics: recorder,
	})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := worker.RunOneWorkflow(t.Context()); worked || err != nil {
		t.Fatalf("empty poll worked=%t err=%v", worked, err)
	}
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil {
		t.Fatalf("task poll worked=%t err=%v", worked, err)
	}
	if worked, err := worker.RunOneWorkflow(t.Context()); worked || err == nil {
		t.Fatalf("backpressure poll worked=%t err=%v", worked, err)
	}
	if _, err := handle.Result(t.Context()); err != nil {
		t.Fatal(err)
	}
	contract := readMetricContract(t)
	seen := make(map[string]int)
	pollOutcomes := make(map[string]int)
	var selectedRunRoute, workerDiscovery, correctAge bool
	for _, sample := range recorder.samples {
		expected, ok := contract[sample.name]
		if !ok {
			t.Fatalf("unexpected metric %q", sample.name)
		}
		seen[sample.name]++
		tags := make(map[string]string, len(sample.tags))
		for _, tag := range sample.tags {
			tags[tag.Key] = tag.Value
			if strings.Contains(tag.Value, workflowID) || strings.Contains(tag.Value, run) || strings.Contains(tag.Value, fixtureFence) {
				t.Errorf("metric %q contains a task, run or credential identifier", sample.name)
			}
		}
		keys := make([]string, 0, len(tags))
		for key := range tags {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if sample.kind != expected.Type || !slices.Equal(keys, expected.Tags) || sample.value < 0 ||
			(sample.kind == "counter" && sample.value != 1) {
			t.Errorf("metric %q does not match the shared instrument: %+v", sample.name, sample)
		}
		switch sample.name {
		case metrics.WorkerPolls:
			pollOutcomes[tags["outcome"]]++
		case metrics.WorkerTaskScheduleToStartSeconds:
			correctAge = sample.value == 1.25 && tags["task_kind"] == "workflow" && tags["task_queue"] == "queue"
		case metrics.ClientRequests:
			selectedRunRoute = selectedRunRoute || (tags["route"] == "/workflows/{workflow_id}/runs/{run_id}" &&
				tags["plane"] == "control" && tags["status_code"] == "200")
			workerDiscovery = workerDiscovery || (tags["route"] == "/cluster/info" && tags["plane"] == "worker")
		}
	}
	if len(seen) != len(contract) || seen[metrics.WorkerTasks] != 1 || seen[metrics.WorkerTaskScheduleToStartSeconds] != 1 ||
		pollOutcomes["task"] != 1 || pollOutcomes["empty"] != 1 || pollOutcomes["backpressure"] != 1 ||
		!correctAge || !selectedRunRoute || !workerDiscovery {
		t.Fatalf("incomplete or unexpected metrics: instruments=%v poll outcomes=%v", seen, pollOutcomes)
	}
}

type metricInstrument struct {
	Name string   `json:"name"`
	Type string   `json:"type"`
	Tags []string `json:"tags"`
}

func readMetricContract(t *testing.T) map[string]metricInstrument {
	t.Helper()
	data, err := os.ReadFile("testdata/sdk-metrics-contract.json")
	if err != nil {
		t.Fatal(err)
	}
	checksum := sha256.Sum256(data)
	if hex.EncodeToString(checksum[:]) != "081d98ec6f5f6e3812f81ddbe8d2589d75e7c6e457c580dc6631d7857594516a" {
		t.Fatal("shared metrics contract bytes differ from the pinned upstream revision")
	}
	var registry struct {
		Metrics []metricInstrument `json:"metrics"`
	}
	if err := json.Unmarshal(data, &registry); err != nil {
		t.Fatal(err)
	}
	instruments := make(map[string]metricInstrument, len(registry.Metrics))
	for _, instrument := range registry.Metrics {
		slices.Sort(instrument.Tags)
		instruments[instrument.Name] = instrument
	}
	return instruments
}

func TestReadyAgeRequiresNegotiationAndAnInteger(t *testing.T) {
	recorder := &metricRecorder{}
	r := &Registration{
		metrics: recorder, logger: slog.New(slog.NewTextHandler(io.Discard, nil)), taskQueue: "queue",
	}
	r.recordReadyAge(t.Context(), "activity", json.RawMessage(`1`))
	r.readyAge = true
	for _, invalid := range []string{"", "null", "-1", "1.5", `"1000"`, "true", "9007199254740992"} {
		r.recordReadyAge(t.Context(), "activity", json.RawMessage(invalid))
	}
	if len(recorder.samples) != 0 {
		t.Fatalf("an unadvertised or invalid age produced metrics: %+v", recorder.samples)
	}
	r.recordReadyAge(t.Context(), "activity", json.RawMessage(`0`))
	if len(recorder.samples) != 1 || recorder.samples[0].value != 0 {
		t.Fatal("valid zero ready age did not produce a histogram sample")
	}
}

func TestGenericPollFailureDoesNotBecomeBackpressure(t *testing.T) {
	recorder := &metricRecorder{}
	r := &Registration{metrics: recorder}
	r.recordPoll(t.Context(), "workflow", time.Now(), false, errors.New("fixture error"))
	if len(recorder.samples) != 2 || !slices.Contains(recorder.samples[0].tags, metrics.Tag{Key: "outcome", Value: "error"}) {
		t.Fatalf("a generic poll failure produced %+v", recorder.samples)
	}
}

func assertTaskMetric(t *testing.T, recorder *metricRecorder, kind, outcome string) {
	t.Helper()
	names := map[string]int{}
	for _, observed := range recorder.samples {
		if observed.name != metrics.WorkerTasks && observed.name != metrics.WorkerTaskDurationSeconds {
			continue
		}
		names[observed.name]++
		if !slices.Contains(observed.tags, metrics.Tag{Key: "task_kind", Value: kind}) ||
			!slices.Contains(observed.tags, metrics.Tag{Key: "outcome", Value: outcome}) || observed.value < 0 {
			t.Errorf("task observation does not describe %s/%s: %+v", kind, outcome, observed)
		}
	}
	if names[metrics.WorkerTasks] != 1 || names[metrics.WorkerTaskDurationSeconds] != 1 {
		t.Fatalf("expected one counter and duration for %s/%s, got %v", kind, outcome, names)
	}
}
