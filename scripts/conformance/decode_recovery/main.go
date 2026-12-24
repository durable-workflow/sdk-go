// Command decoderecovery runs the shared payload decode-recovery cases
// (durable-workflow/.github conformance/payloads/payload-decode-recovery-v1.json)
// against an installed Go SDK and a published Native Server.
//
// Each case drives an incompatible (or tampered) workflow task through two
// recoverable faults, checks that the run stays open with its committed history
// prefix unchanged and the faults visible, then repairs the same run with a
// compatible worker (or by restoring the external object) and checks that no
// settled activity, child or update work repeats.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/client"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/payloadcrypto"
	"go.durable-workflow.com/sdk/worker"
	"go.durable-workflow.com/sdk/workflow"
)

type input struct{ Name string }

type mapValue struct{ Value map[string]string }
type longValue struct{ Value int64 }

// goldenMap is map_keys_0_1 from the shared Avro golden vectors.
var goldenMap = map[string]string{"0": "zero", "1": "one"}

var (
	endpoint = os.Getenv("DW_ENDPOINT")
	token    = os.Getenv("DW_AUTH_TOKEN")
	prefix   = os.Getenv("DR_PREFIX")
	extRoot  = os.Getenv("DR_EXTERNAL_ROOT") // host-visible path of the local external store
)

type report struct {
	Case            string         `json:"case"`
	WorkflowID      string         `json:"workflow_id"`
	RunID           string         `json:"run_id"`
	FaultEvent      string         `json:"fault_event"`
	FaultSequence   int            `json:"fault_sequence"`
	Faults          []faultView    `json:"faults"`
	PrefixPreserved bool           `json:"prefix_preserved"`
	RunOpenDuring   bool           `json:"run_open_during_faults"`
	FinalStatus     string         `json:"final_status"`
	SettledWork     map[string]int `json:"settled_work"`
	Result          any            `json:"result,omitempty"`
	OfflineReplay   string         `json:"offline_replay,omitempty"`
	Notes           []string       `json:"notes,omitempty"`
	Pass            bool           `json:"pass"`
}

type faultView struct {
	ConsecutiveFaultCount int64  `json:"consecutive_fault_count"`
	TaskID                string `json:"task_id"`
	AvailableAt           string `json:"available_at"`
	ObservedAt            string `json:"observed_at"`
	Reason                string `json:"reason,omitempty"`
	Sequence              int64  `json:"sequence,omitempty"`
	CodecError            string `json:"codec_error,omitempty"`
	Message               string `json:"message,omitempty"`
	Type                  string `json:"type,omitempty"`
	WorkerError           string `json:"worker_error,omitempty"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	cases := map[string]func(context.Context) (*report, error){
		"activity_result":  activityResult,
		"signal_input":     signalInput,
		"update_input":     updateInput,
		"child_result":     childResult,
		"external_payload": externalPayload,
	}
	name := os.Args[1]
	run, ok := cases[name]
	if !ok {
		fmt.Fprintln(os.Stderr, "unknown case", name)
		os.Exit(2)
	}
	rep, err := run(ctx)
	if rep == nil {
		rep = &report{Case: name}
	}
	if err != nil {
		rep.Notes = append(rep.Notes, "error: "+err.Error())
		rep.Pass = false
	}
	out, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(out))
	if !rep.Pass {
		os.Exit(1)
	}
}

// --- control plane helpers -------------------------------------------------

func api(ctx context.Context, method, path string, body any) (map[string]any, int, error) {
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+path, reader)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode >= 300 {
		return out, resp.StatusCode, fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, truncate(string(raw), 400))
	}
	return out, resp.StatusCode, nil
}

func exportRun(ctx context.Context, wid, rid string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+runPath(wid, rid)+"/history/export", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Durable-Workflow-Control-Plane-Version", "2")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("export: %d %s", resp.StatusCode, truncate(string(raw), 300))
	}
	return raw, nil
}

// replayOffline replays the completed run's portable export with the
// compatible registry and records the outcome.
func replayOffline(ctx context.Context, rep *report, registry *worker.Registry, wid, rid string, options ...worker.ReplayOptions) {
	export, err := exportRun(ctx, wid, rid)
	if err == nil {
		replayOptions := worker.ReplayOptions{}
		if len(options) > 0 {
			replayOptions = options[0]
		}
		err = worker.ReplayExportWithOptions(ctx, registry, export, replayOptions)
	}
	if err != nil {
		rep.OfflineReplay = "error: " + truncate(err.Error(), 300)
		return
	}
	rep.OfflineReplay = "pass"
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

func runPath(wid, rid string) string {
	return "/api/workflows/" + url.PathEscape(wid) + "/runs/" + url.PathEscape(rid)
}

func describe(ctx context.Context, wid, rid string) (map[string]any, error) {
	d, _, err := api(ctx, http.MethodGet, runPath(wid, rid), nil)
	return d, err
}

type event struct {
	Sequence int            `json:"sequence"`
	Type     string         `json:"event_type"`
	Payload  map[string]any `json:"payload"`
}

func history(ctx context.Context, wid, rid string) ([]event, error) {
	d, _, err := api(ctx, http.MethodGet, runPath(wid, rid)+"/history", nil)
	if err != nil {
		return nil, err
	}
	raw, _ := json.Marshal(d["events"])
	var events []event
	err = json.Unmarshal(raw, &events)
	return events, err
}

func eventKeys(events []event) []string {
	out := make([]string, len(events))
	for i, e := range events {
		payload, _ := json.Marshal(e.Payload)
		out[i] = fmt.Sprintf("%d:%s:%x", e.Sequence, e.Type, payload)
	}
	return out
}

func count(events []event, kind string) int {
	n := 0
	for _, e := range events {
		if e.Type == kind {
			n++
		}
	}
	return n
}

func status(d map[string]any) string {
	if s, ok := d["status"].(string); ok {
		return s
	}
	if run, ok := d["run"].(map[string]any); ok {
		if s, ok := run["status"].(string); ok {
			return s
		}
	}
	return ""
}

func terminal(s string) bool {
	switch s {
	case "completed", "failed", "cancelled", "terminated", "timed_out":
		return true
	}
	return false
}

// retryView reads workflow_task_retry and the newest workflow-task fault from
// the run description.
func retryView(d map[string]any) (faultView, bool) {
	var view faultView
	retry, ok := d["workflow_task_retry"].(map[string]any)
	if !ok {
		return view, false
	}
	if n, ok := retry["consecutive_fault_count"].(float64); ok {
		view.ConsecutiveFaultCount = int64(n)
	}
	view.TaskID, _ = retry["task_id"].(string)
	view.AvailableAt, _ = retry["available_at"].(string)
	view.ObservedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return view, true
}

// failureDetails finds the recorded failure for a workflow task in the run
// description (task attention / diagnostics), whatever its exact location.
func failureDetails(d map[string]any, view *faultView) {
	var walk func(any)
	walk = func(node any) {
		switch value := node.(type) {
		case map[string]any:
			if reason, ok := value["reason"].(string); ok && (reason == "payload_type_mismatch" || strings.Contains(reason, "external_payload")) {
				view.Reason = reason
				if seq, ok := value["sequence"].(float64); ok {
					view.Sequence = int64(seq)
				}
				if msg, ok := value["message"].(string); ok {
					view.Message = msg
				}
				if kind, ok := value["type"].(string); ok {
					view.Type = kind
				}
				if code, ok := value["codec_error"].(string); ok {
					view.CodecError = code
				}
				if trace, ok := value["stack_trace"].(string); ok && view.CodecError == "" {
					view.CodecError = codecCode(trace)
				}
			}
			for _, child := range value {
				walk(child)
			}
		case []any:
			for _, child := range value {
				walk(child)
			}
		}
	}
	walk(d)
}

var codecCodes = []string{
	"value_kind_mismatch", "unsupported_value_type", "unknown_field", "integer_overflow",
	"invalid_payload_framing", "unsupported_payload_schema", "external_payload_sha256_mismatch",
	"external_payload_integrity_mismatch", "external_payload_not_found", "invalid_map_key",
}

func codecCode(text string) string {
	for _, code := range codecCodes {
		if strings.Contains(text, code) {
			return code
		}
	}
	return ""
}

// --- worker helpers ----------------------------------------------------------

func register(ctx context.Context, registry *worker.Registry, queue, id string, codec ...payload.Codec) (*worker.Registration, error) {
	config := worker.Config{
		Endpoint: endpoint, Token: token, TaskQueue: queue, WorkerID: id, PollTimeout: time.Second,
	}
	if len(codec) > 0 {
		config.PayloadCodec = codec[0]
	}
	return worker.Register(ctx, registry, config)
}

func sdk(codec ...payload.Codec) (*client.Client, error) {
	config := client.Config{Endpoint: endpoint, Token: token}
	if len(codec) > 0 {
		config.PayloadCodec = codec[0]
	}
	return client.New(config)
}

// protectedCodec returns a payload codec whose activity results Go stores
// externally once the namespace threshold is exceeded. The Go SDK only
// externalizes activity results through a payload protector.
func protectedCodec() (payload.Codec, error) {
	var key payloadcrypto.Key
	key.ID = "decode-recovery"
	for i := range key.Bytes {
		key.Bytes[i] = byte(i + 1)
	}
	ring, err := payloadcrypto.NewKeyring(key.ID, []payloadcrypto.Key{key})
	if err != nil {
		return payload.Codec{}, err
	}
	return payload.Codec{Protector: ring, AllowPlainRead: true}, nil
}

// faultTwice runs workflow tasks on the incompatible registration until the
// run reports two consecutive faults. It records each fault, checks the run
// stays open and the history has nothing after the committed prefix.
func faultTwice(ctx context.Context, rep *report, reg *worker.Registration, wid, rid string, committed func([]event) []string) error {
	deadline := time.Now().Add(60 * time.Second)
	last := int64(0)
	lastWorkerError := ""
	rep.RunOpenDuring = true
	rep.PrefixPreserved = true
	for last < 2 {
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d faults observed", last)
		}
		_, runErr := reg.RunOneWorkflow(ctx)
		if runErr != nil {
			lastWorkerError = runErr.Error()
		}
		d, err := describe(ctx, wid, rid)
		if err != nil {
			return err
		}
		view, ok := retryView(d)
		if !ok || view.ConsecutiveFaultCount <= last {
			continue
		}
		if debug, _, err := api(ctx, http.MethodGet, runPath(wid, rid)+"/debug", nil); err == nil {
			failureDetails(debug, &view)
		}
		view.WorkerError = truncate(lastWorkerError, 600)
		if view.CodecError == "" {
			view.CodecError = codecCode(lastWorkerError)
		}
		lastWorkerError = ""
		last = view.ConsecutiveFaultCount
		rep.Faults = append(rep.Faults, view)
		if terminal(status(d)) {
			rep.RunOpenDuring = false
		}
		events, err := history(ctx, wid, rid)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(eventKeys(events), committed(events)) {
			rep.PrefixPreserved = false
		}
	}
	return nil
}

func completeWith(ctx context.Context, reg *worker.Registration, wid, rid string) (string, error) {
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		_, _ = reg.RunOneWorkflow(ctx)
		_, _ = reg.RunOneActivity(ctx)
		d, err := describe(ctx, wid, rid)
		if err != nil {
			return "", err
		}
		if s := status(d); terminal(s) {
			return s, nil
		}
	}
	return "", errors.New("run did not finish after repair")
}

func prefixThrough(events []event, sequence int) []string {
	var cut []event
	for _, e := range events {
		if e.Sequence <= sequence {
			cut = append(cut, e)
		}
	}
	return eventKeys(cut)
}

// throughHandOut returns the history that a task gets for the signal at
// received: through the two rows that the Server records when it hands out the
// task, before a worker reads anything. These are the signal's own
// SignalApplied and the step of the run's message cursor to it. Without exactly
// these two, the history ends at the signal.
func throughHandOut(events []event, received int) []string {
	row := func(sequence int) event {
		for _, e := range events {
			if e.Sequence == sequence {
				return e
			}
		}
		return event{}
	}
	signal, applied, cursor := row(received), row(received+1), row(received+2)
	id := signal.Payload["signal_id"]
	command, _ := signal.Payload["command"].(map[string]any)
	position, stream := command["message_sequence"], fmt.Sprint(cursor.Payload["stream_key"])
	if id != nil && applied.Type == "SignalApplied" && applied.Payload["signal_id"] == id &&
		position != nil && cursor.Type == "MessageCursorAdvanced" && strings.HasPrefix(stream, "instance:") &&
		cursor.Payload["new_position"] == position {
		return prefixThrough(events, received+2)
	}
	return prefixThrough(events, received)
}

func sequenceOf(events []event, kind string, nth int) int {
	seen := 0
	for _, e := range events {
		if e.Type == kind {
			seen++
			if seen == nth {
				return e.Sequence
			}
		}
	}
	return 0
}

func finish(rep *report, events []event, expectedEvent string, expectedSeq int, codecOK func(string) bool) {
	pass := rep.PrefixPreserved && rep.RunOpenDuring && rep.FinalStatus == "completed" && len(rep.Faults) >= 2
	for _, fault := range rep.Faults[:min(2, len(rep.Faults))] {
		if fault.Reason == "" || fault.Sequence != int64(expectedSeq) || !codecOK(fault.CodecError) {
			pass = false
		}
	}
	if len(rep.Faults) >= 2 {
		first, _ := time.Parse(time.RFC3339Nano, rep.Faults[0].ObservedAt)
		second, _ := time.Parse(time.RFC3339Nano, rep.Faults[1].ObservedAt)
		rep.Notes = append(rep.Notes, fmt.Sprintf("fault gap %.3fs", second.Sub(first).Seconds()))
		if rep.Faults[0].ConsecutiveFaultCount != 1 || rep.Faults[1].ConsecutiveFaultCount != 2 {
			pass = false
		}
	}
	rep.FaultEvent = expectedEvent
	rep.FaultSequence = expectedSeq
	rep.Pass = pass
	_ = events
}

func anyCodec(code string) bool { return code != "" }

// --- activity_result ---------------------------------------------------------

func activityResult(ctx context.Context) (*report, error) {
	return activityCase(ctx, "activity_result", false)
}

func externalPayload(ctx context.Context) (*report, error) {
	return activityCase(ctx, "external_payload", true)
}

func activityCase(ctx context.Context, name string, external bool) (*report, error) {
	queue := prefix + "-" + strings.ReplaceAll(name, "_", "-")
	wid := queue
	rep := &report{Case: name, WorkflowID: wid, SettledWork: map[string]int{}}
	flow := dw.Workflow[input, map[string]string]("dr." + name)
	produce := dw.Activity[input, map[string]string]("dr." + name + ".produce")
	produceAsLong := dw.Activity[input, int64]("dr." + name + ".produce")
	var executions atomic.Int32
	activity := func(context.Context, input) (map[string]string, error) {
		executions.Add(1)
		return goldenMap, nil
	}
	compatible := func(ctx workflow.Context, in input) (map[string]string, error) {
		out, err := workflow.CallActivityWithOptions(ctx, produce, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second})
		if err != nil {
			return nil, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nil, err
		}
		return out, nil
	}
	incompatible := func(ctx workflow.Context, in input) (map[string]string, error) {
		if _, err := workflow.CallActivityWithOptions(ctx, produceAsLong, in, workflow.ActivityOptions{StartToCloseTimeout: 30 * time.Second}); err != nil {
			return nil, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nil, err
		}
		return nil, nil
	}
	first := incompatible
	var codecs []payload.Codec
	if external {
		codec, err := protectedCodec()
		if err != nil {
			return rep, err
		}
		codecs = append(codecs, codec)
		first = compatible // the stored object, not the binding, is wrong
		if _, _, err := api(ctx, http.MethodPut, "/api/namespaces/default/external-storage", map[string]any{
			"driver": "local", "enabled": true, "threshold_bytes": 16,
			"config": map[string]any{"uri": "file:///external"},
		}); err != nil {
			return rep, err
		}
	}
	var regA worker.Registry
	if err := worker.RegisterWorkflow(&regA, flow, first); err != nil {
		return rep, err
	}
	if err := worker.RegisterActivity(&regA, produce, activity); err != nil {
		return rep, err
	}
	a, err := register(ctx, &regA, queue, queue+"-a", codecs...)
	if err != nil {
		return rep, err
	}
	c, err := sdk(codecs...)
	if err != nil {
		return rep, err
	}
	h, err := client.Start(ctx, c, flow, client.StartOptions{WorkflowID: wid, TaskQueue: queue}, input{Name: name})
	if err != nil {
		return rep, err
	}
	rep.RunID = h.RunID
	// Schedule, then run the activity.
	for i := 0; i < 20; i++ {
		_, _ = a.RunOneWorkflow(ctx)
		events, _ := history(ctx, wid, h.RunID)
		if count(events, "ActivityScheduled") == 1 {
			break
		}
	}
	for i := 0; i < 20 && executions.Load() == 0; i++ {
		_, _ = a.RunOneActivity(ctx)
	}
	events, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	completed := sequenceOf(events, "ActivityCompleted", 1)
	if completed == 0 {
		return rep, errors.New("activity did not complete")
	}
	var original []byte
	var object string
	if external {
		object, original, err = tamperExternal(events, completed)
		if err != nil {
			return rep, err
		}
		rep.Notes = append(rep.Notes, "tampered external object "+filepath.Base(object))
	}
	prefix := prefixThrough(events, completed)
	if err := faultTwice(ctx, rep, a, wid, h.RunID, func([]event) []string { return prefix }); err != nil {
		return rep, err
	}
	_ = a.Deregister(ctx)
	var regB worker.Registry
	if err := worker.RegisterWorkflow(&regB, flow, compatible); err != nil {
		return rep, err
	}
	if err := worker.RegisterActivity(&regB, produce, activity); err != nil {
		return rep, err
	}
	if external {
		if err := os.WriteFile(object, original, 0o644); err != nil {
			return rep, err
		}
		rep.Notes = append(rep.Notes, "restored external object")
	}
	b, err := register(ctx, &regB, queue, queue+"-b", codecs...)
	if err != nil {
		return rep, err
	}
	defer b.Deregister(context.Background())
	if rep.FinalStatus, err = completeWith(ctx, b, wid, h.RunID); err != nil {
		return rep, err
	}
	final, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	if !reflect.DeepEqual(prefixThrough(final, completed), prefix) {
		rep.PrefixPreserved = false
	}
	var replayOptions []worker.ReplayOptions
	if external {
		objects, err := storedObjects(ctx, wid, h.RunID)
		if err != nil {
			rep.Notes = append(rep.Notes, "external replay inputs: "+err.Error())
		}
		replayOptions = append(replayOptions, worker.ReplayOptions{
			ExternalPayloads: objects, PayloadCodec: codecs[0], PayloadNamespace: "default",
		})
	}
	replayOffline(ctx, rep, &regB, wid, h.RunID, replayOptions...)
	rep.SettledWork["activity_executions"] = int(executions.Load())
	rep.SettledWork["activity_scheduled_events"] = count(final, "ActivityScheduled")
	result, err := h.Result(ctx)
	if err == nil {
		rep.Result = result
	}
	finish(rep, final, "ActivityCompleted", completed, anyCodec)
	if executions.Load() != 1 || count(final, "ActivityScheduled") != 1 || !reflect.DeepEqual(result, goldenMap) {
		rep.Pass = false
	}
	return rep, nil
}

func externalReference(events []event, sequence int) string {
	var id string
	for _, e := range events {
		if e.Sequence != sequence {
			continue
		}
		raw, _ := json.Marshal(e.Payload)
		var walk func(any)
		walk = func(node any) {
			switch v := node.(type) {
			case map[string]any:
				if ref, ok := v["reference_id"].(string); ok && id == "" {
					id = ref
				}
				for _, child := range v {
					walk(child)
				}
			case []any:
				for _, child := range v {
					walk(child)
				}
			}
		}
		var decoded any
		_ = json.Unmarshal(raw, &decoded)
		walk(decoded)
	}
	return id
}

// storedObjects reads every external object the run's export references from
// Native's content-addressed local store (avro/<sha[:2]>/<sha>).
func storedObjects(ctx context.Context, wid, rid string) (map[string][]byte, error) {
	export, err := exportRun(ctx, wid, rid)
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(export, &decoded); err != nil {
		return nil, err
	}
	objects := map[string][]byte{}
	var walkErr error
	var walk func(any)
	walk = func(node any) {
		switch v := node.(type) {
		case map[string]any:
			id, hasID := v["reference_id"].(string)
			digest, hasDigest := v["sha256"].(string)
			if hasID && hasDigest && len(digest) == 64 {
				body, err := os.ReadFile(filepath.Join(extRoot, "avro", digest[:2], digest))
				if err != nil && walkErr == nil {
					walkErr = err
				}
				objects[id] = body
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(decoded)
	return objects, walkErr
}

// tamperExternal finds the external object referenced by the completed
// activity and replaces its bytes with a same-length substitution.
func tamperExternal(events []event, sequence int) (string, []byte, error) {
	var reference string
	for _, e := range events {
		if e.Sequence == sequence {
			raw, _ := json.Marshal(e.Payload)
			var walk func(any)
			walk = func(node any) {
				switch v := node.(type) {
				case map[string]any:
					if _, ok := v["reference_id"].(string); ok && reference == "" {
						// Native stores local objects by content address.
						if digest, ok := v["sha256"].(string); ok {
							reference = digest
						}
					}
					for _, child := range v {
						walk(child)
					}
				case []any:
					for _, child := range v {
						walk(child)
					}
				}
			}
			var decoded any
			_ = json.Unmarshal(raw, &decoded)
			walk(decoded)
		}
	}
	var found string
	err := filepath.Walk(extRoot, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && (reference == "" || strings.Contains(path, reference)) && found == "" {
			found = path
		}
		return nil
	})
	if err != nil || found == "" {
		return "", nil, fmt.Errorf("external object for reference %q not found under %s", reference, extRoot)
	}
	original, err := os.ReadFile(found)
	if err != nil {
		return "", nil, err
	}
	altered := bytes.Clone(original)
	// Substitute one character in the middle with another of the same class,
	// keeping the length (the fixture's same-length substitution).
	i := len(altered) / 2
	switch c := altered[i]; {
	case c == 'A':
		altered[i] = 'B'
	case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		altered[i] = 'A'
	default:
		altered[i] ^= 0x01
	}
	if err := os.WriteFile(found, altered, 0o644); err != nil {
		return "", nil, err
	}
	return found, original, nil
}

// --- signal_input ------------------------------------------------------------

func signalInput(ctx context.Context) (*report, error) {
	name := "signal_input"
	queue := prefix + "-signal-input"
	wid := queue
	rep := &report{Case: name, WorkflowID: wid, SettledWork: map[string]int{}}
	flow := dw.Workflow[input, map[string]string]("dr.signal")
	sig := dw.Signal[mapValue]("dr.signal.value")
	sigAsLong := dw.Signal[longValue]("dr.signal.value")
	type stateKey struct{}
	body := func(ctx workflow.Context, in input) (map[string]string, error) {
		var state map[string]string
		ctx = workflow.WithValue(ctx, stateKey{}, &state)
		if _, err := workflow.AwaitCondition(ctx, workflow.ConditionOptions{Key: "dr.signal.received", Revision: "r1"},
			func() bool { return state != nil }); err != nil {
			return nil, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nil, err
		}
		return state, nil
	}
	var regA worker.Registry
	if err := worker.RegisterWorkflow(&regA, flow, body); err != nil {
		return rep, err
	}
	if err := worker.RegisterSignal(&regA, flow, sigAsLong, func(ctx workflow.Context, v longValue) error {
		*ctx.Value(stateKey{}).(*map[string]string) = map[string]string{}
		return nil
	}); err != nil {
		return rep, err
	}
	a, err := register(ctx, &regA, queue, queue+"-a")
	if err != nil {
		return rep, err
	}
	c, err := sdk()
	if err != nil {
		return rep, err
	}
	h, err := client.Start(ctx, c, flow, client.StartOptions{WorkflowID: wid, TaskQueue: queue}, input{Name: name})
	if err != nil {
		return rep, err
	}
	rep.RunID = h.RunID
	for i := 0; i < 20; i++ {
		_, _ = a.RunOneWorkflow(ctx)
		events, _ := history(ctx, wid, h.RunID)
		if count(events, "ConditionWaitOpened") >= 1 || count(events, "SignalWaitOpened") >= 1 || count(events, "WorkflowStarted") == 1 && i > 2 {
			break
		}
	}
	if err := client.Signal(ctx, h, sig, mapValue{Value: goldenMap}); err != nil {
		return rep, err
	}
	events, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	received := sequenceOf(events, "SignalReceived", 1)
	if received == 0 {
		return rep, errors.New("signal was not recorded")
	}
	prefix := prefixThrough(events, received)
	handedOut := false
	if err := faultTwice(ctx, rep, a, wid, h.RunID, func(events []event) []string {
		// The first task that brings the signal adds the rows of its hand-out.
		if through := throughHandOut(events, received); !handedOut && reflect.DeepEqual(prefixThrough(events, received), prefix) {
			prefix, handedOut = through, true
		}
		return prefix
	}); err != nil {
		return rep, err
	}
	_ = a.Deregister(ctx)
	var regB worker.Registry
	if err := worker.RegisterWorkflow(&regB, flow, body); err != nil {
		return rep, err
	}
	if err := worker.RegisterSignal(&regB, flow, sig, func(ctx workflow.Context, v mapValue) error {
		*ctx.Value(stateKey{}).(*map[string]string) = v.Value
		return nil
	}); err != nil {
		return rep, err
	}
	b, err := register(ctx, &regB, queue, queue+"-b")
	if err != nil {
		return rep, err
	}
	defer b.Deregister(context.Background())
	if rep.FinalStatus, err = completeWith(ctx, b, wid, h.RunID); err != nil {
		return rep, err
	}
	final, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	if len(final) < len(prefix) || !reflect.DeepEqual(eventKeys(final[:len(prefix)]), prefix) {
		rep.PrefixPreserved = false
	}
	replayOffline(ctx, rep, &regB, wid, h.RunID)
	rep.SettledWork["signal_received_events"] = count(final, "SignalReceived")
	result, err := h.Result(ctx)
	if err == nil {
		rep.Result = result
	}
	finish(rep, final, "SignalReceived", received, anyCodec)
	if count(final, "SignalReceived") != 1 || !reflect.DeepEqual(result, goldenMap) {
		rep.Pass = false
	}
	return rep, nil
}

// --- update_input ------------------------------------------------------------

func updateInput(ctx context.Context) (*report, error) {
	name := "update_input"
	queue := prefix + "-update-input"
	wid := queue
	rep := &report{Case: name, WorkflowID: wid, SettledWork: map[string]int{}}
	flow := dw.Workflow[input, int64]("dr.update")
	upd := dw.Update[longValue, int64]("dr.update.value")
	updAsMap := dw.Update[mapValue, int64]("dr.update.value")
	var applied atomic.Int32
	body := func(ctx workflow.Context, in input) (int64, error) {
		if err := workflow.Sleep(ctx, 4*time.Second); err != nil {
			return 0, err
		}
		return 1, nil
	}
	compatibleRegistry := func() (*worker.Registry, error) {
		var registry worker.Registry
		if err := worker.RegisterWorkflow(&registry, flow, body); err != nil {
			return nil, err
		}
		if err := worker.RegisterUpdate(&registry, flow, upd, func(ctx workflow.Context, v longValue) (int64, error) {
			applied.Add(1)
			return v.Value, nil
		}); err != nil {
			return nil, err
		}
		return &registry, nil
	}
	regB1, err := compatibleRegistry()
	if err != nil {
		return rep, err
	}
	b1, err := register(ctx, regB1, queue, queue+"-b1")
	if err != nil {
		return rep, err
	}
	c, err := sdk()
	if err != nil {
		return rep, err
	}
	h, err := client.Start(ctx, c, flow, client.StartOptions{WorkflowID: wid, TaskQueue: queue}, input{Name: name})
	if err != nil {
		return rep, err
	}
	rep.RunID = h.RunID
	for i := 0; i < 20; i++ {
		_, _ = b1.RunOneWorkflow(ctx)
		events, _ := history(ctx, wid, h.RunID)
		if count(events, "TimerScheduled") == 1 {
			break
		}
	}
	type started struct {
		handle *client.UpdateHandle[int64]
		err    error
	}
	done := make(chan started, 1)
	go func() {
		handle, err := client.StartUpdate(ctx, h, upd, longValue{Value: math.MaxInt64}, client.UpdateOptions{})
		done <- started{handle, err}
	}()
	var accepted int
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		_, _ = b1.RunOneWorkflow(ctx)
		events, _ := history(ctx, wid, h.RunID)
		if count(events, "UpdateCompleted") >= 1 {
			accepted = sequenceOf(events, "UpdateAccepted", 1)
			break
		}
	}
	select {
	case s := <-done:
		if s.err != nil {
			rep.Notes = append(rep.Notes, "start update: "+s.err.Error())
		}
	case <-time.After(10 * time.Second):
		rep.Notes = append(rep.Notes, "start update did not return")
	}
	_ = b1.Deregister(ctx)
	if accepted == 0 {
		return rep, errors.New("compatible worker did not accept and complete the update")
	}
	// Let the timer fire so the next task is a cold replay on the incompatible
	// worker. A busy Server can fire it late, so wait for the event.
	var events []event
	for deadline = time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if events, err = history(ctx, wid, h.RunID); err != nil {
			return rep, err
		}
		if count(events, "TimerFired") == 1 {
			break
		}
		if time.Now().After(deadline) {
			return rep, errors.New("the Server did not fire the workflow timer within 30 seconds")
		}
	}
	committed := events[len(events)-1].Sequence
	prefix := prefixThrough(events, committed)
	var regA worker.Registry
	if err := worker.RegisterWorkflow(&regA, flow, body); err != nil {
		return rep, err
	}
	if err := worker.RegisterUpdate(&regA, flow, updAsMap, func(ctx workflow.Context, v mapValue) (int64, error) {
		applied.Add(1)
		return 0, nil
	}); err != nil {
		return rep, err
	}
	a, err := register(ctx, &regA, queue, queue+"-a")
	if err != nil {
		return rep, err
	}
	if err := faultTwice(ctx, rep, a, wid, h.RunID, func([]event) []string { return prefix }); err != nil {
		return rep, err
	}
	_ = a.Deregister(ctx)
	regB2, err := compatibleRegistry()
	if err != nil {
		return rep, err
	}
	b2, err := register(ctx, regB2, queue, queue+"-b2")
	if err != nil {
		return rep, err
	}
	defer b2.Deregister(context.Background())
	if rep.FinalStatus, err = completeWith(ctx, b2, wid, h.RunID); err != nil {
		return rep, err
	}
	final, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	if !reflect.DeepEqual(prefixThrough(final, committed), prefix) {
		rep.PrefixPreserved = false
	}
	replayOffline(ctx, rep, regB2, wid, h.RunID)
	rep.SettledWork["update_accepted_events"] = count(final, "UpdateAccepted")
	rep.SettledWork["update_completed_events"] = count(final, "UpdateCompleted")
	rep.SettledWork["handler_calls_including_replay"] = int(applied.Load())
	rep.Notes = append(rep.Notes, fmt.Sprintf("history committed through %d before the faults", committed))
	finish(rep, final, "UpdateAccepted", accepted, anyCodec)
	if count(final, "UpdateAccepted") != 1 || count(final, "UpdateCompleted") != 1 {
		rep.Pass = false
	}
	return rep, nil
}

// --- child_result ------------------------------------------------------------

func childResult(ctx context.Context) (*report, error) {
	name := "child_result"
	queue := prefix + "-child-result"
	wid := queue
	rep := &report{Case: name, WorkflowID: wid, SettledWork: map[string]int{}}
	parent := dw.Workflow[input, map[string]string]("dr.child.parent")
	leaf := dw.Workflow[input, map[string]string]("dr.child.leaf")
	leafAsLong := dw.Workflow[input, int64]("dr.child.leaf")
	var leafRuns atomic.Int32
	leafBody := func(ctx workflow.Context, in input) (map[string]string, error) {
		leafRuns.Add(1)
		return goldenMap, nil
	}
	compatible := func(ctx workflow.Context, in input) (map[string]string, error) {
		out, err := workflow.CallChildWorkflow(ctx, leaf, in)
		if err != nil {
			return nil, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nil, err
		}
		return out, nil
	}
	incompatible := func(ctx workflow.Context, in input) (map[string]string, error) {
		if _, err := workflow.CallChildWorkflow(ctx, leafAsLong, in); err != nil {
			return nil, err
		}
		if err := workflow.Sleep(ctx, time.Second); err != nil {
			return nil, err
		}
		return nil, nil
	}
	var regA worker.Registry
	if err := worker.RegisterWorkflow(&regA, parent, incompatible); err != nil {
		return rep, err
	}
	if err := worker.RegisterWorkflow(&regA, leaf, leafBody); err != nil {
		return rep, err
	}
	a, err := register(ctx, &regA, queue, queue+"-a")
	if err != nil {
		return rep, err
	}
	c, err := sdk()
	if err != nil {
		return rep, err
	}
	h, err := client.Start(ctx, c, parent, client.StartOptions{WorkflowID: wid, TaskQueue: queue}, input{Name: name})
	if err != nil {
		return rep, err
	}
	rep.RunID = h.RunID
	var completed int
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		events, _ := history(ctx, wid, h.RunID)
		if seq := sequenceOf(events, "ChildRunCompleted", 1); seq != 0 {
			completed = seq
			break
		}
		_, _ = a.RunOneWorkflow(ctx)
	}
	if completed == 0 {
		return rep, errors.New("child did not complete")
	}
	events, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	prefix := prefixThrough(events, completed)
	if err := faultTwice(ctx, rep, a, wid, h.RunID, func([]event) []string { return prefix }); err != nil {
		return rep, err
	}
	_ = a.Deregister(ctx)
	var regB worker.Registry
	if err := worker.RegisterWorkflow(&regB, parent, compatible); err != nil {
		return rep, err
	}
	if err := worker.RegisterWorkflow(&regB, leaf, leafBody); err != nil {
		return rep, err
	}
	b, err := register(ctx, &regB, queue, queue+"-b")
	if err != nil {
		return rep, err
	}
	defer b.Deregister(context.Background())
	if rep.FinalStatus, err = completeWith(ctx, b, wid, h.RunID); err != nil {
		return rep, err
	}
	final, err := history(ctx, wid, h.RunID)
	if err != nil {
		return rep, err
	}
	if !reflect.DeepEqual(prefixThrough(final, completed), prefix) {
		rep.PrefixPreserved = false
	}
	replayOffline(ctx, rep, &regB, wid, h.RunID)
	rep.SettledWork["child_scheduled_events"] = count(final, "ChildWorkflowScheduled")
	rep.SettledWork["child_started_events"] = count(final, "ChildRunStarted")
	rep.SettledWork["leaf_executions"] = int(leafRuns.Load())
	result, err := h.Result(ctx)
	if err == nil {
		rep.Result = result
	}
	finish(rep, final, "ChildRunCompleted", completed, anyCodec)
	if count(final, "ChildWorkflowScheduled") != 1 || count(final, "ChildRunStarted") != 1 || !reflect.DeepEqual(result, goldenMap) {
		rep.Pass = false
	}
	return rep, nil
}
