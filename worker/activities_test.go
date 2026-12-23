package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/metrics"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
)

func TestActivityCompletionRetriesItsReportWithoutRepeatingTheCallback(t *testing.T) {
	t.Parallel()

	type receiptRequest struct {
		AttemptID  string       `json:"activity_attempt_id"`
		LeaseOwner string       `json:"lease_owner"`
		Result     avroEnvelope `json:"result"`
	}
	var reports atomic.Int32
	reportTimes := make(chan time.Time, 2)
	expiry := time.Now().Add(time.Minute).Round(time.Second)
	argument, err := avro.EncodeBlob(avro.Array(avro.Map(map[string]avro.Value{"Value": avro.String("sent")})))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			if r.Header.Get(protocolHeader) != protocolVersion {
				t.Error("poll did not use worker protocol 1.20")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": expiry, "activity_type": "example.echo", "payload_codec": "avro",
				"ready_age_ms": 1234, "deadlines": map[string]time.Time{"start_to_close": expiry},
				"arguments": avroEnvelope{Codec: "avro", Blob: argument},
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			reportTimes <- time.Now()
			var outcome receiptRequest
			if err := json.NewDecoder(r.Body).Decode(&outcome); err != nil {
				t.Errorf("invalid completion request: %v", err)
			}
			value, err := avro.DecodeBlob(outcome.Result.Blob)
			if outcome.AttemptID != "attempt-1" || outcome.LeaseOwner != "owner" ||
				outcome.Result.Codec != "avro" || err != nil || !value.Equal(avro.String("received sent")) {
				t.Error("wrong committed completion payload")
			}
			if reports.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"reason":"backend_unavailable","retry_after_seconds":1}`)
				return
			}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	callbacks := 0
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, in input) (string, error) {
		callbacks++
		if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(expiry) {
			t.Errorf("callback deadline = %s, want %s", deadline, expiry)
		}
		cancel()
		return "received " + in.Value, nil
	})
	registration := activityTestRegistration(t, server, handler)
	recorder := &metricRecorder{}
	registration.metrics = recorder
	worked, err := registration.RunOneActivity(ctx)
	if !worked || err != nil || callbacks != 1 || reports.Load() != 2 {
		t.Fatalf("worked=%v err=%v callbacks=%d reports=%d", worked, err, callbacks, reports.Load())
	}
	first, second := <-reportTimes, <-reportTimes
	if second.Sub(first) < time.Second {
		t.Fatalf("activity report retried after %s, want at least one second", second.Sub(first))
	}
	assertTaskMetric(t, recorder, "activity", "completed")
	ages := 0
	for _, observation := range recorder.samples {
		if observation.name == metrics.WorkerTaskScheduleToStartSeconds {
			ages++
			if observation.value != 1.234 || len(observation.tags) != 2 ||
				!slices.Contains(observation.tags, metrics.Tag{Key: "task_kind", Value: "activity"}) {
				t.Errorf("wrong activity schedule-to-start observation: %+v", observation)
			}
		}
	}
	if ages != 1 {
		t.Fatalf("expected one ready-age sample after a retried activity report, got %d", ages)
	}
}

func TestActivityReportRetryDoesNotOutliveTheLease(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if waitForReportRetry(ctx, 0, &transport.Error{RetryAfterSeconds: 6}) {
		t.Fatal("retried after the lease would have expired")
	}
}

func TestProtectedActivityCompletionReusesItsSealedReport(t *testing.T) {
	t.Parallel()

	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	reports := make(chan []byte, 2)
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo", "payload_codec": "avro",
				"arguments": avroEnvelope{Codec: "avro", Blob: argument},
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			body, err := io.ReadAll(request.Body)
			if err != nil {
				t.Error(err)
			}
			switch count.Add(1) {
			case 1:
				reports <- body
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"reason":"backend_unavailable"}`)
			case 2:
				reports <- body
				_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
			default:
				t.Error("unexpected third activity completion")
			}
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	protector := &commandPayloadProtector{}
	r := activityTestRegistration(t, server, bindHandler(RegistrationSite{},
		func(context.Context, input) (string, error) { return "private result", nil }))
	r.namespace = "Registered.Namespace"
	r.payloadCodec = payload.Codec{Protector: protector, AllowPlainRead: true}
	if worked, err := r.RunOneActivity(t.Context()); !worked || err != nil || count.Load() != 2 {
		t.Fatalf("worked=%v reports=%d err=%v", worked, count.Load(), err)
	}
	want := payload.Context{Namespace: r.namespace, Boundary: payload.ActivityResult}
	if !slices.Equal(protector.contexts, []payload.Context{want}) {
		t.Fatalf("seal contexts = %v, want only %v", protector.contexts, want)
	}
	first, second := <-reports, <-reports
	var receipt struct {
		AttemptID  string       `json:"activity_attempt_id"`
		LeaseOwner string       `json:"lease_owner"`
		Result     avroEnvelope `json:"result"`
	}
	if err := json.Unmarshal(first, &receipt); err != nil || receipt.AttemptID != "attempt-1" || receipt.LeaseOwner != "owner" {
		t.Fatalf("invalid fenced report: %v", err)
	}
	frame, err := base64.StdEncoding.DecodeString(receipt.Result.Blob)
	if err != nil || receipt.Result.Codec != "avro" || !avro.IsProtectedValue(frame) || !bytes.Equal(first, second) {
		t.Fatal("retry did not reuse the exact protected wire body")
	}
}

func TestProtectedActivityOffloadKeepsTheClaimAndSealedBytes(t *testing.T) {
	t.Parallel()
	const refID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	const discovery = `{"name":"fixture","exists":true,"external_payload_storage":{
		"schema":"durable-workflow.v2.runtime-external-payload-reference.v1","version":1,"configured":true,"enabled":true,
		"threshold_bytes":0,"status":"available","transport":{
			"schema":"durable-workflow.v2.runtime-external-payload-transport.v1","version":1,
			"reference_schema":"durable-workflow.v2.runtime-external-payload-reference.v1",
			"upload":{"method":"POST","path":"/api/external-payloads/v1","content_type":"application/octet-stream",
				"completion_context":{"schema":"durable-workflow.v2.payload-completion-context.v1",
				"header":"X-Durable-Workflow-Payload-Completion","use":"retry_draining_refusal_for_current_worker_completion_only",
				"max_bytes_per_lease":4096,"max_slots_per_lease":1}},
			"limits":{"max_payload_bytes":4096,"request_timeout_seconds":2}}}}`
	argument := encodeHistoryValue(t, []any{input{Value: "activity input"}})
	for _, tc := range []struct {
		name        string
		state       string
		uploads     int
		reports     int
		limited     bool
		wrongTenant bool
	}{
		{name: "ordinary upload", uploads: 1, reports: 2},
		{name: "draining retains original bytes", state: "draining", uploads: 2, reports: 2},
		{name: "fenced refuses", state: "fenced", uploads: 1},
		{name: "draining allowance exceeded", state: "draining", limited: true, uploads: 1},
		{name: "other namespace refuses", wrongTenant: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callbacks := 0
			var uploads, reports atomic.Int32
			var mu sync.Mutex
			blob := ""
			var report []byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch req.URL.Path {
				case "/api/worker/activity-tasks/poll":
					namespace := "fixture"
					if tc.wrongTenant {
						namespace = "other"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
						"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner", "namespace": namespace,
						"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo", "payload_codec": "avro",
						"arguments": avroEnvelope{Codec: "avro", Blob: argument},
					}})
				case "/api/external-payloads/v1":
					count := uploads.Add(1)
					body, err := io.ReadAll(req.Body)
					if err != nil {
						t.Error(err)
					}
					digest := fmt.Sprintf("%x", sha256.Sum256(body))
					if req.Header.Get("X-Durable-Workflow-Payload-SHA256") != digest ||
						req.Header.Get("X-Durable-Workflow-Payload-Size") != fmt.Sprint(len(body)) {
						t.Error("upload did not declare its exact bytes")
					}
					header := req.Header.Get("X-Durable-Workflow-Payload-Completion")
					if count == 1 {
						blob = string(body)
						frame, err := base64.StdEncoding.DecodeString(blob)
						if err != nil || !avro.IsProtectedValue(frame) || header != "" {
							t.Error("initial upload must contain one sealed result and use ordinary admission")
						}
						if tc.state != "" {
							w.WriteHeader(http.StatusServiceUnavailable)
							_, _ = fmt.Fprintf(w, `{"reason":"storage_pressure","storage_state":%q,"request_admitted":false}`, tc.state)
							return
						}
					} else {
						const expected = `{"schema":"durable-workflow.v2.payload-completion-context.v1","kind":"activity","task_id":"task-1","attempt":"attempt-1","lease_owner":"owner","operation":"complete","slot":["result"]}`
						if count != 2 || string(body) != blob || header != expected {
							t.Error("completion upload changed the frame or claim identity")
						}
					}
					var envelope struct {
						Reference json.RawMessage `json:"external_payload"`
					}
					if err := json.Unmarshal(externalPayloadTestEnvelope(refID, blob), &envelope); err != nil {
						t.Error(err)
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_, _ = fmt.Fprintf(w, `{"schema":"durable-workflow.v2.runtime-external-payload-upload.v1","transport_version":1,"reference":%s}`, envelope.Reference)
				case "/api/worker/activity-tasks/task-1/complete":
					body, err := io.ReadAll(req.Body)
					if err != nil {
						t.Error(err)
					}
					if reports.Add(1) == 1 {
						report = body
						want := fmt.Sprintf(`{"activity_attempt_id":"attempt-1","lease_owner":"owner","result":%s}`,
							externalPayloadTestEnvelope(refID, blob))
						var compact bytes.Buffer
						if err := json.Compact(&compact, []byte(want)); err != nil || !bytes.Equal(body, compact.Bytes()) {
							t.Error("completion did not use the exact uploaded reference")
						}
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, `{"reason":"backend_unavailable"}`)
						return
					}
					if !bytes.Equal(body, report) {
						t.Error("report retry changed the reference or claim identity")
					}
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
				case "/api/worker/activity-tasks/task-1/status":
					continueActivity(w, "task-1", "attempt-1")
				default:
					t.Errorf("unexpected request %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()

			protector := &commandPayloadProtector{}
			r := activityTestRegistration(t, server, bindHandler(RegistrationSite{},
				func(context.Context, input) (string, error) { callbacks++; return "private result", nil }))
			r.namespace = "fixture"
			r.payloadCodec = payload.Codec{Protector: protector, AllowPlainRead: true}
			if err := json.Unmarshal([]byte(discovery), &r.payloadStorage); err != nil {
				t.Fatal(err)
			}
			if tc.limited {
				r.payloadStorage.Storage.Transport.Upload.Completion.MaxBytesPerLease = 1
			}
			worked, err := r.RunOneActivity(t.Context())
			if !worked || (err == nil) != (tc.reports > 0) || callbacks != 1 || len(protector.contexts) != 1 ||
				int(uploads.Load()) != tc.uploads || int(reports.Load()) != tc.reports {
				t.Fatalf("worked=%v callbacks=%d seals=%d uploads=%d reports=%d err=%v",
					worked, callbacks, len(protector.contexts), uploads.Load(), reports.Load(), err)
			}
		})
	}
}

func TestProtectedActivityRefusesUnsupportedDetailsBeforeReporting(t *testing.T) {
	t.Parallel()

	unsupported := &avro.Error{Code: avro.CodePayloadEnvelopeUnsupported}
	r := Registration{payloadCodec: payload.Codec{Protector: &commandPayloadProtector{}}}
	failed := &durableworkflow.ApplicationError{Type: "class", Message: "failed", Details: map[string]string{"secret": "value"}}
	if err := r.failActivity(t.Context(), &activityClaim{}, failed, false); !errors.Is(err, unsupported) {
		t.Fatalf("activity failure details returned %v", err)
	}
	ctx := context.WithValue(t.Context(), activityHeartbeatKey{}, activityHeartbeats{protected: true})
	if err := RecordActivityHeartbeat(ctx, ActivityProgress{Details: json.RawMessage(`{"secret":"value"}`)}); !errors.Is(err, unsupported) {
		t.Fatalf("activity heartbeat details returned %v", err)
	}
}

func TestReferencedActivityInputIsVerifiedBeforeCallback(t *testing.T) {
	t.Parallel()

	const referenceID = "ep_01M6AMBC6WGHS4SECC1QCWFC39"
	blob := encodeHistoryValue(t, []any{input{Value: "activity input"}})
	arguments := externalPayloadTestEnvelope(referenceID, blob)
	var corrupt atomic.Bool
	var callbacks, completions atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": arguments,
			}})
		case "/api/external-payloads/v1/" + referenceID:
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("X-Durable-Workflow-Payload-Codec", "avro")
			w.Header().Set("X-Durable-Workflow-Payload-Size", fmt.Sprint(len(blob)))
			w.Header().Set("X-Durable-Workflow-Payload-SHA256", fmt.Sprintf("%x", sha256.Sum256([]byte(blob))))
			body := []byte(blob)
			if corrupt.Load() {
				body[0] ^= 1
			}
			_, _ = w.Write(body)
		case "/api/worker/activity-tasks/task-1/complete":
			completions.Add(1)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected request %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	r := activityTestRegistration(t, server, bindHandler(RegistrationSite{}, func(_ context.Context, value input) (string, error) {
		callbacks.Add(1)
		if value.Value != "activity input" {
			t.Errorf("callback received %q", value.Value)
		}
		return value.Value, nil
	}))
	if err := json.Unmarshal([]byte(referenceTransportFixture), &r.externalPayload); err != nil {
		t.Fatal(err)
	}
	corrupt.Store(true)
	var failure *payloadReferenceReadError
	if worked, err := r.RunOneActivity(t.Context()); !worked || !errors.As(err, &failure) ||
		callbacks.Load() != 0 || completions.Load() != 0 {
		t.Fatalf("invalid reference was processed: worked=%v, err=%v", worked, err)
	}
	corrupt.Store(false)
	if worked, err := r.RunOneActivity(t.Context()); !worked || err != nil || callbacks.Load() != 1 || completions.Load() != 1 {
		t.Fatalf("verified reference did not complete: worked=%v, err=%v", worked, err)
	}
}

func TestActivityFailureUsesTheTypedPortableReport(t *testing.T) {
	t.Parallel()

	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	reported := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/fail":
			var report struct {
				AttemptID  string `json:"activity_attempt_id"`
				LeaseOwner string `json:"lease_owner"`
				Failure    struct {
					Type         string `json:"type"`
					Message      string `json:"message"`
					NonRetryable bool   `json:"non_retryable"`
				} `json:"failure"`
			}
			err := json.NewDecoder(r.Body).Decode(&report)
			got := []string{report.AttemptID, report.LeaseOwner, report.Failure.Type, report.Failure.Message}
			if err != nil || !report.Failure.NonRetryable ||
				!slices.Equal(got, []string{"attempt-1", "owner", "ledger.period_closed", "closed"}) {
				t.Errorf("unexpected application failure report: %v, %v", got, err)
			}
			reported <- struct{}{}
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	handler := bindHandler(RegistrationSite{}, func(context.Context, input) (string, error) {
		return "", &durableworkflow.ApplicationError{Type: "ledger.period_closed", Message: "closed", NonRetryable: true}
	})
	registration := activityTestRegistration(t, server, handler)
	recorder := &metricRecorder{}
	registration.metrics = recorder
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if worked, err := registration.RunOneActivity(ctx); !worked || err != nil || len(reported) != 1 {
		t.Fatalf("worked=%v err=%v reported=%d", worked, err, len(reported))
	}
	assertTaskMetric(t, recorder, "activity", "failed")
}

func TestDeregisterWaitsForTheActivityReport(t *testing.T) {
	t.Parallel()

	argument, err := avro.EncodeBlob(avro.Array(avro.Map(nil)))
	if err != nil {
		t.Fatal(err)
	}
	var polls, reports, deregistrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/activity-tasks/poll":
			polls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
				"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
				"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
				"payload_codec": "avro", "arguments": argument,
			}})
		case "/api/worker/activity-tasks/task-1/complete":
			reports.Add(1)
			_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
		case "/api/worker/registrations/owner/deregister":
			deregistrations.Add(1)
			if reports.Load() != 1 {
				t.Error("deregistration reached the server before activity completion")
			}
			_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"owner","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
		case "/api/worker/activity-tasks/task-1/status":
			continueActivity(w, "task-1", "attempt-1")
		default:
			t.Errorf("unexpected worker request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	handler := bindHandler(RegistrationSite{}, func(ctx context.Context, _ input) (string, error) {
		close(entered)
		select {
		case <-release:
			return "finished", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	})
	registration := activityTestRegistration(t, server, handler)
	registration.token = fixtureFence
	type activityResult struct {
		worked bool
		err    error
	}
	result := make(chan activityResult, 1)
	go func() {
		worked, err := registration.RunOneActivity(ctx)
		result <- activityResult{worked: worked, err: err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("activity did not start")
	}
	waitContext, stopWaiting := context.WithTimeout(ctx, 25*time.Millisecond)
	err = registration.Deregister(waitContext)
	stopWaiting()
	if !errors.Is(err, context.DeadlineExceeded) || deregistrations.Load() != 0 {
		t.Fatalf("waiting for deregistration returned %v after %d requests", err, deregistrations.Load())
	}
	close(release)
	select {
	case done := <-result:
		if !done.worked || done.err != nil || reports.Load() != 1 {
			t.Fatalf("activity result = %+v, completion requests = %d", done, reports.Load())
		}
	case <-ctx.Done():
		t.Fatal("activity did not report completion")
	}
	if err := registration.Deregister(ctx); err != nil || deregistrations.Load() != 1 {
		t.Fatalf("deregistration returned %v after %d requests", err, deregistrations.Load())
	}
	if worked, err := registration.RunOneActivity(ctx); worked || err == nil || polls.Load() != 1 {
		t.Fatalf("activity after deregistration: worked=%v err=%v polls=%d", worked, err, polls.Load())
	}
}

func TestActivityFailuresKeepTheirSourceAndFence(t *testing.T) {
	t.Parallel()

	validInput := avro.Map(map[string]avro.Value{"Value": avro.String("sent")})
	for _, tc := range []struct {
		name         string
		changeClaim  func(map[string]any)
		argument     avro.Value
		handler      func(ctx context.Context, shutdown context.CancelFunc) (any, error)
		calls        int
		wantError    string
		wantType     string
		wantKind     string
		wantMessage  string
		nonRetryable bool
	}{
		{
			name: "worker shutdown releases the stopped callback",
			handler: func(ctx context.Context, shutdown context.CancelFunc) (any, error) {
				shutdown()
				return nil, ctx.Err()
			},
			calls: 1, wantType: "worker_lost",
		},
		{
			name: "classified outcome survives worker shutdown",
			handler: func(_ context.Context, shutdown context.CancelFunc) (any, error) {
				shutdown()
				return nil, &durableworkflow.ApplicationError{Type: "example.declined", Message: "declined", NonRetryable: true}
			},
			calls: 1, wantType: "example.declined", wantMessage: "declined", nonRetryable: true,
		},
		{
			name:        "lost lease makes no report",
			changeClaim: func(claim map[string]any) { claim["lease_expires_at"] = time.Now().Add(750 * time.Millisecond) },
			handler: func(ctx context.Context, _ context.CancelFunc) (any, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			calls: 1, wantError: "activity worker lost its claim",
		},
		{
			name:        "already expired claim makes no report",
			changeClaim: func(claim map[string]any) { claim["lease_expires_at"] = time.Now().Add(-time.Second) },
			wantError:   context.DeadlineExceeded.Error(),
		},
		{
			name:        "wrong lease owner",
			changeClaim: func(claim map[string]any) { claim["lease_owner"] = "different-worker" },
			wantError:   "invalid_activity_claim",
		},
		{
			name:        "missing attempt",
			changeClaim: func(claim map[string]any) { delete(claim, "activity_attempt_id") },
			wantError:   "invalid_activity_claim",
		},
		{
			name:        "unregistered activity",
			changeClaim: func(claim map[string]any) { claim["activity_type"] = "example.other" },
			wantType:    "ActivityNotRegistered", nonRetryable: true,
		},
		{
			name:     "incompatible input",
			argument: avro.Map(map[string]avro.Value{"Value": avro.Long(4)}),
			wantType: "ActivityCodecError", wantKind: "decode_failure", wantMessage: string(avro.CodeUnsupportedValueType), nonRetryable: true,
		},
		{
			name: "unencodable output",
			handler: func(context.Context, context.CancelFunc) (any, error) {
				return time.Second, nil
			},
			calls: 1, wantType: "ActivityCodecError", wantKind: "malformed_output", wantMessage: string(avro.CodeUnsupportedValueType), nonRetryable: true,
		},
		{
			name: "empty panic",
			handler: func(context.Context, context.CancelFunc) (any, error) {
				panic("")
			},
			calls: 1, wantType: "GoActivityPanic", wantMessage: "Go activity panicked",
		},
		{
			name: "invalid metadata retains a non-retryable wrapper",
			handler: func(context.Context, context.CancelFunc) (any, error) {
				return nil, &durableworkflow.ApplicationError{
					Type: "example.outer", Message: "stop", NonRetryable: true,
					Cause: &durableworkflow.ApplicationError{Message: "missing type"},
				}
			},
			calls: 1, wantType: "GoActivityFailure", wantMessage: "stop", nonRetryable: true,
		},
		{
			name: "unencodable details preserve retry eligibility",
			handler: func(context.Context, context.CancelFunc) (any, error) {
				return nil, &durableworkflow.ApplicationError{Type: "example.temporary", Message: "try again", Details: time.Second}
			},
			calls: 1, wantType: "GoActivityFailure", wantMessage: "try again",
		},
		{
			name: "callback error retains application semantics",
			handler: func(context.Context, context.CancelFunc) (any, error) {
				return nil, &avro.Error{Code: avro.CodeUnsupportedValueType, Message: "from callback"}
			},
			calls: 1, wantType: "GoActivityFailure", wantMessage: "from callback",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			argument := tc.argument
			if argument.Kind() == avro.KindNull {
				argument = validInput
			}
			wire, err := avro.EncodeBlob(avro.Array(argument))
			if err != nil {
				t.Fatal(err)
			}
			observed := make(chan failure.Application, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/worker/activity-tasks/poll":
					claim := map[string]any{
						"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
						"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo",
						"payload_codec": "avro", "arguments": wire,
					}
					if tc.changeClaim != nil {
						tc.changeClaim(claim)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"task": claim})
				case "/api/worker/activity-tasks/task-1/fail":
					var body struct {
						AttemptID string `json:"activity_attempt_id"`
						Owner     string `json:"lease_owner"`
						Failure   failure.Application
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.AttemptID != "attempt-1" || body.Owner != "owner" {
						t.Error("invalid activity failure fence")
					}
					observed <- body.Failure
					_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"failed"}`)
				case "/api/worker/activity-tasks/task-1/status":
					continueActivity(w, "task-1", "attempt-1")
				case "/api/worker/activity-tasks/task-1/renew-lease":
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{"reason":"stale_attempt"}`)
				default:
					t.Errorf("unexpected worker request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			ctx, shutdown := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdown()
			calls := 0
			handler := bindHandler(RegistrationSite{}, func(activity context.Context, _ input) (any, error) {
				calls++
				if tc.handler == nil {
					return nil, errors.New("the callback should not start")
				}
				return tc.handler(activity, shutdown)
			})
			worked, err := activityTestRegistration(t, server, handler).RunOneActivity(ctx)
			if !worked || calls != tc.calls {
				t.Fatalf("worked=%v calls=%d err=%v", worked, calls, err)
			}
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || len(observed) != 0 {
					t.Fatalf("expected %q with no report, got %v and %d reports", tc.wantError, err, len(observed))
				}
				return
			}
			if err != nil || len(observed) != 1 {
				t.Fatalf("activity report error=%v count=%d", err, len(observed))
			}
			report := <-observed
			if report.Type != tc.wantType || report.Kind != tc.wantKind || report.NonRetryable != tc.nonRetryable ||
				!strings.Contains(report.Message, tc.wantMessage) {
				t.Fatalf("unexpected report %+v", report)
			}
			if report.Type == "worker_lost" {
				assertWorkerLostDetails(t, report.Details)
			}
		})
	}
}

func assertWorkerLostDetails(t *testing.T, details *failure.Details) {
	t.Helper()
	if details == nil || details.Codec != "avro" {
		t.Fatal("worker_lost omitted its Avro details")
	}
	value, err := avro.DecodeBlob(details.Blob)
	if err != nil || !value.Equal(avro.Map(map[string]avro.Value{
		"reason": avro.String("worker_lost"), "cause": avro.String("worker_shutdown"),
	})) {
		t.Fatalf("unexpected worker_lost details %v", err)
	}
}

func activityTestRegistration(t *testing.T, server *httptest.Server, handler registeredHandler[context.Context]) *Registration {
	t.Helper()
	client, err := transport.New(transport.Config{Endpoint: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &Registration{
		http: client, workerID: "owner", taskQueue: "queue",
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1), activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1), querySlot: make(chan struct{}, 1),
		activities: map[string]registeredHandler[context.Context]{"example.echo": handler},
	}
}
