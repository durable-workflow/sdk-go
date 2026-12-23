package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	dw "go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/avro"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/workflow"
)

// sessionServer is a fake Native worker plane for session activities.
type sessionServer struct {
	t         *testing.T
	advertise bool
	echo      bool
	view      map[string]any
	// refuse answers session heartbeats with this HTTP status.
	refuse int

	mu         sync.Mutex
	register   map[string]any
	requests   []string
	heartbeats []map[string]any
	slots      []map[string]any
	polled     bool
}

func newSessionServer(t *testing.T) *sessionServer {
	return &sessionServer{t: t, advertise: true, echo: true, view: map[string]any{
		"session_id": "documents:1", "status": "active", "lease_owner": "owner", "lease_seconds": 2,
		"lease_expires_at": time.Now().Add(2 * time.Second).UTC().Format(time.RFC3339Nano),
		"ttl_expires_at":   time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
		"requirements":     []string{"fs:documents"},
	}}
}

func (server *sessionServer) log() []string {
	server.mu.Lock()
	defer server.mu.Unlock()
	return slices.Clone(server.requests)
}

func (server *sessionServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	server.mu.Lock()
	server.requests = append(server.requests, r.Method+" "+r.URL.Path)
	server.mu.Unlock()
	session := func(outcome string, status string) {
		_ = json.NewEncoder(w).Encode(map[string]any{"admitted": true, "outcome": outcome, "session": map[string]any{
			"session_id": "documents:1", "status": status, "lease_owner": "owner",
		}})
	}
	switch {
	case r.URL.Path == "/api/cluster/info":
		capabilities := map[string]any{"worker_deregistration_fencing": map[string]bool{"supported": true}}
		if server.advertise {
			capabilities["worker_sessions"] = map[string]any{"supported": true, "contract_version": "1.0"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{"version": protocolVersion, "server_capabilities": capabilities}})
	case r.URL.Path == "/api/worker/register":
		server.mu.Lock()
		server.register = body
		server.mu.Unlock()
		receipt := map[string]any{
			"registered": true, "worker_id": "owner", "task_queue": "queue", "namespace": "default", "runtime": "go",
			"registration_token": fixtureFence, "protocol_version": protocolVersion,
		}
		if server.echo {
			receipt["capabilities"] = body["capabilities"]
		}
		_ = json.NewEncoder(w).Encode(receipt)
	case r.URL.Path == "/api/worker/registrations/owner/deregister":
		_, _ = io.WriteString(w, `{"outcome":"deregistered","worker_id":"owner","registration_token":"`+fixtureFence+`","recovered_workflow_task_count":0}`)
	case r.URL.Path == "/api/worker/activity-tasks/poll":
		server.mu.Lock()
		polled := server.polled
		server.polled = true
		server.mu.Unlock()
		if polled {
			_, _ = io.WriteString(w, `{"task":null}`)
			return
		}
		argument, _ := avro.EncodeBlob(avro.Array(avro.Map(map[string]avro.Value{"Value": avro.String("sent")})))
		_ = json.NewEncoder(w).Encode(map[string]any{"task": map[string]any{
			"task_id": "task-1", "activity_attempt_id": "attempt-1", "lease_owner": "owner",
			"lease_expires_at": time.Now().Add(time.Minute), "activity_type": "example.echo", "payload_codec": "avro",
			"arguments": avroEnvelope{Codec: "avro", Blob: argument}, "worker_session": server.view,
		}})
	case r.URL.Path == "/api/worker/activity-tasks/task-1/complete":
		_, _ = io.WriteString(w, `{"task_id":"task-1","activity_attempt_id":"attempt-1","recorded":true,"outcome":"completed"}`)
	case r.URL.Path == "/api/worker/sessions/documents:1/heartbeat" && r.Method == http.MethodPost:
		server.mu.Lock()
		server.heartbeats = append(server.heartbeats, body)
		refuse := server.refuse
		server.mu.Unlock()
		if refuse != 0 {
			w.WriteHeader(refuse)
			_, _ = io.WriteString(w, `{"admitted":false,"reason":"session_not_active"}`)
			return
		}
		session("heartbeat_recorded", "active")
	case r.URL.Path == "/api/worker/sessions/documents:1" && r.Method == http.MethodDelete:
		if body["worker_id"] != "owner" || body["registration_token"] != fixtureFence {
			server.t.Errorf("session close request = %v", body)
		}
		session("closed", "closed")
	case r.URL.Path == "/api/worker/heartbeat":
		server.mu.Lock()
		server.slots = append(server.slots, body)
		server.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"worker_id": "owner", "acknowledged": true})
	default:
		server.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func sessionWorkerRegistry(t *testing.T, callback func(context.Context, input) (string, error)) *Registry {
	t.Helper()
	var registry Registry
	if err := RegisterActivity(&registry, dw.Activity[input, string]("example.echo"), callback); err != nil {
		t.Fatal(err)
	}
	return &registry
}

func registerSessionWorker(t *testing.T, server *sessionServer, callback func(context.Context, input) (string, error), config Config) (*Registration, error) {
	t.Helper()
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	config.Endpoint, config.TaskQueue, config.WorkerID = httpServer.URL, "queue", "owner"
	return Register(t.Context(), sessionWorkerRegistry(t, callback), config)
}

func echoActivity(_ context.Context, in input) (string, error) { return in.Value, nil }

func TestWorkerSessionRegistrationNeedsTheServerAndItsReply(t *testing.T) {
	server := newSessionServer(t)
	registration, err := registerSessionWorker(t, server, echoActivity, Config{
		WorkerSessions: true, MaxConcurrentWorkerSessions: 3, SessionCapabilities: []string{"fs:documents", "gpu:l4", "fs:documents"},
	})
	if err != nil || registration.sessions == nil || registration.sessions.limit != 3 {
		t.Fatalf("registration = %+v, %v", registration, err)
	}
	var offer struct {
		Capabilities []string                         `json:"capabilities"`
		Manifest     map[string]capabilityDeclaration `json:"capability_manifest"`
		Limit        int                              `json:"max_concurrent_worker_sessions"`
	}
	frame, _ := json.Marshal(server.register)
	if err := json.Unmarshal(frame, &offer); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(offer.Capabilities, "worker_sessions") || !slices.Contains(offer.Capabilities, "gpu:l4") ||
		strings.Count(strings.Join(offer.Capabilities, ","), "fs:documents") != 1 ||
		!offer.Manifest["worker_sessions"].Supported || offer.Limit != 3 {
		t.Fatalf("session registration offer = %+v", offer)
	}

	// Without the opt-in nothing is declared.
	plain := newSessionServer(t)
	registration, err = registerSessionWorker(t, plain, echoActivity, Config{SessionCapabilities: []string{"gpu:l4"}})
	if err != nil || registration.sessions != nil {
		t.Fatalf("registration without sessions = %v", err)
	}
	frame, _ = json.Marshal(plain.register)
	offer.Capabilities, offer.Manifest, offer.Limit = nil, nil, 0
	if err := json.Unmarshal(frame, &offer); err != nil || slices.Contains(offer.Capabilities, "worker_sessions") ||
		slices.Contains(offer.Capabilities, "gpu:l4") || offer.Manifest["worker_sessions"].Supported || offer.Limit != 0 {
		t.Fatalf("registration without sessions offered %+v", offer)
	}

	unsupported := newSessionServer(t)
	unsupported.advertise = false
	_, err = registerSessionWorker(t, unsupported, echoActivity, Config{WorkerSessions: true})
	expectTransportCode(t, err, "worker_sessions_unavailable", 0)
	if unsupported.register != nil {
		t.Fatal("an unsupported session opt-in registered")
	}

	unconfirmed := newSessionServer(t)
	unconfirmed.echo = false
	_, err = registerSessionWorker(t, unconfirmed, echoActivity, Config{WorkerSessions: true})
	expectTransportCode(t, err, "worker_sessions_registration_mismatch", 0)
	if log := unconfirmed.log(); log[len(log)-1] != "POST /api/worker/registrations/owner/deregister" {
		t.Fatalf("an unconfirmed session registration was kept: %v", log)
	}
}

func TestWorkerSessionConfigIsCheckedBeforeContactingTheServer(t *testing.T) {
	for name, config := range map[string]Config{
		"negative limit":       {WorkerSessions: true, MaxConcurrentWorkerSessions: -1},
		"empty capability":     {WorkerSessions: true, SessionCapabilities: []string{""}},
		"padded capability":    {WorkerSessions: true, SessionCapabilities: []string{" gpu"}},
		"protocol capability":  {WorkerSessions: true, SessionCapabilities: []string{"local_activities"}},
		"protocol prefix":      {WorkerSessions: true, SessionCapabilities: []string{"avro_json_activity_arguments_v3"}},
		"overlong capability":  {WorkerSessions: true, SessionCapabilities: []string{strings.Repeat("x", 256)}},
		"session capabilities": {WorkerSessions: true, SessionCapabilities: []string{"worker_sessions"}},
	} {
		t.Run(name, func(t *testing.T) {
			server := newSessionServer(t)
			if _, err := registerSessionWorker(t, server, echoActivity, config); err == nil || len(server.log()) != 0 {
				t.Fatalf("invalid session config = %v after %v", err, server.log())
			}
		})
	}
}

// An activity in a session sees its ID and can ask for the session to be
// closed, which happens once the callback returns and before the report.
func TestSessionActivityClosesItsSessionBeforeTheReport(t *testing.T) {
	server := newSessionServer(t)
	registration, err := registerSessionWorker(t, server, func(ctx context.Context, in input) (string, error) {
		info, _ := ActivityInfoFromContext(ctx)
		if info.WorkerSessionID != "documents:1" {
			t.Errorf("activity session = %q", info.WorkerSessionID)
		}
		if err := CloseWorkerSession(ctx); err != nil {
			t.Error(err)
		}
		return in.Value, nil
	}, Config{WorkerSessions: true, SessionCapabilities: []string{"fs:documents"}})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity: worked=%v err=%v", worked, err)
	}
	log := server.log()
	closed := slices.Index(log, "DELETE /api/worker/sessions/documents:1")
	completed := slices.Index(log, "POST /api/worker/activity-tasks/task-1/complete")
	if closed < 0 || completed < closed {
		t.Fatalf("requests = %v, want the close before the report", log)
	}
	if registration.sessions.available() != 10 {
		t.Fatalf("a closed session still takes a slot: %d", registration.sessions.available())
	}
	if err := registration.Deregister(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Count(strings.Join(server.log(), "\n"), "DELETE") != 1 {
		t.Fatalf("a closed session was closed again: %v", server.log())
	}
}

// A held session is renewed at half its lease while the worker runs, its
// slot is reported, and the worker closes it as it stops.
func TestHeldSessionIsRenewedReportedAndClosedAtShutdown(t *testing.T) {
	server := newSessionServer(t)
	registration, err := registerSessionWorker(t, server, echoActivity, Config{WorkerSessions: true, MaxConcurrentWorkerSessions: 2})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity: worked=%v err=%v", worked, err)
	}
	if slots := registration.availableTaskSlots(); slots.SessionAvailable == nil || *slots.SessionAvailable != 1 {
		t.Fatalf("held session slots = %+v", slots)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		registration.runWorkerSessionRenewals(ctx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		server.mu.Lock()
		renewed := len(server.heartbeats)
		server.mu.Unlock()
		if renewed >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	<-done
	server.mu.Lock()
	heartbeats := slices.Clone(server.heartbeats)
	server.mu.Unlock()
	if len(heartbeats) < 2 {
		t.Fatalf("session renewals = %v", heartbeats)
	}
	for _, heartbeat := range heartbeats {
		if heartbeat["worker_id"] != "owner" || heartbeat["lease_seconds"] != float64(2) || heartbeat["registration_token"] != fixtureFence {
			t.Fatalf("session renewal = %v", heartbeat)
		}
	}
	if err := registration.Deregister(t.Context()); err != nil {
		t.Fatal(err)
	}
	log := server.log()
	closed := slices.Index(log, "DELETE /api/worker/sessions/documents:1")
	if closed < 0 || log[len(log)-1] != "POST /api/worker/registrations/owner/deregister" || closed > len(log)-2 {
		t.Fatalf("shutdown requests = %v, want the close before deregistration", log)
	}
}

// A refused renewal means another worker holds the session, or it ended.
// The worker stops renewing it and frees its slot.
func TestRefusedSessionRenewalReleasesTheSession(t *testing.T) {
	server := newSessionServer(t)
	server.refuse = http.StatusConflict
	registration, err := registerSessionWorker(t, server, echoActivity, Config{WorkerSessions: true, MaxConcurrentWorkerSessions: 2})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity: worked=%v err=%v", worked, err)
	}
	held := registration.sessions.all()
	if len(held) != 1 {
		t.Fatalf("held sessions = %v", held)
	}
	err = registration.renewWorkerSession(t.Context(), held[0])
	var refused *transport.Error
	if !errors.As(err, &refused) || refused.Code != "session_not_active" || registration.sessions.available() != 2 {
		t.Fatalf("refused renewal = %v, %d slots", err, registration.sessions.available())
	}
	if !errors.Is(CloseWorkerSession(context.WithValue(t.Context(), workerSessionKey{},
		activityWorkerSession{sessions: registration.sessions, held: held[0]})), ErrNoWorkerSession) {
		t.Fatal("a lost session accepted a close request")
	}
	if err := registration.Deregister(t.Context()); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(server.log(), "DELETE /api/worker/sessions/documents:1") {
		t.Fatal("the worker closed a session it no longer holds")
	}
}

// Without the opt-in the worker runs a session activity it is given but
// does not hold the session, and an activity outside a session can't close
// one.
func TestSessionActivityWithoutTheOptIn(t *testing.T) {
	server := newSessionServer(t)
	registration, err := registerSessionWorker(t, server, func(ctx context.Context, in input) (string, error) {
		if !errors.Is(CloseWorkerSession(ctx), ErrNoWorkerSession) {
			t.Error("a worker without sessions accepted a close request")
		}
		return in.Value, nil
	}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if worked, err := registration.RunOneActivity(t.Context()); !worked || err != nil {
		t.Fatalf("activity: worked=%v err=%v", worked, err)
	}
	if slots := registration.availableTaskSlots(); slots.SessionAvailable != nil {
		t.Fatalf("a worker without sessions reported session slots: %+v", slots)
	}
	if !errors.Is(CloseWorkerSession(t.Context()), ErrNoWorkerSession) {
		t.Fatal("a plain context accepted a close request")
	}
}

// Another worker's session, or a view that is not active, is not held.
func TestSessionViewsTheWorkerDoesNotHold(t *testing.T) {
	sessions := newWorkerSessions(1)
	for _, view := range []*claimedWorkerSession{
		nil, {}, {ID: "s", Status: "expired", LeaseOwner: "owner"}, {ID: "s", Status: "active", LeaseOwner: "other"},
	} {
		if held := sessions.begin(view, "owner"); held != nil {
			t.Fatalf("held %+v", view)
		}
	}
	held := sessions.begin(&claimedWorkerSession{ID: "s", Status: "active", LeaseOwner: "owner", TTLExpires: "not a time"}, "owner")
	if held == nil || held.lease != 120*time.Second || !held.ttl.IsZero() || sessions.available() != 0 {
		t.Fatalf("default lease and unknown TTL: %+v", held)
	}
	// A session past its TTL is no longer renewed.
	held.ttl = time.Now().Add(-time.Second)
	if due := sessions.due(time.Now().Add(time.Hour)); len(due) != 0 || sessions.available() != 1 {
		t.Fatalf("expired session is still held: %v", due)
	}
}

func TestSessionLossStopsTheActivityAsWorkerLost(t *testing.T) {
	for _, reason := range []string{"worker_session_unavailable", "session_not_active", "session_owner_mismatch", "session_not_found"} {
		cause := activityStopCause(reason)
		if !errors.Is(cause, ErrActivityWorkerLost) || !errors.Is(cause, ErrWorkerSessionLost) || !strings.Contains(cause.Error(), reason) {
			t.Fatalf("%s stop cause = %v", reason, cause)
		}
	}
	if errors.Is(activityStopCause("lease_expired"), ErrWorkerSessionLost) {
		t.Fatal("an ordinary lease loss reported a session loss")
	}
}

// The workflow-side session API on the wire and at the completion boundary.
func TestSessionActivityCommandAndNegotiation(t *testing.T) {
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	unit, err := avro.Marshal(dw.Unit{})
	if err != nil {
		t.Fatal(err)
	}
	ref := dw.Activity[dw.Unit, string]("render")
	handler := bindHandler(RegistrationSite{}, func(ctx workflow.Context, in dw.Unit) (string, error) {
		return workflow.CallActivityWithOptions(ctx, ref, in, workflow.ActivityOptions{
			TaskQueue: "gpu", WorkerSession: &workflow.WorkerSessionOptions{
				ID: " render:1 ", TaskQueue: "gpu", Requirements: []string{"gpu:l4", "codec:av1", "gpu:l4"},
				LeaseDuration: 30 * time.Second, MaxConcurrentActivities: 2, NoReacquire: true,
			},
		})
	})
	got, abandoned := replayWorkflow(t.Context(), []historyEvent{{Sequence: 1, Kind: "StartAccepted"}, {Sequence: 2, Kind: "WorkflowStarted"}}, now, unit, handler, nil)
	if abandoned || got.err != nil || got.command == nil {
		t.Fatalf("replay = %+v", got)
	}
	frame, err := json.Marshal(got.command)
	if err != nil {
		t.Fatal(err)
	}
	var command struct {
		Queue   string          `json:"queue"`
		Session json.RawMessage `json:"worker_session"`
	}
	if err := json.Unmarshal(frame, &command); err != nil {
		t.Fatal(err)
	}
	want := `{"session_id":"render:1","queue":"gpu","requirements":["codec:av1","gpu:l4"],"lease_seconds":30,"ttl_seconds":1800,` +
		`"max_concurrent_activities":2,"create_if_missing":true,"allow_reacquire_after_failure":false}`
	if command.Queue != "gpu" || string(command.Session) != want {
		t.Fatalf("session command = %s", frame)
	}

	// Native refuses a session command from a worker that did not declare
	// sessions, so the worker fails the task instead of sending it.
	var plain Registration
	if err := plain.prepareWorkflowCommands([]workflowCommand{*got.command}); !errors.Is(err, errWorkerSessionsNotNegotiated) {
		t.Fatalf("session command without negotiation = %v", err)
	}
	negotiated := Registration{sessions: newWorkerSessions(1)}
	if err := negotiated.prepareWorkflowCommands([]workflowCommand{*got.command}); err != nil {
		t.Fatal(err)
	}
	if err := plain.prepareWorkflowCommands([]workflowCommand{{Type: "schedule_activity"}}); err != nil {
		t.Fatal(err)
	}
}

func TestInProcessRunRunsSessionActivities(t *testing.T) {
	var registry Registry
	flow := dw.Workflow[dw.Unit, string]("session.flow")
	ref := dw.Activity[dw.Unit, string]("session.render")
	if err := RegisterWorkflow(&registry, flow, func(ctx workflow.Context, in dw.Unit) (string, error) {
		return workflow.CallActivityWithOptions(ctx, ref, in, workflow.ActivityOptions{WorkerSession: &workflow.WorkerSessionOptions{ID: "s"}})
	}); err != nil {
		t.Fatal(err)
	}
	if err := RegisterActivity(&registry, ref, func(context.Context, dw.Unit) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
	run, err := RunWorkflowInProcess(t.Context(), &registry, flow, dw.Unit{}, time.Unix(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := ReplayExport(t.Context(), &registry, run.History); err != nil {
		t.Fatal(err)
	}
}
