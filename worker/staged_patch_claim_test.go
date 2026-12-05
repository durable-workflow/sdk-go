package worker

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/workflow"
)

func TestRegisterNegotiatesStagedPatchIDs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ids         []string
		discovered  bool
		acknowledge bool
		want        bool
	}{
		{name: "explicit declarations", ids: []string{"checkout.total"}, discovered: true, acknowledge: true, want: true},
		{name: "empty declaration", ids: []string{}, discovered: true, acknowledge: true, want: true},
		{name: "no acknowledgement", ids: []string{"checkout.total"}, discovered: true},
		{name: "legacy server", ids: []string{"checkout.total"}},
		{name: "unsolicited acknowledgement", discovered: true, acknowledge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var registry Registry
			ref := durableworkflow.Workflow[durableworkflow.Unit, durableworkflow.Unit]("fixture.workflow")
			if err := RegisterWorkflow(&registry, ref, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
				return durableworkflow.Unit{}, nil
			}); err != nil {
				t.Fatal(err)
			}
			capability := capabilityDeclaration{Supported: true, MinimumProtocolVersion: workflowTurnsProtocol}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/cluster/info":
					capabilities := map[string]any{workflowTurnsCapability: capability, "worker_deregistration_fencing": map[string]bool{"supported": true}}
					if tc.discovered {
						capabilities[stagedPatchesCapability] = capability
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"worker_protocol": map[string]any{"version": workflowTurnsProtocol, "server_capabilities": capabilities}})
				case "/api/worker/register":
					var offer struct {
						Capabilities map[string]capabilityDeclaration `json:"capability_manifest"`
						IDs          *[]string                        `json:"supported_patch_ids"`
					}
					shouldOffer := tc.discovered && tc.ids != nil
					if err := json.NewDecoder(r.Body).Decode(&offer); err != nil ||
						offer.Capabilities[stagedPatchesCapability].Supported != shouldOffer ||
						(offer.IDs != nil) != shouldOffer {
						t.Errorf("incorrect staged patch registration offer %+v: %v", offer, err)
					}
					if offer.IDs != nil && !slices.Equal(*offer.IDs, tc.ids) {
						t.Errorf("offered patch IDs %v, want %v", *offer.IDs, tc.ids)
					}
					response := workerReceipt()
					response["protocol_version"] = workflowTurnsProtocol
					reply := map[string]any{workflowTurnsCapability: capability}
					if tc.acknowledge {
						reply[stagedPatchesCapability] = capability
					}
					response["server_capabilities"] = reply
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(response)
				default:
					t.Errorf("unexpected route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			reg, err := Register(t.Context(), &registry, RegistrationConfig{
				Endpoint: server.URL, WorkerID: "fixture-worker", TaskQueue: "queue", SupportedPatchIDs: tc.ids,
			})
			if err != nil || reg.stagedPatches != tc.want {
				t.Fatalf("staged patch negotiation = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRunOneWorkflowUsesTheFrozenPatchStateOfTheResumingTurn(t *testing.T) {
	for _, tc := range []struct {
		state   string
		version int
	}{
		{state: "unready"},
		{state: "inactive", version: -1},
		{state: "active", version: 1},
	} {
		t.Run(tc.state, func(t *testing.T) {
			claim := newWorkflowClaimFixture(t)
			claim.Events = append(claim.Events,
				timerEvent(3, "TimerScheduled", 1, "timer-1", 1, claim.Clock.Start),
				timerEvent(4, "TimerFired", 1, "timer-1", 1, claim.Clock.Start.Add(time.Second)))
			claim.LastSequence = 4
			end := 3
			claim.Turn = &workflowTaskTurn{Sequence: 2, HistoryStart: 4}
			claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, *claim.Turn}
			claim.Inputs = []workflowTaskTurnInput{}
			claim.PendingInput = &workflowTaskTurnInput{HistorySequence: 4, TurnSequence: 2}
			claim.PatchState = &stagedPatchClaim{TurnSequence: 2, States: map[string]string{"earlier": "active", "new": tc.state}}
			worker := newWorkflowTaskHTTPWorker(t, func(ctx workflow.Context, _ durableworkflow.Unit) (durableworkflow.Unit, error) {
				if workflow.Patched(ctx, "earlier") {
					return durableworkflow.Unit{}, errors.New("an active claim changed the earlier turn")
				}
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return durableworkflow.Unit{}, err
				}
				if workflow.Patched(ctx, "earlier") ||
					workflow.Patched(ctx, "new") != (tc.version == 1) {
					return durableworkflow.Unit{}, errors.New("the resuming turn used the wrong patch decision")
				}
				workflow.DeprecatePatch(ctx, "new")
				return durableworkflow.Unit{}, nil
			}, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/worker/workflow-tasks/poll":
					writeWorkflowClaimFixture(w, claim)
				case "/api/worker/workflow-tasks/task-1/complete":
					var body struct {
						workflowFence
						Commands []workflowCommand `json:"commands"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence {
						t.Errorf("incorrect completion fence %+v: %v", body.workflowFence, err)
					}
					expected := 1
					if tc.version != 0 {
						expected++
					}
					if len(body.Commands) != expected || body.Commands[len(body.Commands)-1].Type != "complete_workflow" {
						t.Errorf("unexpected workflow commands %+v", body.Commands)
					} else if tc.version != 0 {
						marker := body.Commands[0]
						if marker.Type != "record_version_marker" || marker.ChangeID != "new" ||
							marker.Version != tc.version || marker.MinSupported != -1 || marker.MaxSupported != 1 {
							t.Errorf("unexpected version marker %+v", marker)
						}
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
						"outcome": "completed", "recorded": true,
					})
				default:
					t.Errorf("unexpected route %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}, workflowTurnsProtocol)
			worker.stagedPatches = true
			worker.patchIDs = map[string]struct{}{"earlier": {}, "new": {}}
			if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil {
				t.Fatalf("workflow worked=%t: %v", worked, err)
			}
		})
	}
}

func TestStagedPatchClaimRefusesAnUnboundSnapshot(t *testing.T) {
	worker := &Registration{stagedPatches: true, patchIDs: map[string]struct{}{"declared": {}}}
	turn := workflowTaskTurn{Sequence: 2, HistoryStart: 4}
	for _, tc := range []struct {
		name  string
		state *stagedPatchClaim
	}{
		{name: "missing state"},
		{name: "different turn", state: &stagedPatchClaim{TurnSequence: 3, States: map[string]string{}}},
		{name: "missing decisions", state: &stagedPatchClaim{TurnSequence: 2}},
		{name: "unknown decision", state: &stagedPatchClaim{TurnSequence: 2, States: map[string]string{"declared": "ready"}}},
		{name: "undeclared ready patch", state: &stagedPatchClaim{TurnSequence: 2, States: map[string]string{"other": "active"}}},
		{name: "trailing line break", state: &stagedPatchClaim{TurnSequence: 2, States: map[string]string{"declared\n": "unready"}}},
		{name: "trailing NUL", state: &stagedPatchClaim{TurnSequence: 2, States: map[string]string{"declared\x00": "unready"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			claim := workflowClaim{Turn: &turn, PatchState: tc.state}
			if plan, err := worker.stagedPatchReplay(&claim, workflowTurnProjection{}); err == nil || plan != nil {
				t.Fatalf("unbound snapshot yielded %v, %v", plan, err)
			}
		})
	}
}

func TestRunOneWorkflowReleasesUnsupportedRecordedStagedPatch(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.Events = append(claim.Events, historyEvent{
		Sequence: 3, Kind: "VersionMarkerRecorded", Recorded: claim.Clock.Start,
		Payload: json.RawMessage(`{"change_id":"earlier","version":-1,"min_supported":-1,"max_supported":1,"staged_workflow_patch":true}`),
	})
	claim.LastSequence = 3
	end := 3
	claim.Turn = &workflowTaskTurn{Sequence: 2, HistoryStart: 3}
	claim.Turns = []workflowTaskTurn{{Sequence: 1, HistoryStart: 2, HistoryEnd: &end}, *claim.Turn}
	claim.Inputs = []workflowTaskTurnInput{}
	claim.PatchState = &stagedPatchClaim{TurnSequence: 2, States: map[string]string{}}
	const fixtureRegistration = "0123456789abcdef0123456789abcdef"
	received := make(chan struct{}, 1)

	worker := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (durableworkflow.Unit, error) {
		t.Error("application callback ran for an unsupported historical patch")
		return durableworkflow.Unit{}, nil
	}, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/worker/workflow-tasks/poll":
			writeWorkflowClaimFixture(w, claim)
		case "/api/worker/workflow-tasks/task-1/fail":
			var body struct {
				workflowFence
				RegistrationToken string `json:"registration_token"`
				Failure           struct {
					workflowTaskFailure
					ChangeID        string `json:"change_id"`
					RecordedVersion int    `json:"recorded_version"`
				} `json:"failure"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.workflowFence != claim.workflowFence ||
				body.RegistrationToken != fixtureRegistration {
				t.Error("release did not prove the original claim and registration")
			}
			if body.Failure.Type != "worker_incompatibility" || body.Failure.Reason != unsupportedStagedPatchReason ||
				body.Failure.Message != "Worker lacks support for this patch." || body.Failure.StackTrace != "" ||
				body.Failure.ChangeID != "earlier" || body.Failure.RecordedVersion != -1 {
				t.Errorf("incorrect structured release: %+v", body.Failure)
			}
			received <- struct{}{}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"task_id": claim.TaskID, "run_id": claim.RunID, "workflow_task_attempt": claim.Attempt,
				"outcome": "released", "recorded": true, "reason": unsupportedStagedPatchReason,
			})
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}, workflowTurnsProtocol)
	worker.token = fixtureRegistration
	worker.stagedPatches = true
	worker.patchIDs = map[string]struct{}{}
	if worked, err := worker.RunOneWorkflow(t.Context()); !worked || err != nil {
		t.Fatalf("releasing workflow claim worked=%t: %v", worked, err)
	}
	select {
	case <-received:
	default:
		t.Fatal("missing structured release")
	}
}
