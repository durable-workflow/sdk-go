package worker

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.durable-workflow.com/sdk"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/alpha"
	"go.durable-workflow.com/sdk/worker/internal/registrationtest/beta"
	"go.durable-workflow.com/sdk/workflow"
)

func TestCompiledWorkflowRevisionsAcrossPackageMoves(t *testing.T) {
	data, err := os.ReadFile("../testdata/compiled-identity/definition-and-condition-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		WorkflowType string `json:"workflow_type"`
		Definitions  map[string]struct {
			Revision string `json:"revision"`
			Wire     string `json:"expected_wire"`
		} `json:"definitions"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Definitions) != 3 || fixture.WorkflowType == "" {
		t.Fatalf("invalid compiled identity fixture: %v", err)
	}
	for _, tc := range []struct {
		name string
		body func(workflow.Context, struct{ Value string }) (string, error)
	}{
		{name: "original", body: alpha.Invoice},
		{name: "equivalent_rebuild", body: beta.Invoice},
		{name: "changed_replay_contract", body: func(ctx workflow.Context, in struct{ Value string }) (string, error) {
			return "changed:" + in.Value, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			revision := fixture.Definitions[tc.name]
			ref := durableworkflow.Workflow[struct{ Value string }, string](fixture.WorkflowType)
			var registry Registry
			const alias = "fixture.invoice.alias"
			if err := RegisterWorkflowWithOptions(&registry, ref, tc.body, WorkflowRegistrationOptions{Revision: revision.Revision, Aliases: []string{alias}}); err != nil {
				t.Fatal(err)
			}
			registerWithRevisionFixture(t, &registry, map[string]string{fixture.WorkflowType: revision.Wire, alias: revision.Wire})
		})
	}
}

func TestWorkflowRevisionValidationAndLegacyRegistration(t *testing.T) {
	handler := func(workflow.Context, durableworkflow.Unit) (string, error) { return "", nil }
	ref := durableworkflow.Workflow[durableworkflow.Unit, string]("fixture.invoice")
	for _, revision := range []string{"_first", "trailing ", "unïcode", strings.Repeat("a", 129)} {
		var registry Registry
		err := RegisterWorkflowWithOptions(&registry, ref, handler, WorkflowRegistrationOptions{Revision: revision})
		var refused *RegistrationError
		if !errors.As(err, &refused) || refused.Kind != "workflow" || refused.Name != ref.Name() {
			t.Fatalf("invalid revision was not refused: %v", err)
		}
	}
	var registry Registry
	if err := RegisterWorkflow(&registry, ref, handler); err != nil {
		t.Fatal(err)
	}
	registerWithRevisionFixture(t, &registry, nil)
}

func registerWithRevisionFixture(t *testing.T, registry *Registry, fingerprints map[string]string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/api/cluster/info":
			_, _ = io.WriteString(w, `{"worker_protocol":{"version":"1.20","server_capabilities":{"worker_deregistration_fencing":{"supported":true}}}}`)
		case "/api/worker/register":
			var body struct {
				Fingerprints map[string]string `json:"workflow_definition_fingerprints"`
				Capabilities []string          `json:"capabilities"`
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil || !maps.Equal(body.Fingerprints, fingerprints) ||
				(fingerprints == nil && body.Fingerprints != nil) {
				t.Errorf("worker announcement = %v, want %v, decode error %v", body.Fingerprints, fingerprints, err)
			}
			if hasValidation := slices.Contains(body.Capabilities, "workflow_entry_arguments_validation"); hasValidation != (len(fingerprints) != 0) {
				t.Errorf("registration entry validation capability = %t for %v", hasValidation, fingerprints)
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"registered":true,"worker_id":"revision-worker","task_queue":"revision-queue","namespace":"default","runtime":"go","registration_token":"`+fixtureFence+`"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	if _, err := Register(t.Context(), registry, Config{
		Endpoint: server.URL, WorkerID: "revision-worker", TaskQueue: "revision-queue",
	}); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowEntryRefusesIncompatibleInputBeforeCallingTheReplacement(t *testing.T) {
	claim := newWorkflowClaimFixture(t)
	claim.Arguments = json.RawMessage(`"` + encodeHistoryValue(t, []any{"string supplied to a struct workflow"}) + `"`)
	var callbacks, reports atomic.Int32
	registration := newWorkflowTaskHTTPWorker(t, func(workflow.Context, durableworkflow.Unit) (string, error) {
		callbacks.Add(1)
		return "", nil
	}, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case workflowTaskPath + "/poll":
			writeWorkflowClaimFixture(w, claim)
		case workflowFixturePath + "/fail":
			reports.Add(1)
			var body struct {
				workflowFence
				Failure struct {
					Type       string `json:"type"`
					Message    string `json:"message"`
					Reason     string `json:"reason"`
					StackTrace string `json:"stack_trace"`
				} `json:"failure"`
			}
			err := json.NewDecoder(request.Body).Decode(&body)
			if err != nil || body.workflowFence != claim.workflowFence ||
				body.Failure.Type != "GoWorkflowPayloadDecodeFailure" ||
				body.Failure.Message != "Go workflow entry arguments could not be decoded" ||
				body.Failure.Reason != "payload_type_mismatch" || body.Failure.StackTrace == "" {
				t.Errorf("entry validation produced an invalid task fault: %+v, %v", body, err)
			}
			_, _ = io.WriteString(w, `{"recorded":true}`)
		default:
			t.Errorf("unexpected workflow request %s", request.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	worked, err := registration.RunOneWorkflow(t.Context())
	var refusal *handlerInputError
	if !worked || !errors.As(err, &refusal) || callbacks.Load() != 0 || reports.Load() != 1 {
		t.Fatalf("entry validation worked=%t callbacks=%d reports=%d err=%v", worked, callbacks.Load(), reports.Load(), err)
	}
}
