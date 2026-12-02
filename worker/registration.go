package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/durable-workflow/sdk-go/internal/transport"
	"github.com/durable-workflow/sdk-go/workflow"
)

const (
	protocolVersion = "1.20"
	protocolHeader  = "X-Durable-Workflow-Protocol-Version"
)

// RegistrationConfig configures a worker incarnation on one task queue.
// Endpoint is the Server base URL, before /api. Token is a worker credential.
type RegistrationConfig struct {
	Endpoint   string
	Namespace  string
	Token      string
	WorkerID   string
	TaskQueue  string
	HTTPClient *http.Client
	// WorkflowWarningAfter defaults to five seconds.
	WorkflowWarningAfter time.Duration
	// WorkflowDebugger suppresses slow-code warnings. Lease deadlines still apply.
	WorkflowDebugger bool
	Logger           *slog.Logger
}

// Registration holds the Server's fence for one worker incarnation.
type Registration struct {
	http            *transport.HTTP
	workerID        string
	taskQueue       string
	token           string
	activities      map[string]registeredHandler[context.Context]
	workflows       map[string]registeredHandler[workflow.Context]
	queries         map[string]map[string]registeredHandler[workflow.ReadOnlyContext]
	activitySlot    chan struct{}
	workflowSlot    chan struct{}
	querySlot       chan struct{}
	closing         atomic.Bool
	workflowRetired bool
	queryRetired    bool
	warningAfter    time.Duration
	logger          *slog.Logger
}

type capabilityDeclaration struct {
	Supported              bool   `json:"supported"`
	MinimumProtocolVersion string `json:"minimum_protocol_version"`
}

// Register sends the workflow and activity registry to the Server under protocol 1.20.
func Register(ctx context.Context, registry *Registry, config RegistrationConfig) (*Registration, error) {
	const operation = "register worker"
	declaration, err := registry.declaration()
	if err != nil {
		return nil, err
	}
	if config.WorkerID == "" || config.TaskQueue == "" {
		return nil, errors.New("worker ID and task queue must be supplied")
	}
	if config.WorkflowWarningAfter < 0 {
		return nil, errors.New("workflow warning threshold cannot be negative")
	}
	warningAfter := config.WorkflowWarningAfter
	if warningAfter == 0 {
		warningAfter = 5 * time.Second
	}
	if config.WorkflowDebugger {
		warningAfter = 0
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}

	httpClient, err := transport.New(transport.Config{
		Endpoint:   config.Endpoint,
		Namespace:  config.Namespace,
		Token:      config.Token,
		HTTPClient: config.HTTPClient,
	})
	if err != nil {
		return nil, err
	}
	var discovery struct {
		WorkerProtocol struct {
			Version            string `json:"version"`
			ServerCapabilities struct {
				FencedDeregistration struct {
					Supported bool `json:"supported"`
				} `json:"worker_deregistration_fencing"`
			} `json:"server_capabilities"`
			Negotiation struct {
				AcceptedVersions []string `json:"accepted_request_versions_by_default"`
			} `json:"negotiation"`
		} `json:"worker_protocol"`
	}
	if err := httpClient.Request(ctx, "discover worker protocol", http.MethodGet, "/api/cluster/info", "", "", nil, &discovery); err != nil {
		return nil, err
	}
	ad := discovery.WorkerProtocol
	if ad.Version != protocolVersion && !slices.Contains(ad.Negotiation.AcceptedVersions, protocolVersion) {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "unsupported_protocol_version"}
	}
	if !ad.ServerCapabilities.FencedDeregistration.Supported {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "worker_deregistration_fencing_unavailable"}
	}

	request := struct {
		WorkerID            string                           `json:"worker_id"`
		TaskQueue           string                           `json:"task_queue"`
		Runtime             string                           `json:"runtime"`
		Capabilities        []string                         `json:"capabilities,omitempty"`
		SupportedWorkflows  []string                         `json:"supported_workflow_types"`
		SupportedActivities []string                         `json:"supported_activity_types"`
		WorkflowCommands    map[string]commandContract       `json:"workflow_command_contracts,omitempty"`
		CapabilityManifest  map[string]capabilityDeclaration `json:"capability_manifest"`
	}{
		WorkerID:            config.WorkerID,
		TaskQueue:           config.TaskQueue,
		Runtime:             "go",
		SupportedWorkflows:  declaration.Workflows,
		SupportedActivities: declaration.Activities,
		WorkflowCommands:    declaration.Commands,
		CapabilityManifest: map[string]capabilityDeclaration{
			"local_activities": {MinimumProtocolVersion: "1.18"},
			"worker_sessions":  {MinimumProtocolVersion: "1.18"},
			"sticky_execution": {MinimumProtocolVersion: "1.18"},
		},
	}
	if len(declaration.QueryHandlers) > 0 {
		request.Capabilities = []string{"query_tasks"}
	}
	var response struct {
		Registered bool   `json:"registered"`
		WorkerID   string `json:"worker_id"`
		Namespace  string `json:"namespace"`
		TaskQueue  string `json:"task_queue"`
		Runtime    string `json:"runtime"`
		Token      string `json:"registration_token"`
	}
	if err := httpClient.Request(ctx, operation, http.MethodPost, "/api/worker/register", protocolHeader, protocolVersion, request, &response); err != nil {
		return nil, err
	}
	if !response.Registered || response.WorkerID != config.WorkerID || response.TaskQueue != config.TaskQueue ||
		!strings.EqualFold(response.Namespace, httpClient.Namespace()) || response.Runtime != "go" || response.Token == "" {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "invalid_registration_receipt"}
	}
	return &Registration{
		http: httpClient, workerID: response.WorkerID, taskQueue: response.TaskQueue, token: response.Token,
		activities: declaration.ActivityHandlers, workflows: declaration.WorkflowHandlers,
		queries:      declaration.QueryHandlers,
		activitySlot: make(chan struct{}, 1), workflowSlot: make(chan struct{}, 1),
		querySlot:    make(chan struct{}, 1),
		warningAfter: warningAfter, logger: logger,
	}, nil
}

// WorkerID returns the registered worker identity.
func (r *Registration) WorkerID() string {
	return r.workerID
}

// Deregister releases this incarnation's leases. Retrying uses the same fence.
func (r *Registration) Deregister(ctx context.Context) error {
	const operation = "deregister worker"
	if r == nil || r.workflowSlot == nil || r.activitySlot == nil || r.querySlot == nil {
		return errors.New("worker is not registered")
	}
	r.closing.Store(true)
	if err := enterSlot(ctx, r.workflowSlot); err != nil {
		return err
	}
	defer func() { <-r.workflowSlot }()
	if err := enterSlot(ctx, r.activitySlot); err != nil {
		return err
	}
	defer func() { <-r.activitySlot }()
	if err := enterSlot(ctx, r.querySlot); err != nil {
		return err
	}
	defer func() { <-r.querySlot }()
	path := "/api/worker/registrations/" + url.PathEscape(r.workerID) + "/deregister"
	body := struct {
		Token string `json:"registration_token"`
	}{Token: r.token}
	var response struct {
		WorkerID string `json:"worker_id"`
		Outcome  string `json:"outcome"`
		Token    string `json:"registration_token"`
	}
	if err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, body, &response); err != nil {
		return err
	}
	if response.WorkerID != r.workerID || response.Outcome != "deregistered" || response.Token != r.token {
		return &transport.Error{Operation: operation, Endpoint: r.http.Endpoint(), Code: "invalid_deregistration_receipt"}
	}
	return nil
}

func enterSlot(ctx context.Context, slot chan struct{}) error {
	if slot == nil {
		return errors.New("worker is not registered")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case slot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
