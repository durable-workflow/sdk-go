package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.durable-workflow.com/sdk/internal/names"
	"go.durable-workflow.com/sdk/internal/tracewire"
	"go.durable-workflow.com/sdk/internal/transport"
	"go.durable-workflow.com/sdk/metrics"
	"go.durable-workflow.com/sdk/payload"
	"go.durable-workflow.com/sdk/worker/internal/failure"
	"go.durable-workflow.com/sdk/workflow"
)

const (
	protocolVersion          = "1.20"
	protocolHeader           = "X-Durable-Workflow-Protocol-Version"
	workflowTurnsProtocol    = "1.24"
	workflowTurnsCapability  = "workflow_task_turns"
	flagReaderCapability     = "sdk_behavior_flags_reader"
	childTurnInputCapability = "plain_child_turn_inputs"
	outcomeInputCapability   = "command_outcome_turn_inputs"
	stagedPatchesCapability  = "staged_workflow_patches"
	workerPollResponseBudget = 5 * time.Second
	// silentPollBudget is how much longer than the Server's wait a poll may
	// take when the HTTP client has no timeout. It leaves time for a large
	// history page on a slow connection.
	silentPollBudget = 30 * time.Second
)

var registrationTokenPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// Config configures a worker incarnation on one task queue.
type Config struct {
	// Endpoint is the Server base URL before /api.
	Endpoint string
	// Namespace defaults to "default".
	Namespace string
	// Token authenticates requests to the Server.
	Token string
	// WorkerID is a UTF-8 name of 1 to 255 bytes. Reusing it supersedes the
	// previous incarnation's fence in the same namespace.
	WorkerID string
	// TaskQueue is a UTF-8 name of 1 to 255 bytes.
	TaskQueue string
	// BuildID names the build of the workflow code this worker runs, as a
	// UTF-8 name of 1 to 255 bytes. Empty registers an unversioned worker,
	// as before v1.1.0. When the live workers for a workflow type on the
	// task queue report exactly one build ID, the Server pins each new run
	// of that type to the build, and only workers with that build ID claim
	// the run's workflow tasks. A run started without a pin can be claimed
	// by a worker of any build.
	BuildID string
	// HTTPClient overrides HTTP transport and redirect handling.
	HTTPClient *http.Client
	// PollTimeout is how long the Server may hold a poll open while it waits
	// for a task. Zero uses the one-second default. A negative value requests
	// an immediate poll. Other values must be whole seconds up to one minute.
	// The worker sends its wait with each poll, so the Server's
	// DW_WORKER_POLL_TIMEOUT doesn't change it.
	// With an explicit setting and a finite HTTP client timeout, polls get at
	// least five additional seconds to receive the response. If the HTTP
	// client has no timeout, a poll ends 30 seconds after this wait. The
	// request context can still cancel a poll.
	PollTimeout time.Duration
	// MaxConcurrentWorkflowTasks is the number of workflow tasks the worker
	// runs at once. MaxConcurrentActivityTasks is the same limit for
	// activity tasks. Zero uses the default of 10, as in the other Durable
	// Workflow SDKs. Use 1 for serial execution within a task family. Each
	// family keeps one long poll open and claims another task while earlier
	// tasks run, so handlers, the metrics recorder, the logger and the
	// payload protector must be safe for concurrent use. Queries and update
	// validation run one at a time.
	MaxConcurrentWorkflowTasks int
	MaxConcurrentActivityTasks int
	// OnRegistered is called synchronously after the Server confirms registration.
	// The callback receives the sorted workflow and activity names sent to the
	// Server. If it panics, Register attempts to deregister and returns an error.
	OnRegistered func(HandlerTypes)
	// WorkflowWarningAfter defaults to five seconds.
	WorkflowWarningAfter time.Duration
	// WorkflowDebugger suppresses slow-code warnings. Lease deadlines still apply.
	WorkflowDebugger bool
	// SupportedPatchIDs declares the staged changes this worker can replay.
	// For these IDs, workflow.Patched returns false until the Server activates
	// the change. An ordinary change needs no entry here: new runs then take
	// the patched branch at once. A nil slice leaves staged patch negotiation
	// disabled.
	SupportedPatchIDs []string
	// ShutdownTimeout is the managed worker's grace period for in-flight
	// callbacks before cancellation, and for reports the Server hasn't
	// answered. Zero defaults to 20 seconds.
	ShutdownTimeout time.Duration
	// RefusedTokenTimeout is how long a running worker keeps trying while the
	// Server refuses one kind of its requests with 401 or 403. After that,
	// Run returns a TokenRefusedError. Each kind of request counts by itself,
	// so refused heartbeats stop a worker whose polls succeed. Zero defaults
	// to five minutes. A negative value stops at the first refusal.
	RefusedTokenTimeout time.Duration
	// ChangedArguments is what a replay does when the workflow gives a
	// recorded activity or local activity other arguments than history has, as
	// after a field of the workflow's input was renamed. Empty is
	// ChangedArgumentsBlock. A changed signal to another workflow always fails
	// the workflow task.
	ChangedArguments ChangedArgumentsMode
	Logger           *slog.Logger
	// Metrics is configured independently for the worker. Leave the interface
	// nil to disable observations. A typed nil still implements the interface.
	Metrics metrics.Recorder
	// StartWorkflowTrace enables trace context for ordinary workflow claims.
	// The callback may return a function to end the trace after the task is
	// processed. Both callbacks run synchronously and should return promptly.
	//
	// Experimental: built-in task spans and interceptors may replace this
	// hook in a v1 minor release.
	StartWorkflowTrace func(context.Context, WorkflowTrace) func()

	// Interceptors wrap each workflow task and activity attempt, outermost
	// first (see Interceptor). The otel module's NewTracingInterceptor adds
	// the shared durable.workflow.task and durable.activity.attempt spans.
	Interceptors []Interceptor

	// PayloadCodec opens protected inputs and seals new business payloads.
	// Its zero value uses ordinary Avro. With a Protector, Namespace must
	// use the exact spelling returned by the Server.
	PayloadCodec payload.Codec

	// AvroJSON opts the worker in to Avro JSON payloads (server#1598), for
	// its writes and its reads. It defaults to false, which keeps every
	// payload binary Avro. A PayloadCodec with a Protector turns it off.
	//
	// Writes: activity results, failure details and binary heartbeat details
	// envelopes, workflow-task completion commands and query results are
	// sent as {"codec":"avro-json","value":…} while GET /api/cluster/info
	// advertises the Server's activity-worker or workflow-worker input
	// switch. The worker reads discovery for this at most once a minute. A
	// 422 unsupported_payload_codec is resent once as binary under the same
	// lease, and that route stays binary until the next discovery read.
	//
	// Reads: a worker with workflows registers
	// avro_json_workflow_task_responses_v2 when the Server advertises it in
	// worker_protocol.server_capabilities with version 2, or else
	// avro_json_workflow_task_responses_v1 when that is advertised with
	// version 1, and keeps using the flag only when the registration reply
	// confirms it. A worker with activities whose registration negotiated
	// provisional activity delivery (activity_delivery_release_v1) registers
	// avro_json_activity_arguments_v2 when advertised with version 2, or else
	// avro_json_activity_arguments_v1, on the same terms, and its activity
	// polls then carry the registration token. Every Avro JSON payload in an
	// answer is converted back to binary with each map's entries in the order
	// they arrive, which is the stored frame byte for byte, so workflow code,
	// activities, replay and history checks see exactly what a binary worker
	// sees.
	// Strict JSON-only mode is not exposed: SDK workers use the negotiated
	// mode with binary fallback.
	AvroJSON bool

	// OffloadLargePayloads opts in to external payload storage for the
	// worker's unprotected results (#287), as a PayloadCodec with a
	// Protector already does for protected ones. It defaults to false.
	// When true, an activity result or a workflow result is uploaded and
	// sent as a reference when its encoded blob is larger than the
	// namespace's threshold_bytes or its request would exceed
	// limits.max_payload_bytes. The worker reads the policy once, at
	// registration, and offloads only while the namespace's storage is
	// available. On a Server that reports Native 3.58.0 or later, update
	// and side-effect results are offloaded the same way. Older servers
	// admit an unprotected reference there only for a protected frame, so
	// they stay inline. Command arguments and query results stay inline.
	OffloadLargePayloads bool

	// LocalActivities lets workflows on this worker call
	// workflow.CallLocalActivity (sdk-go#290). The worker then runs a local
	// activity's attempts inline in the workflow task, renewing the task's
	// lease, and records the outcome with the task. It defaults to false,
	// and a local call then fails its workflow task. It needs a Server that
	// advertises local_activities, and no payload Protector: a protected
	// workflow refuses local calls. The activity must be registered on this
	// worker.
	//
	// When the worker also negotiates cooperative cancellation and the
	// Server advertises prepared_local_activities (Native 3.61.0 and
	// later), local activities run inside cancellation scopes, and with
	// prepared_local_activity_groups inside Parallel branches. The Server
	// then admits each of those attempts before its callback runs.
	LocalActivities bool

	// StickyExecution turns on the sticky history cache (sdk-go#293). It
	// defaults to false. When the Server advertises sticky_execution and
	// sticky_history_suffix version 1 (Native 3.62.0 and later), the worker
	// registers both. After each workflow task it keeps the run's history
	// in process memory and reports how far it reaches. The Server then
	// sends the run's next task to this worker with only the newer events,
	// and the worker replays the cached events and the new ones from the
	// start, as it replays any task. Without the Server's support the
	// worker registers as before and logs that the cache is off.
	//
	// The worker reads the whole history again whenever the cached events
	// don't end exactly where the new ones start, when the Server replays
	// the run cold because another worker took it or the claim expired,
	// and after the run's entry was evicted. A run's entry is dropped when
	// the run closes, when a task does not complete, and when the worker
	// stops. Workflow code must not rely on the cache: it holds history,
	// not workflow state.
	StickyExecution bool
	// StickyCacheSize is the most runs the sticky cache keeps, least
	// recently used first out. Zero uses 100, Native's default capacity. The
	// cache also keeps at most 16 MiB of history in total. It is ignored
	// unless StickyExecution is set.
	StickyCacheSize int

	// WorkerSessions opts the worker in to worker sessions (sdk-go#294),
	// which run a series of activities on one worker (see
	// workflow.WorkerSessionOptions). It defaults to false. It needs a
	// Server that advertises worker_sessions, and registration fails
	// without one. Set it on the workflow worker that schedules session
	// activities, since Native accepts them only from a worker that declares
	// sessions, and on the activity workers that run them.
	//
	// An activity worker holds each session it is admitted to, and renews
	// its lease at half its length, until the session is closed, its TTL
	// passes, or the Server says another worker holds it. A worker that
	// stops (Run returns, or Registration.Deregister) closes the sessions
	// it holds before it deregisters. A closed session ID can't be used
	// again. An activity closes its own session with CloseWorkerSession.
	WorkerSessions bool
	// MaxConcurrentWorkerSessions is the most sessions the worker holds at
	// once. Zero uses 10, Native's default. The Server admits no activity
	// that would open one more.
	MaxConcurrentWorkerSessions int
	// SessionCapabilities are what this worker offers sessions, such as
	// "gpu:l4" or "fs:/mnt/models". A session's Requirements must all be
	// listed for the worker to hold it. Each is 1 to 255 bytes of UTF-8,
	// and can't be one of the protocol capability names the worker
	// declares itself. They are ignored unless WorkerSessions is set.
	SessionCapabilities []string
}

// Registration holds the Server's fence for one worker incarnation.
type Registration struct {
	http     *transport.HTTP
	pollHTTP *transport.HTTP
	// refusedTokenTimeout is Config.RefusedTokenTimeout.
	refusedTokenTimeout time.Duration
	// stopping ends when Run begins to stop.
	stopping context.Context //nolint:containedctx // Reports outlive the poll context but follow its end.
	// lost holds the outcomes that the Server never took from a stopping worker.
	lost lostOutcomes
	// link is the running worker's.
	link *serverLink
	// followsToken is set once Run rides out a refused token.
	followsToken    bool
	workerID        string
	taskQueue       string
	pollTimeout     *int
	heartbeatEvery  time.Duration
	token           string
	activities      map[string]registeredHandler[context.Context]
	workflows       map[string]registeredHandler[workflow.Context]
	queries         map[string]map[string]registeredHandler[workflow.ReadOnlyContext]
	signals         map[string]map[string]registeredHandler[workflow.Context]
	updates         map[string]map[string]registeredHandler[workflow.Context]
	validators      map[string]map[string]registeredHandler[workflow.ReadOnlyContext]
	serveUpdates    bool
	anchorWaits     bool
	settleOnUpdate  bool
	turnHistory     bool
	flagReader      bool
	childTurnInputs bool
	stagedPatches   bool
	timerSelection  bool
	// selectionPairs is the Server's selection_member_pairs, or nil when
	// it lists none.
	selectionPairs  selectionPairs
	externalSignals bool
	// serviceOperations is set when the Server lists start_service_operation.
	serviceOperations bool
	// metadata records the memo and search attribute upserts this worker
	// advertised.
	metadata metadataCapabilities
	// targetBuild is set when the Server acknowledged the
	// continue_as_new_target_build manifest entry.
	targetBuild bool
	// messageStreams is set when this worker offered message_streams.
	messageStreams  bool
	children        childCapabilities
	groupPolicies   []string
	patchIDs        map[string]struct{}
	metrics         metrics.Recorder
	readyAge        bool
	payloadLimits   workerPayloadLimits
	payloadCodec    payload.Codec
	namespace       string
	externalPayload transport.ExternalPayloadTransport
	payloadStorage  transport.ExternalPayloadNamespace
	// offloadResults extends result offload to unprotected payloads.
	// Protected results are always eligible; see offloadsResults.
	offloadResults bool
	// localActivities runs workflow.CallLocalActivity inline.
	localActivities bool
	// sessions are the worker sessions this registration holds, when it
	// negotiated worker sessions, and nil otherwise.
	sessions *workerSessions
	// sticky is the sticky history cache when the registration negotiated
	// sticky execution with history suffixes, and nil otherwise.
	// stickyBuild is the build identity in its keys and claims.
	sticky      *stickyHistoryCache
	stickyBuild string
	// streamDirectives records that the Server applies workflow stream
	// directives (server#1870); earlier Servers drop them.
	streamDirectives bool
	// resultReferences is set when the Server reports Native 3.58.0 or
	// later, which stores an unprotected update or side-effect result by
	// reference (server#1805).
	resultReferences bool
	observeActivity  bool
	renewActivity    bool
	// heartbeatResume is set when the worker declared
	// activity_heartbeat_resume.
	heartbeatResume bool
	// activityDelivery is set when the registration reply confirmed
	// activity_delivery_release_v1, so provisional deliveries are admitted.
	activityDelivery bool
	// avroJSONArguments is set when the reply also confirmed Avro JSON
	// activity arguments; activity polls then carry the registration token.
	avroJSONArguments bool
	failureCauses     failure.Bounds
	activitySlot      chan struct{}
	workflowSlot      chan struct{}
	activityPoll      chan struct{}
	workflowPoll      chan struct{}
	// The IDs of each family's open poll, guarded by its poll or slot channel.
	activityPollRequest, workflowPollRequest, queryPollRequest, validationPollRequest pollRequest
	querySlot                                                                         chan struct{}
	sendQuerySlots                                                                    bool
	closing                                                                           atomic.Bool
	activityBusy                                                                      atomic.Int32
	workflowBusy                                                                      atomic.Int32
	queryBusy                                                                         atomic.Bool
	activityRetired                                                                   atomic.Bool
	workflowRetired                                                                   atomic.Int32
	queryRetired                                                                      bool
	warningAfter                                                                      time.Duration
	changedArguments                                                                  ChangedArgumentsMode
	warnedArguments                                                                   warnedArguments
	logger                                                                            *slog.Logger
	workflowTrace                                                                     func(context.Context, WorkflowTrace) func()
	interceptors                                                                      []Interceptor
	activityTrace                                                                     bool
	traceCapability                                                                   tracewire.Capability

	validationSlot    chan struct{}
	validationRetired bool
	protectedSignals  bool
	protectedUpdates  bool

	protectedQueries     bool
	workflowFingerprints map[string]string

	// Keep the registration offer off until all supported waits and tracked
	// claims can replay cooperative cancellation.
	workflowCancellation bool
	// cancellationScopes is the Server's scope capability when this
	// cooperative registration can use it, and nil otherwise.
	cancellationScopes *cancellationScopeCapability
	// preparedLocal is what this registration negotiated for prepared
	// local activities, or nil.
	preparedLocal *preparedLocalSupport
}

type workerCancellationCapabilities struct {
	CooperativeCancellation         bool `json:"cooperative_cancellation"`
	NexusCancellation               bool `json:"nexus_cooperative_cancellation"`
	CancellationAcknowledgement     bool `json:"activity_cancellation_acknowledgement"`
	WorkflowCancellationTurnRelease bool `json:"workflow_cancellation_turn_release"`
}

type workerSelectionCapabilities struct {
	ActivityTimerSelection json.RawMessage `json:"activity_timer_selection"`
	SupportedCommands      []string        `json:"supported_workflow_task_commands"`
	ExternalSignals        json.RawMessage `json:"signal_external_workflow"`
	// SelectionMemberPairs lists the selection pairs Native 3.67.0 and
	// later admit (Server #1808).
	SelectionMemberPairs json.RawMessage `json:"selection_member_pairs"`
}

// supportsExternalSignals reads the signal_external_workflow flag, as a
// boolean or a {"supported": true} declaration, and the command in the
// supported workflow-task commands.
func (capabilities workerSelectionCapabilities) supportsExternalSignals() bool {
	var declaration struct {
		Supported bool `json:"supported"`
	}
	flag := string(capabilities.ExternalSignals) == "true" ||
		(json.Unmarshal(capabilities.ExternalSignals, &declaration) == nil && declaration.Supported)
	return flag && slices.Contains(capabilities.SupportedCommands, externalSignalCommand)
}

// supportsServiceOperations reads start_service_operation in the supported
// workflow-task commands, as the PHP and Python SDKs do.
func (capabilities workerSelectionCapabilities) supportsServiceOperations() bool {
	return slices.Contains(capabilities.SupportedCommands, serviceOperationCommand)
}

// activityFailureCauses is the v1 cause list bound this registration's
// activity reports use. Only the registration response's descriptor enables
// it, and payload protection keeps cause messages out of history.
func activityFailureCauses(activitySlots int, protected bool, descriptor json.RawMessage) failure.Bounds {
	if activitySlots == 0 || protected {
		return failure.Bounds{}
	}
	return failure.ParseBounds(descriptor)
}

func (capabilities workerSelectionCapabilities) supportsActivityTimerSelection() bool {
	return string(capabilities.ActivityTimerSelection) == "1" &&
		slices.Contains(capabilities.SupportedCommands, cancelSelectionCommand)
}

func (capabilities workerCancellationCapabilities) supportsWorkflowCancellation(hasActivities bool) bool {
	return capabilities.CooperativeCancellation && capabilities.WorkflowCancellationTurnRelease &&
		(!hasActivities || capabilities.CancellationAcknowledgement)
}

type capabilityDeclaration struct {
	Supported bool `json:"supported"`
	// MinimumProtocolVersion is set on every entry but
	// parallel_group_policies, which Native requires to hold exactly
	// supported, version and policies.
	MinimumProtocolVersion string    `json:"minimum_protocol_version,omitempty"`
	Version                int       `json:"version,omitempty"`
	Policies               *[]string `json:"policies,omitempty"`
}

// stickyCapabilities are the Server's sticky_execution and
// sticky_history_suffix descriptors. The worker uses the cache only with
// both: version 1 suffixes are what make it useful.
type stickyCapabilities struct {
	Execution struct {
		Supported bool `json:"supported"`
	} `json:"sticky_execution"`
	Suffix struct {
		Supported bool `json:"supported"`
		Version   int  `json:"version"`
	} `json:"sticky_history_suffix"`
}

func (capabilities stickyCapabilities) supported() bool {
	return capabilities.Execution.Supported && capabilities.Suffix.Supported && capabilities.Suffix.Version == 1
}

func (declaration capabilityDeclaration) supportsWorkflowTurns() bool {
	return declaration.Supported && declaration.MinimumProtocolVersion == workflowTurnsProtocol
}

// Register sends the workflow and activity registry to the Server under protocol 1.20.
func Register(ctx context.Context, registry *Registry, config Config) (*Registration, error) {
	const operation = "register worker"
	declaration, err := registry.declaration()
	if err != nil {
		return nil, err
	}
	config.WorkerID = names.TrimWire(config.WorkerID)
	config.TaskQueue = names.TrimWire(config.TaskQueue)
	if !names.Valid(config.WorkerID) || !names.Valid(config.TaskQueue) {
		return nil, errors.New("worker ID and task queue must be UTF-8 names of 1 to 255 bytes")
	}
	if config.BuildID != "" {
		config.BuildID = names.TrimWire(config.BuildID)
		if !names.Valid(config.BuildID) {
			return nil, errors.New("worker build ID must be a UTF-8 name of 1 to 255 bytes")
		}
	}
	patchIDs := make(map[string]struct{}, len(config.SupportedPatchIDs))
	for _, id := range config.SupportedPatchIDs {
		_, duplicate := patchIDs[id]
		if !validStagedPatchID(id) || duplicate {
			return nil, errors.New("supported patch IDs must be unique nonempty IDs without surrounding whitespace or NUL characters")
		}
		patchIDs[id] = struct{}{}
	}
	if !config.ChangedArguments.valid() {
		return nil, errors.New(`worker ChangedArguments must be "block", "warn" or "off"`)
	}
	if config.MaxConcurrentWorkflowTasks < 0 || config.MaxConcurrentActivityTasks < 0 {
		return nil, errors.New("worker task concurrency cannot be negative")
	}
	if config.StickyCacheSize < 0 {
		return nil, errors.New("sticky cache size cannot be negative")
	}
	sessionLimit := config.MaxConcurrentWorkerSessions
	if sessionLimit < 0 {
		return nil, errors.New("worker session concurrency cannot be negative")
	}
	if sessionLimit == 0 {
		sessionLimit = defaultWorkerSessions
	}
	var sessionCapabilities []string
	if config.WorkerSessions {
		for _, capability := range config.SessionCapabilities {
			if !validSessionCapability(capability) {
				return nil, fmt.Errorf("worker session capability %q must be a 1–255 byte UTF-8 name without surrounding space, and not a protocol capability", capability)
			}
			if !slices.Contains(sessionCapabilities, capability) {
				sessionCapabilities = append(sessionCapabilities, capability)
			}
		}
	}
	var pollTimeout *int
	if timeout := config.PollTimeout; timeout != 0 {
		if timeout > time.Minute || (timeout > 0 && timeout%time.Second != 0) {
			return nil, errors.New("worker poll timeout must be whole seconds up to one minute")
		}
		seconds := max(0, int(timeout/time.Second))
		pollTimeout = &seconds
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
		Logger:     logger,
		Metrics:    config.Metrics,
		Plane:      "worker",
		AvroJSON:   config.AvroJSON && config.PayloadCodec.Protector == nil,
	})
	if err != nil {
		return nil, err
	}
	var discovery struct {
		Version      string                             `json:"version"`
		Limits       workerPayloadLimits                `json:"limits"`
		Namespace    transport.ExternalPayloadNamespace `json:"namespace"`
		Capabilities struct {
			StreamDirectives bool `json:"workflow_stream_directives"`
		} `json:"capabilities"`
		WorkerProtocol struct {
			Version            string `json:"version"`
			ServerCapabilities struct {
				workerCancellationCapabilities
				workerSelectionCapabilities
				stickyCapabilities
				QueryTasks                bool                               `json:"query_tasks"`
				QueryTaskSlots            bool                               `json:"query_task_slot_reporting"`
				WorkflowUpdates           bool                               `json:"workflow_updates"`
				ValidationTasks           bool                               `json:"update_validation_tasks"`
				ProtectedSignals          bool                               `json:"protected_signal_validation_v1"`
				ProtectedUpdates          bool                               `json:"protected_update_tasks_v1"`
				WorkflowTurns             capabilityDeclaration              `json:"workflow_task_turns"`
				FlagReader                capabilityDeclaration              `json:"sdk_behavior_flags_reader"`
				ChildTurnInputs           capabilityDeclaration              `json:"plain_child_turn_inputs"`
				OutcomeTurnInputs         capabilityDeclaration              `json:"command_outcome_turn_inputs"`
				StagedPatches             capabilityDeclaration              `json:"staged_workflow_patches"`
				ConditionDeadline         bool                               `json:"condition_wait_occurrence_deadline"`
				UpdateConditionSettlement bool                               `json:"condition_wait_update_settlement"`
				ClaimedTaskReadyAge       json.RawMessage                    `json:"claimed_task_ready_age"`
				ActivityLeaseRenewal      bool                               `json:"activity_lease_renewal"`
				Observability             json.RawMessage                    `json:"observability_context"`
				ExternalPayload           transport.ExternalPayloadTransport `json:"runtime_external_payload_transport"`
				FencedDeregistration      struct {
					Supported bool `json:"supported"`
				} `json:"worker_deregistration_fencing"`
				LeaseRegistrationToken struct {
					Supported bool   `json:"supported"`
					Field     string `json:"field"`
				} `json:"lease_registration_token"`
				AvroJSONResponses   json.RawMessage              `json:"avro_json_workflow_task_responses_v1"`
				AvroJSONResponsesV2 json.RawMessage              `json:"avro_json_workflow_task_responses_v2"`
				ActivityDelivery    json.RawMessage              `json:"activity_delivery_release_v1"`
				AvroJSONArguments   json.RawMessage              `json:"avro_json_activity_arguments_v1"`
				AvroJSONArgumentsV2 json.RawMessage              `json:"avro_json_activity_arguments_v2"`
				CancellationScopes  *cancellationScopeCapability `json:"cancellation_scopes"`
				LocalActivities     struct {
					Supported bool `json:"supported"`
				} `json:"local_activities"`
				WorkerSessions struct {
					Supported bool `json:"supported"`
				} `json:"worker_sessions"`
				MemoUpdates           json.RawMessage `json:"workflow_memo_updates"`
				TypedAttributes       json.RawMessage `json:"typed_search_attributes"`
				PreparedLocal         bool            `json:"prepared_local_activities"`
				PreparedLocalGroups   bool            `json:"prepared_local_activity_groups"`
				PreparedLocalPolicies []string        `json:"prepared_local_activity_cancellation_policies"`
				TimeoutCleanup        json.RawMessage `json:"timeout_cleanup"`
				HeartbeatResume       json.RawMessage `json:"activity_heartbeat_resume"`
				MessageStreams        json.RawMessage `json:"message_streams"`
				ChildExplicitID       json.RawMessage `json:"child_workflow_explicit_id"`
				GroupPolicies         json.RawMessage `json:"parallel_group_policies"`
			} `json:"server_capabilities"`
		} `json:"worker_protocol"`
	}
	if err := httpClient.Request(ctx, "discover worker protocol", http.MethodGet, "/api/cluster/info", "", "", nil, &discovery); err != nil {
		return nil, err
	}
	ad := discovery.WorkerProtocol
	if !supportsWorkerProtocol(ad.Version) {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "unsupported_protocol_version"}
	}
	if !ad.ServerCapabilities.FencedDeregistration.Supported {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "worker_deregistration_fencing_unavailable"}
	}
	if len(declaration.QueryHandlers) > 0 && !ad.ServerCapabilities.QueryTasks {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "query_tasks_unavailable"}
	}
	if len(declaration.UpdateValidators) > 0 && (!ad.ServerCapabilities.WorkflowUpdates || !ad.ServerCapabilities.ValidationTasks) {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "update_validation_tasks_unavailable"}
	}
	protected := config.PayloadCodec.Protector != nil
	protectedSignals := protected && len(declaration.SignalHandlers) != 0
	if protectedSignals && (!ad.ServerCapabilities.ValidationTasks || !ad.ServerCapabilities.ProtectedSignals) {
		return nil, httpClient.WrapError(operation, "protected_signal_validation_unavailable", nil)
	}
	protectedUpdates := protected && len(declaration.UpdateHandlers) != 0
	if protectedUpdates && (!ad.ServerCapabilities.WorkflowUpdates || !ad.ServerCapabilities.ValidationTasks || !ad.ServerCapabilities.ProtectedUpdates) {
		return nil, httpClient.WrapError(operation, "protected_update_validation_unavailable", nil)
	}
	protectedQueries := protected && len(declaration.QueryHandlers) != 0
	localActivities := config.LocalActivities && len(declaration.Workflows) != 0
	if localActivities && !ad.ServerCapabilities.LocalActivities.Supported {
		return nil, httpClient.WrapError(operation, "local_activities_unavailable", nil)
	}
	if config.WorkerSessions && !ad.ServerCapabilities.WorkerSessions.Supported {
		return nil, httpClient.WrapError(operation, "worker_sessions_unavailable", nil)
	}

	querySlot := make(chan struct{}, 1)
	workflowCapacity, activityCapacity := config.MaxConcurrentWorkflowTasks, config.MaxConcurrentActivityTasks
	if workflowCapacity == 0 {
		workflowCapacity = defaultTaskSlots
	}
	if activityCapacity == 0 {
		activityCapacity = defaultTaskSlots
	}
	activitySlots := 0
	if len(declaration.Activities) != 0 {
		activitySlots = activityCapacity
	}
	workflowSlots := 0
	if len(declaration.Workflows) != 0 {
		workflowSlots = workflowCapacity
	}
	// The capability covers the entire registration. Advertise it only when
	// every served task family can handle cancellation.
	cooperativeActivity := activitySlots > 0 && workflowSlots == 0 && ad.ServerCapabilities.CooperativeCancellation &&
		ad.ServerCapabilities.CancellationAcknowledgement
	cooperativeWorkflow := workflowSlots > 0 && ad.ServerCapabilities.supportsWorkflowCancellation(activitySlots > 0)
	request := struct {
		WorkerID               string                           `json:"worker_id"`
		TaskQueue              string                           `json:"task_queue"`
		Runtime                string                           `json:"runtime"`
		SDKVersion             string                           `json:"sdk_version"`
		BuildID                string                           `json:"build_id,omitempty"`
		Capabilities           []string                         `json:"capabilities,omitempty"`
		SupportedWorkflows     []string                         `json:"supported_workflow_types"`
		SupportedActivities    []string                         `json:"supported_activity_types"`
		DefinitionFingerprints map[string]string                `json:"workflow_definition_fingerprints,omitempty"`
		WorkflowSlots          int                              `json:"max_concurrent_workflow_tasks"`
		ActivitySlots          int                              `json:"max_concurrent_activity_tasks"`
		QuerySlots             int                              `json:"max_concurrent_query_tasks,omitempty"`
		WorkflowCommands       map[string]commandContract       `json:"workflow_command_contracts,omitempty"`
		CapabilityManifest     map[string]capabilityDeclaration `json:"capability_manifest"`
		SupportedPatchIDs      *[]string                        `json:"supported_patch_ids,omitempty"`
		WorkerSessions         int                              `json:"max_concurrent_worker_sessions,omitempty"`
	}{
		WorkerID:               config.WorkerID,
		TaskQueue:              config.TaskQueue,
		Runtime:                "go",
		SDKVersion:             sdkVersion(),
		BuildID:                config.BuildID,
		SupportedWorkflows:     declaration.Workflows,
		SupportedActivities:    declaration.Activities,
		DefinitionFingerprints: declaration.DefinitionFingerprints,
		WorkflowSlots:          workflowSlots,
		ActivitySlots:          activitySlots,
		WorkflowCommands:       declaration.Commands,
		CapabilityManifest: map[string]capabilityDeclaration{
			"local_activities": {Supported: localActivities, MinimumProtocolVersion: "1.18"},
			"worker_sessions":  {Supported: config.WorkerSessions, MinimumProtocolVersion: "1.18"},
			"sticky_execution": {MinimumProtocolVersion: "1.18"},
		},
	}
	if localActivities {
		request.Capabilities = append(request.Capabilities, "local_activities")
	}
	if config.WorkerSessions {
		request.Capabilities = append(request.Capabilities, workerSessionsCapability)
		request.Capabilities = append(request.Capabilities, sessionCapabilities...)
		request.WorkerSessions = sessionLimit
	}
	offerSticky := config.StickyExecution && workflowSlots > 0 && ad.ServerCapabilities.stickyCapabilities.supported()
	if offerSticky {
		request.Capabilities = append(request.Capabilities, stickyCapability, stickySuffixCapability)
		request.CapabilityManifest[stickyCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: stickyProtocolFloor}
		request.CapabilityManifest[stickySuffixCapability] = capabilityDeclaration{
			Supported: true, MinimumProtocolVersion: stickyProtocolFloor, Version: 1,
		}
	} else if config.StickyExecution && workflowSlots > 0 {
		logger.InfoContext(ctx, "Sticky execution is off: the Server does not advertise sticky_execution with sticky_history_suffix version 1",
			"worker_id", config.WorkerID)
	}
	if len(declaration.QueryHandlers) > 0 {
		request.Capabilities = append(request.Capabilities, "query_tasks")
		if ad.ServerCapabilities.QueryTaskSlots {
			request.QuerySlots = cap(querySlot)
		}
	}
	if protectedQueries {
		request.Capabilities = append(request.Capabilities, protectedQueryCapability)
	}
	serveUpdates := ad.ServerCapabilities.WorkflowUpdates && len(declaration.UpdateHandlers) > 0
	if serveUpdates {
		request.Capabilities = append(request.Capabilities, "workflow_updates")
	}
	if protectedSignals || protectedUpdates || len(declaration.UpdateValidators) > 0 {
		request.Capabilities = append(request.Capabilities, "update_validation_tasks")
	}
	if protectedUpdates {
		request.Capabilities = append(request.Capabilities, protectedUpdateCapability)
	}
	if protectedSignals {
		request.Capabilities = append(request.Capabilities, protectedSignalCapability)
	}
	for workflow, declaration := range request.WorkflowCommands {
		if protectedSignals {
			for _, name := range declaration.Signals {
				declaration.SignalContracts = append(declaration.SignalContracts, goSignalContract(name))
			}
		}
		// Every query gets a contract. The Server treats a workflow whose
		// declared queries lack contracts as having no durable contract, and
		// then admits its updates without running their validators.
		for _, name := range declaration.Queries {
			if protectedQueries {
				declaration.QueryContracts = append(declaration.QueryContracts, goQueryContract(name))
			} else {
				declaration.QueryContracts = append(declaration.QueryContracts, goOpenQueryContract(name))
			}
		}
		request.WorkflowCommands[workflow] = declaration
	}
	settleOnUpdate := serveUpdates && ad.ServerCapabilities.UpdateConditionSettlement
	if settleOnUpdate {
		request.Capabilities = append(request.Capabilities, "condition_wait_update_settlement")
	}
	if len(declaration.DefinitionFingerprints) != 0 {
		request.Capabilities = append(request.Capabilities, "workflow_entry_arguments_validation")
	}
	if cooperativeActivity || cooperativeWorkflow {
		request.Capabilities = append(request.Capabilities, "cooperative_cancellation")
	}
	// Timeout cleanup arrives as a cooperative cancellation, so only a
	// cooperative workflow worker takes it, as in the PHP, Python and Rust
	// SDKs. The Server admits a start with timeout_cleanup_seconds only
	// when a live worker on its queue declares it.
	if cooperativeWorkflow && timeoutCleanupAdvertised(ad.ServerCapabilities.TimeoutCleanup) {
		request.Capabilities = append(request.Capabilities, timeoutCleanupCapability)
		request.CapabilityManifest[timeoutCleanupCapability] = capabilityDeclaration{
			Supported: true, MinimumProtocolVersion: protocolVersion, Version: timeoutCleanupVersion,
		}
	}
	// A cooperative workflow worker replays a cancellation delivered at an
	// open service call, which Native offers only to a worker that declares
	// nexus_cooperative_cancellation.
	offerNexusCancellation := cooperativeWorkflow && ad.ServerCapabilities.NexusCancellation
	if offerNexusCancellation {
		request.Capabilities = append(request.Capabilities, nexusCancellationCapability)
	}
	// Prepared local activities need a cooperative claim. The Server admits
	// each attempt before its callback runs, so a local activity can join a
	// cancellation scope or a parallel group.
	prepared := preparedLocalOffer(localActivities && cooperativeWorkflow, ad.ServerCapabilities.PreparedLocal,
		ad.ServerCapabilities.PreparedLocalGroups, ad.ServerCapabilities.PreparedLocalPolicies)
	if prepared != nil {
		request.Capabilities = append(request.Capabilities, preparedLocalCapability)
		request.CapabilityManifest[preparedLocalCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: protocolVersion}
		if prepared.groups {
			request.Capabilities = append(request.Capabilities, preparedLocalGroupsCapability)
			request.CapabilityManifest[preparedLocalGroupsCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: protocolVersion}
		}
		if len(prepared.policies) != 0 {
			request.Capabilities = append(request.Capabilities, preparedLocalPoliciesCapability)
			request.CapabilityManifest[preparedLocalPoliciesCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: protocolVersion}
		}
	}
	if workflowSlots > 0 {
		// Workflow replay keeps exception.causes on ActivityRetryScheduled
		// and ActivityFailed and presents it as ActivityError.Causes.
		request.Capabilities = append(request.Capabilities, failure.ReaderCapability)
	}
	// Prove lease requests with the registration token when the server
	// verifies it: a lease owner and attempt are visible to other workers.
	leaseToken := ad.ServerCapabilities.LeaseRegistrationToken.Supported &&
		ad.ServerCapabilities.LeaseRegistrationToken.Field == "registration_token"
	if leaseToken {
		request.Capabilities = append(request.Capabilities, "lease_registration_token")
	}
	// Ask for Avro JSON workflow-task responses only where the Server
	// advertises them, preferring version 2. The worker converts them back
	// to the stored binary frames.
	avroJSONFlag := avroJSONResponsesFlag(workflowSlots > 0 && httpClient.AvroJSON(),
		ad.ServerCapabilities.AvroJSONResponses, ad.ServerCapabilities.AvroJSONResponsesV2)
	if avroJSONFlag.name != "" {
		request.Capabilities = append(request.Capabilities, avroJSONFlag.name)
	}
	// Provisional activity delivery: the Server reserves an activity and
	// the worker admits it before the callback runs, or releases it while
	// stopping. Polls of registrations without the flag keep the claimed
	// attempt protocol, so it is offered wherever discovery advertises it.
	// Retry attempts carry the last heartbeat details of earlier attempts
	// only for a worker that declares activity_heartbeat_resume.
	heartbeatResume := activitySlots > 0 && heartbeatResumeAdvertised(ad.ServerCapabilities.HeartbeatResume)
	if heartbeatResume {
		request.Capabilities = append(request.Capabilities, heartbeatResumeCapability)
	}
	offerDelivery := activitySlots > 0 && activityDeliveryDescriptor(ad.ServerCapabilities.ActivityDelivery)
	if offerDelivery {
		request.Capabilities = append(request.Capabilities, activityDeliveryCapability)
	}
	// Avro JSON activity arguments exist only on provisional deliveries.
	argumentsFlag := avroJSONArgumentsFlag(offerDelivery && httpClient.AvroJSON(),
		ad.ServerCapabilities.AvroJSONArguments, ad.ServerCapabilities.AvroJSONArgumentsV2)
	if argumentsFlag.name != "" {
		request.Capabilities = append(request.Capabilities, argumentsFlag.name)
	}
	// Workflow code upserts the memo and search attributes only where the
	// Server advertises the commands. Native routes a run whose history has
	// such upserts only to workers that declare them.
	metadata := metadataCapabilities{
		memo:       workflowSlots > 0 && supportedDescriptor(ad.ServerCapabilities.MemoUpdates),
		attributes: workflowSlots > 0 && supportedDescriptor(ad.ServerCapabilities.TypedAttributes),
	}
	if metadata.memo {
		request.Capabilities = append(request.Capabilities, memoUpsertsCapability)
	}
	if metadata.attributes {
		request.Capabilities = append(request.Capabilities, typedAttributesCapability)
	}
	if workflowSlots > 0 {
		// Native acknowledges the entry with protocol 1.21, which the worker
		// sends only on the requests that carry a target build.
		request.CapabilityManifest[targetBuildCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: targetBuildProtocol}
	}
	// Workflow code receives message streams where the Server advertises
	// them. Their payloads are unprotected, so a worker with a Protector
	// doesn't offer them.
	messageStreams := workflowSlots > 0 && !protected && supportedDescriptor(ad.ServerCapabilities.MessageStreams)
	if messageStreams {
		request.Capabilities = append(request.Capabilities, messageStreamsCapability)
	}
	// A workflow worker registers each parallel group failure policy that
	// the Server advertises. Native routes a run whose history records a
	// policy only to a worker that registered it.
	var groupPolicies []string
	if workflowSlots > 0 {
		groupPolicies = advertisedGroupPolicies(ad.ServerCapabilities.GroupPolicies)
	}
	if len(groupPolicies) != 0 {
		request.Capabilities = append(request.Capabilities, groupPoliciesCapability)
		request.CapabilityManifest[groupPoliciesCapability] = capabilityDeclaration{
			Supported: true, Version: groupPoliciesVersion, Policies: &groupPolicies,
		}
	}
	offerTurns := workflowSlots > 0 && ad.ServerCapabilities.WorkflowTurns.supportsWorkflowTurns()
	if offerTurns {
		request.CapabilityManifest[workflowTurnsCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: workflowTurnsProtocol}
	}
	offerFlagReader := offerTurns && ad.ServerCapabilities.FlagReader.supportsWorkflowTurns()
	if offerFlagReader {
		request.CapabilityManifest[flagReaderCapability] = request.CapabilityManifest[workflowTurnsCapability]
	}
	offerChildInputs := offerTurns && ad.ServerCapabilities.ChildTurnInputs.supportsWorkflowTurns()
	if offerChildInputs {
		request.CapabilityManifest[childTurnInputCapability] = request.CapabilityManifest[workflowTurnsCapability]
	}
	// The turn reader accepts a service call's or external signal's outcome
	// as a recorded turn input and still infers the turn without one, so
	// whether Native acknowledges the offer doesn't change replay.
	if offerTurns && ad.ServerCapabilities.OutcomeTurnInputs.supportsWorkflowTurns() {
		request.CapabilityManifest[outcomeInputCapability] = request.CapabilityManifest[workflowTurnsCapability]
	}
	offerStaged := offerTurns && config.SupportedPatchIDs != nil && ad.ServerCapabilities.StagedPatches.supportsWorkflowTurns()
	if offerStaged {
		request.CapabilityManifest[stagedPatchesCapability] = capabilityDeclaration{Supported: true, MinimumProtocolVersion: workflowTurnsProtocol}
		request.SupportedPatchIDs = &config.SupportedPatchIDs
	}
	var response struct {
		Registered         bool     `json:"registered"`
		WorkerID           string   `json:"worker_id"`
		Namespace          string   `json:"namespace"`
		TaskQueue          string   `json:"task_queue"`
		Runtime            string   `json:"runtime"`
		Token              string   `json:"registration_token"`
		ProtocolVersion    string   `json:"protocol_version"`
		Capabilities       []string `json:"capabilities"`
		HeartbeatSeconds   int      `json:"heartbeat_interval_seconds"`
		ServerCapabilities struct {
			workerCancellationCapabilities
			workerSelectionCapabilities
			stickyCapabilities
			WorkflowTurns    capabilityDeclaration `json:"workflow_task_turns"`
			FlagReader       capabilityDeclaration `json:"sdk_behavior_flags_reader"`
			ChildTurnInputs  capabilityDeclaration `json:"plain_child_turn_inputs"`
			StagedPatches    capabilityDeclaration `json:"staged_workflow_patches"`
			TargetBuild      bool                  `json:"continue_as_new_target_build"`
			QueryTaskSlots   bool                  `json:"query_task_slot_reporting"`
			QueryTasks       bool                  `json:"query_tasks"`
			ValidationTasks  bool                  `json:"update_validation_tasks"`
			ProtectedSignals bool                  `json:"protected_signal_validation_v1"`
			ProtectedUpdates bool                  `json:"protected_update_tasks_v1"`
			FailureCauses    json.RawMessage       `json:"activity_failure_cause_chain"`
			AvroJSON         json.RawMessage       `json:"avro_json_workflow_task_responses_v1"`
			AvroJSONV2       json.RawMessage       `json:"avro_json_workflow_task_responses_v2"`
			ActivityDelivery json.RawMessage       `json:"activity_delivery_release_v1"`
			ArgumentsV1      json.RawMessage       `json:"avro_json_activity_arguments_v1"`
			ArgumentsV2      json.RawMessage       `json:"avro_json_activity_arguments_v2"`
		} `json:"server_capabilities"`
	}
	if err := httpClient.Request(ctx, operation, http.MethodPost, "/api/worker/register", protocolHeader, protocolVersion, request, &response); err != nil {
		return nil, err
	}
	if !response.Registered || response.WorkerID != config.WorkerID || response.TaskQueue != config.TaskQueue ||
		!strings.EqualFold(response.Namespace, httpClient.Namespace()) || response.Runtime != "go" || !registrationTokenPattern.MatchString(response.Token) {
		return nil, &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "invalid_registration_receipt"}
	}
	if leaseToken {
		httpClient.SetLeaseRegistrationToken(response.Token)
	}
	// Keep the Avro JSON responses token only when the reply confirms the
	// offered flag with its version. A reply that lists its capabilities
	// must list it.
	if avroJSONFlag.confirmed(response.ServerCapabilities.AvroJSON, response.ServerCapabilities.AvroJSONV2, response.Capabilities) {
		httpClient.SetAvroJSONResponseToken(response.Token)
	}
	// An older receipt can omit the cadence. Start a heartbeat only when
	// the registration supplies one within the supported range.
	var heartbeatEvery time.Duration
	if response.HeartbeatSeconds > 0 && response.HeartbeatSeconds <= 3600 {
		heartbeatEvery = time.Duration(response.HeartbeatSeconds) * time.Second
	}

	deliveryConfirmed := activityDeliveryConfirmed(offerDelivery, response.ServerCapabilities.ActivityDelivery, response.Capabilities)
	turnHistory := offerTurns && response.ProtocolVersion == workflowTurnsProtocol && response.ServerCapabilities.WorkflowTurns.supportsWorkflowTurns()
	// Child workflow options that need a capability are refused before
	// submission when the Server doesn't advertise it.
	children := childCapabilities{
		explicitID:     childExplicitIDAdvertised(ad.ServerCapabilities.ChildExplicitID),
		timeoutCleanup: timeoutCleanupAdvertised(ad.ServerCapabilities.TimeoutCleanup),
	}
	registered := &Registration{
		http: httpClient, refusedTokenTimeout: config.RefusedTokenTimeout, workerID: response.WorkerID, taskQueue: response.TaskQueue, pollTimeout: pollTimeout, token: response.Token,
		heartbeatEvery: heartbeatEvery,
		activities:     declaration.ActivityHandlers, workflows: declaration.WorkflowHandlers,
		queries:         declaration.QueryHandlers,
		signals:         declaration.SignalHandlers,
		updates:         declaration.UpdateHandlers,
		validators:      declaration.UpdateValidators,
		serveUpdates:    serveUpdates,
		anchorWaits:     ad.ServerCapabilities.ConditionDeadline,
		settleOnUpdate:  settleOnUpdate,
		turnHistory:     turnHistory,
		flagReader:      turnHistory && offerFlagReader && response.ServerCapabilities.FlagReader.supportsWorkflowTurns(),
		childTurnInputs: turnHistory && offerChildInputs && response.ServerCapabilities.ChildTurnInputs.supportsWorkflowTurns(),
		stagedPatches:   turnHistory && offerStaged && response.ServerCapabilities.StagedPatches.supportsWorkflowTurns(),
		timerSelection: ad.ServerCapabilities.supportsActivityTimerSelection() &&
			response.ServerCapabilities.supportsActivityTimerSelection(),
		selectionPairs: readSelectionPairs(ad.ServerCapabilities.SelectionMemberPairs).
			intersect(readSelectionPairs(response.ServerCapabilities.SelectionMemberPairs)),
		externalSignals: ad.ServerCapabilities.supportsExternalSignals() &&
			response.ServerCapabilities.supportsExternalSignals(),
		serviceOperations: ad.ServerCapabilities.supportsServiceOperations() &&
			response.ServerCapabilities.supportsServiceOperations(),
		metadata: metadata,
		targetBuild: workflowSlots > 0 && response.ServerCapabilities.TargetBuild &&
			(response.ProtocolVersion == targetBuildProtocol || turnHistory),
		children:             children,
		groupPolicies:        groupPolicies,
		patchIDs:             patchIDs,
		metrics:              config.Metrics,
		readyAge:             string(ad.ServerCapabilities.ClaimedTaskReadyAge) == "true",
		payloadLimits:        discovery.Limits,
		payloadCodec:         config.PayloadCodec,
		protectedSignals:     protectedSignals,
		protectedUpdates:     protectedUpdates,
		protectedQueries:     protectedQueries,
		workflowFingerprints: declaration.DefinitionFingerprints,
		namespace:            response.Namespace,
		externalPayload:      ad.ServerCapabilities.ExternalPayload,
		payloadStorage:       discovery.Namespace,
		offloadResults:       config.OffloadLargePayloads,
		localActivities:      localActivities,
		preparedLocal:        prepared,
		streamDirectives:     discovery.Capabilities.StreamDirectives,
		resultReferences:     serverAtLeast(discovery.Version, unprotectedResultReferences),
		observeActivity:      activitySlots > 0 && (cooperativeActivity || cooperativeWorkflow),
		workflowCancellation: cooperativeWorkflow,
		cancellationScopes:   cancellationScopes(cooperativeWorkflow, ad.ServerCapabilities.CancellationScopes),
		renewActivity:        activitySlots > 0 && ad.ServerCapabilities.ActivityLeaseRenewal,
		heartbeatResume:      heartbeatResume,
		activityDelivery:     deliveryConfirmed,
		avroJSONArguments: deliveryConfirmed && argumentsFlag.confirmed(response.ServerCapabilities.ArgumentsV1,
			response.ServerCapabilities.ArgumentsV2, response.Capabilities),
		failureCauses: activityFailureCauses(activitySlots, protected, response.ServerCapabilities.FailureCauses),
		activitySlot:  make(chan struct{}, activityCapacity), workflowSlot: make(chan struct{}, workflowCapacity),
		activityPoll: make(chan struct{}, 1), workflowPoll: make(chan struct{}, 1),
		querySlot:      querySlot,
		validationSlot: make(chan struct{}, 1),
		sendQuerySlots: request.QuerySlots > 0 && response.ServerCapabilities.QueryTaskSlots,
		warningAfter:   warningAfter, logger: logger, changedArguments: config.ChangedArguments,
	}
	// The Server answers a poll within the wait it asks for, so a poll that
	// takes much longer has lost its connection.
	registered.pollHTTP = httpClient.WithTimeoutIfUnlimited(time.Duration(registered.pollTimeoutSeconds())*time.Second + silentPollBudget)
	if pollTimeout != nil {
		registered.pollHTTP = registered.pollHTTP.WithMinimumTimeout(time.Duration(*pollTimeout)*time.Second + workerPollResponseBudget)
	}
	sessionsConfirmed := config.WorkerSessions && slices.Contains(response.Capabilities, workerSessionsCapability)
	for _, capability := range sessionCapabilities {
		sessionsConfirmed = sessionsConfirmed && slices.Contains(response.Capabilities, capability)
	}
	if sessionsConfirmed {
		registered.sessions = newWorkerSessions(sessionLimit)
	}
	registered.interceptors = slices.Clone(config.Interceptors)
	registered.messageStreams = messageStreams
	if offerSticky {
		// Use the cache only when the reply confirms both capabilities.
		// Without it the worker sends no sticky claim, so the Server never
		// routes the run's history as a suffix.
		if slices.Contains(response.Capabilities, stickyCapability) && slices.Contains(response.Capabilities, stickySuffixCapability) &&
			response.ServerCapabilities.stickyCapabilities.supported() {
			size := config.StickyCacheSize
			if size == 0 {
				size = defaultStickyCacheSize
			}
			registered.stickyBuild = config.BuildID
			if registered.stickyBuild == "" {
				// Native checks an unversioned worker's claims against its SDK version.
				registered.stickyBuild = sdkVersion()
			}
			registered.sticky = newStickyHistoryCache(size, registered.observeSticky)
		} else {
			logger.InfoContext(ctx, "Sticky execution is off: the registration reply did not confirm it", "worker_id", response.WorkerID)
		}
	}
	var capability tracewire.Capability
	if json.Unmarshal(ad.ServerCapabilities.Observability, &capability) == nil {
		if config.StartWorkflowTrace != nil && workflowSlots > 0 && capability.SupportsWorkflowClaims() {
			registered.workflowTrace = config.StartWorkflowTrace
		}
		registered.activityTrace = activitySlots > 0 && capability.SupportsActivityClaims()
		registered.traceCapability = capability
	}
	var registrationErr error
	if protected && response.Namespace != httpClient.Namespace() {
		registrationErr = httpClient.WrapError(operation, "protected_payload_namespace_mismatch", nil)
	} else if cooperativeWorkflow && (!supportsWorkerProtocol(response.ProtocolVersion) ||
		!slices.Contains(response.Capabilities, "cooperative_cancellation") ||
		!response.ServerCapabilities.supportsWorkflowCancellation(activitySlots > 0)) {
		registrationErr = &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "workflow_cancellation_registration_mismatch"}
	} else if config.WorkerSessions && !sessionsConfirmed {
		registrationErr = httpClient.WrapError(operation, "worker_sessions_registration_mismatch", nil)
	} else if offerFlagReader && !registered.flagReader {
		registrationErr = &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "sdk_behavior_flags_reader_registration_mismatch"}
	} else if protectedSignals && (!response.ServerCapabilities.ProtectedSignals ||
		!response.ServerCapabilities.ValidationTasks ||
		!slices.Contains(response.Capabilities, protectedSignalCapability) ||
		!slices.Contains(response.Capabilities, "update_validation_tasks")) {
		registrationErr = httpClient.WrapError(operation, "protected_signal_validation_registration_mismatch", nil)
	} else if protectedUpdates && (!response.ServerCapabilities.ProtectedUpdates ||
		!response.ServerCapabilities.ValidationTasks ||
		!slices.Contains(response.Capabilities, protectedUpdateCapability) ||
		!slices.Contains(response.Capabilities, "update_validation_tasks") ||
		!slices.Contains(response.Capabilities, "workflow_updates")) {
		registrationErr = httpClient.WrapError(operation, "protected_update_validation_registration_mismatch", nil)
	} else if protectedQueries && (!response.ServerCapabilities.QueryTasks ||
		!slices.Contains(response.Capabilities, protectedQueryCapability) ||
		!slices.Contains(response.Capabilities, "query_tasks")) {
		registrationErr = httpClient.WrapError(operation, "protected_query_registration_mismatch", nil)
	} else if len(registered.validators) > 0 && (!response.ServerCapabilities.ValidationTasks ||
		!slices.Contains(response.Capabilities, "update_validation_tasks")) {
		registrationErr = &transport.Error{Operation: operation, Endpoint: httpClient.Endpoint(), Code: "update_validation_registration_mismatch"}
	} else if config.OnRegistered != nil {
		names := HandlerTypes{Workflows: declaration.Workflows, Activities: declaration.Activities}
		registrationErr = notifyRegistration(config.OnRegistered, names)
	}
	if registrationErr != nil {
		closeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerDeregisterBudget)
		defer cancel()
		return nil, errors.Join(registrationErr, registered.Deregister(closeContext))
	}
	return registered, nil
}

func notifyRegistration(callback func(HandlerTypes), names HandlerTypes) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("worker registration callback panicked")
		}
	}()
	callback(names)
	return nil
}

func (r *Registration) pollTransport() *transport.HTTP {
	if r.pollHTTP == nil {
		return r.http
	}
	return r.pollHTTP
}

func (r *Registration) pollTimeoutSeconds() int {
	if r.pollTimeout == nil {
		return 1
	}
	return *r.pollTimeout
}

func supportsWorkerProtocol(version string) bool {
	majorText, minorText, found := strings.Cut(version, ".")
	if !found {
		return false
	}
	major, majorErr := strconv.ParseUint(majorText, 10, 32)
	minor, minorErr := strconv.ParseUint(minorText, 10, 32)
	return majorErr == nil && minorErr == nil && major == 1 && minor >= 20
}

// WorkerID returns the registered worker identity.
func (r *Registration) WorkerID() string {
	if r == nil {
		return ""
	}
	return r.workerID
}

// Deregister releases this incarnation's leases. Retrying uses the same fence.
func (r *Registration) Deregister(ctx context.Context) error {
	const operation = "deregister worker"
	if r == nil || r.http == nil || r.workflowSlot == nil || r.activitySlot == nil || r.querySlot == nil {
		return errors.New("worker is not registered")
	}
	r.closing.Store(true)
	for _, slots := range []chan struct{}{r.workflowSlot, r.activitySlot} {
		for range cap(slots) {
			if err := enterSlot(ctx, slots); err != nil {
				return err
			}
			defer func() { <-slots }()
		}
	}
	if r.sticky != nil {
		// No workflow task runs now, and a stopping worker keeps no history.
		r.sticky.clear("worker_shutdown")
	}
	if err := enterSlot(ctx, r.querySlot); err != nil {
		return err
	}
	defer func() { <-r.querySlot }()
	if r.validationSlot != nil {
		if err := enterSlot(ctx, r.validationSlot); err != nil {
			return err
		}
		defer func() { <-r.validationSlot }()
	}
	// No activity runs now. Close the sessions this worker holds, as
	// Native asks of a planned shutdown, so no activity waits for a holder
	// that has gone.
	r.closeWorkerSessions(ctx)
	path := "/api/worker/registrations/" + url.PathEscape(r.workerID) + "/deregister"
	body := struct {
		Token string `json:"registration_token"`
	}{Token: r.token}
	var response struct {
		WorkerID  string `json:"worker_id"`
		Outcome   string `json:"outcome"`
		Token     string `json:"registration_token"`
		Recovered *int   `json:"recovered_workflow_task_count"`
	}
	if err := r.http.Request(ctx, operation, http.MethodPost, path, protocolHeader, protocolVersion, body, &response); err != nil {
		return err
	}
	if response.WorkerID != r.workerID || response.Outcome != "deregistered" || response.Token != r.token ||
		response.Recovered == nil || *response.Recovered < 0 {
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

// cancellationScopes keeps the Server's cancellation_scopes block when the
// registration negotiated cooperative workflow cancellation and the block
// is the version 1 contract.
func cancellationScopes(cooperative bool, capability *cancellationScopeCapability) *cancellationScopeCapability {
	if !cooperative || !capability.usable() {
		return nil
	}
	return capability
}
