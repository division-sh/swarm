package apiv1

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	operatorread "github.com/division-sh/swarm/internal/operatorread"

	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/budgetspend"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
)

type Pinger interface {
	Ping(context.Context) error
}

type RunReadStore = operatorread.RunReader
type ObservabilityReadStore = operatorread.ObservabilityReader
type EntityReadStore = operatorread.EntityReader

type AgentIdentityResolver interface {
	ResolveOperatorAgentIdentity(context.Context, string, string, string) (agentidentity.Identity, error)
}

type AgentReadStore = operatorread.AgentReader
type ConversationReadStore = operatorread.ConversationReader
type AgentDeliveryLifecycleReadStore = operatorread.AgentDeliveryLifecycleReader
type AgentUsageReadStore = operatorread.AgentUsageReader

type healthPingResult struct {
	OK bool   `json:"ok"`
	TS string `json:"ts"`
}

type healthCheckResult struct {
	IngressPauseReason string                          `json:"ingress_pause_reason,omitempty"`
	RestartRequired    bool                            `json:"restart_required,omitempty"`
	Alive              bool                            `json:"alive"`
	Ready              bool                            `json:"ready"`
	DBOK               bool                            `json:"db_ok"`
	RuntimeOK          bool                            `json:"runtime_ok"`
	ExecutionPosture   executionposture.Posture        `json:"execution_posture"`
	Bundle             runtimecontracts.BundleIdentity `json:"bundle"`
}

type RuntimeIdentityResult struct {
	RuntimeInstanceID   string                          `json:"runtime_instance_id"`
	StartedAt           string                          `json:"started_at"`
	APIVersion          string                          `json:"api_version"`
	SupportedTransports []string                        `json:"supported_transports"`
	SourceArtifacts     []RuntimeSourceArtifactIdentity `json:"source_artifacts"`
}

type RuntimeSourceArtifactIdentity struct {
	BundleHash string `json:"bundle_hash"`
}

type runGetResult struct {
	Run              operatorread.RunHeader `json:"run"`
	RuntimeReadiness *RunRuntimeReadiness   `json:"runtime_readiness,omitempty"`
}

type RunRuntimeReadiness struct {
	Ready   bool                      `json:"ready"`
	Reason  string                    `json:"reason,omitempty"`
	Failure *runtimefailures.Envelope `json:"failure,omitempty"`
	Stage   string                    `json:"stage,omitempty"`
	Detail  string                    `json:"detail,omitempty"`
}

type runListResult struct {
	Runs       []operatorread.RunHeader `json:"runs"`
	NextCursor string                   `json:"next_cursor,omitempty"`
}

type runTraceListResult struct {
	Trace      []operatorread.RunDebugTraceRow `json:"trace"`
	NextCursor string                          `json:"next_cursor,omitempty"`
}

type runDiagnosis struct {
	Run              operatorread.RunHeader                      `json:"run"`
	RuntimeReadiness *RunRuntimeReadiness                        `json:"runtime_readiness,omitempty"`
	ObservedAt       *time.Time                                  `json:"observed_at,omitempty"`
	NextWakeAt       *time.Time                                  `json:"next_wake_at,omitempty"`
	OperationalState string                                      `json:"operational_state"`
	BlockingLayer    string                                      `json:"blocking_layer"`
	BlockingReason   string                                      `json:"blocking_reason"`
	Heuristics       []string                                    `json:"heuristics"`
	FailedDeliveries []operatorread.RunDebugFailureDelivery      `json:"failed_deliveries"`
	FanOut           fanoutobligation.RunSummary                 `json:"fan_out"`
	TestQuiescence   operatorread.RunTestQuiescence              `json:"test_quiescence"`
	Instances        []operatorread.RunInstanceOperationalStatus `json:"instances"`
	Attributions     []operatorread.RunTurnAttribution           `json:"attributions"`
	MonthlyBudget    []budgetspend.MonthlyScope                  `json:"monthly_budget_scopes,omitempty"`
}

var runListStatuses = map[string]struct{}{
	"live":      {},
	"running":   {},
	"paused":    {},
	"completed": {},
	"failed":    {},
	"cancelled": {},
}

func OperatorHealthHandlers(opts HealthHandlerOptions) map[string]MethodHandler {
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	ready := opts.Ready
	if ready == nil {
		ready = func() bool { return false }
	}
	return map[string]MethodHandler{
		"health.ping": func(context.Context, Request) (any, error) {
			return healthPingResult{OK: true, TS: now().UTC().Format(time.RFC3339Nano)}, nil
		},
		"health.check": func(ctx context.Context, _ Request) (any, error) {
			return operatorHealthSnapshot(ctx, ready, opts.Database, opts.Publication, opts.ExecutionPosture, opts.IngressStatus), nil
		},
	}
}

func OperatorRuntimeIdentityHandlers(opts RuntimeIdentityHandlerOptions) map[string]MethodHandler {
	return map[string]MethodHandler{
		"runtime.identity": func(context.Context, Request) (any, error) {
			identity := opts.Identity
			if strings.TrimSpace(identity.RuntimeInstanceID) == "" {
				return nil, fmt.Errorf("runtime identity is not configured")
			}
			if opts.Publication == nil {
				return nil, fmt.Errorf("runtime publication reader is not configured")
			}
			publication, err := opts.Publication.CurrentPublication()
			if err != nil {
				return nil, fmt.Errorf("read current runtime publication: %w", err)
			}
			identity.SourceArtifacts, err = runtimeSourceArtifactIdentities(publication)
			if err != nil {
				return nil, err
			}
			if identity.SupportedTransports == nil {
				identity.SupportedTransports = []string{}
			}
			if identity.SourceArtifacts == nil {
				identity.SourceArtifacts = []RuntimeSourceArtifactIdentity{}
			}
			return identity, nil
		},
	}
}

func runtimeSourceArtifactIdentities(publication runtime.RuntimeContextPublicationSnapshot) ([]RuntimeSourceArtifactIdentity, error) {
	identities := make([]RuntimeSourceArtifactIdentity, 0, len(publication.SourceArtifactFacts))
	seen := make(map[string]struct{}, len(publication.SourceArtifactFacts))
	for _, fact := range publication.SourceArtifactFacts {
		if err := fact.Validate(); err != nil {
			return nil, fmt.Errorf("runtime identity source artifact: %w", err)
		}
		bundleHash := fact.BundleHash()
		if _, exists := seen[bundleHash]; exists {
			return nil, fmt.Errorf("runtime identity has duplicate bundle_hash %s", bundleHash)
		}
		seen[bundleHash] = struct{}{}
		identities = append(identities, RuntimeSourceArtifactIdentity{BundleHash: bundleHash})
	}
	sort.Slice(identities, func(i, j int) bool { return identities[i].BundleHash < identities[j].BundleHash })
	return identities, nil
}

func OperatorRunReadHandlers(opts RunReadHandlerOptions) map[string]MethodHandler {
	return map[string]MethodHandler{
		"run.fan_out.list": runFanOutListHandler(opts),
		"run.get": func(ctx context.Context, req Request) (any, error) {
			runID := stringParam(req.Params, "run_id")
			header, err := loadRunHeaderWithClocks(ctx, opts.Runs, runID)
			if err != nil {
				return nil, err
			}
			readiness, err := readRunRuntimeReadiness(ctx, opts, header)
			if err != nil {
				return nil, err
			}
			return runGetResult{Run: header, RuntimeReadiness: readiness}, nil
		},
		"run.list": func(ctx context.Context, req Request) (any, error) {
			runs, err := requireRunReadStore(opts.Runs)
			if err != nil {
				return nil, err
			}
			listOpts, err := runHeaderListOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			headers, nextCursor, err := runs.ListRunHeaders(ctx, listOpts)
			if errors.Is(err, operatorread.ErrInvalidRunListCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid run list cursor"})
			}
			if err != nil {
				return nil, err
			}
			if headers == nil {
				headers = []operatorread.RunHeader{}
			}
			return runListResult{Runs: headers, NextCursor: nextCursor}, nil
		},
		"run.diagnose": func(ctx context.Context, req Request) (any, error) {
			runID := stringParam(req.Params, "run_id")
			runs, err := requireRunReadStore(opts.Runs)
			if err != nil {
				return nil, err
			}
			report, err := runs.LoadRunDebugReport(ctx, runID, operatorread.RunDebugQueryOptions{})
			if errors.Is(err, operatorread.ErrRunNotFound) {
				return nil, NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": runID})
			}
			if err != nil {
				return nil, err
			}
			status := operatorread.ProjectRunOperationalStatus(report)
			readiness, err := readRunRuntimeReadiness(ctx, opts, report.Header)
			if err != nil {
				return nil, err
			}
			if readiness != nil && !readiness.Ready {
				status.BlockingLayer, status.BlockingReason = "runtime_context", readiness.Reason
			}
			failedDeliveries := report.FailedDeliveries
			if failedDeliveries == nil {
				failedDeliveries = []operatorread.RunDebugFailureDelivery{}
			}
			var nextWakeAt, observedAt *time.Time
			if report.OperationalFacts != nil {
				nextWakeAt = report.OperationalFacts.NextWakeAt
				if !report.OperationalFacts.ObservedAt.IsZero() {
					observed := report.OperationalFacts.ObservedAt
					observedAt = &observed
				}
			}
			var monthlyBudget []budgetspend.MonthlyScope
			if opts.MonthlyBudget != nil {
				monthlyBudget, err = opts.MonthlyBudget(ctx, runID)
				if err != nil {
					return nil, err
				}
			}
			return runDiagnosis{
				Run:              report.Header,
				RuntimeReadiness: readiness,
				NextWakeAt:       nextWakeAt,
				ObservedAt:       observedAt,
				OperationalState: strings.TrimSpace(status.State),
				BlockingLayer:    strings.TrimSpace(status.BlockingLayer),
				BlockingReason:   strings.TrimSpace(status.BlockingReason),
				Heuristics:       status.Heuristics,
				FailedDeliveries: failedDeliveries,
				FanOut:           normalizeRunFanOut(report.FanOut),
				TestQuiescence:   report.TestQuiescence,
				Instances:        status.Instances,
				Attributions:     status.Attributions,
				MonthlyBudget:    monthlyBudget,
			}, nil
		},
	}
}

func readRunRuntimeReadiness(ctx context.Context, opts RunReadHandlerOptions, header operatorread.RunHeader) (*RunRuntimeReadiness, error) {
	if opts.RuntimeReadiness == nil || (header.Status != "running" && header.Status != "live") {
		return nil, nil
	}
	readiness, err := opts.RuntimeReadiness(ctx, header.RunID)
	if err != nil {
		return nil, err
	}
	return readiness, nil
}

func normalizeRunFanOut(value fanoutobligation.RunSummary) fanoutobligation.RunSummary {
	if value.BlockedIntents == nil {
		value.BlockedIntents = []fanoutobligation.BlockedIntentDiagnosis{}
	}
	return value
}

func requireRunReadStore(runs RunReadStore) (RunReadStore, error) {
	if runs == nil {
		return nil, fmt.Errorf("run read store is required")
	}
	return runs, nil
}

func requireObservabilityReadStore(reads ObservabilityReadStore) (ObservabilityReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("observability read store is required")
	}
	return reads, nil
}

func requireEntityReadStore(reads EntityReadStore) (EntityReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("entity read store is required")
	}
	return reads, nil
}

func requireAgentReadStore(reads AgentReadStore) (AgentReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("agent read store is required")
	}
	return reads, nil
}

func requireConversationReadStore(reads ConversationReadStore) (ConversationReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("conversation read store is required")
	}
	return reads, nil
}

func requireAgentDeliveryLifecycleReadStore(reads AgentDeliveryLifecycleReadStore) (AgentDeliveryLifecycleReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("agent delivery lifecycle read store is required")
	}
	return reads, nil
}

func requireAgentUsageReadStore(reads AgentUsageReadStore) (AgentUsageReadStore, error) {
	if reads == nil {
		return nil, fmt.Errorf("agent usage read store is required")
	}
	return reads, nil
}

func OperatorAgentConversationHandlers(opts AgentConversationHandlerOptions) map[string]MethodHandler {
	handlers := map[string]MethodHandler{}
	if opts.Agents != nil {
		handlers["agent.list"] = operatorAgentListHandler(opts)
		handlers["agent.get"] = operatorAgentGetHandler(opts)
		handlers["agent.diagnose"] = operatorAgentDiagnoseHandler(opts)
		handlers["agent.delivery_diagnostics"] = operatorAgentDeliveryDiagnosticsHandler(opts)
	}
	if opts.Conversations != nil {
		handlers["conversation.list"] = operatorConversationListHandler(opts)
		handlers["conversation.list_turns"] = operatorConversationListTurnsHandler(opts)
		handlers["conversation.get_turn"] = operatorConversationGetTurnHandler(opts)
	}
	if opts.DeliveryLifecycle != nil {
		handlers["agent.delivery_lifecycle"] = operatorAgentDeliveryLifecycleHandler(opts)
	}
	if opts.Usage != nil {
		handlers["agent.usage"] = operatorAgentUsageHandler(opts)
	}
	if len(handlers) == 0 {
		return nil
	}
	return handlers
}

func operatorAgentListHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentReadStore(opts.Agents)
		if err != nil {
			return nil, err
		}
		listOpts, err := operatorAgentListOptionsFromParams(req.Params)
		if err != nil {
			return nil, err
		}
		result, err := reads.ListOperatorAgents(ctx, listOpts)
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorAgentGetHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentReadStore(opts.Agents)
		if err != nil {
			return nil, err
		}
		agentID, err := requiredStringParam(req.Params, "agent_id")
		if err != nil {
			return nil, err
		}
		identity, err := resolveOperatorAgentIdentityParam(ctx, reads, req.Params, agentID)
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorAgent(ctx, identity)
		if errors.Is(err, operatorread.ErrAgentNotFound) {
			return nil, NewApplicationError(AgentNotFoundCode, false, map[string]any{"agent_id": agentID})
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorAgentDiagnoseHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentReadStore(opts.Agents)
		if err != nil {
			return nil, err
		}
		agentID, err := requiredStringParam(req.Params, "agent_id")
		if err != nil {
			return nil, err
		}
		identity, err := resolveOperatorAgentIdentityParam(ctx, reads, req.Params, agentID)
		if err != nil {
			return nil, err
		}
		queueLimit, err := boundedIntegerParam(req.Params, "queue_limit", 1, operatorread.MaxAgentDiagnosisQueueLimit)
		if err != nil {
			return nil, err
		}
		queueCursor, _, err := optionalStringParam(req.Params, "queue_cursor")
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorAgentDiagnosis(ctx, identity, operatorread.OperatorAgentDiagnosisOptions{
			QueueLimit:  queueLimit,
			QueueCursor: queueCursor,
		})
		if errors.Is(err, operatorread.ErrAgentNotFound) {
			return nil, NewApplicationError(AgentNotFoundCode, false, map[string]any{"agent_id": agentID})
		}
		if errors.Is(err, operatorread.ErrInvalidPendingAgentDeliveryCursor) {
			return nil, NewInvalidParamsError(map[string]any{"field": "queue_cursor", "reason": "invalid agent.diagnose queue cursor"})
		}
		if err != nil {
			return nil, err
		}
		if err := validateAgentDiagnosisResult(result); err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorAgentDeliveryDiagnosticsHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentReadStore(opts.Agents)
		if err != nil {
			return nil, err
		}
		agentID, err := requiredStringParam(req.Params, "agent_id")
		if err != nil {
			return nil, err
		}
		identity, err := resolveOperatorAgentIdentityParam(ctx, reads, req.Params, agentID)
		if err != nil {
			return nil, err
		}
		failureLimit, err := boundedIntegerParam(req.Params, "failure_limit", 1, operatorread.MaxAgentDeliveryDiagnosticsLimit)
		if err != nil {
			return nil, err
		}
		deadLetterLimit, err := boundedIntegerParam(req.Params, "dead_letter_limit", 1, operatorread.MaxAgentDeliveryDiagnosticsLimit)
		if err != nil {
			return nil, err
		}
		failureCursor, _, err := optionalStringParam(req.Params, "failure_cursor")
		if err != nil {
			return nil, err
		}
		deadLetterCursor, _, err := optionalStringParam(req.Params, "dead_letter_cursor")
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorAgentDeliveryDiagnostics(ctx, identity, operatorread.OperatorAgentDeliveryDiagnosticsOptions{
			FailureLimit:     failureLimit,
			FailureCursor:    failureCursor,
			DeadLetterLimit:  deadLetterLimit,
			DeadLetterCursor: deadLetterCursor,
		})
		if errors.Is(err, operatorread.ErrAgentNotFound) {
			return nil, NewApplicationError(AgentNotFoundCode, false, map[string]any{"agent_id": agentID})
		}
		var cursorErr operatorread.AgentDeliveryDiagnosticsCursorError
		if errors.As(err, &cursorErr) {
			field := strings.TrimSpace(cursorErr.Field)
			if field == "" {
				field = "cursor"
			}
			return nil, NewInvalidParamsError(map[string]any{"field": field, "reason": "invalid agent.delivery_diagnostics cursor"})
		}
		if err != nil {
			return nil, err
		}
		if err := validateAgentDeliveryDiagnosticsResult(result); err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorConversationListHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireConversationReadStore(opts.Conversations)
		if err != nil {
			return nil, err
		}
		listOpts, err := operatorConversationListOptionsFromParams(req.Params)
		if err != nil {
			return nil, err
		}
		if listOpts.AgentID != "" {
			agents, err := requireAgentReadStore(opts.Agents)
			if err != nil {
				return nil, err
			}
			identity, err := resolveOperatorAgentIdentityParam(ctx, agents, req.Params, listOpts.AgentID)
			if err != nil {
				return nil, err
			}
			listOpts.AgentID = identity.AgentID()
			listOpts.FlowInstance = identity.FlowInstance()
		}
		result, err := reads.ListOperatorConversations(ctx, listOpts)
		if errors.Is(err, operatorread.ErrInvalidConversationCursor) {
			return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid conversation list cursor"})
		}
		if paramErr := entityReadParamError(err); paramErr != nil {
			return nil, NewInvalidParamsError(map[string]any{"field": paramErr.Field, "reason": paramErr.Reason})
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorConversationListTurnsHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireConversationReadStore(opts.Conversations)
		if err != nil {
			return nil, err
		}
		sessionID, err := requiredStringParam(req.Params, "session_id")
		if err != nil {
			return nil, err
		}
		limit, err := boundedIntegerParam(req.Params, "limit", 1, 500)
		if err != nil {
			return nil, err
		}
		cursor, _, err := optionalStringParam(req.Params, "cursor")
		if err != nil {
			return nil, err
		}
		result, err := reads.ListOperatorConversationTurns(ctx, operatorread.OperatorConversationTurnListOptions{SessionID: sessionID, Limit: limit, Cursor: cursor})
		if errors.Is(err, operatorread.ErrSessionNotFound) {
			return nil, NewApplicationError(SessionNotFoundCode, false, map[string]any{"session_id": sessionID})
		}
		if errors.Is(err, operatorread.ErrInvalidConversationCursor) {
			return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid conversation turn cursor"})
		}
		if paramErr := entityReadParamError(err); paramErr != nil {
			return nil, NewInvalidParamsError(map[string]any{"field": paramErr.Field, "reason": paramErr.Reason})
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorConversationGetTurnHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireConversationReadStore(opts.Conversations)
		if err != nil {
			return nil, err
		}
		sessionID, err := requiredStringParam(req.Params, "session_id")
		if err != nil {
			return nil, err
		}
		turnID, err := requiredStringParam(req.Params, "turn_id")
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorPublicConversationTurn(ctx, sessionID, turnID)
		if errors.Is(err, operatorread.ErrSessionNotFound) {
			return nil, NewApplicationError(SessionNotFoundCode, false, map[string]any{"session_id": sessionID})
		}
		if errors.Is(err, operatorread.ErrTurnNotFound) {
			return nil, NewApplicationError(TurnNotFoundCode, false, map[string]any{"session_id": sessionID, "turn_id": turnID})
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorAgentUsageHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentUsageReadStore(opts.Usage)
		if err != nil {
			return nil, err
		}
		agentID, err := requiredStringParam(req.Params, "agent_id")
		if err != nil {
			return nil, err
		}
		identity, err := resolveOperatorAgentIdentityParam(ctx, reads, req.Params, agentID)
		if err != nil {
			return nil, err
		}
		usageOpts, err := operatorAgentUsageOptionsFromParams(req.Params)
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorAgentUsage(ctx, identity, usageOpts)
		if errors.Is(err, operatorread.ErrAgentNotFound) {
			return nil, NewApplicationError(AgentNotFoundCode, false, map[string]any{"agent_id": agentID})
		}
		if err != nil {
			return nil, err
		}
		if err := validateAgentUsageResult(result); err != nil {
			return nil, err
		}
		return result, nil
	}
}

func operatorAgentDeliveryLifecycleHandler(opts AgentConversationHandlerOptions) MethodHandler {
	return func(ctx context.Context, req Request) (any, error) {
		reads, err := requireAgentDeliveryLifecycleReadStore(opts.DeliveryLifecycle)
		if err != nil {
			return nil, err
		}
		agentID, err := requiredStringParam(req.Params, "agent_id")
		if err != nil {
			return nil, err
		}
		identity, err := resolveOperatorAgentIdentityParam(ctx, reads, req.Params, agentID)
		if err != nil {
			return nil, err
		}
		runID := identity.RunID
		statuses, _, err := optionalStringListParam(req.Params, "delivery_status")
		if err != nil {
			return nil, err
		}
		for _, status := range statuses {
			if _, ok := eventListDeliveryStatuses[status]; !ok {
				return nil, NewInvalidParamsError(map[string]any{"field": "delivery_status", "reason": "must contain only valid DeliveryStatus values"})
			}
		}
		limit, err := boundedIntegerParam(req.Params, "limit", 1, operatorread.MaxAgentDeliveryLifecycleLimit)
		if err != nil {
			return nil, err
		}
		cursor, _, err := optionalStringParam(req.Params, "cursor")
		if err != nil {
			return nil, err
		}
		result, err := reads.LoadOperatorAgentDeliveryLifecycle(ctx, identity, operatorread.OperatorAgentDeliveryLifecycleOptions{
			RunID:    runID,
			Statuses: statuses,
			Limit:    limit,
			Cursor:   cursor,
		})
		if errors.Is(err, operatorread.ErrAgentNotFound) {
			return nil, NewApplicationError(AgentNotFoundCode, false, map[string]any{"agent_id": agentID})
		}
		if errors.Is(err, operatorread.ErrInvalidAgentDeliveryLifecycleCursor) {
			return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid agent.delivery_lifecycle cursor"})
		}
		if errors.Is(err, operatorread.ErrInvalidAgentDeliveryLifecycleStatus) {
			return nil, NewInvalidParamsError(map[string]any{"field": "delivery_status", "reason": "must contain only valid DeliveryStatus values"})
		}
		if err != nil {
			return nil, err
		}
		if err := validateAgentDeliveryLifecycleListResult(result); err != nil {
			return nil, err
		}
		return result, nil
	}
}

func resolveOperatorAgentIdentityParam(ctx context.Context, resolver AgentIdentityResolver, params map[string]any, agentID string) (agentidentity.Identity, error) {
	runID, err := requiredStringParam(params, "run_id")
	if err != nil {
		return agentidentity.Identity{}, err
	}
	flowInstance, _, err := optionalStringParam(params, "flow_instance")
	if err != nil {
		return agentidentity.Identity{}, err
	}
	identity, err := resolver.ResolveOperatorAgentIdentity(ctx, runID, agentID, flowInstance)
	if errors.Is(err, operatorread.ErrAgentNotFound) {
		return agentidentity.Identity{}, NewApplicationError(AgentNotFoundCode, false, map[string]any{
			"run_id": runID, "agent_id": agentID, "flow_instance": flowInstance,
		})
	}
	if operatorread.IsAgentTargetAmbiguous(err) {
		return agentidentity.Identity{}, NewInvalidParamsError(map[string]any{
			"field":  "flow_instance",
			"reason": err.Error(),
		})
	}
	return identity, err
}

func validateAgentDiagnosisResult(item operatorread.OperatorAgentDiagnosis) error {
	if strings.TrimSpace(item.AgentID) == "" {
		return fmt.Errorf("agent.diagnose owner returned malformed result: agent_id is required")
	}
	if !validAgentDiagnosisStatus(item.Status) {
		return fmt.Errorf("agent.diagnose owner returned malformed result: status=%q is not a valid AgentStatus", item.Status)
	}
	if item.Queue.PendingCount < 0 {
		return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_count must be non-negative")
	}
	if item.Queue.OldestPendingAgeSeconds < 0 {
		return fmt.Errorf("agent.diagnose owner returned malformed result: queue.oldest_pending_age_seconds must be non-negative")
	}
	if item.Queue.PendingDeliveries == nil {
		return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries must be an array")
	}
	for i, detail := range item.Queue.PendingDeliveries {
		if strings.TrimSpace(detail.DeliveryID) == "" {
			return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries[%d].delivery_id is required", i)
		}
		if strings.TrimSpace(detail.EventID) == "" {
			return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries[%d].event_id is required", i)
		}
		if strings.TrimSpace(detail.EventName) == "" {
			return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries[%d].event_name is required", i)
		}
		if detail.EnqueuedAt.IsZero() {
			return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries[%d].enqueued_at is required", i)
		}
		if detail.Attempts < 0 {
			return fmt.Errorf("agent.diagnose owner returned malformed result: queue.pending_deliveries[%d].attempts must be non-negative", i)
		}
	}
	if item.DeliveryLifecycle != nil {
		if !validAgentDeliveryLifecycleState(item.DeliveryLifecycle.State) {
			return fmt.Errorf("agent.diagnose owner returned malformed result: delivery_lifecycle.state=%q is not valid", item.DeliveryLifecycle.State)
		}
		if strings.TrimSpace(item.DeliveryLifecycle.BlockingLayer) == "" {
			return fmt.Errorf("agent.diagnose owner returned malformed result: delivery_lifecycle.blocking_layer is required")
		}
	}
	if err := validateAgentDiagnosisActiveResult(item.Active); err != nil {
		return err
	}
	if err := validateAgentDiagnosisRuntimeStateResult(item.RuntimeState); err != nil {
		return err
	}
	if err := validateAgentDiagnosisLastToolOutcomeResult(item.LastToolOutcome); err != nil {
		return err
	}
	if item.LastToolOutcome != nil {
		if item.Active == nil {
			return fmt.Errorf("agent.diagnose owner returned malformed result: last_tool_outcome requires active selected-turn evidence")
		}
		activeTurnID := strings.TrimSpace(item.Active.TurnID)
		lastToolTurnID := strings.TrimSpace(item.LastToolOutcome.TurnID)
		if activeTurnID != lastToolTurnID {
			return fmt.Errorf("agent.diagnose owner returned malformed result: last_tool_outcome.turn_id %q must match active.turn_id %q", lastToolTurnID, activeTurnID)
		}
	}
	return nil
}

func validateAgentDeliveryDiagnosticsResult(item operatorread.OperatorAgentDeliveryDiagnostics) error {
	if strings.TrimSpace(item.AgentID) == "" {
		return fmt.Errorf("agent.delivery_diagnostics owner returned malformed result: agent_id is required")
	}
	if item.Summary.Failures24h < 0 {
		return fmt.Errorf("agent.delivery_diagnostics owner returned malformed result: summary.failures_24h must be non-negative")
	}
	if item.Summary.DeadLetters24h < 0 {
		return fmt.Errorf("agent.delivery_diagnostics owner returned malformed result: summary.dead_letters_24h must be non-negative")
	}
	if item.Failures == nil {
		return fmt.Errorf("agent.delivery_diagnostics owner returned malformed result: failures must be an array")
	}
	for i, failure := range item.Failures {
		if err := validateAgentDeliveryFailureResult(failure, i); err != nil {
			return err
		}
	}
	if item.DeadLetters == nil {
		return fmt.Errorf("agent.delivery_diagnostics owner returned malformed result: dead_letters must be an array")
	}
	for i, deadLetter := range item.DeadLetters {
		if err := validateAgentDeadLetterDeliveryResult(deadLetter, i); err != nil {
			return err
		}
	}
	return nil
}

func validateAgentDeliveryLifecycleListResult(item operatorread.OperatorAgentDeliveryLifecycleList) error {
	if strings.TrimSpace(item.AgentID) == "" {
		return fmt.Errorf("agent.delivery_lifecycle owner returned malformed result: agent_id is required")
	}
	if item.Deliveries == nil {
		return fmt.Errorf("agent.delivery_lifecycle owner returned malformed result: deliveries must be an array")
	}
	for i, delivery := range item.Deliveries {
		if err := validateAgentDeliveryLifecycleRowResult(delivery, i); err != nil {
			return err
		}
	}
	return nil
}

func validateAgentDeliveryLifecycleRowResult(item operatorread.OperatorAgentDeliveryLifecycleRow, index int) error {
	prefix := fmt.Sprintf("agent.delivery_lifecycle owner returned malformed result: deliveries[%d]", index)
	if strings.TrimSpace(item.DeliveryID) == "" {
		return fmt.Errorf("%s.delivery_id is required", prefix)
	}
	if strings.TrimSpace(item.EventID) == "" {
		return fmt.Errorf("%s.event_id is required", prefix)
	}
	if strings.TrimSpace(item.EventName) == "" {
		return fmt.Errorf("%s.event_name is required", prefix)
	}
	if _, ok := eventListDeliveryStatuses[strings.TrimSpace(item.Status)]; !ok {
		return fmt.Errorf("%s.status=%q is not a valid DeliveryStatus", prefix, item.Status)
	}
	if item.RetryCount < 0 {
		return fmt.Errorf("%s.retry_count must be non-negative", prefix)
	}
	if item.DeliveryCreatedAt.IsZero() {
		return fmt.Errorf("%s.delivery_created_at is required", prefix)
	}
	return nil
}

func validateAgentUsageResult(item operatorread.OperatorAgentUsage) error {
	if strings.TrimSpace(item.AgentID) == "" {
		return fmt.Errorf("agent.usage owner returned malformed result: agent_id is required")
	}
	if item.Window.Since != nil && item.Window.Until != nil && !item.Window.Since.Before(*item.Window.Until) {
		return fmt.Errorf("agent.usage owner returned malformed result: window.until must be after window.since")
	}
	if err := validateAgentUsageTotals("usage.exact", item.Usage.Exact); err != nil {
		return err
	}
	if err := validateAgentUsageTotals("usage.estimated", item.Usage.Estimated); err != nil {
		return err
	}
	if item.Breakdown == nil {
		return fmt.Errorf("agent.usage owner returned malformed result: breakdown must be an array")
	}
	for i, row := range item.Breakdown {
		prefix := fmt.Sprintf("breakdown[%d]", i)
		if row.ExecutionMode != "live" && row.ExecutionMode != "mock" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.execution_mode=%q is invalid", prefix, row.ExecutionMode)
		}
		if strings.TrimSpace(row.CostDisplay) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.cost_display is required", prefix)
		}
		switch row.UsageAccounting {
		case operatorread.AgentUsageAccountingExact, operatorread.AgentUsageAccountingEstimated:
		default:
			return fmt.Errorf("agent.usage owner returned malformed result: %s.usage_accounting=%q is invalid", prefix, row.UsageAccounting)
		}
		if strings.TrimSpace(row.InvocationType) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.invocation_type is required", prefix)
		}
		if strings.TrimSpace(row.Model) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.model is required", prefix)
		}
		if strings.TrimSpace(row.ModelAlias) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.model_alias is required", prefix)
		}
		if strings.TrimSpace(row.BackendProfile) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.backend_profile is required", prefix)
		}
		if strings.TrimSpace(row.Provider) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.provider is required", prefix)
		}
		if strings.TrimSpace(row.Transport) == "" {
			return fmt.Errorf("agent.usage owner returned malformed result: %s.transport is required", prefix)
		}
		if row.CompletionEvidence != nil {
			request := runtimeeffects.CompletionRequest{RequestedModel: row.Model, ModelAlias: row.ModelAlias, BackendProfile: row.BackendProfile, Provider: row.Provider, Transport: row.Transport}
			if err := row.CompletionEvidence.ValidateRequest(request, row.ResolvedModel); err != nil || row.CostProvenance != row.CompletionEvidence.CostProvenance {
				return fmt.Errorf("agent.usage owner returned malformed completion evidence: %s: %v", prefix, err)
			}
		}
		if err := validateAgentUsageTotals(prefix+".totals", row.Totals); err != nil {
			return err
		}
	}
	return nil
}

func validateAgentUsageTotals(path string, totals operatorread.OperatorAgentUsageTotals) error {
	if totals.LedgerEntries < 0 {
		return fmt.Errorf("agent.usage owner returned malformed result: %s.ledger_entries must be non-negative", path)
	}
	if totals.InputTokens < 0 {
		return fmt.Errorf("agent.usage owner returned malformed result: %s.input_tokens must be non-negative", path)
	}
	if totals.OutputTokens < 0 {
		return fmt.Errorf("agent.usage owner returned malformed result: %s.output_tokens must be non-negative", path)
	}
	for _, cost := range []float64{totals.CostUSD, totals.EstimatedCostUSD, totals.ProviderReportedCostUSD, totals.ReservationExhaustionUSD, totals.UnattributedCostUSD} {
		if cost < 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
			return fmt.Errorf("agent.usage owner returned malformed result: %s costs must be finite and non-negative", path)
		}
	}
	return nil
}

func validateAgentDeliveryFailureResult(item operatorread.OperatorAgentDeliveryFailure, index int) error {
	prefix := fmt.Sprintf("agent.delivery_diagnostics owner returned malformed result: failures[%d]", index)
	if strings.TrimSpace(item.DeliveryID) == "" {
		return fmt.Errorf("%s.delivery_id is required", prefix)
	}
	if strings.TrimSpace(item.EventID) == "" {
		return fmt.Errorf("%s.event_id is required", prefix)
	}
	if strings.TrimSpace(item.EventName) == "" {
		return fmt.Errorf("%s.event_name is required", prefix)
	}
	if strings.TrimSpace(item.Status) != "failed" {
		return fmt.Errorf("%s.status must be failed", prefix)
	}
	if item.RetryCount < 0 {
		return fmt.Errorf("%s.retry_count must be non-negative", prefix)
	}
	if item.OccurredAt.IsZero() {
		return fmt.Errorf("%s.occurred_at is required", prefix)
	}
	return nil
}

func validateAgentDeadLetterDeliveryResult(item operatorread.OperatorAgentDeadLetterDelivery, index int) error {
	prefix := fmt.Sprintf("agent.delivery_diagnostics owner returned malformed result: dead_letters[%d]", index)
	if strings.TrimSpace(item.DeliveryID) == "" {
		return fmt.Errorf("%s.delivery_id is required", prefix)
	}
	if strings.TrimSpace(item.EventID) == "" {
		return fmt.Errorf("%s.event_id is required", prefix)
	}
	if strings.TrimSpace(item.EventName) == "" {
		return fmt.Errorf("%s.event_name is required", prefix)
	}
	if strings.TrimSpace(item.Status) != "dead_letter" {
		return fmt.Errorf("%s.status must be dead_letter", prefix)
	}
	if item.RetryCount < 0 {
		return fmt.Errorf("%s.retry_count must be non-negative", prefix)
	}
	if item.OccurredAt.IsZero() {
		return fmt.Errorf("%s.occurred_at is required", prefix)
	}
	if len(item.DeadLetterRecords) == 0 {
		return fmt.Errorf("%s.dead_letter_records must contain at least one record", prefix)
	}
	for i, record := range item.DeadLetterRecords {
		recordPrefix := fmt.Sprintf("%s.dead_letter_records[%d]", prefix, i)
		if strings.TrimSpace(record.DeadLetterID) == "" {
			return fmt.Errorf("%s.dead_letter_id is required", recordPrefix)
		}
		if err := runtimefailures.ValidateEnvelope(record.Failure); err != nil {
			return fmt.Errorf("%s.failure is invalid: %w", recordPrefix, err)
		}
		if record.RetryCount < 0 {
			return fmt.Errorf("%s.retry_count must be non-negative", recordPrefix)
		}
		if record.ChainDepth < 0 {
			return fmt.Errorf("%s.chain_depth must be non-negative", recordPrefix)
		}
		if record.CreatedAt.IsZero() {
			return fmt.Errorf("%s.created_at is required", recordPrefix)
		}
	}
	return nil
}

func validateAgentDiagnosisActiveResult(item *operatorread.OperatorAgentDiagnosisActive) error {
	if item == nil {
		return nil
	}
	if strings.TrimSpace(item.TurnID) == "" {
		return fmt.Errorf("agent.diagnose owner returned malformed result: active.turn_id is required")
	}
	return nil
}

func validateAgentDiagnosisRuntimeStateResult(item *operatorread.OperatorAgentDiagnosisRuntimeState) error {
	if item == nil {
		return nil
	}
	if item.Watchdog == nil {
		return fmt.Errorf("agent.diagnose owner returned malformed result: runtime_state.watchdog is required")
	}
	watchdog := operatorread.ConversationRuntimeWatchdogDescriptor{
		State:         strings.TrimSpace(item.Watchdog.State),
		BlockingLayer: strings.TrimSpace(item.Watchdog.BlockingLayer),
		Action:        strings.TrimSpace(item.Watchdog.Action),
		Outcome:       strings.TrimSpace(item.Watchdog.Outcome),
		LastOutputAt:  strings.TrimSpace(item.Watchdog.LastOutputAt),
		RecordedAt:    strings.TrimSpace(item.Watchdog.RecordedAt),
	}
	if err := operatorread.ValidateConversationRuntimeWatchdogDescriptor(watchdog); err != nil {
		return fmt.Errorf("agent.diagnose owner returned malformed result: runtime_state.watchdog is invalid: %w", err)
	}
	return nil
}

func validateAgentDiagnosisLastToolOutcomeResult(item *operatorread.OperatorAgentLastToolOutcome) error {
	if item == nil {
		return nil
	}
	if strings.TrimSpace(item.TurnID) == "" {
		return fmt.Errorf("agent.diagnose owner returned malformed result: last_tool_outcome.turn_id is required")
	}
	if strings.TrimSpace(item.ToolName) == "" {
		return fmt.Errorf("agent.diagnose owner returned malformed result: last_tool_outcome.tool_name is required")
	}
	return nil
}

func validAgentDiagnosisStatus(status string) bool {
	switch strings.TrimSpace(status) {
	case "idle", "running", "paused", "failed", "terminated":
		return true
	default:
		return false
	}
}

func validAgentDeliveryLifecycleState(state string) bool {
	switch strings.TrimSpace(state) {
	case "queued", "launching", "active", "retrying", "exhausted":
		return true
	default:
		return false
	}
}

func OperatorEntityHandlers(opts EntityHandlerOptions) map[string]MethodHandler {
	if opts.Entities == nil {
		return nil
	}
	return map[string]MethodHandler{
		"entity.list": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireEntityReadStore(opts.Entities)
			if err != nil {
				return nil, err
			}
			listOpts, err := operatorEntityListOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			result, err := reads.ListOperatorEntities(ctx, listOpts)
			if errors.Is(err, operatorread.ErrInvalidEntityCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid entity list cursor"})
			}
			if paramErr := entityReadParamError(err); paramErr != nil {
				return nil, NewInvalidParamsError(map[string]any{"field": paramErr.Field, "reason": paramErr.Reason})
			}
			if err != nil {
				return nil, err
			}
			return result, nil
		},
		"entity.get": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireEntityReadStore(opts.Entities)
			if err != nil {
				return nil, err
			}
			entityID := stringParam(req.Params, "entity_id")
			runID, _, err := optionalStringParam(req.Params, "run_id")
			if err != nil {
				return nil, err
			}
			var entity operatorread.OperatorEntityFull
			if raw, present := req.Params["iter"]; present {
				life, valid := integerParam(raw)
				if !valid || life <= 0 {
					return nil, NewInvalidParamsError(map[string]any{"field": "iter", "reason": "must be a positive integer"})
				}
				lifeReads, ok := reads.(operatorread.EntityLifeReader)
				if !ok {
					return nil, fmt.Errorf("entity life read owner is unavailable")
				}
				entity, err = lifeReads.LoadOperatorEntityAtLife(ctx, entityID, runID, int64(life))
			} else {
				entity, err = reads.LoadOperatorEntity(ctx, entityID, runID)
			}
			if errors.Is(err, operatorread.ErrEntityNotFound) {
				return nil, NewApplicationError(EntityNotFoundCode, false, map[string]any{"entity_id": entityID})
			}
			if errors.Is(err, operatorread.ErrAmbiguousEntityRunID) {
				return nil, NewInvalidParamsError(map[string]any{"field": "run_id", "reason": "required when entity_id exists in multiple runs"})
			}
			if paramErr := entityReadParamError(err); paramErr != nil {
				return nil, NewInvalidParamsError(map[string]any{"field": paramErr.Field, "reason": paramErr.Reason})
			}
			if err != nil {
				return nil, err
			}
			return entity, nil
		},
		"entity.aggregate": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireEntityReadStore(opts.Entities)
			if err != nil {
				return nil, err
			}
			aggregateOpts, err := operatorEntityAggregateOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			result, err := reads.AggregateOperatorEntities(ctx, aggregateOpts)
			if paramErr := entityReadParamError(err); paramErr != nil {
				return nil, NewInvalidParamsError(map[string]any{"field": paramErr.Field, "reason": paramErr.Reason})
			}
			if err != nil {
				return nil, err
			}
			return result, nil
		},
	}
}

func OperatorObservabilityHandlers(opts ObservabilityHandlerOptions) map[string]MethodHandler {
	if opts.Observability == nil {
		return nil
	}
	return map[string]MethodHandler{
		"run.trace": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireObservabilityReadStore(opts.Observability)
			if err != nil {
				return nil, err
			}
			runID := stringParam(req.Params, "run_id")
			limit, err := boundedIntegerParam(req.Params, "limit", 1, 2000)
			if err != nil {
				return nil, err
			}
			cursor, _, err := optionalStringParam(req.Params, "cursor")
			if err != nil {
				return nil, err
			}
			since, err := timestampParam(req.Params, "since")
			if err != nil {
				return nil, err
			}
			until, err := timestampParam(req.Params, "until")
			if err != nil {
				return nil, err
			}
			if since != nil && until != nil && since.After(*until) {
				return nil, NewInvalidParamsError(map[string]any{"field": "until", "reason": "must be at or after since"})
			}
			filter, err := runTraceFilterParam(req.Params)
			if err != nil {
				return nil, err
			}
			includeInternal, err := optionalBoolParam(req.Params, "include_internal", false)
			if err != nil {
				return nil, err
			}
			rows, nextCursor, err := reads.LoadRunDebugTracePage(ctx, runID, operatorread.RunDebugTraceQueryOptions{
				Limit:              limit,
				Cursor:             cursor,
				Since:              since,
				Until:              until,
				Filter:             filter,
				ExcludeRuntimeLogs: !includeInternal,
			})
			if errors.Is(err, operatorread.ErrRunNotFound) {
				return nil, NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": runID})
			}
			if errors.Is(err, operatorread.ErrInvalidObservabilityCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid run trace cursor"})
			}
			if err != nil {
				return nil, err
			}
			if rows == nil {
				rows = []operatorread.RunDebugTraceRow{}
			}
			return runTraceListResult{Trace: rows, NextCursor: nextCursor}, nil
		},
		"event.list": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireObservabilityReadStore(opts.Observability)
			if err != nil {
				return nil, err
			}
			listOpts, err := operatorEventListOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			result, err := reads.ListOperatorEvents(ctx, listOpts)
			if errors.Is(err, operatorread.ErrInvalidObservabilityCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid event list cursor"})
			}
			if err != nil {
				return nil, err
			}
			return result, nil
		},
		"event.get": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireObservabilityReadStore(opts.Observability)
			if err != nil {
				return nil, err
			}
			eventID := stringParam(req.Params, "event_id")
			event, err := reads.LoadOperatorEvent(ctx, eventID)
			if errors.Is(err, operatorread.ErrEventNotFound) {
				return nil, NewApplicationError(EventNotFoundCode, false, map[string]any{"event_id": eventID})
			}
			if err != nil {
				return nil, err
			}
			return event, nil
		},
		"runtime.logs": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireObservabilityReadStore(opts.Observability)
			if err != nil {
				return nil, err
			}
			listOpts, err := operatorRuntimeLogListOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			result, err := reads.ListOperatorRuntimeLogs(ctx, listOpts)
			if errors.Is(err, operatorread.ErrInvalidObservabilityCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid runtime log cursor"})
			}
			if err != nil {
				return nil, err
			}
			return result, nil
		},
		"runtime.incidents": func(ctx context.Context, req Request) (any, error) {
			reads, err := requireObservabilityReadStore(opts.Observability)
			if err != nil {
				return nil, err
			}
			listOpts, err := operatorRuntimeIncidentListOptionsFromParams(req.Params)
			if err != nil {
				return nil, err
			}
			result, err := reads.ListOperatorRuntimeIncidents(ctx, listOpts)
			if errors.Is(err, operatorread.ErrInvalidObservabilityCursor) {
				return nil, NewInvalidParamsError(map[string]any{"field": "cursor", "reason": "invalid runtime incident cursor"})
			}
			if err != nil {
				return nil, err
			}
			return result, nil
		},
	}
}

func operatorEntityListOptionsFromParams(params map[string]any) (operatorread.OperatorEntityListOptions, error) {
	if _, retired := params["type"]; retired {
		return operatorread.OperatorEntityListOptions{}, NewInvalidParamsError(map[string]any{"field": "type", "reason": "entity type filters are retired; use flow"})
	}
	out := operatorread.OperatorEntityListOptions{}
	var err error
	if out.RunID, _, err = optionalStringParam(params, "run_id"); err != nil {
		return operatorread.OperatorEntityListOptions{}, err
	}
	if out.Flow, _, err = optionalStringParam(params, "flow"); err != nil {
		return operatorread.OperatorEntityListOptions{}, err
	}
	if out.CurrentState, _, err = optionalStringParam(params, "current_state"); err != nil {
		return operatorread.OperatorEntityListOptions{}, err
	}
	if out.Cursor, _, err = optionalStringParam(params, "cursor"); err != nil {
		return operatorread.OperatorEntityListOptions{}, err
	}
	if raw, ok := params["limit"]; ok && !isEmptyParam(raw) {
		limit, ok := integerParam(raw)
		if !ok || limit < 1 || limit > 500 {
			return operatorread.OperatorEntityListOptions{}, NewInvalidParamsError(map[string]any{"field": "limit", "reason": "must be an integer from 1 to 500"})
		}
		out.Limit = limit
	}
	return out, nil
}

func operatorEntityAggregateOptionsFromParams(params map[string]any) (operatorread.OperatorEntityAggregateOptions, error) {
	if _, retired := params["type"]; retired {
		return operatorread.OperatorEntityAggregateOptions{}, NewInvalidParamsError(map[string]any{"field": "type", "reason": "entity type filters are retired; use group_by flow"})
	}
	out := operatorread.OperatorEntityAggregateOptions{}
	var err error
	if out.RunID, _, err = optionalStringParam(params, "run_id"); err != nil {
		return operatorread.OperatorEntityAggregateOptions{}, err
	}
	if out.GroupBy, _, err = optionalStringParam(params, "group_by"); err != nil {
		return operatorread.OperatorEntityAggregateOptions{}, err
	}
	return out, nil
}

func operatorAgentListOptionsFromParams(params map[string]any) (operatorread.OperatorAgentListOptions, error) {
	out := operatorread.OperatorAgentListOptions{}
	var err error
	if out.Flow, _, err = optionalStringParam(params, "flow"); err != nil {
		return operatorread.OperatorAgentListOptions{}, err
	}
	if out.Role, _, err = optionalStringParam(params, "role"); err != nil {
		return operatorread.OperatorAgentListOptions{}, err
	}
	return out, nil
}

func operatorAgentUsageOptionsFromParams(params map[string]any) (operatorread.OperatorAgentUsageOptions, error) {
	out := operatorread.OperatorAgentUsageOptions{}
	var err error
	if out.Since, err = timestampParam(params, "since"); err != nil {
		return operatorread.OperatorAgentUsageOptions{}, err
	}
	if out.Until, err = timestampParam(params, "until"); err != nil {
		return operatorread.OperatorAgentUsageOptions{}, err
	}
	if out.Since != nil && out.Until != nil && !out.Since.Before(*out.Until) {
		return operatorread.OperatorAgentUsageOptions{}, NewInvalidParamsError(map[string]any{"field": "until", "reason": "must be after since"})
	}
	return out, nil
}

func operatorConversationListOptionsFromParams(params map[string]any) (operatorread.OperatorConversationListOptions, error) {
	out := operatorread.OperatorConversationListOptions{}
	var err error
	if out.AgentID, _, err = optionalStringParam(params, "agent_id"); err != nil {
		return operatorread.OperatorConversationListOptions{}, err
	}
	if out.FlowInstance, _, err = optionalStringParam(params, "flow_instance"); err != nil {
		return operatorread.OperatorConversationListOptions{}, err
	}
	if out.FlowInstance != "" && out.AgentID == "" {
		return operatorread.OperatorConversationListOptions{}, NewInvalidParamsError(map[string]any{"field": "flow_instance", "reason": "requires agent_id"})
	}
	if out.RunID, _, err = optionalStringParam(params, "run_id"); err != nil {
		return operatorread.OperatorConversationListOptions{}, err
	}
	if out.Cursor, _, err = optionalStringParam(params, "cursor"); err != nil {
		return operatorread.OperatorConversationListOptions{}, err
	}
	if raw, ok := params["limit"]; ok && !isEmptyParam(raw) {
		limit, ok := integerParam(raw)
		if !ok || limit < 1 || limit > 500 {
			return operatorread.OperatorConversationListOptions{}, NewInvalidParamsError(map[string]any{"field": "limit", "reason": "must be an integer from 1 to 500"})
		}
		out.Limit = limit
	}
	return out, nil
}

func entityReadParamError(err error) *operatorread.EntityReadParamError {
	if err == nil {
		return nil
	}
	var paramErr *operatorread.EntityReadParamError
	if errors.As(err, &paramErr) {
		return paramErr
	}
	return nil
}

func operatorEventListOptionsFromParams(params map[string]any) (operatorread.OperatorEventListOptions, error) {
	out := operatorread.OperatorEventListOptions{}
	filter, err := eventListFilterParam(params)
	if err != nil {
		return operatorread.OperatorEventListOptions{}, err
	}
	rawFilter, _ := params["filter"].(map[string]any)
	_, runSupplied := rawFilter["run_id"]
	if runSupplied || filter.HasDeadLetter == nil || !*filter.HasDeadLetter {
		if err := requireEventListRunScope(filter); err != nil {
			return operatorread.OperatorEventListOptions{}, err
		}
	}
	out.Filter = filter
	limit, err := boundedIntegerParam(params, "limit", 1, 1000)
	if err != nil {
		return operatorread.OperatorEventListOptions{}, err
	}
	out.Limit = limit
	cursor, _, err := optionalStringParam(params, "cursor")
	if err != nil {
		return operatorread.OperatorEventListOptions{}, err
	}
	out.Cursor = cursor
	if out.Since, err = timestampParam(params, "since"); err != nil {
		return operatorread.OperatorEventListOptions{}, err
	}
	if out.Until, err = timestampParam(params, "until"); err != nil {
		return operatorread.OperatorEventListOptions{}, err
	}
	return out, nil
}

func eventListFilterParam(params map[string]any) (operatorread.OperatorEventListFilter, error) {
	raw, ok := params["filter"]
	if !ok || isEmptyParam(raw) {
		return operatorread.OperatorEventListFilter{}, nil
	}
	filter, ok := raw.(map[string]any)
	if !ok {
		return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter", "reason": "must be an object"})
	}
	for name := range filter {
		if _, ok := eventListFilterFields[name]; !ok {
			return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter." + name, "reason": "unknown parameter"})
		}
	}
	out := operatorread.OperatorEventListFilter{}
	var err error
	if out.RunID, _, err = optionalStringParam(filter, "run_id"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.RunID != "" && !opaqueIDPattern.MatchString(out.RunID) {
		return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.run_id", "reason": "must match OpaqueId pattern"})
	}
	if out.EntityID, _, err = optionalStringParam(filter, "entity_id"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.EntityID != "" && !opaqueIDPattern.MatchString(out.EntityID) {
		return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.entity_id", "reason": "must match OpaqueId pattern"})
	}
	if out.EventName, _, err = optionalStringParam(filter, "event_name"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.DeliveryStatus, _, err = optionalStringParam(filter, "delivery_status"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.DeliveryStatus != "" {
		if _, ok := eventListDeliveryStatuses[out.DeliveryStatus]; !ok {
			return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.delivery_status", "reason": "must be a valid DeliveryStatus"})
		}
	}
	if out.SubscriberID, _, err = optionalStringParam(filter, "subscriber_id"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.SubscriberType, _, err = optionalStringParam(filter, "subscriber_type"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if out.SubscriberType != "" {
		if _, ok := eventListSubscriberTypes[out.SubscriberType]; !ok {
			return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.subscriber_type", "reason": "must be a valid SubscriberType"})
		}
	}
	if out.ReasonCode, _, err = optionalStringParam(filter, "reason_code"); err != nil {
		return operatorread.OperatorEventListFilter{}, err
	}
	if rawBool, ok := filter["has_dead_letter"]; ok && !isEmptyParam(rawBool) {
		value, ok := rawBool.(bool)
		if !ok {
			return operatorread.OperatorEventListFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.has_dead_letter", "reason": "must be a boolean"})
		}
		out.HasDeadLetter = &value
	}
	return out, nil
}

func requireEventListRunScope(filter operatorread.OperatorEventListFilter) error {
	if strings.TrimSpace(filter.RunID) == "" {
		return NewApplicationError(EventObservationRunScopeRequiredCode, false, map[string]any{
			"field":  "filter.run_id",
			"reason": "required run scope is missing",
		})
	}
	return nil
}

func runTraceFilterParam(params map[string]any) (operatorread.RunDebugTraceFilter, error) {
	raw, ok := params["filter"]
	if !ok || isEmptyParam(raw) {
		return operatorread.RunDebugTraceFilter{}, nil
	}
	filter, ok := raw.(map[string]any)
	if !ok {
		return operatorread.RunDebugTraceFilter{}, NewInvalidParamsError(map[string]any{"field": "filter", "reason": "must be an object"})
	}
	for name := range filter {
		if _, ok := runTraceFilterFields[name]; !ok {
			return operatorread.RunDebugTraceFilter{}, NewInvalidParamsError(map[string]any{"field": "filter." + name, "reason": "unknown parameter"})
		}
	}
	out := operatorread.RunDebugTraceFilter{}
	var err error
	if out.EventNames, err = requiredRunTraceStringListFilter(filter, "event_name"); err != nil {
		return operatorread.RunDebugTraceFilter{}, err
	}
	if out.EntityIDs, out.Iter, err = runTraceEntityLifeFilter(filter); err != nil {
		return operatorread.RunDebugTraceFilter{}, err
	}
	if out.DeliveryStatuses, err = requiredRunTraceStringListFilter(filter, "delivery_status"); err != nil {
		return operatorread.RunDebugTraceFilter{}, err
	}
	for _, status := range out.DeliveryStatuses {
		if _, ok := eventListDeliveryStatuses[status]; !ok {
			return operatorread.RunDebugTraceFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.delivery_status", "reason": "must contain only valid DeliveryStatus values"})
		}
	}
	if out.SubscriberIDs, err = requiredRunTraceStringListFilter(filter, "subscriber_id"); err != nil {
		return operatorread.RunDebugTraceFilter{}, err
	}
	if out.SubscriberTypes, err = requiredRunTraceStringListFilter(filter, "subscriber_type"); err != nil {
		return operatorread.RunDebugTraceFilter{}, err
	}
	for _, subscriberType := range out.SubscriberTypes {
		if _, ok := eventListSubscriberTypes[subscriberType]; !ok {
			return operatorread.RunDebugTraceFilter{}, NewInvalidParamsError(map[string]any{"field": "filter.subscriber_type", "reason": "must contain only valid SubscriberType values"})
		}
	}
	return out, nil
}

func runTraceEntityLifeFilter(filter map[string]any) ([]string, *int64, error) {
	ids, present, err := optionalStringListParam(filter, "entity_id")
	if err != nil {
		return nil, nil, NewInvalidParamsError(map[string]any{"field": "filter.entity_id", "reason": "must be a non-empty array of strings"})
	}
	selected := operatorread.RunDebugTraceFilter{EntityIDs: ids}
	if raw, present := filter["iter"]; present {
		life, valid := integerParam(raw)
		if !valid || life <= 0 {
			return nil, nil, NewInvalidParamsError(map[string]any{"field": "filter.iter", "reason": operatorread.TraceIterPositiveRequired})
		}
		iter := int64(life)
		selected.Iter = &iter
	}
	if err := selected.ValidateIter(); err != nil {
		var selection *operatorread.TraceIterError
		if errors.As(err, &selection) {
			return nil, nil, NewInvalidParamsError(map[string]any{"field": "filter.iter", "reason": selection.Reason})
		}
		return nil, nil, err
	}
	if present && len(ids) == 0 {
		return nil, nil, NewInvalidParamsError(map[string]any{"field": "filter.entity_id", "reason": "must be a non-empty array of strings"})
	}
	for _, entityID := range ids {
		if !opaqueIDPattern.MatchString(entityID) {
			return nil, nil, NewInvalidParamsError(map[string]any{"field": "filter.entity_id", "reason": "must contain only OpaqueId values"})
		}
	}
	return ids, selected.Iter, nil
}

func requiredRunTraceStringListFilter(filter map[string]any, name string) ([]string, error) {
	values, present, err := optionalStringListParam(filter, name)
	if err != nil {
		return nil, NewInvalidParamsError(map[string]any{"field": "filter." + name, "reason": "must be a non-empty array of strings"})
	}
	if present && len(values) == 0 {
		return nil, NewInvalidParamsError(map[string]any{"field": "filter." + name, "reason": "must be a non-empty array of strings"})
	}
	return values, nil
}

var eventListFilterFields = map[string]struct{}{
	"run_id":          {},
	"entity_id":       {},
	"event_name":      {},
	"delivery_status": {},
	"subscriber_id":   {},
	"subscriber_type": {},
	"reason_code":     {},
	"has_dead_letter": {},
}

var runTraceFilterFields = map[string]struct{}{
	"iter":            {},
	"event_name":      {},
	"entity_id":       {},
	"delivery_status": {},
	"subscriber_id":   {},
	"subscriber_type": {},
}

var eventListDeliveryStatuses = map[string]struct{}{
	"canceled":    {},
	"pending":     {},
	"in_progress": {},
	"delivered":   {},
	"failed":      {},
	"dead_letter": {},
}

var eventListSubscriberTypes = map[string]struct{}{
	"node":  {},
	"agent": {},
}

func operatorRuntimeLogListOptionsFromParams(params map[string]any) (operatorread.OperatorRuntimeLogListOptions, error) {
	out := operatorread.OperatorRuntimeLogListOptions{}
	var err error
	if out.RunID, _, err = optionalStringParam(params, "run_id"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.BundleHash, err = optionalBundleHashParam(params, "bundle_hash"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.EntityID, _, err = optionalStringParam(params, "entity_id"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.SessionID, _, err = optionalStringParam(params, "session_id"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Component, _, err = optionalStringParam(params, "component"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Level, _, err = optionalStringParam(params, "level"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.ErrorCode, _, err = optionalStringParam(params, "error_code"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Source, _, err = optionalStringParam(params, "source"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Order, _, err = optionalStringParam(params, "order"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Cursor, _, err = optionalStringParam(params, "cursor"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Since, err = timestampParam(params, "since"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Until, err = timestampParam(params, "until"); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	if out.Since != nil && out.Until != nil && out.Since.After(*out.Until) {
		return operatorread.OperatorRuntimeLogListOptions{}, NewInvalidParamsError(map[string]any{"field": "until", "reason": "must be at or after since"})
	}
	if out.Limit, err = boundedIntegerParam(params, "limit", 1, 1000); err != nil {
		return operatorread.OperatorRuntimeLogListOptions{}, err
	}
	return out, nil
}

func operatorRuntimeIncidentListOptionsFromParams(params map[string]any) (operatorread.OperatorRuntimeIncidentListOptions, error) {
	out := operatorread.OperatorRuntimeIncidentListOptions{}
	var err error
	if out.BundleHash, err = optionalBundleHashParam(params, "bundle_hash"); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	if out.Component, _, err = optionalStringParam(params, "component"); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	if out.Level, _, err = optionalStringParam(params, "level"); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	if out.Cursor, _, err = optionalStringParam(params, "cursor"); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	if rawBool, ok := params["mcp_only"]; ok && !isEmptyParam(rawBool) {
		value, ok := rawBool.(bool)
		if !ok {
			return operatorread.OperatorRuntimeIncidentListOptions{}, NewInvalidParamsError(map[string]any{"field": "mcp_only", "reason": "must be a boolean"})
		}
		out.MCPOnly = value
	}
	if out.SinceHours, err = boundedIntegerParam(params, "since_hours", 1, 720); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	if out.Limit, err = boundedIntegerParam(params, "limit", 1, 500); err != nil {
		return operatorread.OperatorRuntimeIncidentListOptions{}, err
	}
	return out, nil
}

func runHeaderListOptionsFromParams(params map[string]any) (operatorread.RunHeaderListOptions, error) {
	out := operatorread.RunHeaderListOptions{}
	status, _, err := optionalStringParam(params, "status")
	if err != nil {
		return operatorread.RunHeaderListOptions{}, err
	}
	status = strings.ToLower(status)
	if status != "" {
		if _, ok := runListStatuses[status]; !ok {
			return operatorread.RunHeaderListOptions{}, NewInvalidParamsError(map[string]any{"field": "status", "reason": "must be a valid RunStatus"})
		}
		out.Status = status
	}
	cursor, _, err := optionalStringParam(params, "cursor")
	if err != nil {
		return operatorread.RunHeaderListOptions{}, err
	}
	out.Cursor = cursor
	if out.BundleHash, err = optionalBundleHashParam(params, "bundle_hash"); err != nil {
		return operatorread.RunHeaderListOptions{}, err
	}
	if raw, ok := params["limit"]; ok && !isEmptyParam(raw) {
		limit, ok := integerParam(raw)
		if !ok || limit < 1 || limit > 500 {
			return operatorread.RunHeaderListOptions{}, NewInvalidParamsError(map[string]any{"field": "limit", "reason": "must be an integer from 1 to 500"})
		}
		out.Limit = limit
	}
	if out.Since, err = timestampParam(params, "since"); err != nil {
		return operatorread.RunHeaderListOptions{}, err
	}
	if out.Until, err = timestampParam(params, "until"); err != nil {
		return operatorread.RunHeaderListOptions{}, err
	}
	return out, nil
}

func optionalBundleHashParam(params map[string]any, name string) (string, error) {
	value, _, err := optionalStringParam(params, name)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", nil
	}
	if err := runtimecontracts.ValidateBundleHash(value); err != nil {
		return "", NewInvalidParamsError(map[string]any{"field": name, "reason": "must be bundle-v2:sha256:<64 lowercase hex>"})
	}
	return value, nil
}

func timestampParam(params map[string]any, name string) (*time.Time, error) {
	raw, present, err := optionalStringParam(params, name)
	if err != nil {
		return nil, err
	}
	if !present || raw == "" {
		return nil, nil
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return nil, NewInvalidParamsError(map[string]any{"field": name, "reason": "must be RFC3339 timestamp"})
	}
	value := parsed.UTC()
	return &value, nil
}

func optionalStringParam(params map[string]any, name string) (string, bool, error) {
	if params == nil {
		return "", false, nil
	}
	value, ok := params[name]
	if !ok || isEmptyParam(value) {
		return "", ok, nil
	}
	text, ok := value.(string)
	if !ok {
		return "", true, NewInvalidParamsError(map[string]any{"field": name, "reason": "must be a string"})
	}
	return strings.TrimSpace(text), true, nil
}

func requiredStringParam(params map[string]any, name string) (string, error) {
	value, present, err := optionalStringParam(params, name)
	if err != nil {
		return "", err
	}
	if !present || value == "" {
		return "", NewInvalidParamsError(map[string]any{"field": name, "reason": "is required"})
	}
	return value, nil
}

func optionalBoolParam(params map[string]any, name string, defaultValue bool) (bool, error) {
	if params == nil {
		return defaultValue, nil
	}
	value, ok := params[name]
	if !ok || isEmptyParam(value) {
		return defaultValue, nil
	}
	boolValue, ok := value.(bool)
	if !ok {
		return false, NewInvalidParamsError(map[string]any{"field": name, "reason": "must be a boolean"})
	}
	return boolValue, nil
}

func stringParam(params map[string]any, name string) string {
	if params == nil {
		return ""
	}
	value, _ := params[name].(string)
	return strings.TrimSpace(value)
}

func integerParam(value any) (int, bool) {
	switch typed := value.(type) {
	case int:
		return typed, true
	case int64:
		return int(typed), true
	case float64:
		if math.Trunc(typed) != typed {
			return 0, false
		}
		return int(typed), true
	default:
		return 0, false
	}
}

func requiredBoundedIntegerParam(params map[string]any, name string, minValue, maxValue int) (int, error) {
	if params == nil {
		return 0, NewInvalidParamsError(map[string]any{"field": name, "reason": "is required"})
	}
	raw, ok := params[name]
	if !ok || isEmptyParam(raw) {
		return 0, NewInvalidParamsError(map[string]any{"field": name, "reason": "is required"})
	}
	value, ok := integerParam(raw)
	if !ok || value < minValue || value > maxValue {
		return 0, NewInvalidParamsError(map[string]any{
			"field":  name,
			"reason": fmt.Sprintf("must be an integer from %d to %d", minValue, maxValue),
		})
	}
	return value, nil
}

func boundedIntegerParam(params map[string]any, name string, minValue, maxValue int) (int, error) {
	if params == nil {
		return 0, nil
	}
	raw, ok := params[name]
	if !ok || isEmptyParam(raw) {
		return 0, nil
	}
	value, ok := integerParam(raw)
	if !ok || value < minValue || value > maxValue {
		return 0, NewInvalidParamsError(map[string]any{
			"field":  name,
			"reason": fmt.Sprintf("must be an integer from %d to %d", minValue, maxValue),
		})
	}
	return value, nil
}
