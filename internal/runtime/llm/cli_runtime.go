package llm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/events"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/internal/runtime/toolgateway"
	workspace "github.com/division-sh/swarm/internal/runtime/workspace"
)

type ClaudeCLIRuntime struct {
	cfg                  *config.Config
	sessions             sessions.Registry
	liveSessions         LiveSessionAcquirer
	conversations        ConversationPersistence
	lockOwner            string
	workspaces           workspace.Resolver
	monitor              MonitorSink
	events               EventPublisher
	mcpTurns             MCPTurnContextStore
	toolGateway          toolgateway.Binding
	providerCredentials  ProviderCredentialResolver
	execWorkspaceFn      func(ctx context.Context, target *workspace.Target, stdin string, args ...string) ([]byte, []byte, int, error)
	providerAdmission    *ProviderAdmissionRegistry
	completionController *runtimeeffects.Controller
}

var ErrClaudeWorkspaceRequired = errors.New("claude workspace target required")
var ErrClaudeWorkspaceCLIUnavailable = errors.New("claude workspace cli unavailable")

type promptTransportFallback struct {
	Attempted bool
	Used      bool
}

type ClaudeCLIRuntimeOptions struct {
	MonitorSink          MonitorSink
	MCPTurnContextStore  MCPTurnContextStore
	ToolGateway          toolgateway.Binding
	ProviderCredentials  ProviderCredentialResolver
	CompletionController *runtimeeffects.Controller
}

func NewClaudeCLIRuntime(
	cfg *config.Config,
	sessions sessions.Registry,
	lockOwner string,
	workspaces workspace.Resolver,
	conversations ConversationPersistence,
	publisher EventPublisher,
) *ClaudeCLIRuntime {
	return NewClaudeCLIRuntimeWithOptions(cfg, sessions, lockOwner, workspaces, conversations, publisher, ClaudeCLIRuntimeOptions{})
}

func NewClaudeCLIRuntimeWithOptions(
	cfg *config.Config,
	sessions sessions.Registry,
	lockOwner string,
	workspaces workspace.Resolver,
	conversations ConversationPersistence,
	publisher EventPublisher,
	opts ClaudeCLIRuntimeOptions,
) *ClaudeCLIRuntime {
	monitor := opts.MonitorSink
	if monitor == nil {
		monitor = NewFileMonitorSink(DefaultMonitorDir())
	}
	providerCredentials := opts.ProviderCredentials
	if providerCredentials.EnvLookup == nil {
		providerCredentials = NewProviderCredentialResolver(providerCredentials.Store)
	}
	return &ClaudeCLIRuntime{
		cfg:                  cfg,
		sessions:             sessions,
		liveSessions:         newTransientLiveSessionAcquirer(sessions),
		conversations:        conversations,
		lockOwner:            lockOwner,
		workspaces:           workspaces,
		monitor:              monitor,
		events:               publisher,
		mcpTurns:             opts.MCPTurnContextStore,
		toolGateway:          opts.ToolGateway,
		providerCredentials:  providerCredentials,
		providerAdmission:    NewProviderAdmissionRegistry(cfg),
		completionController: opts.CompletionController,
	}
}

func (r *ClaudeCLIRuntime) ProviderContract() ProviderContract {
	return ClaudeCLIProviderContract()
}

func ClaudeCLIProviderContract() ProviderContract {
	return ProviderContract{
		RuntimeMode: "cli_test",
		Provider:    "claude",
		Transport:   ProviderTransportCLI,
		ToolSchema: ProviderToolSchemaContract{
			ValidatesInputSchemas: true,
			TranslatesTools:       true,
			ReturnsToolResults:    true,
		},
		SessionLifecycle: ProviderSessionLifecycleContract{
			StartsSessions:            true,
			ContinuesSessions:         true,
			SupportsMemoryPlans:       true,
			ProviderSessionIDStrategy: "provider_adopted",
			RotatesSessions:           true,
			PreservesRetryLineage:     true,
		},
		Response: ProviderResponseContract{
			NormalizesMessages:     true,
			NormalizesToolCalls:    true,
			PreservesRawResponse:   true,
			NormalizesVisibleTools: true,
			StreamingParser:        "claude_cli_stream_json",
		},
		NativeTools: ProviderNativeToolContract{
			Capabilities: NativeToolCapabilities{
				Bash:      true,
				WebSearch: true,
				FileIO:    true,
			},
			StrictProviderNativeSupport: true,
			StartupVisibleSurfaceProbe:  true,
		},
		Persistence: ProviderPersistenceContract{
			PersistsTurns:                 true,
			PersistsConversationSnapshots: true,
			PersistsStatelessAudit:        true,
		},
		Budget: ProviderBudgetContract{
			UsageAccounting: BudgetUsageExact,
		},
	}
}

func (r *ClaudeCLIRuntime) PersistConversationSnapshot(ctx context.Context, lease *sessions.Lease, s *Session) error {
	if r.conversations == nil || s == nil {
		return nil
	}
	record, persist, err := memoryConversationRecord(s)
	if err != nil || !persist {
		return err
	}
	return r.conversations.UpsertConversation(ctx, lease, record)
}

func (r *ClaudeCLIRuntime) StartSession(ctx context.Context, agentID, systemPrompt string, tools []ToolDefinition) (*Session, error) {
	lease, hydrated, resolved, err := startMemory(ctx, r.liveSessions, agentID, r.lockOwner)
	if err != nil {
		if lease != nil {
			err = releasePreProviderSessionLease(ctx, r.sessions, lease, agentID, r.events, err)
		}
		return nil, err
	}
	if resolved.Enabled() {
		if err := releasePreProviderSessionLease(ctx, r.sessions, lease, agentID, r.events, nil); err != nil {
			return nil, err
		}
	}
	s := &Session{
		ID: ensurePlatformSessionID(func() string {
			if lease != nil {
				return lease.SessionID
			}
			return ""
		}()),
		ProviderSessionID: func() string {
			if lease != nil {
				return lease.ProviderSessionID
			}
			return ""
		}(),
		AgentID:        agentID,
		Memory:         resolved.Plan,
		MemoryIdentity: resolved.Identity,
		RetryReason: func() string {
			if lease != nil {
				return lease.RetryReason
			}
			return ""
		}(),
		RetriesFromSessionID: func() string {
			if lease != nil {
				return lease.RetriesFromSessionID
			}
			return ""
		}(),
		SystemPrompt:       systemPrompt,
		Tools:              tools,
		Messages:           append([]Message(nil), hydrated.Messages...),
		ContextCheckpoints: cloneContextCompactionCheckpoints(hydrated.ContextCheckpoints),
		TurnCount:          hydrated.TurnCount,
		Watchdog:           hydrated.Watchdog,
	}
	if resolved.Enabled() {
		s.RetryReason = strings.TrimSpace(hydrated.RetryReason)
		s.RetriesFromSessionID = strings.TrimSpace(hydrated.RetriesFromSessionID)
	}
	publishAgentStarted(ctx, r.events, s, events.EventType("platform.agent_started"))
	return s, nil
}

func (r *ClaudeCLIRuntime) ContinueManagedSession(ctx context.Context, s *Session, call ManagedCall) (*Response, error) {
	managed, err := validateManagedProviderCall(ctx, s, call, r.ProviderContract())
	if err != nil {
		return nil, err
	}
	return r.continueSession(ctx, s, managed.message, &managed)
}

func (r *ClaudeCLIRuntime) recoverManagedCompletionContinuation(ctx context.Context, session *Session) (*Response, bool, error) {
	return recoverCompletionContinuation(ctx, r.completionController, r.sessions, r.lockOwner, session, claudeCLICompletionAdapter)
}

func (r *ClaudeCLIRuntime) PrepareManagedSession(ctx context.Context, session *Session) error {
	return prepareManagedSessionForTurn(ctx, session, r.sessions, r.liveSessions, r.lockOwner, r.events)
}

func (r *ClaudeCLIRuntime) ContinueForkChatSession(ctx context.Context, s *Session, call ForkChatCall) (*Response, error) {
	message, err := validateForkChatCall(ctx, s, call)
	if err != nil {
		return nil, err
	}
	return r.continueSession(ctx, s, message, nil)
}

func (r *ClaudeCLIRuntime) continueSession(ctx context.Context, s *Session, message Message, managed *managedProviderCall) (result *Response, retErr error) {
	if s == nil {
		return nil, errors.New("nil session")
	}
	actor, _ := runtimeactors.ActorFromContext(ctx)
	entityID := actor.EffectiveEntityID()

	previousTurnCount := s.TurnCount
	lease, resolved, err := acquireContinuedMemory(ctx, r.liveSessions, s, r.lockOwner)
	if err != nil {
		if lease != nil {
			err = releasePreProviderSessionLease(ctx, r.sessions, lease, s.AgentID, r.events, err)
		}
		return nil, sessionAcquireFailure(err, s.AgentID)
	}
	if err := requireManagedAcquiredBase(ctx, s, previousTurnCount, managed); err != nil {
		return nil, releasePreProviderSessionLease(ctx, r.sessions, lease, s.AgentID, r.events, err)
	}
	if resolved.Enabled() {
		defer func() { retErr = releaseCompletedSessionLease(ctx, r.sessions, lease, s.AgentID, r.events, retErr) }()
		var cancelLease context.CancelFunc
		ctx, cancelLease = context.WithCancel(ctx)
		defer cancelLease()
		stopLeaseHeartbeat := sessions.StartLeaseHeartbeatWithErrorHandler(ctx, r.sessions, lease, func(heartbeatErr error) {
			cancelLease()
			logPublisherRuntime(ctx, r.events, "warn", "session_lease_heartbeat_failed", "Refreshing the CLI session lease heartbeat failed", s.AgentID, s.ID, entityID, map[string]any{
				"run_id": resolved.Identity.RunID, "flow_instance": resolved.Identity.FlowInstance(),
			}, heartbeatErr)
		})
		defer stopLeaseHeartbeat()

		if s.adoptedFromID != "" {
			LogSessionAdoptedForRun(ctx, r.events, resolved.Identity, s.adoptedFromID, lease.SessionID)
			s.adoptedFromID = ""
		}
		s.ProviderSessionID = strings.TrimSpace(lease.ProviderSessionID)
	}
	if err := requireInboundDeliveryActiveForSession(ctx, r.events, s, "error", "Marking the reused agent delivery in progress failed", map[string]any{
		"memory_enabled": resolved.Enabled(), "run_id": resolved.Identity.RunID, "flow_instance": resolved.Identity.FlowInstance(),
	}, entityID); err != nil {
		return nil, fmt.Errorf("mark inbound delivery active for reused cli session: %w", err)
	}
	return r.continueClaudeTurn(ctx, s, message, managed, actor, entityID, resolved, &lease)
}

func (r *ClaudeCLIRuntime) continueClaudeTurn(ctx context.Context, s *Session, message Message, managed *managedProviderCall, actor runtimeactors.AgentConfig, entityID string, resolved resolvedMemoryExecution, lease **sessions.Lease) (result *Response, retErr error) {
	profile, _ := llmselection.ResolveActiveBackend(llmselection.BackendClaudeCLI)
	providerModel, err := resolveProviderModelForCall(ctx, r.cfg, profile, managed)
	if err != nil {
		return nil, err
	}
	completionModel := strings.TrimSpace(providerModel.ConcreteModel)
	toolProjection, err := projectClaudeInvocationTools(ctx, actor, s.Tools)
	if err != nil {
		return nil, err
	}
	storedHead := strings.TrimSpace(s.ProviderSessionID)
	elsewhere, err := r.continuesFromAnotherProvider(ctx, s, resolved)
	if err != nil {
		return nil, err
	}
	target, err := r.resolveSessionClaudeState(ctx, actor, s)
	if err != nil {
		return nil, err
	}

	prompt := message.Content
	if message.Role == "tool" && strings.HasPrefix(strings.TrimSpace(prompt), "[") {
		if results := providerToolResults(prompt); len(results) != 0 {
			var outputs []string
			for _, result := range results {
				outputs = append(outputs, result.Payload)
			}
			prompt = strings.Join(outputs, "\n")
		}
	}
	if s.TurnCount == 0 && len(s.Messages) == 1 && s.Messages[0].RuntimeContext == "environment" {
		prompt = s.Messages[0].Content + "\n\n" + prompt
	}
	if strings.TrimSpace(prompt) == "" {
		err := runtimefailures.New(runtimefailures.ClassSchemaInvalid, "empty_agent_prompt", "llm-runtime", "claude_cli_turn", nil)
		s.ParseFailures++
		return nil, err
	}

	confirmedHead := strings.TrimSpace(s.ProviderSessionID)
	if prompt, err = claudeContinuationPrompt(s, prompt, elsewhere); err != nil {
		return nil, err
	}
	ctx, completionTargetID, err := prepareCompletionContext(ctx, r.completionController, r.cfg, s, *lease, entityID)
	if err != nil {
		return nil, err
	}
	ctx, err = r.probeWorkspaceMCP(ctx, s, target)
	if err != nil {
		return nil, err
	}
	mcpConfig, mcpContextToken, mcpEnabled, err := r.buildMCPConfigArg(ctx, s)
	if err != nil {
		return nil, err
	}
	if mcpContextToken != "" {
		defer r.mcpTurns.UnregisterTurnContext(mcpContextToken)
	}
	requestFingerprintInput := jsonBytes(map[string]any{
		"builtin_tools":           toolProjection.BuiltinSelection,
		"confirmed_provider_head": confirmedHead,
		"memory_enabled":          resolved.Enabled(),
		"mcp_enabled":             mcpEnabled,
		"model":                   completionModel,
		"output_format":           configuredCLIOutputFormat(r.cfg),
		"permission_tools":        toolProjection.PermissionAdmission,
		"permission_mode_args":    permissionModeArgs(),
		"prompt":                  prompt,
		"run_id":                  resolved.Identity.RunID,
		"flow_instance":           resolved.Identity.FlowInstance(),
		"system_prompt":           s.SystemPrompt,
		"tools":                   s.Tools,
		"turn_count":              s.TurnCount,
	})
	ctx = withCompletionRequest(ctx, profile, providerModel)
	attempt, err := beginProviderCompletion(ctx, claudeCLICompletionAdapter, requestFingerprintInput, managed)
	if err != nil {
		return nil, err
	}
	dispatch := newCompletionDispatch(attempt, "")
	defer func() {
		if retErr != nil && dispatch.invocation == completionProviderInvocationStarted && !claudeCallRefused(retErr) {
			retErr = claudeFailureForState(runtimeeffects.StateOutcomeUncertain, retErr, "continue_session", nil)
		}
	}()
	dispatch.providerModel = providerModel
	dispatch.request = append([]byte(nil), requestFingerprintInput...)
	childSessionID := strings.TrimSpace(attempt.Attempt().AttemptID)
	if childSessionID == "" {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "claude_attempt_identity_missing", "claude-cli-adapter", "prepare_turn", nil)
	}
	args := r.claudeContinuationArgs(s, childSessionID, confirmedHead, completionModel, toolProjection, mcpEnabled, mcpConfig)
	prepared := claudePreparedContinuation{profile: profile, model: providerModel, tools: toolProjection, target: target, prompt: prompt, confirmedHead: storedHead, childSessionID: childSessionID, elsewhere: elsewhere}
	return r.executeClaudeContinuation(ctx, s, message, managed, actor, resolved, lease, prepared, args, mcpContextToken, dispatch, completionTargetID)
}

type claudePreparedContinuation struct {
	profile        llmselection.Profile
	model          llmselection.ResolvedModel
	tools          claudeInvocationToolProjection
	target         *workspace.Target
	prompt         string
	confirmedHead  string
	childSessionID string
	elsewhere      bool
}

func (r *ClaudeCLIRuntime) claudeContinuationArgs(s *Session, childSessionID, confirmedHead, completionModel string, toolProjection claudeInvocationToolProjection, mcpEnabled bool, mcpConfig string) []string {
	var args []string
	if s.TurnCount == 0 || confirmedHead == "" {
		args = []string{
			"-p",
			"--session-id", childSessionID,
			"--output-format", configuredCLIOutputFormat(r.cfg),
		}
		args = appendClaudePrintModeArgs(args, r.cfg)
		args = append(args, permissionModeArgs()...)
		args = append(args, "--tools", toolProjection.builtinSelectionArg())
		args = append(args, "--allowedTools", toolProjection.permissionAdmissionArg())
		if mcpEnabled {
			args = append(args, "--mcp-config", mcpConfig, "--strict-mcp-config")
		}
	} else {
		args = []string{
			"-p",
			"--resume", confirmedHead,
			"--fork-session",
			"--session-id", childSessionID,
			"--output-format", configuredCLIOutputFormat(r.cfg),
		}
		args = appendClaudePrintModeArgs(args, r.cfg)
		args = append(args, permissionModeArgs()...)
		args = append(args, "--tools", toolProjection.builtinSelectionArg())
		args = append(args, "--allowedTools", toolProjection.permissionAdmissionArg())
		if mcpEnabled {
			args = append(args, "--mcp-config", mcpConfig, "--strict-mcp-config")
		}
	}
	if strings.TrimSpace(s.SystemPrompt) != "" {
		args = append(args, "--system-prompt", s.SystemPrompt)
	}
	if completionModel != "" {
		args = append(args, "--model", completionModel)
	}
	return args
}

func (r *ClaudeCLIRuntime) executeClaudeContinuation(ctx context.Context, s *Session, message Message, managed *managedProviderCall, actor runtimeactors.AgentConfig, resolved resolvedMemoryExecution, lease **sessions.Lease, prepared claudePreparedContinuation, args []string, mcpContextToken string, dispatch *completionDispatch, completionTargetID string) (*Response, error) {
	start := time.Now()
	longRunningAfter, noOutputAfter := conversationWatchdogThresholds(r.effectiveCLITimeout(ctx))
	monitorMeta := MonitorTurnMeta{
		Lease:                    *lease,
		AgentID:                  s.AgentID,
		Runtime:                  "cli_test",
		SessionID:                s.ID,
		Memory:                   resolved.Plan,
		MemoryIdentity:           resolved.Identity,
		InputRole:                message.Role,
		InputText:                prepared.prompt,
		WatchdogLongRunningAfter: longRunningAfter,
		WatchdogNoOutputAfter:    noOutputAfter,
		TargetName: func() string {
			if prepared.target == nil {
				return ""
			}
			return prepared.target.Container
		}(),
	}
	var resp *Response
	var fallback promptTransportFallback
	resp, fallback, err := r.runWithPreparedPrompt(ctx, args, prepared.target, prepared.prompt, monitorMeta, dispatch, prepared.profile, prepared.model)
	if mcpContextToken != "" {
		if listedSurface, ok := r.mcpTurns.ResolveManagedCapabilitySurface(mcpContextToken); ok {
			ctx = managedcapabilities.WithContext(ctx, listedSurface)
		}
	}
	latency := time.Since(start)
	requestPayload := jsonBytes(map[string]any{
		"args":                          args,
		"message":                       message,
		"provider_input":                prepared.prompt,
		"provider_session_id":           strings.TrimSpace(s.ProviderSessionID),
		"prompt_arg_fallback_attempted": fallback.Attempted,
		"prompt_arg_fallback_used":      fallback.Used,
	})
	if err != nil {
		if prepared.elsewhere {
			err = earlierConversationFailure(err)
		}
		return nil, r.failClaudeContinuation(ctx, s, resolved, lease, dispatch, completionTargetID, prepared.profile, requestPayload, latency, prepared.elsewhere, err)
	}
	reply := claudeContinuationReply{response: resp, requestPayload: requestPayload, latency: latency, dispatch: dispatch, targetID: completionTargetID, profile: prepared.profile}
	return r.acceptClaudeContinuation(ctx, s, message, managed, actor, resolved, *lease, prepared, reply)
}

func (r *ClaudeCLIRuntime) failClaudeContinuation(ctx context.Context, s *Session, resolved resolvedMemoryExecution, lease **sessions.Lease, dispatch *completionDispatch, completionTargetID string, profile llmselection.Profile, requestPayload []byte, latency time.Duration, elsewhere bool, err error) error {
	turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, nil, false, latency, agentTurnFailure(err, "claude_cli_turn")), nil)
	state := claudeCompletionFailureState(err)
	evidence := map[string]any{"stage": "provider_call"}
	if attemptFailure := claudeAttemptFailure(err); attemptFailure != nil {
		evidence["operation"] = attemptFailure.operation
		for key, value := range attemptFailure.evidence {
			evidence[key] = value
		}
	}
	if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, nil, profile, claudeFailureUsage(err), state, turn.Failure, evidence); settleErr != nil {
		return errors.Join(err, settleErr)
	}
	projectionErr := requireCurrentProviderProjection(ctx, s.AgentID)
	// Claude Code has no session yet that could be at fault: a new one would only lose the earlier conversation.
	if projectionErr == nil && !elsewhere {
		s.ParseFailures++
	}
	if projectionErr == nil && !elsewhere && resolved.Enabled() {
		rotated, rotateErr := MaybeRotateAfterParseFailures(ctx, s, r.sessions, *lease, r.cfg.LLM.Session.RotateOnParseFailures, r.events)
		if rotated != nil {
			*lease = rotated
		}
		err = errors.Join(err, rotateErr)
	}
	if projectionErr != nil {
		return errors.Join(err, projectionErr)
	}
	return err
}

type claudeContinuationReply struct {
	response       *Response
	requestPayload []byte
	latency        time.Duration
	dispatch       *completionDispatch
	targetID       string
	profile        llmselection.Profile
	usage          runtimeeffects.CompletionUsage
}

func (r *ClaudeCLIRuntime) acceptClaudeContinuation(ctx context.Context, s *Session, message Message, managed *managedProviderCall, actor runtimeactors.AgentConfig, resolved resolvedMemoryExecution, lease *sessions.Lease, prepared claudePreparedContinuation, reply claudeContinuationReply) (*Response, error) {
	resp := reply.response
	usage, usageErr := claudeCompletionUsageFromRaw(resp.Raw)
	reply.usage = usage
	var err error
	ctx, err = validateClaudeContinuationCapabilities(ctx, s, prepared.tools, reply)
	if err != nil {
		return nil, err
	}
	if err := validateClaudeContinuationResponse(ctx, s, actor, prepared.target, prepared.childSessionID, reply); err != nil {
		return nil, err
	}
	return r.settleClaudeContinuation(ctx, s, message, managed, resolved, lease, prepared.confirmedHead, prepared.childSessionID, usageErr, reply)
}

func validateClaudeContinuationCapabilities(ctx context.Context, s *Session, toolProjection claudeInvocationToolProjection, reply claudeContinuationReply) (context.Context, error) {
	resp, requestPayload, latency := reply.response, reply.requestPayload, reply.latency
	dispatch, completionTargetID, profile, usage := reply.dispatch, reply.targetID, reply.profile, reply.usage
	if surface, ok := managedcapabilities.FromContext(ctx); ok {
		observed, observeErr := observeCLIResponse(surface, resp)
		if observeErr != nil {
			observeErr = runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, "managed_capability_observation_invalid", "claude-cli-adapter", "observe_tool_surface", nil, observeErr)
		} else {
			resp.CapabilitySurface = &observed
			ctx = managedcapabilities.WithContext(ctx, observed)
		}
		if validateErr := errors.Join(observeErr, ValidateCLIProviderCapabilitySurface(observed, resp)); validateErr != nil {
			validateErr = claudeFailureForState(runtimeeffects.StateOutcomeUncertain, validateErr, "validate_capability_surface", nil)
			turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, false, latency, agentTurnFailure(validateErr, "claude_cli_capability_validation")), resp)
			if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "validate_capability_surface"}); settleErr != nil {
				return ctx, errors.Join(validateErr, settleErr)
			}
			return ctx, validateErr
		}
	}
	if _, ok := managedcapabilities.FromContext(ctx); !ok {
		if validateErr := validateClaudeInvocationProviderBuiltins(toolProjection, resp); validateErr != nil {
			validateErr = claudeFailureForState(runtimeeffects.StateOutcomeUncertain, validateErr, "validate_capability_surface", nil)
			turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, false, latency, agentTurnFailure(validateErr, "claude_cli_capability_validation")), resp)
			if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "validate_capability_surface"}); settleErr != nil {
				return ctx, errors.Join(validateErr, settleErr)
			}
			return ctx, validateErr
		}
	}
	return ctx, nil
}

func validateClaudeContinuationResponse(ctx context.Context, s *Session, actor runtimeactors.AgentConfig, target *workspace.Target, childSessionID string, reply claudeContinuationReply) error {
	resp, requestPayload, latency := reply.response, reply.requestPayload, reply.latency
	dispatch, completionTargetID, profile, usage := reply.dispatch, reply.targetID, reply.profile, reply.usage
	if err := validateCLIResponseToolCallsForTurn(ctx, actor, s.Tools, resp); err != nil {
		err = claudeFailureForState(runtimeeffects.StateOutcomeUncertain, err, "validate_tool_calls", nil)
		turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, true, latency, agentTurnFailure(err, "claude_cli_tool_validation")), resp)
		if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "validate_tool_calls", "provider_session_id": strings.TrimSpace(resp.SessionID)}); settleErr != nil {
			return errors.Join(err, settleErr)
		}
		if projectionErr := requireCurrentProviderProjection(ctx, s.AgentID); projectionErr != nil {
			return errors.Join(err, projectionErr)
		}
		return err
	}
	if returnedSessionID := strings.TrimSpace(resp.SessionID); returnedSessionID != childSessionID {
		err := runtimefailures.New(runtimefailures.ClassOutcomeUncertain, "claude_provider_child_identity_mismatch", "claude-cli-adapter", "validate_response", map[string]any{"expected_provider_session_id": childSessionID, "returned_provider_session_id": returnedSessionID})
		turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, false, latency, agentTurnFailure(err, "claude_cli_identity_validation")), resp)
		if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "validate_response", "expected_provider_session_id": childSessionID, "returned_provider_session_id": returnedSessionID}); settleErr != nil {
			return errors.Join(err, settleErr)
		}
		return err
	}
	if backingErr := target.ClaudeState.CheckHead(ctx, childSessionID); backingErr != nil {
		err := claudeFailureForState(runtimeeffects.StateOutcomeUncertain, backingErr, "validate_provider_backing", nil)
		turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, false, latency, agentTurnFailure(err, "claude_cli_backing_validation")), resp)
		_, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "validate_provider_backing"})
		return errors.Join(err, settleErr)
	}

	if err := requireCurrentProviderProjection(ctx, s.AgentID); err != nil {
		err = claudeFailureForState(runtimeeffects.StateOutcomeUncertain, err, "project_provider_turn", nil)
		turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, true, latency, agentTurnFailure(err, "claude_cli_projection")), resp)
		if _, settleErr := settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateOutcomeUncertain, turn.Failure, map[string]any{"stage": "project_provider_turn", "provider_session_id": childSessionID}); settleErr != nil {
			return errors.Join(err, settleErr)
		}
		return err
	}
	return nil
}

func (r *ClaudeCLIRuntime) settleClaudeContinuation(ctx context.Context, s *Session, message Message, managed *managedProviderCall, resolved resolvedMemoryExecution, lease *sessions.Lease, confirmedHead, childSessionID string, usageErr error, reply claudeContinuationReply) (*Response, error) {
	resp, requestPayload, latency := reply.response, reply.requestPayload, reply.latency
	dispatch, completionTargetID, profile, usage := reply.dispatch, reply.targetID, reply.profile, reply.usage
	settlementEvidence := map[string]any{"response_fingerprint": runtimeeffects.Fingerprint(resp.Raw), "provider_session_id": childSessionID}
	if usageErr != nil {
		settlementEvidence["usage_exactness"] = string(usage.Exactness)
	}
	turn := enrichTurnRecord(ctx, s, completionTurnBase(ctx, s, requestPayload, resp.Raw, true, latency, nil), resp)
	if err := bindCompletionProjection(dispatch, s, message, managed); err != nil {
		return nil, err
	}
	var settled runtimeeffects.CompletionSettlementResult
	var err error
	if !resolved.Enabled() {
		settled, err = settleCompletionTurn(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateSettled, nil, settlementEvidence)
	} else {
		if lease == nil {
			return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "claude_session_lease_missing", "claude-cli-adapter", "settle_provider_head", nil)
		}
		settled, err = settleCompletionTurnWithProviderHead(ctx, dispatch, completionTargetID, turn, resp, profile, usage, runtimeeffects.StateSettled, nil, settlementEvidence, &runtimeeffects.CompletionProviderHead{
			Identity: resolved.Identity, SessionID: s.ID, LockOwner: lease.LockOwner, GrantID: lease.GrantID,
			ExpectedProviderHead: confirmedHead, NewProviderHead: childSessionID,
		})
	}
	settlementErr := err
	if !settled.Committed {
		return nil, unacknowledgedCompletionError(settlementErr)
	}
	handoffCtx := context.WithoutCancel(ctx)
	if settled.NoCurrentProjection() {
		return nil, settlementErr
	}
	projected, err := projectCompletionContinuation(handoffCtx, dispatch, s, resp)
	if err != nil && !committedCompletionCleanup(resp, err) {
		return nil, errors.Join(settlementErr, err)
	}
	s.ProviderSessionID = childSessionID
	if resolved.Enabled() {
		LogSessionAdoptedForRun(handoffCtx, r.events, resolved.Identity, confirmedHead, childSessionID)
	}
	if !projected {
		if resolved.Enabled() {
			if err := incrementCompletedSessionTurn(handoffCtx, r.sessions, lease, s.AgentID, r.events); err != nil {
				return nil, errors.Join(settlementErr, err)
			}
		}
		s.Messages = append(s.Messages, message, resp.Message)
		s.TurnCount++
		s.ParseFailures = 0
		r.persistConversation(handoffCtx, lease, s)
	}

	return resp, errors.Join(settlementErr, err)
}

func (r *ClaudeCLIRuntime) admitProviderDispatch(ctx context.Context, profile llmselection.Profile, resolvedModel llmselection.ResolvedModel) (func(), error) {
	release, err := admitProviderRequest(ctx, r.providerAdmission, profile, resolvedModel)
	if err != nil {
		return noopProviderAdmissionRelease, err
	}
	return release, nil
}

func validateCLIResponseToolCallsForTurn(ctx context.Context, actor runtimeactors.AgentConfig, tools []ToolDefinition, resp *Response) error {
	if resp == nil || len(resp.ToolCalls) == 0 {
		return nil
	}
	for _, call := range resp.ToolCalls {
		if surface, ok := capabilitySurfaceForResponse(resp); ok {
			capability, found := surface.Capability(call.Name)
			if found && capability.Visible && capability.Callable {
				continue
			}
		} else if managedAgentExecutionContext(ctx) {
			return fmt.Errorf("managed CLI response is missing its exact capability surface")
		} else if conversationForkSandboxToolCallAllowed(tools, resp, call.Name) {
			continue
		}
		return fmt.Errorf("tool %q was not provider-visible or locally allowed on this turn", strings.TrimSpace(call.Name))
	}
	return nil
}
