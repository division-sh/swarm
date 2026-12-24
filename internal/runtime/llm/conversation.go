package llm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/agentframe"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	models "github.com/division-sh/swarm/internal/runtime/core/actors"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	"github.com/division-sh/swarm/internal/runtime/core/toolcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/toolresultpolicy"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

type conversationForkSandboxToolsContextKey struct{}

type conversationForkSandboxToolsContextValue struct {
	tools []string
}

const defaultMaxToolRounds = 8

const (
	maxToolResultBytes              = toolresultpolicy.MaxInlineToolResultBytes
	maxToolMessageBytes             = 64 * 1024
	maxReadFileResultBytes          = 256 * 1024
	maxReadFileEnvelopeReserveBytes = 8 * 1024
	maxReadFileMessageBytes         = maxReadFileResultBytes + maxToolResultBytes + maxReadFileEnvelopeReserveBytes
	maxToolResultPreviewRunes       = 1200
)

type ToolExecutor interface {
	Execute(ctx context.Context, name string, input any) (any, error)
}

type CapabilityAwareToolExecutor interface {
	ToolExecutor
	ToolCapabilitiesForActor(models.AgentConfig, []string, map[string]struct{}) toolcapabilities.Set
}

type ContextAwareCapabilityToolExecutor interface {
	ToolCapabilitiesForActorInContext(context.Context, models.AgentConfig, []string, map[string]struct{}) toolcapabilities.Set
}

type executedToolCall struct {
	Name     string
	OK       bool
	Terminal bool
}

type conversationKind uint8

const (
	conversationManaged conversationKind = iota + 1
	conversationForkChat
)

type Conversation struct {
	AgentID      string
	TaskID       string
	Session      *Session
	SystemPrompt string
	Messages     []Message
	Tools        []ToolDefinition
	MaxTurns     int
	TurnCount    int
	Memory       agentmemory.Plan

	runtime       Runtime
	toolExecutor  CapabilityAwareToolExecutor
	maxToolRounds int
	kind          conversationKind
	seed          *agentframe.SessionSeed
	causalEvent   *events.Event
	lastFrameID   string
	pendingAsync  *Message
}

func NewManagedConversation(seed agentframe.SessionSeed, taskID string, tools []ToolDefinition, memory agentmemory.Plan, maxTurns int, runtime Runtime) (*Conversation, error) {
	if err := seed.Validate(); err != nil {
		return nil, fmt.Errorf("managed conversation session contract: %w", err)
	}
	if _, ok := runtime.(ManagedSessionRuntime); !ok {
		return nil, fmt.Errorf("runtime %T does not implement the typed managed-call boundary", runtime)
	}
	systemPrompt, err := seed.ProviderPrompt.Text()
	if err != nil {
		return nil, err
	}
	if seed.Content != "" && len(seed.ContentPrograms) == 0 {
		return nil, fmt.Errorf("managed content requires its captured input programs")
	}
	seed.ContentPrograms = maps.Clone(seed.ContentPrograms)
	conversation := newConversation(seed.AgentIdentity.AgentID(), taskID, systemPrompt, tools, memory, maxTurns, runtime)
	conversation.kind = conversationManaged
	conversation.seed = &seed
	return conversation, nil
}

func NewForkChatConversation(agentID, taskID, systemPrompt string, tools []ToolDefinition, memory agentmemory.Plan, maxTurns int, runtime Runtime) (*Conversation, error) {
	if _, ok := runtime.(ForkChatSessionRuntime); !ok {
		return nil, fmt.Errorf("runtime %T does not implement the typed fork-chat boundary", runtime)
	}
	conversation := newConversation(agentID, taskID, systemPrompt, tools, memory, maxTurns, runtime)
	conversation.kind = conversationForkChat
	return conversation, nil
}

func newConversation(agentID, taskID, systemPrompt string, tools []ToolDefinition, memory agentmemory.Plan, maxTurns int, runtime Runtime) *Conversation {
	if maxTurns <= 0 {
		maxTurns = 25
	}
	return &Conversation{
		AgentID:       agentID,
		TaskID:        taskID,
		SystemPrompt:  systemPrompt,
		Tools:         tools,
		MaxTurns:      maxTurns,
		Memory:        memory,
		runtime:       runtime,
		maxToolRounds: defaultMaxToolRounds,
	}
}

func (c *Conversation) SetToolExecutor(executor CapabilityAwareToolExecutor) {
	c.toolExecutor = executor
}

func (c *Conversation) SetMaxToolRounds(n int) {
	if n <= 0 {
		n = defaultMaxToolRounds
	}
	c.maxToolRounds = n
}

func (c *Conversation) LastFrameID() string {
	if c == nil {
		return ""
	}
	return c.lastFrameID
}

func (c *Conversation) RunManaged(ctx context.Context, draft agentframe.TurnDraft) (response *Response, retErr error) {
	if c == nil || c.kind != conversationManaged || c.seed == nil {
		return nil, errors.New("managed conversation is not configured")
	}
	if draft.Kind == agentframe.TurnToolContinuation {
		return nil, errors.New("tool continuations are owned by the managed conversation loop")
	}
	causalEvent := draft.Event
	c.causalEvent = &causalEvent
	defer func() {
		if retErr == nil && response != nil && draft.Kind == agentframe.TurnInitial && !response.completionConsumed {
			retErr = c.settleUnemittedMemory(ctx)
		}
		retErr = errors.Join(retErr, c.releaseInvocationState(ctx))
		if retErr == nil && response != nil {
			c.pendingAsync = nil
		}
	}()
	return c.stepManaged(ctx, draft)
}

func (c *Conversation) RunForkChat(ctx context.Context, input string) (response *Response, retErr error) {
	if c == nil || c.kind != conversationForkChat {
		return nil, errors.New("fork-chat conversation is not configured")
	}
	msg := Message{Role: "user", Content: strings.TrimSpace(input)}
	if msg.Content == "" {
		return nil, errors.New("fork-chat input is required")
	}
	if tools := c.turnToolDefinitions(); len(tools) != 0 {
		dispatch, err := newForkChatToolDispatch(ctx, c.toolExecutor, tools)
		if err != nil {
			return nil, err
		}
		ctx = dispatch.WithContext(ctx)
	}
	defer func() {
		retErr = errors.Join(retErr, c.releaseInvocationState(ctx))
		if retErr != nil && response != nil && response.forkChatCompletionAcknowledged && len(response.ToolCalls) == 0 {
			retErr = &AcknowledgedForkChatCompletionError{cause: retErr}
		}
	}()
	return c.stepForkChat(ctx, msg)
}

// AcknowledgedForkChatCompletionError retains a cleanup error after the
// selected store has acknowledged the assistant completion.
type AcknowledgedForkChatCompletionError struct{ cause error }

func (e *AcknowledgedForkChatCompletionError) Error() string { return e.cause.Error() }
func (e *AcknowledgedForkChatCompletionError) Unwrap() error { return e.cause }

func (c *Conversation) releaseInvocationState(ctx context.Context) error {
	runtime, ok := c.runtime.(interface {
		releaseInvocationState(context.Context, *Session) error
	})
	if !ok {
		return nil
	}
	if err := runtime.releaseInvocationState(ctx, c.Session); err != nil {
		return err
	}
	return nil
}

func (c *Conversation) stepManaged(ctx context.Context, draft agentframe.TurnDraft) (*Response, error) {
	if err := c.ensureSession(ctx); err != nil {
		return nil, err
	}
	// An interrupted call owns its exact settled parent. Do not separately
	// project that parent as a new continuation under the incoming source.
	resp, resumeFound, err := c.recoverInterruptedProviderCall(ctx, nil)
	var found bool
	if !resumeFound && err == nil {
		resp, found, err = c.recoverManagedCompletionContinuation(ctx)
		if err != nil {
			if !found || !committedCompletionCleanup(resp, err) {
				return nil, err
			}
			recordCompletionCleanup(resp, err)
			err = nil
		}
	}
	if found {
		c.adoptRecoveredCompletion(resp)
		if resp.completionSuccessor != nil {
			if c.causalEvent == nil {
				return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_causal_event_missing", "llm-conversation", "resume_tool_continuation", nil)
			}
			prior := resp.completionCleanupDiagnostics
			resp, err = c.continueManagedProviderCall(ctx, resp.completionSuccessor.Draft(*c.causalEvent), resp, nil)
			if resp != nil {
				resp.completionCleanupDiagnostics = errors.Join(prior, resp.completionCleanupDiagnostics)
			}
		} else if resp.completionConsumed {
			terminal := *resp
			terminal.ToolCalls = nil
			c.pendingAsync = nil
			return &terminal, nil
		}
	} else if !resumeFound && err == nil {
		if err := c.prepareManagedSession(ctx); err != nil {
			return nil, err
		}
		c.attachPendingAsync()
		resp, err = c.continueManagedOnce(ctx, draft)
	}
	if err != nil {
		return resp, err
	}
	if resp == nil {
		return nil, nil
	}

	if c.toolExecutor == nil || len(resp.ToolCalls) == 0 {
		if err := consumeCompletionContinuation(ctx, resp, nil, nil); err != nil {
			return nil, err
		}
		return resp, nil
	}

	return c.resolveToolCalls(ctx, resp)
}

func (c *Conversation) recoverManagedCompletionContinuation(ctx context.Context) (*Response, bool, error) {
	runtime, ok := c.runtime.(managedCompletionContinuationRuntime)
	if !ok {
		return nil, false, nil
	}
	return runtime.recoverManagedCompletionContinuation(ctx, c.Session)
}

func (c *Conversation) prepareManagedSession(ctx context.Context) error {
	runtime, ok := c.runtime.(ManagedSessionRuntime)
	if !ok {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_runtime_boundary_missing", "llm-conversation", "prepare_session", nil)
	}
	if err := runtime.PrepareManagedSession(ctx, c.Session); err != nil {
		if _, ok := runtimefailures.As(err); ok {
			return err
		}
		return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_session_preparation_failed", "llm-conversation", "prepare_session", nil, err)
	}
	c.Messages = append([]Message(nil), c.Session.Messages...)
	c.TurnCount = c.Session.TurnCount
	return nil
}

func (c *Conversation) attachPendingAsync() {
	if c.pendingAsync == nil || c.Session == nil {
		return
	}
	msg := *c.pendingAsync
	if c.Session.Memory.Enabled {
		c.Session.pendingAsync = &msg
	}
	c.Session.Messages = append(c.Session.Messages, msg)
	c.Messages = append(c.Messages, msg)
}

func (c *Conversation) adoptRecoveredCompletion(response *Response) {
	if c == nil || c.Session == nil || response == nil {
		return
	}
	c.Messages = append([]Message(nil), c.Session.Messages...)
	c.TurnCount = c.Session.TurnCount
	c.lastFrameID = strings.TrimSpace(response.completionFrameID)
}

func (c *Conversation) stepForkChat(ctx context.Context, msg Message) (*Response, error) {
	if err := c.ensureSession(ctx); err != nil {
		return nil, err
	}
	resp, err := c.continueForkChatOnce(ctx, msg)
	if err != nil && (resp == nil || !resp.forkChatCompletionAcknowledged) {
		return resp, err
	}
	if resp == nil {
		return nil, nil
	}
	if c.toolExecutor == nil || len(resp.ToolCalls) == 0 {
		return resp, err
	}
	resolved, resolveErr := c.resolveToolCalls(ctx, resp)
	return resolved, errors.Join(err, resolveErr)
}

func (c *Conversation) ensureSession(ctx context.Context) error {
	if c.Session != nil {
		return nil
	}
	if c.kind == conversationManaged {
		ctx = agentmemory.WithExecution(ctx, c.Memory, c.seed.AgentIdentity)
	}
	s, err := c.runtime.StartSession(ctx, c.AgentID, c.SystemPrompt, c.Tools)
	if err != nil {
		return err
	}
	c.Session = s
	return nil
}

func (c *Conversation) continueManagedOnce(ctx context.Context, draft agentframe.TurnDraft) (*Response, error) {
	return c.continueManagedProviderCall(ctx, draft, nil, nil)
}

func (c *Conversation) continueManagedProviderCall(ctx context.Context, draft agentframe.TurnDraft, previous *Response, resume *runtimeeffects.ProviderCallRecovery) (*Response, error) {
	if c.TurnCount >= c.MaxTurns {
		return nil, runtimefailures.New(runtimefailures.ClassBudgetExhausted, "agent_turn_budget_exhausted", "llm-conversation", "continue", map[string]any{
			"budget_kind": "agent_turns",
			"actual":      c.TurnCount,
			"limit":       c.MaxTurns,
		})
	}
	turnCtx := runtimeeffects.WithLogicalOperationIdentitySegment(ctx, fmt.Sprintf("provider_turn:%d", c.TurnCount+1))
	if resume != nil {
		turnCtx = runtimeeffects.WithLogicalOperationIdentitySegment(turnCtx, "provider_resume:"+resume.Journal.AttemptID)
	}
	if !managedAgentExecutionContext(turnCtx) {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_execution_authority_missing", "llm-conversation", "prepare_turn", nil)
	}
	var err error
	turnCtx, _, err = withProviderTurnAuthority(turnCtx, c.Session)
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_capability_turn_authority_invalid", "llm-conversation", "prepare_turn", map[string]any{"validation_error": err.Error()}, err)
	}
	definitions, capabilities, err := c.plannedToolInputs(turnCtx)
	if err != nil {
		return nil, err
	}
	surface, err := managedCapabilityPlanForTurn(turnCtx, c.runtime, c.Session, definitions, capabilities)
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_capability_plan_invalid", "llm-conversation", "prepare_turn", map[string]any{"validation_error": err.Error()}, err)
	}
	turnCtx = managedcapabilities.WithContext(turnCtx, surface)
	bundleSource, ok := runtimecorrelation.SourceArtifactFactFromContext(turnCtx)
	if !ok || bundleSource.Validate() != nil {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_execution_source_artifact_missing", "llm-conversation", "prepare_turn", nil)
	}
	frame, err := agentframe.Complete(*c.seed, draft, agentframe.Completion{BundleHash: bundleSource.BundleHash(), Surface: surface})
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "agent_execution_frame_invalid", "llm-conversation", "prepare_turn", map[string]any{"validation_error": err.Error()}, err)
	}
	call, err := newManagedCall(frame)
	if err != nil {
		return nil, err
	}
	bindManagedProviderPredecessor(&call, previous, resume)
	message, err := renderManagedMessage(frame, *c.seed, draft.Event)
	if err != nil {
		return nil, err
	}
	call.rendered = &message
	runtime, ok := c.runtime.(ManagedSessionRuntime)
	if !ok {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_runtime_boundary_missing", "llm-conversation", "dispatch_turn", nil)
	}
	resp, err := runtime.ContinueManagedSession(turnCtx, c.Session, call)
	if err != nil {
		if !committedCompletionCleanup(resp, err) {
			// Retain settled evidence without consuming tools or admitting another turn.
			return resp, err
		}
		recordCompletionCleanup(resp, err)
	}
	if resp == nil {
		return nil, nil
	}
	msg, err := call.providerMessage()
	if err != nil {
		return nil, err
	}
	if resp.completionHandle != nil {
		c.Messages = append([]Message(nil), c.Session.Messages...)
		c.TurnCount = c.Session.TurnCount
		c.lastFrameID = strings.TrimSpace(resp.completionFrameID)
		if c.lastFrameID == "" {
			c.lastFrameID = frame.FrameID
		}
	} else {
		c.Messages = append(c.Messages, msg, resp.Message)
		c.TurnCount++
		c.lastFrameID = frame.FrameID
	}
	return resp, nil
}

func bindManagedProviderPredecessor(call *ManagedCall, previous *Response, resume *runtimeeffects.ProviderCallRecovery) {
	call.resume = resume
	if resume != nil && resume.Parent != nil {
		call.toolRound = resume.Parent
	} else if call.frame.Turn.Kind == agentframe.TurnToolContinuation && previous != nil {
		if previous.completionHandle != nil {
			if round, ok := previous.completionHandle.CompletionContinuation(); ok {
				call.toolRound = &round
			}
		} else if previous.completionDispatch != nil {
			call.selectedToolRound = previous
		}
	}
}

func (c *Conversation) continueForkChatOnce(ctx context.Context, msg Message) (*Response, error) {
	if c.TurnCount >= c.MaxTurns {
		return nil, runtimefailures.New(runtimefailures.ClassBudgetExhausted, "agent_turn_budget_exhausted", "llm-conversation", "continue", map[string]any{
			"budget_kind": "agent_turns", "actual": c.TurnCount, "limit": c.MaxTurns,
		})
	}
	call, err := NewForkChatCall(msg)
	if err != nil {
		return nil, err
	}
	runtime, ok := c.runtime.(ForkChatSessionRuntime)
	if !ok {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "fork_chat_runtime_boundary_missing", "llm-conversation", "dispatch_turn", nil)
	}
	settlementCtx, settlementObservation := runtimeeffects.WithCompletionSettlementObserver(ctx)
	resp, err := runtime.ContinueForkChatSession(settlementCtx, c.Session, call)
	if resp != nil && settlementObservation().Disposition == runtimeeffects.CompletionSettlementCurrent {
		resp.forkChatCompletionAcknowledged = true
	}
	if err != nil && (resp == nil || !resp.forkChatCompletionAcknowledged) {
		return resp, err
	}
	if resp == nil {
		return nil, nil
	}
	c.Messages = append(c.Messages, msg, resp.Message)
	c.TurnCount++
	return resp, err
}

func (c *Conversation) resolveToolCalls(ctx context.Context, initial *Response) (result *Response, retErr error) {
	resp := initial
	var cleanupErr error
	var committedDiagnostics error
	defer func() { retErr = errors.Join(cleanupErr, retErr) }()
	rounds := c.maxToolRounds
	if rounds <= 0 {
		rounds = defaultMaxToolRounds
	}
	for round := 0; round < rounds; round++ {
		if len(resp.ToolCalls) == 0 {
			if err := consumeCompletionContinuation(ctx, resp, nil, nil); err != nil {
				return nil, err
			}
			resp.completionCleanupDiagnostics = errors.Join(committedDiagnostics, resp.completionCleanupDiagnostics)
			return resp, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if surface, ok := capabilitySurfaceForResponse(resp); ok {
			ctx = managedcapabilities.WithContext(ctx, surface)
			if managedAgentExecutionContext(ctx) {
				if err := surface.Validate(); err != nil || surface.Authority.Kind != managedcapabilities.AuthorityProviderTurn ||
					c.Session == nil || surface.Authority.SessionID != strings.TrimSpace(c.Session.ID) {
					return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_turn_identity_mismatch", "llm-conversation", "authorize_tool_round", map[string]any{"surface_id": surface.ID})
				}
				actor, hasActor := models.ActorFromContext(ctx)
				actorIdentity, actorIdentityErr := actor.ConcreteIdentity()
				if !hasActor || actorIdentityErr != nil || !surface.MatchesActor(actorIdentity) ||
					!surface.MatchesActor(c.Session.MemoryIdentity) {
					return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_turn_identity_mismatch", "llm-conversation", "authorize_tool_round", map[string]any{"surface_id": surface.ID})
				}
				if token, hasToken := runtimeeffects.LifecycleTokenFromContext(ctx); hasToken && !surface.MatchesActor(token.Identity) {
					return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_turn_identity_mismatch", "llm-conversation", "authorize_tool_round", map[string]any{"surface_id": surface.ID})
				}
				flowInstance := surface.ActorIdentity.FlowInstance()
				ctx = runtimeeffects.WithUsageTarget(ctx, runtimeeffects.UsageTarget{
					Kind: runtimeeffects.UsageTargetAgentTurn, ID: surface.Authority.ID, RunID: surface.Authority.RunID,
					AgentID: surface.ActorID, AgentIdentity: surface.ActorIdentity,
					SessionID: surface.Authority.SessionID, Memory: c.Session.Memory,
					FlowInstance: flowInstance, EntityID: strings.TrimSpace(actor.EffectiveEntityID()),
				})
				authority, hasAuthority := runtimeeffects.AuthorityFromContext(ctx)
				if !hasAuthority || !runtimeeffects.ProviderTurnTargetMatchesCapabilitySurface(authority.Target, surface) {
					return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_effect_target_missing", "llm-conversation", "authorize_tool_round", map[string]any{"surface_id": surface.ID})
				}
			}
		} else if managedAgentExecutionContext(ctx) {
			return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_surface_missing", "llm-conversation", "authorize_tool_round", nil)
		} else {
			ctx = withConversationForkSandboxToolsForTurn(ctx, c.turnToolDefinitions(), resp)
		}
		toolPayload, executed, err := c.executeToolResponse(ctx, resp)
		if err != nil {
			return nil, err
		}
		terminal := shouldTerminateAfterToolCalls(executed)
		var successor *agentframe.ToolContinuation
		var terminalResult *agentframe.ToolContinuation
		if c.kind == conversationManaged {
			continuation, continuationErr := agentframe.NewToolContinuation(c.lastFrameID, json.RawMessage(toolPayload))
			if continuationErr != nil {
				return nil, runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, "managed_tool_continuation_invalid", "llm-conversation", "continue_tool_round", nil, continuationErr)
			}
			if terminal {
				terminalResult = &continuation
			} else {
				successor = &continuation
			}
		}
		if err := consumeCompletionContinuation(ctx, resp, successor, terminalResult); err != nil {
			return nil, err
		}
		committedDiagnostics = errors.Join(committedDiagnostics, resp.completionCleanupDiagnostics)
		if terminal {
			terminal := *resp
			terminal.ToolCalls = nil
			terminal.completionCleanupDiagnostics = committedDiagnostics
			return &terminal, nil
		}
		toolMsg := Message{Role: "tool", Content: toolPayload}
		var next *Response
		if c.kind == conversationManaged {
			if c.causalEvent == nil {
				return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_causal_event_missing", "llm-conversation", "continue_tool_round", nil)
			}
			next, err = c.continueManagedProviderCall(ctx, successor.Draft(*c.causalEvent), resp, nil)
		} else {
			next, err = c.continueForkChatOnce(ctx, toolMsg)
		}
		if err != nil {
			if c.kind != conversationForkChat || next == nil || !next.forkChatCompletionAcknowledged {
				return next, err
			}
			cleanupErr = errors.Join(cleanupErr, err)
		}
		if next == nil {
			return nil, nil
		}
		resp = next
	}
	return nil, runtimefailures.New(runtimefailures.ClassBudgetExhausted, "tool_round_budget_exhausted", "llm-conversation", "resolve_tool_calls", map[string]any{
		"budget_kind": "tool_rounds",
		"actual":      rounds,
		"limit":       rounds,
	})
}

func (c *Conversation) executeToolCalls(ctx context.Context, calls []ToolCall) (string, []executedToolCall, error) {
	return c.executeToolResponse(ctx, &Response{ToolCalls: calls})
}

func (c *Conversation) executeToolResponse(ctx context.Context, response *Response) (string, []executedToolCall, error) {
	if response == nil {
		return "", nil, runtimefailures.New(runtimefailures.ClassSchemaInvalid, "tool_response_missing", "llm-conversation", "execute_tool", nil)
	}
	calls := response.ToolCalls
	if managedAgentExecutionContext(ctx) {
		surface, ok := managedcapabilities.FromContext(ctx)
		if !ok {
			return "", nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_surface_missing", "llm-conversation", "execute_tool", nil)
		}
		ctx = toolcapabilities.WithContext(ctx, surface.CapabilitySet())
	}
	ctx = c.withToolCapabilities(ctx)
	results := make([]map[string]any, 0, len(calls))
	providerContents := make([]providerToolContent, 0, len(calls))
	executed := make([]executedToolCall, 0, len(calls))
	for callIndex, tc := range calls {
		var providerContent providerToolContent
		terminal := toolIsTerminalInContext(ctx, tc.Name)
		callIdentity := completionToolCallIdentity(c.TurnCount, callIndex, tc)
		callCtx := runtimeeffects.WithLogicalOperationIdentitySegment(ctx, callIdentity)
		out, transported, err := c.executeResponseToolCall(callCtx, response, tc, terminal, callIdentity)
		entry := map[string]any{
			"name": tc.Name,
		}
		if id := strings.TrimSpace(tc.ID); id != "" {
			entry["tool_call_id"] = id
		}
		if err == nil {
			projected := out
			var projectErr error
			if !transported {
				projected, projectErr = c.projectToolResult(callCtx, tc.Name, tc.Arguments, out)
			}
			if projectErr != nil {
				err = projectErr
			} else {
				entry["ok"] = true
				entry["result"] = projected
				content, contentErr := renderToolOutput(out, projected, terminal)
				if contentErr != nil {
					return "", executed, contentErr
				}
				providerContent = content
			}
		}
		if err != nil {
			entry["ok"] = false
			failure := runtimefailures.Normalize(err, "llm-conversation", "execute_tool")
			if transported && failure.Class == runtimefailures.ClassOutcomeUncertain {
				// A new model round could mint another call for a tool that already
				// committed. Keep the existing continuation unconsumed instead.
				return "", executed, err
			}
			failureValue, valueErr := runtimefailures.AgentToolFailureValue(failure)
			if valueErr != nil {
				return "", executed, runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "tool_failure_envelope_encode_failed", "llm-conversation", "deliver_tool_result", map[string]any{"tool": strings.TrimSpace(tc.Name)}, valueErr)
			}
			entry["failure"] = failureValue
			content, contentErr := renderToolFailure(failure)
			if contentErr != nil {
				return "", executed, contentErr
			}
			providerContent = providerToolContent{text: content}
		}
		results = append(results, entry)
		providerContents = append(providerContents, providerContent)
		executed = append(executed, executedToolCall{
			Name:     strings.TrimSpace(tc.Name),
			OK:       err == nil,
			Terminal: terminal,
		})
		if err != nil && !terminal {
			break
		}
	}
	b, err := json.Marshal(results)
	if err != nil {
		return "", executed, runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "tool_result_batch_marshal_failed", "llm-conversation", "marshal_tool_results", nil, err)
	}
	if len(b) > toolRelayMessageLimit(calls) {
		limitKind := "aggregate_tool_result_bytes"
		if toolCallBatchHasRoleScopedTypedRead(ctx, calls) {
			limitKind = "aggregate_typed_read_result_bytes"
		}
		return "", executed, runtimefailures.New(runtimefailures.ClassDataLimitExceeded, "aggregate_tool_result_limit_exceeded", "llm-conversation", "deliver_tool_results", map[string]any{
			"limit_kind": limitKind,
			"actual":     len(b),
			"limit":      toolRelayMessageLimit(calls),
		})
	}
	b, err = attachProviderToolContents(results, providerContents, toolRelayMessageLimit(calls))
	if err != nil {
		return "", executed, err
	}
	return strings.TrimSpace(string(b)), executed, nil
}

func (c *Conversation) executeResponseToolCall(ctx context.Context, response *Response, call ToolCall, terminal bool, occurrence string) (any, bool, error) {
	if mock, ok := c.runtime.(*MockRuntime); ok {
		if terminal && response.ToolOutputAuthority == nil && managedAgentExecutionContext(ctx) {
			return nil, false, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "tool_output_authority_missing", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(call.Name)})
		}
		var authority *ToolOutputAuthority
		if terminal {
			authority = response.ToolOutputAuthority
		}
		out, err := mock.executeTransportTool(ctx, c.Session, call, authority, occurrence)
		return out, true, err
	}
	if terminal && response.ToolOutputAuthority != nil {
		identity, err := response.ToolOutputAuthority.eventIdentity(occurrence)
		if err != nil {
			return nil, false, runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, "tool_output_event_identity_invalid", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(call.Name)}, err)
		}
		out, err := c.safeExecuteOutputEvent(ctx, call.Name, call.Arguments, identity)
		return out, false, err
	}
	if terminal && managedAgentExecutionContext(ctx) {
		return nil, false, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "tool_output_authority_missing", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(call.Name)})
	}
	out, err := c.safeExecuteTool(ctx, call.Name, call.Arguments)
	return out, false, err
}

func (c *Conversation) safeExecuteOutputEvent(ctx context.Context, name string, input any, identity ToolOutputEventIdentity) (out any, err error) {
	defer func() {
		if recover() != nil {
			err = runtimefailures.New(runtimefailures.ClassInternalFailure, "tool_executor_panic", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(name)})
			out = nil
		}
	}()
	executor, ok := c.toolExecutor.(ToolOutputEventExecutor)
	if !ok || executor == nil {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "tool_output_event_executor_missing", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(name)})
	}
	ctx = c.withToolCapabilities(ctx)
	return executor.ExecuteOutputEvent(ctx, name, input, identity)
}

func (c *Conversation) projectToolResult(ctx context.Context, name string, input any, result any) (any, error) {
	if result == nil {
		return nil, nil
	}
	b, err := json.Marshal(result)
	if err != nil {
		if toolIsRoleScopedTypedReadInContext(ctx, name) {
			return nil, toolresultpolicy.NewTypedReadResultMarshalError("llm-conversation", "tool_result.project", name, err)
		}
		return nil, runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "tool_result_marshal_failed", "llm-conversation", "tool_result.project", map[string]any{"tool": strings.TrimSpace(name)}, err)
	}
	if toolIsRoleScopedTypedReadInContext(ctx, name) {
		if len(b) > toolresultpolicy.MaxCompleteTypedReadResultBytes {
			return nil, toolresultpolicy.NewTypedReadResultTooLargeError("llm-conversation", "tool_result.project", name, len(b))
		}
		return result, nil
	}
	limit := toolRelayResultLimitForRuntime(ctx, c.runtime, c.turnToolDefinitions(), name, input)
	if len(b) <= limit {
		return result, nil
	}
	if !runtimeReadFileFollowUpAllowedForTurn(ctx, c.turnToolDefinitions()) {
		return map[string]any{
			"truncated": true,
			"bytes":     len(b),
			"preview":   clampRunes(string(b), maxToolResultPreviewRunes),
		}, nil
	}
	if relay, ok, err := relayOversizedToolResult(ctx, c.runtime, c.Session, name, b); ok {
		if err != nil {
			if _, typed := runtimefailures.As(err); typed {
				return nil, err
			}
			return nil, runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "tool_result_relay_write_failed", "llm-conversation", "persist_tool_result_relay", map[string]any{"tool": strings.TrimSpace(name)}, err)
		}
		followUp := map[string]any{
			"kind":        "runtime_read_file",
			"tool":        relay.ReadTool,
			"format":      relay.Format,
			"visibility":  relay.Visibility,
			"description": "full tool result stored in a runtime-accessible workspace file",
		}
		if len(relay.Chunks) > 0 {
			followUp["kind"] = "runtime_read_file_chunks"
			followUp["chunks"] = relay.Chunks
			followUp["description"] = "full tool result stored across runtime-accessible workspace chunk files; read chunks in order"
		} else {
			followUp["path"] = relay.Path
		}
		return map[string]any{
			"truncated": true,
			"bytes":     len(b),
			"preview":   clampRunes(string(b), maxToolResultPreviewRunes),
			"follow_up": followUp,
		}, nil
	}
	return map[string]any{
		"truncated": true,
		"bytes":     len(b),
		"preview":   clampRunes(string(b), maxToolResultPreviewRunes),
	}, nil
}

func (c *Conversation) turnToolDefinitions() []ToolDefinition {
	if c == nil {
		return nil
	}
	if c.Session != nil && len(c.Session.Tools) > 0 {
		return c.Session.Tools
	}
	return c.Tools
}

func shouldTerminateAfterToolCalls(calls []executedToolCall) bool {
	if len(calls) == 0 {
		return false
	}
	for _, call := range calls {
		if !call.OK || !call.Terminal {
			return false
		}
	}
	return true
}

func (c *Conversation) safeExecuteTool(ctx context.Context, name string, input any) (out any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = runtimefailures.New(runtimefailures.ClassInternalFailure, "tool_executor_panic", "llm-conversation", "execute_tool", map[string]any{"tool": strings.TrimSpace(name)})
			out = nil
		}
	}()
	ctx = c.withToolCapabilities(ctx)
	return c.toolExecutor.Execute(ctx, name, input)
}

func toolIsTerminalInContext(ctx context.Context, name string) bool {
	set, ok := toolcapabilities.FromContext(ctx)
	if !ok {
		return false
	}
	cap, ok := set.Capability(name)
	if !ok {
		return false
	}
	return cap.Kind == toolcapabilities.KindEmit
}

func (c *Conversation) withToolCapabilities(ctx context.Context) context.Context {
	if c == nil || c.toolExecutor == nil || ctx == nil {
		return ctx
	}
	if surface, ok := managedcapabilities.FromContext(ctx); ok {
		return toolcapabilities.WithContext(ctx, surface.CapabilitySet())
	}
	actor, ok := models.ActorFromContext(ctx)
	if !ok {
		return ctx
	}
	if c.toolExecutor == nil {
		return ctx
	}
	defs := c.turnToolDefinitions()
	names := make([]string, 0, len(defs))
	for _, def := range defs {
		name := strings.TrimSpace(def.Name)
		if name == "" {
			continue
		}
		names = append(names, name)
	}
	if contextAware, ok := c.toolExecutor.(ContextAwareCapabilityToolExecutor); ok {
		return toolcapabilities.WithContext(ctx, contextAware.ToolCapabilitiesForActorInContext(ctx, actor, names, nil))
	}
	return toolcapabilities.WithContext(ctx, c.toolExecutor.ToolCapabilitiesForActor(actor, names, nil))
}

func (c *Conversation) plannedToolInputs(ctx context.Context) ([]ToolDefinition, toolcapabilities.Set, error) {
	if c == nil || c.toolExecutor == nil {
		return nil, toolcapabilities.Set{}, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_executor_missing", "llm-conversation", "plan_turn", nil)
	}
	actor, ok := models.ActorFromContext(ctx)
	if !ok {
		return nil, toolcapabilities.Set{}, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "managed_capability_actor_missing", "llm-conversation", "plan_turn", nil)
	}
	definitions, err := ConcreteManagedToolDefinitions(c.runtime, actor, c.turnToolDefinitions())
	if err != nil {
		return nil, toolcapabilities.Set{}, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_capability_plan_invalid", "llm-conversation", "prepare_turn", map[string]any{"validation_error": err.Error()}, err)
	}
	names := make([]string, 0, len(definitions))
	for _, def := range definitions {
		if name := strings.TrimSpace(def.Name); name != "" {
			names = append(names, name)
		}
	}
	if contextAware, ok := c.toolExecutor.(ContextAwareCapabilityToolExecutor); ok {
		return definitions, contextAware.ToolCapabilitiesForActorInContext(ctx, actor, names, nil), nil
	}
	return definitions, c.toolExecutor.ToolCapabilitiesForActor(actor, names, nil), nil
}

func managedAgentExecutionContext(ctx context.Context) bool {
	authority, ok := runtimeeffects.AuthorityFromContext(ctx)
	if ok {
		return authority.Kind == runtimeeffects.AuthorityNormalAgent || authority.Kind == runtimeeffects.AuthoritySelectedContractFork
	}
	admission, admitted := managedexecution.FromContext(ctx)
	_, hasLifecycle := runtimeeffects.LifecycleTokenFromContext(ctx)
	return admitted && admission.AuthorizesNormal() && hasLifecycle
}

func toolIsRoleScopedTypedReadInContext(ctx context.Context, name string) bool {
	set, ok := toolcapabilities.FromContext(ctx)
	if !ok {
		return false
	}
	return toolresultpolicy.IsRoleScopedTypedReadInContext(set, name)
}

func toolCallBatchHasRoleScopedTypedRead(ctx context.Context, calls []ToolCall) bool {
	for _, call := range calls {
		if toolIsRoleScopedTypedReadInContext(ctx, call.Name) {
			return true
		}
	}
	return false
}

func runtimeReadFileFollowUpAllowedForTurn(ctx context.Context, tools []ToolDefinition) bool {
	if surface, ok := managedcapabilities.FromContext(ctx); ok {
		capability, found := surface.Capability("read_file")
		return found && capability.Visible && capability.Callable
	}
	if managedAgentExecutionContext(ctx) {
		return false
	}
	if usable, ok := conversationForkSandboxToolsForTurnFromContext(ctx); ok {
		for _, name := range usable {
			if name == "read_file" {
				return true
			}
		}
		return false
	}
	for _, name := range conversationForkSandboxPlannedTools(tools) {
		if name == "read_file" {
			return true
		}
	}
	return false
}

func relayOversizedToolResult(ctx context.Context, runtime Runtime, session *Session, name string, rawJSON []byte) (toolResultRelayRef, bool, error) {
	writer, ok := runtime.(oversizedToolResultRelayWriter)
	if !ok {
		return toolResultRelayRef{}, false, nil
	}
	relay, err := writer.PersistOversizedToolResultRelay(ctx, session, name, rawJSON)
	return relay, true, err
}

func toolRelayResultLimitForRuntime(ctx context.Context, runtime Runtime, tools []ToolDefinition, name string, input any) int {
	limit := toolRelayResultLimit(name)
	if _, ok := runtime.(oversizedToolResultRelayWriter); ok && helperReadFileShouldUseGenericRelayLimit(ctx, tools, name, input) {
		return maxToolResultBytes
	}
	return limit
}

func helperReadFileShouldUseGenericRelayLimit(ctx context.Context, tools []ToolDefinition, name string, input any) bool {
	if !toolIsLargeRelayFileRead(name) {
		return false
	}
	if toolInputTargetsRuntimeRelayPath(input) {
		return false
	}
	return !runtimeReadFileFollowUpAllowedForTurn(ctx, tools)
}

func toolRelayResultLimit(name string) int {
	if toolIsLargeRelayFileRead(name) {
		return maxReadFileResultBytes
	}
	return maxToolResultBytes
}

func toolRelayMessageLimit(calls []ToolCall) int {
	for _, call := range calls {
		if toolIsLargeRelayFileRead(call.Name) {
			return maxReadFileMessageBytes
		}
	}
	return maxToolMessageBytes
}

func toolIsLargeRelayFileRead(name string) bool {
	return runtimeidentity.CanonicalToolName(name) == "read_file"
}

func toolInputTargetsRuntimeRelayPath(input any) bool {
	rawPath := strings.TrimSpace(toolInputPath(input))
	if rawPath == "" {
		return false
	}
	cleaned := strings.TrimSpace(rawPath)
	if strings.HasPrefix(cleaned, "/"+workspaceToolResultRelayDir+"/") {
		return true
	}
	return strings.Contains(cleaned, "/"+workspaceToolResultRelayDir+"/")
}

func toolInputPath(input any) string {
	switch v := input.(type) {
	case map[string]any:
		if path, ok := v["path"].(string); ok {
			return strings.TrimSpace(path)
		}
	case map[string]string:
		return strings.TrimSpace(v["path"])
	}
	var pathCarrier struct {
		Path string `json:"path"`
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return ""
	}
	if err := json.Unmarshal(raw, &pathCarrier); err != nil {
		return ""
	}
	return strings.TrimSpace(pathCarrier.Path)
}

func withConversationForkSandboxToolsForTurn(ctx context.Context, tools []ToolDefinition, resp *Response) context.Context {
	usable := conversationForkSandboxUsableToolsForTurn(tools, resp)
	return context.WithValue(ctx, conversationForkSandboxToolsContextKey{}, conversationForkSandboxToolsContextValue{tools: append([]string(nil), usable...)})
}

func conversationForkSandboxToolsForTurnFromContext(ctx context.Context) ([]string, bool) {
	if ctx == nil {
		return nil, false
	}
	v, ok := ctx.Value(conversationForkSandboxToolsContextKey{}).(conversationForkSandboxToolsContextValue)
	if !ok {
		return nil, false
	}
	return append([]string(nil), v.tools...), true
}

func clampRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "...(truncated)"
}

// InjectAsyncToolResult stages the event-owned result until the managed base
// session has been prepared. A scope reset can then retry without losing it.
func (c *Conversation) InjectAsyncToolResult(ctx context.Context, toolName string, ok bool, result any, errText string) error {
	entry := map[string]any{"name": strings.TrimSpace(toolName)}
	if ok {
		entry["ok"] = true
		entry["result"] = result
	} else {
		entry["ok"] = false
		entry["error"] = strings.TrimSpace(errText)
		if result != nil {
			entry["result"] = result
		}
	}
	b, err := json.Marshal([]map[string]any{entry})
	if err != nil {
		return fmt.Errorf("marshal async tool result: %w", err)
	}
	msg := Message{Role: "tool", Content: strings.TrimSpace(string(b))}
	c.pendingAsync = &msg
	return nil
}

func (c *Conversation) ClearPendingAsync() {
	if c != nil {
		c.pendingAsync = nil
		if c.Session != nil {
			c.Session.pendingAsync = nil
		}
	}
}

func (c *Conversation) Reset() {
	c.Session = nil
	c.Messages = nil
	c.TurnCount = 0
	c.causalEvent = nil
	c.lastFrameID = ""
}
