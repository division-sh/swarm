package manager

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimeagentcontrol "github.com/division-sh/swarm/internal/runtime/agentcontrol"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimeagenttopology "github.com/division-sh/swarm/internal/runtime/agenttopology"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	workspace "github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/google/uuid"
)

type AgentDirectiveRunTargetResolver interface {
	ResolveAgentDirectiveRunTarget(ctx context.Context, identity runtimeagentidentity.Identity) (runtimeagentcontrol.RunTargetResolution, error)
}

const DefaultShutdownGrace = 30 * time.Second

const (
	directiveExecutionLease           = 2 * time.Minute
	directiveExecutionHeartbeat       = 30 * time.Second
	directiveOperationTTL             = 24 * time.Hour
	directiveHeartbeatRenewalTimeout  = 5 * time.Second
	directiveHeartbeatShutdownTimeout = 5 * time.Second
)

type directiveHeartbeatConfig struct {
	interval        time.Duration
	renewalTimeout  time.Duration
	shutdownTimeout time.Duration
}

func defaultDirectiveHeartbeatConfig() directiveHeartbeatConfig {
	return directiveHeartbeatConfig{
		interval:        directiveExecutionHeartbeat,
		renewalTimeout:  directiveHeartbeatRenewalTimeout,
		shutdownTimeout: directiveHeartbeatShutdownTimeout,
	}
}

func (c directiveHeartbeatConfig) normalized() directiveHeartbeatConfig {
	defaults := defaultDirectiveHeartbeatConfig()
	if c.interval <= 0 {
		c.interval = defaults.interval
	}
	if c.renewalTimeout <= 0 {
		c.renewalTimeout = defaults.renewalTimeout
	}
	if c.shutdownTimeout <= 0 {
		c.shutdownTimeout = defaults.shutdownTimeout
	}
	return c
}

var errRuntimeShuttingDown = errors.New("runtime shutting down")

type ShutdownOptions struct {
	Grace time.Duration
}

func DefaultShutdownOptions() ShutdownOptions {
	return ShutdownOptions{Grace: DefaultShutdownGrace}
}

func ResolveShutdownGrace(grace time.Duration) (time.Duration, error) {
	switch {
	case grace < 0:
		return 0, fmt.Errorf("shutdown grace must be positive: %s", grace)
	case grace == 0:
		return DefaultShutdownGrace, nil
	default:
		return grace, nil
	}
}

func (am *AgentManager) Restart(ctx context.Context, req runtimeagentcontrol.RestartRequest) (runtimeagentcontrol.RestartResult, error) {
	if am.shutdownAdmissionClosed() {
		return runtimeagentcontrol.RestartResult{}, errRuntimeShuttingDown
	}
	agentID := strings.TrimSpace(req.AgentID)
	if agentID == "" {
		return runtimeagentcontrol.RestartResult{}, errors.New("agent id is required")
	}
	identity, err := am.lifecycle.resolveAgentTarget(req.RunID, agentID, req.FlowInstance, false)
	if err != nil {
		return runtimeagentcontrol.RestartResult{}, err
	}
	if _, ok := am.lifecycle.executionSnapshotByIdentity(identity); !ok {
		return runtimeagentcontrol.RestartResult{}, agentControlNotFound(identity.Description())
	}

	if ctx == nil {
		ctx = context.Background()
	}
	ctx, err = am.bindRuntimeOperationContext(ctx)
	if err != nil {
		return runtimeagentcontrol.RestartResult{}, err
	}
	operationID := strings.TrimSpace(req.OperationID)
	if operationID == "" {
		operationID = uuid.NewString()
	}
	if _, err := am.replaceExecutionIdentityConfigWithTopology(ctx, identity, "restart", operationID, nil, am.semanticSource, nil, nil); err != nil {
		return runtimeagentcontrol.RestartResult{}, err
	}
	token, _ := am.lifecycle.tokenIdentity(identity)
	return runtimeagentcontrol.RestartResult{
		RunID: identity.RunID, AgentID: agentID, FlowInstance: identity.FlowInstance(), OperationID: operationID, Generation: token.Generation,
	}, nil
}

func (am *AgentManager) Shutdown() error {
	return am.ShutdownWithOptions(DefaultShutdownOptions())
}

// CheckShutdownAdmission keeps individual retirement from joining work behind
// an unresolved whole-set fence. Only its aggregate owner may enable draining.
func (am *AgentManager) CheckShutdownAdmission() error {
	am.lifecycle.mu.Lock()
	defer am.lifecycle.mu.Unlock()
	if sourceSetTransitionTerminalDraining(am.lifecycle.sourceSetTransition) {
		return nil
	}
	return am.lifecycle.sourceSetTransitionConflictLocked("shutdown_manager", runtimeagentidentity.Identity{})
}

func (am *AgentManager) ShutdownWithOptions(opts ShutdownOptions) error {
	return am.shutdownWithBudget(opts, nil)
}

// ShutdownWithDrainContext uses the host's existing stop budget for this caller
// and any transition it elects, without changing an already elected transition.
func (am *AgentManager) ShutdownWithDrainContext(ctx context.Context, grace time.Duration) error {
	return am.shutdownWithBudget(ShutdownOptions{Grace: grace}, ctx)
}

func (am *AgentManager) shutdownWithBudget(opts ShutdownOptions, budget context.Context) error {
	grace, err := ResolveShutdownGrace(opts.Grace)
	if err != nil {
		return err
	}
	if err := am.CheckShutdownAdmission(); err != nil {
		return err
	}
	drainCtx := budget
	if drainCtx == nil {
		var cancelDrain context.CancelFunc
		drainCtx, cancelDrain = context.WithTimeout(context.Background(), grace)
		defer cancelDrain()
	}
	transition := am.lifecycle.prepareShutdownTransitionWithBudget(true, grace, budget)
	if transition == nil {
		var dependencyErr error
		if am.lifecycle.shutdownJoin != nil && am.runtimeShutdownAdmissionClosed != nil && am.runtimeShutdownAdmissionClosed() {
			dependencyErr = am.lifecycle.shutdownJoin.JoinManagerShutdownDependencies(drainCtx)
		}
		// A joined run can retain exact activation cleanup after a failed settlement.
		return errors.Join(dependencyErr, am.retireDynamicFlowAttemptsAfterJoin(context.WithoutCancel(am.runtimeContext())))
	}
	executor, claimed, err := am.lifecycle.claimUnwatchedTransition(transition, runtimeLifecycleTransitionShutdown)
	if err != nil {
		return err
	}
	if claimed {
		go am.completeClaimedShutdownTransition(transition, executor)
	}
	return waitForRuntimeLifecycleTransitionContext(drainCtx, transition, grace, "shutdown drain")
}

func waitForRuntimeLifecycleTransition(transition *runtimeLifecycleTransition, grace time.Duration, operation string) error {
	ctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	return waitForRuntimeLifecycleTransitionContext(ctx, transition, grace, operation)
}

func waitForRuntimeLifecycleTransitionContext(ctx context.Context, transition *runtimeLifecycleTransition, grace time.Duration, operation string) error {
	if transition == nil {
		return nil
	}
	timedOut := false
	select {
	case <-transition.done:
	case <-ctx.Done():
		timedOut = true
		<-transition.done
	}
	if !timedOut {
		return transition.result
	}
	timeoutErr := fmt.Errorf("agent manager %s timed out after %s", strings.TrimSpace(operation), grace)
	if transition.result != nil {
		return errors.Join(timeoutErr, transition.result)
	}
	return timeoutErr
}

func (am *AgentManager) Count() int {
	return len(am.lifecycle.executionIdentities())
}

func (am *AgentManager) IsRunning() bool {
	_, _, running := am.lifecycle.runSnapshot()
	// Admission closes before accepted work and its producers finish.
	if running && am.runtimeShutdownAdmissionClosed != nil && am.runtimeShutdownAdmissionClosed() {
		return false
	}
	return running
}

func (am *AgentManager) isShuttingDown() bool {
	if am == nil {
		return false
	}
	phase := am.lifecycle.phaseSnapshot()
	return phase == runtimeLifecycleShuttingDown || phase == runtimeLifecycleResetting
}

func (am *AgentManager) shutdownAdmissionClosed() bool {
	if am == nil {
		return false
	}
	return am.shutdownAdmissionClosedLocked()
}

func (am *AgentManager) shutdownAdmissionClosedLocked() bool {
	if am == nil {
		return false
	}
	phase := am.lifecycle.phaseSnapshot()
	if phase == runtimeLifecycleShuttingDown || phase == runtimeLifecycleResetting {
		return true
	}
	if am.runtimeShutdownAdmissionClosed != nil {
		return am.runtimeShutdownAdmissionClosed()
	}
	return false
}

func (am *AgentManager) ResolveAgentConfig(runID, agentID, flowInstance string) (runtimeactors.AgentConfig, error) {
	identity, err := am.lifecycle.resolvePublishedAgentTarget(runID, agentID, flowInstance)
	if err != nil {
		return runtimeactors.AgentConfig{}, err
	}
	execution, ok := am.lifecycle.publishedExecutionSnapshotByIdentity(identity)
	if !ok {
		return runtimeactors.AgentConfig{}, fmt.Errorf("%w: %s", ErrAgentNotFound, identity.Description())
	}
	return execution.Config, nil
}

type AgentFrameConfig struct {
	Config     runtimeactors.AgentConfig
	BundleHash string
}

// ResolveAgentFrameConfig performs exact operator inspection selection. Root
// and flow-instance coordinates are explicit so same-slug siblings cannot be
// selected through the broader runtime convenience resolver.
func (am *AgentManager) ResolveAgentFrameConfig(runID, agentID, flowInstance string, root bool) (AgentFrameConfig, error) {
	runID = strings.TrimSpace(runID)
	flowInstanceIsExact := root || exactAgentFrameFlowInstance(flowInstance)
	if !exactAgentFrameScalar(runID) || !exactAgentFrameScalar(agentID) || root == (flowInstance != "") || !flowInstanceIsExact {
		return AgentFrameConfig{}, fmt.Errorf("agent frame selection requires run_id, agent_id, and exactly one of root or flow_instance")
	}
	var matches []runtimeactors.AgentConfig
	for _, cfg := range am.ListAgentConfigs() {
		identity, err := cfg.ConcreteIdentity()
		if err != nil || identity.RunID != runID || identity.AgentID() != agentID {
			continue
		}
		if (root && identity.Route.Presence == runtimeagentidentity.RouteRoot) || (!root && identity.FlowInstance() == flowInstance) {
			matches = append(matches, cfg)
		}
	}
	if len(matches) == 0 {
		return AgentFrameConfig{}, fmt.Errorf("%w: exact agent frame selector", ErrAgentNotFound)
	}
	if len(matches) != 1 {
		return AgentFrameConfig{}, fmt.Errorf("agent frame selector is ambiguous")
	}
	fact := am.semanticReadinessSource.fact
	if err := fact.Validate(); err != nil {
		return AgentFrameConfig{}, fmt.Errorf("agent frame bundle source: %w", err)
	}
	return AgentFrameConfig{Config: matches[0], BundleHash: fact.BundleHash()}, nil
}

func (am *AgentManager) getAgentConfigIdentity(identity runtimeagentidentity.Identity) (runtimeactors.AgentConfig, bool) {
	// Attachment reconciliation needs retained predecessor facts, not live admission.
	execution, ok := am.lifecycle.executionSnapshotByIdentity(identity)
	return execution.Config, ok
}

func (am *AgentManager) ListAgentConfigs() []runtimeactors.AgentConfig {
	return am.lifecycle.executionConfigs()
}

type poisonPanicKey struct {
	Agent   runtimeagentidentity.Identity
	EventID string
}

func (am *AgentManager) poisonKey(identity runtimeagentidentity.Identity, eventID string) (poisonPanicKey, error) {
	identity = identity.Normalize()
	if err := identity.Validate(); err != nil {
		return poisonPanicKey{}, err
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return poisonPanicKey{}, fmt.Errorf("poison event id is required")
	}
	return poisonPanicKey{Agent: identity, EventID: eventID}, nil
}

func (am *AgentManager) incrementPoisonPanicCount(identity runtimeagentidentity.Identity, eventID string) (int, error) {
	key, err := am.poisonKey(identity, eventID)
	if err != nil {
		return 0, err
	}
	am.poisonMu.Lock()
	defer am.poisonMu.Unlock()
	am.poisonPanicCounts[key]++
	return am.poisonPanicCounts[key], nil
}

func (am *AgentManager) clearPoisonPanicCount(identity runtimeagentidentity.Identity, eventID string) {
	key, err := am.poisonKey(identity, eventID)
	if err != nil {
		return
	}
	am.poisonMu.Lock()
	defer am.poisonMu.Unlock()
	delete(am.poisonPanicCounts, key)
}

func (am *AgentManager) quarantinePoisonEvent(ctx context.Context, agentID string, evt events.Event, count int, panicFailure runtimefailures.Envelope) {
	affectedCount, shouldEmit := am.recordPoisonQuarantine(strings.TrimSpace(string(evt.Type())), evt.EntityID())
	if !shouldEmit {
		return
	}
	payload := map[string]any{
		"event_name":            strings.TrimSpace(string(evt.Type())),
		"reason_code":           "repeated_agent_panic",
		"panic_count":           count,
		"affected_entity_count": affectedCount,
		"last_failure":          panicFailure,
		"timestamp":             time.Now().UTC().Format(time.RFC3339Nano),
	}
	eventCtx := am.runtimePlatformControlEventContext(ctx)
	quarantined, constructErr := newPlatformCausalRuntimeControlEvent(events.LineageFromEvent(evt), events.EventType("platform.event_quarantined"), mustJSON(payload), events.EventEnvelope{}, time.Now().UTC())
	if constructErr != nil {
		return
	}
	if err := am.bus.Publish(eventCtx, quarantined); err != nil {
		if am.bus != nil {
			am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
				Level:     "error",
				Component: "agent-manager",
				Action:    "publish_event_quarantined_failed",
				EventID:   strings.TrimSpace(evt.ID()),
				EventType: strings.TrimSpace(string(evt.Type())),
				AgentID:   strings.TrimSpace(agentID),
				EntityID:  strings.TrimSpace(evt.EntityID()),
				Failure:   failureEnvelope(err, "agent-manager", "publish_event_quarantined"),
			})
		}
	}
}

func (am *AgentManager) recordPoisonQuarantine(eventName, entityID string) (int, bool) {
	eventName = strings.TrimSpace(eventName)
	entityID = strings.TrimSpace(entityID)
	if eventName == "" {
		return 0, false
	}
	if entityID == "" {
		entityID = "__unknown__"
	}
	am.poisonMu.Lock()
	defer am.poisonMu.Unlock()
	if am.poisonEventEntities[eventName] == nil {
		am.poisonEventEntities[eventName] = map[string]struct{}{}
	}
	am.poisonEventEntities[eventName][entityID] = struct{}{}
	affectedCount := len(am.poisonEventEntities[eventName])
	if affectedCount < poisonEventEntityThreshold {
		return affectedCount, false
	}
	if am.poisonEventEmitted[eventName] {
		return affectedCount, false
	}
	am.poisonEventEmitted[eventName] = true
	return affectedCount, true
}

func deterministicOutputEventID(inbound events.Event, identity runtimeagentidentity.Identity, index int, out events.Event) (string, error) {
	return DeterministicOutputEventID(inbound, identity, index, out)
}

func (am *AgentManager) defaultManagerAgentID(cfg runtimeactors.AgentConfig) string {
	if managerID := normalizedManagerFallback(cfg, cfg.ManagerFallback); managerID != "" {
		return managerID
	}
	if source := am.semanticSource; source != nil {
		if _, entry, ok := semanticview.ResolveAgentRegistryEntry(source, cfg); ok {
			if managerID := normalizedManagerFallback(cfg, strings.TrimSpace(entry.ManagerFallback)); managerID != "" {
				return managerID
			}
		}
	}
	return ""
}

func normalizedManagerFallback(cfg runtimeactors.AgentConfig, managerID string) string {
	managerID = strings.TrimSpace(managerID)
	if managerID == "" {
		return ""
	}
	return managerID
}

func flowPathFromAgentConfig(cfg runtimeactors.AgentConfig) string {
	return cfg.CanonicalFlowPath()
}

type EventExistenceReader interface {
	EventExists(ctx context.Context, eventID string) (bool, error)
}

func (am *AgentManager) shouldSkipAlreadyPublishedOutput(ctx context.Context, eventID string) bool {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return false
	}
	reader := am.roles.EventExistence
	if reader == nil {
		return false
	}
	exists, err := reader.EventExists(ctx, eventID)
	if err != nil {
		return false
	}
	return exists
}

func (am *AgentManager) safeProcessEventOwned(ctx context.Context, agent Agent, evt events.Event) (err error, panicked bool, panicText string, stackTrace string) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			panicText = fmt.Sprint(r)
			stackTrace = strings.TrimSpace(string(debug.Stack()))
		}
	}()
	err = am.processEventDetailedOwned(ctx, agent, evt).err
	return
}

func (am *AgentManager) SendDirective(ctx context.Context, req runtimeagentcontrol.SendDirectiveRequest) (runtimeagentcontrol.SendDirectiveResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var err error
	ctx, err = am.bindRuntimeOperationContext(ctx)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	if am.bus == nil {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.New("event bus is not configured")
	}
	ctx, err = am.bus.AdmitSourceArtifactFact(ctx)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	if am.shutdownAdmissionClosed() {
		return runtimeagentcontrol.SendDirectiveResult{}, agentControlNotRunning(req.AgentID, runtimeagentcontrol.StatusTerminated)
	}
	agentID := strings.TrimSpace(req.AgentID)
	req.AgentID = agentID
	req.FlowInstance = strings.Trim(strings.TrimSpace(req.FlowInstance), "/")
	req.Directive = strings.TrimSpace(req.Directive)
	req.RunID = strings.TrimSpace(req.RunID)
	req.Source = strings.TrimSpace(req.Source)
	if req.Source == "" {
		req.Source = runtimeagentcontrol.DirectiveSourceInternalRuntime
	}
	req.OperatorID = strings.TrimSpace(req.OperatorID)
	req.ActorTokenID = strings.TrimSpace(req.ActorTokenID)
	if req.ActorTokenID == "" {
		req.ActorTokenID = req.OperatorID
	}
	if req.ActorTokenID == "" {
		req.ActorTokenID = "internal:" + req.Source
	}
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	req.RequestHash = strings.TrimSpace(req.RequestHash)
	if req.RequestHash == "" {
		req.RequestHash, err = directiveRequestHash(req)
		if err != nil {
			return runtimeagentcontrol.SendDirectiveResult{}, err
		}
	}
	if agentID == "" {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.New("agent id is required")
	}
	if req.Directive == "" {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.New("directive is required")
	}
	if req.RunID == "" {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.New("run_id is required")
	}
	var operationStore runtimeagentcontrol.DirectiveOperationStore
	if req.IdempotencyKey != "" {
		operationStore, err = am.directiveOperationStore()
		if err != nil {
			return runtimeagentcontrol.SendDirectiveResult{}, err
		}
		// Historical command outcomes do not elect or authorize a live actor.
		existing, found, err := loadDirectiveReplayOperation(ctx, operationStore, req)
		if err != nil {
			return runtimeagentcontrol.SendDirectiveResult{}, err
		}
		if found {
			return am.continueDirectiveOperation(ctx, operationStore, existing)
		}
	}
	identity, err := am.lifecycle.resolvePublishedAgentTarget(req.RunID, agentID, req.FlowInstance)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	req.FlowInstance = identity.FlowInstance()
	if operationStore == nil {
		operationStore, err = am.directiveOperationStore()
		if err != nil {
			return runtimeagentcontrol.SendDirectiveResult{}, err
		}
	}
	if _, err := am.directiveBoardAgentIdentity(identity); err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	target, err := am.resolveAgentDirectiveRunTarget(ctx, identity)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	now := time.Now().UTC()
	operationID := uuid.NewString()
	eventID := uuid.NewString()
	directiveEvent, err := runtimeagentcontrol.NewDirectiveEvent(req, target, operationID, eventID, now, am.executionPosture)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	admittedDirective, err := events.AdmitForPersistence(directiveEvent, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, fmt.Errorf("admit directive event: %w", err)
	}
	reservationCtx := runtimecorrelation.WithRunID(am.runtimePlatformControlEventContext(ctx), target.RunID)
	reservation, err := operationStore.ReserveDirectiveOperation(reservationCtx, runtimeagentcontrol.ReserveDirectiveOperationRequest{
		Operation: runtimeagentcontrol.DirectiveOperation{
			OperationID:      operationID,
			Method:           runtimeagentcontrol.DirectiveOperationMethod,
			ActorTokenID:     req.ActorTokenID,
			IdempotencyKey:   req.IdempotencyKey,
			RequestHash:      req.RequestHash,
			AgentIdentity:    identity,
			Directive:        req.Directive,
			RequestedRunID:   req.RunID,
			ResolvedRunID:    target.RunID,
			RunIDResolution:  target.Mode,
			Source:           req.Source,
			OperatorID:       req.OperatorID,
			DirectiveEventID: eventID,
			State:            runtimeagentcontrol.DirectiveOperationPrepared,
		},
		Event: admittedDirective,
		Now:   now,
	})
	if !reservation.Acknowledged {
		if err == nil {
			err = errors.New("directive reservation was not acknowledged")
		}
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	if err != nil {
		am.logDirectivePostcommitError(ctx, "directive_reservation_post_commit_failure", reservation.Operation.OperationID, err)
	}
	return am.continueDirectiveOperation(ctx, operationStore, reservation.Operation)
}

func loadDirectiveReplayOperation(ctx context.Context, store runtimeagentcontrol.DirectiveOperationStore, req runtimeagentcontrol.SendDirectiveRequest) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	existing, found, err := store.LoadDirectiveOperationByKey(ctx, runtimeagentcontrol.DirectiveOperationMethod, req.ActorTokenID, req.IdempotencyKey)
	if err != nil || !found {
		return existing, found, err
	}
	now := time.Now().UTC()
	terminal := existing.State == runtimeagentcontrol.DirectiveOperationSucceeded || existing.State == runtimeagentcontrol.DirectiveOperationFailed || existing.State == runtimeagentcontrol.DirectiveOperationCanceled
	if terminal && !existing.ExpiresAt.IsZero() && !existing.ExpiresAt.After(now) {
		existing, found, err = store.ReconcileDirectiveOperation(ctx, existing.OperationID, now, directiveOperationTTL)
		if err != nil || !found {
			return existing, found, err
		}
	}
	if existing.RequestHash != req.RequestHash || existing.AgentIdentity.RunID != req.RunID || !existing.AgentIdentity.MatchesAgentID(req.AgentID) || (req.FlowInstance != "" && existing.FlowInstance() != req.FlowInstance) {
		return existing, false, &runtimeagentcontrol.DirectiveIdempotencyConflictError{OriginalRequestHash: existing.RequestHash, ConflictingRequestHash: req.RequestHash, OperationID: existing.OperationID}
	}
	if existing.State == runtimeagentcontrol.DirectiveOperationExecuting && !existing.ExecutionLeaseExpiresAt.IsZero() && !existing.ExecutionLeaseExpiresAt.After(now) {
		existing, found, err = store.ReconcileDirectiveOperation(ctx, existing.OperationID, now, directiveOperationTTL)
		if err != nil {
			return existing, found, err
		}
		if !found {
			return existing, false, errors.New("directive operation disappeared during reconciliation")
		}
	}
	return existing, true, nil
}

func (am *AgentManager) logDirectivePostcommitError(ctx context.Context, action, operationID string, err error) {
	if am.bus == nil {
		return
	}
	_ = am.bus.LogRuntime(context.WithoutCancel(ctx), runtimepipeline.RuntimeLogEntry{
		Level: "warn", Component: "agent-manager", Action: action,
		Failure: failureEnvelope(err, "agent-manager", action),
		Detail:  map[string]any{"operation_id": operationID},
	})
}

func (am *AgentManager) directiveOperationStore() (runtimeagentcontrol.DirectiveOperationStore, error) {
	if am == nil || am.roles.DirectiveOperations == nil {
		return nil, errors.New("directive operation store is required")
	}
	return am.roles.DirectiveOperations, nil
}

func (am *AgentManager) directiveBoardAgentIdentity(identity runtimeagentidentity.Identity) (BoardInteractiveAgent, error) {
	execution, ok := am.lifecycle.publishedExecutionSnapshotByIdentity(identity)
	if !ok {
		return nil, agentControlNotFound(identity.Description())
	}
	chatAgent, ok := execution.Agent.(BoardInteractiveAgent)
	if !ok {
		return nil, agentControlNotRunning(identity.Description(), runtimeagentcontrol.StatusIdle)
	}
	return chatAgent, nil
}

func (am *AgentManager) continueDirectiveOperation(ctx context.Context, store runtimeagentcontrol.DirectiveOperationStore, op runtimeagentcontrol.DirectiveOperation) (runtimeagentcontrol.SendDirectiveResult, error) {
	op = op.Normalized()
	switch op.State {
	case runtimeagentcontrol.DirectiveOperationSucceeded:
		return directiveResultFromOperation(op)
	case runtimeagentcontrol.DirectiveOperationExecuted:
		finalized, err := store.FinalizeDirectiveSuccess(ctx, op.OperationID, time.Now().UTC(), directiveOperationTTL)
		if !finalized.Acknowledged {
			return runtimeagentcontrol.SendDirectiveResult{}, &runtimeagentcontrol.DirectiveOperationError{Err: runtimeagentcontrol.ErrDirectiveCompletionPending, Operation: op}
		}
		if err != nil {
			am.logDirectivePostcommitError(ctx, "directive_success_finalization_post_commit_failure", finalized.OperationID, err)
		}
		return directiveResultFromOperation(finalized)
	case runtimeagentcontrol.DirectiveOperationExecuting, runtimeagentcontrol.DirectiveOperationFailed, runtimeagentcontrol.DirectiveOperationIndeterminate, runtimeagentcontrol.DirectiveOperationCanceled:
		return runtimeagentcontrol.SendDirectiveResult{}, runtimeagentcontrol.ErrorForDirectiveOperation(op)
	case runtimeagentcontrol.DirectiveOperationPrepared:
		return am.executePreparedDirectiveOperation(ctx, store, op)
	default:
		return runtimeagentcontrol.SendDirectiveResult{}, runtimeagentcontrol.ErrorForDirectiveOperation(op)
	}
}

func joinDirectiveExecutionHeartbeat(heartbeatDone <-chan struct{}, shutdownTimeout time.Duration, admitted runtimeagentcontrol.DirectiveOperation) error {
	heartbeatShutdown := time.NewTimer(shutdownTimeout)
	select {
	case <-heartbeatDone:
		if !heartbeatShutdown.Stop() {
			select {
			case <-heartbeatShutdown.C:
			default:
			}
		}
	case <-heartbeatShutdown.C:
		admitted.State = runtimeagentcontrol.DirectiveOperationIndeterminate
		failure := runtimeagentcontrol.DirectiveHeartbeatShutdownUnconfirmedFailure()
		admitted.Failure = &failure
		return &runtimeagentcontrol.DirectiveOperationError{
			Err:       runtimeagentcontrol.ErrDirectiveOutcomeIndeterminate,
			Operation: admitted,
		}
	}
	return nil
}

func (am *AgentManager) finishCanceledDirectiveOperation(directiveCtx context.Context, directiveOrigin runtimeagentcontrol.DirectiveExecutionOrigin, turn runtimeeffects.TurnExecutionResult, providerSettlement runtimeeffects.CompletionSettlementObservation, executionErr error) (runtimeagentcontrol.SendDirectiveResult, error) {
	if turn.Attempt.Origin.Kind != runtimeeffects.CompletionOriginDirective || !turn.Attempt.Origin.Directive.Same(directiveOrigin) {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.Join(executionErr, errors.New("canceled directive substituted its admitted operation"))
	}
	canceled, settleErr := am.settleCanceledDirective(directiveCtx, turn, providerSettlement)
	if !canceled.Acknowledged || canceled.Validate() != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, errors.Join(executionErr, settleErr)
	}
	return runtimeagentcontrol.SendDirectiveResult{}, errors.Join(runtimeagentcontrol.ErrorForDirectiveOperation(canceled.Directive), executionErr, settleErr)
}

func (am *AgentManager) executePreparedDirectiveOperation(ctx context.Context, store runtimeagentcontrol.DirectiveOperationStore, op runtimeagentcontrol.DirectiveOperation) (runtimeagentcontrol.SendDirectiveResult, error) {
	lease, err := am.lifecycle.acquireExecutionIdentity(ctx, op.AgentIdentity, "execute_directive", false)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	defer lease.Release()
	chatAgent, ok := lease.Agent.(BoardInteractiveAgent)
	if !ok {
		return runtimeagentcontrol.SendDirectiveResult{}, agentControlNotRunning(op.AgentIdentity.Description(), runtimeagentcontrol.StatusIdle)
	}
	ownerID := uuid.NewString()
	admission, err := store.AdmitDirectiveExecution(lease.Context, runtimeagentcontrol.DirectiveExecutionAdmissionRequest{
		OperationID: op.OperationID, OwnerID: ownerID, Now: time.Now().UTC(), Lease: directiveExecutionLease,
		ExecutionPosture: am.executionPosture, Source: am.semanticSource,
	})
	if !admission.Acknowledged {
		if err == nil {
			err = errors.New("directive execution admission was not acknowledged")
		}
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	if err != nil {
		am.logDirectivePostcommitError(ctx, "directive_admission_post_commit_failure", admission.Operation.OperationID, err)
	}
	admitted := admission.Operation
	directiveOrigin, err := runtimeagentcontrol.NewDirectiveExecutionOrigin(admitted)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	directiveEvent := admission.Event.Event()
	directiveCtx := runtimecorrelation.WithRunID(lease.Context, strings.TrimSpace(directiveEvent.RunID()))
	directiveCtx = runtimebus.WithInboundEvent(directiveCtx, directiveEvent)
	directiveCtx = runtimeeffects.WithDirectiveCompletionOrigin(directiveCtx, directiveOrigin)
	directiveCtx = runtimeeffects.WithTurnInstanceSource(directiveCtx, am.semanticSource)
	directiveCtx = runtimeeffects.WithTurnInstanceOwnership(directiveCtx, admission.Ownership)
	directiveCtx, completionSettlement := runtimeeffects.WithCompletionSettlementObserver(directiveCtx)
	heartbeatConfig := am.directiveHeartbeat.normalized()
	heartbeatLease, err := am.beginWork(ctx, "directive heartbeat")
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	heartbeatCtx, stopHeartbeat := context.WithCancel(heartbeatLease.Context())
	heartbeatDone := make(chan struct{})
	go func() {
		defer func() { _ = heartbeatLease.Done() }()
		runDirectiveExecutionHeartbeat(heartbeatCtx, heartbeatDone, store, admitted.OperationID, ownerID, heartbeatConfig)
	}()
	turnCtx, turnOwner := runtimeeffects.WithTurnExecution(directiveCtx)
	defer func() { _, _ = turnOwner.Finish() }()
	if err := am.attachLogicalTurn(directiveCtx, turnOwner); err != nil {
		stopHeartbeat()
		<-heartbeatDone
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	response, executionErr := chatAgent.BoardStep(turnCtx, runtimeagentcontrol.BoardDirective{
		Directive:       admitted.Directive,
		Event:           directiveEvent,
		RunIDResolution: admitted.RunIDResolution,
		OperatorID:      admitted.OperatorID,
		Source:          admitted.Source,
	})
	turn, turnFinishErr := turnOwner.Finish()
	executionErr = errors.Join(executionErr, turnFinishErr)
	providerSettlement := completionSettlement()
	stopHeartbeat()
	if err := joinDirectiveExecutionHeartbeat(heartbeatDone, heartbeatConfig.shutdownTimeout, admitted); err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	if turn.Cancellation.Requested {
		return am.finishCanceledDirectiveOperation(directiveCtx, directiveOrigin, turn, providerSettlement, executionErr)
	}
	if executionErr != nil {
		if terminal, terminalErr := consumeProviderSettledDirective(ctx, store, admitted, directiveOrigin, providerSettlement); terminal || terminalErr != nil {
			return runtimeagentcontrol.SendDirectiveResult{}, terminalErr
		}
		executionFailure := runtimeagentcontrol.DirectiveBoardStepFailure(executionErr)
		failed, persistErr := store.FinalizeDirectiveFailure(ctx, admitted.OperationID, ownerID, executionFailure, time.Now().UTC(), directiveOperationTTL)
		if !failed.Acknowledged {
			admitted.State = runtimeagentcontrol.DirectiveOperationIndeterminate
			failure := runtimeagentcontrol.DirectiveFailurePersistenceUnconfirmedFailure()
			admitted.Failure = &failure
			return runtimeagentcontrol.SendDirectiveResult{}, &runtimeagentcontrol.DirectiveOperationError{Err: runtimeagentcontrol.ErrDirectiveOutcomeIndeterminate, Operation: admitted}
		}
		if persistErr != nil {
			am.logDirectivePostcommitError(ctx, "directive_failure_finalization_post_commit_failure", failed.OperationID, persistErr)
		}
		return runtimeagentcontrol.SendDirectiveResult{}, runtimeagentcontrol.ErrorForDirectiveOperation(failed)
	}
	result := runtimeagentcontrol.SendDirectiveResult{
		OK:                 true,
		AgentID:            admitted.AgentID(),
		FlowInstance:       admitted.FlowInstance(),
		OperationID:        admitted.OperationID,
		Response:           response,
		RunID:              admitted.ResolvedRunID,
		RunIDResolution:    admitted.RunIDResolution,
		DirectiveEventID:   admitted.DirectiveEventID,
		DirectiveEventType: string(directiveEvent.Type()),
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return runtimeagentcontrol.SendDirectiveResult{}, err
	}
	executed, err := store.RecordDirectiveExecuted(ctx, admitted.OperationID, ownerID, encoded, time.Now().UTC())
	if !executed.Acknowledged {
		admitted.State = runtimeagentcontrol.DirectiveOperationIndeterminate
		failure := runtimeagentcontrol.DirectiveResultPersistenceUnconfirmedFailure()
		admitted.Failure = &failure
		return runtimeagentcontrol.SendDirectiveResult{}, &runtimeagentcontrol.DirectiveOperationError{Err: runtimeagentcontrol.ErrDirectiveOutcomeIndeterminate, Operation: admitted}
	}
	if err != nil {
		am.logDirectivePostcommitError(ctx, "directive_result_recording_post_commit_failure", executed.OperationID, err)
	}
	finalized, err := store.FinalizeDirectiveSuccess(ctx, admitted.OperationID, time.Now().UTC(), directiveOperationTTL)
	if !finalized.Acknowledged {
		return runtimeagentcontrol.SendDirectiveResult{}, &runtimeagentcontrol.DirectiveOperationError{Err: runtimeagentcontrol.ErrDirectiveCompletionPending, Operation: executed}
	}
	if err != nil {
		am.logDirectivePostcommitError(ctx, "directive_success_finalization_post_commit_failure", finalized.OperationID, err)
	}
	return directiveResultFromOperation(finalized)
}

func consumeProviderSettledDirective(ctx context.Context, store runtimeagentcontrol.DirectiveOperationStore, admitted runtimeagentcontrol.DirectiveOperation, origin runtimeagentcontrol.DirectiveExecutionOrigin, observation runtimeeffects.CompletionSettlementObservation) (bool, error) {
	if observation.OriginSettled {
		if observation.Disposition != runtimeeffects.CompletionSettlementDrained || observation.Origin.Kind != runtimeeffects.CompletionOriginDirective || !observation.Origin.Directive.Same(origin) {
			return true, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "directive_completion_settlement_origin_mismatch", "agent-manager", "execute_directive", map[string]any{"operation_id": admitted.OperationID, "attempt_id": observation.AttemptID})
		}
	}
	persisted, found, err := store.LoadDirectiveOperation(ctx, admitted.OperationID)
	if err != nil {
		return true, err
	}
	if !found {
		return true, fmt.Errorf("directive operation %s disappeared after provider settlement", admitted.OperationID)
	}
	if persisted.ExecutionOwnerID != origin.ExecutionOwnerID {
		return true, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "directive_completion_execution_owner_mismatch", "agent-manager", "execute_directive", map[string]any{"operation_id": admitted.OperationID})
	}
	switch persisted.State {
	case runtimeagentcontrol.DirectiveOperationFailed, runtimeagentcontrol.DirectiveOperationIndeterminate, runtimeagentcontrol.DirectiveOperationCanceled:
		return true, runtimeagentcontrol.ErrorForDirectiveOperation(persisted)
	default:
		if observation.OriginSettled {
			return true, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "directive_completion_origin_not_terminal", "agent-manager", "execute_directive", map[string]any{"operation_id": admitted.OperationID, "state": persisted.State})
		}
		return false, nil
	}
}

func runDirectiveExecutionHeartbeat(ctx context.Context, done chan<- struct{}, store runtimeagentcontrol.DirectiveOperationStore, operationID, ownerID string, config directiveHeartbeatConfig) {
	defer close(done)
	config = config.normalized()
	ticker := time.NewTicker(config.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, config.renewalTimeout)
			_ = store.RenewDirectiveExecutionLease(renewCtx, operationID, ownerID, now.UTC(), directiveExecutionLease)
			cancel()
		}
	}
}

func directiveResultFromOperation(op runtimeagentcontrol.DirectiveOperation) (runtimeagentcontrol.SendDirectiveResult, error) {
	var result runtimeagentcontrol.SendDirectiveResult
	if len(op.Response) == 0 {
		return result, fmt.Errorf("directive operation %s has no durable response", op.OperationID)
	}
	if err := json.Unmarshal(op.Response, &result); err != nil {
		return result, fmt.Errorf("decode directive operation response: %w", err)
	}
	if !result.OK || strings.TrimSpace(result.OperationID) != op.OperationID {
		return runtimeagentcontrol.SendDirectiveResult{}, fmt.Errorf("directive operation response identity mismatch")
	}
	result.AgentID = op.AgentID()
	result.FlowInstance = op.FlowInstance()
	return result, nil
}

func directiveRequestHash(req runtimeagentcontrol.SendDirectiveRequest) (string, error) {
	raw, err := json.Marshal(struct {
		AgentID      string `json:"agent_id"`
		FlowInstance string `json:"flow_instance,omitempty"`
		Directive    string `json:"directive"`
		RunID        string `json:"run_id,omitempty"`
	}{
		AgentID: req.AgentID, FlowInstance: req.FlowInstance, Directive: req.Directive, RunID: req.RunID,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return fmt.Sprintf("%x", sum[:]), nil
}

func (am *AgentManager) resolveAgentDirectiveRunTarget(ctx context.Context, identity runtimeagentidentity.Identity) (runtimeagentcontrol.RunTargetResolution, error) {
	identity = identity.Normalize()
	if err := identity.Validate(); err != nil {
		return runtimeagentcontrol.RunTargetResolution{}, err
	}
	resolver := am.roles.DirectiveTargets
	if resolver == nil {
		return runtimeagentcontrol.RunTargetResolution{}, errors.New("directive run target resolver is required")
	}
	target, err := resolver.ResolveAgentDirectiveRunTarget(ctx, identity)
	if err != nil {
		return runtimeagentcontrol.RunTargetResolution{}, err
	}
	target = target.Normalized()
	if target.RunID != identity.RunID {
		return runtimeagentcontrol.RunTargetResolution{}, fmt.Errorf("directive run target %q disagrees with concrete agent run %q", target.RunID, identity.RunID)
	}
	return target, nil
}

func (am *AgentManager) Run(ctx context.Context) error {
	_, err := am.run(ctx, false)
	return err
}

// StartupClaimRelease releases claims only for the manager run it started.
type StartupClaimRelease struct {
	lifecycle *agentLifecycleCoordinator
	runCtx    context.Context
}

func (r StartupClaimRelease) Open() {
	if r.lifecycle != nil {
		r.lifecycle.releaseStartupClaims(r.runCtx)
	}
}

// RunHoldingStartupClaims publishes the managed loops needed to complete the
// prepared topology, without letting them claim deliveries yet.
func (am *AgentManager) RunHoldingStartupClaims(ctx context.Context) (StartupClaimRelease, error) {
	runCtx, err := am.run(ctx, true)
	if err != nil {
		return StartupClaimRelease{}, err
	}
	return StartupClaimRelease{lifecycle: am.lifecycle, runCtx: runCtx}, nil
}

func (am *AgentManager) run(ctx context.Context, holdStartupClaims bool) (context.Context, error) {
	if _, err := managedexecution.Require(ctx); err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_execution_admission_missing", "agent-manager", "start_loops", nil, err)
	}
	if am.shutdownAdmissionClosedLocked() {
		return nil, errRuntimeShuttingDown
	}
	if am.workOwner == nil {
		return nil, errors.New("agent manager requires a runtime work occurrence")
	}
	runCtx, started, err := am.lifecycle.beginRunWithClaimHold(ctx, AgentRunModeStandard, am.workOwner, holdStartupClaims)
	if err != nil {
		return nil, fmt.Errorf("admit manager run occurrence: %w", err)
	}
	if !started {
		return nil, fmt.Errorf("agent manager is already running")
	}
	am.runMu.Lock()
	am.authBreakerTripped = false
	am.runMu.Unlock()
	if err := am.startShutdownWatcher(runCtx, "manager shutdown watcher"); err != nil {
		return nil, errors.Join(err, am.lifecycle.abortRunStart(err))
	}

	for _, identity := range am.lifecycle.executionIdentities() {
		if _, err := am.replaceExecutionIdentityConfigWithTopology(runCtx, identity, "start", "", nil, am.semanticSource, nil, nil); err != nil {
			transition := am.lifecycle.requestShutdownTransition()
			grace, _ := ResolveShutdownGrace(DefaultShutdownOptions().Grace)
			return nil, errors.Join(err, waitForRuntimeLifecycleTransition(transition, grace, "failed agent start shutdown drain"))
		}
	}

	return runCtx, am.startReadinessReconciliation(runCtx)
}

func (am *AgentManager) startReadinessReconciliation(runCtx context.Context) error {
	retryLease, err := am.beginStandingWork(runCtx, "manager readiness reconciliation")
	if err != nil {
		transition := am.lifecycle.requestShutdownTransition()
		grace, _ := ResolveShutdownGrace(DefaultShutdownOptions().Grace)
		_ = waitForRuntimeLifecycleTransition(transition, grace, "failed-start shutdown drain")
		return err
	}
	retryDone := make(chan struct{})
	if !am.lifecycle.setRetryDone(retryDone) {
		_ = retryLease.Done()
		transition := am.lifecycle.requestShutdownTransition()
		grace, _ := ResolveShutdownGrace(DefaultShutdownOptions().Grace)
		_ = waitForRuntimeLifecycleTransition(transition, grace, "failed-start shutdown drain")
		return errRuntimeShuttingDown
	}
	go func() {
		defer close(retryDone)
		defer func() { _ = retryLease.Done() }()
		am.readinessReconciliationLoop(retryLease.Context())
	}()
	return nil
}

// RunAuthoritativeDeliveryOnly starts agent loops with authoritative recipient
// channels only. It intentionally avoids live subscription patterns and
// generic replay recovery. Readiness retry consumes persisted construction and
// rechecks current run ownership; it does not derive recipients from subscriptions.
func (am *AgentManager) RunAuthoritativeDeliveryOnly(ctx context.Context) error {
	if _, err := managedexecution.Require(ctx); err != nil {
		return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_execution_admission_missing", "agent-manager", "start_authoritative_loops", nil, err)
	}
	if am.shutdownAdmissionClosedLocked() {
		return errRuntimeShuttingDown
	}
	if am.workOwner == nil {
		return errors.New("agent manager requires a runtime work occurrence")
	}
	runCtx, started, err := am.lifecycle.beginRun(ctx, AgentRunModeAuthoritativeDeliveryOnly, am.workOwner)
	if err != nil {
		return fmt.Errorf("admit authoritative manager run occurrence: %w", err)
	}
	if !started {
		return fmt.Errorf("agent manager is already running")
	}
	am.runMu.Lock()
	am.authBreakerTripped = false
	am.runMu.Unlock()
	if err := am.startShutdownWatcher(runCtx, "authoritative manager shutdown watcher"); err != nil {
		return errors.Join(err, am.lifecycle.abortRunStart(err))
	}

	for _, identity := range am.lifecycle.executionIdentities() {
		if _, err := am.replaceExecutionIdentityConfigWithTopology(runCtx, identity, "start", "", nil, am.semanticSource, nil, nil); err != nil {
			transition := am.lifecycle.requestShutdownTransition()
			grace, _ := ResolveShutdownGrace(DefaultShutdownOptions().Grace)
			return errors.Join(err, waitForRuntimeLifecycleTransition(transition, grace, "failed authoritative agent start shutdown drain"))
		}
	}
	return am.startReadinessReconciliation(runCtx)
}

func (am *AgentManager) startShutdownWatcher(runCtx context.Context, kind string) error {
	watchLease, err := am.lifecycle.takeShutdownWatcherExecutor()
	if err != nil {
		return fmt.Errorf("admit %s: %w", strings.TrimSpace(kind), err)
	}
	requested := am.lifecycle.shutdownRequestSignal()
	go func() {
		select {
		case <-runCtx.Done():
		case <-requested:
		}
		transition := am.lifecycle.requestShutdownTransition()
		if !am.lifecycle.claimTransition(transition, runtimeLifecycleTransitionShutdown) {
			_ = watchLease.Done()
			return
		}
		am.completeClaimedShutdownTransition(transition, watchLease)
	}()
	return nil
}

func (am *AgentManager) completeClaimedShutdownTransition(transition *runtimeLifecycleTransition, executor *worklifetime.Lease) {
	am.lifecycle.joinShutdownDrain(transition)
	am.lifecycle.retireWorkAdmissionAs(true)
	_, done := am.lifecycle.cancelShutdownWork()
	for _, wait := range done {
		<-wait
	}
	cleanupCtx := context.WithoutCancel(am.runtimeContext())
	runSettleErr := am.lifecycle.retireRunOwner(cleanupCtx)
	if runSettleErr == nil {
		runSettleErr = am.retireDynamicFlowAttemptsAfterJoin(cleanupCtx)
	}
	settleErr := executor.Done()
	am.lifecycle.completeShutdownTransition(transition, errors.Join(runSettleErr, settleErr))
}

func (am *AgentManager) Recover(ctx context.Context) error {
	if _, err := am.HydrateForStartup(ctx); err != nil {
		return err
	}
	_, err := am.RecoverAfterStartupAdmission(ctx)
	return err
}

func (am *AgentManager) RecoverWithStartupReplayDiagnostics(ctx context.Context) (StartupReplaySummary, error) {
	if _, err := am.HydrateForStartup(ctx); err != nil {
		return StartupReplaySummary{}, err
	}
	return am.RecoverAfterStartupAdmission(ctx)
}

func (am *AgentManager) ReconcileDirectiveOperations(ctx context.Context) error {
	if am == nil || am.roles.DirectiveOperations == nil {
		return nil
	}
	operationStore := am.roles.DirectiveOperations
	if _, err := operationStore.ReconcileDirectiveOperations(ctx, time.Now().UTC(), directiveOperationTTL); err != nil {
		return fmt.Errorf("reconcile directive operations: %w", err)
	}
	return nil
}

func (am *AgentManager) projectLifecycleDiagnostics(ctx context.Context) (err error) {
	if am == nil {
		return nil
	}
	defer func() {
		if err != nil {
			diaglog.ProcessLog(diaglog.LevelError, "agent-manager", "lifecycle diagnostic projection failed", map[string]any{"error": err.Error()})
		}
	}()
	store := am.roles.LifecycleDiagnostics
	if store == nil {
		return nil
	}
	if am.bus == nil || am.lifecycle == nil {
		return fmt.Errorf("lifecycle diagnostic projector is not configured")
	}
	for {
		items, err := store.ListPendingAgentLifecycleDiagnostics(ctx, 100)
		if err != nil {
			return err
		}
		for _, item := range items {
			if err := am.bus.ProjectLifecycleDiagnostic(ctx, item); err != nil {
				return err
			}
		}
		if len(items) < 100 {
			return nil
		}
	}
}

func (am *AgentManager) HydrateForStartup(ctx context.Context) (StartupReplaySummary, error) {
	summary := StartupReplaySummary{}
	if am.store == nil {
		return summary, nil
	}
	if err := am.ReconcileExternalEffectsForStartup(ctx); err != nil {
		return summary, err
	}
	if am.budget != nil {
		if err := am.budget.ProjectRecoveryBudgetState(ctx); err != nil {
			return summary, fmt.Errorf("project recovered budget state: %w", err)
		}
	}
	if err := am.projectLifecycleDiagnostics(ctx); err != nil {
		return summary, fmt.Errorf("project lifecycle diagnostics: %w", err)
	}

	am.mu.RLock()
	hydrated := am.startupAgentsHydrated
	am.mu.RUnlock()
	if !hydrated {
		return summary, errors.New("static declaration reconciliation must hydrate agents before startup recovery")
	}
	if err := am.restoreSelectedContractRouteRecoveries(ctx); err != nil {
		return summary, err
	}
	return summary, nil
}

// ReconcileExternalEffectsForStartup settles predecessor work before replacement
// or dispatch, retaining the existing once-only startup owner.
func (am *AgentManager) ReconcileExternalEffectsForStartup(ctx context.Context) error {
	if am == nil {
		return nil
	}
	am.startupEffectsMu.Lock()
	defer am.startupEffectsMu.Unlock()
	if am.startupEffectsReconciled {
		return nil
	}
	if recoveryStore := am.roles.EffectsRecovery; recoveryStore != nil {
		request := runtimeeffects.NewRecoveryRequest(time.Now().UTC(), am.executionPosture)
		summary, err := recoveryStore.ReconcileExternalEffectAttempts(ctx, request.Leaving(am.startupLeftCalls...))
		for left := len(am.startupLeftCalls); am.leaveEndedRunCall(err) && len(am.startupLeftCalls) > left; left++ {
			summary, err = recoveryStore.ReconcileExternalEffectAttempts(ctx, request.Leaving(am.startupLeftCalls...))
		}
		if err != nil {
			return fmt.Errorf("reconcile external effect attempts: %w", err)
		}
		if summary.PrelaunchTerminal != 0 || summary.OutcomeUncertain != 0 {
			diaglog.ProcessLog(diaglog.LevelWarn, "startup-recovery",
				fmt.Sprintf("%d attempts abandoned before launch; %d attempts whose outcome is unconfirmed. List dead-lettered deliveries with swarm event list --delivery-status dead_letter", summary.PrelaunchTerminal, summary.OutcomeUncertain),
				"prelaunch_terminal", summary.PrelaunchTerminal, "outcome_uncertain", summary.OutcomeUncertain)
		}
		if summary.UncalledAgentClaimsDeadLettered != 0 {
			diaglog.ProcessLog(diaglog.LevelWarn, "startup-recovery",
				fmt.Sprintf("Agent turns dead-lettered at restart before any provider call: %d; they are not run again. List dead-lettered deliveries with swarm event list --delivery-status dead_letter", summary.UncalledAgentClaimsDeadLettered))
		}
		if summary.UncalledRetryExhaustedClaimsDeadLettered != 0 {
			diaglog.ProcessLog(diaglog.LevelWarn, "startup-recovery",
				fmt.Sprintf("Agent turns dead-lettered at restart at their retry limit, before the interrupted call was issued again: %d; they are not run again. List dead-lettered deliveries with swarm event list --delivery-status dead_letter", summary.UncalledRetryExhaustedClaimsDeadLettered))
		}
		if summary.UncalledFailedRetryClaimsDeadLettered != 0 {
			diaglog.ProcessLog(diaglog.LevelWarn, "startup-recovery",
				fmt.Sprintf("Agent turns dead-lettered at restart at their retry limit, after a failed attempt and before the retry made a provider call: %d; they are not run again. List dead-lettered deliveries with swarm event list --delivery-status dead_letter", summary.UncalledFailedRetryClaimsDeadLettered))
		}
		if err := am.reconcileCanceledTurnsForStartup(ctx, request); err != nil {
			return fmt.Errorf("reconcile canceled agent turns: %w", err)
		}
	}
	am.startupEffectsReconciled = true
	return nil
}

func (am *AgentManager) RecoverAfterStartupAdmission(ctx context.Context) (StartupReplaySummary, error) {
	if _, err := managedexecution.Require(ctx); err != nil {
		return StartupReplaySummary{}, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "managed_execution_admission_missing", "agent-manager", "startup_replay", nil, err)
	}
	summary := StartupReplaySummary{}
	if am == nil || am.bus == nil {
		return summary, nil
	}
	if err := runtimepipeline.NewRecoveryManagerWith(am.bus).Recover(ctx); err != nil {
		return summary, fmt.Errorf("recover pipeline receipts: %w", err)
	}
	return summary, nil
}

type RecoverableStateSnapshot struct {
	PersistedAgentCount                         int
	PersistedFlowAttachmentCount                int
	PersistedSelectedContractRouteRecoveryCount int
	PendingDynamicFlowRuntimeReadinessCount     int
	ReplayEligibleEventPresent                  bool
}

func (s RecoverableStateSnapshot) HasRecoverableWork() bool {
	return s.PersistedAgentCount > 0 ||
		s.PersistedFlowAttachmentCount > 0 ||
		s.PersistedSelectedContractRouteRecoveryCount > 0 ||
		s.PendingDynamicFlowRuntimeReadinessCount > 0 ||
		s.ReplayEligibleEventPresent
}

func (s RecoverableStateSnapshot) Classes() []string {
	classes := make([]string, 0, 3)
	if s.PersistedAgentCount > 0 {
		classes = append(classes, "persisted agents")
	}
	if s.PersistedFlowAttachmentCount > 0 {
		classes = append(classes, "persisted flow attachments")
	}
	if s.PersistedSelectedContractRouteRecoveryCount > 0 {
		classes = append(classes, "selected-contract route recoveries")
	}
	if s.PendingDynamicFlowRuntimeReadinessCount > 0 {
		classes = append(classes, "pending dynamic flow runtime readiness")
	}
	if s.ReplayEligibleEventPresent {
		classes = append(classes, "events missing pipeline receipts")
	}
	sort.Strings(classes)
	return classes
}

func (s RecoverableStateSnapshot) Detail() map[string]any {
	return map[string]any{
		"persisted_agent_count":                            s.PersistedAgentCount,
		"persisted_flow_attachment_count":                  s.PersistedFlowAttachmentCount,
		"persisted_selected_contract_route_recovery_count": s.PersistedSelectedContractRouteRecoveryCount,
		"pending_dynamic_flow_runtime_readiness_count":     s.PendingDynamicFlowRuntimeReadinessCount,
		"replay_eligible_event_present":                    s.ReplayEligibleEventPresent,
	}
}

func (am *AgentManager) RecoverableStateSnapshot(ctx context.Context) (RecoverableStateSnapshot, error) {
	if am == nil {
		return RecoverableStateSnapshot{}, errors.New("recoverable manager state reader is required")
	}
	source, err := am.dynamicFlowRuntimeReadinessSource(ctx)
	if err != nil {
		return RecoverableStateSnapshot{}, err
	}
	return InspectRecoverableStateSnapshot(ctx, source.fact, managerRecoveryReads{am: am})
}

func (am *AgentManager) readinessReconciliationLoop(ctx context.Context) {
	if am.store == nil && am.workflowInstances == nil {
		return
	}
	interval := am.dynamicFlowReadinessRetryInterval
	if interval <= 0 {
		interval = defaultDynamicFlowReadinessRetryInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-am.dynamicFlowReadinessSignal:
			am.retryPendingDynamicFlowRuntimeReadiness(ctx)
		case <-ticker.C:
			am.retryPendingDynamicFlowRuntimeReadiness(ctx)
		}
	}
}

func (am *AgentManager) retryPendingDynamicFlowRuntimeReadiness(ctx context.Context) {
	am.dynamicFlowReadinessMu.Lock()
	startupPending := am.dynamicFlowStartupTopologyPending
	am.dynamicFlowReadinessMu.Unlock()
	if startupPending {
		return
	}
	if err := am.reconcilePendingDynamicFlowRuntimeReadiness(ctx); err != nil && am.bus != nil {
		_ = am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
			Level:     "error",
			Component: "agent-manager",
			Action:    "dynamic_flow_runtime_readiness_retry_failed",
			Failure:   failureEnvelope(err, "agent-manager", "dynamic_flow_runtime_readiness_retry"),
		})
	}
}

func agentControlNotFound(agentID string) error {
	return &runtimeagentcontrol.StateError{
		Err:     runtimeagentcontrol.ErrAgentNotFound,
		AgentID: strings.TrimSpace(agentID),
	}
}

func agentControlNotRunning(agentID, currentStatus string) error {
	status := strings.TrimSpace(currentStatus)
	if status == "" {
		status = runtimeagentcontrol.StatusTerminated
	}
	return &runtimeagentcontrol.StateError{
		Err:           runtimeagentcontrol.ErrAgentNotRunning,
		AgentID:       strings.TrimSpace(agentID),
		CurrentStatus: status,
	}
}

func (am *AgentManager) ResetRuntimeState() error {
	return am.resetRuntimeState("")
}

func (am *AgentManager) ResetRuntimeStateWithSource(source string) error {
	return am.resetRuntimeState(source)
}

func platformResetSourceAuthorized(source string) bool {
	switch strings.TrimSpace(source) {
	case "admin_cli":
		return true
	default:
		return false
	}
}

func (am *AgentManager) resetRuntimeState(source string) error {
	if err := am.lifecycle.sourceSetTransitionConflict("reset_manager"); err != nil {
		return err
	}
	shutdown, reset := am.lifecycle.requestResetTransition()
	executor, claimed, err := am.lifecycle.claimUnwatchedTransition(shutdown, runtimeLifecycleTransitionShutdown)
	if err != nil {
		return err
	}
	if claimed {
		go am.completeClaimedShutdownTransition(shutdown, executor)
	}
	if shutdown != nil {
		grace, _ := ResolveShutdownGrace(DefaultShutdownOptions().Grace)
		if err := waitForRuntimeLifecycleTransition(shutdown, grace, "reset shutdown drain"); err != nil {
			if am.lifecycle.claimTransition(reset, runtimeLifecycleTransitionReset) {
				am.lifecycle.completeResetTransition(reset, err, false)
			} else if reset != nil {
				<-reset.done
			}
			return err
		}
	}
	if !am.lifecycle.claimTransition(reset, runtimeLifecycleTransitionReset) {
		if reset == nil {
			return nil
		}
		<-reset.done
		return reset.result
	}
	stateCleared, err := am.executeResetRuntimeState(source)
	am.lifecycle.completeResetTransition(reset, err, stateCleared)
	return err
}

func (am *AgentManager) executeResetRuntimeState(source string) (bool, error) {
	if killer, ok := am.workspaces.(workspace.OrphanKiller); ok && killer != nil {
		if err := killer.KillOrphanProcesses(am.runtimeContext()); err != nil {
			return false, fmt.Errorf("kill workspace orphan processes: %w", err)
		}
	}
	if am.sessionResetter == nil {
		return false, fmt.Errorf("session reset owner is required")
	}
	{
		summary, err := am.sessionResetter.ResetAll(am.runtimeContext(), sessions.ResetMetadata{
			Source: source,
		})
		if err != nil {
			if am.bus != nil {
				am.bus.LogRuntime(am.runtimeContext(), runtimepipeline.RuntimeLogEntry{
					Level:     "error",
					Component: "agent-manager",
					Action:    "session_reset_failed",
					Failure:   failureEnvelope(err, "agent-manager", "reset_sessions"),
				})
			}
			return false, fmt.Errorf("reset durable sessions: %w", err)
		} else if summary.OrphanedCount() > 0 && am.bus != nil {
			am.bus.LogRuntime(am.runtimeContext(), runtimepipeline.RuntimeLogEntry{
				Level:     "warn",
				Component: "runtime",
				Action:    "reset_orphaned_sessions",
				Message:   "Runtime reset orphaned live sessions",
				Detail:    resetOrphanedSessionsDetail(summary, source),
			})
		}
	}
	if am.bus != nil {
		if err := am.bus.ResetInMemoryState(); err != nil {
			return false, fmt.Errorf("reset event bus state: %w", err)
		}
	}
	source = strings.TrimSpace(source)
	var platformResetEvent events.Event
	hasPlatformResetEvent := false
	if platformResetSourceAuthorized(source) && am.bus != nil {
		payload, err := json.Marshal(map[string]any{
			"source":    source,
			"timestamp": time.Now().UTC().Format(time.RFC3339Nano),
		})
		if err != nil {
			return false, fmt.Errorf("marshal platform.reset payload: %w", err)
		}
		platformResetEvent, err = newPlatformStandaloneRuntimeControlEvent(am.executionPosture, events.EventType("platform.reset"), payload, events.EventEnvelope{}, time.Now())
		if err != nil {
			return false, err
		}
		hasPlatformResetEvent = true
	}

	am.poisonMu.Lock()
	am.poisonPanicCounts = make(map[poisonPanicKey]int)
	am.poisonMu.Unlock()
	stateCleared := true
	if am.resetRuntimeOwnedState != nil {
		am.resetRuntimeOwnedState()
	}

	if hasPlatformResetEvent {
		if err := am.bus.Publish(am.runtimeContext(), platformResetEvent); err != nil {
			return stateCleared, fmt.Errorf("publish platform.reset: %w", err)
		}
	}
	return stateCleared, nil
}

func resetOrphanedSessionsDetail(summary sessions.ResetSummary, source string) map[string]any {
	detail := map[string]any{
		"orphaned_session_count": summary.OrphanedCount(),
		"orphaned_sessions":      make([]map[string]any, 0, len(summary.OrphanedSessions)),
	}
	if source = strings.TrimSpace(source); source != "" {
		detail["source"] = source
	}
	records := detail["orphaned_sessions"].([]map[string]any)
	for _, item := range summary.OrphanedSessions {
		record := map[string]any{
			"session_id":         strings.TrimSpace(item.SessionID),
			"agent_id":           strings.TrimSpace(item.AgentID),
			"run_id":             strings.TrimSpace(item.RunID),
			"flow_instance":      strings.TrimSpace(item.FlowInstance),
			"previous_status":    strings.TrimSpace(item.PreviousStatus),
			"termination_reason": strings.TrimSpace(item.TerminationReason),
		}
		if terminationDetail := strings.TrimSpace(item.TerminationDetail); terminationDetail != "" {
			record["termination_detail"] = terminationDetail
		}
		records = append(records, record)
	}
	detail["orphaned_sessions"] = records
	return detail
}

type replaceExecutionResult struct {
	previous     runtimeactors.AgentConfig
	config       runtimeactors.AgentConfig
	transitioned bool
}

func (am *AgentManager) replaceExecutionIdentityConfigWithTopology(
	parent context.Context,
	identity runtimeagentidentity.Identity,
	trigger string,
	operationID string,
	replacement *runtimeactors.AgentConfig,
	source semanticview.Source,
	topology *runtimeagenttopology.Admission,
	expected *runtimeactors.AgentConfig,
) (replaceExecutionResult, error) {
	identity = identity.Normalize()
	if err := identity.Validate(); err != nil {
		return replaceExecutionResult{}, err
	}
	return am.replaceExecutionTargetConfigWithTopology(parent, identity, trigger, operationID, replacement, source, topology, expected)
}

func (am *AgentManager) replaceExecutionTargetConfigWithTopology(
	parent context.Context,
	identity runtimeagentidentity.Identity,
	trigger string,
	operationID string,
	replacement *runtimeactors.AgentConfig,
	source semanticview.Source,
	topology *runtimeagenttopology.Admission,
	expected *runtimeactors.AgentConfig,
) (replaceExecutionResult, error) {
	if am.lifecycle.routes != nil {
		defer am.lifecycle.routes.SignalDeliveryContinuations()
	}
	am.lifecycle.sourceSetPublishMu.RLock()
	defer am.lifecycle.sourceSetPublishMu.RUnlock()
	am.lifecycle.executionPublishMu.Lock()
	defer am.lifecycle.executionPublishMu.Unlock()
	identity = identity.Normalize()
	am.lifecycle.mu.Lock()
	transitionCell := am.lifecycle.cells[identity]
	if transitionCell != nil && am.lifecycle.routes != nil {
		transitionCell.routeTransitions++
	}
	am.lifecycle.mu.Unlock()
	defer func() {
		if transitionCell != nil && am.lifecycle.routes != nil {
			am.lifecycle.mu.Lock()
			transitionCell.routeTransitions--
			am.lifecycle.mu.Unlock()
		}
	}()
	cell, err := am.lifecycle.lockIdentityOperation(identity)
	if err != nil {
		return replaceExecutionResult{}, err
	}
	defer cell.opMu.Unlock()
	identity = cell.identity
	agentID := identity.AgentID()

	am.lifecycle.mu.Lock()
	execution := cell.execution
	if execution == nil || execution.agent == nil || cell.view.Phase == AgentLifecycleTerminated || cell.view.Phase == AgentLifecycleFailed {
		am.lifecycle.mu.Unlock()
		return replaceExecutionResult{}, fmt.Errorf("%w: %s", ErrAgentNotFound, strings.TrimSpace(agentID))
	}
	current := snapshotExecution(execution)
	currentPhase := cell.view.Phase
	currentRevision := cell.view.ConfigRevision
	currentTopology := cell.view.Topology
	currentLoopLive := am.lifecycle.executionRunnableCurrentOccurrenceLocked(cell)
	unacknowledged := cell.unacknowledged != nil
	// The row has moved on without this execution: the agent's flow instance
	// started over, and its session with it.
	startedOver := current.Token != lifecycleToken(identity, cell.view.RuntimeEpoch, cell.view.Generation)
	am.lifecycle.mu.Unlock()
	if expected != nil {
		expectedRevision, revisionErr := lifecycleConfigRevision(PersistedAgent{Config: *expected})
		if revisionErr != nil {
			return replaceExecutionResult{}, fmt.Errorf("validate expected agent configuration: %w", revisionErr)
		}
		if expectedRevision != currentRevision {
			return replaceExecutionResult{}, runtimefailures.New(
				runtimefailures.ClassLifecycleConflict,
				"agent_config_changed",
				"agent-lifecycle",
				trigger,
				map[string]any{"agent_id": agentID},
			)
		}
	}
	if trigger == "start" && currentPhase == AgentLifecycleRunning && currentLoopLive {
		return replaceExecutionResult{previous: current.Config, config: current.Config}, nil
	}

	candidate := current
	candidateAdmission := current.Admission
	var rec *PersistedAgent
	subordinate := sessions.LifecycleMutationPlan{}
	if replacement != nil {
		updated := *replacement
		if updated.ID == "" {
			updated.ID = strings.TrimSpace(agentID)
		}
		if updated.ID != strings.TrimSpace(agentID) {
			return replaceExecutionResult{}, fmt.Errorf("agent id mismatch: target=%s config.id=%s", strings.TrimSpace(agentID), updated.ID)
		}
		updatedIdentity, err := updated.ConcreteIdentity()
		if err != nil {
			return replaceExecutionResult{}, err
		}
		if updatedIdentity != identity {
			return replaceExecutionResult{}, fmt.Errorf(
				"agent identity mismatch: target=%s config=%s",
				identity.Description(),
				updatedIdentity.Description(),
			)
		}
		if replacement.Model != "" || replacement.LLMBackend != "" || replacement.Mock.Configured() {
			profile, err := llmselection.ResolveLiveBackend(am.llmBackend)
			if err != nil {
				return replaceExecutionResult{}, err
			}
			resolved, err := runtimellm.ResolveAgentExecution(am.executionPosture, profile, llmselection.EffectiveModelAliases(am.modelAliases), updated)
			if err != nil {
				return replaceExecutionResult{}, err
			}
			updated = resolved.Actor
		}
		if updated.ExecutionMode != current.Config.ExecutionMode {
			return replaceExecutionResult{}, fmt.Errorf("agent reconfiguration cannot change execution mode")
		}
		if err := am.validatePersistedAgentExecution(updated); err != nil {
			return replaceExecutionResult{}, err
		}
		if err := am.executionPosture.Admit(updated.ExecutionMode, "agent lifecycle replacement"); err != nil {
			return replaceExecutionResult{}, err
		}
		if err := bindCanonicalAgentPrompt(source, &updated); err != nil {
			return replaceExecutionResult{}, err
		}
		subscriptionAdmission, err := admitAgentConfigSubscriptions(source, &updated, nil)
		if err != nil {
			return replaceExecutionResult{}, err
		}
		if err := am.validateNativeToolAdmission(am.runtimeContext(), updated); err != nil {
			return replaceExecutionResult{}, err
		}
		if err := agentmemory.ValidateFlowOwnership(updated.Memory, updated.CanonicalFlowPath()); err != nil {
			return replaceExecutionResult{}, fmt.Errorf("invalid agent memory plan: %w", err)
		}
		candidateRecord := PersistedAgent{Config: updated, Status: "active", HiredBy: "reconfigure"}
		revision, err := lifecycleConfigRevision(candidateRecord)
		if err != nil {
			return replaceExecutionResult{}, err
		}
		replacementTopology := currentTopology
		if topology != nil {
			replacementTopology = *topology
		}
		if lifecycleProjectionEqual(revision, replacementTopology, currentRevision, currentTopology) {
			if unacknowledged {
				return replaceExecutionResult{}, runtimefailures.New(runtimefailures.ClassConflictingDuplicate, "lifecycle_unacknowledged_request_conflict", "agent-lifecycle", trigger, map[string]any{"agent_identity": identity})
			}
			return replaceExecutionResult{previous: current.Config, config: current.Config}, nil
		}
		candidateAgent, err := am.buildAgent(updated)
		if err != nil {
			return replaceExecutionResult{}, err
		}
		candidate = agentExecutionSnapshot{
			Agent: candidateAgent, Config: updated,
			Subscriptions: admittedSubscriptionEventTypes(subscriptionAdmission),
			Admission:     subscriptionAdmission,
			StartedAt:     current.StartedAt,
		}
		candidateAdmission = subscriptionAdmission
		rec = &candidateRecord
		if revision != currentRevision {
			subordinate = reconfigureSessionMutationPlan(current.Config, updated)
		}
	}
	if replacement == nil {
		if err := am.executionPosture.Admit(candidate.Config.ExecutionMode, "agent lifecycle replacement"); err != nil {
			return replaceExecutionResult{}, err
		}
		if startedOver {
			// The old agent still holds the ended session. A new one takes up
			// the instance's current session with its first turn.
			candidate.Agent, err = am.buildAgent(current.Config)
			if err != nil {
				return replaceExecutionResult{}, fmt.Errorf("build agent for its restarted instance: %w", err)
			}
		}
	}

	runCtx, runMode, runtimeRunning := am.lifecycle.runSnapshot()
	acceptedReadiness, err := am.acceptedReadinessRegistration(parent, identity)
	if err != nil {
		return replaceExecutionResult{}, err
	}
	if trigger == "start" && !runtimeRunning && acceptedReadiness {
		am.lifecycle.mu.Lock()
		runtimeRunning = am.lifecycle.registrationWithinShutdownGrace(parent, true)
		am.lifecycle.mu.Unlock()
		if runtimeRunning {
			runCtx = parent
		}
	}
	routeBus := am.lifecycle.routes
	if runtimeRunning {
		if routeBus == nil {
			return replaceExecutionResult{}, errors.New("event bus does not support generation-owned agent routes")
		}
	}
	var loopWorkLease *worklifetime.Lease
	var loopWorkOwner worklifetime.Occurrence
	var loopWorkOwnerFound bool
	var preparedRoute runtimebus.AgentRoutePreparation
	var proposedToken runtimeeffects.LifecycleToken
	if runtimeRunning {
		loopWorkLease, err = am.beginStandingWork(runCtx, "agent execution loop")
		if err != nil {
			return replaceExecutionResult{}, fmt.Errorf("admit agent execution loop: %w", err)
		}
		proposedToken, err = am.lifecycle.prepareLoopTokenLocked(identity, cell)
		if err != nil {
			_ = loopWorkLease.Done()
			return replaceExecutionResult{}, err
		}
		routeAdmission := candidateAdmission
		if runMode == AgentRunModeAuthoritativeDeliveryOnly {
			routeAdmission = routeAdmission.CarrierOnly()
		}
		preparedRoute = routeBus.PrepareAgentRoute(parent, proposedToken, routeAdmission)
		if preparedRoute == nil {
			_ = loopWorkLease.Done()
			if err := parent.Err(); err != nil {
				return replaceExecutionResult{}, err
			}
			return replaceExecutionResult{}, errors.New("failed to prepare generation-owned agent route")
		}
	}
	cleanupPrepared := func() error {
		var cleanupErr error
		if preparedRoute != nil {
			cleanupErr = errors.Join(cleanupErr, preparedRoute.Discard())
			preparedRoute = nil
		}
		if loopWorkLease != nil {
			cleanupErr = errors.Join(cleanupErr, loopWorkLease.Done())
			loopWorkLease = nil
		}
		return cleanupErr
	}
	loopCtx, token, done, err := am.lifecycle.replaceLoopLocked(
		parent,
		strings.TrimSpace(agentID),
		trigger,
		operationID,
		rec,
		subordinate,
		topology,
		cell,
		proposedToken,
		acceptedReadiness,
	)
	if err != nil {
		return replaceExecutionResult{}, errors.Join(err, cleanupPrepared())
	}
	if token == current.Token && loopCtx == nil && done == nil {
		if err := cleanupPrepared(); err != nil {
			return replaceExecutionResult{}, err
		}
		return replaceExecutionResult{previous: current.Config, config: current.Config}, nil
	}
	if loopCtx != nil && token != proposedToken {
		transitionErr := runtimefailures.New(runtimefailures.ClassLifecycleConflict, "prepared_execution_token_mismatch", "agent-lifecycle", trigger, map[string]any{"agent_id": strings.TrimSpace(agentID)})
		abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
		return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
	}

	am.lifecycle.mu.Lock()
	successor := cell.execution
	if successor == nil || successor.token != token {
		am.lifecycle.mu.Unlock()
		transitionErr := runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "agent-lifecycle", trigger, map[string]any{"agent_id": strings.TrimSpace(agentID)})
		abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
		return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
	}
	successor.agent = candidate.Agent
	successor.config = candidate.Config
	successor.subscriptions = append([]events.EventType(nil), candidate.Subscriptions...)
	successor.admission = candidateAdmission
	successor.startedAt = candidate.StartedAt
	am.lifecycle.mu.Unlock()

	if loopCtx != nil {
		if loopWorkLease == nil || preparedRoute == nil {
			transitionErr := errors.New("running agent transition has no pre-admitted work and route authority")
			abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
			return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
		}
		if loopWorkLease.Context().Err() != nil {
			transitionErr := fmt.Errorf("agent execution owner retired before publication: %w", loopWorkLease.Context().Err())
			abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
			return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
		}
		loopWorkOwner, loopWorkOwnerFound = worklifetime.OccurrenceFromContext(loopWorkLease.Context())
		if !loopWorkOwnerFound {
			transitionErr := errors.New("agent execution loop work omitted its exact occurrence")
			abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
			return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
		}
		if am.workspaceGatewayAdmission != nil {
			admissionCtx := runtimeactors.WithActor(loopCtx, candidate.Config)
			if attempt := readinessAttemptFromContext(parent); attempt != nil {
				admissionCtx = context.WithValue(admissionCtx, readinessRetirementWaitersKey{}, attempt)
			}
			if err := am.observeUnpublishedActivation(admissionCtx, token, candidate.Config); err != nil {
				abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
				return replaceExecutionResult{}, errors.Join(err, abortErr, cleanupPrepared())
			}
		}
		if err := publishPreparedAgentRoute(preparedRoute); err != nil {
			abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
			return replaceExecutionResult{}, errors.Join(fmt.Errorf("publish generation-owned agent route: %w", err), abortErr, cleanupPrepared())
		}
		if loopWorkLease.Context().Err() != nil {
			transitionErr := fmt.Errorf("agent execution owner retired during route publication: %w", loopWorkLease.Context().Err())
			abortErr := am.lifecycle.abortUnlaunchedLoopLocked(parent, identity, token, done, cell)
			return replaceExecutionResult{}, errors.Join(transitionErr, abortErr, cleanupPrepared())
		}
		ch := preparedRoute.Deliveries()
		am.lifecycle.mu.Lock()
		if cell.execution == successor && successor.token == token {
			successor.route = ch
			successor.routeToken = token
		}
		am.lifecycle.mu.Unlock()
		preparedRoute = nil
		am.launchExecutionLoop(parent, successor, loopCtx, done, loopWorkLease, loopWorkOwner)
		loopWorkLease = nil
	}
	return replaceExecutionResult{previous: current.Config, config: candidate.Config, transitioned: true}, nil
}

func publishPreparedAgentRoute(route runtimebus.AgentRoutePreparation) (result error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if cause, ok := recovered.(error); ok {
				result = fmt.Errorf("prepared agent route publication panicked: %w", cause)
			} else {
				result = fmt.Errorf("prepared agent route publication panicked: %v", recovered)
			}
		}
	}()
	return route.Publish()
}

func (am *AgentManager) launchExecutionLoop(parent context.Context, execution *agentExecutionProjection, loopCtx context.Context, done chan struct{}, workLease *worklifetime.Lease, executionOwner worklifetime.Occurrence) {
	agent := execution.agent
	ch := execution.route
	token := execution.token
	eventWorkOwner := executionOwner
	_ = am.projectLifecycleDiagnostics(context.WithoutCancel(parent))
	go func() {
		executionCtx, cancelExecution := context.WithCancel(workLease.Context())
		stopGenerationCancel := context.AfterFunc(loopCtx, cancelExecution)
		defer func() {
			stopGenerationCancel()
			cancelExecution()
			if execution.loopSettled != nil {
				defer close(execution.loopSettled)
			}
			if releaseErr := am.lifecycle.releaseLoop(token, done); releaseErr != nil && am.bus != nil {
				failure := runtimefailures.FromError(releaseErr, "agent-manager", "release_agent_loop")
				_ = am.bus.LogRuntime(context.WithoutCancel(parent), runtimepipeline.RuntimeLogEntry{
					Level: "error", Component: "agent-manager", Action: "agent_loop_release_failed",
					AgentID: agent.ID(), Failure: &failure.Failure,
				})
			}
			_ = am.projectLifecycleDiagnostics(context.WithoutCancel(parent))
			if settleErr := workLease.Done(); settleErr != nil {
				diaglog.ProcessLog(diaglog.LevelError, "agent-manager", "agent execution loop work settlement failed",
					"agent_id", agent.ID(),
					"error", settleErr.Error(),
				)
			}
		}()
		consecutivePanics := 0
		for {
			select {
			case <-execution.stopAfterAccepted:
				return
			default:
			}
			panicked := false
			panicCtx := loopCtx
			panicText := ""
			lastEventType := ""
			stackTrace := ""
			func() {
				defer func() {
					if r := recover(); r != nil {
						panicked = true
						panicText = fmt.Sprint(r)
						stackTrace = strings.TrimSpace(string(debug.Stack()))
					}
				}()
				for {
					select {
					case <-executionCtx.Done():
						return
					case <-execution.stopAfterAccepted:
						return
					case delivery, ok := <-ch:
						if !ok {
							return
						}
						evt := delivery.Event()
						stop := func() (stop bool) {
							carrier, executionLease, admissionErr := am.admitDequeuedAgentDelivery(loopCtx, delivery, token, agent.ID(), evt)
							if admissionErr != nil {
								return true
							}
							defer executionLease.Release()
							reportCarrierFailure := func(err error) { am.reportDeliveryCarrierFailure(loopCtx, agent.ID(), evt, err) }
							carrierSettled := false
							var carrierErr error
							completeCarrier := func() error {
								if !carrierSettled {
									carrierSettled = true
									_, carrierErr = carrier.Complete(reportCarrierFailure)
								}
								return carrierErr
							}
							defer func() {
								if completeCarrier() != nil {
									stop = true
								}
							}()
							if am.shutdownAdmissionClosed() {
								return true
							}
							if am.lifecycle.holdsStartupClaims() {
								return false // The deferred completion returns the unclaimed carrier.
							}
							eventWork, err := am.lifecycle.beginDeliveryWork(executionLease.Context, eventWorkOwner)
							if err != nil {
								if errors.Is(err, worklifetime.ErrDispatchClosed) {
									// This delivery never started. Return its durable continuation
									// and release local custody before waiting for generation exit.
									completionErr := completeCarrier()
									executionLease.Release()
									if completionErr != nil {
										return true
									}
									// Keep lifecycle readiness for the accepted handoff;
									// ordinary transition fences retain their own exit path.
									<-executionCtx.Done()
								}
								return true
							}
							defer func() { _ = eventWork.Done() }()
							// The carrier owns this item's queue-to-completion lifetime. The
							// receiver generation still owns execution authority and must
							// retain its lifecycle token and effect controller.
							deliveryOwner, ok := worklifetime.OccurrenceFromContext(eventWork.Context())
							if !ok {
								if am.bus != nil {
									am.bus.LogRuntime(loopCtx, runtimepipeline.RuntimeLogEntry{
										Level:     "error",
										Component: "agent-manager",
										Action:    "delivery_work_owner_missing",
										EventID:   strings.TrimSpace(evt.ID()),
										EventType: strings.TrimSpace(string(evt.Type())),
										AgentID:   agent.ID(),
									})
								}
								return true
							}
							route := delivery.HandoffRoute()
							evtCtx, closeEvtCtx, contextErr := agentDeliveryExecutionContext(
								eventWork.Context(), executionLease.Context, loopCtx, token, deliveryOwner, evt, route, am.receiverExecution,
								am.bus.AdmitSourceArtifactFact, am.carryMutationContext, am.bindRuntimeOperationContext,
							)
							if contextErr != nil {
								if am.bus != nil {
									am.bus.LogRuntime(loopCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_receiver_context_rejected",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
										Failure: failureEnvelope(contextErr, "agent-manager", "construct_delivery_receiver_context"),
									})
								}
								return true
							}
							defer closeEvtCtx()
							if am.deliveryStore == nil {
								if am.bus != nil {
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_lifecycle_owner_missing",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
									})
								}
								return true
							}
							if err := am.executionPosture.Admit(evt.ExecutionMode(), "agent delivery claim"); err != nil {
								if am.bus != nil {
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_posture_rejected",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
										Failure: failureEnvelope(err, "agent-manager", "admit_delivery_execution_posture"),
									})
								}
								return true
							}
							releaseLane, laneErr := am.acquireClaimedAttemptLane(evtCtx, route.AgentIdentity)
							if laneErr != nil {
								if am.bus != nil {
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_executor_admission_failed",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
										Failure: failureEnvelope(laneErr, "agent-manager", "acquire_claimed_attempt_lane"),
									})
								}
								return true
							}
							defer releaseLane()
							authorityProvider := am.roles.DeliveryRuntime
							if authorityProvider == nil {
								return true
							}
							authority, authorityErr := authorityProvider.DeliveryAuthority()
							if authorityErr != nil {
								return true
							}
							claimResult, claimErr := am.deliveryStore.ClaimDelivery(evtCtx, authority, evt, route)
							if claimErr != nil {
								if am.bus != nil {
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_claim_failed",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
										Failure: failureEnvelope(claimErr, "agent-manager", "claim_delivery"),
									})
								}
								if !claimResult.Acknowledged {
									return false
								}
							}
							switch claimResult.Disposition {
							case runtimedelivery.ClaimDeferred, runtimedelivery.ClaimBusy, runtimedelivery.ClaimParked:
								return false
							case runtimedelivery.ClaimTerminal:
								releaser := am.roles.DeliveryRuntime
								if releaser == nil || releaser.ReleaseDeliveryContinuation(claimResult.Snapshot.DeliveryID) != nil {
									return true
								}
								if completeCarrier() != nil {
									return true
								}
								return false
							case runtimedelivery.ClaimWrongAuthority, runtimedelivery.ClaimAbsent, runtimedelivery.ClaimInvariantInvalid:
								if am.bus != nil {
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level: "error", Component: "agent-manager", Action: "delivery_claim_invalid",
										EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agent.ID(),
										Failure: failureEnvelope(claimResult.Invariant, "agent-manager", "claim_delivery"),
									})
								}
								return true
							case runtimedelivery.ClaimAcquired:
							default:
								return true
							}
							claimed, acquired := claimResult.Acquired()
							if !acquired {
								return true
							}
							resolution, consumeErr := carrier.Consume(reportCarrierFailure)
							if consumeErr != nil {
								return true
							}
							if resolution == worklifetime.DeliveryContinuationTerminal {
								releaser := am.roles.DeliveryRuntime
								if releaser == nil || releaser.ReleaseDeliveryContinuation(claimed.Claim.DeliveryID()) != nil {
									return true
								}
								return false
							}
							evtCtx = runtimedelivery.WithClaim(evtCtx, claimed.Claim)
							err, evtPanicked, evtPanicText, evtStackTrace := am.safeProcessEventOwned(evtCtx, agent, evt)
							if evtPanicked {
								panicCount, panicCountErr := am.incrementPoisonPanicCount(route.AgentIdentity, evt.ID())
								if panicCountErr != nil {
									panicCount = poisonPanicQuarantineAt
								}
								panicFailure := runtimefailures.FromError(runtimefailures.New(runtimefailures.ClassInternalFailure, "agent_event_panic", "agent-manager", "process_event", map[string]any{
									"agent_id": agent.ID(), "event_id": evt.ID(), "event_type": evt.Type(),
								}), "agent-manager", "process_event")
								_, settlementErr := am.writeReceipt(evtCtx, evt, ReceiptStatusError, &panicFailure.Failure)
								if am.bus != nil {
									detail := map[string]any{"stack_trace": evtStackTrace}
									if settlementErr != nil {
										detail["settlement_error"] = settlementErr.Error()
									}
									am.bus.LogRuntime(evtCtx, runtimepipeline.RuntimeLogEntry{
										Level:     "error",
										Component: "agent-manager",
										Action:    "agent_event_panic",
										EventID:   strings.TrimSpace(evt.ID()),
										EventType: strings.TrimSpace(string(evt.Type())),
										AgentID:   agent.ID(),
										EntityID:  strings.TrimSpace(evt.EntityID()),
										Detail:    detail,
										Failure:   &panicFailure.Failure,
									})
								}
								if panicCount >= poisonPanicQuarantineAt {
									am.quarantinePoisonEvent(evtCtx, agent.ID(), evt, panicCount, panicFailure.Failure)
									am.clearPoisonPanicCount(route.AgentIdentity, evt.ID())
									consecutivePanics = 0
									return false
								}
								panicked = true
								panicCtx = evtCtx
								panicText = evtPanicText
								stackTrace = evtStackTrace
								lastEventType = strings.TrimSpace(string(evt.Type()))
								return true
							}
							am.clearPoisonPanicCount(route.AgentIdentity, evt.ID())
							consecutivePanics = 0
							if err != nil && am.bus != nil {
								am.bus.LogRuntime(context.WithoutCancel(evtCtx), runtimepipeline.RuntimeLogEntry{
									Level:     "error",
									Component: "agent-manager",
									Action:    "agent_event_failed",
									EventID:   strings.TrimSpace(evt.ID()),
									EventType: strings.TrimSpace(string(evt.Type())),
									AgentID:   agent.ID(),
									EntityID:  strings.TrimSpace(evt.EntityID()),
									Failure:   failureEnvelope(err, "agent-manager", "process_agent_event"),
								})
							}
							return false
						}()
						if stop {
							return
						}
					}
				}
			}()
			if !panicked {
				return
			}
			consecutivePanics++
			am.handleAgentLoopPanic(panicCtx, token.Identity, agent, consecutivePanics, lastEventType, panicText, stackTrace)
			if consecutivePanics >= 5 {
				return
			}
			wait := panicBackoff(consecutivePanics)
			select {
			case <-executionCtx.Done():
				return
			case <-time.After(wait):
			}
		}
	}()
}

func (am *AgentManager) admitDequeuedAgentDelivery(
	loopCtx context.Context,
	delivery *worklifetime.EventDelivery,
	token runtimeeffects.LifecycleToken,
	agentID string,
	evt events.Event,
) (*worklifetime.DeliveryCarrierGuard, *agentExecutionLease, error) {
	carrier, err := worklifetime.NewEventDeliveryCarrierGuard(delivery)
	if err != nil {
		return nil, nil, err
	}
	lease, err := am.lifecycle.acquireDeliveryExecution(delivery.Context(), token)
	if err == nil {
		return carrier, lease, nil
	}
	_, completionErr := carrier.Complete(func(completeErr error) {
		am.reportDeliveryCarrierFailure(loopCtx, agentID, evt, completeErr)
	})
	return nil, nil, errors.Join(err, completionErr)
}

func (am *AgentManager) reportDeliveryCarrierFailure(ctx context.Context, agentID string, evt events.Event, err error) {
	if am.bus != nil {
		am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
			Level: "error", Component: "agent-manager", Action: "delivery_carrier_transfer_failed",
			EventID: strings.TrimSpace(evt.ID()), EventType: strings.TrimSpace(string(evt.Type())), AgentID: agentID,
			Failure: failureEnvelope(err, "agent-manager", "settle_delivery_carrier"),
		})
		return
	}
	diaglog.ProcessLog(diaglog.LevelError, "agent-manager", "delivery carrier transfer failed",
		"agent_id", agentID, "event_id", evt.ID(), "error", err.Error())
}

func agentDeliveryExecutionContext(
	deliveryCtx, executionCtx, loopCtx context.Context,
	token runtimeeffects.LifecycleToken,
	deliveryOwner worklifetime.Occurrence,
	evt events.Event,
	route events.DeliveryRoute,
	variant eventreceiver.ExecutionVariant,
	admitSourceArtifactFact func(context.Context) (context.Context, error),
	carryMutationContext func(context.Context, context.Context) context.Context,
	bindMutationContext func(context.Context) (context.Context, error),
) (context.Context, func(), error) {
	runtimeInstanceID, _ := runtimecorrelation.RuntimeInstanceIDFromContext(deliveryCtx)
	sourceArtifactFact, _ := runtimecorrelation.SourceArtifactFactFromContext(deliveryCtx)
	ctx, cleanup := eventreceiver.NewContext(deliveryCtx)
	if process, found := worklifetime.ProcessFromContext(loopCtx); found {
		ctx = worklifetime.WithProcess(ctx, process)
	}
	fail := func(err error) (context.Context, func(), error) {
		cleanup()
		return nil, nil, err
	}
	if admitSourceArtifactFact == nil {
		return fail(errors.New("agent receiver requires the EventBus bundle source owner"))
	}
	ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeInstanceID)
	ctx = runtimecorrelation.WithSourceArtifactFact(ctx, sourceArtifactFact)
	if carryMutationContext != nil {
		ctx = carryMutationContext(ctx, loopCtx)
	}
	var err error
	if bindMutationContext != nil {
		ctx, err = bindMutationContext(ctx)
		if err != nil {
			return fail(err)
		}
	}
	ctx, err = admitSourceArtifactFact(ctx)
	if err != nil {
		return fail(fmt.Errorf("admit agent receiver bundle source: %w", err))
	}
	// The message keeps the admission it got before its claim, so a stop that
	// begins in between cannot refuse the turn that belongs to it.
	ctx = worklifetime.CarryAcceptedLease(ctx, deliveryCtx)
	ctx = worklifetime.WithOccurrence(ctx, deliveryOwner)
	ctx = runtimeeffects.WithLifecycleToken(ctx, token)
	ctx, err = variant.Bind(ctx, evt.ExecutionMode())
	if err != nil {
		return fail(err)
	}
	if err := variant.ValidateBound(ctx, evt.ExecutionMode()); err != nil {
		return fail(err)
	}
	if variant.Kind() == eventreceiver.ExecutionNormal {
		if controller, found := runtimeeffects.ControllerFromContext(executionCtx); found {
			ctx = runtimeeffects.WithController(ctx, controller)
		}
		if admission, found := managedexecution.FromContext(executionCtx); found {
			ctx = managedexecution.WithAdmission(ctx, admission)
		}
		if process, found := worklifetime.ProcessFromContext(executionCtx); found {
			ctx = worklifetime.WithProcess(ctx, process)
		}
	}
	ctx = runtimecorrelation.WithInboundEvent(ctx, evt)
	if runID := strings.TrimSpace(evt.RunID()); runID != "" {
		ctx = runtimecorrelation.WithRunID(ctx, runID)
	}
	deliveryContext := route.Context.Normalized()
	if deliveryContext.Empty() {
		deliveryContext = evt.DeliveryContext()
	}
	ctx = events.WithDeliveryContext(ctx, deliveryContext)
	ctx = runtimedelivery.WithRoute(ctx, route)
	return ctx, cleanup, nil
}

func (am *AgentManager) beginWork(ctx context.Context, kind string) (*worklifetime.Lease, error) {
	if am == nil || am.workOwner == nil {
		return nil, fmt.Errorf("%s requires a runtime work occurrence", strings.TrimSpace(kind))
	}
	var companion worklifetime.Occurrence
	if contextualOwner, ok := worklifetime.OccurrenceFromContext(ctx); ok {
		if contextualOwner != am.workOwner {
			companion = contextualOwner
		}
	}
	lease, err := am.lifecycle.beginWork(ctx, companion)
	if err != nil {
		return nil, fmt.Errorf("admit %s: %w", strings.TrimSpace(kind), err)
	}
	return lease, nil
}

func (am *AgentManager) beginStandingWork(ctx context.Context, kind string) (*worklifetime.Lease, error) {
	if am == nil || am.workOwner == nil {
		return nil, fmt.Errorf("%s requires a runtime work occurrence", strings.TrimSpace(kind))
	}
	lease, err := am.lifecycle.beginStandingWork(ctx)
	if err != nil {
		return nil, fmt.Errorf("admit %s: %w", strings.TrimSpace(kind), err)
	}
	return lease, nil
}

func panicBackoff(consecutivePanics int) time.Duration {
	switch {
	case consecutivePanics <= 1:
		return 1 * time.Second
	case consecutivePanics == 2:
		return 5 * time.Second
	case consecutivePanics == 3:
		return 30 * time.Second
	case consecutivePanics == 4:
		return 2 * time.Minute
	default:
		return 10 * time.Minute
	}
}

func (am *AgentManager) handleAgentLoopPanic(ctx context.Context, identity runtimeagentidentity.Identity, agent Agent, consecutivePanics int, lastEventType, panicText, stackTrace string) {
	panicText = strings.TrimSpace(panicText)
	if panicText == "" {
		panicText = "unknown panic"
	}

	entityID := ""
	flowInstance := ""
	execution, ok := am.lifecycle.executionSnapshotByIdentity(identity)
	cfg := runtimeactors.AgentConfig{}
	if ok {
		cfg = execution.Config
		entityID = cfg.EffectiveEntityID()
		flowInstance = flowPathFromAgentConfig(cfg)
	}
	if am.bus != nil {
		panicFailure := runtimefailures.FromError(runtimefailures.New(runtimefailures.ClassInternalFailure, "agent_loop_panic", "agent-manager", "agent_loop", map[string]any{
			"agent_id": agent.ID(), "count": consecutivePanics, "last_event_type": strings.TrimSpace(lastEventType),
		}), "agent-manager", "agent_loop")
		am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
			Level:     "error",
			Component: "agent-manager",
			Action:    "agent_loop_panic",
			AgentID:   agent.ID(),
			EntityID:  entityID,
			Detail: map[string]any{
				"count":           consecutivePanics,
				"last_event_type": strings.TrimSpace(lastEventType),
				"stack_trace":     stackTrace,
			},
			Failure: &panicFailure.Failure,
		})
	}
	panicFailure := runtimefailures.FromError(runtimefailures.New(runtimefailures.ClassInternalFailure, "agent_loop_panic", "agent-manager", "agent_loop", map[string]any{
		"agent_id": agent.ID(), "count": consecutivePanics, "last_event_type": strings.TrimSpace(lastEventType),
	}), "agent-manager", "agent_loop")

	eventCtx := am.runtimePlatformControlEventContext(ctx)
	panicEvent, constructErr := newPlatformContextualRuntimeDiagnosticEvent(eventCtx, am.executionPosture, events.EventType("platform.agent_panic"), mustJSON(map[string]any{
		"agent_id":        agent.ID(),
		"flow_instance":   flowInstance,
		"entity_id":       entityID,
		"failure":         panicFailure.Failure,
		"stack_trace":     stackTrace,
		"conversation_id": "",
		"timestamp":       time.Now().UTC().Format(time.RFC3339Nano),
	}), events.EventEnvelope{EntityID: entityID, FlowInstance: flowInstance}, time.Now().UTC())
	if constructErr == nil {
		constructErr = am.bus.Publish(eventCtx, panicEvent)
	}
	if constructErr != nil {
		if am.bus != nil {
			am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
				Level:     "error",
				Component: "agent-manager",
				Action:    "publish_agent_panic_failed",
				AgentID:   agent.ID(),
				EntityID:  entityID,
				Failure:   failureEnvelope(constructErr, "agent-manager", "publish_agent_panic"),
			})
		}
	}

	if consecutivePanics < 5 {
		return
	}

	if ok {
		if err := am.requestPanicRetirement(context.WithoutCancel(ctx), identity); err != nil && am.bus != nil {
			am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
				Level:     "error",
				Component: "agent-manager",
				Action:    "persist_agent_failure_failed",
				AgentID:   agent.ID(),
				EntityID:  entityID,
				Failure:   failureEnvelope(err, "agent-manager", "persist_agent_failure"),
			})
		}
	}

	failedEvent, constructErr := newPlatformContextualRuntimeDiagnosticEvent(eventCtx, am.executionPosture, events.EventType("platform.agent_failed"), mustJSON(map[string]any{
		"agent_id":        agent.ID(),
		"flow_instance":   flowInstance,
		"entity_id":       entityID,
		"failure":         panicFailure.Failure,
		"retry_count":     consecutivePanics,
		"last_event_type": strings.TrimSpace(lastEventType),
		"timestamp":       time.Now().UTC().Format(time.RFC3339Nano),
	}), events.EventEnvelope{EntityID: entityID, FlowInstance: flowInstance}, time.Now().UTC())
	if constructErr == nil {
		constructErr = am.bus.Publish(eventCtx, failedEvent)
	}
	if constructErr != nil {
		if am.bus != nil {
			am.bus.LogRuntime(ctx, runtimepipeline.RuntimeLogEntry{
				Level:     "error",
				Component: "agent-manager",
				Action:    "publish_agent_failed_failed",
				AgentID:   agent.ID(),
				EntityID:  entityID,
				Failure:   failureEnvelope(constructErr, "agent-manager", "publish_agent_failed"),
			})
		}
	}
}

func exactAgentFrameFlowInstance(value string) bool {
	return value != "" && value == strings.TrimSpace(value) && value == strings.Trim(value, "/")
}

func exactAgentFrameScalar(value string) bool {
	return value != "" && value == strings.TrimSpace(value)
}
