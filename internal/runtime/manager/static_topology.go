package manager

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimeagenttopology "github.com/division-sh/swarm/internal/runtime/agenttopology"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	semanticview "github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimesessions "github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/google/uuid"
)

// CompileStaticTopologyDesiredAgents compiles declaration-owned durable
// topology through the manager's configured execution-selection owner. The
// resulting revisions therefore describe the exact configs persistence will
// admit, rather than unresolved authored declarations.
func (am *AgentManager) CompileStaticTopologyDesiredAgents(source semanticview.Source, coordinate runtimeagenttopology.SourceCoordinate) ([]runtimeagenttopology.DesiredAgent, error) {
	if err := coordinate.Validate(); err != nil {
		return nil, err
	}
	expected, err := staticSourceCoordinate(source, coordinate.BundleHash)
	if err != nil {
		return nil, err
	}
	if expected != coordinate {
		return nil, errors.New("static topology source differs from its compiled rooted source")
	}
	blueprints, err := am.resolvedStaticTopologyBlueprints(source)
	if err != nil {
		return nil, err
	}
	return desiredAgentsFromBlueprints(blueprints, coordinate)
}

func staticSourceCoordinate(source semanticview.Source, hash string) (runtimeagenttopology.SourceCoordinate, error) {
	bundle, ok := semanticview.Bundle(source)
	if !ok || bundle == nil {
		return runtimeagenttopology.SourceCoordinate{}, errors.New("static topology requires its compiled rooted source")
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		return runtimeagenttopology.SourceCoordinate{}, err
	}
	if rooted.Admission().BundleHash() != hash {
		return runtimeagenttopology.SourceCoordinate{}, errors.New("static topology source differs from its admitted content fact")
	}
	return runtimeagenttopology.NewSourceCoordinate(rooted.Admission())
}

// FinalizeCommittedAgentReadiness makes every committed agent delivery's exact
// already-constructed run-owned lifecycle executable before dispatch. It cannot
// materialize a declaration independently of its flow attachment owner.
func (am *AgentManager) FinalizeCommittedAgentReadiness(ctx context.Context, event events.Event, routes []events.DeliveryRoute) error {
	if am == nil || am.lifecycle == nil {
		return errors.New("committed agent readiness requires manager lifecycle ownership")
	}
	runID := strings.TrimSpace(event.RunID())
	if runID == "" {
		return errors.New("committed agent readiness requires event run_id")
	}
	refusal := am.inboundAwareExecutionRefusal(ctx, runID)
	if refusal != nil && !runtimebus.OnlyPausedInboundAttachment(ctx, runID, refusal) {
		return refusal
	}
	seen := make(map[runtimeagentidentity.Identity]struct{}, len(routes))
	for _, route := range events.NormalizeDeliveryRoutes(routes) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !route.Recipient.IsAgent() {
			continue
		}
		identity := route.AgentIdentity.Normalize()
		if err := identity.Validate(); err != nil {
			return fmt.Errorf("committed agent route for %q: %w", route.Recipient.ID(), err)
		}
		if identity.RunID != runID {
			return fmt.Errorf("committed agent route %s disagrees with event run %q", identity.Description(), runID)
		}
		if _, duplicate := seen[identity]; duplicate {
			continue
		}
		seen[identity] = struct{}{}
		state, readiness, err := am.lifecycle.committedRouteStateByIdentity(identity)
		if err != nil {
			return err
		}
		if refusal != nil {
			if err := am.validatePausedInboundAgent(ctx, identity, route.Target.Route().EntityID, state); err != nil {
				return err
			}
			continue
		}
		if err := am.finalizeExecutableCommittedAgent(ctx, identity, route.Target.Route().EntityID, state, readiness.State.Phase); err != nil {
			return err
		}
	}
	return refusal
}

func (am *AgentManager) finalizeExecutableCommittedAgent(ctx context.Context, identity runtimeagentidentity.Identity, entityID string, state committedRouteState, phase AgentLifecyclePhase) error {
	switch state {
	case committedRouteReady:
		return nil
	case committedRouteAbsent:
		if err := am.finalizeAbsentCommittedAgentReadiness(ctx, identity, entityID); err != nil {
			return err
		}
	case committedRouteLaunching, committedRouteRetiring:
		return fmt.Errorf("agent %s: %w", identity.Description(), runtimebus.ErrCommittedAgentRouteTransition)
	case committedRouteUnavailable:
		return fmt.Errorf("committed agent %s is unavailable in lifecycle phase %s", identity.Description(), phase)
	}
	if _, err := am.ensureExecutableAgentLifecycle(ctx, identity); err != nil {
		return am.committedRouteFinalizeError(ctx, identity, err)
	}
	return nil
}

func (am *AgentManager) finalizeAbsentCommittedAgentReadiness(ctx context.Context, identity runtimeagentidentity.Identity, entityID string) error {
	observed, planned, err := am.observeCommittedAgentAttachment(ctx, identity)
	if err != nil {
		return fmt.Errorf("inspect committed agent %s attachment: %w", identity.Description(), err)
	}
	if observed && !planned {
		return fmt.Errorf("%w: %s", ErrAgentNotFound, identity.Description())
	}
	if observed {
		return fmt.Errorf("agent %s: %w", identity.Description(), runtimebus.ErrCommittedAgentRouteTransition)
	}
	switch am.lifecycle.phaseSnapshot() {
	case runtimeLifecycleShuttingDown, runtimeLifecycleResetting:
		return errRuntimeShuttingDown
	}
	if err := am.attachContinuedForkAgent(ctx, identity); err != nil {
		return err
	}
	awaits, err := am.awaitsCommittedAttachment(ctx, identity, entityID)
	if err != nil || !awaits {
		return err
	}
	return fmt.Errorf("agent %s: %w", identity.Description(), runtimebus.ErrCommittedAgentRouteTransition)
}

func (am *AgentManager) committedRouteFinalizeError(ctx context.Context, identity runtimeagentidentity.Identity, cause error) error {
	state, _, err := am.lifecycle.committedRouteStateByIdentity(identity)
	var failure *runtimefailures.Error
	retirementConflict := errors.As(cause, &failure) && failure.Failure.Detail.Code == "agent_retirement_pending"
	ownedCancellation := func(branch error) bool {
		return ctx.Err() != nil && (errors.Is(branch, ctx.Err()) || errors.Is(branch, context.Cause(ctx)))
	}
	onlyRetirement := runtimefailures.OnlyBranches(cause, func(branch error) bool {
		return isAgentRetirementPending(branch) || ownedCancellation(branch)
	})
	if err == nil && retirementConflict && onlyRetirement && ctx.Err() != nil {
		return ctx.Err()
	}
	if retirementConflict && err == nil && onlyRetirement && state == committedRouteReady {
		return nil
	}
	if err == nil && (state == committedRouteLaunching || state == committedRouteRetiring) &&
		(retirementConflict || errors.Is(cause, ErrAgentNotFound)) &&
		runtimefailures.OnlyBranches(cause, func(branch error) bool {
			return isAgentRetirementPending(branch) || errors.Is(branch, ErrAgentNotFound) || ownedCancellation(branch)
		}) {
		return fmt.Errorf("agent %s: %w", identity.Description(), runtimebus.ErrCommittedAgentRouteTransition)
	}
	return fmt.Errorf("finalize committed agent %s: %w", identity.Description(), errors.Join(cause, err))
}

func isAgentRetirementPending(err error) bool {
	failure, ok := err.(*runtimefailures.Error)
	return ok && failure.Failure.Detail.Code == "agent_retirement_pending"
}

// PrepareStaticTopologyForStartup settles predecessor effect authority and
// linearizes the declaration diff without constructing process-local execution.
func (am *AgentManager) PrepareStaticTopologyForStartup(ctx context.Context, source semanticview.Source) error {
	if am == nil || source == nil || am.store == nil || am.lifecycle == nil || am.lifecycle.persistence() == nil {
		return nil
	}
	if err := am.ReconcileExternalEffectsForStartup(ctx); err != nil {
		return err
	}
	admission, err := am.staticTopologyAdmission()
	if err != nil {
		return err
	}
	static := admission.Authority.Static
	completePlan, err := am.completeStaticSourceSet()
	if err != nil {
		return err
	}
	coordinate, blueprints, err := am.resolvedRootedStaticTopologyBlueprints(source, static.BundleHash)
	if err != nil {
		return err
	}
	desiredAgents, err := desiredAgentsFromBlueprints(blueprints, coordinate)
	if err != nil {
		return err
	}
	if err := verifySourceSetDesiredAgents(completePlan, coordinate, desiredAgents); err != nil {
		return err
	}
	desiredByKey := make(map[string]staticAgentBlueprint, len(blueprints))
	for _, blueprint := range blueprints {
		key, err := blueprint.Identity.Fingerprint()
		if err != nil {
			return err
		}
		desiredByKey[key] = blueprint
	}
	if len(desiredByKey) != len(desiredAgents) {
		return errors.New("static topology plan and materialization record census differ")
	}

	persisted, err := am.store.LoadAgents(ctx)
	if err != nil {
		return fmt.Errorf("load agents for static topology reconciliation: %w", err)
	}
	for _, current := range persisted {
		identity, err := current.Config.ConcreteIdentity()
		if err != nil {
			return err
		}
		if current.Topology.Authority.Kind != runtimeagenttopology.AuthorityStaticDeclarationPlan || current.Topology.Authority.Static == nil {
			continue
		}
		if current.LifecyclePhase == AgentLifecycleTerminated {
			continue
		}
		ownership, err := am.inspectRunExecutionOwnership(ctx, identity.RunID)
		if err != nil {
			return err
		}
		if ownership == RunExecutionForeign {
			continue
		}
		owner := current.Topology.Authority.Static
		if !sourceSetContainsBundle(completePlan, owner.BundleHash) {
			if err := am.retireRemovedStaticTopology(ctx, current, admission); err != nil {
				return err
			}
			continue
		}
		if owner.BundleHash != static.BundleHash {
			continue
		}
		desired, changed, err := projectStaticTopologyActor(current, desiredByKey, admission)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		if err := am.commitStaticTopologyReconciliation(ctx, current, desired, admission); err != nil {
			return err
		}
	}

	return nil
}

func (am *AgentManager) resolvedRootedStaticTopologyBlueprints(source semanticview.Source, hash string) (runtimeagenttopology.SourceCoordinate, []staticAgentBlueprint, error) {
	coordinate, err := staticSourceCoordinate(source, hash)
	if err != nil {
		return runtimeagenttopology.SourceCoordinate{}, nil, err
	}
	blueprints, err := am.resolvedStaticTopologyBlueprints(source)
	return coordinate, blueprints, err
}

func projectStaticTopologyActor(current PersistedAgent, desiredByKey map[string]staticAgentBlueprint, admission runtimeagenttopology.Admission) (*PersistedAgent, bool, error) {
	identity, err := current.Config.ConcreteIdentity()
	if err != nil {
		return nil, false, err
	}
	identityPlan, err := identity.Plan()
	if err != nil {
		return nil, false, err
	}
	key, err := identityPlan.Fingerprint()
	if err != nil {
		return nil, false, err
	}
	blueprint, present := desiredByKey[key]
	if !present {
		return nil, true, nil
	}
	desired, err := blueprint.Materialize(identity.RunID)
	if err != nil {
		return nil, false, err
	}
	desired.Topology = admission
	currentRevision, err := lifecycleConfigRevision(current)
	if err != nil {
		return nil, false, err
	}
	desiredRevision, err := lifecycleConfigRevision(desired)
	if err != nil {
		return nil, false, err
	}
	changed := currentRevision != desiredRevision || !current.Topology.Equal(admission) || current.LifecyclePhase == AgentLifecycleFailed
	return &desired, changed, nil
}

func (am *AgentManager) retireRemovedStaticTopology(
	ctx context.Context,
	current PersistedAgent,
	admission runtimeagenttopology.Admission,
) error {
	store := am.lifecycle.persistence()
	provider, ok := store.(processExecutionBindingProvider)
	if !ok {
		return errors.New("static topology source removal requires process execution binding")
	}
	target, err := provider.ProcessExecutionBinding()
	if err != nil {
		return err
	}
	identity, err := current.Config.ConcreteIdentity()
	if err != nil {
		return err
	}
	subordinate, planHash, err := normalizedLifecycleSubordinate(runtimesessions.LifecycleMutationPlan{
		Action: runtimesessions.LifecycleMutationTerminateCurrentSet, TerminationReason: runtimesessions.TerminationReasonNormal,
		TerminationDetail: "agent_static_source_retired",
	})
	if err != nil {
		return err
	}
	identityKey, err := identity.Fingerprint()
	if err != nil {
		return err
	}
	revision, err := lifecycleConfigRevision(current)
	if err != nil {
		return err
	}
	if current.LifecycleGeneration == ^uint64(0) {
		return fmt.Errorf("static topology retirement generation exhausted for %s", identity.Description())
	}
	operationKind := "source_set_retire"
	if !current.ProcessBinding.SameProcessLease(target) {
		operationKind = "process_takeover"
	}
	operationID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{
		"agent-static-source-retire-v1", operationKind, target.GenerationGrantID, identityKey,
		current.ProcessBinding.GenerationGrantID, fmt.Sprint(current.LifecycleEpoch),
		fmt.Sprint(current.LifecycleGeneration), string(current.LifecyclePhase),
	}, "\x00"))).String()
	requestHash := lifecycleRequestHashForIdentity(
		identity, admission, operationKind, revision, planHash,
	)
	targetEpoch := runtimebus.CurrentRuntimeEpoch()
	if targetEpoch <= 0 {
		targetEpoch = 1
	}
	result, err := am.lifecycle.commitLifecycleTransition(context.WithoutCancel(ctx), store, AgentLifecycleTransition{
		OperationID: operationID, OperationKind: operationKind, RequestHash: requestHash,
		Identity: identity, AgentID: identity.AgentID(), Trigger: operationKind,
		ExpectedEpoch: current.LifecycleEpoch, ExpectedGeneration: current.LifecycleGeneration,
		ExpectedPhase: current.LifecyclePhase, TargetEpoch: targetEpoch,
		TargetGeneration: current.LifecycleGeneration + 1, TargetPhase: AgentLifecycleTerminated,
		ConfigRevision: revision, RunMode: current.LifecycleRunMode,
		Subordinate: subordinate, Topology: admission, Now: time.Now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("retire removed static topology %s: %w", identity.Description(), err)
	}
	if !result.ProcessBinding.Equal(target) || result.RuntimeEpoch != targetEpoch ||
		result.Generation != current.LifecycleGeneration+1 || result.Phase != AgentLifecycleTerminated {
		return fmt.Errorf("retire removed static topology %s returned conflicting lifecycle evidence", identity.Description())
	}
	return nil
}

// HydrateStaticTopologyForStartup constructs process-local execution only
// after every selected-store lifecycle cell has been rebound.
func (am *AgentManager) HydrateStaticTopologyForStartup(ctx context.Context) error {
	if am == nil || am.store == nil {
		return nil
	}
	return am.hydratePersistedAgentExecutions(ctx)
}

// ReconcileStaticTopologyForStartup preserves the single-runtime call surface
// while keeping preparation and hydration independently orderable by serve.
func (am *AgentManager) ReconcileStaticTopologyForStartup(ctx context.Context, source semanticview.Source) error {
	if err := am.PrepareStaticTopologyForStartup(ctx, source); err != nil {
		return err
	}
	return am.HydrateStaticTopologyForStartup(ctx)
}

type durableTopologySourceSetBinding struct {
	identity        runtimeagentidentity.Identity
	identityKey     string
	cell            *agentLifecycleCell
	epoch           int64
	generation      uint64
	phase           AgentLifecyclePhase
	runMode         AgentRunMode
	revision        string
	currentTopology runtimeagenttopology.Admission
	targetTopology  runtimeagenttopology.Admission
	currentBinding  ProcessExecutionBinding
}

// PreparedDurableTopologySourceSetRebind holds every durable survivor's
// lifecycle lock across the selected-store source-set mutation.
type PreparedDurableTopologySourceSetRebind struct {
	mu                 sync.Mutex
	manager            *AgentManager
	admission          runtimeagenttopology.Admission
	plan               runtimeagenttopology.SourceSetPlan
	coordinate         runtimeagenttopology.SourceCoordinate
	currentBinding     ProcessExecutionBinding
	currentIsSuccessor bool
	bindings           []durableTopologySourceSetBinding
	locked             []*agentLifecycleCell
	done               bool
	attachmentLocked   bool
}

func validateDurableSourceSetLifecycleState(state AgentLifecycleState) (runtimeagentidentity.Identity, string, error) {
	identity := state.Identity.Normalize()
	if err := identity.Validate(); err != nil {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census identity: %w", err)
	}
	if strings.TrimSpace(state.AgentID) != identity.AgentID() {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census agent_id disagrees with %s", identity.Description())
	}
	if state.RuntimeEpoch <= 0 || state.Generation == 0 || strings.TrimSpace(state.ConfigRevision) == "" {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census state is incomplete for %s", identity.Description())
	}
	switch state.Phase {
	case AgentLifecycleRegistered, AgentLifecycleRunning, AgentLifecycleTerminated, AgentLifecycleFailed:
	default:
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census phase is invalid for %s", identity.Description())
	}
	switch state.RunMode {
	case AgentRunModeStopped, AgentRunModeStandard, AgentRunModeAuthoritativeDeliveryOnly:
	default:
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census run mode is invalid for %s", identity.Description())
	}
	if err := state.Topology.Validate(); err != nil {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census topology for %s: %w", identity.Description(), err)
	}
	if state.Topology.Lifetime != runtimeagenttopology.LifetimeDurableManaged {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census returned non-durable identity %s", identity.Description())
	}
	if err := state.ProcessBinding.Validate(); err != nil {
		return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable lifecycle census process binding for %s: %w", identity.Description(), err)
	}
	if state.Topology.Authority.Kind == runtimeagenttopology.AuthorityStaticDeclarationPlan {
		owner := state.Topology.Authority.Static
		if owner.BundleHash != state.ProcessBinding.BundleHash {
			return runtimeagentidentity.Identity{}, "", fmt.Errorf("durable static topology and process source disagree for %s", identity.Description())
		}
	}
	key, err := identity.Fingerprint()
	return identity, key, err
}

func lifecycleStateMatchesCell(state AgentLifecycleState, cell *agentLifecycleCell) bool {
	return cell != nil && state.Identity.Normalize() == cell.identity.Normalize() &&
		state.RuntimeEpoch == cell.view.RuntimeEpoch && state.Generation == cell.view.Generation && state.Phase == cell.view.Phase &&
		state.ConfigRevision == cell.view.ConfigRevision && state.RunMode == cell.view.RunMode
}

func sourceSetBindingIsAdjacent(predecessor, successor ProcessExecutionBinding) bool {
	return predecessor.SameProcessExecution(successor) &&
		predecessor.RuntimeGeneration != ^uint64(0) && successor.RuntimeGeneration == predecessor.RuntimeGeneration+1 &&
		predecessor.GenerationGrantID != successor.GenerationGrantID
}

func (am *AgentManager) PrepareDurableTopologySourceSetRebind(
	ctx context.Context,
	admission runtimeagenttopology.Admission,
	plan runtimeagenttopology.SourceSetPlan,
	source semanticview.Source,
	currentBinding ProcessExecutionBinding,
	predecessorBinding ProcessExecutionBinding,
	currentIsSuccessor bool,
	transitionAdmission SourceSetTransitionAdmission,
	resume bool,
) (*PreparedDurableTopologySourceSetRebind, error) {
	if am == nil || am.lifecycle == nil || source == nil {
		return nil, errors.New("durable topology source-set rebind requires manager and semantic source")
	}
	if err := admission.Validate(); err != nil {
		return nil, fmt.Errorf("durable topology source-set rebind admission: %w", err)
	}
	if admission.Authority.Kind != runtimeagenttopology.AuthorityStaticDeclarationPlan ||
		admission.Authority.Static == nil || admission.Lifetime != runtimeagenttopology.LifetimeDurableManaged {
		return nil, errors.New("durable topology source-set rebind requires successor static declaration authority")
	}
	if err := plan.Validate(); err != nil {
		return nil, fmt.Errorf("durable topology source-set rebind plan: %w", err)
	}
	static := admission.Authority.Static
	if static.SourceSetRevision != plan.Revision {
		return nil, errors.New("durable topology source-set rebind admission differs from complete source-set plan")
	}
	if err := validateSourceSetTransitionAdmission(transitionAdmission); err != nil {
		return nil, err
	}
	if transitionAdmission.SourceSetRevision() != plan.Revision {
		return nil, errors.New("durable topology source-set rebind admission targets another complete source set")
	}
	coordinate, err := staticSourceCoordinate(source, static.BundleHash)
	if err != nil {
		return nil, err
	}
	if err := currentBinding.Validate(); err != nil {
		return nil, fmt.Errorf("durable topology source-set rebind current process binding: %w", err)
	}
	if currentBinding.BundleHash != coordinate.BundleHash {
		return nil, errors.New("durable topology source-set rebind process binding differs from runtime source")
	}
	if err := predecessorBinding.Validate(); err != nil {
		return nil, fmt.Errorf("durable topology source-set rebind predecessor process binding: %w", err)
	}
	if predecessorBinding.BundleHash != coordinate.BundleHash {
		return nil, errors.New("durable topology source-set rebind predecessor differs from runtime source")
	}
	if currentIsSuccessor {
		if !predecessorBinding.Equal(currentBinding) && !sourceSetBindingIsAdjacent(predecessorBinding, currentBinding) {
			return nil, errors.New("durable topology source-set successor is not the exact transition from its retained predecessor")
		}
	} else if !predecessorBinding.Equal(currentBinding) {
		return nil, errors.New("durable topology source-set predecessor differs from the current runtime grant")
	}
	blueprints, err := am.resolvedStaticTopologyBlueprints(source)
	if err != nil {
		return nil, err
	}
	desired, err := desiredAgentsFromBlueprints(blueprints, coordinate)
	if err != nil {
		return nil, err
	}
	if err := verifySourceSetDesiredAgents(plan, coordinate, desired); err != nil {
		return nil, err
	}
	expectedStatic := make(map[runtimeagentidentity.Plan]string, len(blueprints))
	for _, blueprint := range blueprints {
		revision, revisionErr := agentConfigPlanRevision(blueprint.Config, blueprint.Identity)
		if revisionErr != nil {
			return nil, revisionErr
		}
		expectedStatic[blueprint.Identity.Normalize()] = revision
	}
	if am.roles.LifecycleCensus == nil {
		return nil, errors.New("durable topology source-set rebind requires the lifecycle cell census")
	}

	prepared := &PreparedDurableTopologySourceSetRebind{
		manager: am, admission: admission, plan: plan, coordinate: coordinate,
		currentBinding: currentBinding, currentIsSuccessor: currentIsSuccessor,
		bindings: make([]durableTopologySourceSetBinding, 0, len(blueprints)),
		locked:   make([]*agentLifecycleCell, 0, len(blueprints)),
	}
	am.dynamicFlowRetirementMu.Lock()
	am.dynamicFlowAttachmentMu.Lock()
	prepared.attachmentLocked = true
	am.lifecycle.sourceSetPublishMu.Lock()
	releaseOnError := true
	defer func() {
		if releaseOnError {
			prepared.release()
		}
	}()
	if err := am.lifecycle.installSourceSetTransitionAdmission(transitionAdmission, resume); err != nil {
		return nil, err
	}
	states, err := am.roles.LifecycleCensus.ListDurableAgentLifecycleStates(ctx)
	if err != nil {
		return nil, fmt.Errorf("list durable lifecycle survivors for source-set rebind: %w", err)
	}
	census := make(map[runtimeagentidentity.Identity]AgentLifecycleState, len(states))
	selected := make(map[runtimeagentidentity.Identity]AgentLifecycleState)
	for _, state := range states {
		identity, _, stateErr := validateDurableSourceSetLifecycleState(state)
		if stateErr != nil {
			return nil, stateErr
		}
		if _, duplicate := census[identity]; duplicate {
			return nil, fmt.Errorf("durable lifecycle census contains duplicate identity %s", identity.Description())
		}
		state.Identity = identity
		census[identity] = state
		if state.ProcessBinding.BundleHash == coordinate.BundleHash {
			ownership, err := am.inspectRunExecutionOwnership(ctx, identity.RunID)
			if err != nil {
				return nil, err
			}
			if ownership != RunExecutionOwned {
				continue
			}
			selected[identity] = state
		}
	}

	am.lifecycle.mu.Lock()
	if am.lifecycle.phase == runtimeLifecycleShuttingDown || am.lifecycle.phase == runtimeLifecycleResetting {
		am.lifecycle.mu.Unlock()
		return nil, errors.New("durable topology source-set rebind conflicts with manager retirement")
	}
	processCells := make(map[runtimeagentidentity.Identity]*agentLifecycleCell)
	for identity, cell := range am.lifecycle.cells {
		if cell == nil {
			am.lifecycle.mu.Unlock()
			return nil, fmt.Errorf("durable topology source-set rebind found nil lifecycle cell for %s", identity.Description())
		}
		if err := cell.view.Topology.Validate(); err != nil {
			am.lifecycle.mu.Unlock()
			return nil, fmt.Errorf("process-local lifecycle topology for %s: %w", identity.Description(), err)
		}
		if cell.view.Topology.Lifetime != runtimeagenttopology.LifetimeDurableManaged {
			continue
		}
		if err := cell.view.ProcessBinding.Validate(); err != nil {
			am.lifecycle.mu.Unlock()
			return nil, fmt.Errorf("process-local lifecycle binding for %s: %w", identity.Description(), err)
		}
		if cell.view.Topology.Authority.Kind == runtimeagenttopology.AuthorityStaticDeclarationPlan {
			owner := cell.view.Topology.Authority.Static
			if owner.BundleHash != cell.view.ProcessBinding.BundleHash {
				am.lifecycle.mu.Unlock()
				return nil, fmt.Errorf("process-local static topology and source binding disagree for %s", identity.Description())
			}
		}
		if cell.view.ProcessBinding.BundleHash == coordinate.BundleHash {
			if cell.retirement != nil || cell.terminalSet != nil {
				am.lifecycle.mu.Unlock()
				return nil, fmt.Errorf("durable topology source-set rebind conflicts with pending retirement for %s", identity.Description())
			}
			processCells[identity.Normalize()] = cell
		}
	}
	am.lifecycle.mu.Unlock()

	for identity, state := range selected {
		if state.Topology.Authority.Kind == runtimeagenttopology.AuthorityStaticDeclarationPlan && state.Phase != AgentLifecycleTerminated {
			planIdentity, planErr := identity.Plan()
			if planErr != nil {
				return nil, planErr
			}
			revision, declared := expectedStatic[planIdentity.Normalize()]
			if !declared || state.ConfigRevision != revision {
				return nil, fmt.Errorf("durable topology source-set rebind found conflicting declaration %s", identity.Description())
			}
		}
		cell := processCells[identity]
		if state.Phase == AgentLifecycleTerminated {
			if cell != nil && cell.view.Phase != AgentLifecycleTerminated {
				return nil, fmt.Errorf("terminated durable lifecycle row has live process projection %s", identity.Description())
			}
			continue
		}
		if cell == nil {
			return nil, fmt.Errorf("durable topology source-set rebind is missing process projection %s", identity.Description())
		}
	}
	targetTopologies := make(map[runtimeagentidentity.Identity]runtimeagenttopology.Admission, len(processCells))
	var processProjectionBinding *ProcessExecutionBinding
	for identity, cell := range processCells {
		state, ok := selected[identity]
		if !ok {
			return nil, fmt.Errorf("durable topology source-set rebind is missing census row %s", identity.Description())
		}
		if cell.view.Phase == AgentLifecycleTerminated {
			if state.Phase != AgentLifecycleTerminated {
				return nil, fmt.Errorf("terminated process projection has live durable row %s", identity.Description())
			}
			continue
		}
		if !lifecycleStateMatchesCell(state, cell) {
			return nil, fmt.Errorf("durable and process lifecycle state disagree for %s", identity.Description())
		}
		targetTopology := cell.view.Topology
		switch cell.view.Topology.Authority.Kind {
		case runtimeagenttopology.AuthorityStaticDeclarationPlan:
			planIdentity, planErr := identity.Plan()
			if planErr != nil {
				return nil, planErr
			}
			if _, ok := expectedStatic[planIdentity.Normalize()]; !ok {
				return nil, fmt.Errorf("durable topology source-set rebind found undeclared static identity %s", identity.Description())
			}
			targetTopology = admission
		case runtimeagenttopology.AuthorityFlowReadinessPlan:
		case runtimeagenttopology.AuthorityEphemeralExecution:
			return nil, fmt.Errorf("durable topology source-set rebind found ephemeral identity %s", identity.Description())
		default:
			return nil, fmt.Errorf("durable topology source-set rebind found unknown authority for %s", identity.Description())
		}
		if processProjectionBinding == nil {
			binding := cell.view.ProcessBinding
			processProjectionBinding = &binding
		} else if !cell.view.ProcessBinding.Equal(*processProjectionBinding) {
			return nil, errors.New("durable topology source-set process projection is partially published")
		}
		if !currentIsSuccessor {
			if !cell.view.ProcessBinding.Equal(currentBinding) || !state.ProcessBinding.Equal(cell.view.ProcessBinding) || !state.Topology.Equal(cell.view.Topology) {
				return nil, fmt.Errorf("durable topology source-set predecessor evidence conflicts for %s", identity.Description())
			}
		} else {
			if !cell.view.ProcessBinding.Equal(predecessorBinding) && !cell.view.ProcessBinding.Equal(currentBinding) {
				return nil, fmt.Errorf("process-local source-set binding is not the exact predecessor or successor for %s", identity.Description())
			}
			if !state.ProcessBinding.Equal(cell.view.ProcessBinding) && !state.ProcessBinding.Equal(currentBinding) {
				return nil, fmt.Errorf("durable source-set binding is not predecessor or successor for %s", identity.Description())
			}
			if state.ProcessBinding.Equal(cell.view.ProcessBinding) && !state.Topology.Equal(cell.view.Topology) {
				return nil, fmt.Errorf("durable predecessor topology disagrees with process projection for %s", identity.Description())
			}
			if state.ProcessBinding.Equal(currentBinding) && !state.Topology.Equal(targetTopology) {
				return nil, fmt.Errorf("durable successor topology disagrees with target projection for %s", identity.Description())
			}
		}
		targetTopologies[identity] = targetTopology
	}

	identities := make([]runtimeagentidentity.Identity, 0, len(processCells))
	for identity, cell := range processCells {
		if cell.view.Phase != AgentLifecycleTerminated {
			identities = append(identities, identity)
		}
	}
	sort.Slice(identities, func(i, j int) bool {
		left, _ := identities[i].Fingerprint()
		right, _ := identities[j].Fingerprint()
		return left < right
	})
	for _, identity := range identities {
		cell, lockErr := am.lifecycle.lockIdentitySourceSetOperation(identity)
		if lockErr != nil {
			return nil, fmt.Errorf("lock durable topology source-set rebind for %s: %w", identity.Description(), lockErr)
		}
		prepared.locked = append(prepared.locked, cell)
	}

	am.lifecycle.mu.Lock()
	for _, identity := range identities {
		state := selected[identity]
		cell := am.lifecycle.cells[identity]
		if cell == nil || cell != processCells[identity] || !lifecycleStateMatchesCell(state, cell) {
			am.lifecycle.mu.Unlock()
			return nil, fmt.Errorf("durable topology source-set projection changed for %s", identity.Description())
		}
		targetTopology := targetTopologies[identity]
		identityKey, fingerprintErr := identity.Fingerprint()
		if fingerprintErr != nil {
			am.lifecycle.mu.Unlock()
			return nil, fingerprintErr
		}
		prepared.bindings = append(prepared.bindings, durableTopologySourceSetBinding{
			identity: identity, identityKey: identityKey, cell: cell,
			epoch: cell.view.RuntimeEpoch, generation: cell.view.Generation, phase: cell.view.Phase,
			runMode: cell.view.RunMode, revision: cell.view.ConfigRevision,
			currentTopology: cell.view.Topology, targetTopology: targetTopology, currentBinding: cell.view.ProcessBinding,
		})
	}
	am.lifecycle.mu.Unlock()
	releaseOnError = false
	return prepared, nil
}

func (p *PreparedDurableTopologySourceSetRebind) release() {
	if p == nil || p.manager == nil {
		return
	}
	for i := len(p.locked) - 1; i >= 0; i-- {
		p.locked[i].opMu.Unlock()
	}
	p.locked = nil
	p.manager.lifecycle.sourceSetPublishMu.Unlock()
	if p.attachmentLocked {
		p.manager.dynamicFlowAttachmentMu.Unlock()
		p.manager.dynamicFlowRetirementMu.Unlock()
		p.attachmentLocked = false
	}
}

func (p *PreparedDurableTopologySourceSetRebind) Abort() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	p.done = true
	p.release()
}

func (p *PreparedDurableTopologySourceSetRebind) RetainForRetry() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	p.done = true
	p.release()
}

func (p *PreparedDurableTopologySourceSetRebind) Commit(ctx context.Context, store AgentLifecyclePersistence, operationScopeID string) (commitErr error) {
	if p == nil || p.manager == nil {
		return errors.New("prepared durable topology source-set rebind requires manager and persistence")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return errors.New("prepared durable topology source-set rebind is already settled")
	}
	p.done = true
	defer p.release()
	if store == nil {
		return errors.New("prepared durable topology source-set rebind requires persistence")
	}
	if _, err := uuid.Parse(strings.TrimSpace(operationScopeID)); err != nil {
		return fmt.Errorf("durable topology source-set rebind operation scope must be a UUID: %w", err)
	}
	provider, ok := store.(processExecutionBindingProvider)
	if !ok {
		return errors.New("durable topology source-set rebind persistence does not expose process binding")
	}
	targetBinding, err := provider.ProcessExecutionBinding()
	if err != nil {
		return fmt.Errorf("durable topology source-set rebind target process binding: %w", err)
	}
	if targetBinding.BundleHash != p.coordinate.BundleHash {
		return errors.New("durable topology source-set rebind target differs from runtime source")
	}
	if p.currentIsSuccessor {
		if !targetBinding.Equal(p.currentBinding) {
			return errors.New("durable topology source-set rebind target changed during retry")
		}
	} else if !sourceSetBindingIsAdjacent(p.currentBinding, targetBinding) {
		return errors.New("durable topology source-set rebind target is not the adjacent runtime generation")
	}
	// The generation writer has already rotated. Selecting that writer keeps
	// retry and exact settlement live; the aggregate gate still blocks execution
	// and no lifecycle/resource projection is published before all commits.
	p.manager.lifecycle.replacePersistence(store)

	subordinate, planHash, err := normalizedLifecycleSubordinate(runtimesessions.LifecycleMutationPlan{})
	if err != nil {
		return err
	}
	committedViews := make([]AgentLifecycleState, len(p.bindings))
	requests := make([]AgentLifecycleTransition, len(p.bindings))
	for index, item := range p.bindings {
		operationID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{
			"agent-durable-source-set-rebind-v1", strings.TrimSpace(operationScopeID), p.plan.Revision, item.identityKey,
			fmt.Sprint(item.epoch), fmt.Sprint(item.generation), string(item.phase), item.revision,
		}, "\x00"))).String()
		requestHash := lifecycleRequestHashForIdentity(
			item.identity, item.targetTopology, "source_set_rebind", item.revision, planHash,
			targetBinding.ProcessAuthorityID, targetBinding.ProcessBootID, targetBinding.GenerationGrantID,
		)
		requests[index] = AgentLifecycleTransition{
			OperationID: operationID, OperationKind: "source_set_rebind", RequestHash: requestHash,
			Identity: item.identity, AgentID: item.identity.AgentID(), Trigger: "source_set_rebind",
			ExpectedEpoch: item.epoch, ExpectedGeneration: item.generation, ExpectedPhase: item.phase,
			TargetEpoch: item.epoch, TargetGeneration: item.generation, TargetPhase: item.phase,
			ConfigRevision: item.revision, RunMode: item.runMode, Subordinate: subordinate,
			Topology: item.targetTopology, Now: time.Now().UTC(),
			DiagnosticOrigin: p.manager.lifecycle.diagnosticOrigin,
		}
	}
	flowResults, attempts, err := p.rebindFlowReadiness(context.WithoutCancel(ctx), store, requests, targetBinding)
	if err != nil {
		return err
	}
	for index, item := range p.bindings {
		result, flow := flowResults[index]
		var commitErr error
		if !flow {
			result, commitErr = p.manager.lifecycle.commitLifecycleTransition(context.WithoutCancel(ctx), store, requests[index])
		}
		if commitErr != nil {
			return fmt.Errorf("rebind durable topology for %s: %w", item.identity.Description(), commitErr)
		}
		if result.Identity.Normalize() != item.identity || result.RuntimeEpoch != item.epoch ||
			result.Generation != item.generation || result.Phase != item.phase || result.ConfigRevision != item.revision ||
			result.RunMode != item.runMode || !result.Topology.Equal(item.targetTopology) || !result.ProcessBinding.Equal(targetBinding) {
			return fmt.Errorf("rebind durable topology for %s returned conflicting lifecycle evidence", item.identity.Description())
		}
		view, err := p.manager.lifecycle.committedAgentView(context.WithoutCancel(ctx), result)
		if err != nil {
			return fmt.Errorf("observe rebound durable row for %s: %w", item.identity.Description(), err)
		}
		committedViews[index] = view
	}

	p.manager.dynamicFlowReadinessMu.Lock()
	for key, receipt := range attempts {
		active := p.manager.dynamicFlowActiveAttempts[key]
		if active != nil {
			active.receipt = receipt
		}
	}
	p.manager.dynamicFlowReadinessMu.Unlock()
	p.manager.lifecycle.mu.Lock()
	for _, item := range p.bindings {
		cell := p.manager.lifecycle.cells[item.identity]
		if cell != item.cell || cell.view.RuntimeEpoch != item.epoch || cell.view.Generation != item.generation || cell.view.Phase != item.phase ||
			cell.view.ConfigRevision != item.revision || cell.view.RunMode != item.runMode ||
			!cell.view.Topology.Equal(item.currentTopology) || !cell.view.ProcessBinding.Equal(item.currentBinding) {
			p.manager.lifecycle.mu.Unlock()
			return fmt.Errorf("durable topology source-set rebind projection changed for %s", item.identity.Description())
		}
	}
	for index, item := range p.bindings {
		item.cell.view = committedViews[index]
	}
	p.manager.lifecycle.mu.Unlock()
	p.manager.mu.Lock()
	p.manager.staticTopology = p.admission
	p.manager.staticSourceSet = p.plan
	p.manager.mu.Unlock()
	return nil
}

func verifySourceSetDesiredAgents(completePlan runtimeagenttopology.SourceSetPlan, coordinate runtimeagenttopology.SourceCoordinate, actual []runtimeagenttopology.DesiredAgent) error {
	coordinate = coordinate.Normalize()
	sourcePresent := false
	for _, source := range completePlan.Sources {
		if source.Normalize() == coordinate {
			sourcePresent = true
			break
		}
	}
	if !sourcePresent {
		return fmt.Errorf("static topology rooted source %+v is absent from the complete source-set plan", coordinate.RootReference())
	}
	expectedByKey := make(map[string]runtimeagenttopology.DesiredAgent)
	for _, desired := range completePlan.Agents {
		if desired.Source.Normalize() != coordinate {
			continue
		}
		key, err := desired.Key()
		if err != nil {
			return err
		}
		expectedByKey[key] = desired
	}
	if len(expectedByKey) != len(actual) {
		return fmt.Errorf(
			"static declaration topology differs from complete source-set plan: planned=%d declared=%d",
			len(expectedByKey), len(actual),
		)
	}
	for _, desired := range actual {
		key, err := desired.Key()
		if err != nil {
			return err
		}
		expected, ok := expectedByKey[key]
		if !ok || expected.Source.Normalize() != desired.Source.Normalize() || expected.ConfigRevision != desired.ConfigRevision {
			return fmt.Errorf("static declaration %s differs from complete source-set plan", desired.Identity.Description())
		}
	}
	return nil
}

func (am *AgentManager) hydratePersistedAgentExecutions(ctx context.Context) error {
	am.mu.Lock()
	if am.startupAgentsHydrated {
		am.mu.Unlock()
		return errors.New("startup agent executions were already hydrated")
	}
	am.mu.Unlock()
	agents, err := am.store.LoadAgents(ctx)
	if err != nil {
		return fmt.Errorf("reload reconciled agents: %w", err)
	}
	admission, err := am.staticTopologyAdmission()
	if err != nil {
		return err
	}
	sort.SliceStable(agents, func(i, j int) bool { return agents[i].StartedAt.Before(agents[j].StartedAt) })
	for _, rec := range agents {
		if rec.Topology.Equal(admission) {
			if err := am.validatePersistedAgentExecution(rec.Config); err != nil {
				return fmt.Errorf("hydrate reconciled agent %s: %w", rec.Config.ID, err)
			}
		}
	}
	for _, rec := range agents {
		if !rec.Topology.Equal(admission) {
			continue
		}
		identity, err := rec.Config.ConcreteIdentity()
		if err != nil {
			return err
		}
		ownership, err := am.inspectRunExecutionOwnership(ctx, identity.RunID)
		if err != nil {
			return err
		}
		if ownership != RunExecutionOwned {
			continue
		}
		if strings.TrimSpace(rec.Config.ID) == "" {
			return errors.New("persisted agent has no concrete identity")
		}
		if err := am.spawnAgentInternal(ctx, rec, false); err != nil {
			return fmt.Errorf("hydrate reconciled agent %s: %w", rec.Config.ID, err)
		}
	}
	am.mu.Lock()
	am.startupAgentsHydrated = true
	am.mu.Unlock()
	return nil
}

func sourceSetContainsBundle(plan runtimeagenttopology.SourceSetPlan, hash string) bool {
	for _, candidate := range plan.Sources {
		if candidate.BundleHash == hash {
			return true
		}
	}
	return false
}

func (am *AgentManager) resolvedStaticTopologyBlueprints(source semanticview.Source) ([]staticAgentBlueprint, error) {
	return ResolveStaticTopologyBlueprints(AgentManagerOptions{
		ExecutionPosture: am.executionPosture, LLMBackend: am.llmBackend,
		ModelAliases: am.modelAliases, RequireModelResolution: am.requireModelResolution,
	}, source)
}

// ResolveStaticTopologyBlueprints is the runless declaration compiler used by
// startup topology and deployment admission.
func ResolveStaticTopologyBlueprints(options AgentManagerOptions, source semanticview.Source) ([]AgentMaterializationBlueprint, error) {
	ordinary, err := StaticAgentMaterializationBlueprints(source)
	if err != nil {
		return nil, err
	}
	for i := range ordinary {
		if err := resolveAgentModel(&ordinary[i].Config, options.ExecutionPosture, options.LLMBackend, options.ModelAliases, options.RequireModelResolution); err != nil {
			return nil, err
		}
	}
	sort.Slice(ordinary, func(i, j int) bool {
		return runtimeagentidentity.LessPlan(ordinary[i].Identity, ordinary[j].Identity)
	})
	return ordinary, nil
}

// PreRunAgentMaterializationBlueprints returns the resolved declaration plans
// that provider startup validation must inspect before a live run exists.
func (am *AgentManager) PreRunAgentMaterializationBlueprints() ([]AgentMaterializationBlueprint, error) {
	if am == nil {
		return nil, nil
	}
	blueprints, err := staticAgentDeclarationPreflightBlueprints(am.semanticSource)
	if err != nil {
		return nil, err
	}
	for i := range blueprints {
		if err := am.resolveAgentModel(&blueprints[i].Config); err != nil {
			return nil, err
		}
	}
	return blueprints, nil
}

func desiredAgentsFromBlueprints(blueprints []staticAgentBlueprint, coordinate runtimeagenttopology.SourceCoordinate) ([]runtimeagenttopology.DesiredAgent, error) {
	if err := coordinate.Validate(); err != nil {
		return nil, err
	}
	byIdentity := make(map[string]runtimeagenttopology.DesiredAgent, len(blueprints))
	for _, blueprint := range blueprints {
		revision, err := agentConfigPlanRevision(blueprint.Config, blueprint.Identity)
		if err != nil {
			return nil, err
		}
		desired := runtimeagenttopology.DesiredAgent{
			Identity: blueprint.Identity, Source: coordinate, ConfigRevision: revision,
		}
		key, err := desired.Key()
		if err != nil {
			return nil, err
		}
		if previous, ok := byIdentity[key]; ok && previous != desired {
			return nil, fmt.Errorf("static declaration %s compiles to conflicting desired records", blueprint.Identity.Description())
		}
		byIdentity[key] = desired
	}
	out := make([]runtimeagenttopology.DesiredAgent, 0, len(byIdentity))
	for _, desired := range byIdentity {
		out = append(out, desired)
	}
	sort.Slice(out, func(i, j int) bool {
		left, _ := out[i].Key()
		right, _ := out[j].Key()
		return left < right
	})
	return out, nil
}

func desiredAgentsFromRecords(records []PersistedAgent, coordinate runtimeagenttopology.SourceCoordinate) ([]runtimeagenttopology.DesiredAgent, error) {
	if err := coordinate.Validate(); err != nil {
		return nil, err
	}
	out := make([]runtimeagenttopology.DesiredAgent, 0, len(records))
	for _, rec := range records {
		identity, err := rec.Config.ConcreteIdentity()
		if err != nil {
			return nil, err
		}
		plan, err := identity.Plan()
		if err != nil {
			return nil, err
		}
		revision, err := lifecycleConfigRevision(rec)
		if err != nil {
			return nil, err
		}
		out = append(out, runtimeagenttopology.DesiredAgent{
			Identity: plan, Source: coordinate, ConfigRevision: revision,
		})
	}
	return out, nil
}

func (am *AgentManager) commitStaticTopologyReconciliation(ctx context.Context, current PersistedAgent, desired *PersistedAgent, admission runtimeagenttopology.Admission) error {
	store := am.lifecycle.persistence()
	if am.lifecycle == nil || store == nil {
		return errors.New("static topology reconciliation requires generation lifecycle persistence")
	}
	var identitySource PersistedAgent
	if desired != nil {
		identitySource = *desired
	} else {
		identitySource = current
	}
	identity, err := identitySource.Config.ConcreteIdentity()
	if err != nil {
		return err
	}
	operationKind := "reconfigure"
	expectedEpoch := current.LifecycleEpoch
	expectedGeneration := current.LifecycleGeneration
	expectedPhase := current.LifecyclePhase
	if expectedGeneration == 0 && expectedPhase == "" {
		operationKind = "spawn"
	}
	configRevision, err := lifecycleConfigRevision(identitySource)
	if err != nil {
		return err
	}
	targetPhase := AgentLifecycleRegistered
	targetAgent := desired
	plan := runtimesessions.LifecycleMutationPlan{Action: runtimesessions.LifecycleMutationNone}
	if desired == nil {
		operationKind = "teardown"
		targetPhase = AgentLifecycleTerminated
		targetAgent = nil
		plan = runtimesessions.LifecycleMutationPlan{
			Action: runtimesessions.LifecycleMutationTerminateCurrentSet, TerminationReason: runtimesessions.TerminationReasonNormal,
			TerminationDetail: "agent_static_topology_removed",
		}
	} else if expectedGeneration > 0 {
		plan = reconfigureSessionMutationPlan(current.Config, desired.Config)
	}
	if expectedGeneration > 0 && !current.ProcessBinding.IsZero() {
		provider, ok := store.(processExecutionBindingProvider)
		if !ok {
			return errors.New("static topology reconciliation requires process execution binding")
		}
		target, bindingErr := provider.ProcessExecutionBinding()
		if bindingErr != nil {
			return bindingErr
		}
		if !current.ProcessBinding.Equal(target) {
			operationKind = "process_takeover"
			if current.ProcessBinding.SameProcessLease(target) {
				operationKind = "source_set_rebind"
			}
		}
	}
	targetEpoch := runtimebus.CurrentRuntimeEpoch()
	if targetEpoch <= 0 {
		targetEpoch = 1
	}
	targetGeneration := NextLifecycleGeneration(expectedGeneration)
	operationID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{
		"agent-static-topology-reconcile-v1", admission.Authority.Static.SourceSetRevision, operationKind,
		identity.Description(), fmt.Sprint(expectedEpoch), fmt.Sprint(expectedGeneration), string(expectedPhase),
		string(targetPhase), configRevision,
	}, "\x00"))).String()
	requestHash := lifecycleRequestHashForIdentity(identity, admission, operationKind, configRevision, string(targetPhase))
	_, err = am.lifecycle.commitLifecycleTransition(context.WithoutCancel(ctx), store, AgentLifecycleTransition{
		OperationID: operationID, OperationKind: operationKind, RequestHash: requestHash,
		Identity: identity, AgentID: identity.AgentID(), Trigger: "source_reconcile",
		ExpectedEpoch: expectedEpoch, ExpectedGeneration: expectedGeneration, ExpectedPhase: expectedPhase,
		TargetEpoch: targetEpoch, TargetGeneration: targetGeneration, TargetPhase: targetPhase,
		ConfigRevision: configRevision, RunMode: AgentRunModeStopped, Agent: targetAgent,
		Subordinate: plan, Topology: admission, Now: time.Now().UTC(),
	})
	return err
}

// NextLifecycleGeneration is per agent; it is not the process lease generation.
func NextLifecycleGeneration(current uint64) uint64 {
	return current + 1
}
