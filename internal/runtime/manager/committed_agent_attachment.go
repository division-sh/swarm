package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
)

// A paused route can wait for an actor only if its exact durable plan accounts
// for it. In particular a missing agent is not, on its own, a pause consequence.
func (am *AgentManager) validatePausedInboundAgent(ctx context.Context, identity agentidentity.Identity, entityID string, state committedRouteState) error {
	if state == committedRouteReady {
		return nil
	}
	if state == committedRouteLaunching {
		observed, planned, err := am.observeCommittedAgentAttachment(ctx, identity)
		if err != nil || observed && planned {
			return err
		}
		current, _, err := am.lifecycle.committedRouteStateByIdentity(identity)
		if err != nil || current == committedRouteReady {
			return err
		}
	}
	refused := fmt.Errorf("paused inbound agent %s has no matching readiness owner", identity.Description())
	if state != committedRouteAbsent && state != committedRouteMaterializable || am.workflowInstances == nil || identity.Name.Source != agentidentity.NameSourceDeclared {
		return refused
	}
	row, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, identity.RunID, agentReadinessRoute(identity))
	if err != nil {
		return err
	}
	if !found || !row.Pending() || row.AttemptState != "planned" && row.AttemptState != "accepted" {
		return refused
	}
	source, err := am.dynamicFlowRuntimeReadinessSource(ctx)
	if err != nil {
		return err
	}
	if !row.OwningRunSource.Matches(source.fact) {
		return refused
	}
	if err := validateDynamicFlowRuntimeReadinessCallbackSource(row.Plan, source); err != nil {
		return err
	}
	// The native plan decoder binds each declared agent to its exact run and route.
	for _, agent := range row.Plan.Agents {
		if agent.Identity == identity && agent.EntityID == entityID {
			return nil
		}
	}
	return refused
}

func agentReadinessRoute(identity agentidentity.Identity) flowidentity.Route {
	path := identity.Route.InstancePath
	if identity.Route.Presence == agentidentity.RouteRoot {
		path = "."
	}
	return flowidentity.RouteForInstancePath(path)
}

// A persisted delivery can see Continue's live commit before the process has
// restored the flow. Only its exact admitted handoff and owned actor plan may
// use the same attachment owner here; a missing actor alone is not evidence.
func (am *AgentManager) attachContinuedForkAgent(ctx context.Context, identity agentidentity.Identity) error {
	if am.workflowInstances == nil || identity.Name.Source != agentidentity.NameSourceDeclared {
		return nil
	}
	current, err := am.liveForkAttachmentCurrent(ctx, identity.RunID)
	if err != nil || !current {
		return err
	}
	row, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, identity.RunID, agentReadinessRoute(identity))
	if err != nil || !found || !row.Eligible() || !readinessPlanOwnsAgent(row.Plan, identity) {
		return err
	}
	return am.reconcileDynamicFlowRuntimeReadiness(ctx, identity.RunID, row.InstancePath)
}

// awaitsCommittedAttachment reports that the stored plan of the agent's flow
// instance has the agent, and that its attachment has not begun or will be tried
// again. The agent's new route then wakes the deliveries that wait for it.
func (am *AgentManager) awaitsCommittedAttachment(ctx context.Context, identity agentidentity.Identity, entityID string) (bool, error) {
	ownerCtx, _, running := am.lifecycle.runSnapshot()
	if !running || ownerCtx == nil || ownerCtx.Err() != nil || am.workflowInstances == nil || identity.Name.Source != agentidentity.NameSourceDeclared {
		return false, nil
	}
	row, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, identity.RunID, agentReadinessRoute(identity))
	if err != nil || !found || !row.Pending() || row.Phase.Includes(pipeline.FlowAttachmentAgentsRegistered) {
		return false, err
	}
	source, err := am.dynamicFlowRuntimeReadinessSource(ctx)
	if err != nil {
		return false, err
	}
	if !row.OwningRunSource.Matches(source.fact) {
		return false, fmt.Errorf("the run of agent %s belongs to another source than this server", identity.Description())
	}
	if err := validateDynamicFlowRuntimeReadinessCallbackSource(row.Plan, source); err != nil {
		return false, fmt.Errorf("the stored plan of %s doesn't fit this server: %w", row.InstancePath, err)
	}
	for _, agent := range row.Plan.Agents {
		if agent.Identity != identity {
			continue
		}
		if agent.EntityID != entityID {
			return false, fmt.Errorf("the stored plan of %s has agent %s for entity %q, the message for %q", row.InstancePath, identity.Description(), agent.EntityID, entityID)
		}
		return true, nil
	}
	return false, fmt.Errorf("the stored plan of %s has no agent %s", row.InstancePath, identity.Description())
}

// inboundAttachmentRetries reports that the attachment that failed for a stored
// webhook is tried again by this server: its message is accepted, not refused.
// Its steps don't need the attachment, and its agents' deliveries wait for it.
// Another plan stored for the same route, or a run that this server doesn't own,
// says nothing about the committed one: its refusal stays.
func (am *AgentManager) inboundAttachmentRetries(ctx context.Context, committed pipeline.CommittedFlowInstanceActivation, cause error) bool {
	plan := committed.Plan.Readiness
	ownerCtx, _, running := am.lifecycle.runSnapshot()
	if !running || ownerCtx == nil || ownerCtx.Err() != nil || am.bus == nil || bus.OnlyPausedInboundAttachment(ctx, plan.RunID, cause) {
		return false
	}
	hash, err := plan.Hash()
	if err != nil || am.requireRunExecutionOwnership(ctx, plan.RunID) != nil {
		return false
	}
	row, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, plan.RunID, plan.Identity.Route())
	if err != nil || !found || !row.Pending() || row.PlanHash != hash || row.AttemptOrdinal != committed.ReadinessAttemptOrdinal {
		return false
	}
	source, err := am.dynamicFlowRuntimeReadinessSource(ctx)
	if err != nil || !row.OwningRunSource.Matches(source.fact) || validateDynamicFlowRuntimeReadinessCallbackSource(row.Plan, source) != nil {
		return false
	}
	_ = am.bus.LogRuntime(ctx, pipeline.RuntimeLogEntry{
		Level: "error", Component: "agent-manager", Action: "inbound_flow_attachment_failed",
		Failure: failureEnvelope(cause, "agent-manager", "attach_inbound_flow"),
	})
	return true
}

// An observed attachment proves its exact installing census, including whether
// it owns this actor. Missing observation proves neither membership nor absence.
func (am *AgentManager) observeCommittedAgentAttachment(ctx context.Context, identity agentidentity.Identity) (observed, planned bool, err error) {
	ownerCtx, _, running := am.lifecycle.runSnapshot()
	if !running || ownerCtx == nil || ownerCtx.Err() != nil {
		return false, false, nil
	}
	return am.observeInstallingAgentAttachment(ctx, identity, ownerCtx, nil)
}

func (am *AgentManager) acceptedReadinessRegistration(ctx context.Context, identity agentidentity.Identity) (bool, error) {
	attempt := readinessAttemptFromContext(ctx)
	if attempt == nil {
		return false, nil
	}
	ownerCtx, _, _ := am.lifecycle.runSnapshot()
	observed, planned, err := am.observeInstallingAgentAttachment(ctx, identity, ownerCtx, attempt)
	if err != nil {
		return false, &readinessProofReadError{cause: err}
	}
	return observed && planned, err
}

func (am *AgentManager) observeInstallingAgentAttachment(ctx context.Context, identity agentidentity.Identity, ownerCtx context.Context, required *dynamicFlowRuntimeReadinessAttempt) (observed, planned bool, err error) {
	if ownerCtx == nil || ownerCtx.Err() != nil || ctx.Err() != nil {
		return false, false, ctx.Err()
	}
	key, active, executor, receipt, hash := am.agentAttachment(identity, required)
	if active == nil || am.workflowInstances == nil || required != nil && executor != required {
		return false, false, nil
	}
	if err := receipt.Validate(); err != nil {
		return false, false, err
	}
	if receipt.RunID() != key.runID || receipt.InstancePath() != key.instancePath {
		return false, false, errors.New("accepted agent attachment receipt differs from its exact owner")
	}
	provider, ok := am.lifecycle.persistence().(processExecutionBindingProvider)
	if !ok {
		return false, false, errors.New("accepted agent attachment requires its generation binding")
	}
	binding, err := provider.ProcessExecutionBinding()
	if err != nil {
		return false, false, err
	}
	if !receipt.ProcessBinding().Equal(binding) {
		return false, false, pipeline.ErrFlowAttachmentStale
	}
	row, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, key.runID, active.identity.Route)
	if err != nil {
		return false, false, err
	}
	installing, err := installingAgentReadiness(row, found, active, receipt, hash)
	if required != nil && err == nil && found {
		installing = row.Eligible() && row.AttemptState == "accepted" && row.Phase.Valid()
	}
	if err != nil || !installing {
		return false, false, err
	}
	if err := am.workflowInstances.VerifyDynamicFlowRuntimeActivationAttempt(ctx, receipt); err != nil {
		return false, false, err
	}
	// Native verification never runs under the process mutex. Recheck the
	// executor afterwards so retirement/successor handoff cannot lend its wake.
	am.dynamicFlowReadinessMu.Lock()
	defer am.dynamicFlowReadinessMu.Unlock()
	observed = ownerCtx.Err() == nil && am.dynamicFlowActiveAttempts[key] == active && am.dynamicFlowReadinessAttempts[key] == executor &&
		active.receipt == receipt && active.planHash == hash && agentAttachmentMatches(active, executor, required)
	return observed, observed && readinessPlanOwnsAgent(row.Plan, identity), nil
}

func installingAgentReadiness(row pipeline.DynamicFlowRuntimeReadiness, found bool, active *dynamicFlowActiveAttempt, receipt pipeline.DynamicFlowRuntimeActivationAttempt, hash string) (bool, error) {
	if !found || row.Plan.RunID != receipt.RunID() || row.InstancePath != receipt.InstancePath() || row.Plan.Identity.Route() != active.identity.Route ||
		row.PlanHash != hash || row.AttemptOrdinal != receipt.Ordinal() {
		return false, errors.New("accepted agent attachment disagrees with current readiness evidence")
	}
	if !row.Eligible() || row.AttemptState != "accepted" || !row.Phase.Valid() || row.Phase.Includes(pipeline.FlowAttachmentAgentsRegistered) {
		return false, nil
	}
	return true, nil
}

func readinessPlanOwnsAgent(plan pipeline.DynamicFlowRuntimeReadinessPlan, identity agentidentity.Identity) bool {
	for _, expected := range plan.Agents {
		if expected.Identity == identity {
			return true
		}
	}
	return false
}

func (am *AgentManager) agentAttachment(identity agentidentity.Identity, required *dynamicFlowRuntimeReadinessAttempt) (dynamicFlowRuntimeReadinessKey, *dynamicFlowActiveAttempt, *dynamicFlowRuntimeReadinessAttempt, pipeline.DynamicFlowRuntimeActivationAttempt, string) {
	am.dynamicFlowReadinessMu.Lock()
	defer am.dynamicFlowReadinessMu.Unlock()
	for key, active := range am.dynamicFlowActiveAttempts {
		if active == nil || !active.identity.MatchesAgentRoute(identity) {
			continue
		}
		executor := am.dynamicFlowReadinessAttempts[key]
		if agentAttachmentMatches(active, executor, required) {
			return key, active, executor, active.receipt, active.planHash
		}
	}
	return dynamicFlowRuntimeReadinessKey{}, nil, nil, pipeline.DynamicFlowRuntimeActivationAttempt{}, ""
}

func agentAttachmentMatches(active *dynamicFlowActiveAttempt, executor, required *dynamicFlowRuntimeReadinessAttempt) bool {
	if required == nil {
		return agentAttachmentInstalling(active, executor)
	}
	return executor == required && agentAttachmentRetained(active, executor)
}

func agentAttachmentInstalling(active *dynamicFlowActiveAttempt, executor *dynamicFlowRuntimeReadinessAttempt) bool {
	if !agentAttachmentRetained(active, executor) {
		return false
	}
	select {
	case <-executor.retiring:
		return false
	default:
		return true
	}
}

func agentAttachmentRetained(active *dynamicFlowActiveAttempt, executor *dynamicFlowRuntimeReadinessAttempt) bool {
	if active == nil || executor == nil || active.pending != nil || active.complete || active.retiring || active.retirementKind != 0 ||
		active.locallyRetired || executor.successorRequired || executor.acceptedReceipt != active.receipt || executor.planHash != active.planHash {
		return false
	}
	select {
	case <-executor.done:
		return false
	default:
		return true
	}
}
