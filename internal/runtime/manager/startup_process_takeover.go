package manager

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimesessions "github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/google/uuid"
)

type processExecutionBindingProvider interface {
	ProcessExecutionBinding() (ProcessExecutionBinding, error)
}

// RebindLifecycleExecutionForStartup advances every lifecycle cell belonging
// to this bundle coordinate onto the exact current process generation grant.
func (am *AgentManager) RebindLifecycleExecutionForStartup(ctx context.Context) error {
	if am == nil || am.lifecycle == nil {
		return nil
	}
	store := am.lifecycle.persistence()
	provider, ok := store.(processExecutionBindingProvider)
	if !ok {
		return errors.New("startup lifecycle persistence does not expose process execution binding")
	}
	target, err := provider.ProcessExecutionBinding()
	if err != nil {
		return fmt.Errorf("load startup process execution binding: %w", err)
	}
	if err := target.Validate(); err != nil {
		return err
	}
	if am.roles.LifecycleCensus == nil {
		return errors.New("startup lifecycle persistence does not expose the durable lifecycle cell census")
	}
	states, err := am.roles.LifecycleCensus.ListDurableAgentLifecycleStates(ctx)
	if err != nil {
		return fmt.Errorf("list durable lifecycle cells for process takeover: %w", err)
	}
	sort.Slice(states, func(i, j int) bool {
		leftKey, _ := states[i].Identity.Fingerprint()
		rightKey, _ := states[j].Identity.Fingerprint()
		return leftKey < rightKey
	})
	for _, state := range states {
		identity := state.Identity.Normalize()
		if err := identity.Validate(); err != nil {
			return fmt.Errorf("durable lifecycle census identity is invalid: %w", err)
		}
		current := state.ProcessBinding
		if err := current.Validate(); err != nil {
			return fmt.Errorf("persisted lifecycle process binding for %s is invalid: %w", identity.Description(), err)
		}
		if strings.TrimSpace(current.BundleHash) != strings.TrimSpace(target.BundleHash) {
			continue
		}
		var applicable bool
		if reader, ok := store.(interface {
			ObserveStartupRunSource(context.Context, string) (bool, error)
		}); ok {
			applicable, err = reader.ObserveStartupRunSource(ctx, identity.RunID)
		} else {
			var ownership RunExecutionOwnership
			ownership, err = am.inspectRunExecutionOwnership(ctx, identity.RunID)
			applicable = ownership == RunExecutionOwned
		}
		if err != nil {
			return err
		}
		if !applicable {
			continue
		}
		if current.Equal(target) {
			continue
		}
		deferToReadiness, err := am.deferStartupTakeoverToReadiness(ctx, state, target)
		if err != nil {
			return fmt.Errorf("inspect stored readiness for %s: %w", identity.Description(), err)
		}
		if deferToReadiness {
			continue
		}
		if err := am.takeOverForStartup(ctx, store, identity, state, target); err != nil {
			return err
		}
	}
	return nil
}

func (am *AgentManager) deferStartupTakeoverToReadiness(ctx context.Context, state AgentLifecycleState, target ProcessExecutionBinding) (bool, error) {
	// The ordinary startup grant cannot restamp a selected declaration.
	// Its admitted readiness successor owns the handoff under the row lock.
	if state.Topology.Authority.Kind == agenttopology.AuthoritySelectedForkDeclarationPlan {
		return true, nil
	}
	// A previous start can publish its plan before it replaces the actors. The
	// source reconciler, not a takeover of the old topology, owns that transition.
	// A plan of the same files is another one when the model or provider changed.
	if state.Topology.Authority.Kind != agenttopology.AuthorityFlowReadinessPlan || am.workflowInstances == nil {
		return false, nil
	}
	if err := state.Topology.Validate(); err != nil {
		return false, err
	}
	owner := state.Topology.Authority.Readiness
	item, found, err := am.workflowInstances.LoadDynamicFlowRuntimeReadiness(ctx, owner.RunID, flowidentity.RouteForInstancePath(owner.InstancePath))
	if err != nil {
		return false, err
	}
	if !found || !item.Eligible() || item.OwningRunSource.BundleHash() != target.BundleHash {
		return false, nil
	}
	flow, err := item.Plan.FlowIdentity()
	if err != nil {
		return false, err
	}
	if flow.Route.InstancePath != owner.InstancePath || !flow.MatchesAgentRoute(state.Identity) {
		return false, errors.New("stored readiness does not own the lifecycle identity")
	}
	return item.Plan.BundleHash != target.BundleHash || item.PlanHash != owner.PlanFingerprint, nil
}

// takeOverForStartup takes a cell over. An open call of an ended run that can't
// be settled is named and left, and is no reason to refuse the start.
func (am *AgentManager) takeOverForStartup(ctx context.Context, store AgentLifecyclePersistence, identity runtimeagentidentity.Identity, state AgentLifecycleState, target ProcessExecutionBinding) error {
	err := am.lifecycle.commitProcessTakeover(ctx, store, identity, state, target)
	if am.leaveEndedRunCall(err) {
		return nil
	}
	return err
}

// leaveEndedRunCall names a run that has ended and whose open call the start
// can't settle, and leaves that call. The other runs aren't kept out by it.
func (am *AgentManager) leaveEndedRunCall(err error) bool {
	var ended *runtimeeffects.EndedRunRecoveryError
	if !errors.As(err, &ended) {
		return false
	}
	if !slices.Contains(am.startupLeftCalls, ended.AttemptID) {
		am.startupLeftCalls = append(am.startupLeftCalls, ended.AttemptID)
		diaglog.ProcessLog(diaglog.LevelError, "startup-recovery",
			fmt.Sprintf("Run %s has ended, but its open call %s can't be settled: %v. The start goes on without it", ended.RunID, ended.AttemptID, ended.Err),
			"run_id", ended.RunID, "attempt_id", ended.AttemptID)
	}
	return true
}

func (c *agentLifecycleCoordinator) commitProcessTakeover(
	ctx context.Context,
	store AgentLifecyclePersistence,
	identity runtimeagentidentity.Identity,
	state AgentLifecycleState,
	target ProcessExecutionBinding,
) error {
	if state.RuntimeEpoch == int64(^uint64(0)>>1) || state.Generation == ^uint64(0) {
		return fmt.Errorf("lifecycle takeover generation exhausted for %s", identity.Description())
	}
	subordinate, planHash, err := normalizedLifecycleSubordinate(runtimesessions.LifecycleMutationPlan{})
	if err != nil {
		return err
	}
	identityKey, err := identity.Fingerprint()
	if err != nil {
		return err
	}
	operationID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.Join([]string{
		"agent-process-takeover-v1", target.GenerationGrantID, identityKey,
		state.ProcessBinding.GenerationGrantID, fmt.Sprint(state.RuntimeEpoch),
		fmt.Sprint(state.Generation), string(state.Phase), state.ConfigRevision,
	}, "\x00"))).String()
	requestHash := lifecycleRequestHashForIdentity(identity, state.Topology,
		"process_takeover", state.ConfigRevision, planHash,
		state.ProcessBinding.ProcessAuthorityID, state.ProcessBinding.ProcessBootID,
		target.ProcessAuthorityID, target.ProcessBootID, target.GenerationGrantID,
	)
	now := time.Now().UTC()
	result, err := c.commitLifecycleTransition(context.WithoutCancel(ctx), store, AgentLifecycleTransition{
		OperationID: operationID, OperationKind: "process_takeover", RequestHash: requestHash,
		Identity: identity, AgentID: identity.AgentID(), Trigger: "process_takeover",
		ExpectedEpoch: state.RuntimeEpoch, ExpectedGeneration: state.Generation, ExpectedPhase: state.Phase,
		TargetEpoch: state.RuntimeEpoch + 1, TargetGeneration: state.Generation + 1, TargetPhase: state.Phase,
		ConfigRevision: state.ConfigRevision, RunMode: state.RunMode, Subordinate: subordinate,
		Topology: state.Topology, Now: now,
	})
	if err != nil {
		return fmt.Errorf("take over lifecycle execution for %s: %w", identity.Description(), err)
	}
	if result.Identity.Normalize() != identity.Normalize() || result.PreviousEpoch != state.RuntimeEpoch ||
		result.PreviousGeneration != state.Generation || result.PreviousPhase != state.Phase ||
		result.RuntimeEpoch != state.RuntimeEpoch+1 || result.Generation != state.Generation+1 ||
		result.Phase != state.Phase || result.ConfigRevision != state.ConfigRevision ||
		result.RunMode != state.RunMode || !result.Topology.Equal(state.Topology) ||
		!result.ProcessBinding.Equal(target) {
		return fmt.Errorf("lifecycle takeover returned conflicting evidence for %s", identity.Description())
	}
	return nil
}
