package manager

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/failures"
)

// ParkLiveRun joins process-local attempts without terminalizing the retained
// instances. Its release ends the existing attachment exclusion.
func (am *AgentManager) ParkLiveRun(ctx context.Context, runID string) (_ func(), result error) {
	if am == nil || runID == "" {
		return nil, errors.New("run handoff requires its Manager and exact run")
	}
	am.dynamicFlowRetirementMu.Lock()
	am.dynamicFlowAttachmentMu.Lock()
	release := sync.OnceFunc(func() {
		am.dynamicFlowAttachmentMu.Unlock()
		am.dynamicFlowRetirementMu.Unlock()
	})
	defer func() {
		if result != nil {
			release()
		}
	}()
	am.dynamicFlowReadinessMu.Lock()
	var keys []dynamicFlowRuntimeReadinessKey
	for key := range am.dynamicFlowActiveAttempts {
		if key.runID == runID {
			keys = append(keys, key)
		}
	}
	am.dynamicFlowReadinessMu.Unlock()
	sort.Slice(keys, func(i, j int) bool { return keys[i].instancePath < keys[j].instancePath })
	for _, key := range keys {
		lease, err := am.beginWork(ctx, "park live flow for handoff")
		if err != nil {
			return nil, err
		}
		retirement := &preparedFlowTopologyRetirement{manager: am, lease: lease}
		if err := am.retireCurrentDynamicFlowActiveAttempt(ctx, key, retirement, flowActivationProcessRetirement); err != nil {
			return nil, errors.Join(err, retirement.abort())
		}
	}
	return release, nil
}

func (am *AgentManager) ReconcileLiveRun(ctx context.Context, runID string) error {
	if am == nil || runID == "" {
		return errors.New("live reconciliation requires its exact Manager and run")
	}
	ctx = correlation.WithRunID(ctx, runID)
	if err := am.ReconcileDynamicFlowRuntimeReadinessPlansForRun(ctx, time.Now().UTC()); err != nil {
		return err
	}
	source, err := am.dynamicFlowRuntimeReadinessSource(ctx)
	if err != nil {
		return err
	}
	projection, err := am.InspectDynamicFlowRuntimeReadinessForSource(ctx, source.fact)
	if err != nil {
		return err
	}
	var result error
	for _, item := range append(projection.CurrentPending, projection.CurrentCompleted...) {
		if item.Plan.RunID == runID && item.Eligible() {
			result = errors.Join(result, am.reconcileDynamicFlowRuntimeReadiness(ctx, runID, item.InstancePath))
		}
	}
	return result
}

// ReconcileContinuedForkAttachment restores the live fork's exact topology
// before the Continue owner releases queued work. Neither a paused run nor a
// selected execution grant can pass the native live handoff check.
func (am *AgentManager) ReconcileContinuedForkAttachment(ctx context.Context, runID string) error {
	current, err := am.liveForkAttachmentCurrent(ctx, runID)
	if err != nil || !current {
		return err
	}
	return am.ReconcileLiveRun(ctx, runID)
}

func (am *AgentManager) liveForkAttachmentCurrent(ctx context.Context, runID string) (bool, error) {
	am.mu.RLock()
	ordinary := am.receiverExecution.Kind() == eventreceiver.ExecutionNormal
	am.mu.RUnlock()
	if !ordinary {
		return false, nil
	}
	reader, ok := am.lifecycle.persistence().(interface {
		InspectLiveForkReconciliation(context.Context, string) (bool, error)
	})
	if !ok {
		return false, nil
	}
	current, err := reader.InspectLiveForkReconciliation(ctx, runID)
	if failures.OnlyBranches(err, func(cause error) bool { return errors.Is(cause, ErrRunExecutionNotOwned) }) {
		return false, nil
	}
	return current, err
}
