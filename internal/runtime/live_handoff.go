package runtime

import (
	"context"
	"errors"
	"sync"

	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
)

func (rt *Runtime) WithParkedLiveRun(ctx context.Context, live runlifecycle.LiveRun, commit func(context.Context) error) error {
	if rt == nil || rt.Manager == nil || rt.Bus == nil || commit == nil {
		return errors.New("live switch requires its loaded runtime, Manager and pipeline owner")
	}
	parkCtx, release, err := rt.ParkLiveRun(ctx, live)
	if err != nil {
		return err
	}
	defer release()
	return commit(parkCtx)
}

func (rt *Runtime) ParkLiveRun(ctx context.Context, live runlifecycle.LiveRun) (context.Context, func(), error) {
	if rt == nil || rt.Manager == nil || rt.Bus == nil {
		return nil, nil, errors.New("live switch requires its loaded runtime, Manager and pipeline owner")
	}
	if !live.Source.Matches(rt.Options.SourceArtifactFact) || live.Scope.Validate() != nil {
		return nil, nil, errors.New("live predecessor differs from its loaded source or flow")
	}
	grant, err := rt.CurrentStartupGrantEvidence()
	if err != nil {
		return nil, nil, err
	}
	ctx = startupownership.WithGenerationGrantEvidence(ctx, grant)
	ctx = correlation.WithSourceArtifactFact(ctx, live.Source)
	ctx = correlation.WithRuntimeInstanceID(ctx, rt.Options.RuntimeInstanceID)
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(rt.Options.RuntimeInstanceID, live.Source.BundleHash()))
	transition, err := rt.Bus.BeginRunStop(ctx, live.RunID)
	if err != nil {
		return nil, nil, err
	}
	release, err := rt.Manager.ParkLiveRun(ctx, live.RunID)
	if err != nil {
		transition.Done()
		return nil, nil, err
	}
	return ctx, sync.OnceFunc(func() { release(); transition.Done() }), nil
}

func (rt *Runtime) ReconcileLiveRun(ctx context.Context, runID string) error {
	if rt == nil || rt.Manager == nil || rt.Bus == nil {
		return errors.New("live reconciliation requires its ordinary runtime")
	}
	ctx, err := rt.runWakeupContext(ctx, runID)
	if err != nil {
		return err
	}
	if err := rt.Manager.ReconcileLiveRun(ctx, runID); err != nil {
		return err
	}
	if rt.GenericSchedules != nil {
		if err := rt.GenericSchedules.ReconcileRunWakeups(ctx, runID); err != nil {
			return err
		}
	}
	if rt.Pipeline != nil {
		if err := rt.Pipeline.RestoreWorkflowTimers(ctx); err != nil {
			return err
		}
	}
	_, err = rt.Bus.ReleaseRunQueue(ctx, runID, 200)
	return err
}

func (rt *Runtime) ReconcileContinuedForkAttachment(ctx context.Context, runID string) error {
	ctx, err := rt.runWakeupContext(ctx, runID)
	if err != nil {
		return err
	}
	return rt.Manager.ReconcileContinuedForkAttachment(ctx, runID)
}

// ReconcileContinuedRunWakeups re-arms the exact durable cursor after a paused
// run's queued work has been released by its existing Continue owner.
func (rt *Runtime) ReconcileContinuedRunWakeups(ctx context.Context, runID string) error {
	if rt == nil {
		return errors.New("continued run wakeups require their loaded runtime")
	}
	ctx, err := rt.runWakeupContext(ctx, runID)
	if err != nil {
		return err
	}
	if rt.GenericSchedules != nil {
		if err := rt.GenericSchedules.ReconcileRunWakeups(ctx, runID); err != nil {
			return err
		}
	}
	if rt.Pipeline != nil {
		return rt.Pipeline.RestoreWorkflowTimers(ctx)
	}
	return nil
}

func (rt *Runtime) runWakeupContext(ctx context.Context, runID string) (context.Context, error) {
	grant, err := rt.CurrentStartupGrantEvidence()
	if err != nil {
		return nil, err
	}
	ctx = startupownership.WithGenerationGrantEvidence(ctx, grant)
	ctx = rt.authorActivityContext(ctx)
	return correlation.WithRunID(ctx, runID), nil
}

// The caller holds the context owner's selection exclusion through reconciliation.
func (rt *Runtime) ReconcileAcknowledgedLiveFork(ctx context.Context, runID string) error {
	ctx = correlation.WithRunID(rt.authorActivityContext(ctx), runID)
	rt.lifecycleMu.Lock()
	grant := rt.startupGrant
	rt.lifecycleMu.Unlock()
	reader, ok := grant.(interface {
		InspectLiveForkReconciliation(context.Context, string) (bool, error)
	})
	if !ok {
		return errors.New("live fork reconciliation requires its current generation owner")
	}
	current, err := reader.InspectLiveForkReconciliation(ctx, runID)
	if err != nil || !current {
		return err
	}
	if probe := rt.Options.TestLifecycleProbe; probe != nil {
		probe.NotifyLifecycle(ctx, lifecycleprobe.Signal{Kind: lifecycleprobe.LiveForkHandoffCommitted, EventID: runID})
	}
	if rt.workOccurrence != nil && rt.workOccurrence.DispatchClosed() {
		return nil
	}
	if err := rt.ReconcileLiveRun(ctx, runID); err != nil {
		return err
	}
	if rt.Pipeline != nil {
		rt.Pipeline.WakeHumanTaskExpiry()
	}
	return nil
}
