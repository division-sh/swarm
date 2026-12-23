package serveapp

import (
	"context"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/selected"
)

func holdDriftedStartupRuns(ctx context.Context, stores *selected.Owner, capability startupownership.ProcessCapability, presenter *serveLifecyclePresenter) (mutationlog.StartupRunHolds, error) {
	drift, err := stores.InspectStartupRunDrift(ctx, capability)
	if err != nil {
		return mutationlog.StartupRunHolds{}, err
	}
	var ids []string
	for _, item := range drift {
		run := item.Run
		if item.Ordinary && run.Status != runcontrol.StatusPaused {
			state, err := stores.RuntimeDeps().RunControlStore.PauseRunControlOutcome(ctx, runcontrol.TransitionRequest{RunID: run.RunID})
			if err != nil {
				return mutationlog.StartupRunHolds{}, fmt.Errorf("pause drifted run %s: %w", run.RunID, err)
			}
			if !state.Acknowledged || state.State.RunID != run.RunID || state.State.Status != runcontrol.StatusPaused || state.State.BundleHash != run.BundleHash {
				return mutationlog.StartupRunHolds{}, fmt.Errorf("pause of drifted run %s lacks exact commit acknowledgement", run.RunID)
			}
		}
		ids = append(ids, run.RunID)
		presenter.reportHeldRun(run.RunID)
	}
	return mutationlog.NewStartupRunHolds(ids), nil
}

func (p *serveLifecyclePresenter) reportHeldRun(runID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.errOut, "error: run %s held: %s\n", runID, mutationlog.StartupHoldReason)
}

func (s *processLifecycleSupervisor) startupRunHeld(id string) bool {
	return s != nil && s.startupHeldRuns.Contains(id)
}
