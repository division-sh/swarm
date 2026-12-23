package serveapp

import (
	"context"

	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

// Select only would-create scopes. A retaining reset supplies no reader because
// its current landings are about to be deleted; replacement keeps them.
func (c serveRuntimeBundleContext) checkLandingPrices(ctx context.Context, landings runlifecycle.LandingRunReader) error {
	scopes, err := c.runtime.PlanLiveFlowScopes()
	if err != nil {
		return err
	}
	rooted, err := c.loaded.bundle.RootedSource()
	if err != nil {
		return err
	}
	for _, scope := range scopes {
		if landings != nil {
			_, found, err := landings.LoadLandingRun(ctx, scope)
			if err != nil {
				return err
			}
			if found {
				continue
			}
		}
		if err := c.runtime.SourcePrices().Check(rooted.Admission().Reference(), scope.FlowPath); err != nil {
			return err
		}
	}
	return nil
}
