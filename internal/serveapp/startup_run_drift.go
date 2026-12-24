package serveapp

import (
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/mutationlog"
)

func (p *serveLifecyclePresenter) reportHeldRun(runID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fmt.Fprintf(p.errOut, "error: run %s held: %s\n", runID, mutationlog.StartupHoldReason)
}

func (s *processLifecycleSupervisor) startupRunHeld(id string) bool {
	return s != nil && s.startupHeldRuns.Contains(id)
}
