package runforkexecution

import (
	"context"
	"errors"
	"runtime"

	"github.com/division-sh/swarm/internal/runtime/diaglog"
)

type SelectedForkFailureDiagnostic struct {
	RunID, ExecutionID, EventID, EventType string
	Cause                                  error
	pcs                                    [129]uintptr
	n                                      int
}

func (d SelectedForkFailureDiagnostic) ReportingPCs() []uintptr { return d.pcs[:d.n] }

func (d SelectedForkFailureDiagnostic) Summary() string {
	return "Fork landing " + d.RunID + " failed."
}

func (d *SelectedForkFailureDiagnostic) capture(eventID, eventType string) {
	if d != nil && d.n == 0 {
		d.EventID, d.EventType = eventID, eventType
		d.n = runtime.Callers(2, d.pcs[:])
	}
}

type selectedForkExecutionFailure struct {
	container  selectedContractForkLocalRuntimeContainer
	cause      error
	diagnostic *SelectedForkFailureDiagnostic
}

type selectedForkFailureReport struct {
	diagnostic SelectedForkFailureDiagnostic
	sink       func(SelectedForkFailureDiagnostic)
}

func (p *PreparedSelectedFork) retainExecutionFailure(container selectedContractForkLocalRuntimeContainer, cause error) {
	diagnostic := container.failureDiagnostic
	if diagnostic == nil && container.req.AgentRuntime.Options.FailureDiagnostic != nil {
		diagnostic = &SelectedForkFailureDiagnostic{}
	}
	diagnostic.capture("", "")
	if diagnostic != nil {
		diagnostic.RunID, diagnostic.ExecutionID = container.req.ForkRunID, container.proof.RuntimeExecutionID
		diagnostic.Cause = cause
	}
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	p.pendingExecutionFailure = &selectedForkExecutionFailure{container: container, cause: cause, diagnostic: diagnostic}
}

// Runtime work is already joined. Keep preparation possession until the exact
// failure mutation is acknowledged; only an unfinished disposition is retried.
func (p *PreparedSelectedFork) settleExecutionFailure() (*selectedForkFailureReport, error) {
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	pending := p.pendingExecutionFailure
	if pending == nil {
		return nil, nil
	}
	var report *selectedForkFailureReport
	ctx := pending.container.failureDispositionContext(context.WithoutCancel(p.operation.preparation.Context()))
	if p.operation.stopOwnsDisposition() {
		// The accepted stop owns the child's terminal outcome, not this executor.
		acknowledged, err := pending.container.Fail(ctx, context.Canceled)
		if !acknowledged {
			return nil, err
		}
	} else {
		acknowledged, unclassified, err := pending.container.FailActivated(ctx, pending.cause)
		if !acknowledged {
			return nil, errors.Join(errors.New("selected execution failure disposition remains unacknowledged"), err)
		}
		pending.container.diagnostics.add(err)
		report = &selectedForkFailureReport{diagnostic: SelectedForkFailureDiagnostic{RunID: pending.container.req.ForkRunID}}
		if unclassified && pending.diagnostic != nil {
			report.diagnostic = *pending.diagnostic
			report.sink = pending.container.req.AgentRuntime.Options.FailureDiagnostic
		}
	}
	p.pendingExecutionFailure = nil
	return report, nil
}

func (r *selectedForkFailureReport) emit() {
	if r == nil {
		return
	}
	defer func() { _ = recover() }()
	if r.sink == nil {
		diaglog.ProcessLog(diaglog.LevelError, "run_fork", r.diagnostic.Summary())
		return
	}
	r.sink(r.diagnostic)
}
