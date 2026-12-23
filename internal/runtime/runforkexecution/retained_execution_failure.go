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
func (p *PreparedSelectedFork) settleExecutionFailure() error {
	p.failureMu.Lock()
	var report *SelectedForkFailureDiagnostic
	var sink func(SelectedForkFailureDiagnostic)
	pending := p.pendingExecutionFailure
	defer func() {
		p.failureMu.Unlock()
		if report != nil {
			go reportSelectedForkFailure(sink, *report)
		}
	}()
	if pending == nil {
		return nil
	}
	ctx := pending.container.failureDispositionContext(context.WithoutCancel(p.operation.preparation.Context()))
	if p.operation.stopOwnsDisposition() {
		// The accepted stop owns the child's terminal outcome, not this executor.
		acknowledged, err := pending.container.Fail(ctx, context.Canceled)
		if !acknowledged {
			return err
		}
	} else {
		acknowledged, unclassified, err := pending.container.FailActivated(ctx, pending.cause)
		if !acknowledged {
			return errors.Join(errors.New("selected execution failure disposition remains unacknowledged"), err)
		}
		pending.container.diagnostics.add(err)
		report = &SelectedForkFailureDiagnostic{RunID: pending.container.req.ForkRunID}
		if unclassified && pending.diagnostic != nil {
			report = pending.diagnostic
			sink = pending.container.req.AgentRuntime.Options.FailureDiagnostic
		}
	}
	p.pendingExecutionFailure = nil
	return nil
}

func reportSelectedForkFailure(sink func(SelectedForkFailureDiagnostic), diagnostic SelectedForkFailureDiagnostic) {
	defer func() { _ = recover() }()
	if sink == nil {
		diaglog.ProcessLog(diaglog.LevelError, "run_fork", diagnostic.Summary())
		return
	}
	sink(diagnostic)
}
