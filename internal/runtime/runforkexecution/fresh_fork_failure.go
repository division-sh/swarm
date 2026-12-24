package runforkexecution

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/runfork"
)

type freshForkFailure struct {
	runID        string
	container    *selectedContractForkLocalRuntimeContainer
	cause        error
	confirmed    bool
	reconcile    func() error
	reconcileErr error
}

func finishPreparedSelectedFork(req SelectedContractExecutionRequest, p *PreparedSelectedFork, out *SelectedContractExecutionResult, cause error) error {
	var pending *freshForkFailure
	if cause != nil && req.Recovery == nil && p.forkOperation != nil && out.Materialization.ForkRunID != "" && !out.Activation.Activated {
		p.bindMu.Lock()
		if !p.closed && !p.operation.stopOwnsDisposition() {
			pending = &freshForkFailure{runID: out.Materialization.ForkRunID, container: out.failureContainer, cause: cause, reconcile: out.reconcilePredecessor}
			p.pendingFreshFailure = pending
		}
		p.bindMu.Unlock()
	}
	out.failureContainer = nil
	reconcile := out.reconcilePredecessor
	out.reconcilePredecessor = nil
	dispositionErr := req.Owner.completePreparation(p)
	p.bindMu.Lock()
	clean := p.cleanupComplete
	confirmed := pending != nil && pending.confirmed
	if pending != nil {
		// A later cleanup attempt cannot borrow this caller's runtime lease.
		pending.reconcile = nil
		cause = errors.Join(cause, pending.reconcileErr)
	}
	p.bindMu.Unlock()
	if pending == nil && clean && reconcile != nil {
		cause = errors.Join(cause, reconcile())
	}
	if out.handoffUnacknowledged && !confirmed {
		cause = errors.Join(cause, errors.New("live handoff was not acknowledged; selected work remains recoverable"))
	}
	if release := out.releaseLatePredecessor; release != nil {
		out.releaseLatePredecessor = nil
		dispositionErr = errors.Join(dispositionErr, release())
	}
	return errors.Join(cause, dispositionErr)
}

// Keep the admitted preparation until the child has joined and its outcome
// has been read. The caller's cancellation is not a disposition.
func (p *PreparedSelectedFork) settleFreshFailure(pending *freshForkFailure) error {
	if p.operation.stopOwnsDisposition() || p.originalForkOwnerRetired() {
		return nil
	}
	// The selected runtime has joined. Reconcile only now, before recording
	// the joined cause while the process still owns the preparation.
	if pending.reconcile != nil {
		pending.reconcileErr = pending.reconcile()
		pending.reconcile = nil
		pending.cause = errors.Join(pending.cause, pending.reconcileErr)
	}
	ctx, err := p.cleanupContext()
	if err != nil {
		return err
	}
	store := p.owner.ports.fork
	record, err := p.readFreshFailureOutcome(ctx, pending.runID)
	if err != nil {
		return err
	}
	switch record.Status {
	case runfork.ForkOperationActivated, runfork.ForkOperationFailed:
		pending.confirmed = true
		return nil
	case runfork.ForkOperationMaterialized:
	default:
		return fmt.Errorf("cannot end selected fork with %s outcome", record.Status)
	}
	if pending.container != nil {
		acknowledged, err := pending.container.failJoined(ctx, pending.cause)
		if !acknowledged {
			return errors.Join(errors.New("failed selected executor close was not acknowledged"), err)
		}
		// Reports from a committed executor close don't undo that close.
		pending.container = nil
	}
	err = p.settleConstructionFailure(ctx, store, pending.runID, runfork.NewPreactivationFailure(pending.cause), false)
	stored, readErr := p.readFreshFailureOutcome(ctx, pending.runID)
	if readErr == nil {
		pending.confirmed = stored.Status == runfork.ForkOperationFailed || stored.Status == runfork.ForkOperationActivated
		if !pending.confirmed && err == nil {
			readErr = errors.New("fork ending has no confirmed durable outcome")
		}
	}
	return errors.Join(err, readErr)
}

func (p *PreparedSelectedFork) readFreshFailureOutcome(ctx context.Context, child string) (runfork.ForkOperationRecord, error) {
	readCtx, cancel := runfork.OutcomeReadback(ctx)
	defer cancel()
	record, found, err := p.owner.ports.fork.LoadForkOperationByID(readCtx, p.forkOperation.OperationID)
	if err != nil {
		return record, err
	}
	if !found || record.ForkRunID != child {
		return record, errors.New("failed fork outcome lacks its exact child")
	}
	return record, validateObservedSelectedForkOperation(record, *p.forkOperation)
}

func (p *PreparedSelectedFork) originalForkOwnerRetired() bool {
	if p.operation.process.Retired() {
		return true
	}
	// Serve retires the process's selected owner before joining the process.
	contexts := p.owner.ports.contexts
	contexts.mu.Lock()
	defer contexts.mu.Unlock()
	return contexts.retired
}
