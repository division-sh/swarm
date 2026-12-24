package runforkexecution

import (
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/runfork"
)

type freshForkFailure struct {
	runID     string
	container *selectedContractForkLocalRuntimeContainer
	cause     error
}

func finishPreparedSelectedFork(req SelectedContractExecutionRequest, p *PreparedSelectedFork, out *SelectedContractExecutionResult, cause error) error {
	if cause != nil && req.Recovery == nil && p.forkOperation != nil && out.Materialization.ForkRunID != "" && !out.Activation.Activated {
		p.bindMu.Lock()
		if !p.closed && !p.operation.stopOwnsDisposition() {
			p.pendingFreshFailure = &freshForkFailure{out.Materialization.ForkRunID, out.failureContainer, cause}
		}
		p.bindMu.Unlock()
	}
	out.failureContainer = nil
	return errors.Join(cause, req.Owner.completePreparation(p))
}

// Keep the admitted preparation until the child has joined and its outcome
// has been read. The caller's cancellation is not a disposition.
func (p *PreparedSelectedFork) settleFreshFailure(pending *freshForkFailure) error {
	if p.operation.stopOwnsDisposition() || p.originalForkOwnerRetired() {
		return nil
	}
	ctx, err := p.cleanupContext()
	if err != nil {
		return err
	}
	store := p.owner.ports.fork
	readCtx, cancel := runfork.OutcomeReadback(ctx)
	record, found, err := store.LoadForkOperationByID(readCtx, p.forkOperation.OperationID)
	cancel()
	if err != nil {
		return err
	}
	if !found || record.ForkRunID != pending.runID {
		return errors.New("failed fork outcome lacks its exact child")
	}
	if err := validateObservedSelectedForkOperation(record, *p.forkOperation); err != nil {
		return err
	}
	switch record.Status {
	case runfork.ForkOperationActivated, runfork.ForkOperationFailed:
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
	return p.settleConstructionFailure(ctx, store, pending.runID, runfork.NewPreactivationFailure(pending.cause), false)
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
