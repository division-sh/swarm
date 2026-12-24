package runforkexecution

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

func pauseRunWithParking(ctx context.Context, operation *selectedContractOperation, req runcontrol.TransitionRequest, pause func(context.Context, runcontrol.TransitionRequest) (runcontrol.TransitionResult, error)) (result runcontrol.TransitionResult, err error) {
	if operation != nil && operation.runPause() == nil {
		park, err := operation.sealRunForPause(ctx, req.RunID)
		if err != nil {
			return result, err
		}
		defer func() {
			if park != nil && result.Status != runcontrol.StatusPaused {
				operation.releaseRunPause(park)
			}
		}()
	}
	return pause(ctx, req)
}

func (o SelectedContractExecutionOwner) localSelectedOperation(runID string) *selectedContractOperation {
	op := o.retainedSelectedOperation(runID)
	if op == nil {
		return nil
	}
	op.mu.Lock()
	defer op.mu.Unlock()
	if op.retired {
		return nil
	}
	return op
}

func (o SelectedContractExecutionOwner) retainedSelectedOperation(runID string) *selectedContractOperation {
	contexts := o.ports.contexts
	contexts.mu.Lock()
	defer contexts.mu.Unlock()
	for _, entry := range contexts.entries {
		if entry.binding.ForkRunID == runID && entry.retained != nil && !entry.retiring && !entry.closed {
			return entry.operation
		}
	}
	return nil
}

// PausedSelectedContinuation classifies a Continue without admitting work or
// treating a retained activation acknowledgment as an ordinary handoff.
func (o SelectedContractExecutionOwner) PausedSelectedContinuation(ctx context.Context, runID string) (runfork.SelectedForkRecoveryEntry, error) {
	var entry runfork.SelectedForkRecoveryEntry
	var selected *runfork.SelectedForkControlUnsupported
	if err := o.RequireNormalControl(ctx, runID, runfork.ControlRunContinue); !errors.As(err, &selected) {
		return entry, err
	}
	binding, err := o.ports.fork.RequireRunForkSelectedContractBinding(ctx, runID)
	if err != nil {
		return entry, err
	}
	entry = runfork.SelectedForkRecoveryEntry{Binding: binding, BundleHash: binding.TargetRootReference.BundleHash}
	reader, ok := o.ports.fork.(SelectedForkRecoveryInspectionReader)
	if !ok {
		return runfork.SelectedForkRecoveryEntry{}, errors.New("selected Continue requires exact recovery readback")
	}
	read, err := reader.InspectSelectedForkRecovery(ctx, entry)
	if err != nil {
		return runfork.SelectedForkRecoveryEntry{}, err
	}
	if read.RunState != runlifecycle.StatePaused || read.Plan.Disposition != runfork.SelectedForkRecoveryControlOnly ||
		read.Plan.Operation == nil || read.Plan.Operation.Status != runfork.ForkOperationActivated || read.Plan.ExecutionID == "" {
		return runfork.SelectedForkRecoveryEntry{}, selected
	}
	return entry, validateSelectedRecoveryIdentity(read.Plan, entry)
}

// ResumeContinuedSelectedFork consumes the existing durable Continue and then
// resumes the original selected owner, never the ordinary continued-run queue.
func (o SelectedContractExecutionOwner) ResumeContinuedSelectedFork(ctx context.Context, entry runfork.SelectedForkRecoveryEntry, environment SelectedForkRecoveryEnvironment) error {
	capability := environment.AgentRuntime.ProcessCapability
	if err := o.requirePreparationProcess(ctx, capability); err != nil {
		return err
	}
	if operation := o.localSelectedOperation(entry.Binding.ForkRunID); operation != nil {
		if !operation.releaseRunPause(operation.runPause()) {
			return errors.New("continued selected fork has no exact local pause to release")
		}
		return nil
	}
	process, err := capability.Evidence()
	if err != nil {
		return err
	}
	fact, err := admitSelectedRecoverySource(ctx, o.ports.fork, entry)
	if err != nil {
		return err
	}
	ctx = authoractivity.WithScope(correlation.WithSourceArtifactFact(ctx, fact), authoractivity.BundleScope(process.RuntimeInstanceID, entry.BundleHash))
	request := runcontrol.SelectedForkRecoveryRequest{
		Entry: entry, Process: process.LeaseStamp(), Effects: effects.NewRecoveryRequest(time.Now().UTC(), environment.AgentRuntime.ExecutionPosture),
	}
	result, err := o.ports.fork.RecoverSelectedFork(ctx, request)
	for err == nil && len(result.PendingCancellations) != 0 {
		result, err = o.settleRecoveredSelectedCancellations(ctx, request, result, environment, nil)
	}
	if err != nil {
		return err
	}
	if result.Disposition != runfork.SelectedForkRecoveryResume || result.Continuation == nil || result.Continuation.ForkRunStatus != runfork.RunForkLiveStatus {
		return fmt.Errorf("continued selected fork %s has no live selected recovery: %s", entry.Binding.ForkRunID, result.Disposition)
	}
	_, err = o.ResumeRecoveredSelectedFork(ctx, result, SelectedContractExecutionRequest{
		SourceLoader: environment.SourceLoader, AgentRuntime: environment.AgentRuntime,
		LiveContexts: environment.LiveContexts, LiveRuns: environment.LiveRuns, AcquireLiveRuntime: environment.AcquireLiveRuntime,
	})
	return err
}
