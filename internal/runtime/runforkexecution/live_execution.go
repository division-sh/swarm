package runforkexecution

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type sourcePause struct {
	predecessor *runlifecycle.LiveRun
	paused      bool
}

// Preparation must refuse before predecessor retirement. Once execution starts,
// its existing owner handles preparation disposal and transaction revalidation.
func executePreparedLiveFork(ctx context.Context, req SelectedContractExecutionRequest, prepared **PreparedSelectedFork) (out SelectedContractExecutionResult, finalErr error) {
	current := *prepared
	finished := false
	defer func() {
		if !finished && current != nil {
			finalErr = finishPreparedSelectedFork(req, current, &out, finalErr)
		}
	}()
	execute := func(context.Context) error {
		out, finalErr = executePreparedSelectedContractRunFork(ctx, req, current)
		return finalErr
	}
	if req.Recovery != nil {
		_, activated, err := req.Recovery.ActivatedResult()
		if err != nil {
			return out, err
		}
		if activated {
			// The immutable live child is already selected. Recovery only resumes
			// its unfinished selected executor; it never parks or selects again.
			err = execute(ctx)
			return out, err
		}
	}
	if req.LiveRuns == nil || req.LiveContexts == nil {
		return out, errors.New("live fork requires its durable flow selector and runtime contexts")
	}
	var paused sourcePause
	if req.Recovery == nil {
		var err error
		paused, err = pauseSelectedSourceBeforeLiveFork(ctx, req, current)
		if err != nil {
			return out, err
		}
		req.requirePausedSource = paused.paused
		if paused.paused {
			transitionOwner, ok := req.Owner.ports.pipelineObligations.(pipelineobligation.ParentTransitionOwner)
			if !ok {
				return out, errors.New("live fork requires selected-store run transition admission")
			}
			transition, err := transitionOwner.BeginSourceForkTransition(ctx, current.plan.SourceRunID)
			if err != nil {
				return out, err
			}
			defer transition.Done()
			releaseSourceWork, err := joinSelectedSourceWork(ctx, req, current.plan.SourceRunID, paused.predecessor != nil)
			if err != nil {
				return out, err
			}
			defer func() { finalErr = errors.Join(finalErr, releaseSourceWork()) }()
			// Already-admitted work may have published after the first claim drain.
			// Once its occurrence has joined, this second readback closes that cut.
			cutTransition, err := transitionOwner.BeginSourceForkTransition(ctx, current.plan.SourceRunID)
			if err != nil {
				return out, err
			}
			defer cutTransition.Done()
			// A paused source still accepts messages. Only after running work
			// joins, exclude publication from the final cut through activation.
			if !req.liveSelectionHeld {
				defer req.LiveContexts.BeginLiveRunSelection()()
				req.liveSelectionHeld = true
			}
			req = liveForkPostWaitRequest(req, current)
			refreshed, err := req.Owner.refreshPrepared(ctx, req, current)
			if err != nil {
				return out, err
			}
			current = refreshed
			*prepared = current
		}
	}
	live, found, releaseSelection, err := selectLiveForkSource(ctx, &req, current, paused)
	if releaseSelection != nil {
		defer releaseSelection()
	}
	if err != nil {
		return out, err
	}
	if found {
		use, err := acquireSelectedLivePredecessor(ctx, req.LiveContexts, live, current)
		if err != nil {
			return out, err
		}
		var predecessorPaused bool
		if paused.predecessor == nil {
			finishPark, err := req.Owner.sealSelectedLivePredecessor(ctx, live.RunID)
			if err != nil {
				return out, errors.Join(err, use.Done())
			}
			defer func() { finishPark(predecessorPaused || out.Activation.Activated) }()
		}
		finalErr = executeParkedPredecessor(ctx, &req, current, live, use, &predecessorPaused, &finished, &out, execute)
	} else {
		finalErr = execute(ctx)
	}
	finalErr = reconcileLiveForkIfNeeded(ctx, req, out, finalErr)
	return out, finalErr
}

func executeParkedPredecessor(ctx context.Context, req *SelectedContractExecutionRequest, current *PreparedSelectedFork, live runlifecycle.LiveRun, use *runtimepkg.RuntimeContextUse, predecessorPaused, finished *bool, out *SelectedContractExecutionResult, execute func(context.Context) error) (finalErr error) {
	parked, parkCtx := use.Runtime(), use.WorkContext()
	reconcile := func() error { return current.reconcilePredecessor(parked, parkCtx, live.RunID) }
	if live.Source.Matches(current.loadedSource.SourceArtifactFact) {
		releaseUse := sync.OnceValue(use.Done)
		defer func() { finalErr = errors.Join(finalErr, releaseUse()) }()
		req.LiveRuntime = parked
		finalErr = parked.WithParkedLiveRun(parkCtx, live, execute)
		if !out.Activation.Activated {
			out.reconcilePredecessor = reconcile
		}
		*finished = true
		finalErr = finishPreparedSelectedFork(*req, current, out, finalErr)
		finalErr = errors.Join(finalErr, runfork.MarkForkFailureSeat(releaseUse(), runfork.ForkReleaseRuntime))
	} else {
		pauseCtx, release, err := parked.ParkLiveRun(parkCtx, live)
		if err != nil {
			return errors.Join(err, use.Done())
		}
		releaseUse := sync.OnceValue(func() error { release(); return use.Done() })
		defer func() { finalErr = errors.Join(finalErr, releaseUse()) }()
		acquire := req.AcquireLiveRuntime
		alreadyPaused := req.requirePausedSource && live.RunID == current.plan.SourceRunID
		req.AcquireLiveRuntime = func(ctx context.Context, root sourceartifact.RootAdmissionReference) (*runtimepkg.RuntimeContextUse, error) {
			use, sourcePaused, err := pauseLiveSourceAndAcquire(ctx, pauseCtx, parked, live.RunID, alreadyPaused, root, releaseUse, acquire)
			*predecessorPaused = sourcePaused
			return use, err
		}
		finalErr = execute(ctx)
		if !*predecessorPaused && !out.Activation.Activated {
			// Reconciliation needs the attachment lock held by this park.
			// Release the park, but retain the ordinary lease through cleanup.
			release()
			out.reconcilePredecessor = reconcile
		}
		*finished = true
		finalErr = finishPreparedSelectedFork(*req, current, out, finalErr)
		finalErr = errors.Join(finalErr, runfork.MarkForkFailureSeat(releaseUse(), runfork.ForkReleaseRuntime))
	}
	return finalErr
}

func (p *PreparedSelectedFork) reconcilePredecessor(parked *runtimepkg.Runtime, ctx context.Context, runID string) error {
	if p.originalForkOwnerRetired() {
		return nil
	}
	return runfork.MarkForkFailureSeat(parked.ReconcileLiveRun(context.WithoutCancel(ctx), runID), runfork.ForkCheckEarlierWork)
}

func liveForkPostWaitRequest(req SelectedContractExecutionRequest, preview *PreparedSelectedFork) SelectedContractExecutionRequest {
	point := preview.plan.ForkPoint
	if point.Kind == runfork.RunForkPointStateRevision && strings.TrimSpace(req.At) == "" && !req.AtStart &&
		req.fixedPoint == nil && (req.ForkOperation == nil || (req.ForkOperation.ResolvedPoint == nil &&
		req.ForkOperation.ForkEventID == "" && req.ForkOperation.PublicationID == "" && !req.ForkOperation.AtStart)) {
		// The initial plan was only a preview. Resolve now under the source cut
		// fence using the unbound operation; materialization binds that one point.
		return req
	}
	req.fixedPoint = &point
	req.ForkOperation = preview.forkOperation
	return req
}

func reconcileLiveForkIfNeeded(ctx context.Context, req SelectedContractExecutionRequest, out SelectedContractExecutionResult, cause error) error {
	if !out.Activation.Activated || out.liveReconciliationAttempted {
		return cause
	}
	if !req.liveSelectionHeld {
		releaseSelection := req.LiveContexts.BeginLiveRunSelection()
		defer releaseSelection()
	}
	return errors.Join(cause, reconcileCommittedLiveFork(context.WithoutCancel(ctx), req.LiveContexts, out.Materialization.ForkRunID))
}

func acquireSelectedLivePredecessor(ctx context.Context, contexts *runtimepkg.RuntimeContextManager, live runlifecycle.LiveRun, current *PreparedSelectedFork) (*runtimepkg.RuntimeContextUse, error) {
	use, err := acquireLivePredecessor(ctx, contexts, live)
	if err != nil {
		return nil, err
	}
	if live.Source.Matches(current.loadedSource.SourceArtifactFact) && use.Context.RootAdmission.Reference() != current.loadedSource.RootedSource.Admission().Reference() {
		return nil, errors.Join(errors.New("live predecessor has a different admitted root"), use.Done())
	}
	return use, nil
}

func selectLiveForkSource(ctx context.Context, req *SelectedContractExecutionRequest, current *PreparedSelectedFork, paused sourcePause) (runlifecycle.LiveRun, bool, func(), error) {
	scope, err := req.LiveRuns.LoadRunLiveScope(ctx, current.plan.SourceRunID)
	if err != nil {
		return runlifecycle.LiveRun{}, false, nil, err
	}
	if err := scope.Validate(); err != nil {
		return runlifecycle.LiveRun{}, false, nil, err
	}
	live, found, err := req.LiveRuns.LoadLiveRun(ctx, scope)
	if err != nil {
		return runlifecycle.LiveRun{}, false, nil, err
	}
	var releaseSelection func()
	transferred := false
	defer func() {
		if releaseSelection != nil && !transferred {
			releaseSelection()
		}
	}()
	if found && paused.predecessor == nil && !req.liveSelectionHeld {
		releaseSelection = req.LiveContexts.BeginLiveRunSelection()
		req.liveSelectionHeld = true
		live, found, err = req.LiveRuns.LoadLiveRun(ctx, scope)
		if err != nil {
			return runlifecycle.LiveRun{}, false, nil, err
		}
	}
	if paused.predecessor != nil {
		if found {
			return runlifecycle.LiveRun{}, false, nil, fmt.Errorf("live fork source changed after pause: source=%s live=%s", paused.predecessor.RunID, live.RunID)
		}
		live, found = *paused.predecessor, true
	} else if req.Recovery == nil && found && live.RunID == current.plan.SourceRunID {
		return runlifecycle.LiveRun{}, false, nil, fmt.Errorf("paused fork source %s became live before materialization", live.RunID)
	}
	transferred = true
	return live, found, releaseSelection, nil
}

func joinSelectedSourceWork(ctx context.Context, req SelectedContractExecutionRequest, runID string, wasLive bool) (func() error, error) {
	if operation := req.Owner.localSelectedOperation(runID); operation != nil {
		if park := operation.runPause(); park != nil {
			select {
			case <-park.drained:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	use, lookup, availability, err := req.LiveContexts.AcquireRun(ctx, runID)
	if err != nil {
		if use != nil {
			err = errors.Join(err, use.Done())
		}
		return nil, err
	}
	if !lookup.Loaded() {
		if wasLive {
			return nil, errors.New("live fork source runtime was unloaded before its work joined")
		}
		return func() error { return nil }, nil
	}
	if !availability.Available() || use == nil || use.Runtime() == nil {
		missing := &runfork.RefusalError{Name: runfork.RefusalSourceWorkUnavailable, Cause: errors.New("live fork source has no admitted runtime occurrence")}
		if use != nil {
			return nil, errors.Join(missing, use.Done())
		}
		return nil, missing
	}
	occurrence := use.Runtime().WorkOccurrence()
	if occurrence == nil {
		return nil, errors.Join(&runfork.RefusalError{Name: runfork.RefusalSourceWorkUnavailable, Cause: errors.New("live fork source runtime has no work occurrence")}, use.Done())
	}
	if err := use.Done(); err != nil {
		return nil, err
	}
	done, err := occurrence.BeginRunTransition(ctx, runID)
	if err != nil {
		return nil, err
	}
	return func() error { done(); return nil }, nil
}

func pauseSelectedSourceBeforeLiveFork(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork) (sourcePause, error) {
	return pauseLiveForkSource(ctx, req, prepared, true)
}

func pauseLiveForkSource(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork, mayWait bool) (sourcePause, error) {
	control, ok := req.LiveRuns.(runcontrol.Store)
	if !ok {
		return sourcePause{}, errors.New("live fork requires its selected run-control owner")
	}
	sourceID := prepared.plan.SourceRunID
	source := prepared.originalSource.SourceArtifactFact
	if err := source.Validate(); err != nil {
		return sourcePause{}, fmt.Errorf("live fork original source: %w", err)
	}
	scope, err := req.LiveRuns.LoadRunLiveScope(ctx, sourceID)
	if err != nil {
		return sourcePause{}, err
	}
	if err := scope.Validate(); err != nil {
		return sourcePause{}, err
	}
	live, found, err := req.LiveRuns.LoadLiveRun(ctx, scope)
	if err != nil {
		return sourcePause{}, err
	}
	availability, err := req.Owner.ports.fork.LoadRunBundleAvailability(ctx, sourceID)
	if err != nil {
		return sourcePause{}, err
	}
	if !availability.Available() || availability.RunID != sourceID || availability.BundleHash != source.BundleHash() {
		return sourcePause{}, fmt.Errorf("live fork source differs from its exact admitted bundle: %s", availability.DetailString())
	}
	selectedSource := found && live.RunID == sourceID
	pausedLanding := false
	if availability.Status == "paused" {
		landingReader, ok := req.LiveRuns.(runlifecycle.LandingRunReader)
		if !ok {
			return sourcePause{}, errors.New("paused fork source requires its landing-run reader")
		}
		landing, selected, err := landingReader.LoadLandingRun(ctx, scope)
		if err != nil {
			return sourcePause{}, err
		}
		pausedLanding = selected && landing.RunID == sourceID && landing.State == runlifecycle.StatePaused
	}
	if !selectedSource && !pausedLanding {
		// A retained historical source is not the flow's live run to pause.
		return sourcePause{}, nil
	}
	if selectedSource && mayWait {
		if waited, err := req.Owner.waitForLiveSelectedSource(ctx, sourceID); err != nil {
			return sourcePause{}, err
		} else if waited {
			return pauseLiveForkSource(ctx, req, prepared, false)
		}
	}
	return pauseSelectedSourceControl(ctx, req, prepared, control, live, selectedSource, availability)
}

func (o SelectedContractExecutionOwner) waitForLiveSelectedSource(ctx context.Context, runID string) (bool, error) {
	binding, found, err := o.ports.fork.LoadRunForkSelectedContractBinding(ctx, runID)
	if err != nil || !found {
		return false, err
	}
	entry := o.selectedSourceJoin(binding)
	ordinary, availability, err := o.observeOrdinaryHandoff(ctx, runID, binding)
	if err != nil || ordinary {
		return false, err
	}
	if !availability.Available() || availability.RunID != runID || availability.Status != runfork.RunForkLiveStatus ||
		availability.RootReference != binding.TargetRootReference || entry == nil {
		return false, fmt.Errorf("fork source %s has no exact live takeover to wait for", runID)
	}
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-entry.done:
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	ordinary, err = o.ordinaryHandoff(ctx, runID, binding)
	if err != nil {
		return false, err
	}
	if !ordinary {
		return false, fmt.Errorf("fork source %s did not complete its selected takeover", runID)
	}
	return true, nil
}

func (o SelectedContractExecutionOwner) selectedSourceJoin(binding runfork.RunForkSelectedContractBinding) *selectedForkContext {
	contexts := o.ports.contexts
	contexts.mu.Lock()
	defer contexts.mu.Unlock()
	for _, entry := range contexts.entries {
		if !entry.retiring && !entry.closed && entry.binding.ForkRunID == binding.ForkRunID && entry.binding.BindingID == binding.BindingID {
			return entry
		}
	}
	return nil
}

func pauseSelectedSourceControl(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork, control runcontrol.Store, live runlifecycle.LiveRun, selectedSource bool, availability runbundle.Availability) (result sourcePause, finalErr error) {
	sourceID := prepared.plan.SourceRunID
	source := prepared.originalSource.SourceArtifactFact
	ctx = correlation.WithRunID(correlation.WithSourceArtifactFact(ctx, source), sourceID)
	if scope, present := authoractivity.ScopeFromContext(ctx); present && scope.Kind == authoractivity.ScopeBundle {
		ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(scope.RuntimeInstanceID, source.BundleHash()))
	}
	parked, err := control.RunDispatchParked(ctx, sourceID)
	if err != nil {
		return sourcePause{}, fmt.Errorf("read live fork source control: %w", err)
	}
	if parked {
		if availability.Status != "paused" {
			return sourcePause{}, fmt.Errorf("live fork source changed during paused readback: run=%s status=%s", sourceID, availability.Status)
		}
		result := sourcePause{paused: true}
		if selectedSource {
			result.predecessor = &live
		}
		return result, nil
	}
	if !selectedSource {
		return sourcePause{}, fmt.Errorf("retained paused fork source %s lacks its admitted paused control", sourceID)
	}
	if availability.Status != "running" && availability.Status != "live" {
		return sourcePause{}, fmt.Errorf("live fork source is not pausable: run=%s status=%s", sourceID, availability.Status)
	}
	use, lookup, admitted, err := req.LiveContexts.AcquireRun(ctx, sourceID)
	if err != nil {
		return sourcePause{}, errors.Join(err, use.Done())
	}
	if !lookup.Loaded() || !admitted.Available() || use == nil || use.Runtime() == nil ||
		!use.Context.SourceArtifactFact.Matches(source) || admitted.RootReference != availability.RootReference {
		return sourcePause{}, errors.Join(errors.New("live fork source requires its original admitted runtime"), use.Done())
	}
	defer func() { finalErr = errors.Join(finalErr, use.Done()) }()
	pauseCtx := correlation.WithRunID(correlation.WithSourceArtifactFact(use.WorkContext(), source), sourceID)
	err = req.Owner.pauseSelectedPredecessor(pauseCtx, req.LiveContexts, control, sourceID)
	if err != nil {
		return sourcePause{}, err
	}
	parked, err = control.RunDispatchParked(pauseCtx, sourceID)
	if err != nil {
		return sourcePause{}, fmt.Errorf("read paused fork source control: %w", err)
	}
	availability, err = req.Owner.ports.fork.LoadRunBundleAvailability(pauseCtx, sourceID)
	if err != nil {
		return sourcePause{}, fmt.Errorf("read paused fork source availability: %w", err)
	}
	if !parked || availability.Status != "paused" || availability.BundleHash != source.BundleHash() {
		return sourcePause{}, fmt.Errorf("live fork source changed during pause readback: %s", availability.DetailString())
	}
	return sourcePause{predecessor: &live, paused: true}, nil
}

func (o SelectedContractExecutionOwner) pauseSelectedPredecessor(ctx context.Context, contexts *runtimepkg.RuntimeContextManager, control runcontrol.Store, runID string) error {
	operation := o.retainedSelectedOperation(runID)
	if operation != nil {
		releaseSelection := contexts.BeginLiveRunSelection()
		defer releaseSelection()
		operation = o.retainedSelectedOperation(runID)
	}
	_, err := pauseRunWithParking(ctx, operation, runcontrol.TransitionRequest{
		RunID: runID, Reason: "fork_live_switch", ControlledBy: "run.fork",
	}, runcontrol.NewController(control, nil, runcontrol.Options{}).Pause)
	return err
}

// The caller holds live selection custody. A refused switch returns this park;
// a durable pause leaves it with the original operation until Continue or Stop.
func (o SelectedContractExecutionOwner) sealSelectedLivePredecessor(ctx context.Context, runID string) (func(bool), error) {
	operation := o.retainedSelectedOperation(runID)
	if operation == nil {
		return func(bool) {}, nil
	}
	park, err := operation.sealRunForPause(ctx, runID)
	if err != nil {
		return nil, err
	}
	if park == nil {
		return func(bool) {}, nil
	}
	select {
	case <-park.drained:
		if err := ctx.Err(); err != nil {
			operation.releaseRunPause(park)
			return nil, err
		}
		return func(paused bool) {
			if !paused {
				operation.releaseRunPause(park)
			}
		}, nil
	case <-ctx.Done():
		operation.releaseRunPause(park)
		return nil, ctx.Err()
	}
}

func pauseLiveSourceAndAcquire(ctx, pauseCtx context.Context, parked *runtimepkg.Runtime, runID string, alreadyPaused bool, root sourceartifact.RootAdmissionReference, release func() error, acquire func(context.Context, sourceartifact.RootAdmissionReference) (*runtimepkg.RuntimeContextUse, error)) (*runtimepkg.RuntimeContextUse, bool, error) {
	if acquire == nil || parked.RunControl == nil {
		return nil, false, errors.New("bundle swap requires its existing runtime and run-control owners")
	}
	paused := false
	if alreadyPaused {
		var err error
		paused, err = parked.RunControl.QueueableRunDispatchParked(pauseCtx, runID)
		if err := forkPausedReadRefusal(paused, err); err != nil {
			return nil, paused, err
		}
	} else {
		// A different live predecessor still takes its original pause at handoff.
		result, err := parked.RunControl.Pause(pauseCtx, runcontrol.TransitionRequest{RunID: runID, Reason: "fork bundle swap", ControlledBy: "run.fork"})
		paused = result.Status == runcontrol.StatusPaused
		if err != nil {
			return nil, paused, err
		}
	}
	if err := release(); err != nil {
		return nil, paused, err
	}
	use, err := acquire(ctx, root)
	return use, paused, err
}

func forkPausedReadRefusal(paused bool, err error) error {
	if err != nil {
		var unavailable *runlifecycle.SourceArtifactUnavailableError
		if errors.As(err, &unavailable) {
			return fmt.Errorf("%s: %w", runbundle.CodeBundleUnavailable, err)
		}
		var records *runlifecycle.DispatchRecordsError
		if errors.As(err, &records) {
			return err
		}
		return &runfork.RefusalError{Name: runfork.RefusalPauseReadFailed, Cause: err}
	}
	if !paused {
		return &runfork.RefusalError{Name: runfork.RefusalSourceNoLongerPaused, Cause: errors.New("fork source continued before bundle swap")}
	}
	return nil
}

func acquireLivePredecessor(ctx context.Context, contexts *runtimepkg.RuntimeContextManager, live runlifecycle.LiveRun) (*runtimepkg.RuntimeContextUse, error) {
	use, lookup, availability, err := contexts.AcquireRun(ctx, live.RunID)
	if err != nil {
		if use != nil {
			err = errors.Join(err, use.Done())
		}
		return nil, err
	}
	if !lookup.Loaded() || !availability.Available() || use == nil || use.Runtime() == nil || !use.Context.SourceArtifactFact.Matches(live.Source) || use.Context.RootAdmission.Reference() != availability.RootReference {
		var cleanupErr error
		if use != nil {
			cleanupErr = use.Done()
		}
		return nil, errors.Join(cleanupErr, errors.New("live predecessor requires its exact admitted runtime"))
	}
	return use, nil
}

func reconcileCommittedLiveFork(ctx context.Context, contexts *runtimepkg.RuntimeContextManager, runID string) error {
	use, lookup, _, err := contexts.AcquireRun(ctx, runID)
	if err == nil && (use == nil || !lookup.Loaded()) {
		err = errors.New("committed live fork requires its current ordinary runtime")
	}
	if err == nil {
		err = use.Runtime().ReconcileAcknowledgedLiveFork(use.WorkContext(), runID)
	}
	if use != nil {
		err = errors.Join(err, use.Done())
	}
	return err
}

func (c selectedContractForkLocalRuntimeContainer) activatePrepared(p *PreparedSelectedFork, req SelectedContractExecutionRequest, result SelectedContractExecutionResult, diagnostic error) (SelectedContractExecutionResult, error) {
	c.diagnostics.add(diagnostic)
	if req.LiveRuntime == nil && req.AcquireLiveRuntime == nil {
		return result, errors.New("fork activation requires its ordinarily admitted live target")
	}
	return c.activateLive(p, req, result)
}

// Activation commits before the first business publication. The already
// attached, process-owned selected executor settles the initial cut afterward.
func (c selectedContractForkLocalRuntimeContainer) activateLive(p *PreparedSelectedFork, req SelectedContractExecutionRequest, result SelectedContractExecutionResult) (out SelectedContractExecutionResult, finalErr error) {
	out, finalErr = c.activateLiveHandoff(p, req, result)
	if out.Activation.Activated {
		c.RetainActivated(p, finalErr)
	} else {
		finalErr = runfork.MarkForkFailureSeat(finalErr, runfork.ForkActivateChild)
	}
	return out, finalErr
}

func (c selectedContractForkLocalRuntimeContainer) activateLiveHandoff(p *PreparedSelectedFork, req SelectedContractExecutionRequest, result SelectedContractExecutionResult) (out SelectedContractExecutionResult, finalErr error) {
	out = result
	target, use, err := p.acquireOrdinaryLiveTarget(req)
	if use != nil {
		defer func() { finalErr = errors.Join(finalErr, use.Done()) }()
	}
	if err != nil {
		return out, err
	}
	req.LiveRuntime = target
	ordinaryGrant, err := req.LiveRuntime.CurrentStartupGrant()
	if err != nil {
		return out, err
	}
	evidence, err := ordinaryGrant.Evidence()
	if err != nil {
		return out, err
	}
	ctx := startupownership.WithGenerationGrantEvidence(p.operation.Context(), evidence)
	ctx = effects.WithAuthority(ctx, c.authority)
	var releasePredecessorPark func()
	if !req.liveSelectionHeld {
		releaseSelection := req.LiveContexts.BeginLiveRunSelection()
		defer func() {
			if releaseSelection != nil {
				releaseSelection()
			}
		}()
		scope, err := req.LiveRuns.LoadRunLiveScope(ctx, p.plan.SourceRunID)
		if err != nil {
			return out, err
		}
		live, found, err := req.LiveRuns.LoadLiveRun(ctx, scope)
		if err != nil {
			return out, err
		}
		if found {
			use, err := acquireLivePredecessor(p.operation.Context(), req.LiveContexts, live)
			if err != nil {
				return out, err
			}
			finishPark, err := p.owner.sealSelectedLivePredecessor(ctx, live.RunID)
			if err != nil {
				return out, errors.Join(err, use.Done())
			}
			defer func() { finishPark(out.Activation.Activated) }()
			parked, parkCtx := use.Runtime(), use.WorkContext()
			_, release, err := parked.ParkLiveRun(parkCtx, live)
			if err != nil {
				return out, errors.Join(err, use.Done())
			}
			releasePredecessorPark = sync.OnceFunc(release)
			defer func() {
				releasePredecessorPark()
				if !out.Activation.Activated {
					// Keep the exact selection and ordinary lease through cleanup.
					done := releaseSelection
					releaseSelection = nil
					out.reconcilePredecessor = func() error { return p.reconcilePredecessor(parked, parkCtx, live.RunID) }
					out.releaseLatePredecessor = func() error {
						defer done()
						return use.Done()
					}
					return
				}
				finalErr = errors.Join(finalErr, use.Done())
			}()
		}
	}
	process, err := p.agentRuntime.Options.ProcessCapability.Evidence()
	if err != nil {
		return out, err
	}
	activation, err := c.activate(ctx, runfork.RunForkSelectedContractExecutionActivateRequest{
		OriginalRootAdmission:   p.originalSource.RootedSource.Admission(),
		Process:                 process.LeaseStamp(),
		OrdinaryGenerationGrant: ordinaryGrant,
		InheritedSchedules:      p.readiness, ForkOperation: p.forkOperation, DataPins: result.Materialization.DataPins,
		ExecutionSource: p.loadedSource.Source, ForkRunID: result.Materialization.ForkRunID,
		AllowedSourceEventIDs: selectedContractExecutionFrontierEventIDs(p.frontier.FrontierEvents),
		FrontierAdmission:     p.frontier, RouteTopology: p.routeTopology, RecipientPlanning: *p.model.RecipientPlanning,
	})
	out.Activation = activation
	if refusal := c.checkLiveHandoff(ctx, p, req.LiveContexts, &out, err); refusal != nil {
		return out, refusal
	}
	return out, err
}

func (c selectedContractForkLocalRuntimeContainer) finishLiveSelectedWork(transferred *bool, cut runfork.SelectedLiveOwedCut) (finalErr error) {
	contexts, prepared := c.attachment.liveHandoff, c.req.Prepared
	if prepared == nil || contexts == nil {
		return errors.New("activated selected work lacks its ordinary handoff owner")
	}
	releaseSelection, err := c.acquireUnpausedSelection(contexts)
	if err != nil {
		return err
	}
	defer releaseSelection()
	if err := c.attachment.ctx.Err(); err != nil {
		return err
	}
	// Acquire the committed child's loaded runtime, not a caller's released
	// lease or the pre-activation callback that can replace the source set.
	work, cancel := context.WithCancelCause(context.Background())
	stop := context.AfterFunc(c.attachment.ctx, func() { cancel(context.Cause(c.attachment.ctx)) })
	defer func() { stop(); cancel(nil) }()
	use, lookup, _, err := contexts.AcquireRun(work, c.req.ForkRunID)
	defer func() { finalErr = errors.Join(finalErr, use.Done()) }()
	if err != nil {
		return err
	}
	if !lookup.Loaded() || use == nil || use.Runtime() == nil ||
		!use.Context.SourceArtifactFact.Matches(prepared.loadedSource.SourceArtifactFact) ||
		use.Context.RootAdmission.Reference() != prepared.loadedSource.RootedSource.Admission().Reference() {
		return errors.New("final live handoff requires its exact admitted child runtime")
	}
	target := use.Runtime()
	grant, err := target.CurrentStartupGrant()
	if err != nil {
		return err
	}
	evidence, err := grant.Evidence()
	if err != nil {
		return err
	}
	ctx := effects.WithAuthority(startupownership.WithGenerationGrantEvidence(use.WorkContext(), evidence), c.authority)
	ctx = correlation.WithRunID(ctx, c.req.ForkRunID)
	*transferred, err = c.ports.fork.FinishActivatedSelectedFork(ctx, c.authority, grant, cut, c.req.LoadedSource.Source)
	if !*transferred {
		if err != nil {
			return err
		}
		return errors.New("live handoff was not acknowledged")
	}
	c.req.Operation.recordHandoff(c.req.ForkRunID)
	return errors.Join(err, target.ReconcileAcknowledgedLiveFork(use.WorkContext(), c.req.ForkRunID))
}

func (c selectedContractForkLocalRuntimeContainer) acquireUnpausedSelection(contexts *runtimepkg.RuntimeContextManager) (func(), error) {
	for {
		release := contexts.BeginLiveRunSelection()
		park := c.req.Operation.runPause()
		if park == nil {
			return release, nil
		}
		release()
		select {
		case <-park.resume:
		case <-c.attachment.ctx.Done():
			return nil, c.attachment.ctx.Err()
		}
	}
}

func (c selectedContractForkLocalRuntimeContainer) checkLiveHandoff(ctx context.Context, p *PreparedSelectedFork, contexts *runtimepkg.RuntimeContextManager, out *SelectedContractExecutionResult, activationErr error) error {
	if !out.Activation.Activated {
		out.handoffUnacknowledged = true
		return cmp.Or(activationErr, errors.New("native activation returned no result"))
	}
	c.attachment.liveHandoff = contexts
	out.liveReconciliationAttempted = true
	if p.forkOperation == nil {
		return nil
	}
	record, found, _, err := p.owner.observeSelectedForkOperation(ctx, *p.forkOperation, p.operation)
	if !activatedForkOperationObserved(record, found, err) {
		return errors.Join(activationErr, err, errors.New("acknowledged live handoff lacks its exact immutable operation result"))
	}
	out.ExecutedEventCount = selectedForkRecordedOutcome(record).ExecutedEventCount
	return nil
}

func activatedForkOperationObserved(record runfork.ForkOperationRecord, found bool, err error) bool {
	return err == nil && found && record.Status == runfork.ForkOperationActivated
}

func (p *PreparedSelectedFork) acquireOrdinaryLiveTarget(req SelectedContractExecutionRequest) (*runtimepkg.Runtime, *runtimepkg.RuntimeContextUse, error) {
	if req.LiveRuntime != nil {
		if req.LiveRuntime.Bus == nil {
			return nil, nil, errors.New("live fork target requires its compiled source admission")
		}
		admitted, err := req.LiveRuntime.Bus.AdmitSourceArtifactFact(p.operation.Context())
		if err != nil {
			return nil, nil, err
		}
		root, present, err := correlation.RootAdmissionFromContext(admitted)
		if err != nil || !present || root.Reference() != p.loadedSource.RootedSource.Admission().Reference() {
			return nil, nil, errors.Join(err, errors.New("live fork target has a different admitted root"))
		}
		return req.LiveRuntime, nil, nil
	}
	use, err := req.AcquireLiveRuntime(p.operation.Context(), p.loadedSource.RootedSource.Admission().Reference())
	if err != nil {
		return nil, use, err
	}
	if use == nil || use.Runtime() == nil || !use.Context.SourceArtifactFact.Matches(p.loadedSource.SourceArtifactFact) || use.Context.RootAdmission.Reference() != p.loadedSource.RootedSource.Admission().Reference() {
		return nil, use, errors.New("live fork requires its exact ordinarily admitted target")
	}
	return use.Runtime(), use, nil
}

func (c selectedContractForkLocalRuntimeContainer) joinLiveSelectedWork(continuations *deliverycontinuation.Coordinator) error {
	timeout := c.req.AgentRuntime.Options.QuiescenceTimeout
	if timeout <= 0 {
		timeout = selectedContractAgentRuntimeDefaultQuiescenceTimeout
	}
	op := c.req.Operation
	announce := sync.OnceFunc(func() {
		diaglog.ProcessLog(diaglog.LevelInfo, "run_fork", fmt.Sprintf("Fork %s is still finishing the work it took over from its source run. New messages to it are stored and wait until then.", c.req.ForkRunID))
	})
	for {
		if err := op.waitForRunContinue(c.attachment.ctx); err != nil {
			return err
		}
		sealed, err := c.sealQuietLiveSelectedWork(c.attachment.ctx, continuations, timeout, announce)
		if err != nil || sealed {
			return err
		}
	}
}

func (c selectedContractForkLocalRuntimeContainer) sealQuietLiveSelectedWork(ctx context.Context, continuations *deliverycontinuation.Coordinator, period time.Duration, announce func()) (bool, error) {
	op, runtime := c.req.Operation, c.attachment.runtime
	budget, emptyRetried := period, false
	for {
		look, err := runtime.beginDecisionLook(ctx)
		if err != nil {
			return false, err
		}
		expiry := worklifetime.NewWorkWaitCause(context.DeadlineExceeded)
		bounded, cancel := context.WithDeadlineCause(look.ctx, look.started.Add(budget), expiry)
		stamp, err := runtime.waitForSelectedQuiet(bounded, continuations)
		op.mu.Lock()
		runtime.mu.Lock()
		runtime.decisionLook = nil
		parked := op.parked != nil
		interrupted := !look.interrupted.IsZero()
		end := context.Cause(bounded)
		sealed := err == nil && !parked && !interrupted && end == nil && ctx.Err() == nil && continuations.SealQuietSelectedScans(stamp)
		if sealed {
			runtime.decisionSealed = true
			runtime.controlContext = nil
		}
		runtime.mu.Unlock()
		op.mu.Unlock()
		cancel()
		look.cancel(nil)
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if interrupted && end != expiry && ownSelectedWaitEnd(err, look.interruption) {
			// The command owns its time from admission through dispatch.
			budget -= look.interrupted.Sub(look.started)
			continue
		}
		if end == expiry && ownSelectedWaitEnd(err, expiry) {
			if parked {
				return false, nil
			}
			empty := !op.selected.HasTransientWork()
			if empty && emptyRetried {
				return false, errors.Join(err, expiry)
			}
			emptyRetried, budget = empty, period
			announce()
			continue
		}
		if err != nil {
			return false, err
		}
		if parked || sealed {
			return sealed, nil
		}
		// An open but non-running receiver needs a fresh complete pass, not
		// a tight loop or a self-wake of the deferred session delivery.
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(min(20*time.Millisecond, time.Until(look.started.Add(budget)))):
		}
		budget -= time.Since(look.started)
	}
}

func (r *selectedContractAgentRuntime) waitForSelectedQuiet(ctx context.Context, continuations *deliverycontinuation.Coordinator) (uint64, error) {
	err := continuations.Synchronize(ctx)
	stamp := continuations.SelectedScanStamp()
	if err != nil {
		if err == ctx.Err() {
			err = worklifetime.WaitContextError(ctx)
		}
		return stamp, err
	}
	if err = continuations.WaitForSelectedProviderRecovery(ctx); err != nil {
		return stamp, err
	}
	return stamp, r.WaitForQuiescence(ctx, r.bus)
}

func ownSelectedWaitEnd(err, end error) bool {
	return err == nil || failures.OnlyBranches(err, func(branch error) bool { return branch == end })
}
