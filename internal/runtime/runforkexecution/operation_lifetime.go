package runforkexecution

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
)

// selectedContractOperation keeps the process responsible for preparation and
// committed work until activation and failure disposition have both settled.
// It is used synchronously by the direct and staged selected execution owners.
type selectedContractOperation struct {
	mu            sync.Mutex
	finishMu      sync.Mutex
	retireMu      sync.Mutex
	retired       bool
	stopRequested bool
	handedOffRun  string
	process       *worklifetime.Process
	preparation   *worklifetime.Lease
	preparing     context.Context
	owned         context.Context
	grantIssuance context.Context
	cancel        context.CancelCauseFunc
	cancelOwned   context.CancelCauseFunc
	stop          func()
	selected      *worklifetime.SelectedForkOccurrence
	use           *worklifetime.Lease
	parked        *selectedRunPark
	wakeDelivery  func()
}

type selectedOperationContextKey struct{}

type selectedRunPark struct {
	release func()
	drained <-chan struct{}
	resume  chan struct{}
}

func (o *selectedContractOperation) recordHandoff(runID string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.retired && o.selected != nil && o.selected.Identity().RunID == runID {
		o.handedOffRun = runID
	}
}

func (o *selectedContractOperation) sealRunForPause(ctx context.Context, runID string) (*selectedRunPark, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A refork can keep this pointer while Close retires the old owner.
	// Only an acknowledged transfer of this run makes the park unnecessary.
	if runID != "" && o.handedOffRun == runID && !o.stopRequested && !o.process.Retired() {
		return nil, nil
	}
	if o.retired || o.selected == nil {
		return nil, worklifetime.ErrRetired
	}
	if o.selected.Identity().RunID != runID {
		return nil, errors.New("selected pause requires its exact run")
	}
	if o.parked != nil {
		return nil, errors.New("selected run already holds its pause")
	}
	release, drained, err := o.selected.ParkRun(ctx)
	if err != nil {
		return nil, err
	}
	o.parked = &selectedRunPark{release: release, drained: drained, resume: make(chan struct{})}
	return o.parked, nil
}

func (o *selectedContractOperation) releaseRunPause(park *selectedRunPark) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if park == nil || park != o.parked || o.retired {
		return false
	}
	o.releaseRunPauseLocked()
	if o.wakeDelivery != nil {
		o.wakeDelivery()
	}
	return true
}

func (o *selectedContractOperation) runPause() *selectedRunPark {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.parked
}

func (o *selectedContractOperation) waitForRunContinue(ctx context.Context) error {
	for park := o.runPause(); park != nil; park = o.runPause() {
		select {
		case <-park.resume:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}

func (o *selectedContractOperation) releaseRunPauseLocked() {
	if o.parked != nil {
		o.parked.release()
		close(o.parked.resume)
		o.parked = nil
	}
}

func beginSelectedContractOperation(ctx context.Context) (*selectedContractOperation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	process, ok := worklifetime.ProcessFromContext(ctx)
	if !ok {
		return nil, errors.New("selected-contract operation requires its process work owner")
	}
	// Client cancellation governs pre-commit work. Once committed, the process
	// owns disposition even if the client has stopped waiting.
	lease, err := process.Begin(context.WithoutCancel(ctx))
	if err != nil {
		return nil, fmt.Errorf("admit selected-contract operation: %w", err)
	}
	preparing, cancel := context.WithCancelCause(ctx)
	owned, cancelOwned := context.WithCancelCause(lease.Context())
	bridgeDone := make(chan struct{})
	stop := context.AfterFunc(lease.Context(), func() {
		defer close(bridgeDone)
		cancel(context.Cause(lease.Context()))
	})
	stopAndJoin := func() {
		if !stop() {
			<-bridgeDone
		}
	}
	op := &selectedContractOperation{process: process, preparation: lease, cancel: cancel, cancelOwned: cancelOwned, stop: stopAndJoin}
	op.preparing = context.WithValue(preparing, selectedOperationContextKey{}, op)
	op.owned = context.WithValue(owned, selectedOperationContextKey{}, op)
	op.grantIssuance = op.owned
	return op, nil
}

func (o *selectedContractOperation) PreparationContext() context.Context { return o.preparing }

func (o *selectedContractOperation) Context() context.Context {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.use != nil {
		return o.use.Context()
	}
	return o.owned
}

func (o *selectedContractOperation) Bind(identity worklifetime.SelectedForkIdentity) error {
	if o == nil {
		return errors.New("selected-contract binding requires an admitted operation")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.retired {
		return worklifetime.ErrRetired
	}
	if o.preparation == nil {
		return errors.New("selected-contract binding requires an admitted operation")
	}
	if o.selected != nil {
		return errors.New("selected-contract operation is already bound")
	}
	selected, err := o.process.NewSelectedFork(o.owned, identity)
	if err != nil {
		return err
	}
	o.selected = selected
	// This lease owns orchestration, not dispatched work. Quiescence must be
	// able to join transient execution without waiting for its own caller.
	o.use, err = selected.BeginStanding(o.owned)
	return err
}

func (o *selectedContractOperation) Finish() error {
	if o == nil {
		return nil
	}
	o.finishMu.Lock()
	defer o.finishMu.Unlock()
	if o.stop != nil {
		o.stop()
		o.stop = nil
		o.cancel(nil)
	}
	err := o.retireSelected()
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.preparation != nil {
		o.cancelOwned(nil)
		err = o.preparation.Done()
		o.preparation = nil
	}
	return err
}

func (o *selectedContractOperation) retireSelected() error {
	if o == nil {
		return nil
	}
	o.retireMu.Lock()
	defer o.retireMu.Unlock()
	o.mu.Lock()
	o.retired = true
	use, selected := o.use, o.selected
	o.use = nil
	o.mu.Unlock()
	var err error
	if use != nil {
		err = use.Done()
	}
	if selected != nil {
		if joinErr := selected.RetireAndWait(context.Background()); joinErr != nil {
			return errors.Join(err, joinErr)
		}
		o.mu.Lock()
		o.selected = nil
		o.mu.Unlock()
	}
	return err
}

// Retire can race exact binding, but never adopts or cancels a successor. It
// does not wait for orchestration: that caller still owns failure disposition.
func (o *selectedContractOperation) Retire() {
	o.retire(false)
}

func (o *selectedContractOperation) retireForStop() {
	o.retire(true)
}

func (o *selectedContractOperation) retireForShutdown() {
	o.mu.Lock()
	defer o.mu.Unlock()
	// A stale lookup must not treat withdrawal of the whole owner as
	// ordinary disposal after a successful handoff.
	o.handedOffRun = ""
	o.retireLocked(false)
}

func (o *selectedContractOperation) retire(stop bool) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.retireLocked(stop)
}

func (o *selectedContractOperation) retireLocked(stop bool) {
	o.retired = true
	o.stopRequested = o.stopRequested || stop
	o.cancel(worklifetime.ErrRetired)
	o.cancelOwned(worklifetime.ErrRetired)
	o.selected.Retire()
	o.releaseRunPauseLocked()
}

func selectedStopOwnsDisposition(ctx context.Context) bool {
	op, ok := ctx.Value(selectedOperationContextKey{}).(*selectedContractOperation)
	if !ok {
		return false
	}
	return op.stopOwnsDisposition()
}

func (o *selectedContractOperation) stopOwnsDisposition() bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stopRequested
}

func (o *selectedContractOperation) releaseOrchestration() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.retired || o.selected == nil || o.use == nil {
		return errors.New("selected context handoff requires its accepted bound operation")
	}
	if err := o.use.Done(); err != nil {
		return err
	}
	o.use = nil
	return nil
}

func (o *selectedContractOperation) beginRetainedExecution() (*worklifetime.Lease, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.retired || o.selected == nil || o.use == nil {
		return nil, errors.New("selected execution requires its accepted bound operation")
	}
	// The orchestration lease ends at acknowledgment. Execution must instead
	// descend from the exact process-owned operation, never the request lease.
	return o.selected.BeginStanding(o.owned)
}
