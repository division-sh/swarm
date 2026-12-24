package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

// SelectedDecisionCardControl joins one control turn to the child's existing
// execution occurrence. Native consumers still reprove the grant in their TX.
type SelectedDecisionCardControl struct {
	ctx      context.Context
	pipeline *pipeline.PipelineCoordinator
	lease    *worklifetime.Lease
	cancel   func()
	finish   func()
	once     sync.Once
	err      error
}

func (u *SelectedDecisionCardControl) WorkContext() context.Context { return u.ctx }

func (u *SelectedDecisionCardControl) Close() error {
	u.once.Do(func() {
		u.cancel()
		u.err = u.lease.Done()
		if u.finish != nil {
			u.finish()
		}
	})
	return u.err
}

// Startup must join before controls can start work, but dispatch may itself
// wait for a control. Retirement and this handoff share the runtime mutex.
func (r *selectedContractAgentRuntime) publishDecisionControlReadiness(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.decisionSealed || r.cancelExecution == nil || ctx.Err() != nil {
		return worklifetime.ErrRetired
	}
	r.controlContext = ctx
	return nil
}

func (o SelectedContractExecutionOwner) AcquireSelectedDecisionCardControl(ctx context.Context, runID string, operation runfork.SelectedControl) (*SelectedDecisionCardControl, bool, error) {
	if ctx == nil {
		return nil, false, fmt.Errorf("decision control requires its caller")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if !operation.IsDecisionCardControl() {
		return nil, false, fmt.Errorf("decision control requires a mailbox mutation")
	}
	ports, err := o.require()
	if err != nil {
		return nil, false, err
	}
	binding, exists, err := ports.fork.LoadRunForkSelectedContractBinding(ctx, runID)
	if err != nil {
		return nil, exists, err
	}
	if !exists {
		admission, _ := managedexecution.FromContext(ctx)
		return nil, false, runfork.RequireDecisionControlForBinding(runID, operation, binding, false, admission)
	}
	if ordinary, err := o.ordinaryHandoff(ctx, runID, binding); err != nil || ordinary {
		return nil, false, err
	}
	use, err := o.acquireDecisionControl(ctx, binding, operation)
	if _, refused := err.(*runfork.SelectedForkControlUnsupported); refused {
		// Ordinary ownership may commit and remove the selected context between reads.
		if ordinary, readErr := o.ordinaryHandoff(ctx, runID, binding); readErr != nil || ordinary {
			return nil, false, readErr
		}
	}
	return use, true, err
}

// A control turn consumes the child's retained execution; source selection or
// a historical binding cannot create another executor or an approval.
func (o SelectedContractExecutionOwner) CommitSelectedDecisionCardMutation(ctx context.Context, runID string, request apiidempotency.Request, mutation pipeline.DecisionCardMutation) (response json.RawMessage, replayed, selected bool, finalErr error) {
	if err := mutation.ValidateRequest(request); err != nil {
		return nil, false, true, err
	}
	use, selected, err := o.AcquireSelectedDecisionCardControl(ctx, runID, runfork.SelectedControl(request.Method))
	if err != nil || !selected {
		return nil, false, selected, err
	}
	released := false
	defer func() {
		if !released {
			finalErr = errors.Join(finalErr, use.Close())
		}
	}()
	response, replayed, err = use.pipeline.CommitDecisionCardMutation(use.ctx, request, mutation)
	cleanupErr := use.Close()
	released = true
	return response, replayed, true, errors.Join(err, cleanupErr)
}

func (o SelectedContractExecutionOwner) acquireDecisionControl(caller context.Context, binding runfork.RunForkSelectedContractBinding, operation runfork.SelectedControl) (*SelectedDecisionCardControl, error) {
	refusal := runfork.RequireNormalControlForBinding(binding.ForkRunID, operation, binding, true)
	var unsupported *runfork.SelectedForkControlUnsupported
	if !errors.As(refusal, &unsupported) {
		return nil, refusal
	}
	contexts := o.ports.contexts
	if contexts == nil {
		return nil, refusal
	}
	contexts.mu.Lock()
	defer contexts.mu.Unlock()
	if contexts.retired || !contexts.recovered {
		return nil, worklifetime.ErrRetired
	}
	var entry *selectedForkContext
	for _, candidate := range contexts.entries {
		if candidate.binding.ForkRunID != binding.ForkRunID {
			continue
		}
		if entry != nil || candidate.binding != binding {
			return nil, fmt.Errorf("selected decision control requires one current retained fork")
		}
		entry = candidate
	}
	if entry == nil || entry.retiring || entry.closed {
		return nil, refusal
	}
	if entry.orchestrating {
		refusal = &runfork.SelectedForkDecisionTakeoverPending{SelectedForkControlUnsupported: *unsupported}
	}
	if entry.retained == nil || entry.retained.retainedRuntime == nil {
		return nil, refusal
	}
	runtime := entry.retained.retainedRuntime
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.decisionSealed {
		return nil, &runfork.SelectedForkDecisionTakeoverPending{SelectedForkControlUnsupported: *unsupported}
	}
	owned, coordinator := runtime.controlContext, runtime.timerLifecycle
	if owned == nil || coordinator == nil {
		return nil, refusal
	}
	admission, _ := managedexecution.FromContext(owned)
	if err := runfork.RequireDecisionControlForBinding(binding.ForkRunID, operation, binding, true, admission); err != nil {
		return nil, err
	}
	occurrence, present := worklifetime.OccurrenceFromContext(owned)
	selectedOccurrence, selected := occurrence.(*worklifetime.SelectedForkOccurrence)
	if !present || !selected || selectedOccurrence.Identity() != (worklifetime.SelectedForkIdentity{
		ExecutionID: admission.ExecutionAuthorityID, RunID: admission.RunID, Generation: admission.Generation,
	}) {
		return nil, fmt.Errorf("selected decision control lacks its existing work occurrence")
	}
	ctx, releaseCaller := bindSelectedDecisionCaller(caller, owned)
	lease, err := occurrence.Begin(ctx)
	if err != nil {
		releaseCaller()
		return nil, err
	}
	if runtime.decisionControls == 0 {
		runtime.decisionDrained = make(chan struct{})
	}
	runtime.decisionControls++
	if look := runtime.decisionLook; look != nil && look.interrupted.IsZero() {
		look.interrupted = time.Now()
		look.cancel(look.interruption)
	}
	return &SelectedDecisionCardControl{ctx: lease.Context(), pipeline: coordinator, lease: lease, cancel: releaseCaller, finish: runtime.finishDecisionControl}, nil
}

func (r *selectedContractAgentRuntime) finishDecisionControl() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.decisionControls--
	if r.decisionControls == 0 {
		close(r.decisionDrained)
	}
}

type selectedDecisionLook struct {
	ctx          context.Context
	cancel       context.CancelCauseFunc
	interruption error
	started      time.Time
	interrupted  time.Time
}

func (r *selectedContractAgentRuntime) beginDecisionLook(ctx context.Context) (*selectedDecisionLook, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.mu.Lock()
		if r.decisionControls == 0 {
			look := &selectedDecisionLook{started: time.Now(), interruption: worklifetime.NewWorkWaitCause(context.Canceled)}
			look.ctx, look.cancel = context.WithCancelCause(ctx)
			r.decisionLook = look
			r.mu.Unlock()
			return look, nil
		}
		drained := r.decisionDrained
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-drained:
		}
	}
}

func bindSelectedDecisionCaller(caller, owned context.Context) (context.Context, func()) {
	ctx := owned
	releaseDeadline := func() {}
	if deadline, bounded := caller.Deadline(); bounded {
		ctx, releaseDeadline = context.WithDeadline(ctx, deadline)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	joined := make(chan struct{})
	stop := context.AfterFunc(caller, func() {
		defer close(joined)
		cancel(context.Cause(caller))
	})
	if err := caller.Err(); err != nil {
		cancel(context.Cause(caller))
	}
	return ctx, func() {
		if !stop() {
			<-joined
		}
		cancel(context.Canceled)
		releaseDeadline()
	}
}
