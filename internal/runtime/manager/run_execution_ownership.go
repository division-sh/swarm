package manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/bus"
)

// RunExecutionOwnership is an observation, not permission retained across an
// enqueue or mutation. Consumers must recheck through their generation owner.
type RunExecutionOwnership uint8

const (
	RunExecutionOwned RunExecutionOwnership = iota + 1
	RunExecutionForeign
	// RunExecutionOtherNormalSource is not execution permission. Only the
	// complete-source-set owner may consider its existing terminal reconciliation.
	RunExecutionOtherNormalSource
	RunExecutionPaused          // A checked paused handoff is never executable.
	RunExecutionPendingTakeover // Evidence for inbound deferral only.
)

type RunExecutionOwner interface {
	InspectRunExecutionOwnership(context.Context, string) (RunExecutionOwnership, error)
}

var ErrRunExecutionNotOwned = errors.New("run execution is not owned by this runtime generation")

func (am *AgentManager) inspectRunExecutionOwnership(ctx context.Context, runID string) (RunExecutionOwnership, error) {
	if am == nil || am.lifecycle == nil {
		return 0, errors.New("run execution admission requires a lifecycle owner")
	}
	return inspectRunExecutionOwnership(ctx, am.lifecycle.persistence(), runID)
}

func inspectRunExecutionOwnership(ctx context.Context, persistence AgentLifecyclePersistence, runID string) (RunExecutionOwnership, error) {
	owner, ok := persistence.(RunExecutionOwner)
	if !ok {
		return 0, errors.New("run execution admission requires a generation grant")
	}
	result, err := owner.InspectRunExecutionOwnership(ctx, runID)
	if err != nil {
		return 0, err
	}
	switch result {
	case RunExecutionOwned, RunExecutionForeign, RunExecutionOtherNormalSource:
	case RunExecutionPaused, RunExecutionPendingTakeover:
		if !bus.ChecksInboundAttachment(ctx, runID) {
			return 0, errors.New("run execution ownership returned an invalid disposition")
		}
	default:
		return 0, errors.New("run execution ownership returned an invalid disposition")
	}
	switch result {
	case RunExecutionPaused:
		return result, bus.InboundAttachmentPaused{RunID: runID}
	case RunExecutionPendingTakeover:
		return result, bus.InboundAttachmentPendingTakeover{RunID: runID}
	}
	if result != RunExecutionOwned && result != RunExecutionForeign && result != RunExecutionOtherNormalSource {
		return 0, errors.New("run execution ownership returned an invalid disposition")
	}
	return result, nil
}

func (am *AgentManager) requireRunExecutionOwnership(ctx context.Context, runID string) error {
	result, err := am.inspectRunExecutionOwnership(ctx, runID)
	if err != nil {
		return err
	}
	if result != RunExecutionOwned {
		return fmt.Errorf("%w: %s", ErrRunExecutionNotOwned, runID)
	}
	return nil
}

func (am *AgentManager) inboundAwareExecutionRefusal(ctx context.Context, runID string) error {
	if deferred := bus.DeferredInboundAttachment(ctx, runID); deferred != nil {
		return deferred
	}
	return am.requireRunExecutionOwnership(ctx, runID)
}

func (c *agentLifecycleCoordinator) requireRunExecutionOwnership(ctx context.Context, runID string) error {
	result, err := inspectRunExecutionOwnership(ctx, c.persistence(), runID)
	if err != nil {
		return err
	}
	if result != RunExecutionOwned {
		return fmt.Errorf("%w: %s", ErrRunExecutionNotOwned, runID)
	}
	return nil
}
