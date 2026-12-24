package bus

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/failures"
)

type inboundAttachmentKey struct{}

// For an acknowledged inbound publication only. Neither field grants execution.
type inboundAttachmentCheck struct {
	runID  string
	paused error
}

type InboundAttachmentPaused struct{ RunID string }

func (e InboundAttachmentPaused) Error() string {
	return fmt.Sprintf("inbound run %s is paused", e.RunID)
}

func ChecksInboundAttachment(ctx context.Context, runID string) bool {
	check, _ := ctx.Value(inboundAttachmentKey{}).(inboundAttachmentCheck)
	return runID != "" && check.runID == runID
}

func DeferredInboundAttachment(ctx context.Context, runID string) error {
	if !ChecksInboundAttachment(ctx, runID) {
		return nil
	}
	return ctx.Value(inboundAttachmentKey{}).(inboundAttachmentCheck).paused
}

func OnlyPausedInboundAttachment(ctx context.Context, runID string, err error) bool {
	return ChecksInboundAttachment(ctx, runID) && ctx.Err() == nil && failures.OnlyBranches(err, func(branch error) bool {
		paused, ok := branch.(InboundAttachmentPaused)
		return ok && paused.RunID == runID
	})
}

func DeferPausedInboundAttachment(ctx context.Context, runID string, err error) context.Context {
	if !OnlyPausedInboundAttachment(ctx, runID, err) {
		return ctx
	}
	return context.WithValue(ctx, inboundAttachmentKey{}, inboundAttachmentCheck{runID: runID, paused: err})
}

func (eb *EventBus) queuePausedInboundAttachment(ctx context.Context, result *committedPublicationConsequences, committed CommittedPublication, err error) error {
	p := &result.prepared
	if !OnlyPausedInboundAttachment(ctx, p.Event.RunID(), err) {
		return err
	}
	if !committed.Acknowledged || p.exactDuplicate || p.targetFailure {
		return errors.New("paused inbound attachment requires an acknowledged fresh publication")
	}
	owner := eb.DeliveryContinuationOwner()
	if owner == nil || !owner.OwnsPersistedRecovery() {
		return errors.New("paused inbound attachment requires its durable delivery owner")
	}
	p.dispatchQueued, p.queueReason = true, "run_paused"
	return nil
}
