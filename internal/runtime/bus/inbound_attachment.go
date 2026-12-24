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
	runID    string
	deferred error
}

type InboundAttachmentPaused struct{ RunID string }

func (e InboundAttachmentPaused) Error() string {
	return fmt.Sprintf("inbound run %s is paused", e.RunID)
}

type InboundAttachmentPendingTakeover struct{ RunID string }

func (e InboundAttachmentPendingTakeover) Error() string {
	return fmt.Sprintf("inbound run %s is awaiting fork takeover", e.RunID)
}

func ChecksInboundAttachment(ctx context.Context, runID string) bool {
	check, _ := ctx.Value(inboundAttachmentKey{}).(inboundAttachmentCheck)
	return runID != "" && check.runID == runID
}

func DeferredInboundAttachment(ctx context.Context, runID string) error {
	if !ChecksInboundAttachment(ctx, runID) {
		return nil
	}
	return ctx.Value(inboundAttachmentKey{}).(inboundAttachmentCheck).deferred
}

func OnlyPausedInboundAttachment(ctx context.Context, runID string, err error) bool {
	return ChecksInboundAttachment(ctx, runID) && ctx.Err() == nil && failures.OnlyBranches(err, func(branch error) bool {
		paused, ok := branch.(InboundAttachmentPaused)
		return ok && paused.RunID == runID
	})
}

func OnlyDeferredInboundAttachment(ctx context.Context, runID string, err error) bool {
	return inboundAttachmentDeferralReason(ctx, runID, err) != ""
}

func inboundAttachmentDeferralReason(ctx context.Context, runID string, err error) string {
	if OnlyPausedInboundAttachment(ctx, runID, err) {
		return "run_paused"
	}
	if ChecksInboundAttachment(ctx, runID) && ctx.Err() == nil && failures.OnlyBranches(err, func(branch error) bool {
		pending, ok := branch.(InboundAttachmentPendingTakeover)
		return ok && pending.RunID == runID
	}) {
		return "fork_takeover_pending"
	}
	return ""
}

func DeferInboundAttachment(ctx context.Context, runID string, err error) context.Context {
	if !OnlyDeferredInboundAttachment(ctx, runID, err) {
		return ctx
	}
	return context.WithValue(ctx, inboundAttachmentKey{}, inboundAttachmentCheck{runID: runID, deferred: err})
}

func (eb *EventBus) queueDeferredInboundAttachment(ctx context.Context, result *committedPublicationConsequences, committed CommittedPublication, err error) error {
	p := &result.prepared
	reason := inboundAttachmentDeferralReason(ctx, p.Event.RunID(), err)
	if reason == "" {
		return err
	}
	if !committed.Acknowledged || p.exactDuplicate || p.targetFailure {
		return errors.New("deferred inbound attachment requires an acknowledged fresh publication")
	}
	owner := eb.DeliveryContinuationOwner()
	if owner == nil || !owner.OwnsPersistedRecovery() {
		return errors.New("deferred inbound attachment requires its durable delivery owner")
	}
	p.dispatchQueued, p.queueReason = true, reason
	return nil
}
