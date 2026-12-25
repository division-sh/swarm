//go:build linux || darwin

package sessionprovider

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/providertriggers"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
)

// This is the incoming handoff, not an outgoing retry queue. The private capture
// and selected publication owners retain all durable state and retirement rules.
type sessionBusinessHandoff struct {
	input   *sessionInputOwner
	trigger providertriggers.InboundAdmissionPlan
	alias   string
	bus     *bus.EventBus
	store   sessionBusinessStore
	posture executionposture.Posture
	channel packs.SatisfactionPlan
}

func (h *sessionBusinessHandoff) drain(ctx context.Context) error {
	return h.drainFrom(ctx, "")
}

// drainFrom takes this conversation's messages first, so that a new message
// doesn't wait for older ones of others.
func (h *sessionBusinessHandoff) drainFrom(ctx context.Context, conversation string) error {
	if h == nil || h.input == nil || h.input.native == nil || h.bus == nil || h.store == nil || h.alias == "" || ctx == nil {
		return fmt.Errorf("native handoff requires its capture, input, runtime and selected publication owners")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := h.input.native.spool.pendingPublications(ctx)
	if err != nil {
		return err
	}
	others := slices.DeleteFunc(slices.Clone(rows), func(row pendingCapture) bool { return row.event.Conversation == conversation })
	own := slices.DeleteFunc(rows, func(row pendingCapture) bool { return row.event.Conversation != conversation })
	for _, row := range append(own, others...) {
		// Setup capture has a separate exact claim-receipt consumer. Never turn it
		// into business authority or discard it while draining business work.
		if row.event.Scope.Kind != channelonboarding.SessionInputBusiness {
			continue
		}
		if err := h.publish(ctx, row.event); err != nil {
			return err
		}
	}
	return nil
}

func (h *sessionBusinessHandoff) publish(ctx context.Context, event capturedEvent) error {
	spool := h.input.native.spool
	// The message's own handling and ReconcileIncoming can take up the same capture.
	// The slower one waits until it is stored, and then finds it done.
	spool.publishing.Lock()
	stored := sync.OnceFunc(spool.publishing.Unlock)
	defer stored()
	settled, err := spool.reconcilePublished(ctx, event, h.store)
	if errors.Is(err, errCaptureMissing) {
		return h.requirePublished(ctx, event)
	}
	if err != nil || settled {
		return err
	}
	// An older message of the conversation can still be with another handoff. This
	// one waits until it is handed on, without holding up other conversations.
	turn, _ := spool.answering.LoadOrStore(event.Conversation, make(chan struct{}, 1))
	answering := turn.(chan struct{})
	select {
	case answering <- struct{}{}:
		defer func() { <-answering }()
	default:
		stored()
		select {
		case answering <- struct{}{}:
			<-answering
			return h.publish(ctx, event)
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	admitted, err := h.input.recoverBusiness(ctx, SessionInputReference{ConnectionID: event.Scope.Session.ConnectionID,
		OccurrenceID: event.OccurrenceID, Conversation: event.Conversation, EventID: event.EventID, Kind: event.Kind})
	if err != nil {
		return err
	}
	defer admitted.Close()
	// The admitted input and its place in the conversation stay held across a
	// second plan; only the failed publication's own claims are released.
	var elections pipeline.ConstructionElections
	for {
		prepared, err := prepareSessionBusinessPublication(ctx, admitted, h.trigger, h.alias, h.bus, h.store, h.posture, h.channel)
		if err != nil {
			return err
		}
		if prepared.history == nil {
			if err := spool.stagePublication(ctx, event, prepared.command.Request); err != nil {
				return errors.Join(err, h.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(ctx), prepared.plan))
			}
		}
		prepared.stored = stored // A publication that is rolled back keeps the lock.
		result, err := prepared.commitAndDispatch()
		if err == nil && result.Acknowledged {
			if err := spool.retirePublished(ctx, event, h.store); !errors.Is(err, errCaptureMissing) {
				return err
			}
			return h.requirePublished(ctx, event)
		}
		if err == nil {
			return errCapturePublicationPending
		}
		if result.Acknowledged {
			return err
		}
		again, err := elections.Next(result.RolledBackConstruction, err, func(owner flowidentity.RunScopedFlowInstance) error {
			return h.bus.ReconcileInboundConstruction(prepared.ctx, prepared.plan, owner)
		})
		if !again {
			return err
		}
	}
}

// A capture that is gone was finished only if exactly this message is stored.
func (h *sessionBusinessHandoff) requirePublished(ctx context.Context, event capturedEvent) error {
	identity, err := event.PublicationIdentity()
	if err != nil {
		return err
	}
	record, found, err := h.store.LoadInboundPublicationByIdentity(ctx, identity)
	if err != nil {
		return err
	}
	if !found {
		return errCaptureMissing
	}
	_, err = verifyHistoricalCapture(event, record)
	return err
}
