//go:build linux || darwin

package sessionprovider

import (
	"context"
	"fmt"
	"slices"

	"github.com/division-sh/swarm/internal/channelonboarding"
)

func (i *runtimeIncoming) drain(ctx context.Context, conversation string) error {
	if i.registered != nil {
		return i.handoff.drainFrom(ctx, conversation) // The operator's messages belong to the connection's own runtimeIncoming.
	}
	rows, err := i.connection.captures.pendingPublications(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.event.Scope.Kind == channelonboarding.SessionInputOnboarding {
			if err := i.settleOnboarding(ctx, row); err != nil {
				return err
			}
		}
	}
	if i.connection.operation.DeploymentRegistration {
		for _, row := range rows {
			if row.event.Scope.Kind == channelonboarding.SessionInputBusiness {
				if err := i.connection.reconcileRegisteredBusiness(ctx, row.event); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return i.handoff.drainFrom(ctx, conversation)
}

// settleOnboarding shares the lock of the customers' messages. All of these
// messages are settled under it, so one that waits no longer is done.
func (i *runtimeIncoming) settleOnboarding(ctx context.Context, row pendingCapture) error {
	spool := i.connection.captures
	spool.publishing.Lock()
	defer spool.publishing.Unlock()
	rows, err := spool.pendingPublications(ctx)
	if err != nil || !slices.ContainsFunc(rows, func(waiting pendingCapture) bool { return waiting.sequence == row.sequence }) {
		return err
	}
	if i.connection.operation.DeploymentRegistration && i.connection.operatorAccount.Account != "" {
		settled, err := i.settleDeploymentOperator(ctx, row.event)
		if err != nil || settled {
			return err
		}
	}
	return i.settleClaim(ctx, row.event)
}

func (i *runtimeIncoming) settleClaim(ctx context.Context, event capturedEvent) error {
	spool := i.connection.captures
	// Historical receipts may retire identical capture without granting today's
	// socket, operation or source any new claim authority.
	settled, err := spool.reconcileSessionClaim(ctx, event, i.store)
	if err != nil || settled {
		return err
	}
	admitted, err := i.handoff.input.recoverClaim(ctx, SessionInputReference{
		ConnectionID: event.Scope.Session.ConnectionID, OccurrenceID: event.OccurrenceID,
		Conversation: event.Conversation, EventID: event.EventID, Kind: event.Kind})
	if err != nil {
		return err
	}
	defer admitted.Close()
	prepared, err := prepareSessionSetup(ctx, admitted, i.handoff.trigger, i.connection.plan)
	if err != nil {
		return err
	}
	if !prepared.nonClaim.Empty() {
		return spool.settleNonClaim(ctx, prepared.nonClaim)
	}
	claim := prepared.inbound
	if _, err := i.store.SettleSessionChannelClaim(ctx, prepared.claim); err != nil {
		return err
	}
	receipt, found, err := i.store.LoadOperatorChannelClaimReceipt(ctx, claim.PublicationID)
	if err != nil {
		return err
	}
	if !found || !receipt.Matches(claim) {
		return fmt.Errorf("native claim settlement has no exact durable receipt")
	}
	settled, err = spool.reconcileSessionClaim(ctx, event, i.store)
	if err != nil {
		return err
	}
	if !settled {
		return errCapturePublicationPending
	}
	return nil
}
