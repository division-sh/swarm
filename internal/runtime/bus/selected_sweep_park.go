package bus

import (
	"context"
	"errors"
	"slices"

	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

type selectedSweepParkKey struct{}

type selectedSweepPark struct {
	bus       *EventBus
	authority runtimedelivery.ExecutionAuthority
	parents   []string
	parked    []runfork.ParkedSelectedPublication
	staged    map[string]runfork.ParkedSelectedPublication
}

// ParkSelectedOwedPipeline is the final sweep after receiver retirement, not
// the selected startup recovery pass. Its fixed input set cannot claim its outputs.
func (eb *EventBus) ParkSelectedOwedPipeline(ctx context.Context, runID string, eventIDs []string) ([]runfork.ParkedSelectedPublication, error) {
	authority, err := eb.DeliveryAuthority()
	if err != nil {
		return nil, err
	}
	park := &selectedSweepPark{bus: eb, authority: authority, parents: eventIDs, staged: make(map[string]runfork.ParkedSelectedPublication)}
	ctx = withSelectedSweepPark(ctx, park)
	if err := eb.recoverSelectedPipeline(ctx, runID, pipelineobligation.SelectedOwedScanRequest(runID, eventIDs)); err != nil {
		return nil, err
	}
	if len(park.staged) != 0 {
		return nil, errors.New("selected sweep has unconsumed committed publications")
	}
	return park.parked, nil
}

func withSelectedSweepPark(ctx context.Context, park *selectedSweepPark) context.Context {
	if park == nil {
		return ctx
	}
	return context.WithValue(ctx, selectedSweepParkKey{}, park)
}

func (eb *EventBus) sweepPark(ctx context.Context) *selectedSweepPark {
	if ctx == nil {
		return nil
	}
	park, _ := ctx.Value(selectedSweepParkKey{}).(*selectedSweepPark)
	if park != nil && park.bus == eb {
		return park
	}
	return nil
}

func (p *selectedSweepPark) contains(eventID string) bool {
	_, staged := p.staged[eventID]
	return staged || slices.ContainsFunc(p.parked, func(child runfork.ParkedSelectedPublication) bool { return child.EventID == eventID })
}

func (p *selectedSweepPark) capture(prepared PreparedPublish, committed CommittedPublication) (runfork.ParkedSelectedPublication, bool) {
	evt := prepared.Event
	if p == nil || !committed.Acknowledged || committed.AppendOutcome != EventAppendInserted ||
		prepared.targetFailure || prepared.dispatchQueued || len(committed.Activations) != 0 || committed.AcceptedStage != nil ||
		evt.RunID() != p.authority.ForkRunID() || slices.Contains(p.parents, evt.ID()) || !slices.Contains(p.parents, evt.ParentEventID()) {
		return runfork.ParkedSelectedPublication{}, false
	}
	proof := runfork.ParkedSelectedPublication{EventID: evt.ID(), ParentID: evt.ParentEventID()}
	for _, handoff := range committed.DeliveryHandoffs {
		if handoff.EventID() != evt.ID() || !handoff.Authority().Equal(p.authority) {
			return runfork.ParkedSelectedPublication{}, false
		}
		proof.DeliveryIDs = append(proof.DeliveryIDs, handoff.DeliveryID())
	}
	return proof, true
}
