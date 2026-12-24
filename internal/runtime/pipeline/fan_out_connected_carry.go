package pipeline

import (
	"context"
	"fmt"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func (pc *PipelineCoordinator) fanOutConnectedCarry(ctx context.Context, intent fanoutobligation.Intent, trigger events.Event) (_ events.DeliveryPayloadProjection, err error) {
	capsule := intent.Request.Capsule
	receiver := capsule.Receiver
	var noCarry events.DeliveryPayloadProjection
	bundle, ok := semanticview.Bundle(pc.SemanticSource())
	if !ok || receiver == nil {
		return noCarry, nil
	}
	input, described := bundle.ConnectedReceiverDeclaration(capsule.ExecutionFlowID, capsule.HandlerEventKey)
	flow, found := bundle.FlowSchemaByID(capsule.ExecutionFlowID)
	if !described || !found || flow.Instance.Empty() {
		return noCarry, nil
	}
	key := flow.Instance.Path()
	if _, declared := input.StructuralField(key); !declared {
		return noCarry, nil
	}
	delivery, err := pc.deliveryStore.Snapshot(ctx, intent.Request.Key.TriggeringDeliveryID)
	if err != nil {
		return noCarry, err
	}
	// Only checks on the successfully read, retained route can prove a defect.
	defer func() {
		if err != nil {
			err = &FanOutEvaluationLoadError{Cause: err, Stage: "validate_carry", Disposition: FanOutReadDefect}
		}
	}()
	if delivery.EventID != trigger.ID() || delivery.RunID != trigger.RunID() {
		return noCarry, fmt.Errorf("fan-out carry differs from the retained triggering delivery")
	}
	value, carried := delivery.Route.PayloadProjection.Fields()[key]
	if !carried {
		return noCarry, nil
	}
	recorded, err := fanoutobligation.ProjectExecutionReceiver(delivery.Route)
	if err != nil {
		return noCarry, err
	}
	target := recorded.Target.Route()
	if runID := intent.Request.Key.RunID; delivery.RunID != runID {
		// Native hydration checked ancestry; use the materializer's root remap.
		projected, err := runfork.ProjectEntityOwnership(delivery.RunID, runID, target.EntityID, target.FlowInstance)
		if err != nil {
			return noCarry, err
		}
		target.EntityID, target.FlowInstance = projected.Fork.EntityID, projected.Fork.FlowInstance
	}
	if recorded.Node != receiver.Node || target != receiver.Target.Route() ||
		recorded.Target.Code() != receiver.Target.Code() || recorded.Target.Life() != receiver.Target.Life() {
		return noCarry, fmt.Errorf("fan-out carry belongs to another receiver")
	}
	return events.NewDeliveryPayloadProjection(map[string]string{key: value})
}
