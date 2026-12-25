package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/handlerselection"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/workflowexpr"
	runtimeworkflowlifecycle "github.com/division-sh/swarm/internal/runtime/workflowlifecycle"
	"github.com/google/uuid"
)

const (
	workflowGateDecisionEventType events.EventType = "mailbox.card_decided"
	decisionCardDeferredEventType events.EventType = "mailbox.card_deferred"
	decisionCardExpiredEventType  events.EventType = "mailbox.card_expired"
)

func (pc *PipelineCoordinator) handleWorkflowGateDecisionEvent(ctx context.Context, evt events.Event) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	if pc == nil || pc.decisionCards == nil || pc.workflowStore == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("gate decision runtime is not configured")
	}
	payload, err := canonicaljson.Decode(evt.Payload())
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("decode mailbox.card_decided payload: %w", err)
	}
	cardIDValue, ok := payload.Lookup("card_id")
	if !ok {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_decided card_id is required")
	}
	cardID, ok := cardIDValue.String()
	if !ok {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_decided card_id must be a string")
	}
	cardID = strings.TrimSpace(cardID)
	if cardID == "" {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_decided card_id is required")
	}
	card, err := pc.decisionCards.GetDecisionCard(ctx, cardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if card.Status != decisioncard.StatusDecided || card.DecisionEventID != evt.ID() {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_decided does not match the authoritative card decision")
	}
	switch card.Anchor.Kind() {
	case decisioncard.AnchorKindStageGate:
		return pc.handleStageGateDecisionCard(ctx, evt, card)
	case decisioncard.AnchorKindHumanTask:
		return pc.handleHumanTaskDecisionCard(ctx, evt, card)
	case decisioncard.AnchorKindProposedEffect:
		return pc.handleProposedEffectDecisionCard(ctx, evt, card)
	default:
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("decision-card anchor kind %q is not registered", card.Anchor.Kind())
	}
}

func (pc *PipelineCoordinator) handleProposedEffectDecisionCard(ctx context.Context, evt events.Event, card decisioncard.Card) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	store := pc.proposedEffects
	if store == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("proposed-effect continuation store is not configured")
	}
	continuation, err := store.LoadProposedEffectContinuation(ctx, card.CardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if err := continuation.Validate(card); err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if continuation.DecisionEventID != evt.ID() || continuation.Verdict != card.Verdict {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_decided does not match the authoritative proposed-effect continuation")
	}
	executionSource, err := card.Anchor.ExecutionRoutingSource()
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("load proposed-effect execution source: %w", err)
	}
	if current := workflowGateBundleHash(ctx, pc); current == "" || current != card.BundleHash {
		failure := runtimefailures.Normalize(runtimefailures.New(
			runtimefailures.ClassDependencyUnavailable,
			"decision_card_bundle_unavailable",
			runtimeWorkflowID,
			"route_proposed_effect_decision",
			map[string]any{"card_id": card.CardID, "required_bundle_hash": card.BundleHash, "current_bundle_hash": current},
		), runtimeWorkflowID, "route_proposed_effect_decision")
		return nil, runtimepipelineobligation.DeferExecution("decision_card_bundle_unavailable", time.Now().UTC().Add(runtimepipelineobligation.DecisionRouteRetryDelay), &failure), nil
	}
	if pc.workflowStore.decisionRoutes == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("proposed-effect route requires the selected-store route owner")
	}
	var intent runtimeengine.EmitIntent
	switch card.Verdict {
	case "approve":
		var activityIntent runtimeengine.ActivityIntent
		activityIntent, err = activityIntentFromProposedEffect(continuation, executionSource)
		if err == nil {
			intent, err = activityRequestEmitIntentWithParent(activityIntent, evt.ID())
		}
	case "revise", "reject":
		var product events.Event
		product, err = proposedEffectOutcomeEvent(card, evt, continuation)
		intent = runtimeengine.EmitIntent{Event: product}
		if continuation.ReplyContextID != "" {
			intent.Context = events.DeliveryContext{Reply: &events.ReplyContextRef{ID: continuation.ReplyContextID}}
		}
	default:
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("proposed-effect verdict %q is unsupported", card.Verdict)
	}
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	planner, ok := pc.bus.(EnginePublicationPlanner)
	if !ok {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("proposed-effect route requires the publication planner")
	}
	plans, err := planner.PrepareEnginePublications(ctx, []runtimeengine.EmitIntent{intent})
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if len(plans) != 1 {
		releaseErr := planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans)
		return nil, runtimepipelineobligation.Continue(), errors.Join(fmt.Errorf("proposed-effect route planner returned %d plans", len(plans)), releaseErr)
	}
	committed, err := commitPlatformNodeRoute(ctx, evt.ID(), func(success *WorkflowEngineDeliverySuccess) (CommittedProposedEffectRoute, error) {
		return pc.workflowStore.decisionRoutes.CommitProposedEffectRoute(ctx, ProposedEffectRouteCommand{
			CardID: card.CardID, RouteEventID: evt.ID(), OccurredAt: card.DecidedAt, Publication: plans[0], DeliverySuccess: success,
		})
	}, func(result CommittedProposedEffectRoute) bool {
		return result.Publication != nil
	})
	if committed.Publication == nil {
		return nil, runtimepipelineobligation.Continue(), errors.Join(err, committed.Validate(), planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans))
	}
	if validationErr := committed.Validate(); validationErr != nil {
		return nil, runtimepipelineobligation.ExecutionOutcome{Committed: true}, errors.Join(err, validationErr, planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans))
	}
	err = errors.Join(err, planner.FinalizeEnginePublications(ctx, []runtimeengine.CommittedDurablePublication{committed.Publication}))
	dispatcher := pc.bus.EngineDispatcher()
	if dispatcher == nil {
		return nil, runtimepipelineobligation.ExecutionOutcome{Committed: true}, errors.Join(err, fmt.Errorf("proposed-effect route requires post-commit dispatcher"))
	}
	return nil, runtimepipelineobligation.ExecutionOutcome{Committed: true}, errors.Join(err, dispatcher.DispatchPostCommit(context.WithoutCancel(ctx), []runtimeengine.EmitIntent{intent}))
}

func activityIntentFromProposedEffect(continuation decisioncard.ProposedEffectContinuation, source events.RoutingSource) (runtimeengine.ActivityIntent, error) {
	continuation = continuation.Canonical()
	owner, err := activityidentity.ParseOwnerKey(continuation.NodeID)
	if err != nil {
		return runtimeengine.ActivityIntent{}, fmt.Errorf("proposed-effect continuation owner identity: %w", err)
	}
	intent := runtimeengine.ActivityIntent{
		Context: events.DeliveryContext{}, ActivityID: continuation.ActivityID, Tool: continuation.Tool,
		NativeSessionTarget: continuation.NativeSessionTarget, PlanGeneration: continuation.PlanGeneration, ChannelActivationGeneration: continuation.ChannelActivationGeneration,
		BundleHash: continuation.BundleHash, WorkflowVersion: continuation.WorkflowVersion,
		Input:        continuation.Input,
		SuccessEvent: continuation.SuccessEvent, FailureEvent: continuation.FailureEvent,
		RevisionEvent: continuation.RevisionEvent, RejectedEvent: continuation.RejectedEvent,

		EntityID: identity.NormalizeEntityID(continuation.EntityID), Owner: owner,
		ExecutionFlowID: identity.NormalizeFlowID(continuation.FlowID), FlowInstance: continuation.FlowInstance,
		RoutingSource:   source,
		HandlerEventKey: continuation.HandlerEventKey, SourceEventID: continuation.SourceEventID,
		SourceRunID: continuation.SourceRunID, SourceTaskID: continuation.SourceTaskID,
		ParentEventID: continuation.ParentEventID, ChainDepth: continuation.ChainDepth,
		Generation: continuation.Generation, LoopStage: continuation.LoopStage,
		ExecutionMode: continuation.ExecutionMode,
	}
	if continuation.ReplyContextID != "" {
		intent.Context = events.DeliveryContext{Reply: &events.ReplyContextRef{ID: continuation.ReplyContextID}}
	}
	return intent.Normalized(), nil
}

func proposedEffectOutcomeEvent(card decisioncard.Card, parent events.Event, continuation decisioncard.ProposedEffectContinuation) (events.Event, error) {
	var noEvent events.Event
	eventType := continuation.RevisionEvent
	payloadValues := map[string]any{
		"card_id": card.CardID, "activity_id": continuation.ActivityID,
		"tool":                continuation.Tool,
		"effect_content_hash": continuation.EffectContentHash,
		"decided_by":          card.DecidedBy, "decided_at": card.DecidedAt.UTC().Format(time.RFC3339Nano),
	}
	switch card.Verdict {
	case "revise":
		feedback, ok := card.Fields.Lookup("feedback")
		if !ok {
			return noEvent, fmt.Errorf("revision feedback is required")
		}
		payloadValues["feedback"] = feedback.Interface()
	case "reject":
		eventType = continuation.RejectedEvent
		if reason, ok := card.Fields.Lookup("reason"); ok {
			payloadValues["reason"] = reason.Interface()
		}
	default:
		return noEvent, fmt.Errorf("proposed-effect outcome verdict %q is unsupported", card.Verdict)
	}
	admitted, err := canonicaljson.FromGo(payloadValues)
	if err != nil {
		return noEvent, err
	}
	projected, err := workflowexpr.ProjectSemanticValue(admitted)
	if err != nil {
		return noEvent, err
	}
	raw, err := canonicaljson.MarshalPreservingNumberKinds(projected)
	if err != nil {
		return noEvent, err
	}
	if strings.TrimSpace(eventType) == "" {
		return noEvent, fmt.Errorf("proposed-effect %s event is missing", card.Verdict)
	}
	envelope := events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, continuation.EntityID), continuation.FlowInstance)
	eventID := decisioncard.ProposedEffectOutcomeEventID(card.CardID, parent.ID(), card.Verdict)
	source, err := card.Anchor.ExecutionRoutingSource()
	if err != nil {
		return noEvent, err
	}
	publication, err := runtimepinrouting.AdmitPublicationIdentity(continuation.FlowID, eventType, source)
	if err != nil {
		return noEvent, fmt.Errorf("proposed-effect outcome publication: %w", err)
	}
	return newWorkflowChildEvent(eventID, publication, continuation.SourceTaskID, raw, parent.ChainDepth()+1, source, parent, envelope, card.DecidedAt.UTC())
}

func (pc *PipelineCoordinator) handleDecisionCardDeferredEvent(ctx context.Context, evt events.Event) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	if pc == nil || pc.decisionCards == nil || pc.workflowStore == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("decision-card runtime is not configured")
	}
	cardID, err := decisionCardLifecycleEventCardID(evt)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	card, err := pc.decisionCards.GetDecisionCard(ctx, cardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if card.Status != decisioncard.StatusPending || card.DeferredUntil.IsZero() {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_deferred does not match the authoritative card state")
	}
	if card.Anchor.Kind() != decisioncard.AnchorKindHumanTask {
		return nil, runtimepipelineobligation.Continue(), nil
	}
	store := pc.humanTasks
	if store == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("human-task continuation store is not configured")
	}
	anchor, err := card.Anchor.HumanTask()
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	continuation, err := store.LoadHumanTaskContinuation(ctx, card.CardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if err := continuation.Validate(card); err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if continuation.State != decisioncard.HumanTaskContinuationPending || !continuation.DeferredUntil.Equal(card.DeferredUntil) {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_deferred does not match the authoritative human-task continuation")
	}
	payload, err := canonicaljson.Bytes(map[string]any{
		"card_id": card.CardID, "status": "deferred", "cause": continuation.DeferCause,
		"resume_at": continuation.DeferredUntil.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	productID := uuid.NewSHA1(uuid.NameSpaceOID, []byte("swarm.human-task.deferred.v1\x00"+card.CardID+"\x00"+evt.ID())).String()
	product, err := newWorkflowChildEvent(productID, "human_task.deferred", "", payload, evt.ChainDepth()+1, anchor.Source, evt,
		humanTaskRequesterOutcomeEnvelope(continuation), evt.CreatedAt().UTC())
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	committed, err := pc.commitHumanTaskRoute(ctx, product, card, continuation, evt.ID(), evt.CreatedAt(), false)
	return nil, runtimepipelineobligation.ExecutionOutcome{Committed: committed}, err
}

func (pc *PipelineCoordinator) handleDecisionCardExpiredEvent(ctx context.Context, evt events.Event) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	if pc == nil || pc.decisionCards == nil || pc.workflowStore == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("decision-card runtime is not configured")
	}
	cardID, err := decisionCardLifecycleEventCardID(evt)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	card, err := pc.decisionCards.GetDecisionCard(ctx, cardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if card.Anchor.Kind() != decisioncard.AnchorKindHumanTask || card.Status != decisioncard.StatusExpired {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_expired does not match an authoritative expired human-task card")
	}
	store := pc.humanTasks
	if store == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("human-task continuation store is not configured")
	}
	anchor, err := card.Anchor.HumanTask()
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	continuation, err := store.LoadHumanTaskContinuation(ctx, card.CardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if err := continuation.Validate(card); err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	if continuation.OutcomeEventID != evt.ID() || (continuation.State != decisioncard.HumanTaskContinuationExpired && continuation.State != decisioncard.HumanTaskContinuationOutcomeDispatched) {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("mailbox.card_expired does not match the authoritative human-task continuation")
	}
	payload, err := canonicaljson.Bytes(map[string]any{
		"card_id": card.CardID, "status": "expired", "cause": "deadline_elapsed",
		"deadline_at": continuation.DeadlineAt.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	productID := decisioncard.HumanTaskOutcomeEventID(card.CardID, evt.ID())
	product, err := newWorkflowChildEvent(productID, "human_task.expired", "", payload, evt.ChainDepth()+1, anchor.Source, evt,
		humanTaskRequesterOutcomeEnvelope(continuation), card.DecidedAt.UTC())
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	committed, err := pc.commitHumanTaskRoute(ctx, product, card, continuation, evt.ID(), card.DecidedAt, true)
	return nil, runtimepipelineobligation.ExecutionOutcome{Committed: committed}, err
}

func decisionCardLifecycleEventCardID(evt events.Event) (string, error) {
	payload, err := canonicaljson.Decode(evt.Payload())
	if err != nil {
		return "", fmt.Errorf("decode %s payload: %w", evt.Type(), err)
	}
	value, ok := payload.Lookup("card_id")
	if !ok {
		return "", fmt.Errorf("%s card_id is required", evt.Type())
	}
	cardID, ok := value.String()
	if !ok || strings.TrimSpace(cardID) == "" {
		return "", fmt.Errorf("%s card_id must be a non-empty string", evt.Type())
	}
	return strings.TrimSpace(cardID), nil
}

func humanTaskRequesterOutcomeEnvelope(continuation decisioncard.HumanTaskContinuation) events.EventEnvelope {
	if route := continuation.RequesterRoute.Normalized(); !route.Empty() {
		return events.EnvelopeForTargetRoute(events.EventEnvelope{}, route)
	}
	return events.EventEnvelope{}
}

func (pc *PipelineCoordinator) handleStageGateDecisionCard(ctx context.Context, evt events.Event, card decisioncard.Card) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	current := workflowGateBundleHash(ctx, pc)
	bundle, compiled := semanticview.Bundle(pc.SemanticSource())
	if current == "" || !compiled || bundle == nil || bundle.SourceArtifact == nil || bundle.SourceArtifact.BundleHash() != current {
		failure := runtimefailures.Normalize(runtimefailures.New(
			runtimefailures.ClassDependencyUnavailable,
			"decision_card_bundle_unavailable",
			runtimeWorkflowID,
			"route_gate_decision",
			map[string]any{"card_id": card.CardID, "required_bundle_hash": card.BundleHash, "current_bundle_hash": current},
		), runtimeWorkflowID, "route_gate_decision")
		return nil, runtimepipelineobligation.DeferExecution("decision_card_bundle_unavailable", time.Now().UTC().Add(runtimepipelineobligation.DecisionRouteRetryDelay), &failure), nil
	}
	route, err := pc.loadStageGateRoute(ctx, card)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	emitted, err := workflowGateOutcomeEvent(card, evt, route)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	committed, err := pc.routeWorkflowGateDecision(ctx, card, evt, route, emitted)
	return nil, runtimepipelineobligation.ExecutionOutcome{Committed: committed}, err
}

func (pc *PipelineCoordinator) loadStageGateRoute(ctx context.Context, card decisioncard.Card) (gateruntime.Route, error) {
	anchor, err := card.Anchor.StageGate()
	if err != nil {
		return gateruntime.Route{}, err
	}
	flowIdentity, err := runtimeflowidentity.NewRunScopedFlowInstance(card.RunID, anchor.Route)
	if err != nil {
		return gateruntime.Route{}, err
	}
	instance, found, err := pc.workflowStore.Load(ctx, flowIdentity)
	if err != nil {
		return gateruntime.Route{}, err
	}
	if !found {
		return gateruntime.Route{}, fmt.Errorf("decision card workflow instance is missing")
	}
	carrier, err := workflowInstanceStateCarrier(instance)
	if err != nil {
		return gateruntime.Route{}, err
	}
	activation, found, err := gateruntime.Load(carrier.StateBuckets, anchor.FlowID, card.Snapshot.Decision)
	if err != nil {
		return gateruntime.Route{}, err
	}
	if !found {
		return gateruntime.Route{}, fmt.Errorf("decision card activation is no longer authoritative")
	}
	if err := validateStageGateInstanceOwner(anchor, instance, activation); err != nil {
		return gateruntime.Route{}, err
	}
	if activation.ActivationID != anchor.StageActivationID || activation.CardID != card.CardID {
		return gateruntime.Route{}, fmt.Errorf("decision card activation is no longer authoritative")
	}
	if activation.Status == gateruntime.StatusRouted && activation.DecisionEventID == card.DecisionEventID {
		// Exact settled evidence is readback, not a fresh current-source execution.
		return gateruntime.RouteFor(activation.RoutesJSON, card.Verdict)
	}
	prepared, err := pc.prepareGateOffer(ctx, card, instance, activation)
	if err != nil {
		return gateruntime.Route{}, err
	}
	routes, err := prepared.offer.RoutesJSON()
	if err != nil {
		return gateruntime.Route{}, err
	}
	return gateruntime.RouteFor(routes, card.Verdict)
}

func validateStageGateInstanceOwner(anchor decisioncard.StageGateAnchor, instance WorkflowInstance, activation gateruntime.Activation) error {
	if strings.TrimSpace(anchor.FlowID) != strings.TrimSpace(activation.FlowID) {
		return fmt.Errorf("stage_gate anchor does not match its authoritative workflow instance")
	}
	if _, err := requireWorkflowInstanceIdentity(anchor.Route, identity.NormalizeEntityID(anchor.EntityID), instance); err != nil {
		return fmt.Errorf("stage_gate anchor does not match its authoritative workflow instance: %w", err)
	}
	return nil
}

func (pc *PipelineCoordinator) handleHumanTaskDecisionCard(ctx context.Context, evt events.Event, card decisioncard.Card) ([]events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	store := pc.humanTasks
	if store == nil {
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("human-task continuation store is not configured")
	}
	anchor, err := card.Anchor.HumanTask()
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	var eventType events.EventType
	switch card.Verdict {
	case "approve":
		eventType = "human_task.approved"
	case "reject":
		eventType = "human_task.rejected"
	default:
		return nil, runtimepipelineobligation.Continue(), fmt.Errorf("human-task card verdict %q is unsupported", card.Verdict)
	}
	admitted, err := canonicaljson.FromGo(map[string]any{
		"card_id": card.CardID, "requester_agent_id": anchor.RequesterAgentID,
		"status": strings.TrimPrefix(string(eventType), "human_task."),
		"fields": card.Fields.Interface(), "decided_by": card.DecidedBy,
		"decided_at": card.DecidedAt.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	projected, err := workflowexpr.ProjectSemanticValue(admitted)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	payload, err := canonicaljson.MarshalPreservingNumberKinds(projected)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	continuation, err := store.LoadHumanTaskContinuation(ctx, card.CardID)
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	productEventID := decisioncard.HumanTaskOutcomeEventID(card.CardID, evt.ID())
	product, err := newWorkflowChildEvent(productEventID, eventType, "", payload, evt.ChainDepth()+1, anchor.Source, evt,
		humanTaskRequesterOutcomeEnvelope(continuation), card.DecidedAt.UTC())
	if err != nil {
		return nil, runtimepipelineobligation.Continue(), err
	}
	committed, err := pc.commitHumanTaskRoute(ctx, product, card, continuation, evt.ID(), card.DecidedAt, true)
	return nil, runtimepipelineobligation.ExecutionOutcome{Committed: committed}, err
}

func (pc *PipelineCoordinator) commitHumanTaskRoute(
	ctx context.Context,
	product events.Event,
	card decisioncard.Card,
	continuation decisioncard.HumanTaskContinuation,
	routeEventID string,
	occurredAt time.Time,
	completeOutcome bool,
) (bool, error) {
	if pc == nil || pc.workflowStore == nil || pc.workflowStore.decisionRoutes == nil {
		return false, fmt.Errorf("human-task route requires the selected-store decision route owner")
	}
	planner, ok := pc.bus.(EnginePublicationPlanner)
	if !ok {
		return false, fmt.Errorf("human-task route requires the publication planner")
	}
	binding, err := decisioncard.BindHumanTaskReturn(card, continuation, product)
	if err != nil {
		return false, err
	}
	intent := runtimeengine.EmitIntent{Event: product, Context: binding.Context(), RequesterReturn: binding}
	plans, err := planner.PrepareEnginePublications(ctx, []runtimeengine.EmitIntent{intent})
	if err != nil {
		return false, err
	}
	if len(plans) != 1 {
		releaseErr := planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans)
		return false, errors.Join(fmt.Errorf("human-task route planner returned %d plans", len(plans)), releaseErr)
	}
	committed, err := commitPlatformNodeRoute(ctx, routeEventID, func(success *WorkflowEngineDeliverySuccess) (CommittedHumanTaskRoute, error) {
		if completeOutcome {
			return pc.workflowStore.decisionRoutes.CommitHumanTaskOutcomeRoute(ctx, HumanTaskOutcomeRouteCommand{
				CardID: card.CardID, RouteEventID: routeEventID, OccurredAt: occurredAt, Publication: plans[0], DeliverySuccess: success,
			})
		}
		return pc.workflowStore.decisionRoutes.CommitHumanTaskDeferredRoute(ctx, HumanTaskDeferredRouteCommand{
			CardID: card.CardID, RouteEventID: routeEventID, OccurredAt: occurredAt, Publication: plans[0], DeliverySuccess: success,
		})
	}, func(result CommittedHumanTaskRoute) bool { return result.Publication != nil })
	if committed.Publication == nil {
		return false, errors.Join(err, committed.Validate(), planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans))
	}
	if validationErr := committed.Validate(); validationErr != nil {
		return true, errors.Join(err, validationErr, planner.ReleaseEnginePublications(context.WithoutCancel(ctx), plans))
	}
	err = errors.Join(err, planner.FinalizeEnginePublications(ctx, []runtimeengine.CommittedDurablePublication{committed.Publication}))
	dispatcher := pc.bus.EngineDispatcher()
	if dispatcher == nil {
		return true, errors.Join(err, fmt.Errorf("human-task route requires post-commit dispatcher"))
	}
	return true, errors.Join(err, dispatcher.DispatchPostCommit(context.WithoutCancel(ctx), []runtimeengine.EmitIntent{intent}))
}

// errGateReceiverElected asks for one more pass after another publication
// constructed the receiver of the rolled-back gate outcome.
var errGateReceiverElected = errors.New("gate outcome receiver was elected by another publication")

func (pc *PipelineCoordinator) routeWorkflowGateDecision(ctx context.Context, card decisioncard.Card, evt events.Event, route gateruntime.Route, emitted *events.Event) (bool, error) {
	var elections ConstructionElections
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		committed, err := pc.routeWorkflowGateDecisionAttempt(ctx, card, evt, route, emitted, &elections)
		if committed || (err != errGateReceiverElected && !runtimefailures.IsStateContention(err)) {
			return committed, err
		}
	}
}

// abandonWorkflowGateDecision releases the plans of an uncommitted gate outcome.
// It returns errGateReceiverElected when the outcome may be planned once more.
func (pc *PipelineCoordinator) abandonWorkflowGateDecision(ctx context.Context, committed CommittedWorkflowEngineMutation, publications []runtimeengine.DurablePublicationPlan, elections *ConstructionElections, err error) error {
	if err == nil {
		err = fmt.Errorf("workflow gate mutation has no acknowledged result")
	}
	if planner, ok := pc.bus.(EnginePublicationPlanner); ok {
		err = errors.Join(err, planner.ReleaseEnginePublications(context.WithoutCancel(ctx), publications))
	}
	again, err := elections.Next(committed.RolledBackConstruction, err, engineConstructionReconciliation(ctx, pc.bus, publications))
	if again {
		return errGateReceiverElected
	}
	return err
}

func (pc *PipelineCoordinator) routeWorkflowGateDecisionAttempt(ctx context.Context, card decisioncard.Card, evt events.Event, route gateruntime.Route, emitted *events.Event, elections *ConstructionElections) (bool, error) {
	if evt.RunID() != card.RunID {
		return false, fmt.Errorf("gate decision event disagrees with its exact card run")
	}
	anchor, err := card.Anchor.StageGate()
	if err != nil {
		return false, err
	}
	if pc.workflowStore == nil || pc.workflowStore.engineMutations == nil {
		return false, fmt.Errorf("gate route requires the selected workflow engine mutation owner")
	}
	instanceRoute := anchor.Route
	flowIdentity, err := runtimeflowidentity.NewRunScopedFlowInstance(card.RunID, instanceRoute)
	if err != nil {
		return false, err
	}
	unlock := pc.lockWorkflowEntity(anchor.EntityID)
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	address := runtimeengine.StateAddress{FlowID: identity.NormalizeFlowID(anchor.FlowID), FlowInstance: flowIdentity, EntityID: identity.NormalizeEntityID(anchor.EntityID)}
	repo := pipelineEngineStateRepo{coordinator: pc}
	snapshot, found, err := repo.LoadState(ctx, address)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("decision card workflow instance is missing")
	}
	nextStage := strings.TrimSpace(route.AdvancesTo)
	command, alreadyRouted, err := pc.prepareWorkflowGateDecisionMutation(ctx, card, anchor, evt, route, address, snapshot)
	if err != nil {
		return false, err
	}
	if alreadyRouted {
		return true, nil
	}
	var intents []runtimeengine.EmitIntent
	var publications []runtimeengine.DurablePublicationPlan
	if emitted != nil {
		intents = []runtimeengine.EmitIntent{{Event: *emitted}}
		planner, ok := pc.bus.(EnginePublicationPlanner)
		if !ok {
			return false, fmt.Errorf("gate route requires the publication planner")
		}
		publications, err = planner.PrepareEnginePublications(ctx, intents)
		if err != nil {
			return false, err
		}
		if len(publications) != 1 {
			releaseErr := planner.ReleaseEnginePublications(context.WithoutCancel(ctx), publications)
			return false, errors.Join(fmt.Errorf("gate route planner returned %d plans", len(publications)), releaseErr)
		}
	}
	command.Publications = publications
	settlement := platformNodeSettlementFor(ctx, evt.ID())
	success, guard, err := preparePlatformNodeRoute(ctx, settlement)
	var committed CommittedWorkflowEngineMutation
	if err == nil {
		defer guard.Abort()
		command.DeliverySuccess = success
		committed, err = pc.workflowStore.engineMutations.CommitWorkflowEngineMutation(ctx, command)
		err = finishPlatformNodeRoute(settlement, success, guard, committed.DeliverySuccess != nil, err)
	}
	if !committed.Committed {
		return false, pc.abandonWorkflowGateDecision(ctx, committed, publications, elections, err)
	}
	unlock()
	unlock = nil
	if planner, ok := pc.bus.(EnginePublicationPlanner); ok {
		err = errors.Join(err, planner.FinalizeEnginePublications(ctx, committed.Publications))
	}
	err = errors.Join(err, pc.finalizeWorkflowLifecycleMutation(ctx, committed.Lifecycle))
	if len(intents) > 0 {
		dispatcher := pc.bus.EngineDispatcher()
		if dispatcher == nil {
			return true, errors.Join(err, fmt.Errorf("gate route requires the post-commit dispatcher"))
		}
		err = errors.Join(err, dispatcher.DispatchPostCommit(context.WithoutCancel(ctx), intents))
	}
	pc.notifyTestEntityStateUpdated(anchor.EntityID, nextStage)
	return true, err
}

// The attempt retains its entity fence while this step prepares the exact R1
// state and lifecycle evidence; publication and commit remain explicit callers.
func (pc *PipelineCoordinator) prepareWorkflowGateDecisionMutation(ctx context.Context, card decisioncard.Card, anchor decisioncard.StageGateAnchor, evt events.Event, route gateruntime.Route, address runtimeengine.StateAddress, snapshot runtimeengine.StateSnapshot) (WorkflowEngineMutationCommand, bool, error) {
	var command WorkflowEngineMutationCommand
	evaluated, err := evaluatedWorkflowInstance(pc.SemanticSource(), address, snapshot)
	if err != nil {
		return command, false, err
	}
	instance := evaluated.instance
	if anchor.Source.Life() != instance.Life {
		return command, false, InstanceRestarted(address.FlowInstance, anchor.Source.Life(), instance.Life)
	}
	currentStage := strings.TrimSpace(instance.CurrentState)
	carrier, err := workflowInstanceStateCarrier(instance)
	if err != nil {
		return command, false, err
	}
	activation, found, err := gateruntime.Load(carrier.StateBuckets, anchor.FlowID, card.Snapshot.Decision)
	if err != nil {
		return command, false, err
	}
	nextStage := strings.TrimSpace(route.AdvancesTo)
	if found && activation.ActivationID == anchor.StageActivationID && activation.CardID == card.CardID && activation.Status == gateruntime.StatusRouted && activation.DecisionEventID == evt.ID() {
		if currentStage != nextStage {
			return command, false, fmt.Errorf("routed decision card state does not match its frozen outcome")
		}
		return command, true, nil
	}
	if currentStage != anchor.Stage {
		return command, false, fmt.Errorf("decision card stage is no longer current")
	}
	if !found || activation.ActivationID != anchor.StageActivationID || activation.CardID != card.CardID {
		return command, false, fmt.Errorf("decision card activation is no longer authoritative")
	}
	if err := activation.Route(evt.ID(), evt.CreatedAt()); err != nil {
		return command, false, err
	}
	if err := gateruntime.Store(carrier.StateBuckets, activation); err != nil {
		return command, false, err
	}
	cause, err := runtimeworkflowlifecycle.NewCompiledTransition(route.Transition, handlerselection.NotApplicable(), nil)
	if err != nil {
		return command, false, err
	}
	preparedState, err := (pipelineEngineStateRepo{coordinator: pc}).prepareMutation(ctx, runtimeengine.EngineMutation{Address: address, EvaluatedState: snapshot, State: runtimeengine.StateMutation{
		Transition: &cause,
		NextState:  nextStage, TriggerEventID: evt.ID(), TriggerEventType: string(evt.Type()),
		TriggeredAt: evt.CreatedAt(), StateCarrier: carrier,
	}})
	if err != nil {
		return command, false, err
	}
	effect, err := (pipelineWorkflowLifecycleOwner{coordinator: pc}).AcceptedEventEffect(anchor.Route, address.EntityID, evt, currentStage, nextStage, &cause)
	if err != nil {
		return command, false, err
	}
	effect, err = effect.WithLife(anchor.Source.Life())
	if err != nil {
		return command, false, err
	}
	effect, err = effect.WithExecutionOccurrence("gate", card.CardID)
	if err != nil {
		return command, false, err
	}
	lifecycle, err := pc.prepareWorkflowLifecycleMutation(ctx, address.FlowInstance, &preparedState.instance, []runtimeworkflowlifecycle.Effect{effect}, true)
	if err != nil {
		return command, false, err
	}
	state, err := preparedState.record()
	if err != nil {
		return command, false, err
	}
	return WorkflowEngineMutationCommand{State: state, GateRouteAdmissionRunID: card.RunID, Lifecycle: lifecycle.Commit}, false, nil
}

func workflowGateOutcomeEvent(card decisioncard.Card, parent events.Event, route gateruntime.Route) (*events.Event, error) {
	if route.Emit.Empty() || strings.TrimSpace(route.Emit.Event) == "" {
		return nil, nil
	}
	payload, err := gateruntime.BuildRoutePayload(route, card.Fields)
	if err != nil {
		return nil, err
	}
	projected, err := workflowexpr.ProjectSemanticValue(payload)
	if err != nil {
		return nil, err
	}
	raw, err := canonicaljson.MarshalPreservingNumberKinds(projected)
	if err != nil {
		return nil, err
	}
	anchor, err := card.Anchor.StageGate()
	if err != nil {
		return nil, err
	}
	eventType, err := runtimepinrouting.AdmitPublicationIdentity(route.Transition.FlowID(), route.Emit.Event, anchor.Source)
	if err != nil {
		return nil, err
	}
	envelope := events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, anchor.EntityID), anchor.Route.InstancePath)
	identity := strings.Join([]string{card.CardID, card.DecisionEventID, card.Verdict, string(eventType)}, "\x00")
	createdAt := card.DecidedAt
	if createdAt.IsZero() {
		createdAt = parent.CreatedAt()
	}
	produced, err := newWorkflowChildEvent(uuid.NewSHA1(uuid.NameSpaceOID, []byte("swarm.gate.outcome.v1\x00"+identity)).String(), events.EventType(eventType), "", raw, parent.ChainDepth()+1, anchor.Source, parent, envelope, createdAt.UTC())
	if err != nil {
		return nil, err
	}
	return &produced, nil
}

func newWorkflowChildEvent(id string, eventType events.EventType, taskID string, payload []byte, chainDepth int, source events.RoutingSource, parent events.Event, envelope events.EventEnvelope, createdAt time.Time) (events.Event, error) {
	return events.NewChildEvent(events.ChildEventInput{
		Facts: events.EventFacts{
			ID: id, Type: eventType,
			Producer: events.ProducerClaim{Type: events.EventProducerPlatform, ID: runtimeWorkflowID},
			TaskID:   taskID, Payload: payload, ChainDepth: chainDepth, RoutingSource: source,
			Envelope: envelope, CreatedAt: createdAt,
		},
		Lineage: events.LineageFromEvent(parent),
	})
}
