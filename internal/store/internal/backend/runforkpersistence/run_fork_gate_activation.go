package runforkpersistence

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkreadiness"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/division-sh/swarm/internal/store/internal/backend/decisionpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	privaterunlifecycle "github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle"
)

type runForkDecisionMaterializer interface {
	LoadTx(context.Context, *mutationprotocol.Attempt, string, bool) (decisioncard.Card, error)
	InsertTx(context.Context, *mutationprotocol.Attempt, decisioncard.Card) (bool, error)
	DecideTx(context.Context, *mutationprotocol.Attempt, decisioncard.DecideRequest) (decisioncard.DecisionOutcome, error)
	SupersedeStageTx(context.Context, *mutationprotocol.Attempt, string, string, string, string, time.Time) (bool, error)
	LoadProposedEffectTx(context.Context, *mutationprotocol.Attempt, string, bool) (decisioncard.ProposedEffectContinuation, error)
	InsertProposedEffectTx(context.Context, *mutationprotocol.Attempt, decisioncard.Card, decisioncard.ProposedEffectContinuation) (bool, error)
	LoadHumanTaskContinuationTx(context.Context, *mutationprotocol.Attempt, string) (decisioncard.HumanTaskContinuation, error)
	InsertHumanTaskTx(context.Context, *mutationprotocol.Attempt, decisioncard.Card, decisioncard.HumanTaskContinuation) (bool, error)
}

func materializeRunForkDecisionCards(ctx context.Context, decisions runForkDecisionMaterializer, attempt *mutationprotocol.Attempt, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, bindings []runForkGateActivationBinding, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	if attempt == nil {
		return fmt.Errorf("fork decision-card materialization requires private story ownership")
	}
	if projection.Source.EntityID == "" || projection.Source.FlowInstance == "" || projection.Fork.EntityID == "" || projection.Fork.FlowInstance == "" {
		return fmt.Errorf("fork decision-card materialization requires exact source and fork entity ownership")
	}
	for _, binding := range bindings {
		sourceCard, err := decisions.LoadTx(ctx, attempt, binding.Source.CardID, false)
		if err != nil {
			return fmt.Errorf("load source decision card %s for fork: %w", binding.Source.CardID, err)
		}
		if sourceCard.BundleHash != binding.Source.BundleHash || binding.Fork.BundleHash != target.BundleHash || strings.TrimSpace(target.WorkflowVersion) == "" {
			return fmt.Errorf("fork decision-card execution source disagrees with source/target activation")
		}
		forkCard := sourceCard
		forkCard.CardID = binding.Fork.CardID
		forkCard.RunID = strings.TrimSpace(forkRunID)
		forkCard.BundleHash, forkCard.WorkflowVersion = target.BundleHash, target.WorkflowVersion
		sourceAnchor, err := sourceCard.Anchor.StageGate()
		if err != nil {
			return fmt.Errorf("source decision card %s anchor: %w", sourceCard.CardID, err)
		}
		if sourceAnchor.EntityID != projection.Source.EntityID || sourceAnchor.Route.InstancePath != projection.Source.FlowInstance {
			return fmt.Errorf("source decision card %s owner does not match fork source entity ownership", sourceCard.CardID)
		}
		forkRoute, err := runfork.ProjectExecutionRoute(sourceCard.RunID, forkRunID, sourceAnchor.FlowID, sourceAnchor.Route)
		if err != nil {
			return fmt.Errorf("project fork stage_gate route: %w", err)
		}
		if forkRoute.InstancePath != projection.Fork.FlowInstance {
			return fmt.Errorf("fork stage_gate route disagrees with projected entity ownership")
		}
		forkSource, err := forkDecisionCardExecutionSource(sourceAnchor.Source, projection.Fork.FlowInstance, projection.Fork.EntityID)
		if err != nil {
			return fmt.Errorf("construct fork stage_gate source: %w", err)
		}
		forkCard.Anchor, err = decisioncard.NewStageGateAnchor(decisioncard.StageGateAnchor{
			Route: forkRoute, FlowID: sourceAnchor.FlowID,
			EntityID: projection.Fork.EntityID, Source: forkSource, Stage: sourceAnchor.Stage,
			StageActivationID: binding.Fork.ActivationID,
		})
		if err != nil {
			return fmt.Errorf("construct fork stage_gate anchor: %w", err)
		}
		forkCard.Status = decisioncard.StatusPending
		forkCard.Verdict = ""
		forkCard.Fields = semanticvalue.EmptyObject()
		forkCard.DecidedBy = ""
		forkCard.DecidedAt = time.Time{}
		forkCard.DeferredUntil = time.Time{}
		forkCard.DecisionEventID = ""
		forkCard.DeliveryReceiptID = ""
		forkCard.DeliveryRenderHash = ""
		forkCard.SupersededReason = ""
		forkCard.CreatedAt = now.UTC()
		forkCard.UpdatedAt = now.UTC()
		forkedFromCardID, err := semanticvalue.String(sourceCard.CardID)
		if err != nil {
			return fmt.Errorf("admit source decision card identity: %w", err)
		}
		forkCard.Provenance, err = sourceCard.Provenance.With("forked_from_card_id", forkedFromCardID)
		if err != nil {
			return fmt.Errorf("extend fork decision card provenance: %w", err)
		}
		forkedFromActivationID, err := semanticvalue.String(binding.Source.ActivationID)
		if err != nil {
			return fmt.Errorf("admit source gate activation identity: %w", err)
		}
		forkCard.Provenance, err = forkCard.Provenance.With("forked_from_stage_activation_id", forkedFromActivationID)
		if err != nil {
			return fmt.Errorf("extend fork decision card provenance: %w", err)
		}
		forkCard, err = decisioncard.New(forkCard)
		if err != nil {
			return fmt.Errorf("construct fork decision card: %w", err)
		}
		created, err := decisions.InsertTx(ctx, attempt, forkCard)
		if err != nil {
			return fmt.Errorf("insert fork decision card: %w", err)
		}
		if changes != nil {
			changes.Changed = changes.Changed || created
		}
		persisted, err := decisions.LoadTx(ctx, attempt, forkCard.CardID, false)
		if err != nil {
			return err
		}
		if err := validateForkDecisionCardRepeat(persisted, forkCard, target); err != nil {
			return err
		}
		if err := restoreForkDecisionCardDisposition(ctx, decisions, attempt, forkRunID, projection.Fork.EntityID, binding.Fork, sourceCard, forkCard, persisted, now); err != nil {
			return err
		}
	}
	return nil
}

func validateForkDecisionCardRepeat(persisted, expected decisioncard.Card, target contracts.BundleIdentity) error {
	if persisted.RunID != expected.RunID || persisted.BundleHash != target.BundleHash || persisted.WorkflowVersion != target.WorkflowVersion || persisted.ExecutionMode != expected.ExecutionMode || persisted.CardContentHash != expected.CardContentHash || persisted.EffectContentHash != expected.EffectContentHash || !persisted.Anchor.SemanticValue().Equal(expected.Anchor.SemanticValue()) {
		return fmt.Errorf("fork decision card repeats contradictory execution authority")
	}
	return nil
}

func restoreForkDecisionCardDisposition(ctx context.Context, decisions runForkDecisionMaterializer, attempt *mutationprotocol.Attempt, forkRunID, entityID string, activation gateruntime.Activation, source, fork, persisted decisioncard.Card, now time.Time) error {
	switch activation.Status {
	case gateruntime.StatusOpen:
	case gateruntime.StatusDecisionCommitted, gateruntime.StatusRouted:
		if strings.TrimSpace(source.Verdict) == "" || strings.TrimSpace(activation.DecisionEventID) == "" {
			return fmt.Errorf("source decision card %s lacks committed verdict evidence", source.CardID)
		}
		if persisted.Status == decisioncard.StatusDecided {
			if persisted.Verdict != source.Verdict || !persisted.Fields.Equal(source.Fields) || persisted.DecidedBy != source.DecidedBy || persisted.DecisionEventID != activation.DecisionEventID || persisted.DeliveryReceiptID != source.DeliveryReceiptID || persisted.DeliveryRenderHash != source.DeliveryRenderHash {
				return fmt.Errorf("fork decision card repeats contradictory committed evidence")
			}
			return nil
		}
		if _, err := decisions.DecideTx(ctx, attempt, decisioncard.DecideRequest{
			CardID: fork.CardID, Verdict: source.Verdict, Fields: source.Fields, PrincipalID: source.DecidedBy,
			ObservedContentHash: fork.CardContentHash, DeliveryReceiptID: source.DeliveryReceiptID, DeliveryRenderHash: source.DeliveryRenderHash,
			DecisionEventID: activation.DecisionEventID, Now: now,
		}); err != nil {
			return fmt.Errorf("restore committed fork decision card: %w", err)
		}
	case gateruntime.StatusSuperseded:
		if _, err := decisions.SupersedeStageTx(ctx, attempt, forkRunID, entityID, activation.ActivationID, activation.SupersededReason, now); err != nil {
			return fmt.Errorf("restore superseded fork decision card: %w", err)
		}
	}
	return nil
}

func (s *RunForkPostgresOwner) MaterializeRunForkDecisionCardsTx(ctx context.Context, attempt *mutationprotocol.Attempt, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, bindings []RunForkGateActivationBinding, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	return materializeRunForkDecisionCards(ctx, s.DecisionPostgresOwner, attempt, forkRunID, target, projection, bindings, now, changes)
}

func (s *RunForkSQLiteOwner) MaterializeRunForkDecisionCardsTx(ctx context.Context, attempt *mutationprotocol.Attempt, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, bindings []RunForkGateActivationBinding, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	return materializeRunForkDecisionCards(ctx, s.DecisionSQLiteOwner, attempt, forkRunID, target, projection, bindings, now, changes)
}

type runForkProposedEffectMaterializer func(context.Context, *mutationprotocol.Attempt, runfork.RunForkPlan, string, contracts.BundleIdentity, runfork.EntityProjection, *loopruntime.ForkCorrespondence, time.Time, *privaterunlifecycle.ChannelCardChanges) error

const postgresRunForkProposedEffectCardIDsQuery = `
	SELECT p.card_id, EXISTS (SELECT 1 FROM activity_attempts a WHERE a.request_event_id = p.request_event_id)
	FROM proposed_effect_continuations p
	JOIN decision_cards c ON c.card_id = p.card_id
	WHERE p.run_id = $1::uuid
	  AND p.effect->>'entity_id' = $2
	ORDER BY c.created_at, p.card_id
	FOR UPDATE OF p, c
`

const sqliteRunForkProposedEffectCardIDsQuery = `
	SELECT p.card_id, EXISTS (SELECT 1 FROM activity_attempts a WHERE a.request_event_id = p.request_event_id)
	FROM proposed_effect_continuations p
	JOIN decision_cards c ON c.card_id = p.card_id
	WHERE p.run_id = $1
	  AND CAST(json_extract(p.effect, '$.entity_id') AS TEXT) = $2
	ORDER BY c.created_at, p.card_id
`

func materializeRunForkProposedEffectCards(ctx context.Context, decisions runForkDecisionMaterializer, cardIDsQuery string, postgres bool, attempt *mutationprotocol.Attempt, plan runfork.RunForkPlan, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, correspondence *loopruntime.ForkCorrespondence, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	if attempt == nil {
		return fmt.Errorf("fork proposed-effect materialization requires private story ownership")
	}
	cut, err := newRunForkCardCut(plan)
	if err != nil {
		return err
	}
	var cardIDs []string
	started := map[string]bool{}
	var forkActivations []loopruntime.Activation
	err = attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, cardIDsQuery, plan.SourceRunID, projection.Source.EntityID)
		if err != nil {
			return fmt.Errorf("load source proposed effects for fork: %w", err)
		}
		for rows.Next() {
			var cardID string
			var callStarted bool
			if err := rows.Scan(&cardID, &callStarted); err != nil {
				_ = rows.Close()
				return err
			}
			cardIDs = append(cardIDs, cardID)
			started[cardID] = callStarted
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(cardIDs) == 0 {
			return nil
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(cardIDs) == 0 {
		return nil
	}
	if err := correspondence.RequireDestination(forkRunID, projection.Fork.EntityID); err != nil {
		return err
	}
	for _, cardID := range cardIDs {
		sourceCard, err := decisions.LoadTx(ctx, attempt, cardID, false)
		if err != nil {
			return fmt.Errorf("load source proposed-effect card %s: %w", cardID, err)
		}
		sourceContinuation, err := decisions.LoadProposedEffectTx(ctx, attempt, cardID, false)
		if err != nil {
			return fmt.Errorf("load source proposed-effect continuation %s: %w", cardID, err)
		}
		if sourceCard.RunID != plan.SourceRunID || sourceContinuation.RunID != plan.SourceRunID {
			return fmt.Errorf("source proposed effect %s belongs to another run", cardID)
		}
		if !cut.approvalOpen(sourceCard, sourceContinuation, started[cardID]) {
			continue
		}
		if err := attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
			forkActivations, err = loadRunForkEntityActivations(ctx, tx, postgres, forkRunID, projection.Fork.EntityID, projection.Fork.FlowInstance, sourceContinuation.FlowID)
			return err
		}); err != nil {
			return err
		}
		forkCard, forkContinuation, err := forkPendingProposedEffect(plan, sourceCard, sourceContinuation, forkRunID, target, projection, correspondence, forkActivations, now)
		if err != nil {
			return err
		}
		created, err := decisions.InsertProposedEffectTx(ctx, attempt, forkCard, forkContinuation)
		if err != nil {
			return fmt.Errorf("insert fork-local proposed effect: %w", err)
		}
		if changes != nil {
			changes.Changed = changes.Changed || created
		}
	}
	return nil
}

func (s *RunForkPostgresOwner) MaterializeRunForkProposedEffectCardsTx(ctx context.Context, attempt *mutationprotocol.Attempt, plan runfork.RunForkPlan, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, correspondence *loopruntime.ForkCorrespondence, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	return materializeRunForkProposedEffectCards(ctx, s.DecisionPostgresOwner, postgresRunForkProposedEffectCardIDsQuery, true, attempt, plan, forkRunID, target, projection, correspondence, now, changes)
}

func (s *RunForkSQLiteOwner) MaterializeRunForkProposedEffectCardsTx(ctx context.Context, attempt *mutationprotocol.Attempt, plan runfork.RunForkPlan, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, correspondence *loopruntime.ForkCorrespondence, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	return materializeRunForkProposedEffectCards(ctx, s.DecisionSQLiteOwner, sqliteRunForkProposedEffectCardIDsQuery, false, attempt, plan, forkRunID, target, projection, correspondence, now, changes)
}

func forkPendingProposedEffect(plan runfork.RunForkPlan, sourceCard decisioncard.Card, source decisioncard.ProposedEffectContinuation, forkRunID string, target contracts.BundleIdentity, projection runfork.EntityProjection, correspondence *loopruntime.ForkCorrespondence, forkActivations []loopruntime.Activation, now time.Time) (decisioncard.Card, decisioncard.ProposedEffectContinuation, error) {
	if err := correspondence.RequireDestination(forkRunID, projection.Fork.EntityID); err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	sourceGeneration := source.Generation
	source = source.Canonical()
	if err := source.Validate(sourceCard); err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("source proposed effect disagrees with frozen card: %w", err)
	}
	if strings.TrimSpace(target.BundleHash) == "" || strings.TrimSpace(target.WorkflowVersion) == "" {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("fork proposed effect requires admitted execution source")
	}
	if source.Generation != sourceGeneration {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("source proposed effect has noncanonical generation")
	}
	if source.EntityID != projection.Source.EntityID || source.FlowInstance != projection.Source.FlowInstance {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("source proposed effect %s owner does not match fork source entity ownership", source.ActivityID)
	}
	if source.RunID != plan.SourceRunID || sourceCard.RunID != plan.SourceRunID {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("pending effect disagrees with captured source run")
	}
	replyID, err := projectRunForkReplyReference(plan.SourceRunID, forkRunID, plan.ReplyContexts, source.ReplyContextID)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	fork := source
	fork.BundleHash, fork.WorkflowVersion = target.BundleHash, target.WorkflowVersion
	fork.RunID = strings.TrimSpace(forkRunID)
	fork.SourceRunID = fork.RunID
	fork.EntityID = projection.Fork.EntityID
	fork.FlowInstance = projection.Fork.FlowInstance
	fork.ReplyContextID = replyID
	fork.SourceEventID = activityidentity.ForkLineageEventID(fork.RunID, source.SourceEventID)
	if source.ParentEventID != "" {
		fork.ParentEventID = activityidentity.ForkLineageEventID(fork.RunID, source.ParentEventID)
	}
	if source.Generation != (attemptgeneration.Generation{}) {
		ref, err := correspondence.AdmitSource(source.Generation)
		if err != nil {
			return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
		}
		child, err := correspondence.Bind(ref)
		if err != nil {
			return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
		}
		if err := correspondence.ValidateChild(child, forkActivations); err != nil {
			return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
		}
		fork.Generation = child.Generation()
	}
	owner, err := activityidentity.ParseOwnerKey(fork.NodeID)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, fmt.Errorf("fork proposed effect %s owner identity: %w", fork.ActivityID, err)
	}
	fact := activityidentity.Fact{
		RunID: fork.RunID, SourceEventID: fork.SourceEventID, ParentEventID: fork.ParentEventID,
		EntityID: fork.EntityID, Owner: owner, ExecutionFlowID: fork.FlowID,
		HandlerEventKey: fork.HandlerEventKey, ActivityID: fork.ActivityID, Tool: fork.Tool,
		Attempt: 1, RevisionID: fork.Generation.RevisionID,
	}
	fork.RequestEventID = activityidentity.RequestEventID(fact)
	sourceAnchor, err := sourceCard.Anchor.ProposedEffect()
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	fork.CardID = decisioncard.ProposedEffectCardID(fork.RequestEventID, sourceAnchor.Decision)
	fork.State = decisioncard.ProposedEffectPending
	fork.Verdict = ""
	fork.DecisionEventID = ""
	fork.RouteEventID = ""
	fork.SupersededReason = ""
	fork.CreatedAt = now.UTC()
	fork.UpdatedAt = now.UTC()
	effect, err := fork.EffectValue()
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	fork.EffectContentHash, err = canonicaljson.HashValue(effect)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	scope := sourceAnchor.Scope
	scope.FlowInstance = fork.FlowInstance
	scope.EntityID = fork.EntityID
	forkSource, err := forkDecisionCardExecutionSource(sourceAnchor.Source, fork.FlowInstance, fork.EntityID)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	anchor, err := decisioncard.NewProposedEffectAnchor(decisioncard.ProposedEffectAnchor{
		RequestEventID: fork.RequestEventID, ActivityID: fork.ActivityID, Decision: sourceAnchor.Decision, Scope: scope,
		Source: forkSource,
	})
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	forkCard := sourceCard
	forkCard.BundleHash, forkCard.WorkflowVersion = target.BundleHash, target.WorkflowVersion
	forkCard.CardID = fork.CardID
	forkCard.RunID = fork.RunID
	forkCard.Anchor = anchor
	forkCard.EffectContentHash = fork.EffectContentHash
	forkCard.Status = decisioncard.StatusPending
	forkCard.Verdict = ""
	forkCard.Fields = semanticvalue.EmptyObject()
	forkCard.DecidedBy = ""
	forkCard.DecidedAt = time.Time{}
	forkCard.DeferredUntil = time.Time{}
	forkCard.DecisionEventID = ""
	forkCard.DeliveryReceiptID = ""
	forkCard.DeliveryRenderHash = ""
	forkCard.SupersededReason = ""
	forkCard.CreatedAt = now.UTC()
	forkCard.UpdatedAt = now.UTC()
	forkedFromCardID, _ := semanticvalue.String(sourceCard.CardID)
	forkCard.Provenance, err = sourceCard.Provenance.With("forked_from_card_id", forkedFromCardID)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	forkedFromRequestID, _ := semanticvalue.String(source.RequestEventID)
	forkCard.Provenance, err = forkCard.Provenance.With("forked_from_request_event_id", forkedFromRequestID)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	forkCard, err = decisioncard.New(forkCard)
	if err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	if err := fork.Validate(forkCard); err != nil {
		return decisioncard.Card{}, decisioncard.ProposedEffectContinuation{}, err
	}
	return forkCard, fork, nil
}

func forkDecisionCardExecutionSource(source events.RoutingSource, flowInstance, entityID string) (events.RoutingSource, error) {
	route := source.Route()
	route.FlowInstance = strings.Trim(strings.TrimSpace(flowInstance), "/")
	route.EntityID = strings.TrimSpace(entityID)
	var projected events.RoutingSource
	var err error
	switch source.Kind() {
	case events.RoutingSourceRoot:
		projected, err = events.NewRootRoutingSource(route.EntityID)
	case events.RoutingSourceStaticFlow:
		projected, err = events.NewStaticFlowRoutingSource(route)
	case events.RoutingSourceConcreteTemplateInstance:
		projected, err = events.NewConcreteTemplateInstanceRoutingSource(route)
	default:
		return events.RoutingSource{}, fmt.Errorf("fork decision-card source kind %q is not an execution source", source.Kind().StorageCode())
	}
	if err != nil {
		return events.RoutingSource{}, err
	}
	return projected.WithLife(source.Life())
}

func materializeRunForkHumanTasks(ctx context.Context, attempt *mutationprotocol.Attempt, decisions runForkDecisionMaterializer, plan runfork.RunForkPlan, projection runforkreadiness.Projection, childRunID string, target contracts.BundleIdentity, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
	historical := !plan.CurrentState()
	ids, err := decisionpersistence.ForkHumanTaskIDsTx(ctx, attempt, plan.SourceRunID, historical)
	if err != nil {
		return err
	}
	var cut runForkCardCut
	type requester struct{ flow, name string }
	declared := make(map[requester]bool, len(projection.Blueprints))
	for _, actor := range projection.Blueprints {
		declared[requester{actor.Config.FlowID, actor.Identity.AgentID()}] = true
	}
	if historical && len(ids) != 0 {
		cut, err = newRunForkCardCut(plan)
		if err != nil {
			return err
		}
	}
	for _, id := range ids {
		card, err := decisions.LoadTx(ctx, attempt, id, false)
		if err != nil {
			return err
		}
		continuation, err := decisions.LoadHumanTaskContinuationTx(ctx, attempt, id)
		if err != nil {
			return err
		}
		if historical && !cut.certainlyOpen(card, continuation) {
			continue
		}
		// Global task scope does not change the requesting agent's owning flow.
		anchor, err := card.Anchor.HumanTask()
		if err != nil {
			return err
		}
		if !declared[requester{anchor.Source.Route().FlowID, anchor.RequesterAgentID}] {
			continue
		}
		child, projected, err := forkPendingHumanTask(plan, card, continuation, childRunID, target, now)
		if err != nil {
			return fmt.Errorf("project fork human task %s: %w", id, err)
		}
		changed, err := decisions.InsertHumanTaskTx(ctx, attempt, child, projected)
		if err != nil {
			return fmt.Errorf("insert fork human task %s: %w", id, err)
		}
		changes.Changed = changes.Changed || changed
	}
	return nil
}

type runForkCardCut struct {
	now        bool
	events     map[string]bool
	owed       map[string]bool
	deliveries map[string][]runfork.RunForkPendingWork
}

func newRunForkCardCut(plan runfork.RunForkPlan) (runForkCardCut, error) {
	ids, ok := plan.HistoricalEventIDs(plan.ForkPoint.Revision)
	if !ok {
		return runForkCardCut{}, fmt.Errorf("card selection requires the fixed fork cut")
	}
	cut := runForkCardCut{now: plan.CurrentState(), events: make(map[string]bool, len(ids)), owed: make(map[string]bool), deliveries: make(map[string][]runfork.RunForkPendingWork)}
	for _, id := range ids {
		cut.events[id] = true
	}
	for _, delivery := range plan.PendingWork {
		if delivery.DeliveryID != "" {
			cut.deliveries[delivery.EventID] = append(cut.deliveries[delivery.EventID], delivery)
		} else if delivery.Classification == runfork.RunForkPendingClassificationPending {
			cut.owed[delivery.EventID] = true
		}
	}
	return cut, nil
}

// approvalOpen reads the approval from the cut itself. An answer that hasn't
// taken effect there leaves it open: its outcome isn't published, or its call is
// requested and hasn't started. A source answer never authorizes the fork.
func (c runForkCardCut) approvalOpen(card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation, started bool) bool {
	if c.now && card.Status == decisioncard.StatusSuperseded {
		return false
	}
	if _, inherited := card.Provenance.Lookup("forked_from_card_id"); !c.now && !inherited && !c.handled(continuation) {
		return false
	}
	switch {
	case continuation.DecisionEventID == "":
		// The end of the run follows every cut. No other withdrawal can be placed.
		return card.Status == decisioncard.StatusPending || strings.HasPrefix(card.SupersededReason, "run_")
	case continuation.Verdict == "approve":
		return !c.events[continuation.RequestEventID] || c.owed[continuation.RequestEventID] && !started
	default:
		return !c.events[decisioncard.ProposedEffectOutcomeEventID(card.CardID, continuation.DecisionEventID, continuation.Verdict)]
	}
}

// handled reports whether the handler that asks for the approval had finished.
// If it hadn't, the fork handles its event again and asks again.
func (c runForkCardCut) handled(continuation decisioncard.ProposedEffectContinuation) bool {
	return c.events[continuation.SourceEventID] && !slices.ContainsFunc(c.deliveries[continuation.SourceEventID], func(delivery runfork.RunForkPendingWork) bool {
		node, ok := delivery.DeliveryRoute.Recipient.Node()
		target := delivery.DeliveryRoute.Target
		return ok && activityidentity.MustNodeOwner(node).Key() == continuation.NodeID &&
			(target.Empty() || target.Route().FlowInstance == continuation.FlowInstance) &&
			delivery.Status != string(deliverylifecycle.StatusDelivered)
	})
}

func (c runForkCardCut) certainlyOpen(card decisioncard.Card, continuation decisioncard.HumanTaskContinuation) bool {
	if !c.events[continuation.SourceEventID] || c.events[card.DecisionEventID] || c.events[continuation.OutcomeEventID] ||
		card.Status == decisioncard.StatusSuperseded || continuation.State == decisioncard.HumanTaskContinuationSuperseded {
		return false
	}
	if (card.Status == decisioncard.StatusDecided && card.DecisionEventID == "") ||
		(card.Status == decisioncard.StatusExpired && continuation.OutcomeEventID == "") {
		return false
	}
	anchor, err := card.Anchor.HumanTask()
	if err != nil {
		return false
	}
	var match *runfork.RunForkPendingWork
	for _, delivery := range c.deliveries[continuation.SourceEventID] {
		if delivery.EventName == string(events.EventTypePlatformAgentDirective) || !matchesForkHumanTaskRequester(card.RunID, anchor, delivery.DeliveryRoute) {
			continue
		}
		if match != nil {
			return false
		}
		match = &delivery
	}
	return match != nil && match.SourceExecution.Started &&
		(match.Status == string(deliverylifecycle.StatusDelivered) || match.Status == string(deliverylifecycle.StatusDeadLetter))
}

func matchesForkHumanTaskRequester(runID string, task decisioncard.HumanTaskAnchor, route events.DeliveryRoute) bool {
	identity, requester := route.AgentIdentity, task.Source.Route()
	if identity.RunID != runID || identity.AgentID() != task.RequesterAgentID || route.Recipient.ID() != task.RequesterAgentID {
		return false
	}
	if identity.Route.Presence == agentidentity.RouteRoot {
		if requester.FlowID != "." || requester.FlowInstance != runID {
			return false
		}
	} else if identity.Route.InstancePath != requester.FlowInstance || identity.Route.ScopeKey != requester.FlowID {
		return false
	}
	if route.Target.Empty() {
		return requester.EntityID == ""
	}
	return route.Target.Route() == requester
}

func forkPendingHumanTask(plan runfork.RunForkPlan, card decisioncard.Card, continuation decisioncard.HumanTaskContinuation, childRunID string, target contracts.BundleIdentity, now time.Time) (decisioncard.Card, decisioncard.HumanTaskContinuation, error) {
	fail := func(err error) (decisioncard.Card, decisioncard.HumanTaskContinuation, error) {
		return decisioncard.Card{}, decisioncard.HumanTaskContinuation{}, err
	}
	if card.RunID != plan.SourceRunID {
		return fail(fmt.Errorf("fork human task requires its exact source run"))
	}
	if err := continuation.Validate(card); err != nil {
		return fail(err)
	}
	anchor, err := card.Anchor.HumanTask()
	if err != nil {
		return fail(err)
	}
	anchor.Source, err = runfork.ProjectProducerOwnership(plan.SourceRunID, childRunID, anchor.Source)
	if err != nil {
		return fail(err)
	}
	if anchor.Scope.FlowInstance == plan.SourceRunID {
		anchor.Scope.FlowInstance = childRunID
	}
	if anchor.Scope.EntityID == plan.SourceRunID {
		anchor.Scope.EntityID = childRunID
	}
	anchor.OperationID, err = decisioncard.NewHumanTaskOperationID(childRunID, "forked_from:"+anchor.OperationID.String())
	if err != nil {
		return fail(err)
	}
	replyID, err := projectRunForkReplyReference(plan.SourceRunID, childRunID, plan.ReplyContexts, continuation.ReplyContextID)
	if err != nil {
		return fail(err)
	}
	child := card
	child.Anchor, err = decisioncard.NewHumanTaskAnchor(anchor)
	if err != nil {
		return fail(err)
	}
	child.CardID, child.RunID = decisioncard.HumanTaskCardID(childRunID, anchor.OperationID), childRunID
	child.BundleHash, child.WorkflowVersion = target.BundleHash, target.WorkflowVersion
	child.Fields, child.Verdict, child.DecidedBy = semanticvalue.EmptyObject(), "", ""
	child.DecidedAt, child.DeferredUntil = time.Time{}, time.Time{}
	child.DecisionEventID, child.SupersededReason = "", ""
	child.DeliveryReceiptID, child.DeliveryRenderHash = "", ""
	requestEventID := activityidentity.ForkLineageEventID(childRunID, continuation.SourceEventID)
	provenance := []struct{ key, id string }{
		{"forked_from_card_id", card.CardID}, {"logical_operation_id", anchor.OperationID.String()}, {"source_event_id", requestEventID},
	}
	for _, entry := range provenance {
		id, _ := semanticvalue.String(entry.id)
		child.Provenance, err = child.Provenance.With(entry.key, id)
		if err != nil {
			return fail(err)
		}
	}
	child, err = decisioncard.New(child)
	if err != nil {
		return fail(err)
	}
	// The admitted request time, deadline and weekly window travel together.
	child.UpdatedAt = decisioncard.CanonicalTimestamp(now)
	continuation.CardID, continuation.RunID = child.CardID, childRunID
	continuation.RequesterRoute, continuation.ReplyContextID = anchor.Source.Route(), replyID
	continuation.SourceEventID, continuation.OutcomeEventID = requestEventID, ""
	continuation.DeferredUntil, continuation.DeferCause = time.Time{}, ""
	continuation.State, continuation.RequeueCount = decisioncard.HumanTaskContinuationPending, 0
	continuation.UpdatedAt = child.UpdatedAt
	return child, continuation, continuation.Validate(child)
}
