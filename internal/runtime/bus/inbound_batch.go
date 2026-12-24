package bus

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimeprovideroutput "github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

type InboundDeliveryBatch struct {
	Provider          string
	Admission         providertriggers.PublicationAdmission
	AuthorSubjectType string
	AuthorSubjectID   string
	Events            []InboundDeliveryEvent
}

type InboundDeliveryEvent struct {
	Event         events.Event
	Kind          runtimeprovideroutput.Kind
	Authorization runtimeprovideroutput.Authorization
}

// PrepareInboundEvidence uses the same pinned payload owner before the closed
// inbound mutation, so rejection cannot call runtime diagnostics under SQL locks.
func (eb *EventBus) PrepareInboundEvidence(ctx context.Context, event events.Event) (events.Event, error) {
	var absent events.Event
	if eb == nil {
		return absent, fmt.Errorf("inbound evidence requires the event bus")
	}
	_, admitted, err := eb.admitPublicationEventFacts(ctx, event)
	if err != nil {
		return absent, err
	}
	if err := events.ValidateNamedEvent(admitted, events.EventAdmissionDiagnosticDirect, events.EventTypePlatformInboundRecord); err != nil {
		return absent, err
	}
	return admitted.Event(), nil
}

type authenticatedProviderPublicationKey struct{}

type authenticatedProviderPublication struct {
	eventID   string
	source    events.RouteIdentity
	provider  string
	kind      runtimeprovideroutput.Kind
	account   string
	admission providertriggers.PublicationAdmission
	ordinal   int
	count     int
}

func authenticatedProviderPublicationForEvent(ctx context.Context, event events.Event) (authenticatedProviderPublication, bool) {
	admission, ok := ctx.Value(authenticatedProviderPublicationKey{}).(authenticatedProviderPublication)
	return admission, ok && admission.eventID == event.ID() && admission.source == event.RoutingSource().Route()
}

// providerRawSettlementAdmission is minted only by the typed inbound batch
// owner. Generic publication paths cannot construct deliberate raw emptiness.
type providerRawSettlementAdmission struct {
	eventID string
	source  events.RouteIdentity
}

func (a providerRawSettlementAdmission) authorizes(projected, inbound events.Event, plan RoutePlan) bool {
	if strings.TrimSpace(a.eventID) == "" || a.eventID != projected.ID() || a.eventID != inbound.ID() ||
		!events.SameRouteIdentity(a.source, projected.RoutingSource().Route()) ||
		!events.SameRouteIdentity(a.source, inbound.RoutingSource().Route()) ||
		inbound.HasTargetRoute() || len(inbound.TargetRoutes()) != 0 {
		return false
	}
	if projected.HasTargetRoute() || len(projected.TargetRoutes()) != 0 {
		return false
	}
	// The exact compiled declaration admits raw transport evidence independently
	// of whether any concrete business receiver exists. Addresses cannot prove it.
	owner := plan.ordinarySource.route
	return owner.FlowID == a.source.FlowID && a.source.EntityID == "" && a.source.FlowInstance == "" &&
		len(plan.DeliveryRoutes()) == 0 && plan.TargetFailure.Empty() && !plan.CanonicalRouteOwnerMatched()
}

// InboundDeliveryPlan is the immutable runtime half of a closed inbound
// publication operation. The selected store receives only CommitCommands;
// PreparedPublications remain EventBus-owned for post-commit dispatch.
type InboundDeliveryPlan struct {
	admission providertriggers.PublicationAdmission
	events    []InboundDeliveryEvent
	prepared  []PreparedPublish
	commands  []PublicationCommand
	storeOnly bool
}

func (p InboundDeliveryPlan) Admission() providertriggers.PublicationAdmission { return p.admission }

func (p InboundDeliveryPlan) PreparedPublications() []PreparedPublish {
	return append([]PreparedPublish(nil), p.prepared...)
}

func (p InboundDeliveryPlan) CommitCommands() []PublicationCommand {
	return append([]PublicationCommand(nil), p.commands...)
}

func (p InboundDeliveryPlan) Events() []InboundDeliveryEvent {
	return append([]InboundDeliveryEvent(nil), p.events...)
}

// ReconcileInboundConstruction consumes a proven rolled-back coordinate, not
// a generic duplicate error. The complete next batch must be planned afresh.
func (eb *EventBus) ReconcileInboundConstruction(ctx context.Context, plan InboundDeliveryPlan, owner runtimeflowidentity.RunScopedFlowInstance) error {
	return eb.reconcileConstruction(ctx, plan.prepared, plan.commands, owner)
}

// ReconcileEngineConstruction applies the same check to a step's whole batch.
func (eb *EventBus) ReconcileEngineConstruction(ctx context.Context, plans []runtimeengine.DurablePublicationPlan, owner runtimeflowidentity.RunScopedFlowInstance) error {
	prepared, commands := make([]PreparedPublish, len(plans)), make([]PublicationCommand, len(plans))
	for index, value := range plans {
		plan, ok := value.(EnginePublicationPlan)
		if !ok {
			return fmt.Errorf("construction reconciliation requires canonical publication plans")
		}
		prepared[index], commands[index] = plan.prepared, plan.command
	}
	return eb.reconcileConstruction(ctx, prepared, commands, owner)
}

// nextConstructionPlan releases one failed publication's own claim and says
// whether it may be planned once more against the receiver's elected constructor.
func (eb *EventBus) nextConstructionPlan(ctx context.Context, elections *pipeline.ConstructionElections, prepared PreparedPublish, command PublicationCommand, rolledBack *runtimeflowidentity.RunScopedFlowInstance, commitErr error) (bool, error) {
	return elections.Next(rolledBack, errors.Join(commitErr, prepared.publicationClaim.Release(ctx)), func(owner runtimeflowidentity.RunScopedFlowInstance) error {
		return eb.reconcileConstruction(ctx, []PreparedPublish{prepared}, []PublicationCommand{command}, owner)
	})
}

func (eb *EventBus) reconcileConstruction(ctx context.Context, prepared []PreparedPublish, commands []PublicationCommand, owner runtimeflowidentity.RunScopedFlowInstance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for index, command := range commands {
		for _, activation := range command.Activations {
			if activation.Readiness.RunID != owner.RunID || activation.Identity.Route() != owner.Route {
				continue
			}
			if !eb.constructionMayReuse(prepared[index], activation) {
				return pipeline.ErrConstructionNotReusable
			}
			return eb.validateElectedConstruction(ctx, owner, activation)
		}
	}
	return fmt.Errorf("rolled-back construction is absent from the exact plan")
}

func (eb *EventBus) validateElectedConstruction(ctx context.Context, owner runtimeflowidentity.RunScopedFlowInstance, activation pipeline.FlowInstanceActivationPlan) error {
	reader := eb.durable.ConstructionPublications
	if reader == nil {
		return fmt.Errorf("construction reconciliation requires its durable receipt owner")
	}
	winner, err := reader.LoadFlowConstructionPublication(ctx, owner, activation.Identity.EntityID)
	if err != nil {
		return err
	}
	if winner.Identity != activation.Identity {
		return fmt.Errorf("elected construction contradicts its proposed structural owner")
	}
	if err := winner.Identity.ValidateConstruction(eb.semanticSource, owner.RunID); err != nil {
		return err
	}
	schema, found := eb.semanticSource.FlowSchemaByID(winner.Identity.TemplateID)
	if !found || schema.Instance.Empty() {
		return fmt.Errorf("construction reconciliation requires its declared receiver key")
	}
	key := schema.Instance.Path()
	actual, err := runtimepinrouting.DescriptorAddressFields(winner.Fields)
	if err != nil {
		return err
	}
	proposed, err := runtimepinrouting.DescriptorAddressFields(activation.Instance.Fields)
	if err != nil || actual["state."+key] == "" || actual["state."+key] != proposed["state."+key] {
		return errors.Join(err, fmt.Errorf("elected construction contradicts its selected key"))
	}
	return nil
}

func (eb *EventBus) constructionMayReuse(prepared PreparedPublish, activation pipeline.FlowInstanceActivationPlan) bool {
	if activation.Identity.TemplateID == semanticview.RootExecutionFlowID(eb.semanticSource) && activation.Identity.InstancePath == prepared.Event.RunID() {
		return prepared.Event.RoutingSource().Kind() == events.RoutingSourceExternalIngress
	}
	graph := runtimepinrouting.CompileConnectGraph(eb.semanticSource)
	for _, compiled := range graph.MatchingPlans(prepared.Event) {
		if compiled.InstanceKey() == nil || compiled.InstanceKey().Mode() != runtimecontracts.FlowInputResolutionModeSelectOrCreate {
			continue
		}
		identity, err := runtimepinrouting.ConnectPlanIdentity(compiled)
		if err != nil {
			continue
		}
		for _, evaluated := range prepared.plan.ConnectEvaluation.Plans() {
			if evaluated.PlanIdentity() != identity || evaluated.Resolution() != events.ConnectPlanResolved {
				continue
			}
			for _, target := range evaluated.Targets() {
				if target.FlowID == activation.Identity.TemplateID && target.FlowInstance == activation.Identity.InstancePath && target.EntityID == activation.Identity.EntityID {
					return true
				}
			}
		}
	}
	return false
}

// ProviderOutputAuthorizationVerifier is the current immutable verified-pack
// catalog owner used to reject fabricated or stale normalized outputs before a
// selected-store mutation begins.
type ProviderOutputAuthorizationVerifier interface {
	VerifyProviderOutputAuthorization(runtimeprovideroutput.Authorization) error
}

// PrepareInboundDeliveryBatch performs admission and canonical route planning
// before the selected-store operation starts. No transaction capability is
// accepted or returned.
func (eb *EventBus) PrepareInboundDeliveryBatch(ctx context.Context, batch InboundDeliveryBatch) (InboundDeliveryPlan, error) {
	return eb.prepareInboundDeliveryBatch(ctx, batch, false)
}

// PrepareStoredInboundDeliveryBatch keeps ordinary publication facts but cannot
// attach executable consequences in this process. Recovery must already join.
func (eb *EventBus) PrepareStoredInboundDeliveryBatch(ctx context.Context, batch InboundDeliveryBatch) (InboundDeliveryPlan, error) {
	if eb == nil {
		return InboundDeliveryPlan{}, fmt.Errorf("event bus is required")
	}
	if err := eb.pipelineSweepMu.acquire(ctx); err != nil {
		return InboundDeliveryPlan{}, err
	}
	closed := eb.pipelineRecoveryClosed
	eb.pipelineSweepMu.release()
	if !closed {
		return InboundDeliveryPlan{}, fmt.Errorf("store-only intake requires joined pipeline recovery")
	}
	return eb.prepareInboundDeliveryBatch(ctx, batch, true)
}

func (eb *EventBus) prepareInboundDeliveryBatch(ctx context.Context, batch InboundDeliveryBatch, storeOnly bool) (InboundDeliveryPlan, error) {
	if eb == nil {
		return InboundDeliveryPlan{}, fmt.Errorf("event bus is required")
	}
	validated, err := preflightInboundDeliveryBatch(eb.providerOutputAuthorizationVerifier(), batch)
	if err != nil {
		return InboundDeliveryPlan{}, err
	}
	outputConsumers := runtimepinrouting.NewOutputConsumerResolver(eb.semanticSource)
	for index, item := range validated.Events {
		if err := validated.Admission.ValidateOutput(eb.sourceArtifactFact.BundleHash(), validated.Provider, index, len(validated.Events), item.Event, item.Kind, item.Authorization); err != nil {
			return InboundDeliveryPlan{}, err
		}
	}
	plan := InboundDeliveryPlan{admission: validated.Admission, events: append([]InboundDeliveryEvent(nil), validated.Events...), storeOnly: storeOnly}
	activationOwners := make(map[runtimeflowidentity.Route]int)
	var runProposal pipeline.FlowInstanceRunProposal
	release := func(cause error) (InboundDeliveryPlan, error) {
		for _, prepared := range plan.prepared {
			cause = errors.Join(cause, eb.AbandonPreparedPublish(context.WithoutCancel(ctx), prepared))
		}
		return InboundDeliveryPlan{}, cause
	}
	for index, item := range validated.Events {
		itemCtx := context.WithValue(ctx, authenticatedProviderPublicationKey{}, authenticatedProviderPublication{
			eventID: item.Event.ID(), source: item.Event.RoutingSource().Route(), kind: item.Kind,
			provider: validated.Provider, account: validated.Admission.OperatorAccount(),
			admission: validated.Admission, ordinal: index, count: len(validated.Events),
		})
		if item.Kind == runtimeprovideroutput.KindRaw {
			itemCtx = withoutProviderOutputAuthorization(itemCtx)
		} else {
			itemCtx = withProviderOutputAuthorization(itemCtx, item.Authorization)
		}
		preparedCtx, admitted, err := eb.admitPublishEvent(itemCtx, item.Event)
		if err != nil {
			return release(markSubmittedInboundValidation(err))
		}
		runProposal, err = eb.preparePublicationRunProposal(preparedCtx, admitted, runProposal)
		if err != nil {
			return release(err)
		}
		preparedCtx, err = eb.previewInboundConstructions(preparedCtx, admitted.Event().RunID(), plan.commands)
		if err != nil {
			return release(err)
		}
		rawSettlement := eb.admitProviderRawSettlement(validated, index, admitted.Event(), outputConsumers)
		prepared, command, err := eb.prepareClosedPublication(preparedCtx, eventBusCommitPublishPlan{
			bus: eb, event: admitted.Event(), admitted: admitted, providerRawSettlement: rawSettlement, runProposal: runProposal,
			outputConsumers: outputConsumers, storeOnly: storeOnly,
		})
		if err != nil {
			return release(err)
		}
		ownedActivations := command.Activations[:0]
		for _, activation := range command.Activations {
			route := activation.Identity.Route()
			if _, owned := activationOwners[route]; owned {
				continue
			}
			activationOwners[route] = len(plan.commands)
			ownedActivations = append(ownedActivations, activation)
		}
		command.Activations = ownedActivations
		command.Commit.inbound = &preparedInboundPublication{
			admission: validated.Admission, eventID: command.Commit.Event.ID(),
			authenticated: item.Event.Clone(), normalized: admitted.Event().Clone(),
			bundleHash: eb.sourceArtifactFact.BundleHash(), provider: validated.Provider,
			ordinal: index, count: len(validated.Events), kind: item.Kind, authorization: item.Authorization,
		}
		if err := command.ValidateInbound(validated.Admission); err != nil {
			return release(fmt.Errorf("canonicalize inbound activation ownership: %w", err))
		}
		plan.prepared = append(plan.prepared, prepared)
		plan.commands = append(plan.commands, command)
	}
	return plan, nil
}

func (eb *EventBus) previewInboundConstructions(ctx context.Context, runID string, commands []PublicationCommand) (context.Context, error) {
	ctx = withConnectRoutePlanPreview(ctx)
	for _, command := range commands {
		var err error
		ctx, err = eb.deliveryPlanner.previewPreparedConstructions(ctx, runID, command.Activations)
		if err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

func (eb *EventBus) admitProviderRawSettlement(batch InboundDeliveryBatch, ordinal int, evt events.Event, outputConsumers *runtimepinrouting.OutputConsumerResolver) providerRawSettlementAdmission {
	if eb == nil || eb.semanticSource == nil || ordinal < 0 || ordinal >= len(batch.Events) {
		return providerRawSettlementAdmission{}
	}
	output := batch.Events[ordinal]
	if output.Kind != runtimeprovideroutput.KindRaw || batch.Admission.ValidateOutput(eb.sourceArtifactFact.BundleHash(), batch.Provider, ordinal, len(batch.Events), evt, output.Kind, output.Authorization) != nil {
		return providerRawSettlementAdmission{}
	}
	source := evt.RoutingSource()
	if source.Kind() != events.RoutingSourceExternalIngress || source.Authority() != events.RoutingSourceAuthorityProviderAdmissionPlan {
		return providerRawSettlementAdmission{}
	}
	sourceRoute := source.Route().Normalized()
	if sourceRoute.FlowID == "" || sourceRoute.EntityID != "" || sourceRoute.FlowInstance != "" || evt.HasTargetRoute() || len(evt.TargetRoutes()) != 0 {
		return providerRawSettlementAdmission{}
	}
	if outputConsumers.Classify(string(evt.Type()), source).HasRuntimeConsumer() {
		return providerRawSettlementAdmission{}
	}
	return providerRawSettlementAdmission{eventID: evt.ID(), source: sourceRoute}
}

func (eb *EventBus) AbandonInboundDeliveryPlan(ctx context.Context, plan InboundDeliveryPlan) error {
	var result error
	for _, prepared := range plan.prepared {
		result = errors.Join(result, eb.AbandonPreparedPublish(ctx, prepared))
	}
	return result
}

// ApplyInboundDeliveryCommit binds selected-store evidence to the exact plans
// that produced it. Dispatch remains a separate post-commit step.
func (eb *EventBus) ApplyInboundDeliveryCommit(ctx context.Context, plan InboundDeliveryPlan, committed []CommittedPublication) ([]PreparedPublish, error) {
	if plan.storeOnly {
		return nil, fmt.Errorf("store-only inbound publication cannot attach execution")
	}
	if len(committed) != len(plan.prepared) {
		return nil, fmt.Errorf("committed inbound publication evidence count differs from prepared batch")
	}
	prepared := append([]PreparedPublish(nil), plan.prepared...)
	var finalizationErr error
	for index := range prepared {
		itemCtx := ctx
		if committed[index].Acknowledged && committed[index].AppendOutcome == EventAppendInserted {
			itemCtx = context.WithValue(ctx, inboundAttachmentKey{}, inboundAttachmentCheck{runID: prepared[index].Event.RunID()})
		}
		consequences, err := eb.finalizeCommittedPublicationConsequences(itemCtx, prepared[index], committed[index], false)
		prepared[index] = consequences.prepared
		finalizationErr = errors.Join(finalizationErr, err)
	}
	if finalizationErr != nil {
		return nil, errors.Join(finalizationErr, eb.AbandonInboundDeliveryPlan(context.WithoutCancel(ctx), plan))
	}
	return prepared, nil
}

// CompleteStoredInboundDeliveryCommit checks acknowledged native evidence and
// releases preparation custody without activation, readiness or handoff.
func (eb *EventBus) CompleteStoredInboundDeliveryCommit(ctx context.Context, plan InboundDeliveryPlan, committed []CommittedPublication) (valid bool, err error) {
	if !plan.storeOnly {
		return false, fmt.Errorf("stored inbound completion requires its store-only plan")
	}
	defer func() { err = errors.Join(err, eb.AbandonInboundDeliveryPlan(context.WithoutCancel(ctx), plan)) }()
	if len(committed) != len(plan.prepared) {
		return false, fmt.Errorf("committed inbound publication evidence count differs from prepared batch")
	}
	for index, evidence := range committed {
		if err := evidence.Validate(); err != nil {
			return false, err
		}
		if !evidence.Acknowledged {
			return false, fmt.Errorf("stored inbound publication lacks commit acknowledgement")
		}
		if _, err := plan.prepared[index].withAcceptedPublicationStage(evidence.AcceptedStage); err != nil {
			return false, err
		}
		for _, proof := range evidence.DeliveryHandoffs {
			if proof.EventID() != plan.prepared[index].Event.ID() {
				return false, fmt.Errorf("stored inbound handoff contradicts prepared event")
			}
		}
	}
	return true, nil
}

func preflightInboundDeliveryBatch(verifier ProviderOutputAuthorizationVerifier, batch InboundDeliveryBatch) (InboundDeliveryBatch, error) {
	provider := batch.Provider
	if err := runtimepaths.ValidateFlowSegment(provider); err != nil {
		return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery batch requires an exact portable provider directory key: %w", err)
	}
	if len(batch.Events) < 1 || len(batch.Events) > 2 {
		return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery batch requires raw plus zero or one normalized event")
	}
	validated := batch
	validated.Provider = provider
	validated.AuthorSubjectType = strings.TrimSpace(validated.AuthorSubjectType)
	validated.AuthorSubjectID = strings.TrimSpace(validated.AuthorSubjectID)
	if (validated.AuthorSubjectType == "") != (validated.AuthorSubjectID == "") {
		return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery author subject requires type and id together")
	}
	validated.Events = append([]InboundDeliveryEvent(nil), batch.Events...)
	for index := range validated.Events {
		item := &validated.Events[index]
		authorization := item.Authorization
		switch item.Kind {
		case runtimeprovideroutput.KindRaw:
			if index != 0 {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery raw provider output must be ordinal 0")
			}
			if !authorization.Empty() {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d raw provider output must not carry normalized-output authorization", index)
			}
			item.Authorization = runtimeprovideroutput.Authorization{}
		case runtimeprovideroutput.KindNormalized:
			if index != 1 {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery normalized provider output must be ordinal 1")
			}
			if !authorization.Valid() {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d normalized provider output requires complete verified-pack authorization", index)
			}
			eventName := strings.TrimSpace(string(item.Event.Type()))
			if authorization.Provider() != provider || authorization.Event() != eventName {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d normalized provider output authorization does not match provider/event", index)
			}
			if verifier == nil {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d normalized provider output has no current compiled authorization owner", index)
			}
			if err := verifier.VerifyProviderOutputAuthorization(authorization); err != nil {
				return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d normalized provider output authorization is stale or mismatched against the current compiled owner: %w", index, err)
			}
			item.Authorization = authorization
		default:
			return InboundDeliveryBatch{}, fmt.Errorf("inbound delivery event %d requires raw or normalized output kind", index)
		}
	}
	return validated, nil
}

type providerOutputAuthorizationContextKey struct{}

func withProviderOutputAuthorization(ctx context.Context, authorization runtimeprovideroutput.Authorization) context.Context {
	return context.WithValue(ctx, providerOutputAuthorizationContextKey{}, authorization)
}

func withoutProviderOutputAuthorization(ctx context.Context) context.Context {
	return context.WithValue(ctx, providerOutputAuthorizationContextKey{}, runtimeprovideroutput.Authorization{})
}

func providerOutputAuthorizationMatches(ctx context.Context, event events.Event, expected *runtimeprovideroutput.Authorization) bool {
	if expected == nil {
		return true
	}
	actual, _ := ctx.Value(providerOutputAuthorizationContextKey{}).(runtimeprovideroutput.Authorization)
	if !actual.Empty() {
		return expected.Matches(actual)
	}
	// Match the exact selected declaration without minting an inbound admission.
	input, ok := selectedProviderInputFromContext(ctx, event)
	if !ok {
		return false
	}
	output, found := input.source.SemanticCapabilities().ProviderTriggerOutputAuthorization(input.flowID, string(event.Type()))
	return found && expected.Matches(output)
}
