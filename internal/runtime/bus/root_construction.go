package bus

import (
	"context"
	"fmt"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

type rootConstructorKeyConflict struct{ key string }

func (e *rootConstructorKeyConflict) Error() string {
	return fmt.Sprintf("This run already has its customer (`%s`), and its main flow takes only one. `swarm verify` shows how to set up a flow for many customers.", e.key)
}

// IsRootConstructorKeyConflict preserves this exact refusal through wrapping,
// but never treats an independent joined failure as a public constructor refusal.
func IsRootConstructorKeyConflict(err error) bool {
	return runtimefailures.OnlyBranches(err, func(cause error) bool {
		conflict, ok := cause.(*rootConstructorKeyConflict)
		return ok && conflict != nil
	})
}

// The creating root input prepares the whole keyless tree before recipient
// classification. Publication commits that tree and its deliveries atomically.
func (p deliveryPlanner) prepareRootConstruction(ctx context.Context, event events.Event) ([]pipeline.FlowInstanceActivationPlan, error) {
	publication, authenticated := authenticatedProviderPublicationForEvent(ctx, event)
	accountInput := authenticated && publication.account != ""
	if accountInput && !isPrivateAccountConstructor(ctx, event, publication) {
		return nil, nil // Account instances are constructed by authored input, not customer traffic.
	}
	sourceKind := event.RoutingSource().Kind()
	if sourceKind != events.RoutingSourceRoot && sourceKind != events.RoutingSourceExternalIngress {
		return nil, nil
	}
	switch event.AdmissionClass() {
	case events.EventAdmissionRootIngress, events.EventAdmissionOperatorInjected:
	default:
		return nil, nil
	}
	source := p.recipientPolicy.semanticSource
	if sourceKind == events.RoutingSourceExternalIngress && event.RoutingSource().Route().FlowID != semanticview.RootExecutionFlowID(source) {
		return nil, nil
	}
	pin, admitted := semanticview.SelectedRootInputPin(source, string(event.Type()))
	if !admitted {
		return nil, nil
	}
	flowID := semanticview.RootExecutionFlowID(source)
	schema, found := source.FlowSchemaByID(flowID)
	if !found {
		return nil, fmt.Errorf("root construction requires its admitted schema")
	}
	if accountInput && schema.Instance.Path() != "operator_account" {
		return nil, nil
	}
	fact, present := correlation.SourceArtifactFactFromContext(ctx)
	if !present || p.connectPlanner.lifecycle.index == nil {
		return nil, fmt.Errorf("root construction requires its admitted source and native index")
	}
	owner, err := flowidentity.NewRunScopedFlowInstance(event.RunID(), flowidentity.StoredRoute(flowidentity.ScopeKey(source, flowID), event.RunID(), event.RunID()))
	if err != nil {
		return nil, err
	}
	lookup, err := pipeline.NewExactFlowInstanceLookup(source, fact, owner)
	if err != nil {
		return nil, err
	}
	if reused, err := p.reusePreparedRootConstruction(ctx, event, lookup, schema.Instance.Path()); reused || err != nil {
		return nil, err
	}
	observed, exists, err := p.lookupRootConstruction(ctx, lookup)
	if err != nil {
		return nil, err
	}
	if exists {
		return nil, p.selectExistingRootConstruction(ctx, event, observed, lookup, schema.Instance.Path(), accountInput)
	}
	identity := flowidentity.Stored(source, flowID, event.RunID(), event.RunID(), "", "")
	if p.connectPlanner.lifecycle.plan == nil {
		return nil, fmt.Errorf("root construction requires its canonical activation planner")
	}
	request := pipeline.FlowInstanceActivationRequest{
		Context: events.DeliveryContextFromContext(ctx), ContractBundle: source,
		Instance: identity, TriggerEvent: event, OccurredAt: event.CreatedAt(),
	}
	request, transportOnly, err := prepareRootConstructorArguments(ctx, request, pin.EventType(), schema.Instance.Path())
	if err != nil || transportOnly {
		return nil, err
	}
	plan, err := p.connectPlanner.lifecycle.plan.PrepareFlowInstanceActivation(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("prepare root constructor: %w", err)
	}
	return []pipeline.FlowInstanceActivationPlan{plan}, nil
}

func (p deliveryPlanner) selectExistingRootConstruction(ctx context.Context, event events.Event, observed pipeline.FlowInstanceObservation, lookup pipeline.FlowInstanceLookupRequest, key string, accountInput bool) error {
	if accountInput {
		return nil // Select an existing root only through the native account binding.
	}
	if err := observed.ValidateSelection(lookup); err != nil {
		return err
	}
	identity := observed.Identity()
	if err := p.validateRootConstructionReuse(ctx, event, observed, key); err != nil {
		return err
	}
	return selectConnectionConstruction(ctx, identity)
}

func (p deliveryPlanner) reusePreparedRootConstruction(ctx context.Context, event events.Event, lookup pipeline.FlowInstanceLookupRequest, key string) (bool, error) {
	if _, err := p.connectPlanner.prospectiveConnectInstances(ctx, event.RunID(), lookup.SourceFact()); err != nil {
		return false, err
	}
	for _, tree := range preparedConnectPlans(ctx) {
		if tree.Identity.InstancePath != lookup.ExactPath() || tree.Identity.TemplateID != lookup.FlowID() {
			continue
		}
		if err := p.validateRootConstructorKey(event, key, tree.Instance.InstanceKey); err != nil {
			return false, err
		}
		return true, selectConnectionConstruction(ctx, tree.Identity)
	}
	return false, nil
}

func (p deliveryPlanner) lookupRootConstruction(ctx context.Context, lookup pipeline.FlowInstanceLookupRequest) (pipeline.FlowInstanceObservation, bool, error) {
	if proposal := p.connectPlanner.lifecycle.runProposal; proposal.Present() {
		return pipeline.FlowInstanceObservation{}, false, proposal.Validate(lookup.RunID(), lookup.SourceFact())
	}
	return p.connectPlanner.lifecycle.index.LookupFlowInstance(ctx, lookup)
}

func prepareRootConstructorArguments(ctx context.Context, request pipeline.FlowInstanceActivationRequest, input, key string) (pipeline.FlowInstanceActivationRequest, bool, error) {
	if key == "" {
		return request, false, nil
	}
	request.ConstructorInput = input
	event := request.TriggerEvent
	if admission, authenticated := authenticatedProviderPublicationForEvent(ctx, event); authenticated && admission.kind == provideroutput.KindRaw &&
		!pinrouting.ClassifyRoutingSourceOutputConsumer(request.ContractBundle, string(event.Type()), event.RoutingSource()).HasRuntimeConsumer() {
		return request, true, nil
	}
	if _, err := pipeline.CompileFlowConstructor(request.ContractBundle, request.Instance.TemplateID, input); err != nil {
		return request, false, err
	}
	var payload map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(event.Payload(), &payload); err != nil {
		return request, false, fmt.Errorf("root constructor payload: %w", err)
	}
	request.ResolvedKey = payload[key]
	return request, false, nil
}

func (p deliveryPlanner) validateRootConstructionReuse(ctx context.Context, event events.Event, observed pipeline.FlowInstanceObservation, key string) error {
	instance, err := observed.WorkflowInstance()
	if err != nil {
		return err
	}
	if err := workflowInstanceTargetAvailability(instance).Validate(p.recipientPolicy.semanticSource, observed.Identity().TemplateID); err != nil {
		if refusal, ok := err.(*pipeline.NoHandlerError); ok {
			refusal.FlowInstance = instance.StorageRef
		}
		return err
	}
	return p.validateRootConstructorKey(event, key, observed.InstanceKey())
}

func (p deliveryPlanner) validateRootConstructorKey(event events.Event, key, instanceKey string) error {
	if key == "" {
		return nil
	}
	flowID := semanticview.RootExecutionFlowID(p.recipientPolicy.semanticSource)
	contract, found := entityruntime.ResolveForFlow(p.recipientPolicy.semanticSource, flowID)
	if !found || instanceKey == "" {
		return fmt.Errorf("keyed root reuse requires its admitted immutable key")
	}
	var payload map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(event.Payload(), &payload); err != nil {
		return err
	}
	if supplied, present := payload[key]; present {
		candidate, err := entityruntime.NormalizeFieldValue(contract, key, supplied)
		if err != nil {
			return err
		}
		keys, err := pipeline.AdmitFlowInstanceKeyMaterial(p.recipientPolicy.semanticSource, flowID, candidate)
		if err != nil || len(keys) != 1 || keys[0].Value != instanceKey {
			return &rootConstructorKeyConflict{key: key}
		}
	}
	return nil
}
