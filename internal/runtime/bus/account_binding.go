package bus

import (
	"context"
	"fmt"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func isPrivateAccountPublication(ctx context.Context, event events.Event, publication authenticatedProviderPublication) bool {
	scope, ok := scenarioexecution.PrivateRunScopeFromContext(ctx)
	return ok && event.ExecutionMode() == executionmode.Mock &&
		scope.RunID == event.RunID() && scope.FlowPath == event.RoutingSource().Route().FlowID &&
		scope.Source.BundleHash() == publication.admission.SourceBundleHash()
}

func isPrivateAccountConstructor(ctx context.Context, event events.Event, publication authenticatedProviderPublication) bool {
	return publication.kind == provideroutput.KindNormalized && isPrivateAccountPublication(ctx, event, publication) &&
		publication.admission.PrivateTestOutputMatches(string(event.Type()), event.Payload())
}

func isPrivateUnconsumedAccountReceipt(ctx context.Context, source semanticview.Source, event events.Event, publication authenticatedProviderPublication) bool {
	return publication.kind == provideroutput.KindRaw && isPrivateAccountPublication(ctx, event, publication) &&
		publication.admission.PrivateTestRawOutputMatches(string(event.Type()), event.Payload()) &&
		!pinrouting.ClassifyRoutingSourceOutputConsumer(source, string(event.Type()), event.RoutingSource()).HasRuntimeConsumer()
}

// selectedAccountInstance consumes the authenticated carrier and the same
// snapshot index used by ordinary route planning. Customer fields cannot select
// another account, and no account-to-flow registry is maintained.
func (p publicationTargetOwnerEvidence) selectedAccountInstance(ctx context.Context, event events.Event) (flowidentity.Instance, bool, error) {
	publication, authenticated := authenticatedProviderPublicationForEvent(ctx, event)
	if !authenticated {
		return flowidentity.Instance{}, false, nil
	}
	bundle, ok := semanticview.Bundle(p.source)
	if !ok || bundle == nil {
		return flowidentity.Instance{}, false, nil
	}
	providers, err := packadmission.ProviderSourceForBundle(bundle)
	if err != nil {
		return flowidentity.Instance{}, false, err
	}
	flow := event.RoutingSource().Route().FlowID
	scope, err := providers.Scope(flow)
	if err != nil {
		return flowidentity.Instance{}, false, err
	}
	provider, declaration, err := scope.ConnectionAccount(bundle)
	if err != nil {
		return flowidentity.Instance{}, false, err
	}
	plan, held := provider.ChannelPlan()
	if !held || declaration.FlowID == "" || publication.provider != plan.Provider() {
		return flowidentity.Instance{}, false, nil
	}
	account := channelonboarding.AccountReference{Provider: plan.Provider(), Account: publication.account}
	if account.Validate() != nil || p.instances == nil {
		return flowidentity.Instance{}, true, fmt.Errorf("account-selected ingress requires its authenticated receiving account and native instance index")
	}
	// The receipt still needs the inbound batch's independent raw settlement.
	if isPrivateUnconsumedAccountReceipt(ctx, p.source, event, publication) {
		return flowidentity.Instance{}, false, nil
	}
	fact, present := correlation.SourceArtifactFactFromContext(ctx)
	if !present {
		return flowidentity.Instance{}, true, fmt.Errorf("account-selected ingress requires its admitted source")
	}
	lookup, err := pipeline.NewFlowInstanceLookupScope(p.source, fact, event.RunID(), []string{flow}, nil)
	if err != nil {
		return flowidentity.Instance{}, true, err
	}
	instances, err := p.instances.ListFlowInstances(ctx, lookup)
	if err != nil {
		return flowidentity.Instance{}, true, err
	}
	var selected flowidentity.Instance
	for _, observed := range instances {
		instance, err := observed.WorkflowInstance()
		if err != nil {
			return selected, true, err
		}
		value, assigned := declaration.Value(instance.Fields)
		if !assigned || value == "" || !instance.TerminatedAt.IsZero() {
			continue
		}
		candidate, err := channelonboarding.CanonicalAccount(plan.Provider(), value)
		if err != nil {
			return selected, true, fmt.Errorf("flow %s operator_account: %w", flow, err)
		}
		if candidate != account {
			continue
		}
		if selected.InstancePath != "" {
			return selected, true, fmt.Errorf("account is held by competing flow instances")
		}
		selected = observed.Identity()
	}
	// Only the private test issuer may use its own newly prepared account root.
	// The normal native index remains authoritative once a root exists.
	if len(instances) == 0 {
		selected = privateAccountRootPreview(ctx, event, publication, flow, account.Account)
	}
	return selected, true, nil
}

func privateAccountRootPreview(ctx context.Context, event events.Event, publication authenticatedProviderPublication, flow, account string) flowidentity.Instance {
	if !isPrivateAccountConstructor(ctx, event, publication) {
		return flowidentity.Instance{}
	}
	for _, prepared := range preparedConnectPlans(ctx) {
		if prepared.Identity.TemplateID == flow && prepared.Identity.InstancePath == event.RunID() &&
			prepared.CreatingInput.EventID == event.ID() && prepared.Instance.InstanceKey == account {
			return prepared.Identity
		}
	}
	return flowidentity.Instance{}
}
