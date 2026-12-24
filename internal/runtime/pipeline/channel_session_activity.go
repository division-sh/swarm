package pipeline

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	channelactivation "github.com/division-sh/swarm/internal/runtime/channelactivation"
	contracts "github.com/division-sh/swarm/internal/runtime/contracts"
	correlation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

// Install before the selected live pipeline starts its first scan or dispatch.
func (pc *PipelineCoordinator) DeferSelectedSessionNodes() func(deliverylifecycle.ContinuationItem) (bool, error) {
	pc.deferSessionNodes = true
	return func(item deliverylifecycle.ContinuationItem) (bool, error) {
		return SelectedSessionDelivery(pc.SemanticSource(), item.Event, item.Snapshot)
	}
}

// A conditional send still requires the ordinary owner for the entire step.
func sessionHandler(source semanticview.Source, evt events.Event, handler contracts.SystemNodeEventHandler) bool {
	if evt.ExecutionMode() != executionmode.Live {
		return false
	}
	tools := source.ToolEntries()
	usesSession := func(activity contracts.ActivitySpec) bool {
		_, native := tools[activity.Tool].InProcess()
		return native
	}
	if usesSession(handler.Activity) {
		return true
	}
	for _, rule := range handler.Rules {
		if usesSession(rule.Activity) {
			return true
		}
	}
	return false
}

// SelectedSessionDelivery rederives the deferral from the admitted route and
// original publication, not from an outcome, a provider name or a saved flag.
func SelectedSessionDelivery(source semanticview.Source, evt events.Event, row deliverylifecycle.Snapshot) (bool, error) {
	if row.SubscriberClass != deliverylifecycle.SubscriberNode || row.Status != deliverylifecycle.StatusPending ||
		row.ClaimVersion != 0 || row.RetryCount != 0 || !row.StartedAt.IsZero() || row.ContinuationHandoffAt.IsZero() ||
		row.Authority.Kind() != deliverylifecycle.ExecutionAuthoritySelectedContractFork {
		return false, nil
	}
	node, ok := row.Route.Recipient.Node()
	if !ok || node.Key() != row.SubscriberID || row.RunID != row.Authority.ForkRunID() || evt.ID() != row.EventID {
		return false, fmt.Errorf("selected session delivery has inconsistent coordinates")
	}
	projected, err := events.NewDeliveryEvent(evt, row.Route)
	if err != nil {
		return false, err
	}
	ctx := withWorkflowNodeDeliveryRoute(context.Background(), row.Route)
	resolved := workflowNodeEventHandlerResolutionForDeliveryContext(ctx, source, node, projected.Event())
	if resolved.Failure != "" {
		return false, fmt.Errorf("resolve selected node %s: %s", node.Key(), resolved.Failure)
	}
	return resolved.Matched && sessionHandler(source, projected.Event(), resolved.Handler), nil
}

func (pc *PipelineCoordinator) prepareSessionActivityIntents(ctx context.Context, intents []engine.ActivityIntent) ([]engine.ActivityIntent, func(), error) {
	prepared := append([]engine.ActivityIntent(nil), intents...)
	var leases []*channelactivation.Lease
	release := func() {
		for _, lease := range leases {
			lease.Release()
		}
	}
	if pc == nil || pc.SemanticSource() == nil {
		return prepared, release, nil
	}
	for index, intent := range prepared {
		selected, lease, err := pc.prepareSessionActivityIntent(ctx, intent)
		if err != nil {
			release()
			return nil, nil, err
		}
		if lease != nil {
			leases = append(leases, lease)
		}
		prepared[index] = selected
	}
	return prepared, release, nil
}

func (pc *PipelineCoordinator) prepareSessionActivityIntent(ctx context.Context, intent engine.ActivityIntent) (_ engine.ActivityIntent, _ *channelactivation.Lease, err error) {
	tool, declared := pc.SemanticSource().ToolEntries()[intent.Tool]
	nativeTarget, native := tool.InProcess()
	requiresSession := declared && native && intent.ExecutionMode == executionmode.Live
	if intent.NativeSessionTarget != "" && !requiresSession {
		return intent, nil, fmt.Errorf("frozen session activity selection has no exact live native declaration")
	}
	if !requiresSession {
		return intent, nil, nil
	}
	input, object := intent.Input.Interface().(map[string]any)
	account, supplied := input["account"].(string)
	if !object || !supplied {
		return intent, nil, fmt.Errorf("authored session activity requires account: state.operator_account or policy.operator_account")
	}
	ref, err := channelonboarding.CanonicalAccount(nativeTarget.Provider(), account)
	if err != nil {
		return intent, nil, fmt.Errorf("session activity account: %w", err)
	}
	if intent.NativeSessionTarget != "" && account != ref.Account {
		return intent, nil, fmt.Errorf("frozen session activity account is not canonical")
	}
	input["account"] = ref.Account
	intent.Input, err = canonicaljson.FromGo(input)
	if err != nil {
		return intent, nil, err
	}
	defer func() {
		if err == nil || pc.registeredAccounts == nil {
			return
		}
		if _, accountErr := pc.activityAccountRegistration(ctx, ref); accountErr != nil {
			err = accountErr
		}
	}()
	if pc.channelActivations == nil {
		return intent, nil, fmt.Errorf("authored session activity requires its original activation owner")
	}
	fact, pinned := correlation.SourceArtifactFactFromContext(ctx)
	version := pc.SemanticSource().WorkflowVersion()
	if !pinned || version == "" || cmp.Or(intent.BundleHash, fact.BundleHash()) != fact.BundleHash() || cmp.Or(intent.WorkflowVersion, version) != version {
		return intent, nil, fmt.Errorf("authored session activity has no exact source pin")
	}
	if intent.NativeSessionTarget == "" && (intent.PlanGeneration.Valid() || intent.ChannelActivationGeneration.Valid()) {
		return intent, nil, fmt.Errorf("session activity cannot repair incomplete frozen selection by choosing again")
	}
	lease, err := pc.channelActivations.AcquirePresentationContext(ctx)
	if err != nil {
		return intent, nil, err
	}
	intent.BundleHash, intent.WorkflowVersion = fact.BundleHash(), version
	projection, err := pc.compileAuthoredSessionActivity(ctx, intent, lease)
	if err != nil {
		lease.Release()
		return intent, nil, err
	}
	private := projection.PrivateTarget()
	if intent.NativeSessionTarget != "" && (intent.NativeSessionTarget != private.ToolID() || !intent.PlanGeneration.Equal(private.Generation()) || !intent.ChannelActivationGeneration.Equal(lease.Generation())) {
		lease.Release()
		return intent, nil, fmt.Errorf("authored session activity cannot adopt a replacement target")
	}
	intent.NativeSessionTarget = private.ToolID()
	intent.PlanGeneration = private.Generation()
	intent.ChannelActivationGeneration = lease.Generation()
	return intent, lease, nil
}

func (pc *PipelineCoordinator) compileAuthoredSessionActivity(ctx context.Context, intent engine.ActivityIntent,
	lease *channelactivation.Lease,
) (channelonboarding.CompiledSessionActivityTarget, error) {
	var absent channelonboarding.CompiledSessionActivityTarget
	node, declared := intent.Owner.Node()
	if pc == nil || pc.SemanticSource() == nil || lease == nil || !declared {
		return absent, fmt.Errorf("session activity requires its exact declaration and held original publication")
	}
	site, err := channelonboarding.ResolveSessionActivitySite(pc.SemanticSource(), node, intent.HandlerEventKey, intent.Tool, intent.ActivityID)
	if err != nil {
		return absent, err
	}
	publication, err := channelonboarding.NewChannelActivationPublication(lease.Activations())
	if err != nil || !publication.Generation().Equal(lease.Generation()) {
		return absent, errors.Join(err, fmt.Errorf("session activity lost its held publication identity"))
	}
	trigger, err := packadmission.SessionActivityTrigger(pc.SemanticSource(), site)
	if err != nil {
		return absent, err
	}
	input, _ := intent.Input.ObjectMap()
	account, _ := input["account"].String()
	projection, err := channelonboarding.CompileSessionActivityTarget(pc.SemanticSource(), intent.BundleHash, site, publication, trigger, account)
	if err != nil {
		return absent, err
	}
	selected, found := pc.channelActivations.BorrowActivityOperation(lease, projection.PrivateTarget().ToolID(), lease.Generation())
	if !found {
		return absent, fmt.Errorf("session activity lost its exact held operation")
	}
	return projection, selected.ValidateActivityRequest(ctx)
}

func (pc *PipelineCoordinator) validateAuthoredSessionActivity(ctx context.Context, intent engine.ActivityIntent,
	lease *channelactivation.Lease,
) (channelonboarding.CompiledSessionActivityTarget, error) {
	projection, err := pc.compileAuthoredSessionActivity(ctx, intent, lease)
	if err != nil {
		return channelonboarding.CompiledSessionActivityTarget{}, err
	}
	private := projection.PrivateTarget()
	if intent.NativeSessionTarget != private.ToolID() || !intent.PlanGeneration.Equal(private.Generation()) || !intent.ChannelActivationGeneration.Equal(projection.PublicationGeneration()) ||
		lease.Operation().Binding.BindingID() != projection.Activation().Plan.BindingID() || lease.Operation().Name != projection.Operation() {
		return channelonboarding.CompiledSessionActivityTarget{}, fmt.Errorf("session activity differs from its frozen admitted target")
	}
	return projection, nil
}

func validateSessionActivityRequestSelection(intent engine.ActivityIntent) error {
	if intent.NativeSessionTarget == "" {
		return nil
	}
	if !strings.HasPrefix(intent.NativeSessionTarget, contracts.PrivateChannelActivityPrefix) || !intent.PlanGeneration.Valid() ||
		!intent.ChannelActivationGeneration.Valid() || intent.BundleHash == "" || intent.WorkflowVersion == "" ||
		intent.ExecutionMode != executionmode.Live || !intent.Owner.IsNode() {
		return fmt.Errorf("authored session activity requires its complete frozen native selection and source identity")
	}
	return nil
}
