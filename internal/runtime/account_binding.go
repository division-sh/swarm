package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packadmission"
	contracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

// accountDeclarations consumes S1's immutable held declarations. It never
// promotes inherited visibility into an account holder.
func (rt *Runtime) accountDeclarations() (packadmission.ProviderSource, *contracts.WorkflowContractBundle, error) {
	if rt == nil || rt.Options.WorkflowModule == nil {
		return packadmission.ProviderSource{}, nil, fmt.Errorf("account binding requires its admitted runtime source")
	}
	bundle, ok := semanticview.Bundle(rt.Options.WorkflowModule.SemanticSource())
	if !ok || bundle == nil {
		return packadmission.ProviderSource{}, nil, fmt.Errorf("account binding requires its admitted contract")
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		return packadmission.ProviderSource{}, nil, err
	}
	if !rt.providerSource.Valid() || !rt.providerSource.RootedSource().Admission().Equal(rooted.Admission()) {
		return packadmission.ProviderSource{}, nil, fmt.Errorf("account binding requires the runtime's captured provider admission")
	}
	return rt.providerSource, bundle, nil
}

// AccountHolders observes ordinary state through the canonical instance reader.
// Registration/link availability is deliberately not a construction condition.
func (rt *Runtime) AccountHolders(ctx context.Context, runID string, ref channelonboarding.AccountReference) ([]channelonboarding.AccountHolder, error) {
	if ref.Validate() != nil || rt == nil || rt.Pipeline == nil {
		return nil, channelonboarding.ErrInvalidRequest
	}
	providers, bundle, err := rt.accountDeclarations()
	if err != nil {
		return nil, err
	}
	instances, err := rt.Pipeline.ListWorkflowInstances(ctx, runID)
	if err != nil {
		return nil, err
	}
	holders := []channelonboarding.AccountHolder{}
	for _, flow := range providers.FlowPaths() {
		scope, err := providers.Scope(flow)
		if err != nil {
			return nil, err
		}
		provider, declaration, err := scope.ConnectionAccount(bundle)
		if err != nil {
			return nil, err
		}
		plan, held := provider.ChannelPlan()
		if !held || declaration.FlowID == "" || plan.Provider() != ref.Provider {
			continue
		}
		for _, instance := range instances {
			if instance.WorkflowName != flow || !instance.TerminatedAt.IsZero() {
				continue
			}
			value, present := declaration.Value(instance.Fields)
			if !present || value == "" {
				continue // Dynamic keyless holders may be populated by a later event.
			}
			account, err := channelonboarding.CanonicalAccount(ref.Provider, value)
			if err != nil {
				return nil, fmt.Errorf("flow %s operator_account: %w", flow, err)
			}
			if account != ref {
				continue
			}
			holders = append(holders, channelonboarding.AccountHolder{BundleHash: rt.Options.SourceArtifactFact.BundleHash(),
				Flow: flow, RunID: runID, FlowInstance: instance.StorageRef})
		}
	}
	return holders, nil
}

// AccountHolders reads only currently admitted runs, acquiring their original
// runtime use. A stale loaded bundle is not an account holder.
func (m *RuntimeContextManager) AccountHolders(ctx context.Context, ref channelonboarding.AccountReference) ([]channelonboarding.AccountHolder, error) {
	return m.accountHolders(ctx, ref, false)
}

// AcquireAccountPublication protects one observed landing through durable
// publication, not dispatch. AccountHolders itself never takes this lock.
func (m *RuntimeContextManager) AcquireAccountPublication(ctx context.Context, ref channelonboarding.AccountReference) ([]channelonboarding.AccountHolder, func(), error) {
	var holders []channelonboarding.AccountHolder
	err := m.lockPublicationSelection(ctx, func() error {
		var err error
		holders, err = m.AccountHolders(ctx, ref)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return holders, sync.OnceFunc(m.liveSelectionMu.RUnlock), nil
}

// FailedAccountLanding is status evidence, never a holder or an ingress grant.
func (m *RuntimeContextManager) FailedAccountLanding(ctx context.Context, ref channelonboarding.AccountReference) (string, error) {
	if m.landingRuns == nil {
		return "", nil
	}
	var match string
	for _, loaded := range m.LoadedContexts() {
		for _, activation := range loaded.StandingActivations {
			scope := runlifecycle.LiveRunScope{FlowPath: activation.FlowPath}
			landing, exists, err := m.landingRuns.LoadLandingRun(ctx, scope)
			if err != nil {
				return "", err
			}
			if !exists || landing.State != runlifecycle.StateFailed || !landing.Source.Matches(loaded.SourceArtifactFact) {
				continue
			}
			confirmed, err := m.confirmFailedLandingAccount(ctx, ref, landing)
			if err != nil {
				return "", err
			}
			if confirmed {
				if match != "" && match != landing.RunID {
					return "", nil
				}
				match = landing.RunID
			}
		}
	}
	return match, nil
}

func (m *RuntimeContextManager) confirmFailedLandingAccount(ctx context.Context, ref channelonboarding.AccountReference, landing runlifecycle.LandingRun) (bool, error) {
	use, _, err := m.AcquireBundleHash(ctx, landing.Source.BundleHash())
	if err != nil || use == nil {
		return false, err
	}
	holders, err := use.Runtime().AccountHolders(use.WorkContext(), landing.RunID, ref)
	if err = errors.Join(err, use.Done()); err != nil {
		return false, err
	}
	if !slices.ContainsFunc(holders, func(holder channelonboarding.AccountHolder) bool { return holder.Flow == landing.Scope.FlowPath }) {
		return false, nil
	}
	current, exists, err := m.landingRuns.LoadLandingRun(ctx, landing.Scope)
	return exists && current == landing, err
}

// RegistrationAccountHolders only reads the candidates for registration currentness.
func (m *RuntimeContextManager) RegistrationAccountHolders(ctx context.Context, ref channelonboarding.AccountReference) ([]channelonboarding.AccountHolder, error) {
	return m.accountHolders(ctx, ref, true)
}

func (m *RuntimeContextManager) accountHolders(ctx context.Context, ref channelonboarding.AccountReference, registration bool) ([]channelonboarding.AccountHolder, error) {
	holders := []channelonboarding.AccountHolder{}
	for _, loaded := range m.LoadedContexts() {
		for _, activation := range loaded.StandingActivations {
			rows, err := m.activationAccountHolders(ctx, activation, ref, registration)
			if err != nil {
				return nil, err
			}
			// W1 constructs the eager root tree in each ingress run. Copies in
			// another flow's run are not that flow's receiving-account owner.
			for _, row := range rows {
				if row.Flow == activation.FlowPath {
					holders = append(holders, row)
				}
			}
		}
	}
	slices.SortFunc(holders, func(a, b channelonboarding.AccountHolder) int {
		if a.BundleHash != b.BundleHash {
			return strings.Compare(a.BundleHash, b.BundleHash)
		}
		return strings.Compare(a.RunID+"/"+a.FlowInstance, b.RunID+"/"+b.FlowInstance)
	})
	if len(holders) > 1 {
		return holders, fmt.Errorf("%w: account %s has competing flow holders; assign it to exactly one flow", channelonboarding.ErrConflict, ref.Account)
	}
	return holders, nil
}

func (m *RuntimeContextManager) activationAccountHolders(ctx context.Context, activation StandingActivation, ref channelonboarding.AccountReference, registration bool) ([]channelonboarding.AccountHolder, error) {
	if m.landingRuns == nil {
		return nil, fmt.Errorf("account binding requires the deployment landing-run reader")
	}
	landing, found, err := m.landingRuns.LoadLandingRun(ctx, runlifecycle.LiveRunScope{FlowPath: activation.FlowPath})
	if err != nil {
		return nil, err
	}
	// The activation identifies the admitted flow and source. Its startup run
	// can be superseded; only the current landing owns this flow's messages.
	if !found || landing.Source.BundleHash() != activation.BundleHash || !landing.State.ReceivesIngress() {
		return nil, nil
	}
	matchesLanding := func(state runbundle.Availability) bool {
		return state.RunID == landing.RunID && state.BundleHash == activation.BundleHash && runlifecycle.State(state.Status).ReceivesIngress()
	}
	var rows []channelonboarding.AccountHolder
	_, lookup, availability, err := m.acquireRun(ctx, landing.RunID, registration, func(readCtx context.Context, rt *Runtime, _ *BundleContext, state runbundle.Availability) (err error) {
		if matchesLanding(state) {
			rows, err = rt.AccountHolders(readCtx, landing.RunID, ref)
		}
		return err
	})
	if registration && err == nil && (!lookup.Loaded() || !matchesLanding(availability)) {
		m.mu.RLock()
		retained := m.inboundStopObservation != nil
		m.mu.RUnlock()
		if retained {
			return nil, channelonboarding.ErrRevisionConflict
		}
	}
	return rows, err
}
