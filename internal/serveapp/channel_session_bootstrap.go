package serveapp

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/publicingress"
	"github.com/division-sh/swarm/internal/sessionprovider"
	sessionexecution "github.com/division-sh/swarm/internal/sessionprovider/execution"
)

// Platform code receives the existing owner's held construction context, not
// the runtime manager's unrelated persistence-bearing implementation fields.
type serveSessionBootstrapRuntime func(context.Context, channelonboarding.Candidate) (context.Context, *sessionprovider.RuntimeIncomingOptions, processbinding.Binding, func() error, error)

type deploymentRuntimeOptions struct {
	beginWebhookClaim func(context.Context) (context.Context, func(), bool)
	output            io.Writer
	deployment        *serveDeploymentTransport
	manager           *runtime.RuntimeContextManager
	sessions          serveSessionBootstrapOwner
	refresh           func(context.Context, channelonboarding.AccountReference) error
	ingress           *publicingress.ReadinessOwner
	awaitRuns         func(ctx context.Context, account string) error
}

type serveSessionBootstrapOwner interface {
	channelonboarding.SessionBootstrapOwner
	channelonboarding.SessionLogoutLifecycle
	operatorchannel.CredentialCurrentness
	operatorchannel.SessionAdmissionOwner
	ObserveSession(context.Context, channelonboarding.Operation) (operatorchannel.ProviderAuthority, operatorchannel.SessionConnectionObservation, bool, error)
	ChannelExecution(context.Context, channelonboarding.Operation) (sessionexecution.Channel, error)
	RetireInactiveSessions(context.Context) error
	reconcileDeploymentIncoming(context.Context, bool) error
}

func selectServeChannelWrite(ctx context.Context, sessions serveSessionBootstrapOwner, op channelonboarding.Operation,
	plan packs.OutboundBindingPlan,
) (sessionexecution.Channel, error) {
	if plan.Transport() != packs.ChannelTransportSession {
		return sessionexecution.Channel{}, plan.RequireExecutableProvider()
	}
	identity, identityErr := plan.InterfaceIdentity()
	generation, generationErr := plan.PlanGeneration()
	if op.DeploymentRegistration {
		if identityErr != nil || generationErr != nil || op.Posture != channelonboarding.ActivationSessionConnection ||
			identity.Normalized() != op.Interface.Normalized() || generation.Diagnostic() != op.Interface.SemanticGeneration ||
			op.Phase != channelonboarding.PhaseSucceeded || !op.AccountConfirmed || op.IdentityOperationID == "" {
			return sessionexecution.Channel{}, errors.Join(channelonboarding.ErrRevisionConflict, identityErr, generationErr)
		}
		if sessions == nil {
			return sessionexecution.Channel{}, &operatorchannel.SessionProviderUnavailableError{Provider: op.Provider}
		}
		return sessions.ChannelExecution(ctx, op)
	}
	if identityErr != nil || generationErr != nil || op.Posture != channelonboarding.ActivationSessionConnection ||
		identity.Normalized() != op.Interface.Normalized() || !generation.Equal(op.Coordinate.PlanGeneration) {
		return sessionexecution.Channel{}, errors.Join(channelonboarding.ErrRevisionConflict, identityErr, generationErr)
	}
	if sessions == nil {
		return sessionexecution.Channel{}, &operatorchannel.SessionProviderUnavailableError{Provider: op.Provider}
	}
	return sessions.ChannelExecution(ctx, op)
}

func observeServeChannelSession(ctx context.Context, sessions serveSessionBootstrapOwner, op channelonboarding.Operation,
	activation channelonboarding.ConnectedChannelActivation,
) (operatorchannel.ProviderAuthority, operatorchannel.SessionConnectionObservation, bool, error) {
	var empty operatorchannel.SessionConnectionObservation
	if sessions == nil {
		return operatorchannel.ProviderAuthority{}, empty, false, nil
	}
	if activation.OperationID != op.OperationID || activation.PrincipalID != op.PrincipalID ||
		activation.Posture != op.Posture || activation.Provider != op.Provider || activation.Interface.Normalized() != op.Interface.Normalized() ||
		activation.Revision != op.ActivationRevision || activation.BindingRevision != op.BindingRevision ||
		activation.SessionAccount != op.SessionAccount || !activation.Coordinate.Matches(op.Coordinate) {
		return operatorchannel.ProviderAuthority{}, empty, false, channelonboarding.ErrRevisionConflict
	}
	return sessions.ObserveSession(ctx, op)
}

// One private platform constructor, initialized only by the compiled native
// implementation. There is no registration API or pack-selected Go callback.
var newServeSessionBootstrap = unavailableServeSessionBootstrap

func unavailableServeSessionBootstrap(serveSessionBootstrapRuntime, channelonboarding.Store,
	operatorchannel.CredentialCurrentness, string, *sessionprovider.InvocationState,
	channelonboarding.TargetEnablementReader,
) (serveSessionBootstrapOwner, error) {
	return nil, &operatorchannel.SessionProviderUnavailableError{Provider: "whatsapp"}
}

func serveSessionBootstrapRuntimeSelector(manager *runtime.RuntimeContextManager) serveSessionBootstrapRuntime {
	if manager == nil {
		return nil
	}
	return func(ctx context.Context, candidate channelonboarding.Candidate) (context.Context, *sessionprovider.RuntimeIncomingOptions, processbinding.Binding, func() error, error) {
		if ctx == nil {
			return nil, nil, processbinding.Binding{}, nil, channelonboarding.ErrInvalidRequest
		}
		if ctx.Err() != nil {
			return nil, nil, processbinding.Binding{}, nil, context.Cause(ctx)
		}
		if err := candidate.ValidateDeclaration(); err != nil {
			return nil, nil, processbinding.Binding{}, nil, err
		}
		use, lookup, err := manager.AcquireBundleHash(ctx, candidate.Coordinate.BundleHash)
		if err != nil || !lookup.Loaded() || use == nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(channelonboarding.ErrRevisionConflict, err)
		}
		if !candidate.Coordinate.MatchesContextOccurrence(use.Context.RuntimeInstanceID, use.Context.PublicationGeneration) {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(channelonboarding.ErrRevisionConflict, use.Done())
		}
		// Construction holds this use until the connection owns its real runtime
		// work. Settling the use cannot cancel the durable connection context.
		owned := correlation.WithSourceArtifactFact(context.WithoutCancel(use.WorkContext()), use.Context.SourceArtifactFact)
		declarations, err := use.Context.StandingTargetDeclarations()
		if err != nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(err, use.Done())
		}
		incoming, err := serveSessionIncomingSelection(use.Context, use.Runtime(), declarations, candidate)
		if err != nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(err, use.Done())
		}
		if _, err := incoming.Bus.AdmitSourceArtifactFact(owned); err != nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(err, use.Done())
		}
		if ctx.Err() != nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(context.Cause(ctx), use.Done())
		}
		binding, err := serveSessionProcessBinding(use.Runtime())
		if err != nil {
			return nil, nil, processbinding.Binding{}, nil, errors.Join(err, use.Done())
		}
		return owned, incoming, binding, use.Done, nil
	}
}

func serveSessionProcessBinding(owner *runtime.Runtime) (processbinding.Binding, error) {
	grant, err := owner.CurrentStartupGrantEvidence()
	if err != nil {
		return processbinding.Binding{}, err
	}
	binding := processbinding.Binding{ProcessAuthorityID: grant.ProcessAuthorityID, ProcessOwnerID: grant.ProcessOwnerID,
		ProcessBootID: grant.ProcessBootID, GenerationGrantID: grant.GrantID, BundleHash: grant.BundleHash,
		RuntimeInstanceID: grant.RuntimeInstanceID, RuntimeGeneration: grant.RuntimeGeneration}
	return binding, binding.Validate()
}

func serveSessionIncomingSelection(contextDef runtime.BundleContext, owner *runtime.Runtime, declarations []runtime.StandingTargetDeclaration, candidate channelonboarding.Candidate) (*sessionprovider.RuntimeIncomingOptions, error) {
	candidates, err := serveChannelContextCandidates(contextDef, declarations)
	if err != nil {
		return nil, err
	}
	catalog, err := channelonboarding.NewCandidateCatalog(candidates)
	if err != nil {
		return nil, err
	}
	current, found := catalog.FindExactDeclaration(candidate.Provider, candidate.Interface, candidate.Coordinate, candidate.Target.Selector)
	if !found {
		return nil, channelonboarding.ErrRevisionConflict
	}
	if err := validateServeSessionCandidate(candidate, current); err != nil {
		return nil, err
	}
	if owner == nil || owner.Bus == nil || !owner.ExecutionPosture.Valid() {
		return nil, fmt.Errorf("session incoming selection requires the owning runtime bus and posture")
	}
	var incoming *sessionprovider.RuntimeIncomingOptions
	for _, declaration := range declarations {
		if declaration.FlowPath != current.Target.FlowPath || declaration.Alias != current.Target.Alias {
			continue
		}
		for _, binding := range declaration.Ingress {
			if binding.Provider != current.Provider || !binding.AdmissionPlan.Generation().Equal(current.Target.AdmissionGeneration) {
				continue
			}
			if incoming != nil || binding.AdmissionPlan.Transport() != current.Plan.Transport() {
				return nil, channelonboarding.ErrConflict
			}
			incoming = &sessionprovider.RuntimeIncomingOptions{Alias: declaration.Alias, Trigger: binding.AdmissionPlan,
				Bus: owner.Bus, Posture: owner.ExecutionPosture}
		}
	}
	if incoming == nil {
		return nil, channelonboarding.ErrRevisionConflict
	}
	return incoming, nil
}

// Catalog identity is not permission to substitute a request's plan or
// behavior. Validate those fields before projecting the runtime's owners.
func validateServeSessionCandidate(candidate, current channelonboarding.Candidate) error {
	if current.Posture != channelonboarding.ActivationSessionConnection ||
		candidate.Target != current.Target || candidate.Posture != current.Posture || candidate.Ceremony != current.Ceremony ||
		candidate.ProviderCredentialRole != current.ProviderCredentialRole || candidate.SigningCredentialRole != current.SigningCredentialRole ||
		candidate.ConfirmationOperation != current.ConfirmationOperation || candidate.ConnectionHealth != current.ConnectionHealth {
		return channelonboarding.ErrRevisionConflict
	}
	generation, err := candidate.Plan.Generation()
	if err != nil {
		return err
	}
	identity, err := candidate.Plan.InterfaceIdentity()
	if err != nil {
		return err
	}
	if !generation.Equal(current.Coordinate.PlanGeneration) || identity.Normalized() != current.Interface.Normalized() ||
		candidate.Plan.Transport() != current.Plan.Transport() || candidate.Plan.Provider() != current.Provider {
		return channelonboarding.ErrRevisionConflict
	}
	return nil
}
