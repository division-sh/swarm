package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	runtimedeliverycontinuation "github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimestartupownership "github.com/division-sh/swarm/internal/runtime/startupownership"
)

type managedExecutionActivation struct {
	Admission     managedexecution.Admission
	ReplaySummary runtimemanager.StartupReplaySummary
	ReplayErr     error
}

func (rt *Runtime) currentStartupProbeAuthority() (runtimestartupownership.GrantEvidence, error) {
	if rt == nil {
		return runtimestartupownership.GrantEvidence{}, fmt.Errorf("runtime is nil")
	}
	if rt.startupGrant == nil {
		return runtimestartupownership.GrantEvidence{}, fmt.Errorf("runtime generation grant is missing")
	}
	return rt.startupGrant.Evidence()
}

func (rt *Runtime) managedProviderPreflightAuthority(authority runtimestartupownership.GrantEvidence) (ManagedProviderPreflightAuthority, error) {
	effectStore := rt.effectsStore
	if effectStore == nil {
		return ManagedProviderPreflightAuthority{}, fmt.Errorf("runtime store does not implement managed external-effect persistence")
	}
	capabilityStore := rt.managedCapabilitiesStore
	if capabilityStore == nil {
		return ManagedProviderPreflightAuthority{}, fmt.Errorf("runtime store does not implement managed capability persistence")
	}
	return ManagedProviderPreflightAuthority{
		ExecutionKind:        managedcapabilities.ExecutionNormalAgent,
		ExecutionAuthorityID: authority.GrantID,
		StartupOwnerID:       authority.ProcessOwnerID,
		StartupGeneration:    authority.RuntimeGeneration,
		EffectController:     runtimeeffects.NewController(effectStore).WithExecutionPosture(rt.ExecutionPosture),
		CapabilityStore:      capabilityStore,
		EffectAuthority: func(probeID, actorID string) (runtimeeffects.Authority, error) {
			effectAuthority := runtimeeffects.Authority{
				Kind: runtimeeffects.AuthorityStartupProbe, ID: strings.TrimSpace(probeID),
				ExecutionOwner: authority.ProcessOwnerID, LeaseExpiresAt: time.Now().UTC().Add(managedProviderStartupProbeLease), FenceGeneration: authority.RuntimeGeneration,
				ExecutionMode: runtimeeffects.ExecutionMode(rt.ExecutionPosture.RootMode()),
				StartupProbe: runtimeeffects.StartupProbeAuthority{
					ProbeID: probeID, StartupAuthorityID: authority.GrantID, StartupStateVersion: authority.StateVersion,
					ActorID: actorID, ExecutionKind: string(managedcapabilities.ExecutionNormalAgent), ExecutionAuthorityID: authority.GrantID,
				},
			}
			if !effectAuthority.Valid() {
				return runtimeeffects.Authority{}, fmt.Errorf("startup probe effect authority is invalid")
			}
			return effectAuthority, nil
		},
	}, nil
}

func settleManagedStartupPreflight(ctx context.Context, grant runtimestartupownership.LiveGenerationGrant, surfaceIDs []string) (runtimestartupownership.GrantEvidence, error) {
	if grant == nil {
		return runtimestartupownership.GrantEvidence{}, fmt.Errorf("runtime generation grant is missing")
	}
	if _, err := grant.MarkProbesSettled(ctx, surfaceIDs); err != nil {
		return runtimestartupownership.GrantEvidence{}, err
	}
	return grant.AdmitExecution(ctx)
}

func (rt *Runtime) admitManagedExecution(ctx context.Context, authority runtimestartupownership.GrantEvidence) (managedExecutionActivation, error) {
	if rt.Pipeline != nil {
		rt.lifecycleMu.Lock()
		grant := rt.startupGrant
		rt.lifecycleMu.Unlock()
		if err := runtimestartupownership.InstallActivityJournal(ctx, grant, authority, rt.Pipeline); err != nil {
			return managedExecutionActivation{}, fmt.Errorf("install normal activity journal: %w", err)
		}
	}
	actorFingerprint, err := rt.managedActorCensusFingerprint()
	if err != nil {
		return managedExecutionActivation{}, err
	}
	admission, err := managedexecution.New(
		managedexecution.KindNormalRuntime,
		authority.GrantID,
		authority.RuntimeGeneration,
		"",
		actorFingerprint,
		rt.Options.SourceArtifactFact.BundleHash(),
		authority.ProbeSurfaceIDs,
	)
	if err != nil {
		return managedExecutionActivation{}, err
	}
	deliveryAuthority, err := runtimedelivery.NewExecutionAuthority(rt.Options.SourceArtifactFact, admission)
	if err != nil {
		return managedExecutionActivation{}, err
	}
	ctx = managedexecution.WithAdmission(ctx, admission)
	if rt.Bus == nil {
		return managedExecutionActivation{}, fmt.Errorf("runtime delivery authority requires event bus")
	}
	if err := rt.Bus.SetDeliveryAuthority(deliveryAuthority); err != nil {
		return managedExecutionActivation{}, err
	}
	if rt.deliveryStore != nil {
		if adopter, ok := rt.deliveryStore.(interface {
			AdoptBundleDeliveries(context.Context, semanticview.Source, runtimedelivery.ExecutionAuthority, lifecycleprobe.Observer) ([]string, error)
		}); ok {
			adoptionCtx := runtimestartupownership.WithGenerationGrantEvidence(ctx, authority)
			notices, err := adopter.AdoptBundleDeliveries(adoptionCtx, rt.Options.WorkflowModule.SemanticSource(), deliveryAuthority, rt.Options.TestLifecycleProbe)
			if err != nil {
				return managedExecutionActivation{}, fmt.Errorf("adopt retained deliveries: %w", err)
			}
			for _, notice := range notices {
				diaglog.ProcessLog(diaglog.LevelWarn, "startup-recovery", notice)
			}
		}
		commit, activationErr := rt.deliveryStore.ActivateDeliveryAuthorityOutcome(ctx, deliveryAuthority)
		if !commit.Acknowledged {
			if activationErr == nil {
				activationErr = fmt.Errorf("delivery execution authority activation was not acknowledged")
			}
			return managedExecutionActivation{}, fmt.Errorf("activate delivery execution authority: %w", activationErr)
		}
		if activationErr != nil && rt.Logger != nil {
			handleRuntimeLogPersistenceError("delivery-continuation", "authority_activation_postcommit_failed", rt.Logger.Warn(
				context.WithoutCancel(ctx), "delivery-continuation", "authority_activation_postcommit_failed", nil, activationErr,
			))
		}
		var early []runtimedeliverycontinuation.ErrorReporter
		report := rt.Options.ReportContinuationFailure
		if report != nil {
			early = append(early, func(_ context.Context, err error) { report(rt, err) })
		}
		coordinator, err := runtimedeliverycontinuation.New(
			rt.deliveryStore,
			deliveryAuthority,
			rt.workOccurrence,
			rt.Bus,
			func(reportCtx context.Context, reportErr error) {
				if reportErr == nil {
					return
				}
				rt.failDeliveryContinuation(reportErr)
				if report != nil && report(rt, reportErr) {
					return
				}
				if rt.Logger != nil {
					handleRuntimeLogPersistenceError("delivery-continuation", "continuation_failed", rt.Logger.Error(
						reportCtx, "delivery-continuation", "continuation_failed", nil, reportErr,
					))
				}
			}, early...,
		)
		if err != nil {
			return managedExecutionActivation{}, err
		}
		if err := rt.Bus.SetDeliveryContinuationOwner(coordinator); err != nil {
			return managedExecutionActivation{}, err
		}
		if rt.Pipeline != nil {
			registration, err := rt.Pipeline.RegisterDeliveryContinuationSignal(deliveryAuthority, rt.Bus.SignalDeliveryContinuations)
			if err != nil {
				return managedExecutionActivation{}, fmt.Errorf("register delivery continuation signal owner: %w", err)
			}
			rt.deliverySignalRegistration = registration
		}
		rt.deliveryContinuations = coordinator
	}
	result := managedExecutionActivation{Admission: admission}
	rt.lifecycleMu.Lock()
	rt.startupAdmission = admission
	if rt.startCtx != nil {
		rt.startCtx = managedexecution.WithAdmission(rt.startCtx, admission)
		ctx = rt.startCtx
	}
	rt.lifecycleMu.Unlock()
	return result, nil
}

func (rt *Runtime) releaseManagerStartupClaims(ctx context.Context, source *StartupSource, claims runtimemanager.StartupClaimRelease) {
	rt.lifecycleMu.Lock()
	defer rt.lifecycleMu.Unlock()
	if rt.startupGrant == source.grant && ctx.Err() == nil && !rt.shutdownAdmissionClosed() {
		claims.Open()
	}
}

func (rt *Runtime) recoverManagedExecution(ctx context.Context, replay bool) managedExecutionActivation {
	result := managedExecutionActivation{}
	if !replay {
		return result
	}
	if rt.deliveryStore != nil {
		result.ReplayErr = runtimepipeline.NewRecoveryManagerWith(rt.Bus).RecoverToExhaustion(ctx)
		return result
	}
	if rt.Manager != nil {
		result.ReplaySummary, result.ReplayErr = rt.Manager.RecoverAfterStartupAdmission(ctx)
	}
	return result
}

func (rt *Runtime) startAndSynchronizeDeliveryContinuations(ctx context.Context) error {
	if rt == nil || rt.deliveryContinuations == nil {
		return nil
	}
	if err := rt.deliveryContinuations.Start(ctx); err != nil {
		return err
	}
	return rt.deliveryContinuations.Synchronize(ctx)
}

func (rt *Runtime) failDeliveryContinuation(err error) {
	if rt == nil || err == nil {
		return
	}
	rt.CloseAdmission()
	rt.lifecycleMu.Lock()
	cancel := rt.cancelStart
	rt.lifecycleMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (rt *Runtime) managedActorCensusFingerprint() (string, error) {
	actors := []any{}
	if rt != nil && rt.Manager != nil {
		configs := rt.Manager.ListAgentConfigs()
		actors = make([]any, 0, len(configs))
		for _, cfg := range configs {
			actors = append(actors, cfg)
		}
	}
	raw, err := json.Marshal(actors)
	if err != nil {
		return "", fmt.Errorf("marshal managed actor census: %w", err)
	}
	return runtimeeffects.Fingerprint(raw), nil
}
