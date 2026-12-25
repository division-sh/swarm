package runtime_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	swarmruntime "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedeliverycontinuation "github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llm "github.com/division-sh/swarm/internal/runtime/llm"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
)

type nodeDeliveryRecoveryStore interface {
	externalRuntimeTestDurableEventStore
	runtimepipeline.WorkflowPersistenceOwner
	runtimebus.FlowInstanceActivationCommitOwner
	PipelineObligations() runtimepipelineobligation.Store
}

type renewalTrackingDeliveryStore struct {
	runtimedelivery.Store
	renewals   atomic.Int64
	claims     atomic.Int64
	firstClaim func(claim func() (runtimedelivery.ClaimResult, error)) (runtimedelivery.ClaimResult, error)
}

func (s *renewalTrackingDeliveryStore) ClaimDelivery(ctx context.Context, authority runtimedelivery.ExecutionAuthority, event events.Event, route events.DeliveryRoute) (runtimedelivery.ClaimResult, error) {
	claim := func() (runtimedelivery.ClaimResult, error) {
		return s.Store.ClaimDelivery(ctx, authority, event, route)
	}
	if s.claims.Add(1) == 1 && s.firstClaim != nil {
		return s.firstClaim(claim)
	}
	return claim()
}

type startupRecoveryActivationProbe struct {
	runtimedelivery.Store
	activations atomic.Int64
	faults      atomic.Int64
	cleanupErr  error
}

func (p *startupRecoveryActivationProbe) ActivateDeliveryAuthority(
	ctx context.Context,
	authority runtimedelivery.ExecutionAuthority,
) error {
	p.activations.Add(1)
	return p.Store.ActivateDeliveryAuthority(ctx, authority)
}

func (p *startupRecoveryActivationProbe) ActivateDeliveryAuthorityOutcome(
	ctx context.Context,
	authority runtimedelivery.ExecutionAuthority,
) (runtimedelivery.ActivationCommit, error) {
	p.activations.Add(1)
	commit, err := p.Store.ActivateDeliveryAuthorityOutcome(ctx, authority)
	if commit.Acknowledged {
		err = errors.Join(err, p.cleanupErr)
		if p.cleanupErr != nil {
			p.faults.Add(1)
		}
	}
	return commit, err
}

type committedCleanupPipelineOwner struct {
	runtimepipelineobligation.Store
	err error
}

func (o committedCleanupPipelineOwner) Settle(
	ctx context.Context,
	claim runtimepipelineobligation.Claim,
	disposition runtimepipelineobligation.Disposition,
) (runtimepipelineobligation.SettlementOutcome, error) {
	outcome, err := o.Store.Settle(ctx, claim, disposition)
	if err == nil && outcome.Committed() {
		return outcome, o.err
	}
	return outcome, err
}

type settlingDeliveryContinuationDispatcher struct {
	store       runtimedelivery.Store
	authority   runtimedelivery.ExecutionAuthority
	coordinator *runtimedeliverycontinuation.Coordinator
	dispatches  atomic.Int64
}

func (d *settlingDeliveryContinuationDispatcher) DispatchDeliveryContinuation(
	ctx context.Context,
	event events.Event,
	route events.DeliveryRoute,
) runtimedeliverycontinuation.DispatchResult {
	result, err := d.store.ClaimDelivery(ctx, d.authority, event, route)
	if err != nil {
		return runtimedeliverycontinuation.Fatal(err)
	}
	claimed, ok := result.Acquired()
	if !ok {
		return runtimedeliverycontinuation.Fatal(fmt.Errorf("continuation dispatch disposition = %s", result.Disposition))
	}
	snapshot, err := d.store.SettleSuccess(ctx, claimed.Claim, nil, 0, runtimedelivery.NotApplicableHandlerRuleSelection())
	if err != nil {
		return runtimedeliverycontinuation.Fatal(err)
	}
	if err := d.coordinator.Release(snapshot.DeliveryID); err != nil {
		return runtimedeliverycontinuation.Fatal(err)
	}
	d.dispatches.Add(1)
	return runtimedeliverycontinuation.TerminallySettled()
}

type startupRecoveryOrderStore interface {
	nodeDeliveryRecoveryStore
	runtimebus.FlowInstanceActivationCommitOwner
	swarmruntime.EventPayloadAdmissionBinder
	swarmruntime.AuthorActivityCatalogRegistrar
	runtimerunlifecycle.CandidateOwner
	runtimemanager.ManagerPersistence
	runtimemanager.AgentLifecycleCellCensus
	runtimemanager.AgentLifecycleDiagnosticPersistence
	swarmruntime.RuntimeLogPersistence
	storetest.AgentFixtureStore
	EnsureSourceArtifact(context.Context, *sourceartifact.AdmittedSourceArtifact) (sourceartifact.EnsureResult, error)
}

type startupRecoveryOrderLLM struct{ llm.NoopRuntime }

func (startupRecoveryOrderLLM) ProviderContract() llm.ProviderContract {
	return llm.AnthropicAPIProviderContract()
}

func TestRuntimeStartHydratesPersistedAgentsBeforeRecoveringNodeDeliveriesParity(t *testing.T) {
	proveRuntimeStartupDeliveryOrder(t, "")
}

func TestRuntimeManagedClaimWaitsForTopologyCompletionBothStores(t *testing.T) {
	for _, outcome := range []string{"success", "failure", "cancelled"} {
		t.Run(outcome, func(t *testing.T) { proveRuntimeStartupDeliveryOrder(t, outcome) })
	}
}

func proveRuntimeStartupDeliveryOrder(t *testing.T, outcome string) {
	t.Helper()
	const agentID = "startup-order-agent"
	base := loadEntitylessStartupRecoveryBundle(t)
	files := make(map[string]string)
	for _, entry := range base.SourceArtifact.Entries() {
		files[entry.Label()] = string(entry.Bytes())
	}
	files["agents.yaml"] = agentID + ":\n  type: test\n  role: observer\n  model: regular\n  intent: {inline: observe startup order}\n  subscriptions: [task.completed]\n"
	bundle := loadRuntimeTempBundle(t, files)
	persistedSource, err := runtimecorrelation.NewSourceArtifactFact(bundle.SourceArtifact.BundleHash())
	if err != nil {
		t.Fatalf("construct persisted startup bundle source: %v", err)
	}
	persistedBundleHash := persistedSource.BundleHash()
	rooted, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	for _, backend := range []struct {
		name  string
		setup func(*testing.T) startupRecoveryOrderStore
	}{
		{"postgres", func(t *testing.T) startupRecoveryOrderStore { return storetest.StartPostgresRuntimeStore(t) }},
		{"sqlite", func(t *testing.T) startupRecoveryOrderStore { return storetest.StartSQLiteRuntimeStore(t) }},
	} {
		t.Run(backend.name, func(t *testing.T) {
			selected := backend.setup(t)
			ctx := startupRecoverySourceContext(persistedSource, templateInstanceDeliveryRunID)
			ctx = runtimecorrelation.WithSourceArtifactFact(ctx, persistedSource)
			ctx = runtimecorrelation.WithRootAdmission(ctx, rooted.Admission())
			prepared := prepareExternalRuntimeFixtureProcess(t, ctx, selected)
			preparedCtx := externalRuntimeProcessContext(t, ctx, prepared)
			ensureStartupRecoverySourceArtifact(t, preparedCtx, selected, bundle.SourceArtifact)
			storetest.RequireRun(t, preparedCtx, selected, storetest.RunFixture{
				Origin: storetest.ScenarioSetupOrigin(), RunID: templateInstanceDeliveryRunID,
				BundleHash: persistedBundleHash, Artifact: rooted.Artifact(), RootAdmission: rooted.Admission(),
			})
			activationCleanupErr := errors.New("injected delivery authority postcommit cleanup failure")
			activationProbe := &startupRecoveryActivationProbe{Store: selected, cleanupErr: activationCleanupErr}
			source := semanticview.Wrap(bundle)
			module := newRuntimeTestWorkflowModule(t, source)
			hydrated := atomic.Bool{}
			newRuntime := func(process *worklifetime.Process, deliveries runtimedelivery.Store) *swarmruntime.Runtime {
				var runtime *swarmruntime.Runtime
				var err error
				runtime, err = swarmruntime.NewRuntime(ctx, completeExternalRuntimeTestWorkflowDeps(t, selected, swarmruntime.RuntimeDeps{
					Config:     &config.Config{Runtime: config.RuntimeConfig{RecoveryOnStartup: true}, LLM: config.LLMConfig{Backend: "anthropic"}},
					EventStore: selected, EventBusDurable: externalRuntimeTestDurableDependencies(selected),
					EventPayloadAdmissionBinder: selected, AuthorActivityRegistrars: []swarmruntime.AuthorActivityCatalogRegistrar{selected},
					RunLifecycleCandidates: selected, WorkflowPersistence: runtimepipeline.NewWorkflowPersistence(selected),
					ManagerStore: selected, RuntimeLogStore: selected, ManagerLifecycleDiagnostics: selected,
					ManagerPersistenceRoles: externalRuntimeTestSelectedManagerRoles(selected), DeliveryStore: deliveries,
					PipelineObligations: selected.PipelineObligations(),
					Options: swarmruntime.RuntimeOptions{
						SelfCheck: false, WorkflowModule: module, LLMRuntime: startupRecoveryOrderLLM{},
						RuntimeInstanceID: authorActivityTestRuntimeInstanceID, SourceArtifactFact: persistedSource,
						ProcessWorkOwner: process,
						TestWorkflowNodeHandlerStartHook: func(context.Context, string, events.Event) error {
							cfg, err := runtime.Manager.ResolveAgentConfig(templateInstanceDeliveryRunID, agentID, "")
							if err != nil {
								return fmt.Errorf("workflow-node recovery started before persisted agent hydration: %w", err)
							}
							if cfg.ID != agentID || cfg.ResolvedLLMBackend != "anthropic" {
								return fmt.Errorf("workflow-node recovery observed an unrelated agent descriptor: %+v", cfg)
							}
							hydrated.Store(true)
							return nil
						},
					},
				}))
				if err != nil {
					t.Fatalf("NewRuntime: %v", err)
				}
				return runtime
			}
			// Persist the complete predecessor through the real constructor and
			// readiness owner; recovery must not infer construction from agent rows.
			predecessorProcess := worklifetime.NewProcess()
			predecessor := newRuntime(predecessorProcess, selected)
			predecessorCapability, predecessorGrant := installExternalRuntimeTestGeneration(t, ctx, selected, predecessor, prepared)
			t.Cleanup(func() {
				if err := closeExternalRuntimeTestGeneration(predecessor, predecessorProcess, predecessorCapability); err != nil {
					t.Errorf("close startup predecessor: %v", err)
				}
			})
			if err := predecessor.Start(ctx); err != nil {
				t.Fatalf("start constructor predecessor: %v", err)
			}
			constructionCtx := externalRuntimeGenerationContext(t, testLiveExecutionContext(worklifetime.WithOccurrence(ctx, predecessor.WorkOccurrence())), predecessorGrant)
			if err := predecessor.Manager.ActivateFlowInstance(constructionCtx, runtimepipeline.FlowInstanceActivationRequest{
				ContractBundle: predecessor.Options.WorkflowModule.SemanticSource(),
				Instance:       runtimeflowidentity.Stored(source, ".", templateInstanceDeliveryRunID, templateInstanceDeliveryRunID, templateInstanceDeliveryRunID, ""),
				OccurredAt:     time.Now().UTC(),
			}); err != nil {
				t.Fatalf("construct startup predecessor tree: %v", err)
			}
			predecessorAgent, err := predecessor.Manager.ResolveAgentConfig(templateInstanceDeliveryRunID, agentID, "")
			if err != nil {
				t.Fatal(err)
			}
			agentIdentity, err := predecessorAgent.ConcreteIdentity()
			if err != nil {
				t.Fatal(err)
			}
			if err := closeExternalRuntimeTestGeneration(predecessor, predecessorProcess, predecessorCapability); err != nil {
				t.Fatalf("retire startup predecessor: %v", err)
			}
			preparedSuccessor := prepareExternalRuntimeFixtureProcess(t, ctx, selected)
			handoffCtx := externalRuntimeProcessContext(t, ctx, preparedSuccessor)

			eventID := eventtest.UUID("startup-order-node-event-" + backend.name)
			nodeRoute := startupRecoveryNodeRoute(t, "complete-task")
			nodeRoute.Target = events.MustExistingEntityTarget(events.RouteIdentity{
				FlowID: ".", FlowInstance: templateInstanceDeliveryRunID, EntityID: templateInstanceDeliveryRunID,
			})
			event := eventtest.ExistingRunRootIngress(
				eventID, "task.requested", "test", "", []byte(`{}`), 0,
				templateInstanceDeliveryRunID, events.EnvelopeForTargetRoute(events.EventEnvelope{}, nodeRoute.Target.Route()), time.Now().UTC(),
			)
			storetest.CommitSemanticEventWithRoutes(t, handoffCtx, selected, event, []events.DeliveryRoute{nodeRoute}, runtimepipelineobligation.ScopeSubscribed)

			agentEventID := eventtest.UUID("startup-order-agent-event-" + backend.name)
			agentRoute := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient(agentID), AgentIdentity: agentIdentity}
			agentEvent := eventtest.ExistingRunRootIngress(
				agentEventID, "task.completed", "test", "", []byte(`{}`), 0,
				templateInstanceDeliveryRunID, events.EventEnvelope{}, time.Now().UTC(),
			)
			storetest.CommitSemanticEventWithRoutes(t, handoffCtx, selected, agentEvent, []events.DeliveryRoute{agentRoute}, runtimepipelineobligation.ScopeSubscribed)
			agentProof, err := selected.ProveHandoff(ctx, agentEventID, agentRoute)
			if err != nil {
				t.Fatalf("prove startup agent handoff: %v", err)
			}
			agentSnapshot, err := selected.Snapshot(ctx, agentProof.DeliveryID())
			if err != nil {
				t.Fatalf("load startup agent authority: %v", err)
			}
			if outcome != "" {
				processOwner := worklifetime.NewProcess()
				claims := &startupCutClaimStore{
					Store: selected, eventID: agentEventID, tokens: make(chan effects.LifecycleToken, 1),
				}
				successor := newRuntime(processOwner, claims)
				capability, grant := installExternalRuntimeTestGeneration(t, ctx, selected, successor, preparedSuccessor)
				t.Cleanup(func() {
					if err := closeExternalRuntimeTestGeneration(successor, processOwner, capability); err != nil {
						t.Error(err)
						return
					}
					if outcome != "success" {
						snapshot, err := selected.Snapshot(ctx, agentProof.DeliveryID())
						if err != nil || snapshot.ClaimVersion != 0 || !snapshot.StartedAt.IsZero() || claims.acquired.Load() != 0 {
							t.Errorf("claim after aborted completion and joined cleanup: %+v, %v", snapshot, err)
						}
					}
				})
				if agentSnapshot.Status != runtimedelivery.StatusPending || agentSnapshot.ClaimVersion != 0 {
					t.Fatalf("pre-cut delivery is not waiting: %+v", agentSnapshot)
				}
				probeStartupClaimBeforeCompletion(t, ctx, successor, grant, claims, agentEvent, agentRoute, agentProof.DeliveryID(), outcome)
				return
			}
			predecessorAuthority, err := runtimedelivery.NewNormalExecutionAuthority(
				agentSnapshot.Authority.SourceArtifact(), "startup-predecessor-"+backend.name, 41,
			)
			if err != nil {
				t.Fatalf("construct startup predecessor authority: %v", err)
			}
			if err := selected.ActivateDeliveryAuthority(handoffCtx, predecessorAuthority); err != nil {
				t.Fatalf("activate startup predecessor authority: %v", err)
			}
			if result, err := selected.ClaimDelivery(handoffCtx, predecessorAuthority, agentEvent, agentRoute); err != nil {
				t.Fatalf("claim startup predecessor agent delivery: %v", err)
			} else if _, ok := result.Acquired(); !ok {
				t.Fatalf("startup predecessor claim = %#v, want acquired", result)
			}

			processOwner := worklifetime.NewProcess()
			runtime := newRuntime(processOwner, activationProbe)
			capability, _ := installExternalRuntimeTestGeneration(t, ctx, selected, runtime, preparedSuccessor)
			t.Cleanup(func() {
				if err := closeExternalRuntimeTestGeneration(runtime, processOwner, capability); err != nil {
					t.Errorf("close startup-order generation: %v", err)
				}
			})

			if err := runtime.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			if got := activationProbe.activations.Load(); got != 1 {
				t.Fatalf("acknowledged delivery authority activations = %d, want 1", got)
			}
			if got := activationProbe.faults.Load(); got != 1 {
				t.Fatalf("injected delivery authority cleanup faults = %d, want 1", got)
			}
			if _, err := runtime.Manager.ResolveAgentConfig(templateInstanceDeliveryRunID, agentID, ""); err != nil {
				t.Fatalf("startup did not hydrate the persisted static agent: %v", err)
			}
			waitForRecoveredNodeDelivery(t, ctx, selected, eventID, nodeRoute, 1)
			waitForRecoveredNodeDelivery(t, ctx, selected, agentEventID, agentRoute, 1)
			if !hydrated.Load() {
				t.Fatal("startup order proof delivered the workflow node before persisted agent hydration")
			}
		})
	}
}

type startupCutClaimStore struct {
	runtimedelivery.Store
	eventID  string
	tokens   chan effects.LifecycleToken
	acquired atomic.Int64
}

func (s *startupCutClaimStore) ClaimDelivery(ctx context.Context, authority runtimedelivery.ExecutionAuthority, event events.Event, route events.DeliveryRoute) (runtimedelivery.ClaimResult, error) {
	result, err := s.Store.ClaimDelivery(ctx, authority, event, route)
	if event.ID() == s.eventID && result.Disposition == runtimedelivery.ClaimAcquired && result.Acknowledged {
		s.acquired.Add(1)
		token, _ := effects.LifecycleTokenFromContext(ctx)
		select {
		case s.tokens <- token:
		default:
		}
	}
	return result, err
}

type startupCutReturnOwner struct {
	runtimebus.DeliveryContinuationOwner
	deliveryID string
	returned   chan bool
}

func (o startupCutReturnOwner) Acquire(id string) (worklifetime.DeliveryAcquisition, error) {
	result, err := o.DeliveryContinuationOwner.Acquire(id)
	if continuation, ok := result.Acquired(); ok && id == o.deliveryID && err == nil {
		return worklifetime.AcquiredDelivery(startupCutReturn{continuation, o.returned}), nil
	}
	return result, err
}

type startupCutReturn struct {
	worklifetime.DeliveryContinuation
	returned chan bool
}

func (c startupCutReturn) Resolve(ctx context.Context, intent worklifetime.DeliveryContinuationIntent) (worklifetime.DeliveryContinuationResolution, error) {
	result, err := c.DeliveryContinuation.Resolve(ctx, intent)
	if err == nil && intent == worklifetime.DeliveryContinuationReturn && result == worklifetime.DeliveryContinuationReturned {
		// A buffered route retire calls EventDelivery.Complete directly;
		// the live receiver completes through its carrier guard.
		var pcs [16]uintptr
		frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
		live := false
		for {
			frame, more := frames.Next()
			if strings.HasSuffix(frame.Function, "/worklifetime.(*DeliveryCarrierGuard).Complete") {
				live = true
				break
			}
			if !more {
				break
			}
		}
		select {
		case c.returned <- live:
		default:
		}
	}
	return result, err
}

func probeStartupClaimBeforeCompletion(t *testing.T, ctx context.Context, rt *swarmruntime.Runtime,
	grant startupownership.LiveGenerationGrant, store *startupCutClaimStore, event events.Event, route events.DeliveryRoute, deliveryID, outcome string) {
	t.Helper()
	startCtx, cancelStart := context.WithCancel(ctx)
	defer cancelStart()
	release, err := rt.PrepareStart(startCtx)
	if err != nil {
		t.Fatal(err)
	}
	activationCtx := externalRuntimeGenerationContext(t, testLiveExecutionContext(worklifetime.WithOccurrence(ctx, rt.WorkOccurrence())), grant)
	source := rt.Options.WorkflowModule.SemanticSource()
	created, finish, err := rt.Manager.PrepareStandingFlowInstance(activationCtx, runtimepipeline.FlowInstanceActivationRequest{
		ContractBundle: source,
		Instance:       runtimeflowidentity.Stored(source, ".", event.RunID(), event.RunID(), event.RunID(), ""),
		OccurredAt:     time.Now().UTC(),
	})
	if err != nil || created || finish == nil {
		t.Fatalf("fixture did not prepare the exact existing standing topology: created=%t finish=%t err=%v", created, finish != nil, err)
	}
	completionErr := errors.New("standing completion failed")
	var wantErr error
	err = release.Start(func() error {
		running := rt.Manager.IsRunning()
		recipients := rt.Bus.ResolveSubscribedRecipients(string(event.Type()))
		if !running || !slices.Contains(recipients, route.Recipient.ID()) {
			return fmt.Errorf("exact managed route was not started by startup: running=%t recipients=%v want=%s", running, recipients, route.Recipient.ID())
		}
		cutCtx, cancel := context.WithTimeout(externalRuntimeGenerationContext(t,
			testLiveExecutionContext(worklifetime.WithOccurrence(ctx, rt.WorkOccurrence())), grant), 2*time.Second)
		defer cancel()
		proof, err := store.ProveHandoff(cutCtx, event.ID(), route)
		if err != nil || proof.DeliveryID() != deliveryID {
			return fmt.Errorf("read exact committed delivery handoff: %w", err)
		}
		if err := rt.Bus.AcceptCommittedDeliveryHandoffs([]runtimedelivery.DurableHandoffProof{proof}); err != nil {
			return fmt.Errorf("transfer exact native handoff: %w", err)
		}
		returned := make(chan bool, 1)
		if err := rt.Bus.SetDeliveryContinuationOwner(startupCutReturnOwner{rt.Bus.DeliveryContinuationOwner(), deliveryID, returned}); err != nil {
			return err
		}
		result := rt.Bus.DispatchDeliveryContinuation(cutCtx, event, route)
		if result.Disposition() != runtimedeliverycontinuation.DispatchTransferred {
			return fmt.Errorf("cut did not dispatch exact waiting delivery: %v (%v)", result.Disposition(), result.Failure())
		}
		select {
		case claimed := <-store.tokens:
			snapshot, err := store.Snapshot(cutCtx, deliveryID)
			if err != nil || !claimed.Valid() || claimed.Identity != route.AgentIdentity || snapshot.ClaimVersion == 0 || snapshot.StartedAt.IsZero() {
				return fmt.Errorf("invalid early claim evidence: %+v, %+v, %v", claimed, snapshot, err)
			}
			return fmt.Errorf("managed loop acknowledged native claim %s before topology completion (generation %d)", deliveryID, claimed.Generation)
		case live := <-returned:
			if !live || cutCtx.Err() != nil || startCtx.Err() != nil || !rt.Manager.IsRunning() {
				return fmt.Errorf("delivery returned outside the live held receiver")
			}
		case <-cutCtx.Done():
			return fmt.Errorf("no exact queued carrier return at cut: %w", cutCtx.Err())
		}
		snapshot, err := store.Snapshot(cutCtx, deliveryID)
		if err != nil || snapshot.Status != runtimedelivery.StatusPending || snapshot.ClaimVersion != 0 || !snapshot.StartedAt.IsZero() {
			return fmt.Errorf("returned delivery was not pending and unstarted: %+v, %v", snapshot, err)
		}
		switch outcome {
		case "failure":
			wantErr = completionErr
		case "cancelled":
			cancelStart()
			wantErr = context.Canceled
		default:
			return finish()
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("startup result %v, want %v", err, wantErr)
	}
	if wantErr == nil {
		waitForRecoveredNodeDelivery(t, ctx, store, event.ID(), route, 1)
		if got := store.acquired.Load(); got != 1 {
			t.Fatalf("acknowledged native claims = %d, want 1", got)
		}
	}
}

func TestRuntimeStartRecoveryDisabledRejectsExecutableDeliveryInventoryParity(t *testing.T) {
	currentBundle := loadEntitylessStartupRecoveryBundle(t)
	currentArtifact := currentBundle.SourceArtifact
	currentSource, err := runtimecorrelation.NewSourceArtifactFact(currentArtifact.BundleHash())
	if err != nil {
		t.Fatalf("construct current startup source: %v", err)
	}
	foreignArtifact := startupRecoverySourceArtifact(t, "foreign-startup-recovery")
	foreignSource, err := runtimecorrelation.NewSourceArtifactFact(foreignArtifact.BundleHash())
	if err != nil {
		t.Fatalf("construct foreign startup source: %v", err)
	}
	modes := []struct {
		name                             string
		recoveryOnStartup                bool
		disablePersistentStartupRecovery bool
	}{
		{name: "config_disabled"},
		{name: "internal_persistent_recovery_disabled", recoveryOnStartup: true, disablePersistentStartupRecovery: true},
	}
	cases := []struct {
		name       string
		agentID    string
		nodeID     string
		state      string
		paused     bool
		foreign    bool
		wantDenied bool
	}{
		{name: "pending_agent", agentID: "startup-agent", state: "pending", wantDenied: true},
		{name: "pending_node", nodeID: "complete-task", state: "pending", wantDenied: true},
		{name: "future_failed", agentID: "startup-agent", state: "future_failed", wantDenied: true},
		{name: "busy_in_progress", agentID: "startup-agent", state: "busy", wantDenied: true},
		{name: "reclaimable_in_progress", nodeID: "complete-task", state: "reclaimable", wantDenied: true},
		{name: "paused_pending_agent", agentID: "startup-agent", state: "pending", paused: true, wantDenied: true},
		{name: "paused_pending_node", nodeID: "complete-task", state: "pending", paused: true, wantDenied: true},
		{name: "paused_future_failed", agentID: "startup-agent", state: "future_failed", paused: true, wantDenied: true},
		{name: "paused_busy_in_progress", agentID: "startup-agent", state: "busy", paused: true, wantDenied: true},
		{name: "paused_reclaimable_in_progress", nodeID: "complete-task", state: "reclaimable", paused: true, wantDenied: true},
		{name: "foreign_bundle_excluded", agentID: "foreign-agent", state: "pending", foreign: true},
		{name: "empty_control"},
	}

	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range modes {
			for _, test := range cases {
				t.Run(backend+"/"+mode.name+"/"+test.name, func(t *testing.T) {
					var (
						db       *sql.DB
						selected startupRecoveryOrderStore
					)
					if backend == "postgres" {
						_, postgresDB, cleanup := testutil.StartPostgres(t)
						t.Cleanup(cleanup)
						db = postgresDB
						selected = storetest.AdmitPostgresRuntimeStore(t, postgresDB)
					} else {
						sqliteStore := storetest.StartSQLiteRuntimeStore(t)
						db = storetest.Database(sqliteStore)
						selected = sqliteStore
					}

					currentRunID := eventtest.UUID("recovery-disabled-current-" + backend + "-" + mode.name + "-" + test.name)
					currentCtx := startupRecoverySourceContext(currentSource, currentRunID)
					preparedProcess := prepareExternalRuntimeFixtureProcess(t, currentCtx, selected)
					currentCtx, err = startupownership.WithProcessMutationAuthority(currentCtx, preparedProcess)
					if err != nil {
						t.Fatal(err)
					}
					seedStartupRecoverySourceRun(t, currentCtx, selected, currentSource, currentArtifact, currentRunID)

					var (
						deliveryID  string
						deliveryCtx context.Context
						before      runtimedelivery.Snapshot
					)
					if test.state != "" {
						eventSource := currentSource
						eventRunID := currentRunID
						eventCtx := currentCtx
						if test.foreign {
							eventSource = foreignSource
							eventRunID = eventtest.UUID("recovery-disabled-foreign-" + backend + "-" + mode.name)
							eventCtx = startupRecoverySourceContext(eventSource, eventRunID)
							eventCtx, err = startupownership.WithProcessMutationAuthority(eventCtx, preparedProcess)
							if err != nil {
								t.Fatal(err)
							}
							seedStartupRecoverySourceRun(t, eventCtx, selected, eventSource, foreignArtifact, eventRunID)
						}
						var route events.DeliveryRoute
						if test.agentID != "" {
							route = startupRecoveryAgentRoute(t, eventRunID, test.agentID)
						} else {
							route = startupRecoveryNodeRoute(t, test.nodeID)
						}
						deliveryCtx = eventCtx
						event := eventtest.ExistingRunRootIngress(
							eventtest.UUID("recovery-disabled-event-"+backend+"-"+mode.name+"-"+test.name),
							"task.requested", "test", "", []byte(`{}`), 0, eventRunID,
							events.EnvelopeForEntityID(events.EventEnvelope{}, eventtest.UUID("recovery-disabled-entity-"+backend+"-"+mode.name+"-"+test.name)),
							time.Now().UTC(),
						)
						storetest.CommitSemanticEventWithInitialFacts(
							t, eventCtx, selected, event, []events.DeliveryRoute{route},
							runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
						)
						deliveryID, err = runtimedelivery.DeliveryID(event.ID(), route)
						if err != nil {
							t.Fatalf("derive startup delivery id: %v", err)
						}
						switch test.state {
						case "pending":
						case "future_failed":
							claimed, claimErr := storetest.ClaimDelivery(eventCtx, selected, event, route)
							if claimErr != nil {
								t.Fatalf("claim future-failed startup delivery: %v", claimErr)
							}
							failure := runtimefailures.FromError(errors.New("retry after startup"), "startup-recovery-test", "schedule_retry")
							if _, settleErr := selected.SettleFailure(eventCtx, claimed.Claim, runtimedelivery.Settlement{
								Disposition: runtimedelivery.FailureRetry,
								Failure:     &failure.Failure,
								RetryBase:   time.Hour, RuleSelection: runtimedelivery.NotApplicableHandlerRuleObservation(),
							}); settleErr != nil {
								t.Fatalf("settle future-failed startup delivery: %v", settleErr)
							}
						case "busy":
							if _, claimErr := storetest.ClaimDelivery(eventCtx, selected, event, route); claimErr != nil {
								t.Fatalf("claim busy startup delivery: %v", claimErr)
							}
						case "reclaimable":
							if _, claimErr := storetest.ClaimDelivery(eventCtx, selected, event, route); claimErr != nil {
								t.Fatalf("claim reclaimable startup delivery: %v", claimErr)
							}
							expireNodeDeliveryClaim(t, eventCtx, db, backend == "postgres", deliveryID)
						default:
							t.Fatalf("unknown startup delivery state %q", test.state)
						}
						before, err = selected.Snapshot(eventCtx, deliveryID)
						if err != nil {
							t.Fatalf("load prepared startup delivery: %v", err)
						}
					}

					if test.paused {
						controlStore, ok := selected.(runtimeruncontrol.Store)
						if !ok {
							t.Fatalf("selected store %T lacks run control", selected)
						}
						control := runtimeruncontrol.NewController(controlStore, nil, runtimeruncontrol.Options{})
						if _, err := control.Pause(currentCtx, runtimeruncontrol.TransitionRequest{RunID: currentRunID, Reason: "operator-pause"}); err != nil {
							t.Fatalf("pause retained delivery debt: %v", err)
						}
					}
					workflowPersistence := runtimepipeline.NewWorkflowPersistence(selected)
					if backend == "sqlite" {
						workflowPersistence = runtimepipeline.NewWorkflowPersistence(selected)
					}
					module := newRuntimeTestWorkflowModule(t, semanticview.Wrap(currentBundle))
					processOwner := worklifetime.NewProcess()
					activationProbe := &startupRecoveryActivationProbe{Store: selected}
					handlerStarts := atomic.Int64{}
					runtime, runtimeErr := swarmruntime.NewRuntime(currentCtx, completeExternalRuntimeTestWorkflowDeps(t, selected, swarmruntime.RuntimeDeps{
						Config: &config.Config{
							Runtime: config.RuntimeConfig{RecoveryOnStartup: mode.recoveryOnStartup},
							LLM:     config.LLMConfig{Backend: "anthropic"},
						},

						EventStore: selected, EventBusDurable: externalRuntimeTestDurableDependencies(selected),
						EventPayloadAdmissionBinder: selected, AuthorActivityRegistrars: []swarmruntime.AuthorActivityCatalogRegistrar{selected},
						RunLifecycleCandidates: selected, WorkflowPersistence: workflowPersistence,
						ManagerStore:            selected,
						ManagerPersistenceRoles: externalRuntimeTestSelectedManagerRoles(selected), DeliveryStore: activationProbe,
						PipelineObligations: selected.PipelineObligations(),

						Options: swarmruntime.RuntimeOptions{
							SelfCheck: false, WorkflowModule: module, LLMRuntime: startupRecoveryOrderLLM{},
							RuntimeInstanceID: authorActivityTestRuntimeInstanceID, SourceArtifactFact: currentSource,
							ProcessWorkOwner:                 processOwner,
							DisablePersistentStartupRecovery: mode.disablePersistentStartupRecovery,
							TestWorkflowNodeHandlerStartHook: func(context.Context, string, events.Event) error {
								handlerStarts.Add(1)
								return nil
							},
						},
					}))
					if runtimeErr != nil {
						t.Fatalf("NewRuntime: %v", runtimeErr)
					}
					capability, _ := installExternalRuntimeTestGeneration(t, currentCtx, selected, runtime, preparedProcess)
					t.Cleanup(func() {
						if closeErr := closeExternalRuntimeTestGeneration(runtime, processOwner, capability); closeErr != nil {
							t.Errorf("close startup-decision generation: %v", closeErr)
						}
					})
					startErr := runtime.Start(currentCtx)
					if test.wantDenied {
						if startErr == nil {
							t.Fatal("Runtime.Start succeeded with recovery disabled and executable delivery work")
						}
						if got := activationProbe.activations.Load(); got != 0 {
							t.Fatalf("delivery authority activations = %d, want denial before activation", got)
						}
					} else {
						if startErr != nil {
							t.Fatalf("Runtime.Start control failed: %v", startErr)
						}
						if got := activationProbe.activations.Load(); got != 1 {
							t.Fatalf("delivery authority activations = %d, want one for admitted startup", got)
						}
					}
					if got := handlerStarts.Load(); got != 0 {
						t.Fatalf("workflow handler starts = %d, want none before recovery admission", got)
					}
					if deliveryID != "" {
						after, snapshotErr := selected.Snapshot(deliveryCtx, deliveryID)
						if snapshotErr != nil {
							t.Fatalf("load delivery after startup decision: %v", snapshotErr)
						}
						if !reflect.DeepEqual(after, before) {
							t.Fatalf("startup decision mutated delivery\nbefore: %#v\nafter:  %#v", before, after)
						}
					}
				})
			}
		}
	}
}

func TestCommittedPipelineHandoffCleanupFailureWakesExactDeliveryOnceParity(t *testing.T) {
	artifact := startupRecoverySourceArtifact(t, "pipeline-handoff-cleanup")
	rooted, err := artifact.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	repo := canonicalrouting.RepoRoot(t)
	bundle, err := runtimecontracts.LoadWorkflowContractBundleFromRootedSource(repo, rooted, runtimecontracts.DefaultPlatformSpecFile(repo), runtimecontracts.WorkflowContractLoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := runtimecorrelation.NewSourceArtifactFact(artifact.BundleHash())
	if err != nil {
		t.Fatalf("construct pipeline handoff source: %v", err)
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var selected startupRecoveryOrderStore
			if backend == "postgres" {
				_, postgresDB, cleanup := testutil.StartPostgres(t)
				t.Cleanup(cleanup)
				selected = storetest.AdmitPostgresRuntimeStore(t, postgresDB)
			} else {
				sqliteStore := storetest.StartSQLiteRuntimeStore(t)
				selected = sqliteStore
			}
			runID := eventtest.UUID("pipeline-handoff-cleanup-run-" + backend)
			ctx := startupRecoverySourceContext(source, runID)
			ctx = originalRuntimeFixtureContext(t, ctx, selected)
			ctx = runtimecorrelation.WithRootAdmission(ctx, rooted.Admission())
			seedStartupRecoverySourceRun(t, ctx, selected, source, artifact, runID)
			route := startupRecoveryNodeRoute(t, "complete-task")
			event := eventtest.ExistingRunRootIngress(
				eventtest.UUID("pipeline-handoff-cleanup-event-"+backend),
				"task.requested", "test", "", []byte(`{}`), 0, runID,
				events.EnvelopeForTargetRoute(events.EventEnvelope{}, route.Target.Route()),
				time.Now().UTC(),
			)
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, event, []events.DeliveryRoute{route},
				runtimepipelineobligation.ScopeSubscribed, nil,
			)
			deliveryID, err := runtimedelivery.DeliveryID(event.ID(), route)
			if err != nil {
				t.Fatalf("derive pipeline handoff delivery id: %v", err)
			}
			snapshot, err := selected.Snapshot(ctx, deliveryID)
			if err != nil {
				t.Fatalf("load pipeline handoff delivery: %v", err)
			}

			injectedErr := errors.New("injected committed pipeline cleanup failure")
			pipelineOwner := committedCleanupPipelineOwner{
				Store: selected.PipelineObligations(),
				err:   injectedErr,
			}
			bus, err := newScopedTestEventBus(t, selected, runtimebus.EventBusOptions{
				ContractBundle:      semanticview.Wrap(bundle),
				PipelineObligations: pipelineOwner,
				SourceArtifactFact:  source,
				DeliveryAuthority:   snapshot.Authority,
			})
			if err != nil {
				t.Fatalf("construct pipeline handoff event bus: %v", err)
			}
			dispatcher := &settlingDeliveryContinuationDispatcher{
				store: selected, authority: snapshot.Authority,
			}
			coordinator, err := runtimedeliverycontinuation.New(
				selected,

				snapshot.Authority,
				runtimeTestEventBusWorkOwner(t, bus),
				dispatcher,
				func(_ context.Context, reportErr error) { t.Errorf("pipeline handoff continuation: %v", reportErr) })

			if err != nil {
				t.Fatalf("construct pipeline handoff coordinator: %v", err)
			}
			dispatcher.coordinator = coordinator
			if err := bus.SetDeliveryContinuationOwner(coordinator); err != nil {
				t.Fatalf("install pipeline handoff coordinator: %v", err)
			}
			if err := coordinator.Start(ctx); err != nil {
				t.Fatalf("start pipeline handoff coordinator: %v", err)
			}
			t.Cleanup(func() {
				retireCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := coordinator.Retire(retireCtx); err != nil {
					t.Errorf("retire pipeline handoff coordinator: %v", err)
				}
			})
			if got := dispatcher.dispatches.Load(); got != 0 {
				t.Fatalf("hidden pre-settlement delivery dispatches = %d, want 0", got)
			}

			result, sweepErr := bus.SweepPipelineObligations(ctx, 1)
			if !errors.Is(sweepErr, injectedErr) {
				t.Fatalf("pipeline sweep error = %v, want committed cleanup evidence", sweepErr)
			}
			if result.Settled != 1 {
				t.Fatalf("pipeline sweep reported settled = %d, want acknowledged settlement despite auxiliary cleanup error", result.Settled)
			}
			deadline := time.Now().Add(2 * time.Second)
			for dispatcher.dispatches.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if got := dispatcher.dispatches.Load(); got != 1 {
				t.Fatalf("post-commit delivery dispatches = %d, want 1 without unrelated wake", got)
			}
			delivered, err := selected.Snapshot(ctx, deliveryID)
			if err != nil {
				t.Fatalf("load settled pipeline handoff delivery: %v", err)
			}
			if delivered.Status != runtimedelivery.StatusDelivered {
				t.Fatalf("post-commit delivery status = %s, want delivered", delivered.Status)
			}
			coordinator.Signal()
			select {
			case <-time.After(25 * time.Millisecond):
			}
			if got := dispatcher.dispatches.Load(); got != 1 {
				t.Fatalf("post-terminal coordinator wake dispatched %d times, want exactly once", got)
			}
		})
	}
}

func startupRecoveryAgentRoute(t *testing.T, runID, agentID string) events.DeliveryRoute {
	t.Helper()
	name, err := runtimeagentidentity.DeclaredName(agentID, "swarm-test://root/agents/"+agentID)
	if err != nil {
		t.Fatalf("construct startup recovery agent name: %v", err)
	}
	identity, err := runtimeagentidentity.New(runID, name, runtimeagentidentity.RootRoute())
	if err != nil {
		t.Fatalf("construct startup recovery agent identity: %v", err)
	}
	return events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient(agentID), AgentIdentity: identity}
}

func startupRecoveryNodeRoute(t testing.TB, nodeID string) events.DeliveryRoute {
	t.Helper()
	return events.DeliveryRoute{
		Recipient: events.MustNodeDeliveryRecipient(identitytest.RootNode(t, nodeID)),
		Target: events.MustEntitylessReceiverTarget(events.RouteIdentity{
			FlowID: ".", FlowInstance: templateInstanceDeliveryRunID,
		}),
	}
}

func startupRecoverySourceContext(source runtimecorrelation.SourceArtifactFact, runID string) context.Context {
	ctx := runtimecorrelation.WithSourceArtifactFact(context.Background(), source)
	ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(
		authorActivityTestRuntimeInstanceID,
		source.BundleHash(),
	))
	return runtimecorrelation.WithRunID(ctx, runID)
}

func seedStartupRecoverySourceRun(
	t *testing.T,
	ctx context.Context,
	selected startupRecoveryOrderStore,
	source runtimecorrelation.SourceArtifactFact,
	artifact *sourceartifact.AdmittedSourceArtifact,
	runID string,
) {
	t.Helper()
	bundleHash := source.BundleHash()
	if artifact == nil || artifact.BundleHash() != bundleHash {
		t.Fatalf("startup recovery artifact = %v, want exact source %s", artifact, bundleHash)
	}
	rooted, err := artifact.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	ctx = runtimecorrelation.WithRootAdmission(ctx, rooted.Admission())
	ensureStartupRecoverySourceArtifact(t, ctx, selected, artifact)
	fixture := storetest.RunFixture{
		Origin: storetest.ScenarioSetupOrigin(), RunID: runID,
		BundleHash: bundleHash,
		Artifact:   artifact, RootAdmission: rooted.Admission(),
	}
	storetest.RequireRun(t, ctx, selected, fixture)
}

func loadEntitylessStartupRecoveryBundle(t *testing.T) *runtimecontracts.WorkflowContractBundle {
	t.Helper()
	repoRoot := filepath.Clean(filepath.Join("..", ".."))
	fixtureRoot := filepath.Join(repoRoot, "tests", "tier8-boot-verification", "test-boot-success")
	files := make(map[string]string)
	for _, name := range []string{"manifest.yaml", "schema.yaml", "events.yaml", "nodes.yaml"} {
		body, err := os.ReadFile(filepath.Join(fixtureRoot, name))
		if err != nil {
			t.Fatalf("read startup recovery fixture %s: %v", name, err)
		}
		files[name] = string(body)
	}
	files["schema.yaml"] = `stages: []
inputs:
  - task.requested
  - task.completed
`
	files["events.yaml"] += "task.completed:\n"
	files["nodes.yaml"] = strings.ReplaceAll(files["nodes.yaml"], "task.requested:\n    advances_to: done", "task.requested: {}")
	return loadRuntimeTempBundle(t, files)
}

func ensureStartupRecoverySourceArtifact(t *testing.T, ctx context.Context, selected startupRecoveryOrderStore, artifact *sourceartifact.AdmittedSourceArtifact) {
	t.Helper()
	if _, err := selected.EnsureSourceArtifact(ctx, artifact); err != nil {
		t.Fatalf("persist startup recovery source artifact: %v", err)
	}
}

func startupRecoverySourceArtifact(t *testing.T, name string) *sourceartifact.AdmittedSourceArtifact {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "schema.yaml"), []byte("# fixture: "+name+"\nstages: []\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	artifact, err := sourceartifact.AdmitDirectory(root)
	if err != nil {
		t.Fatalf("admit startup recovery source artifact: %v", err)
	}
	return artifact
}

func (s *renewalTrackingDeliveryStore) RenewClaim(ctx context.Context, claim runtimedelivery.Claim) (runtimedelivery.ClaimCommit, error) {
	s.renewals.Add(1)
	return s.Store.RenewClaim(ctx, claim)
}

type nodeDeliveryBus interface {
	runtimedeliverycontinuation.Dispatcher
	SetDeliveryAuthority(runtimedelivery.ExecutionAuthority) error
	SetDeliveryContinuationOwner(runtimebus.DeliveryContinuationOwner) error
}

// lookFirstBus ends the first dispatch only after the pause of an open step and
// every look asked for by then.
type lookFirstBus struct {
	*runtimebus.EventBus
	held sync.Once
}

func (b *lookFirstBus) DispatchDeliveryContinuation(ctx context.Context, event events.Event, route events.DeliveryRoute) runtimedeliverycontinuation.DispatchResult {
	result := b.EventBus.DispatchDeliveryContinuation(ctx, event, route)
	b.held.Do(func() {
		time.Sleep(runtimedeliverycontinuation.OpenStepPause + 100*time.Millisecond)
		coordinator := b.DeliveryContinuationOwner().(*runtimedeliverycontinuation.Coordinator)
		for range 8 { // A look on request may come before a pending one.
			if coordinator.Synchronize(ctx) != nil {
				break
			}
		}
	})
	return result
}

func startNodeDeliveryContinuation(
	t *testing.T,
	ctx context.Context,
	eventBus nodeDeliveryBus,
	selected runtimedelivery.Store,
	workOwner worklifetime.Occurrence,
	eventID string,
	route events.DeliveryRoute,
) *runtimedeliverycontinuation.Coordinator {
	t.Helper()
	deliveryID, err := runtimedelivery.DeliveryID(eventID, route)
	if err != nil {
		t.Fatalf("derive node recovery delivery identity: %v", err)
	}
	snapshot, err := selected.Snapshot(ctx, deliveryID)
	if err != nil {
		t.Fatalf("load node recovery delivery authority: %v", err)
	}
	if err := selected.ActivateDeliveryAuthority(ctx, snapshot.Authority); err != nil {
		t.Fatalf("activate node recovery delivery authority: %v", err)
	}
	if err := eventBus.SetDeliveryAuthority(snapshot.Authority); err != nil {
		t.Fatalf("configure node recovery delivery authority: %v", err)
	}
	coordinator, err := runtimedeliverycontinuation.New(
		selected,

		snapshot.Authority,
		workOwner,
		eventBus,
		func(_ context.Context, reportErr error) {
			t.Errorf("node delivery continuation failed: %v", reportErr)
		})

	if err != nil {
		t.Fatalf("construct node delivery continuation coordinator: %v", err)
	}
	if err := eventBus.SetDeliveryContinuationOwner(coordinator); err != nil {
		t.Fatalf("configure node delivery continuation owner: %v", err)
	}
	if err := coordinator.Start(ctx); err != nil {
		t.Fatalf("start node delivery continuation coordinator: %v", err)
	}
	t.Cleanup(func() {
		retireCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := coordinator.Retire(retireCtx); err != nil {
			t.Errorf("retire node delivery continuation coordinator: %v", err)
		}
	})
	return coordinator
}

func TestDeliveryContinuationCoordinatorRecoversNodeDeliveriesThroughCanonicalSelectedStore(t *testing.T) {
	for _, backend := range []struct {
		name  string
		setup func(*testing.T, semanticview.Source) (context.Context, nodeDeliveryRecoveryStore)
	}{
		{
			name: "postgres",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartPostgresRuntimeStore(t)
				ctx := seedRuntimeTestRunForSource(t, selected, source)
				return ctx, selected
			},
		},
		{
			name: "sqlite",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartSQLiteRuntimeStore(t)
				fact := runtimeTestSourceArtifactFact(t, source)
				ctx := runtimecorrelation.WithRunID(runtimecorrelation.WithSourceArtifactFact(context.Background(), fact), templateInstanceDeliveryRunID)
				ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, fact.BundleHash()))
				bundle, _ := semanticview.Bundle(source)
				ctx = originalRuntimeFixtureContext(t, ctx, selected)
				storetest.RequireRun(t, ctx, selected, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: templateInstanceDeliveryRunID, Artifact: bundle.SourceArtifact})
				return ctx, selected
			},
		},
	} {
		t.Run(backend.name, func(t *testing.T) {
			bundle := loadRuntimeBundleRoot(t, canonicalrouting.CopyArtifactActionResultDelivery(t, "template", false))
			source := semanticview.Wrap(bundle)
			ctx, selected := backend.setup(t, source)
			var pc *runtimepipeline.PipelineCoordinator
			bus, err := newScopedTestEventBus(t, selected, runtimebus.EventBusOptions{
				ContractBundle: source, SourceArtifactFact: runtimeTestSourceArtifactFact(t, source),
				InterceptorProvider: func() []runtimebus.EventInterceptor {
					if pc == nil {
						return nil
					}
					return []runtimebus.EventInterceptor{pc}
				},
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			workflowPersistence := runtimepipeline.NewWorkflowPersistence(selected)
			if backend.name == "sqlite" {
				workflowPersistence = runtimepipeline.NewWorkflowPersistence(selected)
			}
			deliveryOwner := &renewalTrackingDeliveryStore{Store: selected}
			workOwner := runtimeTestEventBusWorkOwner(t, bus)
			pc = newExternalRuntimeTestPipelineCoordinator(t, bus, selected, runtimepipeline.PipelineCoordinatorOptions{
				WorkOwner:           workOwner,
				Module:              newRuntimeTestWorkflowModule(t, source),
				Persistence:         workflowPersistence,
				RunLifecycle:        selected,
				PipelineObligations: selected.PipelineObligations(),
				DeliveryStore:       deliveryOwner,
				DeliveryRuntime:     bus,
			})

			instance := artifactActionResultWorkflowInstance(source)
			instance.Mode, instance.InstanceKey, instance.WorkflowVersion = runtimecontracts.FlowModeTemplate, "inst-1", source.WorkflowVersion()
			seedRuntimeTestKeylessSource(t, ctx, selected, pc, semanticview.RootExecutionFlowID(source))
			seedRuntimeTestPreparedInstance(t, ctx, selected, pc, instance)

			eventID := "99999999-9999-4999-8999-999999999981"
			target := events.RouteIdentity{FlowID: "repo-scaffold", FlowInstance: "repo-scaffold/inst-1", EntityID: artifactActionResultEntityID}
			event := eventtest.ExistingRunRootIngressWithRoutingSource(
				eventID,
				"repo-scaffold/inst-1/repo_scaffold.repo_commit_succeeded",
				"test",
				"",
				[]byte(`{}`),
				0,
				templateInstanceDeliveryRunID,
				events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, artifactActionResultEntityID), target),
				eventtest.ConcreteTemplateRoutingSource(target.FlowID, target.FlowInstance, target.EntityID),
				time.Now().UTC(),
			)
			route := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(identitytest.FlowNode(t, "repo-scaffold", "repo-scaffold-node")), Target: events.MustExistingEntityTarget(target)}
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, event, []events.DeliveryRoute{route},
				runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
			)

			continuations := startNodeDeliveryContinuation(t, ctx, bus, deliveryOwner, workOwner, eventID, route)
			waitForRecoveredNodeDelivery(t, ctx, selected, eventID, route, 1)
			if got := deliveryOwner.renewals.Load(); got != 0 {
				t.Fatalf("standalone claim renewals = %d, want claim/settlement-owned renewal", got)
			}
			continuations.Signal()
			assertRecoveredNodeDelivery(t, ctx, selected, eventID, route, 1)
		})
	}
}

// A step that stays open does not end the server. An unclaimed one is taken
// again shortly, a claimed one when its claim expires.
func TestOpenNodeStepIsTakenAgainWhileServing(t *testing.T) {
	for _, backend := range []struct {
		name  string
		setup func(*testing.T, semanticview.Source) (context.Context, nodeDeliveryRecoveryStore)
	}{
		{
			name: "postgres",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartPostgresRuntimeStore(t)
				ctx := seedRuntimeTestRunForSource(t, selected, source)
				return ctx, selected
			},
		},
		{
			name: "sqlite",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartSQLiteRuntimeStore(t)
				fact := runtimeTestSourceArtifactFact(t, source)
				ctx := runtimecorrelation.WithRunID(runtimecorrelation.WithSourceArtifactFact(context.Background(), fact), templateInstanceDeliveryRunID)
				ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, fact.BundleHash()))
				bundle, _ := semanticview.Bundle(source)
				ctx = originalRuntimeFixtureContext(t, ctx, selected)
				storetest.RequireRun(t, ctx, selected, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: templateInstanceDeliveryRunID, Artifact: bundle.SourceArtifact})
				return ctx, selected
			},
		},
	} {
		for _, fault := range []string{"claim-failed", "not-settled"} {
			t.Run(backend.name+"/"+fault, func(t *testing.T) {
				bundle := loadRuntimeBundleRoot(t, canonicalrouting.CopyArtifactActionResultDelivery(t, "template", false))
				source := semanticview.Wrap(bundle)
				ctx, selected := backend.setup(t, source)
				var pc *runtimepipeline.PipelineCoordinator
				bus, err := newScopedTestEventBus(t, selected, runtimebus.EventBusOptions{
					ContractBundle: source, SourceArtifactFact: runtimeTestSourceArtifactFact(t, source),
					InterceptorProvider: func() []runtimebus.EventInterceptor {
						if pc == nil {
							return nil
						}
						return []runtimebus.EventInterceptor{pc}
					},
				})
				if err != nil {
					t.Fatalf("NewEventBusWithOptions: %v", err)
				}
				workflowPersistence := runtimepipeline.NewWorkflowPersistence(selected)
				if backend.name == "sqlite" {
					workflowPersistence = runtimepipeline.NewWorkflowPersistence(selected)
				}
				deliveryOwner := &renewalTrackingDeliveryStore{Store: selected}
				deliveryOwner.firstClaim = func(claim func() (runtimedelivery.ClaimResult, error)) (runtimedelivery.ClaimResult, error) {
					if fault == "claim-failed" {
						return runtimedelivery.ClaimResult{}, errors.New("claim transaction aborted")
					}
					result, err := claim()
					if err != nil {
						return result, err
					}
					// The claim is committed, but its heartbeat cannot start.
					result.Renewal = runtimedelivery.ClaimCommit{}
					return result, storetest.ExpireExactDeliveryClaimFault(ctx, selected, result.Claimed.Claim)
				}
				workOwner := runtimeTestEventBusWorkOwner(t, bus)
				pc = newExternalRuntimeTestPipelineCoordinator(t, bus, selected, runtimepipeline.PipelineCoordinatorOptions{
					WorkOwner:           workOwner,
					Module:              newRuntimeTestWorkflowModule(t, source),
					Persistence:         workflowPersistence,
					RunLifecycle:        selected,
					PipelineObligations: selected.PipelineObligations(),
					DeliveryStore:       deliveryOwner,
					DeliveryRuntime:     bus,
				})

				instance := artifactActionResultWorkflowInstance(source)
				instance.Mode, instance.InstanceKey, instance.WorkflowVersion = runtimecontracts.FlowModeTemplate, "inst-1", source.WorkflowVersion()
				seedRuntimeTestKeylessSource(t, ctx, selected, pc, semanticview.RootExecutionFlowID(source))
				seedRuntimeTestPreparedInstance(t, ctx, selected, pc, instance)

				eventID := "99999999-9999-4999-8999-999999999981"
				target := events.RouteIdentity{FlowID: "repo-scaffold", FlowInstance: "repo-scaffold/inst-1", EntityID: artifactActionResultEntityID}
				event := eventtest.ExistingRunRootIngressWithRoutingSource(
					eventID,
					"repo-scaffold/inst-1/repo_scaffold.repo_commit_succeeded",
					"test",
					"",
					[]byte(`{}`),
					0,
					templateInstanceDeliveryRunID,
					events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, artifactActionResultEntityID), target),
					eventtest.ConcreteTemplateRoutingSource(target.FlowID, target.FlowInstance, target.EntityID),
					time.Now().UTC(),
				)
				route := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(identitytest.FlowNode(t, "repo-scaffold", "repo-scaffold-node")), Target: events.MustExistingEntityTarget(target)}
				storetest.CommitSemanticEventWithInitialFacts(
					t, ctx, selected, event, []events.DeliveryRoute{route},
					runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
				)

				startNodeDeliveryContinuation(t, ctx, &lookFirstBus{EventBus: bus}, deliveryOwner, workOwner, eventID, route)
				proof, err := selected.ProveHandoff(ctx, eventID, route)
				if err != nil {
					t.Fatal(err)
				}
				for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
					snapshot, err := selected.Snapshot(ctx, proof.DeliveryID())
					if err != nil {
						t.Fatal(err)
					}
					if snapshot.Status == runtimedelivery.StatusDelivered && snapshot.RetryCount == 0 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("open step was not taken again: %#v", snapshot)
					}
				}
				attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, selected, proof.DeliveryID())
				if err != nil {
					t.Fatal(err)
				}
				var outcomes []string
				for _, attempt := range attempts {
					outcomes = append(outcomes, attempt.Outcome)
				}
				want := map[string][]string{"claim-failed": {"delivered"}, "not-settled": {"lease_expired", "delivered"}}[fault]
				if !slices.Equal(outcomes, want) {
					t.Fatalf("attempts = %v, want %v", outcomes, want)
				}
			})
		}
	}
}

func TestPipelineCoordinatorRecoveryContinuesAfterCommittedDeadLetterParity(t *testing.T) {
	for _, backend := range []struct {
		name  string
		setup func(*testing.T, semanticview.Source) (context.Context, nodeDeliveryRecoveryStore)
	}{
		{
			name: "postgres",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartPostgresRuntimeStore(t)
				ctx := seedRuntimeTestRunForSource(t, selected, source)
				return ctx, selected
			},
		},
		{
			name: "sqlite",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartSQLiteRuntimeStore(t)
				fact := runtimeTestSourceArtifactFact(t, source)
				ctx := runtimecorrelation.WithRunID(runtimecorrelation.WithSourceArtifactFact(context.Background(), fact), templateInstanceDeliveryRunID)
				ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, fact.BundleHash()))
				bundle, _ := semanticview.Bundle(source)
				ctx = originalRuntimeFixtureContext(t, ctx, selected)
				storetest.RequireRun(t, ctx, selected, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: templateInstanceDeliveryRunID, Artifact: bundle.SourceArtifact})
				return ctx, selected
			},
		},
	} {
		t.Run(backend.name, func(t *testing.T) {
			root := canonicalrouting.CopyArtifactActionResultDelivery(t, "template", false)
			path := filepath.Join(root, "repo-scaffold", "nodes.yaml")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			const callback = "  repo_scaffold.repo_commit_succeeded: {}\n"
			if strings.Count(string(raw), callback) != 1 {
				t.Fatal("recovery poison fixture lost its exact callback")
			}
			if err := os.WriteFile(path, []byte(strings.Replace(string(raw), callback, "  repo_scaffold.repo_commit_succeeded: {advances_to: done}\n", 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			bundle := loadRuntimeBundleRoot(t, root)
			source := semanticview.Wrap(bundle)
			ctx, selected := backend.setup(t, source)
			var pc *runtimepipeline.PipelineCoordinator
			bus, err := newScopedTestEventBus(t, selected, runtimebus.EventBusOptions{
				ContractBundle: source, SourceArtifactFact: runtimeTestSourceArtifactFact(t, source),
				InterceptorProvider: func() []runtimebus.EventInterceptor {
					if pc == nil {
						return nil
					}
					return []runtimebus.EventInterceptor{pc}
				},
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			workflowPersistence := runtimepipeline.NewWorkflowPersistence(selected)
			if backend.name == "sqlite" {
				workflowPersistence = runtimepipeline.NewWorkflowPersistence(selected)
			}
			workOwner := runtimeTestEventBusWorkOwner(t, bus)
			pc = newExternalRuntimeTestPipelineCoordinator(t, bus, selected, runtimepipeline.PipelineCoordinatorOptions{
				WorkOwner:           workOwner,
				Module:              newRuntimeTestWorkflowModule(t, source),
				Persistence:         workflowPersistence,
				RunLifecycle:        selected,
				PipelineObligations: selected.PipelineObligations(),
				DeliveryStore:       selected,
				DeliveryRuntime:     bus,
			})

			healthyInstance := artifactActionResultWorkflowInstance(source)
			healthyInstance.Mode, healthyInstance.InstanceKey, healthyInstance.WorkflowVersion = runtimecontracts.FlowModeTemplate, "inst-1", source.WorkflowVersion()
			seedRuntimeTestKeylessSource(t, ctx, selected, pc, semanticview.RootExecutionFlowID(source))
			seedRuntimeTestPreparedInstance(t, ctx, selected, pc, healthyInstance)

			poisonEntityID := eventtest.UUID("node-recovery-poison-entity")
			poisonTarget := events.RouteIdentity{FlowID: "repo-scaffold", FlowInstance: "repo-scaffold/poison", EntityID: poisonEntityID}
			poisonInstance := artifactActionResultWorkflowInstance(source)
			poisonInstance.InstanceID = "poison"
			poisonInstance.Mode, poisonInstance.InstanceKey, poisonInstance.WorkflowVersion = runtimecontracts.FlowModeTemplate, "poison", source.WorkflowVersion()
			poisonInstance.StorageRef = poisonTarget.FlowInstance
			poisonInstance.EntityID = poisonEntityID
			poisonInstance.Fields = map[string]any{}
			seedRuntimeTestPreparedInstance(t, ctx, selected, pc, poisonInstance)
			for _, invalid := range []struct {
				name, run, entity, want string
			}{
				{"bad_run", "not-a-run", poisonEntityID, "selected-fork storage evidence requires an exact canonical identity"},
				{"bad_entity", templateInstanceDeliveryRunID, "not-an-entity", "selected-fork storage evidence requires an exact canonical identity"},
				{"foreign_run", eventtest.UUID("foreign-poison-run"), poisonEntityID, "node recovery poison fault requires its exact run context"},
				{"absent_entity", templateInstanceDeliveryRunID, eventtest.UUID("absent-poison-entity"), "node recovery poison fault requires one selected entity: found=0"},
			} {
				t.Run(invalid.name, func(t *testing.T) {
					cleanup, err := storetest.InstallNodeRecoveryPoisonMutation(ctx, selected, invalid.run, invalid.entity)
					if cleanup != nil || err == nil || err.Error() != invalid.want {
						t.Fatalf("invalid poison scope: cleanup=%v err=%v want=%s", cleanup != nil, err, invalid.want)
					}
				})
			}
			cleanupFault, err := storetest.InstallNodeRecoveryPoisonMutation(ctx, selected, templateInstanceDeliveryRunID, poisonEntityID)
			if err != nil {
				t.Fatalf("install exact poison fault: %v", err)
			}
			if err := cleanupFault.Remove(ctx); err != nil {
				t.Fatalf("remove exact poison fault: %v", err)
			}
			removeFault, err := storetest.InstallNodeRecoveryPoisonMutation(ctx, selected, templateInstanceDeliveryRunID, poisonEntityID)
			if err != nil {
				t.Fatalf("reinstall exact poison fault after cleanup: %v", err)
			}
			if err := cleanupFault.Remove(ctx); err != nil {
				t.Fatalf("repeat old cleanup must not remove successor fault: %v", err)
			}
			t.Cleanup(func() {
				if err := removeFault.Remove(context.WithoutCancel(ctx)); err != nil {
					t.Errorf("remove selected poison fault: %v", err)
				}
			})
			poison := eventtest.ExistingRunRootIngressWithRoutingSource(
				eventtest.UUID("node-recovery-poison-event"),
				"repo-scaffold/poison/repo_scaffold.repo_commit_succeeded",
				"test", "", []byte(`{}`), 0, templateInstanceDeliveryRunID,
				events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, poisonEntityID), poisonTarget),
				eventtest.ConcreteTemplateRoutingSource(poisonTarget.FlowID, poisonTarget.FlowInstance, poisonTarget.EntityID),
				time.Now().UTC().Add(-time.Minute),
			)
			poisonRoute := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(identitytest.FlowNode(t, "repo-scaffold", "repo-scaffold-node")), Target: events.MustExistingEntityTarget(poisonTarget)}
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, poison, []events.DeliveryRoute{poisonRoute},
				runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
			)

			healthyTarget := events.RouteIdentity{FlowID: "repo-scaffold", FlowInstance: "repo-scaffold/inst-1", EntityID: artifactActionResultEntityID}
			healthy := eventtest.ExistingRunRootIngressWithRoutingSource(
				eventtest.UUID("node-recovery-healthy-event"),
				"repo-scaffold/inst-1/repo_scaffold.repo_commit_succeeded",
				"test", "", []byte(`{}`), 0, templateInstanceDeliveryRunID,
				events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, artifactActionResultEntityID), healthyTarget),
				eventtest.ConcreteTemplateRoutingSource(healthyTarget.FlowID, healthyTarget.FlowInstance, healthyTarget.EntityID),
				time.Now().UTC(),
			)
			healthyRoute := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(identitytest.FlowNode(t, "repo-scaffold", "repo-scaffold-node")), Target: events.MustExistingEntityTarget(healthyTarget)}
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, healthy, []events.DeliveryRoute{healthyRoute},
				runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
			)

			startNodeDeliveryContinuation(t, ctx, bus, selected, workOwner, poison.ID(), poisonRoute)
			poisonDeliveryID, err := runtimedelivery.DeliveryID(poison.ID(), poisonRoute)
			if err != nil {
				t.Fatalf("derive poison delivery identity: %v", err)
			}
			poisonSnapshot := waitForNodeDeliveryStatus(t, ctx, selected, poisonDeliveryID, runtimedelivery.StatusDeadLetter)
			if poisonSnapshot.Status != runtimedelivery.StatusDeadLetter || poisonSnapshot.ReasonCode != "handler_terminal_failure" {
				t.Fatalf("poison delivery = status:%s reason:%s, want committed terminal-handler dead letter", poisonSnapshot.Status, poisonSnapshot.ReasonCode)
			}
			waitForRecoveredNodeDelivery(t, ctx, selected, healthy.ID(), healthyRoute, 1)
		})
	}
}

func TestPipelineCoordinatorStandingRecoveryClaimsNewlyEligibleNodeDeliveries(t *testing.T) {
	for _, backend := range []struct {
		name  string
		setup func(*testing.T, semanticview.Source) (context.Context, nodeDeliveryRecoveryStore)
	}{
		{
			name: "postgres",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartPostgresRuntimeStore(t)
				ctx := seedRuntimeTestRunForSource(t, selected, source)
				return ctx, selected
			},
		},
		{
			name: "sqlite",
			setup: func(t *testing.T, source semanticview.Source) (context.Context, nodeDeliveryRecoveryStore) {
				selected := storetest.StartSQLiteRuntimeStore(t)
				fact := runtimeTestSourceArtifactFact(t, source)
				ctx := runtimecorrelation.WithRunID(runtimecorrelation.WithSourceArtifactFact(context.Background(), fact), templateInstanceDeliveryRunID)
				ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, fact.BundleHash()))
				bundle, _ := semanticview.Bundle(source)
				ctx = originalRuntimeFixtureContext(t, ctx, selected)
				storetest.RequireRun(t, ctx, selected, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: templateInstanceDeliveryRunID, Artifact: bundle.SourceArtifact})
				return ctx, selected
			},
		},
	} {
		t.Run(backend.name, func(t *testing.T) {
			bundle := loadRuntimeBundleRoot(t, canonicalrouting.CopyArtifactActionResultDelivery(t, "template", false))
			source := semanticview.Wrap(bundle)
			ctx, selected := backend.setup(t, source)
			var pc *runtimepipeline.PipelineCoordinator
			bus, err := newScopedTestEventBus(t, selected, runtimebus.EventBusOptions{
				ContractBundle: source, SourceArtifactFact: runtimeTestSourceArtifactFact(t, source),
				InterceptorProvider: func() []runtimebus.EventInterceptor {
					if pc == nil {
						return nil
					}
					return []runtimebus.EventInterceptor{pc}
				},
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			workflowPersistence := runtimepipeline.NewWorkflowPersistence(selected)
			if backend.name == "sqlite" {
				workflowPersistence = runtimepipeline.NewWorkflowPersistence(selected)
			}
			handlerStarted := make(chan struct{}, 4)
			deliveryOwner := &renewalTrackingDeliveryStore{Store: selected}
			workOwner := runtimeTestEventBusWorkOwner(t, bus)
			pc = newExternalRuntimeTestPipelineCoordinator(t, bus, selected, runtimepipeline.PipelineCoordinatorOptions{
				WorkOwner:           workOwner,
				Module:              newRuntimeTestWorkflowModule(t, source),
				Persistence:         workflowPersistence,
				RunLifecycle:        selected,
				PipelineObligations: selected.PipelineObligations(),
				DeliveryStore:       deliveryOwner,
				DeliveryRuntime:     bus,
				TestWorkflowNodeHandlerStartHook: func(context.Context, string, events.Event) error {
					select {
					case handlerStarted <- struct{}{}:
					default:
					}
					return nil
				},
			})

			instance := artifactActionResultWorkflowInstance(source)
			instance.Mode, instance.InstanceKey, instance.WorkflowVersion = runtimecontracts.FlowModeTemplate, "inst-1", source.WorkflowVersion()
			seedRuntimeTestKeylessSource(t, ctx, selected, pc, semanticview.RootExecutionFlowID(source))
			seedRuntimeTestPreparedInstance(t, ctx, selected, pc, instance)

			eventID := "99999999-9999-4999-8999-999999999982"
			target := events.RouteIdentity{FlowID: "repo-scaffold", FlowInstance: "repo-scaffold/inst-1", EntityID: artifactActionResultEntityID}
			event := eventtest.ExistingRunRootIngressWithRoutingSource(
				eventID,
				"repo-scaffold/inst-1/repo_scaffold.repo_commit_succeeded",
				"test",
				"",
				[]byte(`{}`),
				0,
				templateInstanceDeliveryRunID,
				events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, artifactActionResultEntityID), target),
				eventtest.ConcreteTemplateRoutingSource(target.FlowID, target.FlowInstance, target.EntityID),
				time.Now().UTC(),
			)
			route := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(identitytest.FlowNode(t, "repo-scaffold", "repo-scaffold-node")), Target: events.MustExistingEntityTarget(target)}
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, event, []events.DeliveryRoute{route},
				runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
			)
			claimed, err := storetest.ClaimDelivery(ctx, selected, event, route)
			if err != nil {
				t.Fatalf("claim node delivery before retry: %v", err)
			}
			failure := runtimefailures.FromError(errors.New("retry later"), "node-recovery-test", "schedule_retry")
			retrying, err := selected.SettleFailure(ctx, claimed.Claim, runtimedelivery.Settlement{
				Disposition: runtimedelivery.FailureRetry,
				Failure:     &failure.Failure,
				RetryBase:   time.Millisecond, RuleSelection: runtimedelivery.NotApplicableHandlerRuleObservation(),
			})
			if err != nil || retrying.Status != runtimedelivery.StatusFailed {
				t.Fatalf("schedule node retry = %#v, err=%v", retrying, err)
			}

			expiringEventID := "99999999-9999-4999-8999-999999999983"
			expiringEvent := eventtest.ExistingRunRootIngressWithRoutingSource(
				expiringEventID,
				"repo-scaffold/inst-1/repo_scaffold.repo_commit_succeeded",
				"test",
				"",
				[]byte(`{}`),
				0,
				templateInstanceDeliveryRunID,
				events.EnvelopeForTargetRoute(events.EnvelopeForEntityID(events.EventEnvelope{}, artifactActionResultEntityID), target),
				eventtest.ConcreteTemplateRoutingSource(target.FlowID, target.FlowInstance, target.EntityID),
				time.Now().UTC(),
			)
			storetest.CommitSemanticEventWithInitialFacts(
				t, ctx, selected, expiringEvent, []events.DeliveryRoute{route},
				runtimepipelineobligation.ScopeSubscribed, storetest.AcknowledgedPipelineDisposition(),
			)
			expiringClaim, err := storetest.ClaimDelivery(ctx, selected, expiringEvent, route)
			if err != nil {
				t.Fatalf("claim node delivery before lease expiry: %v", err)
			}
			// The retry may be taken as soon as the coordinator runs.
			continuations := startNodeDeliveryContinuation(t, ctx, bus, deliveryOwner, workOwner, eventID, route)
			if err := storetest.ExpireExactDeliveryClaimFault(ctx, selected, expiringClaim.Claim); err != nil {
				t.Fatalf("expire exact node delivery claim: %v", err)
			}
			continuations.Signal()
			for recovered := 0; recovered < 2; recovered++ {
				select {
				case <-handlerStarted:
				case <-time.After(2 * time.Second):
					t.Fatalf("standing recovery started %d handlers, want retry-eligible and expired-claim handlers", recovered)
				}
			}
			waitForRecoveredNodeDelivery(t, ctx, selected, eventID, route, 2)
			waitForRecoveredNodeDelivery(t, ctx, selected, expiringEventID, route, 1)
			if extra := len(handlerStarted); extra != 0 {
				t.Fatalf("standing recovery started %d more handlers, want exactly one retry each", extra)
			}
			attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, selected, expiringClaim.Snapshot.DeliveryID)
			if err != nil {
				t.Fatalf("load recovered node attempt history: %v", err)
			}
			if len(attempts) != 2 || attempts[0].Version != 1 || attempts[0].Outcome != "lease_expired" || attempts[1].Version != 2 || attempts[1].Outcome != "delivered" {
				t.Fatalf("recovered node attempts = %#v, want lease_expired then delivered", attempts)
			}
			if got := deliveryOwner.renewals.Load(); got != 0 {
				t.Fatalf("standalone recovery claim renewals = %d, want claim/settlement-owned renewal", got)
			}
		})
	}
}

func expireNodeDeliveryClaim(t *testing.T, ctx context.Context, db *sql.DB, postgres bool, deliveryID string) {
	t.Helper()
	transaction, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin node claim expiry: %v", err)
	}
	defer func() { _ = transaction.Rollback() }()
	startedAt := time.Now().Add(-2 * time.Hour).UTC()
	expiresAt := time.Now().Add(-time.Hour).UTC()
	deliveryQuery := `UPDATE event_deliveries SET created_at = $1, started_at = $1, updated_at = $2 WHERE delivery_id = $3::uuid AND status = 'in_progress'`
	attemptQuery := `UPDATE event_delivery_attempts SET started_at = $1, lease_expires_at = $2 WHERE delivery_id = $3::uuid AND open_marker = TRUE`
	if !postgres {
		deliveryQuery = `UPDATE event_deliveries SET created_at = ?, started_at = ?, updated_at = ? WHERE delivery_id = ? AND status = 'in_progress'`
		attemptQuery = `UPDATE event_delivery_attempts SET started_at = ?, lease_expires_at = ? WHERE delivery_id = ? AND open_marker = TRUE`
	}
	deliveryArgs := []any{startedAt, expiresAt, deliveryID}
	if !postgres {
		deliveryArgs = []any{startedAt, startedAt, expiresAt, deliveryID}
	}
	if result, execErr := transaction.ExecContext(ctx, deliveryQuery, deliveryArgs...); execErr != nil {
		t.Fatalf("expire node delivery claim: %v", execErr)
	} else if rows, rowsErr := result.RowsAffected(); rowsErr != nil || rows != 1 {
		t.Fatalf("expire node delivery claim affected %d rows, err=%v", rows, rowsErr)
	}
	if result, execErr := transaction.ExecContext(ctx, attemptQuery, startedAt, expiresAt, deliveryID); execErr != nil {
		t.Fatalf("expire node delivery attempt: %v", execErr)
	} else if rows, rowsErr := result.RowsAffected(); rowsErr != nil || rows != 1 {
		t.Fatalf("expire node delivery attempt affected %d rows, err=%v", rows, rowsErr)
	}
	if err := transaction.Commit(); err != nil {
		t.Fatalf("commit node claim expiry: %v", err)
	}
}

func waitForRecoveredNodeDelivery(t *testing.T, ctx context.Context, selected runtimedelivery.Store, eventID string, route events.DeliveryRoute, wantOutcomes int) {
	t.Helper()
	proof, err := selected.ProveHandoff(ctx, eventID, route)
	if err != nil {
		t.Fatalf("ProveHandoff: %v", err)
	}
	waitForNodeDeliveryStatus(t, ctx, selected, proof.DeliveryID(), runtimedelivery.StatusDelivered)
	assertRecoveredNodeDelivery(t, ctx, selected, eventID, route, wantOutcomes)
}

func waitForNodeDeliveryStatus(t *testing.T, ctx context.Context, selected runtimedelivery.Store, deliveryID string, want runtimedelivery.Status) runtimedelivery.Snapshot {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot, err := selected.Snapshot(ctx, deliveryID)
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if snapshot.Status == want {
			return snapshot
		}
		if time.Now().After(deadline) {
			outcomes, outcomesErr := selected.Outcomes(ctx, deliveryID)
			t.Fatalf("delivery snapshot = %#v outcomes=%#v outcomes_err=%v, want %s", snapshot, outcomes, outcomesErr, want)
		}
		<-ticker.C
	}
}

func assertRecoveredNodeDelivery(t *testing.T, ctx context.Context, selected runtimedelivery.Store, eventID string, route events.DeliveryRoute, wantOutcomes int) {
	t.Helper()
	proof, err := selected.ProveHandoff(ctx, eventID, route)
	if err != nil {
		t.Fatalf("ProveHandoff: %v", err)
	}
	snapshot, err := selected.Snapshot(ctx, proof.DeliveryID())
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if snapshot.Status != runtimedelivery.StatusDelivered {
		t.Fatalf("recovered delivery = %#v failure=%+v, want delivered", snapshot, snapshot.Failure)
	}
	outcomes, err := selected.Outcomes(ctx, snapshot.DeliveryID)
	if err != nil {
		t.Fatalf("Outcomes: %v", err)
	}
	if len(outcomes) != wantOutcomes {
		t.Fatalf("recovered delivery outcomes = %d, want %d: %#v", len(outcomes), wantOutcomes, outcomes)
	}
}
