package runtimepersistence

import (
	"context"
	"testing"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/packadmission"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
)

type c4OrdinaryTimerRestore struct {
	pipeline.WorkflowPersistenceOwner
	selected any
	restored chan c4TimerRestoreReadback
}

type c4TimerRestoreReadback struct {
	runID       string
	execution   SelectedExecutionStorage
	activations []pipeline.WorkflowTimerActivation
	err         error
}

func (p c4OrdinaryTimerRestore) ListWorkflowTimerActivations(ctx context.Context, runID, instancePath string, activeOnly bool) ([]pipeline.WorkflowTimerActivation, error) {
	activations, err := p.WorkflowPersistenceOwner.ListWorkflowTimerActivations(ctx, runID, instancePath, activeOnly)
	if runID != "" && instancePath == "" && activeOnly && len(activations) != 0 {
		execution, readErr := ReadSelectedExecutionStorageForTest(ctx, p.selected, runID)
		select {
		case p.restored <- c4TimerRestoreReadback{runID, execution, activations, readErr}:
		default:
		}
	}
	return activations, err
}

// The C4 timer family has no agents or providers. Its post-materialization
// assertions still require a real admitted ordinary runtime and live handoff.
func c4LiveTimerRuntime(t *testing.T, ctx context.Context, selected any, loaded runforkexecution.LoadedSelectedContractSource, capability startupownership.ProcessCapability, restored chan c4TimerRestoreReadback) (*runtimepkg.Runtime, *runtimepkg.RuntimeContextManager, context.Context) {
	t.Helper()
	value, _ := storeTestWorkFixtures.Load(t)
	work := value.(*storeTestWorkFixture)
	var deps runtimepkg.RuntimeDeps
	switch store := selected.(type) {
	case *PostgresStore:
		workflow := pipeline.NewWorkflowPersistence(c4OrdinaryTimerRestore{store, selected, restored})
		deps = runtimepkg.RuntimeDeps{
			EventStore: store, WorkflowPersistence: workflow, RunBundleAvailability: store,
			EventBusDurable: bus.DurableDependencies{
				Instances: workflow, ConstructionPublications: workflow, EmitFeedback: store,
				ReplyContext: store, RunLifecycle: store, DeliveryLifecycle: store, ActiveAgents: store,
				PreparedEvents: store, TargetFailureRecorder: store,
			},
			EventPayloadAdmissionBinder: store, AuthorActivityRegistrars: []runtimepkg.AuthorActivityCatalogRegistrar{store},
			RunControlStore: store, RunLifecycleCandidates: store, RuntimeLogStore: store, ManagerStore: store,
			ManagerPersistenceRoles: manager.PersistenceRoles{
				LifecycleCensus: store, LifecycleState: store, LifecycleOutcome: store, LifecycleEffects: store, LifecycleDiagnostics: store, EffectsRecovery: store,
				DeliveryQuiescence: store, EventExistence: store, DirectiveOperations: store, DirectiveTargets: store,
			},
			SessionRegistry: store, LiveSessionAcquirer: store, SessionResetter: store, ConversationStore: store,
			EffectsStore: store, CompletionStore: store, CompletionHeartbeatStore: store,
			ManagedCapabilitiesStore: store, DeliveryStore: store, PipelineObligations: store.PipelineObligations(),
			GenericScheduleStore: store, TimerObligationReader: store, DecisionCards: store, ProposedEffects: store,
			DecisionCardHumanTasks: store, DecisionCardDraftExpiry: store, HumanTaskExpiry: store, BudgetSpendStore: store,
		}
	case *SQLiteRuntimeStore:
		workflow := pipeline.NewWorkflowPersistence(c4OrdinaryTimerRestore{store, selected, restored})
		deps = runtimepkg.RuntimeDeps{
			EventStore: store, WorkflowPersistence: workflow, RunBundleAvailability: store,
			EventBusDurable: bus.DurableDependencies{
				Instances: workflow, ConstructionPublications: workflow, EmitFeedback: store,
				ReplyContext: store, RunLifecycle: store, DeliveryLifecycle: store, ActiveAgents: store,
				PreparedEvents: store, TargetFailureRecorder: store,
			},
			EventPayloadAdmissionBinder: store, AuthorActivityRegistrars: []runtimepkg.AuthorActivityCatalogRegistrar{store},
			RunControlStore: store, RunLifecycleCandidates: store, RuntimeLogStore: store, ManagerStore: store,
			ManagerPersistenceRoles: manager.PersistenceRoles{
				LifecycleCensus: store, LifecycleState: store, LifecycleOutcome: store, LifecycleEffects: store, LifecycleDiagnostics: store, EffectsRecovery: store,
				DeliveryQuiescence: store, EventExistence: store, DirectiveOperations: store, DirectiveTargets: store,
			},
			SessionRegistry: store, LiveSessionAcquirer: store, SessionResetter: store, ConversationStore: store,
			EffectsStore: store, CompletionStore: store, CompletionHeartbeatStore: store,
			ManagedCapabilitiesStore: store, DeliveryStore: store, PipelineObligations: store.PipelineObligations(),
			GenericScheduleStore: store, TimerObligationReader: store, DecisionCards: store, ProposedEffects: store,
			DecisionCardHumanTasks: store, DecisionCardDraftExpiry: store, HumanTaskExpiry: store, BudgetSpendStore: store,
		}
	default:
		t.Fatalf("C4 timer runtime requires its native store, got %T", selected)
	}
	plan, found, err := capability.CurrentSourceSet(ctx)
	if err != nil || !found || len(plan.Sources) != 1 || plan.Sources[0].BundleHash != loaded.SourceArtifactFact.BundleHash() || len(plan.Agents) != 0 {
		t.Fatalf("C4 timer runtime lost its exact agent-free source set: %+v found=%t err=%v", plan, found, err)
	}
	coordinates, err := capability.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	// The construction generation has retired; retain its process for this runtime.
	ctx, err = startupownership.WithProcessMutationAuthority(worklifetime.WithProcess(context.Background(), work.process), capability)
	if err != nil {
		t.Fatal(err)
	}
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(coordinates.RuntimeInstanceID, loaded.SourceArtifactFact.BundleHash()))
	deps.Config = &config.Config{Runtime: config.RuntimeConfig{RecoveryOnStartup: true}, LLM: config.LLMConfig{Backend: "anthropic"}}
	deps.Options = runtimepkg.RuntimeOptions{ExecutionPosture: executionposture.Live, RuntimeInstanceID: coordinates.RuntimeInstanceID,
		SourceArtifactFact: loaded.SourceArtifactFact, ProcessWorkOwner: work.process, WorkflowModule: loaded.Module}
	rt, err := runtimepkg.NewRuntime(ctx, deps)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	grant, err := capability.IssueGenerationGrant(ctx, startupownership.GrantRequest{
		BundleHash: loaded.SourceArtifactFact.BundleHash(), RuntimeInstanceID: coordinates.RuntimeInstanceID,
		RuntimeGeneration: 2, SourceSetRevision: plan.Revision,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.InstallStartupGrant(grant); err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(ctx); err != nil {
		t.Fatal(err)
	}
	definition := runtimepkg.BundleContext{
		SourceArtifactFact: loaded.SourceArtifactFact, RootAdmission: loaded.RootedSource.Admission(), Source: loaded.Source, Runtime: rt, WorkOwner: rt.WorkOccurrence(),
	}
	if bundle, found := semanticview.Bundle(loaded.Source); found && bundle.PackInventory != nil {
		definition.PackInventoryDigest = bundle.PackInventory.Digest()
		providers, err := packadmission.AdmitProviderSource(loaded.RootedSource, bundle.Platform)
		if err != nil {
			t.Fatal(err)
		}
		scope, err := providers.Scope(semanticview.RootExecutionFlowID(loaded.Source))
		if err != nil {
			t.Fatal(err)
		}
		catalog, err := scope.TriggerCatalog()
		if err != nil {
			t.Fatal(err)
		}
		definition.ProviderTriggerCatalog = catalog
		definition.ProviderTriggerGeneration = catalog.Generation()
		definition.InstalledTriggerSubjects, err = catalog.InstalledCapabilitySubjects()
		if err != nil {
			t.Fatal(err)
		}
	}
	contexts, err := runtimepkg.NewRuntimeContextManager(selected.(runforkexecution.SelectedContractForkLifecycle), definition)
	if err != nil {
		t.Fatal(err)
	}
	// Installing a context is not a stand-in for admission: take and release a
	// real registered use before it is supplied to the selected handoff owner.
	use, lookup, err := contexts.AcquireBundleHash(ctx, loaded.SourceArtifactFact.BundleHash())
	if err != nil || !lookup.Loaded() || use == nil {
		t.Fatalf("acquire exact ordinary C4 timer runtime: loaded=%t err=%v", lookup.Loaded(), err)
	}
	if err := use.Done(); err != nil {
		t.Fatal(err)
	}
	return rt, contexts, ctx
}
