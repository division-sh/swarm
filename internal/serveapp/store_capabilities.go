package serveapp

import (
	"context"
	"fmt"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimedestructivereset "github.com/division-sh/swarm/internal/runtime/destructivereset"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	runtimemanagedcredentials "github.com/division-sh/swarm/internal/runtime/managedcredentials"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	runtimerunforkexecution "github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimestartupownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	runtimetools "github.com/division-sh/swarm/internal/runtime/tools"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
)

type selectedAPICapabilities struct {
	Database                  apiv1.Pinger
	Runs                      apiv1.RunReadStore
	FanOutRuntime             func(context.Context, fanoutobligation.ListPage) (fanoutobligation.ListPage, error)
	Entities                  apiv1.EntityReadStore
	Agents                    apiv1.AgentReadStore
	Conversations             apiv1.ConversationReadStore
	Observability             apiv1.ObservabilityReadStore
	RunBundleContext          apiv1.RunBundleContextStore
	TestSetup                 apiv1.TestSetupStore
	Data                      apiv1.DurableDataStore
	ConversationForks         apiv1.ConversationForkReadStore
	ConversationForkLifecycle apiv1.ConversationForkLifecycleStore
	RunForkAvailability       apiv1.RunForkAvailabilityStore
	RunForkOperations         apiv1.RunForkOperationReader
	RunFork                   apiv1.RunForkExecutor
	SelectedForkControls      apiv1.SelectedForkControlAdmission
	SelectedForkDecisions     apiv1.SelectedForkDecisionControlOwner
	SelectedForkRetirement    selectedForkContextRetirement
	SelectedForkProcess       selectedForkProcessOwner
	SelectedForkRecovery      runtimerunforkexecution.SelectedForkRecoveryEnvironment
	RuntimeContexts           *runtime.RuntimeContextManager
	PrepareRunRuntime         func(context.Context, string) error
	ContinueRunRuntime        func(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error)
	ResetCoordinator          apiv1.DestructiveResetCoordinator
}

type selectedAPICapabilityRequest struct {
	RepoRoot              string
	LoadedBundle          serveRuntimeBundle
	RuntimeContextManager *runtime.RuntimeContextManager
	RuntimeSupervisor     *processLifecycleSupervisor
	Source                semanticview.Source
	Config                *config.Config
	Workspaces            cliapp.ServeWorkspaceLifecycle
	Credentials           runtimecredentials.Store
	ManagedCredentials    runtimemanagedcredentials.Store
	ProviderCredentials   runtimecredentials.Store
	ExecutionPosture      executionposture.Posture
	ProcessCapability     runtimestartupownership.ProcessCapability
	PlatformPackBases     *packartifact.PlatformPackBaseGenerationOwner
	NoticePresentation    runtimetools.InformationalNoticePresentationSink
	SelectedFork          *storeselected.RunFork
}

var buildSelectedAPICapabilities = constructSelectedAPICapabilities

func constructSelectedAPICapabilities(owner *storeselected.Owner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
	caps := selectedAPICapabilities{
		Database: owner.Pinger(), Runs: owner.Runs(), Entities: owner.Entities(), Agents: owner.Agents(),
		Conversations: owner.Conversations(), Observability: owner.Observability(),
		RunBundleContext: owner.RunBundleContext(), TestSetup: owner.TestSetup(), Data: owner.Data(),
		RuntimeContexts: req.RuntimeContextManager,
	}
	if capability := req.ProcessCapability; capability != nil {
		caps.FanOutRuntime = func(ctx context.Context, page fanoutobligation.ListPage) (fanoutobligation.ListPage, error) {
			return runtimestartupownership.ObserveFanOutRuntimePage(ctx, capability, page)
		}
	}
	if family, available := owner.ConversationFork(); available {
		caps.ConversationForks = family.Reader()
		caps.ConversationForkLifecycle = family.Lifecycle()
	}
	if _, available := owner.DestructiveReset(); available {
		caps.ResetCoordinator = buildSelectedResetCoordinator(owner, req.ProcessCapability, req.RuntimeSupervisor, runtimerunforkexecution.SourceArtifactSelectedContractSourceLoader{
			RepoRoot: req.RepoRoot, Store: owner.SourceArtifactStore(), PlatformPackBases: req.PlatformPackBases,
		})
	}
	family, available := owner.RunFork()
	if req.SelectedFork != nil {
		family, available = *req.SelectedFork, true
	}
	if available {
		artifactStore := owner.SourceArtifactStore()
		if artifactStore == nil {
			return selectedAPICapabilities{}, fmt.Errorf("run.fork requires selected source artifact reader")
		}
		loader := runtimerunforkexecution.SourceArtifactSelectedContractSourceLoader{
			RepoRoot: req.RepoRoot, PlatformPackBases: req.PlatformPackBases, Store: artifactStore,
		}
		deps := owner.RuntimeDeps()
		executor := apiv1.SelectedContractRunForkExecutor{
			ExecuteSelectedContractRunFork: family.Execute,
			SourceLoader:                   loader,
			RuntimeContexts:                req.RuntimeContextManager,
			LiveRuns:                       owner.LiveRuns(),
			AgentRuntime: runtimerunforkexecution.SelectedContractAgentRuntimeOptions{
				Config: req.Config, ExecutionPosture: req.ExecutionPosture,
				EntityStore: deps.ToolEntityStore, HumanTaskStore: deps.HumanTaskStore,
				SessionRegistry: deps.SessionRegistry, ConversationStore: deps.ConversationStore,
				MailboxStore: deps.MailboxStore, Workspace: req.Workspaces,
				NoticePresentation: req.NoticePresentation,
				Credentials:        req.Credentials, ManagedCredentials: req.ManagedCredentials,
				ProviderCredentials: req.ProviderCredentials, ProcessCapability: req.ProcessCapability,
			},
		}
		caps.SelectedForkRecovery = runtimerunforkexecution.SelectedForkRecoveryEnvironment{
			SourceLoader: loader, SourceInspector: loader, AgentRuntime: executor.AgentRuntime,
		}
		if req.RuntimeSupervisor != nil {
			executor.AcquireLiveRuntime = req.RuntimeSupervisor.acquireLiveTargetRuntime
			caps.PrepareRunRuntime = req.RuntimeSupervisor.prepareLiveRunRuntime
			caps.ContinueRunRuntime = req.RuntimeSupervisor.continueRunRuntime
		}
		caps.SelectedForkRecovery.AcquireLiveRuntime = executor.AcquireLiveRuntime
		caps.SelectedForkRecovery.LiveContexts, caps.SelectedForkRecovery.LiveRuns = executor.RuntimeContexts, executor.LiveRuns
		caps.RunForkAvailability = family.Availability()
		caps.RunForkOperations = family.Operations()
		caps.RunFork = executor
		caps.SelectedForkControls = family
		caps.SelectedForkDecisions = family
		caps.SelectedForkRetirement = family
		caps.SelectedForkProcess = family
	}
	return caps, nil
}

func holdDriftedStartupRuns(ctx context.Context, stores *storeselected.Owner, capability runtimestartupownership.ProcessCapability, presenter *serveLifecyclePresenter) (mutationlog.StartupRunHolds, error) {
	drift, err := stores.InspectStartupRunDrift(ctx, capability)
	if err != nil {
		return mutationlog.StartupRunHolds{}, err
	}
	var ids []string
	for _, item := range drift {
		run := item.Run
		if item.Ordinary && run.Status != runtimeruncontrol.StatusPaused {
			state, err := stores.RuntimeDeps().RunControlStore.PauseRunControlOutcome(ctx, runtimeruncontrol.TransitionRequest{RunID: run.RunID})
			if err != nil {
				return mutationlog.StartupRunHolds{}, fmt.Errorf("pause drifted run %s: %w", run.RunID, err)
			}
			if !state.Acknowledged || state.State.RunID != run.RunID || state.State.Status != runtimeruncontrol.StatusPaused || state.State.BundleHash != run.BundleHash {
				return mutationlog.StartupRunHolds{}, fmt.Errorf("pause of drifted run %s lacks exact commit acknowledgement", run.RunID)
			}
		}
		ids = append(ids, run.RunID)
		presenter.reportHeldRun(run.RunID)
	}
	return mutationlog.NewStartupRunHolds(ids), nil
}

func buildSelectedResetCoordinator(owner *storeselected.Owner, capability runtimestartupownership.ProcessCapability, supervisor *processLifecycleSupervisor, loader runtimerunforkexecution.SourceArtifactSelectedContractSourceLoader) *runtimedestructivereset.Coordinator {
	family, available := owner.DestructiveReset()
	if !available {
		return nil
	}
	cleanup := processOwnedDestructiveResetStore{capability: capability}
	if forks, available := owner.RunFork(); available {
		cleanup.prepareHistory = func(ctx context.Context, runIDs []string) ([]runfork.SelectedResetPreparation, error) {
			return forks.PrepareResetHistory(ctx, runIDs, loader)
		}
	}
	return &runtimedestructivereset.Coordinator{
		Operations: capability,
		Planner: runtimedestructivereset.InventoryPlanner{Reader: runtimedestructivereset.CompositeInventoryReader{
			Reader: family.Inventory(), Containers: supervisor,
		}},
		Locks: family.Locks(), Quiescer: runtimedestructivereset.Quiescer{Store: processOwnedResetQuiescence{capability, family.Quiescence()}},
		Cleaner:    runtimedestructivereset.Cleaner{Store: cleanup},
		Containers: runtimedestructivereset.ManagedContainerStopper{Runtime: supervisor}, RuntimeContexts: supervisor,
	}
}

type processOwnedResetQuiescence struct {
	capability runtimestartupownership.ProcessCapability
	store      runtimedestructivereset.QuiescenceStore
}

func (s processOwnedResetQuiescence) ApplyDestructiveResetQuiescence(ctx context.Context, req runtimedestructivereset.QuiescenceRequest) (runtimedestructivereset.QuiescenceResult, error) {
	ctx, err := runtimestartupownership.WithProcessMutationAuthority(ctx, s.capability)
	if err != nil {
		return runtimedestructivereset.QuiescenceResult{}, err
	}
	return s.store.ApplyDestructiveResetQuiescence(ctx, req)
}

type selectedForkProcessOwner interface {
	apiv1.SelectedForkStopOwner
	BindSelectedProcess(context.Context, *worklifetime.Process, runtimestartupownership.ProcessCapability) error
	RecoverSelectedForkContexts(context.Context, effects.RecoveryRequest, runtimerunforkexecution.SelectedForkRecoveryEnvironment) ([]runfork.SelectedForkRecoveryResult, error)
}
