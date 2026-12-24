package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	rootruntime "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebudgetspend "github.com/division-sh/swarm/internal/runtime/budgetspend"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	managedcapabilities "github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/genericschedule"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkreadiness"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type SelectedDeploymentFanOutStore interface {
	BindSelectedFanOutGrant(startupownership.GrantEvidence) (runtimepipeline.FanOutObligationOwner, error)
	ListSelectedDeploymentFeeds(context.Context, startupownership.GrantEvidence) ([]fanoutobligation.Intent, error)
	LoadFeedSource(context.Context, string, string, string, durabledata.DeclarationRef) (durabledata.PinnedSource, error)
}

// SelectedContractForkLifecycle owns planning, materialization, activation,
// binding, and cleanup for one selected-contract fork.
type SelectedContractForkLifecycle interface {
	SelectedDeploymentFanOutStore
	LoadForkOperation(context.Context, string, string, string) (runfork.ForkOperationRecord, bool, error)
	LoadForkOperationByID(context.Context, string) (runfork.ForkOperationRecord, bool, error)
	FailMaterializedSelectedContractExecutionFork(context.Context, string, runfork.ForkOperationFailure) error
	ListSelectedForkRecoveryEntries(context.Context) ([]runfork.SelectedForkRecoveryEntry, error)
	RecoverSelectedFork(context.Context, runcontrol.SelectedForkRecoveryRequest) (runfork.SelectedForkRecoveryResult, error)
	ReconcileSelectedSuccessorDeliveryAuthority(context.Context, string, runtimedelivery.ExecutionAuthority) error
	StopSelectedFork(context.Context, runcontrol.SelectedStopRequest) (runcontrol.State, error)
	RegisterAuthorActivityEventCatalog(runtimeauthoractivity.Scope, []runtimeauthoractivity.EventDescriptor) (*runtimeauthoractivity.EventCatalogLease, error)
	PlanRunFork(context.Context, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
	InspectSelectedMaterializationReplay(context.Context, runfork.RunForkPlan, *runfork.RunForkPinInspection) ([]runfork.RunForkUnsupportedBlocker, error)
	MaterializeRunForkForSelectedContractExecution(context.Context, runforkreadiness.MaterializeRequest) (runfork.RunForkMaterialization, error)
	RequireMaterializedRunForkForSelectedContractExecution(context.Context, string, runforkreadiness.MaterializeRequest) (runfork.RunForkMaterialization, error)
	DiscardMaterializedSelectedContractExecutionFork(context.Context, string) error
	ActivateRunForkForSelectedContractExecution(context.Context, runfork.RunForkSelectedContractExecutionActivateRequest) (runfork.RunForkActivation, error)
	FinishActivatedSelectedFork(context.Context, runtimeeffects.Authority, startupownership.GenerationGrant, runfork.SelectedLiveOwedCut, semanticview.Source) (bool, error)
	ReadSelectedOwedAnchors(context.Context, runtimeeffects.Authority, runfork.SelectedLiveOwedCut) ([]string, error)
	LoadRunForkSelectedContractBinding(context.Context, string) (runfork.RunForkSelectedContractBinding, bool, error)
	RequireRunForkSelectedContractBinding(context.Context, string) (runfork.RunForkSelectedContractBinding, error)
	LoadRunBundleAvailability(context.Context, string) (runbundle.Availability, error)
	LoadRunForkSelectedContractRouteRecovery(context.Context, string) (runfork.RunForkSelectedContractRouteRecovery, bool, error)
}

// SelectedContractRuntimeExecutionLifecycle owns the selected runtime lease.
type SelectedContractRuntimeExecutionLifecycle interface {
	IssueRunForkSelectedContractRuntimeExecution(context.Context, runfork.SelectedContractRuntimeExecutionIssueRequest) (runfork.SelectedContractRuntimeExecution, error)
	ClaimRunForkSelectedContractRuntimeExecution(context.Context, runfork.SelectedContractRuntimeExecution, string, time.Duration) (runtimeeffects.Authority, error)
	HeartbeatRunForkSelectedContractRuntimeExecution(context.Context, runtimeeffects.Authority, time.Duration) error
	RequireRunForkSelectedContractExecutionSettlement(context.Context, runtimeeffects.Authority, []string, semanticview.Source) error
	QuiesceRunForkSelectedContractRuntimeExecution(context.Context, runtimeeffects.Authority) error
	CloseRunForkSelectedContractRuntimeExecution(context.Context, string) (bool, error)
	FailRunForkSelectedContractRuntimeExecution(context.Context, runtimeeffects.Authority, json.RawMessage) error
	FailActivatedRunForkSelectedContractRuntimeExecution(context.Context, runtimeeffects.Authority, json.RawMessage) (bool, error)
}

// SelectedContractReplayPersistence owns source replay admission and exact
// selected-fork event commit.
type SelectedContractReplayPersistence interface {
	LoadRunForkSelectedContractSourceEventModes(context.Context, string, []string) ([]executionmode.Mode, error)
	LoadRunForkSelectedContractSourceEvents(context.Context, string, string, []string, semanticview.OriginalLoopCarriage, sourceartifact.RootAdmission, ...pinrouting.ConnectRoutePlan) ([]runfork.RunForkSelectedContractSourceEvent, error)
	RequireSelectedForkInputPublished(context.Context, runtimeeffects.Authority, runfork.RunForkSelectedContractSourceEvent, events.PayloadSchemaBinding, ...pinrouting.ConnectRoutePlan) (bool, error)
	CommitSelectedForkEvent(context.Context, runtimebus.CommitSelectedForkEventRequest) (runtimebus.CommittedSelectedForkEvent, error)
}

// SelectedContractExecutionOwner is an opaque construction value. Only this
// package can project its immutable roles, so constructed subsystems cannot use
// it as a service locator.
type SelectedContractExecutionOwner struct {
	ports *selectedContractExecutionPorts
}

type selectedContractExecutionPorts struct {
	contexts                *selectedForkContexts
	workflow                runtimepipeline.WorkflowPersistence
	fork                    SelectedContractForkLifecycle
	deploymentFanOut        SelectedDeploymentFanOutStore
	runtimeExecution        SelectedContractRuntimeExecutionLifecycle
	replay                  SelectedContractReplayPersistence
	events                  runtimebus.EventStore
	busDurable              runtimebus.DurableDependencies
	pipelineObligations     runtimepipelineobligation.Store
	manager                 runtimemanager.ManagerPersistence
	managerRoles            runtimemanager.PersistenceRoles
	effects                 runtimeeffects.Store
	completion              runtimeeffects.CompletionStore
	completionHeartbeat     runtimeeffects.CompletionHeartbeatStore
	liveSessions            runtimellm.LiveSessionAcquirer
	managedCapabilities     managedcapabilities.Persistence
	budget                  runtimebudgetspend.Store
	logs                    rootruntime.RuntimeLogPersistence
	decisionCards           decisioncard.Store
	proposedEffects         decisioncard.ProposedEffectStore
	humanTasks              decisioncard.HumanTaskStore
	decisionCardDraftExpiry runtimepipeline.DecisionCardDraftExpiry
	humanTaskExpiry         runtimepipeline.HumanTaskExpiry
	candidates              runlifecycle.CandidateOwner
	genericSchedules        genericschedule.Store
	testFanOutExecutor      func(startupownership.FanOutExecutor) startupownership.FanOutExecutor
}

func NewSelectedContractExecutionOwner(
	workflow runtimepipeline.WorkflowPersistence,
	fork SelectedContractForkLifecycle,
	runtimeExecution SelectedContractRuntimeExecutionLifecycle,
	replay SelectedContractReplayPersistence,
	events runtimebus.EventStore,
	busDurable runtimebus.DurableDependencies,
	pipelineObligations runtimepipelineobligation.Store,
	manager runtimemanager.ManagerPersistence,
	managerRoles runtimemanager.PersistenceRoles,
	effects runtimeeffects.Store,
	completion runtimeeffects.CompletionStore,
	completionHeartbeat runtimeeffects.CompletionHeartbeatStore,
	liveSessions runtimellm.LiveSessionAcquirer,
	managedCapabilities managedcapabilities.Persistence,
	budget runtimebudgetspend.Store,
	logs rootruntime.RuntimeLogPersistence,
	decisionCards decisioncard.Store,
	proposedEffects decisioncard.ProposedEffectStore,
	humanTasks decisioncard.HumanTaskStore,
	decisionCardDraftExpiry runtimepipeline.DecisionCardDraftExpiry,
	humanTaskExpiry runtimepipeline.HumanTaskExpiry,
	candidates runlifecycle.CandidateOwner,
	genericSchedules genericschedule.Store,
) (SelectedContractExecutionOwner, error) {
	required := []struct {
		name  string
		value any
	}{
		{"fork lifecycle", fork}, {"runtime execution lifecycle", runtimeExecution}, {"replay persistence", replay},
		{"event store", events},
		{"event instance index", busDurable.Instances}, {"event construction publications", busDurable.ConstructionPublications},
		{"event run lifecycle", busDurable.RunLifecycle}, {"event delivery lifecycle", busDurable.DeliveryLifecycle},
		{"event active agents", busDurable.ActiveAgents},
		{"event emit feedback", busDurable.EmitFeedback},
		{"prepared event settlements", busDurable.PreparedEvents}, {"event target failure recorder", busDurable.TargetFailureRecorder},
		{"pipeline obligations", pipelineObligations}, {"manager persistence", manager},
		{"manager lifecycle state", managerRoles.LifecycleState}, {"manager lifecycle effects", managerRoles.LifecycleEffects},
		{"manager lifecycle diagnostics", managerRoles.LifecycleDiagnostics}, {"manager effects recovery", managerRoles.EffectsRecovery},
		{"manager delivery quiescence", managerRoles.DeliveryQuiescence}, {"manager event existence", managerRoles.EventExistence},
		{"manager directive operations", managerRoles.DirectiveOperations}, {"manager directive targets", managerRoles.DirectiveTargets},
		{"effects", effects}, {"completion", completion},
		{"completion heartbeat", completionHeartbeat}, {"live sessions", liveSessions},
		{"managed capabilities", managedCapabilities}, {"budget", budget}, {"runtime logs", logs},
		{"decision cards", decisionCards}, {"proposed effects", proposedEffects},
		{"human tasks", humanTasks}, {"decision-card draft expiry", decisionCardDraftExpiry}, {"human-task expiry", humanTaskExpiry},
		{"run completion candidates", candidates}, {"generic schedule lifecycle", genericSchedules},
	}
	for _, role := range required {
		if role.value == nil {
			return SelectedContractExecutionOwner{}, errors.New("selected-contract execution requires " + role.name)
		}
	}
	if !workflow.Valid() {
		return SelectedContractExecutionOwner{}, errors.New("selected-contract execution requires valid workflow persistence")
	}
	return SelectedContractExecutionOwner{ports: &selectedContractExecutionPorts{
		contexts: new(selectedForkContexts),
		workflow: workflow, fork: fork, deploymentFanOut: fork, runtimeExecution: runtimeExecution, replay: replay,
		events: events, busDurable: busDurable, pipelineObligations: pipelineObligations,
		manager: manager, managerRoles: managerRoles, effects: effects, completion: completion,
		completionHeartbeat: completionHeartbeat, liveSessions: liveSessions, managedCapabilities: managedCapabilities,
		budget: budget, logs: logs, decisionCards: decisionCards,
		proposedEffects: proposedEffects, humanTasks: humanTasks,
		decisionCardDraftExpiry: decisionCardDraftExpiry, humanTaskExpiry: humanTaskExpiry,
		candidates: candidates, genericSchedules: genericSchedules,
	}}, nil
}

func (o SelectedContractExecutionOwner) require() (*selectedContractExecutionPorts, error) {
	if o.ports == nil {
		return nil, errors.New("selected-contract execution owner is required")
	}
	return o.ports, nil
}
