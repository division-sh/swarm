package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/activityresult"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedeliverycontinuation "github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/genericschedule"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
)

// SelectedContractForkLocalRuntimeContainer is the canonical live runtime
// container proof for selected-contract fork execution. It coordinates existing
// child owners; it does not authorize source-row replay or restart recovery.
type SelectedContractForkLocalRuntimeContainer struct {
	Owner                                          string                                             `json:"owner"`
	ExecutionOwner                                 string                                             `json:"execution_owner"`
	SourceRunID                                    string                                             `json:"source_run_id"`
	ForkRunID                                      string                                             `json:"fork_run_id"`
	ForkPoint                                      runfork.RunForkPoint                               `json:"fork_point"`
	ForkEventID                                    string                                             `json:"fork_event_id"`
	SourceEventIDs                                 []string                                           `json:"source_event_ids,omitempty"`
	RecipientPlanningOwner                         string                                             `json:"recipient_planning_owner"`
	DeferredWorkAdmissionOwner                     string                                             `json:"deferred_work_admission_owner"`
	AuthoritativeAgentDeliveryMaterializationOwner string                                             `json:"authoritative_agent_delivery_materialization_owner"`
	AgentRuntimeMaterializationOwner               string                                             `json:"agent_runtime_materialization_owner,omitempty"`
	RuntimePlatformEventLineagePolicyOwner         string                                             `json:"runtime_platform_event_lineage_policy_owner"`
	TypedRuntimeLineageOwner                       string                                             `json:"typed_runtime_lineage_owner"`
	RouteRecoveryOwner                             string                                             `json:"route_recovery_owner"`
	ActivationGateOwner                            string                                             `json:"activation_gate_owner"`
	EventBusRecipientPlanGuard                     bool                                               `json:"eventbus_recipient_plan_guard"`
	RuntimeActiveAgentDescriptorsEphemeral         bool                                               `json:"runtime_active_agent_descriptors_ephemeral"`
	EphemeralAgentRuntime                          bool                                               `json:"ephemeral_agent_runtime"`
	QuiescenceRequired                             bool                                               `json:"quiescence_required"`
	CleanupRequired                                bool                                               `json:"cleanup_required"`
	RuntimeExecutionID                             string                                             `json:"runtime_execution_id"`
	RuntimeGeneration                              uint64                                             `json:"runtime_generation"`
	AuthorityExecutionOwner                        string                                             `json:"authority_execution_owner"`
	AdmissionFingerprint                           string                                             `json:"admission_fingerprint"`
	ContainerPlanFingerprint                       string                                             `json:"container_plan_fingerprint"`
	ActorCensusFingerprint                         string                                             `json:"actor_census_fingerprint"`
	EffectiveConfigFingerprint                     string                                             `json:"effective_config_fingerprint"`
	InvalidPaths                                   []runfork.RunForkSelectedContractExecutionBoundary `json:"invalid_paths,omitempty"`
	SplitSiblings                                  []runfork.RunForkSelectedContractExecutionBoundary `json:"split_siblings,omitempty"`
}

type selectedContractForkLocalRuntimeContainer struct {
	preparation       runfork.SelectedForkPreparationBinding
	proof             SelectedContractForkLocalRuntimeContainer
	req               publishSelectedContractForkEventsRequest
	ports             *selectedContractExecutionPorts
	authority         runtimeeffects.Authority
	admission         managedexecution.Admission
	runtimeInstanceID string
	diagnostics       *selectedForkCommitDiagnostics
	failureDiagnostic *SelectedForkFailureDiagnostic
	attachment        *selectedContractRuntimeAttachment
}

type selectedContractRuntimeAttachment struct {
	runtime                 *selectedContractAgentRuntime
	pipeline                *runtimepipeline.PipelineCoordinator
	scheduler               *runtimepipeline.Scheduler
	ctx                     context.Context
	cancel                  context.CancelCauseFunc
	selectedForkEventInputs []runfork.RunForkSelectedContractSourceEvent
	guard                   *selectedContractRecipientPlanPublishGuard
	deliveryAuthority       runtimedelivery.ExecutionAuthority
	payloadAdmitter         runtimebus.PayloadAdmitter
	liveHandoff             *runtimepkg.RuntimeContextManager
	initialFeedKeys         []fanoutobligation.IntentKey
}

func buildSelectedContractForkLocalRuntimeContainer(ctx context.Context, req publishSelectedContractForkEventsRequest) (out selectedContractForkLocalRuntimeContainer, finalErr error) {
	if err := ctx.Err(); err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	if req.Operation == nil {
		return selectedContractForkLocalRuntimeContainer{}, errors.New("selected-contract runtime container requires its admitted operation")
	}
	if req.Prepared == nil || req.Prepared.operation != req.Operation {
		return selectedContractForkLocalRuntimeContainer{}, errors.New("selected-contract container requires its exact preparation")
	}
	req.DataPins = slices.Clone(req.DataPins)
	ports, err := req.Owner.require()
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("%s: %w", runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, err)
	}
	sourceRunID, err := requireSelectedContractRuntimeContainerUUID("source run_id", req.SourceRunID)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	forkRunID, err := requireSelectedContractRuntimeContainerUUID("fork run_id", req.ForkRunID)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	point, err := validateSelectedContractRuntimeContainerForkPoint(req.SourcePlan, req.Admission, sourceRunID, forkRunID, req.ForkEventID)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	forkEventID := point.EventID
	if err := req.DeferredWorkAdmission.validate(sourceRunID, point, req.LoadedSource.Source); err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	if req.Admission.DeferredWorkAdmissionOwner != runfork.RunForkSelectedContractDeferredWorkAdmissionOwner {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("%s requires %s execution admission evidence",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
			runfork.RunForkSelectedContractDeferredWorkAdmissionOwner,
		)
	}
	if strings.TrimSpace(req.RecipientPlanning.Owner) != runfork.RunForkSelectedContractRecipientPlanningOwner {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("%s requires %s; got %q",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
			runfork.RunForkSelectedContractRecipientPlanningOwner,
			req.RecipientPlanning.Owner,
		)
	}
	deliveryMaterialization, err := RequireSelectedContractAgentDeliveryMaterialization(ctx, SelectedContractAgentDeliveryMaterializationRequest{
		RunID:             forkRunID,
		RecipientPlanning: req.RecipientPlanning,
		AgentRuntime:      req.AgentRuntime.Proof,
	})
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("%s consumes %s: %w",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
			runfork.RunForkSelectedContractAuthoritativeAgentDeliveryMaterializationOwner,
			err,
		)
	}
	executionOwner := selectedContractRuntimeContainerExecutionOwner(req.ExecutionOwner)
	if err := validateSelectedContractRuntimeContainerExecutionOwner(executionOwner); err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	sourceEventIDs := normalizeSelectedContractRuntimeContainerSourceEvents(req.SourceEvents)
	agentRuntimeOwner := strings.TrimSpace(req.AgentRuntime.Proof.Owner)
	if deliveryMaterialization.MaterializationRequired && agentRuntimeOwner != runfork.RunForkSelectedContractForkLocalAgentRuntimeMaterializerExecutorOwner {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("%s requires %s for planned agent recipients; got %q",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
			runfork.RunForkSelectedContractForkLocalAgentRuntimeMaterializerExecutorOwner,
			agentRuntimeOwner,
		)
	}
	req.ExecutionOwner = executionOwner
	proof := SelectedContractForkLocalRuntimeContainer{
		Owner:                      runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
		ExecutionOwner:             executionOwner,
		SourceRunID:                sourceRunID,
		ForkRunID:                  forkRunID,
		ForkPoint:                  point,
		ForkEventID:                forkEventID,
		SourceEventIDs:             sourceEventIDs,
		RecipientPlanningOwner:     req.RecipientPlanning.Owner,
		DeferredWorkAdmissionOwner: req.DeferredWorkAdmission.owner,
		AuthoritativeAgentDeliveryMaterializationOwner: deliveryMaterialization.Owner,
		AgentRuntimeMaterializationOwner:               agentRuntimeOwner,
		RuntimePlatformEventLineagePolicyOwner:         runfork.RunForkSelectedContractForkLocalRuntimePlatformEventLineagePolicyOwner,
		TypedRuntimeLineageOwner:                       runfork.RunForkSelectedContractForkLocalRuntimeTypedLineageOwner,
		RouteRecoveryOwner:                             runfork.RunForkSelectedContractRouteRecoveryOwner,
		ActivationGateOwner:                            runfork.RunForkSelectedContractExecutionActivationGateOwner,
		EventBusRecipientPlanGuard:                     true,
		RuntimeActiveAgentDescriptorsEphemeral:         true,
		EphemeralAgentRuntime:                          true,
		QuiescenceRequired:                             false,
		CleanupRequired:                                true,
		InvalidPaths:                                   selectedContractRuntimeContainerInvalidPaths(),
		SplitSiblings:                                  selectedContractRuntimeContainerSplitSiblings(),
	}
	containerFingerprint, err := runfork.RunForkSelectedContractRuntimeFingerprint(struct {
		Proof             SelectedContractForkLocalRuntimeContainer
		RecipientPlanning runfork.RunForkSelectedContractRecipientPlanning
		SourceEvents      []string
	}{proof, req.RecipientPlanning, sourceEventIDs})
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	actorFingerprint, err := runfork.RunForkSelectedContractRuntimeFingerprint(req.AgentRuntime.Records)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	configFingerprint, err := runfork.RunForkSelectedContractRuntimeFingerprint(req.AgentRuntime.Options.Config)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	posture := req.AgentRuntime.Options.ExecutionPosture
	if !posture.Valid() {
		return selectedContractForkLocalRuntimeContainer{}, fmt.Errorf("selected-contract execution posture is invalid")
	}
	mode := runtimeeffects.ExecutionMode(posture.RootMode())
	var profile llmselection.Profile
	if cfg := req.AgentRuntime.Options.Config; cfg != nil {
		profile, err = cfg.LLMBackendProfile()
		if err != nil {
			return selectedContractForkLocalRuntimeContainer{}, err
		}
	}
	if err := validateSelectedContractAgentExecutionSelections(profile, req.AgentRuntime.Records); err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	bundleHash := req.LoadedSource.SourceArtifactFact.BundleHash()
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle || strings.TrimSpace(scope.RuntimeInstanceID) == "" || scope.BundleHash != bundleHash {
		return selectedContractForkLocalRuntimeContainer{}, errors.New("selected-contract runtime container requires exact selected bundle scope")
	}
	preparation, err := req.Prepared.bind(ctx, forkRunID, req.LoadedSource, req.AgentRuntime)
	if err != nil {
		return selectedContractForkLocalRuntimeContainer{}, err
	}
	issued, err := ports.runtimeExecution.IssueRunForkSelectedContractRuntimeExecution(ctx, runfork.SelectedContractRuntimeExecutionIssueRequest{
		InheritedSchedules:      req.Prepared.readiness,
		Preparation:             preparation,
		RecoveryFromExecutionID: req.Prepared.recoveryFromExecutionID,
		DeclarationPlan:         req.AgentRuntime.Declarations,
		Admission:               req.Admission, ContainerPlanFingerprint: containerFingerprint,
		ActorCensusFingerprint: actorFingerprint, EffectiveConfigFingerprint: configFingerprint, ExecutionMode: mode,
	})
	proof.RuntimeExecutionID = issued.ExecutionID
	proof.RuntimeGeneration = issued.Generation
	proof.AdmissionFingerprint = issued.AdmissionFingerprint
	proof.ContainerPlanFingerprint = issued.ContainerPlanFingerprint
	proof.ActorCensusFingerprint = issued.ActorCensusFingerprint
	proof.EffectiveConfigFingerprint = issued.EffectiveConfigFingerprint
	container := selectedContractForkLocalRuntimeContainer{preparation: preparation, proof: proof, req: req, ports: ports, diagnostics: &selectedForkCommitDiagnostics{}}
	if err != nil {
		return container, runfork.MarkForkFailureSeat(err, runfork.ForkIssueExecutor)
	}
	authorityOwner := executionOwner + ":" + uuid.NewString()
	authority, err := ports.runtimeExecution.ClaimRunForkSelectedContractRuntimeExecution(ctx, issued, authorityOwner, 2*time.Minute)
	// Construction owns failure settlement, including acknowledged claims with errors.
	container.authority = authority
	container.proof.AuthorityExecutionOwner = authority.ExecutionOwner
	defer func() {
		if finalErr != nil && out.authority.Valid() && (req.Prepared.forkOperation == nil || req.Prepared.recoveryChildRunID != "") {
			acknowledged, cleanupErr := out.Fail(ctx, finalErr)
			finalErr = errors.Join(finalErr, cleanupErr)
			if acknowledged {
				out.authority = runtimeeffects.Authority{}
			}
		}
	}()
	if err != nil {
		return container, runfork.MarkForkFailureSeat(err, runfork.ForkClaimExecutor)
	}
	admission, err := managedexecution.New(managedexecution.KindSelectedContractFork, authority.SelectedFork.ExecutionID,
		authority.SelectedFork.Generation, authority.SelectedFork.ForkRunID, issued.ActorCensusFingerprint,
		bundleHash, preparation.SurfaceIDs())
	if err != nil {
		return container, err
	}
	if err := req.Operation.Bind(worklifetime.SelectedForkIdentity{
		ExecutionID: issued.ExecutionID, RunID: forkRunID, Generation: issued.Generation,
	}); err != nil {
		return container, err
	}
	container.admission = admission
	container.runtimeInstanceID = strings.TrimSpace(scope.RuntimeInstanceID)
	return container, nil
}

func validateSelectedContractAgentExecutionSelections(profile llmselection.Profile, records []runtimemanager.PersistedAgent) error {
	if profile.ID == "" {
		return nil
	}
	for _, record := range records {
		_, selectionErr := runtimellm.ValidateAgentExecutionDescriptor(profile, record.Config)
		if selectionErr != nil {
			return fmt.Errorf("selected-contract agent %s execution selection: %w", record.Config.ID, selectionErr)
		}
	}
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) Proof() SelectedContractForkLocalRuntimeContainer {
	return c.proof
}

func (c *selectedContractForkLocalRuntimeContainer) PrepareAttachment(ctx context.Context) (result error) {
	req := c.req
	req.RuntimeInstanceID = c.runtimeInstanceID
	forkOwner := req.Operation.selected
	owner, ok := worklifetime.OccurrenceFromContext(ctx)
	if !ok || forkOwner == nil || owner != forkOwner || forkOwner.Identity() != (worklifetime.SelectedForkIdentity{
		ExecutionID: c.proof.RuntimeExecutionID, RunID: req.ForkRunID, Generation: c.proof.RuntimeGeneration,
	}) {
		return errors.New("selected-contract attachment requires its exact bound operation context")
	}
	req.AgentRuntime.Options.AgentManagerOptions.WorkOwner = forkOwner
	controller := runtimeeffects.NewController(c.ports.effects).WithExecutionPosture(c.req.AgentRuntime.Options.ExecutionPosture)
	process := req.Prepared.processOwner
	var sourceResult startupownership.PreparedForkSourceEventsResult
	sourceOperation, err := startupownership.PreparedForkSourceEventsOperation(ctx, process, c.ports.replay, c.preparation, c.authority, req.SourceEvents, req.OriginalLoopCarriage, req.OriginalRootAdmission, &sourceResult, pinrouting.CompileConnectGraph(req.Prepared.originalSource.Source).Plans()...)
	if err != nil {
		return err
	}
	err = process.RunPreparedOperation(ctx, sourceOperation)
	sourceEvents, err := sourceResult.Outcome(err)
	if err != nil {
		sourceRunID, forkRunID, committed, ok := isolatedSelectedForkSourceEventsCommit(err)
		if !ok {
			return err
		}
		if sourceRunID != req.SourceRunID || forkRunID != req.ForkRunID {
			return errors.Join(err, errors.New("selected-contract source event commit scope differs from admitted fork"))
		}
		sourceEvents = committed
	}
	if scopeErr := requireExactSelectedForkSourceEvents(req.SourceEvents, sourceEvents); scopeErr != nil {
		return errors.Join(err, scopeErr)
	}
	if err != nil {
		c.diagnostics.add(err)
	}
	root, err := semanticview.AdmitRootExecutionCoordinate(req.LoadedSource.Source, req.ForkRunID)
	if err != nil {
		return err
	}
	sourceEvents, workflowProjection, err := projectSelectedContractSourceEvents(req.SourceRunID, root, sourceEvents)
	if err != nil {
		return err
	}
	receiverExecution, err := c.prepareReceiverExecution(controller, sourceEvents)
	if err != nil {
		return err
	}
	req.AgentRuntime.Options.AgentManagerOptions.ReceiverExecution = receiverExecution
	guard, err := newSelectedContractRecipientPlanPublishGuard(req.RecipientPlanning, req.LoadedSource.Source, workflowProjection, c.proof.ExecutionOwner)
	if err != nil {
		return err
	}
	var lifecycleManager *runtimemanager.AgentManager
	deliveryAuthority, err := runtimedelivery.NewSelectedExecutionAuthority(
		req.LoadedSource.SourceArtifactFact,
		c.authority.SelectedFork.ExecutionID,
		c.authority.SelectedFork.ForkRunID,
		c.authority.SelectedFork.Generation,
	)
	if err != nil {
		return fmt.Errorf("create selected-contract delivery authority: %w", err)
	}
	payloadAdmitter := runtimepkg.NewRuntimePayloadAdmitter(nil, req.LoadedSource.Source, req.LoadedSource.SourceArtifactFact)
	bus, err := runtimebus.NewEventBusWithOptions(c.ports.events, runtimebus.EventBusOptions{
		CarryMutationContext:        startupownership.CarryMutationAuthority,
		ExecutionPosture:            req.AgentRuntime.Options.ExecutionPosture,
		WorkOwner:                   forkOwner,
		RuntimeInstanceID:           c.runtimeInstanceID,
		ReceiverExecution:           receiverExecution,
		Durable:                     c.ports.busDurable,
		PipelineObligations:         c.ports.pipelineObligations,
		SourceArtifactFact:          req.LoadedSource.SourceArtifactFact,
		DeliveryAuthority:           deliveryAuthority,
		ContractBundle:              req.LoadedSource.Source,
		PayloadAdmitter:             payloadAdmitter,
		Logger:                      selectedContractRuntimeContainerLogger(c.ports.logs, req.AgentRuntime.Options.ExecutionPosture, payloadAdmitter),
		RecipientPlanAdmissionGuard: guard.AuthorizeEvent,
		RecipientPlanMaterializer:   guard.MaterializeDeliveryRoutes,
		RecipientPlanGuard:          guard.Authorize,
		TemplateInstancePlanner: runtimepipeline.FlowInstanceActivationPlannerFunc(func(ctx context.Context, activation runtimepipeline.FlowInstanceActivationRequest) (runtimepipeline.FlowInstanceActivationPlan, error) {
			if lifecycleManager == nil {
				return runtimepipeline.FlowInstanceActivationPlan{}, fmt.Errorf("selected-contract fork-local lifecycle manager is not initialized")
			}
			return lifecycleManager.PrepareFlowInstanceActivation(ctx, activation)
		}),
		FlowActivationFinalizer: runtimepipeline.CommittedFlowInstanceActivationFinalizerFunc(func(ctx context.Context, committed runtimepipeline.CommittedFlowInstanceActivation) error {
			if lifecycleManager == nil {
				return fmt.Errorf("selected-contract fork-local lifecycle manager is not initialized")
			}
			return lifecycleManager.FinalizeCommittedFlowInstanceActivation(ctx, committed)
		}),
	})
	if err != nil {
		return fmt.Errorf("create selected-contract fork-local runtime container bus: %w", err)
	}
	if err := admitPreparedSourcePublications(ctx, bus, req.Prepared, sourceEvents, req.SourceRunID, req.ForkRunID, c.proof.ExecutionOwner); err != nil {
		return err
	}
	scheduler := runtimepipeline.NewSchedulerWithWorkOwner(forkOwner)
	if err := req.Owner.bindSelectedScheduler(req.Operation, scheduler); err != nil {
		return err
	}
	if err := scheduler.PrepareStartup(); err != nil {
		return err
	}
	schedules, err := genericschedule.NewLifecycle(c.ports.genericSchedules, scheduler, bus, bus.EngineDispatcher(),
		runtimepkg.NewGenericScheduleRuntimeLogger(runtimepkg.NewRuntimeLogger(c.ports.logs, req.AgentRuntime.Options.ExecutionPosture, payloadAdmitter)), req.AgentRuntime.Options.ExecutionPosture)
	if err != nil {
		return err
	}
	attached := false
	defer func() {
		if !attached {
			result = errors.Join(result, schedules.Stop(context.Background()))
		}
	}()
	pipeline := newSelectedContractPipeline(bus, c.ports, req.LoadedSource, req.AgentRuntime.Options, scheduler, schedules)
	bus.SetInterceptors(pipeline)

	lease, err := req.Operation.beginRetainedExecution()
	if err != nil {
		return err
	}
	runCtx := selectedContractRuntimeContainerLineageContext(lease.Context(), c.proof)
	runCtx = runtimecorrelation.WithRunID(runCtx, req.ForkRunID)
	runCtx = runtimeeffects.WithAuthority(runCtx, c.authority)
	runCtx = runtimeeffects.WithController(runCtx, controller)
	runCtx = managedexecution.WithAdmission(runCtx, c.admission)
	runCtx, cancelRuntime := context.WithCancelCause(runCtx)
	runCtx, agentRuntime, admission, err := c.prepareServingScope(runCtx, req, bus, pipeline)
	if err != nil {
		cancelRuntime(err)
		return errors.Join(err, lease.Done())
	}
	runCtx = managedexecution.WithAdmission(agentRuntime.operationContext, admission)
	if agentRuntime == nil || agentRuntime.manager == nil || agentRuntime.generationGrant == nil {
		cancelRuntime(errors.New("selected lifecycle manager missing"))
		return errors.Join(errors.New("selected-contract fork-local lifecycle manager was not materialized"), lease.Done())
	}
	grantEvidence, err := agentRuntime.generationGrant.Evidence()
	if err != nil {
		cancelRuntime(err)
		return errors.Join(err, lease.Done(), agentRuntime.Shutdown())
	}
	runCtx = startupownership.WithGenerationGrantEvidence(runCtx, grantEvidence)
	lifecycleManager = agentRuntime.manager
	agentRuntime.executionLease, agentRuntime.cancelExecution = lease, cancelRuntime
	agentRuntime.scheduler, agentRuntime.timerLifecycle = scheduler, pipeline
	agentRuntime.genericSchedules = schedules
	agentRuntime.diagnostics = c.diagnostics
	if err := pipeline.BindTurnCancellationDispatcher(lifecycleManager); err != nil {
		return errors.Join(err, agentRuntime.Shutdown())
	}
	bus.SetCommittedAgentReadinessFinalizer(runtimebus.CommittedAgentReadinessFinalizerFunc(lifecycleManager.FinalizeCommittedAgentReadiness))
	c.attachment = &selectedContractRuntimeAttachment{
		runtime: agentRuntime, pipeline: pipeline, scheduler: scheduler, ctx: runCtx, cancel: cancelRuntime, selectedForkEventInputs: sourceEvents, guard: guard,
		deliveryAuthority: deliveryAuthority, payloadAdmitter: payloadAdmitter,
	}
	attached = true
	return nil
}

// Bind fixed-cut accounting before preparing actors, so every initial and
// recovered pipeline turn inherits the same decision without authorizing work.
func (c selectedContractForkLocalRuntimeContainer) prepareServingScope(ctx context.Context, req publishSelectedContractForkEventsRequest, bus *runtimebus.EventBus, pipeline *runtimepipeline.PipelineCoordinator) (context.Context, *selectedContractAgentRuntime, managedexecution.Admission, error) {
	bound, err := req.AgentRuntime.Options.AgentManagerOptions.ReceiverExecution.Bind(ctx, c.authority.ExecutionMode)
	if err != nil {
		return ctx, nil, managedexecution.Admission{}, err
	}
	runtime, admission, err := prepareSelectedContractAgentRuntime(bound, req, bus, pipeline, c.diagnostics)
	return bound, runtime, admission, err
}

func (c selectedContractForkLocalRuntimeContainer) prepareReceiverExecution(controller *runtimeeffects.Controller, sources []runfork.RunForkSelectedContractSourceEvent) (eventreceiver.ExecutionVariant, error) {
	receiver, err := eventreceiver.SelectedContractForkExecution(
		c.authority, c.admission, controller, selectedContractRuntimeContainerLineage(c.proof),
	)
	if err != nil {
		return eventreceiver.ExecutionVariant{}, fmt.Errorf("construct selected-contract receiver execution: %w", err)
	}
	receiver, err = receiver.WithSelectedActivityPublications(selectedActivityPublications(sources))
	if err != nil {
		return eventreceiver.ExecutionVariant{}, fmt.Errorf("retain selected activity accounting in receiver execution: %w", err)
	}
	return receiver, nil
}

func selectedActivityPublications(sources []runfork.RunForkSelectedContractSourceEvent) []activityresult.PublishedContinuation {
	publications := make([]activityresult.PublishedContinuation, 0)
	for _, source := range sources {
		if source.PublishedActivityResult.Present() {
			publications = append(publications, source.PublishedActivityResult)
		}
	}
	return publications
}

func (c selectedContractForkLocalRuntimeContainer) RetainActivated(prepared *PreparedSelectedFork, diagnostic error) {
	c.diagnostics.add(diagnostic)
	if err := c.req.Owner.retainPrepared(prepared); err != nil {
		c.diagnostics.add(err)
		c.retainHandoffFailure(err)
		return
	}
	if err := c.Serve(); err != nil {
		c.diagnostics.add(err)
		c.retainHandoffFailure(err)
	}
}

func (c selectedContractForkLocalRuntimeContainer) retainHandoffFailure(err error) {
	if selectedStopOwnsDisposition(c.attachment.ctx) {
		c.req.Prepared.retainExecutionFailure(c, context.Canceled)
	} else if !errors.Is(context.Cause(c.attachment.ctx), worklifetime.ErrRetired) {
		c.req.Prepared.retainExecutionFailure(c, err)
	}
	c.retireServedPreparation()
}

func (c selectedContractForkLocalRuntimeContainer) Serve() error {
	if c.attachment == nil {
		return errors.New("selected execution requires its prepared attachment")
	}
	runtime := c.attachment.runtime
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.cancelExecution == nil || runtime.executionDone != nil || c.attachment.ctx.Err() != nil {
		return errors.New("selected execution attachment is retired or already serving")
	}
	runtime.executionDone = make(chan error, 1)
	go c.serveRetained(runtime.executionDone)
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) serveRetained(done chan<- error) {
	if c.req.AgentRuntime.Options.FailureDiagnostic != nil {
		c.failureDiagnostic = &SelectedForkFailureDiagnostic{}
	}
	var err error
	var transferred bool
	defer func() {
		if panicked := recover(); panicked != nil {
			err = errors.Join(err, fmt.Errorf("selected execution panicked: %v", panicked))
		}
		cause := context.Cause(c.attachment.ctx)
		if cause != nil && !errors.Is(cause, worklifetime.ErrRetired) {
			err = errors.Join(err, cause)
		}
		if transferred {
			// The ordinary owner now owns the run, including reconciliation failures.
			c.diagnostics.add(err)
		} else if errors.Is(cause, worklifetime.ErrRetired) {
			err = nil
			if selectedStopOwnsDisposition(c.attachment.ctx) {
				c.req.Prepared.retainExecutionFailure(c, context.Canceled)
			}
		} else if err != nil {
			c.req.Prepared.retainExecutionFailure(c, err)
			c.diagnostics.add(err)
		}
		c.attachment.cancel(err)
		done <- err
		// Publish the serving join before cleanup; Shutdown must never join its
		// own caller. Failed releases remain owned by the exact preparation.
		c.retireServedPreparation()
	}()
	stopHeartbeat, heartbeatDone := make(chan struct{}), make(chan error, 1)
	go c.heartbeatRetained(stopHeartbeat, heartbeatDone)
	defer func() {
		close(stopHeartbeat)
		err = errors.Join(err, <-heartbeatDone)
	}()
	err = c.serveCommittedAttachment(&transferred)
}

func (c selectedContractForkLocalRuntimeContainer) retireServedPreparation() {
	defer func() {
		if panicked := recover(); panicked != nil {
			// Close has already retained the exact unfinished resources. Report
			// its panic without abandoning retry ownership or crashing the daemon.
			c.diagnostics.add(fmt.Errorf("retained selected cleanup panicked: %v", panicked))
		}
	}()
	c.diagnostics.add(c.req.Owner.disposePreparation(c.req.Prepared))
}

func (c selectedContractForkLocalRuntimeContainer) heartbeatRetained(stop <-chan struct{}, done chan<- error) {
	var err error
	defer func() {
		if panicked := recover(); panicked != nil {
			err = fmt.Errorf("selected heartbeat panicked: %v", panicked)
		}
		if err != nil {
			c.attachment.cancel(err)
		}
		done <- err
	}()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-c.attachment.ctx.Done():
			return
		case <-ticker.C:
			availability, readErr := c.ports.fork.LoadRunBundleAvailability(c.attachment.ctx, c.req.ForkRunID)
			if readErr != nil {
				err = readErr
				return
			}
			state, stateErr := runlifecycle.ParseState(availability.Status)
			if stateErr != nil {
				err = stateErr
				return
			}
			if state.Terminal() {
				return
			}
			err = c.ports.runtimeExecution.HeartbeatRunForkSelectedContractRuntimeExecution(c.attachment.ctx, c.authority, 2*time.Minute)
			if err != nil {
				return
			}
		}
	}
}

func (c selectedContractForkLocalRuntimeContainer) serveCommittedAttachment(transferred *bool) (finalErr error) {
	req, attachment := c.req, c.attachment
	runCtx, agentRuntime := attachment.ctx, attachment.runtime
	if err := req.Operation.waitForRunContinue(runCtx); err != nil {
		return err
	}
	if _, err := c.ports.busDurable.RunLifecycle.RequireActiveRunSource(runCtx, req.ForkRunID); err != nil {
		return fmt.Errorf("admit activated selected execution: %w", err)
	}
	if err := agentRuntime.startExecution(runCtx, attachment.pipeline, c.diagnostics, req.Prepared.recoveryFromExecutionID != ""); err != nil {
		return fmt.Errorf("start activated selected execution: %w", err)
	}
	bus := agentRuntime.bus
	continuations, continuationFailures, err := c.bindSelectedDeliveryContinuations()
	if err != nil {
		return err
	}
	if err := c.admitSelectedDeploymentFeeds(runCtx); err != nil {
		return err
	}
	// Bind the pending ordinal publications before the first canonical fold.
	inputs, err := c.commitSelectedInputs()
	if err != nil {
		return err
	}
	defer func() {
		for _, input := range inputs {
			finalErr = errors.Join(finalErr, bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared))
		}
	}()
	parkedInputs, err := c.parkInitialSelectedInputs(runCtx, &inputs)
	if err != nil {
		return err
	}
	if err := continuations.Start(runCtx); err != nil {
		return fmt.Errorf("start selected delivery continuations: %w", err)
	}
	retiredContinuations := false
	defer func() {
		if !retiredContinuations {
			finalErr = errors.Join(finalErr, continuations.Retire(context.WithoutCancel(runCtx)))
		}
	}()
	if err := c.restoreSelectedServing(runCtx, continuations); err != nil {
		return err
	}
	for len(inputs) > 0 {
		input := inputs[0]
		inputs = inputs[1:]
		if req.Operation.runPause() != nil {
			// The append committed. Return publication custody before waiting so
			// the paused run's in-flight cut does not wait on its own Continue.
			if err := bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared); err != nil {
				return err
			}
			parkedInputs = true
			continue
		}
		if err := c.dispatchCommittedInput(input); err != nil {
			c.failureDiagnostic.capture(input.prepared.Event.ID(), string(input.prepared.Event.Type()))
			return err
		}
	}
	if parkedInputs {
		if err := req.Operation.waitForRunContinue(runCtx); err != nil {
			return err
		}
		if err := c.recoverSelectedPipeline(runCtx); err != nil {
			return err
		}
	}
	if attachment.liveHandoff == nil {
		return c.awaitTerminalSettlement(runCtx, continuationFailures)
	}
	return c.transferSettledLiveAttachment(runCtx, continuations, continuationFailures, &retiredContinuations, transferred)
}

func (c selectedContractForkLocalRuntimeContainer) parkInitialSelectedInputs(ctx context.Context, inputs *[]committedSelectedInput) (bool, error) {
	op := c.req.Operation
	if op.runPause() == nil {
		return false, nil
	}
	// These appends are durable. Return each claim before parking so neither
	// Continue nor a replacement fork waits on an unstarted publication.
	for _, input := range *inputs {
		if err := c.attachment.runtime.bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared); err != nil {
			return false, err
		}
	}
	parked := len(*inputs) != 0
	*inputs = nil
	return parked, op.waitForRunContinue(ctx)
}

func (c selectedContractForkLocalRuntimeContainer) bindSelectedDeliveryContinuations() (*runtimedeliverycontinuation.Coordinator, <-chan error, error) {
	attachment, operation := c.attachment, c.req.Operation
	bus := attachment.runtime.bus
	reconcile, err := c.selectedBarrierReconciler()
	if err != nil {
		return nil, nil, err
	}
	failures := make(chan error, 1)
	var deferNode func(runtimedelivery.ContinuationItem) (bool, error)
	if attachment.liveHandoff != nil {
		deferNode = attachment.pipeline.DeferSelectedSessionNodes()
	}
	continuations, err := runtimedeliverycontinuation.NewSelected(
		c.ports.busDurable.DeliveryLifecycle, attachment.deliveryAuthority, operation.selected, bus,
		func(_ context.Context, cause error) {
			select {
			case failures <- cause:
			default:
			}
			attachment.cancel(cause)
		},
		reconcile,
		deferNode,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("create selected delivery continuation owner: %w", err)
	}
	if err := bus.SetDeliveryContinuationOwner(continuations); err != nil {
		return nil, nil, err
	}
	operation.mu.Lock()
	operation.wakeDelivery = continuations.Signal
	operation.mu.Unlock()
	return continuations, failures, nil
}

func (c selectedContractForkLocalRuntimeContainer) restoreSelectedServing(ctx context.Context, continuations *runtimedeliverycontinuation.Coordinator) error {
	attachment := c.attachment
	if err := attachment.pipeline.RestoreWorkflowTimers(ctx); err != nil {
		return fmt.Errorf("restore selected child workflow timers: %w", err)
	}
	if attachment.liveHandoff == nil {
		if err := c.reconcileRecoveredDeliveries(ctx, continuations); err != nil {
			return err
		}
	}
	if err := attachment.runtime.genericSchedules.ReconcileRunWakeups(ctx, c.req.ForkRunID); err != nil {
		return fmt.Errorf("restore selected child generic schedule wakeups: %w", err)
	}
	if err := c.startSelectedServing(ctx); err != nil {
		return err
	}
	if attachment.liveHandoff != nil {
		if err := c.reconcileRecoveredDeliveries(ctx, continuations); err != nil {
			return err
		}
	}
	if err := continuations.Synchronize(ctx); err != nil {
		return fmt.Errorf("synchronize selected delivery continuations: %w", err)
	}
	return attachment.runtime.publishDecisionControlReadiness(ctx)
}

func (c selectedContractForkLocalRuntimeContainer) transferSettledLiveAttachment(runCtx context.Context, continuations *runtimedeliverycontinuation.Coordinator, continuationFailures <-chan error, retiredContinuations, transferred *bool) error {
	if err := c.req.Operation.waitForRunContinue(runCtx); err != nil {
		return err
	}
	if err := c.awaitInitialDeploymentFeeds(runCtx); err != nil {
		return err
	}
	if err := c.joinLiveSelectedWork(continuations); err != nil {
		return err
	}
	select {
	case err := <-continuationFailures:
		return err
	default:
	}
	*retiredContinuations = true
	if err := continuations.Retire(context.WithoutCancel(runCtx)); err != nil {
		return err
	}
	if err := c.attachment.runtime.stopExecutionWork(); err != nil {
		return err
	}
	cut := c.selectedLiveOwedCut()
	owed, err := c.ports.fork.ReadSelectedOwedAnchors(runCtx, c.authority, cut)
	if err != nil {
		return err
	}
	cut.Parked, err = c.attachment.runtime.bus.ParkSelectedOwedPipeline(runCtx, c.req.ForkRunID, owed)
	if err != nil {
		return err
	}
	if probe := c.req.AgentRuntime.Options.AgentManagerOptions.TestLifecycleProbe; probe != nil {
		probe.NotifyLifecycle(runCtx, lifecycleprobe.Signal{Kind: lifecycleprobe.SelectedForkTransferReady, EventID: c.req.ForkEventID, SubscriberID: c.req.ForkRunID})
	}
	return c.finishLiveSelectedWork(transferred, cut)
}

func (c selectedContractForkLocalRuntimeContainer) selectedBarrierReconciler() (func(context.Context) error, error) {
	grant, err := c.attachment.runtime.generationGrant.Evidence()
	if err != nil {
		return nil, fmt.Errorf("load selected barrier recovery grant: %w", err)
	}
	owner, err := c.ports.deploymentFanOut.BindSelectedFanOutGrant(grant)
	if err != nil {
		return nil, fmt.Errorf("bind selected barrier recovery: %w", err)
	}
	barriers, ok := owner.(runtimepipeline.SelectedFanOutObligationOwner)
	if !ok {
		return nil, errors.New("selected fan-out owner lacks barrier reconciliation")
	}
	return func(ctx context.Context) error {
		return c.attachment.pipeline.ReconcileSelectedFanOutBarriers(ctx, barriers)
	}, nil
}

func (c selectedContractForkLocalRuntimeContainer) startSelectedServing(ctx context.Context) error {
	runtime := c.attachment.runtime
	executor, err := c.ports.fanOutExecutor(c.attachment.pipeline)
	if err != nil {
		return err
	}
	runtime.fanOutServing, err = startupownership.StartFanOutServing(ctx, runtime.generationGrant, c.req.Operation.selected, nil, executor)
	if err != nil {
		return fmt.Errorf("register selected fan-out serving: %w", err)
	}
	c.attachment.pipeline.InstallFanOutWorkNotifier(runtime.fanOutServing)
	if err := c.attachment.scheduler.ReleaseStartup(ctx); err != nil {
		return fmt.Errorf("release selected child wakeups: %w", err)
	}
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) reconcileRecoveredDeliveries(ctx context.Context, continuations *runtimedeliverycontinuation.Coordinator) error {
	if c.req.Prepared.recoveryFromExecutionID == "" {
		return nil
	}
	// An owed timer, join, or fan-out event can commit without an explicit
	// recovered input. Finish its pipeline handoff before moving deliveries.
	if err := c.recoverSelectedPipeline(ctx); err != nil {
		return fmt.Errorf("recover selected child event pipeline: %w", err)
	}
	process := c.req.Prepared.processOwner
	operation, err := startupownership.PreparedForkDeliveryReconcileOperation(ctx, process, c.ports.fork, c.preparation, c.authority, c.req.Prepared.recoveryFromExecutionID, c.attachment.deliveryAuthority)
	if err != nil {
		return err
	}
	if err := process.RunPreparedOperation(ctx, operation); err != nil {
		return fmt.Errorf("reconcile recovered selected child deliveries: %w", err)
	}
	if err := continuations.Synchronize(ctx); err != nil {
		return fmt.Errorf("synchronize recovered selected child deliveries: %w", err)
	}
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) recoverSelectedPipeline(ctx context.Context) error {
	bus := c.attachment.runtime.bus
	if c.attachment.liveHandoff == nil {
		return bus.RecoverSelectedRunPipelineToExhaustion(ctx, c.req.ForkRunID)
	}
	owed, err := c.ports.fork.ReadSelectedOwedAnchors(ctx, c.authority, c.selectedLiveOwedCut())
	if err != nil {
		return err
	}
	return bus.RecoverSelectedOwedPipelineToExhaustion(ctx, c.req.ForkRunID, owed)
}

type committedSelectedInput struct {
	ctx           context.Context
	prepared      runtimebus.PreparedPublish
	sourceEventID string
	cleanup       error
}

func (c selectedContractForkLocalRuntimeContainer) commitSelectedInputs() (inputs []committedSelectedInput, finalErr error) {
	req, attachment := c.req, c.attachment
	runCtx, bus := attachment.ctx, attachment.runtime.bus
	defer func() {
		if finalErr != nil {
			for _, input := range inputs {
				finalErr = errors.Join(finalErr, bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared))
			}
		}
	}()
	for _, sourceEvent := range attachment.selectedForkEventInputs {
		input, err := selectedSourceInput(req.Prepared, sourceEvent)
		if err != nil {
			return inputs, err
		}
		forkEventID := activityidentity.ForkLineageEventID(req.ForkRunID, sourceEvent.SourceEventID)
		evt, err := selectedContractForkEvent(req.SourceRunID, req.ForkRunID, forkEventID, sourceEvent, c.proof.ExecutionOwner)
		if err != nil {
			return inputs, err
		}
		attachment.guard.ExpectForkEvent(forkEventID, sourceEvent.SourceEventID)
		if sourceEvent.JoinContinuation.Present() {
			if err := attachment.guard.ExpectPublishedJoinDelivery(evt, sourceEvent.JoinRoute); err != nil {
				return inputs, err
			}
		}
		eventCtx, err := c.selectedSourcePublicationContext(
			runtimecorrelation.WithRuntimeLineageSubject(runCtx, forkEventID, sourceEvent.EventName), evt, sourceEvent)
		if err != nil {
			return inputs, err
		}
		if len(sourceEvent.ContinuedRecipientRoutes) != 0 {
			eventCtx, err = runtimebus.WithSelectedForkRecipientContexts(eventCtx, evt, sourceEvent.ContinuedRecipientRoutes)
			if err != nil {
				return inputs, err
			}
		}
		if req.Prepared.recoveryChildRunID != "" {
			admittedCtx, admitted, err := bus.AdmitSelectedForkPublishInput(eventCtx, evt, input)
			if err != nil {
				return inputs, err
			}
			eventCtx, evt = admittedCtx, admitted.Event()
			payload, bound := evt.PayloadAdmission()
			if !bound {
				return inputs, errors.New("selected recovery input lacks admitted schema evidence")
			}
			sourceEvent.Payload = evt.Payload()
			published, err := c.ports.replay.RequireSelectedForkInputPublished(eventCtx, c.authority, sourceEvent, payload.Binding(), pinrouting.CompileConnectGraph(req.Prepared.originalSource.Source).Plans()...)
			if err != nil {
				return inputs, fmt.Errorf("admit committed selected input recovery: %w", err)
			}
			if published {
				// The canonical recovery owners take up this committed event.
				continue
			}
		}
		prepared, err := bus.PrepareSelectedForkPublish(eventCtx, evt, input)
		if err != nil {
			c.failureDiagnostic.capture(forkEventID, sourceEvent.EventName)
			return inputs, fmt.Errorf("%s execute selected-contract fork event %s as %s: %w",
				runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
				sourceEvent.SourceEventID,
				forkEventID,
				err,
			)
		}
		lineage := runfork.RunForkSelectedContractExecutionLineage{
			ForkRunID:          req.ForkRunID,
			SourceRunID:        req.SourceRunID,
			SourceEventID:      sourceEvent.SourceEventID,
			ForkEventID:        forkEventID,
			EventName:          sourceEvent.EventName,
			SelectionAuthority: c.proof.ExecutionOwner,
			CreatedAt:          prepared.Event.CreatedAt(),
		}
		committed, commitErr := c.ports.replay.CommitSelectedForkEvent(eventCtx, prepared.SelectedForkCommitRequest(lineage))
		if committed.AppendOutcome == 0 && commitErr != nil {
			c.failureDiagnostic.capture(forkEventID, sourceEvent.EventName)
			return inputs, errors.Join(commitErr, bus.AbandonPreparedPublish(eventCtx, prepared))
		}
		if err := committed.Validate(); err != nil {
			return inputs, errors.Join(commitErr, err, bus.AbandonPreparedPublish(eventCtx, prepared))
		}
		committedPrepared, err := prepared.WithCommitOutcome(committed.AppendOutcome)
		if err != nil {
			return inputs, errors.Join(commitErr, err, bus.AbandonPreparedPublish(eventCtx, prepared))
		}
		committedPrepared = committedPrepared.WithCommittedDeliveryHandoffs(committed.DeliveryHandoffs)
		c.diagnostics.add(commitErr)
		inputs = append(inputs, committedSelectedInput{ctx: eventCtx, prepared: committedPrepared, sourceEventID: sourceEvent.SourceEventID, cleanup: commitErr})
	}
	return inputs, nil
}

func (c selectedContractForkLocalRuntimeContainer) dispatchCommittedInput(input committedSelectedInput) error {
	// Acknowledged evidence owns this exact handoff despite cleanup errors.
	if err := c.attachment.runtime.bus.DispatchPreparedPublish(input.ctx, input.prepared); err != nil {
		return errors.Join(input.cleanup, fmt.Errorf("%s dispatch committed selected-contract fork event %s as %s: %w",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, input.sourceEventID, input.prepared.Event.ID(), err))
	}
	if err := c.checkDispatchedNodes(input); err != nil {
		return errors.Join(input.cleanup, err)
	}
	if err := runtimepkg.NewRuntimeLogger(c.ports.logs, c.req.AgentRuntime.Options.ExecutionPosture, c.attachment.payloadAdmitter).Log(input.ctx, runtimepkg.RuntimeLogEntry{
		Level:     diaglog.LevelInfo,
		Message:   "Selected-contract fork event completed local dispatch",
		Component: "run_fork",
		Action:    "selected_contract_event_dispatched",
		EventID:   input.prepared.Event.ID(),
		EventType: string(input.prepared.Event.Type()),
		EntityID:  input.prepared.Event.EntityID(),
		Detail: map[string]any{
			"source_run_id":   c.req.SourceRunID,
			"source_event_id": input.sourceEventID,
		},
	}); err != nil {
		return fmt.Errorf("%s persist selected-contract fork event dispatch evidence %s: %w",
			runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner,
			input.prepared.Event.ID(),
			err,
		)
	}
	return nil
}

// A terminal pipeline receipt can hide a node failure from dispatch's return
// value. Check only this input's node routes before dispatching the next input.
func (c selectedContractForkLocalRuntimeContainer) checkDispatchedNodes(input committedSelectedInput) error {
	for _, route := range input.prepared.DeliveryRoutes() {
		if !route.Recipient.IsNode() {
			continue
		}
		id, err := runtimedelivery.DeliveryID(input.prepared.Event.ID(), route)
		if err != nil {
			return err
		}
		row, err := c.ports.busDurable.DeliveryLifecycle.Snapshot(input.ctx, id)
		if err != nil {
			return err
		}
		if row.EventID != input.prepared.Event.ID() || row.RunID != c.req.ForkRunID || !row.Authority.Equal(c.attachment.deliveryAuthority) {
			return fmt.Errorf("selected input has foreign node delivery %s", id)
		}
		if row.Status == runtimedelivery.StatusDeadLetter {
			if row.Failure == nil {
				return fmt.Errorf("owed node delivery %s lacks its terminal failure", id)
			}
			return runtimefailures.FromEnvelope(*row.Failure)
		}
	}
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) selectedSourcePublicationContext(ctx context.Context, event events.Event, source runfork.RunForkSelectedContractSourceEvent) (context.Context, error) {
	_, continuing, err := c.req.SourcePlan.FanOutPendingRecipientPartition(source.SourceEventID)
	if err != nil {
		return nil, err
	}
	_, request, err := c.req.SourcePlan.RequestPendingRecipientPartition(source.SourceEventID)
	if err != nil {
		return nil, err
	}
	namedContinuation := continuing || request || len(source.ContinuedRecipientRoutes) != 0 || len(source.ContinuedReplyRequests) != 0 || source.ContinuedReplyReturn != nil
	if !namedContinuation {
		required, err := c.ordinaryPublicationNeedsRecipientPlan(source)
		if err != nil || !required {
			return ctx, err
		}
	}
	for _, plan := range c.req.RecipientPlanning.RecipientPlanEvents {
		if plan.SourceEventID != source.SourceEventID || (!namedContinuation && len(plan.Recipients) == 0) {
			continue
		}
		ctx, err = runtimebus.WithSelectedForkRecipientPlan(ctx, event, plan.Recipients)
		if err != nil {
			return nil, err
		}
	}
	if len(source.ContinuedReplyRequests) != 0 {
		return runtimebus.WithSelectedForkRequestReplies(ctx, event, source.ContinuedReplyRequests)
	}
	if source.ContinuedReplyReturn != nil {
		return runtimebus.WithSelectedForkReplyReturn(ctx, event, *source.ContinuedReplyReturn)
	}
	return ctx, nil
}

func (c selectedContractForkLocalRuntimeContainer) ordinaryPublicationNeedsRecipientPlan(source runfork.RunForkSelectedContractSourceEvent) (bool, error) {
	if _, input := c.req.SourcePlan.ExecutionInputPublication(source.SourceEventID); input || source.JoinContinuation.Present() {
		return false, nil
	}
	if _, join := c.req.SourcePlan.HistoricalJoinPublication(source.SourceEventID); join {
		return false, nil
	}
	ancestors, err := c.req.SourcePlan.OrdinaryReplayAncestorCompletions(source.SourceEventID)
	if err != nil || len(ancestors) != 0 {
		return len(ancestors) != 0, err
	}
	var completed, unfinished bool
	for _, item := range c.req.SourcePlan.PendingWork {
		if item.EventID != source.SourceEventID || item.DeliveryID == "" || item.DeliveryRoute.Recipient.ID() == "" {
			continue
		}
		switch item.Classification {
		case runfork.RunForkPendingClassificationDeliveredCompleted:
			completed = true
		case runfork.RunForkPendingClassificationPending, runfork.RunForkPendingClassificationInProgress, runfork.RunForkPendingClassificationFailedRetryable:
			unfinished = true
		}
		if completed && unfinished {
			return true, nil
		}
	}
	return false, nil
}

func (c selectedContractForkLocalRuntimeContainer) awaitTerminalSettlement(ctx context.Context, failures <-chan error) error {
	// Idle is not terminal: a future deadline or reply may still owe work. The
	// existing execution heartbeat also observes the canonical run disposition.
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		availability, err := c.ports.fork.LoadRunBundleAvailability(ctx, c.req.ForkRunID)
		if err != nil {
			return err
		}
		state, err := runlifecycle.ParseState(availability.Status)
		if err != nil {
			return err
		}
		if state.Terminal() {
			timeout := c.req.AgentRuntime.Options.QuiescenceTimeout
			if timeout <= 0 {
				timeout = selectedContractAgentRuntimeDefaultQuiescenceTimeout
			}
			waitCtx, cancel := context.WithTimeout(ctx, timeout)
			err := c.attachment.runtime.WaitForQuiescence(waitCtx, c.attachment.runtime.bus)
			cancel()
			if err != nil {
				return err
			}
			if err := c.ports.runtimeExecution.RequireRunForkSelectedContractExecutionSettlement(ctx, c.authority, c.req.SourceEvents, c.req.LoadedSource.Source); err != nil {
				return err
			}
			// Manager self-release needs the still-current selected grant. The
			// other serving owners are joined after this serving goroutine exits.
			if manager := c.attachment.runtime.manager; manager != nil {
				if err := manager.Shutdown(); err != nil {
					return err
				}
				c.attachment.runtime.manager = nil
			}
			if err := c.Quiesce(ctx); err != nil {
				return err
			}
			return c.Close(ctx)
		}
		select {
		case <-ctx.Done():
			return nil
		case cause := <-failures:
			return fmt.Errorf("selected delivery continuation: %w", cause)
		case <-ticker.C:
		}
	}
}

func (c selectedContractForkLocalRuntimeContainer) admitSelectedDeploymentFeeds(ctx context.Context) error {
	if c.attachment.runtime.generationGrant == nil {
		return errors.New("selected serving requires the admitted runtime generation grant")
	}
	grant, err := c.attachment.runtime.generationGrant.Evidence()
	if err != nil {
		return fmt.Errorf("load selected generation grant: %w", err)
	}
	if err := grant.Validate(); err != nil {
		return fmt.Errorf("selected deployment grant: %w", err)
	}
	if grant.SelectedFork == nil || grant.SelectedFork.ForkRunID != c.req.ForkRunID || grant.State != startupownership.GrantAdmitted {
		return errors.New("selected deployment grant differs from the executing fork")
	}
	feeds, err := c.ports.deploymentFanOut.ListSelectedDeploymentFeeds(ctx, grant)
	if err != nil {
		return fmt.Errorf("list selected deployment feeds: %w", err)
	}
	pins, err := c.selectedDeploymentPinnedSources(ctx, feeds)
	if err != nil {
		return err
	}
	if err := validateSelectedDeploymentFeedAgreement(c.req.SourcePlan, selectedDeploymentFeedRequests(feeds), pins, c.req.ForkRunID, c.req.LoadedSource.SourceArtifactFact.BundleHash()); err != nil {
		return err
	}
	for _, feed := range feeds {
		c.attachment.initialFeedKeys = append(c.attachment.initialFeedKeys, feed.Request.Key)
	}
	return nil
}

func (c selectedContractForkLocalRuntimeContainer) selectedLiveOwedCut() runfork.SelectedLiveOwedCut {
	cut := runfork.SelectedLiveOwedCut{SourceEventIDs: c.req.SourceEvents, PredecessorID: c.req.Prepared.recoveryFromExecutionID, Source: c.req.LoadedSource.Source}
	for _, key := range c.attachment.initialFeedKeys {
		cut.FeedIDs = append(cut.FeedIDs, key.DeploymentFeedID)
	}
	return cut
}

func (c selectedContractForkLocalRuntimeContainer) awaitInitialDeploymentFeeds(ctx context.Context) error {
	if len(c.attachment.initialFeedKeys) == 0 {
		return nil
	}
	grant, err := c.attachment.runtime.generationGrant.Evidence()
	if err != nil {
		return err
	}
	timeout := c.req.AgentRuntime.Options.QuiescenceTimeout
	if timeout <= 0 {
		timeout = selectedContractAgentRuntimeDefaultQuiescenceTimeout
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	resetWait := func() {
		wait, cancel = context.WithTimeout(ctx, timeout)
	}
	defer func() { cancel() }()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	op := c.req.Operation
	for {
		if op.runPause() != nil {
			cancel()
			if err := op.waitForRunContinue(ctx); err != nil {
				return err
			}
			resetWait()
		}
		feeds, err := c.ports.deploymentFanOut.ListSelectedDeploymentFeeds(wait, grant)
		if err != nil {
			return err
		}
		pending, err := countOpenInitialDeploymentFeeds(c.attachment.initialFeedKeys, feeds)
		if err != nil {
			return err
		}
		if pending == 0 {
			return nil
		}
		select {
		case <-wait.Done():
			if wait.Err() == context.DeadlineExceeded && op.runPause() != nil {
				continue
			}
			return fmt.Errorf("selected deployment feed handoff still owes %d initial feeds: %w", pending, wait.Err())
		case <-ticker.C:
		}
	}
}

func countOpenInitialDeploymentFeeds(keys []fanoutobligation.IntentKey, feeds []fanoutobligation.Intent) (int, error) {
	states := make(map[fanoutobligation.IntentKey]fanoutobligation.Intent, len(feeds))
	for _, feed := range feeds {
		states[feed.Request.Key] = feed
	}
	pending := 0
	for _, key := range keys {
		feed, found := states[key]
		if !found {
			return 0, errors.New("selected deployment feed disappeared before handoff")
		}
		switch feed.Status {
		case fanoutobligation.StatusClosed:
			if feed.Cursor != feed.Request.Cardinality {
				return 0, errors.New("selected deployment feed closed before its exact cardinality")
			}
		case fanoutobligation.StatusOpen:
			pending++
		default:
			return 0, fmt.Errorf("selected deployment feed cannot hand off in state %s", feed.Status)
		}
	}
	return pending, nil
}

func (c selectedContractForkLocalRuntimeContainer) selectedDeploymentPinnedSources(ctx context.Context, feeds []fanoutobligation.Intent) ([]durabledata.PinnedSource, error) {
	sources := make([]durabledata.PinnedSource, 0, len(c.req.DataPins))
	for _, pin := range c.req.DataPins {
		if err := pin.Validate(); err != nil {
			return nil, fmt.Errorf("selected deployment child pin: %w", err)
		}
		if pin.RunID != c.req.ForkRunID {
			return nil, errors.New("selected deployment pin belongs to another child")
		}
	}
	for _, feed := range feeds {
		if feed.Request.Deployment == nil || feed.Request.Key.RunID != c.req.ForkRunID {
			return nil, errors.New("selected deployment requires its native child feed")
		}
		source, err := c.ports.deploymentFanOut.LoadFeedSource(ctx, c.req.ForkRunID, c.req.LoadedSource.SourceArtifactFact.BundleHash(), feed.Request.Key.DeploymentFeedID, feed.Source.Declaration)
		if err != nil {
			return nil, fmt.Errorf("load selected deployment child pin: %w", err)
		}
		if source.Declaration != feed.Source.Declaration || source.VersionID != feed.Source.VersionID || source.SchemaDigest != feed.Request.Deployment.SchemaDigest {
			return nil, errors.New("selected deployment source differs from native child pin")
		}
		sources = append(sources, source)
	}
	for _, pin := range c.req.DataPins {
		matched := false
		for _, source := range sources {
			matched = matched || pin.Declaration == source.Declaration && pin.VersionID == source.VersionID && pin.SchemaDigest == source.SchemaDigest
		}
		if !matched {
			return nil, errors.New("selected deployment lost its exact native child pin")
		}
	}
	return sources, nil
}

func selectedDeploymentFeedRequests(feeds []fanoutobligation.Intent) []fanoutobligation.IntentRequest {
	requests := make([]fanoutobligation.IntentRequest, 0, len(feeds))
	for _, feed := range feeds {
		requests = append(requests, feed.Request)
	}
	return requests
}

func validateSelectedDeploymentFeedAgreement(plan runfork.RunForkPlan, feeds []fanoutobligation.IntentRequest, pins []durabledata.PinnedSource, forkRunID, bundleHash string) error {
	inherited, err := selectedDeploymentSourceDeclarations(plan)
	if err != nil {
		return err
	}
	expected, err := selectedDeploymentChildPins(pins)
	if err != nil {
		return err
	}
	for declaration, count := range inherited {
		present := 0
		for _, pin := range expected {
			if pin.Declaration == declaration {
				present++
			}
		}
		if present < count {
			return errors.New("selected deployment is missing an inherited child pin")
		}
	}
	if len(expected) > 0 {
		if err := plan.ForkPoint.Validate(); err != nil {
			return fmt.Errorf("selected deployment child pins require an exact source revision: %w", err)
		}
	}
	if len(feeds) != len(expected) {
		return fmt.Errorf("selected fork has %d deployment feeds, native child pins require %d", len(feeds), len(expected))
	}
	seen := make(map[string]struct{}, len(feeds))
	for _, feed := range feeds {
		if err := feed.Validate(); err != nil {
			return fmt.Errorf("selected deployment feed: %w", err)
		}
		if feed.Key.RunID != forkRunID || feed.Deployment == nil || feed.Deployment.BundleHash != bundleHash {
			return errors.New("selected deployment feed differs from its fork or bundle")
		}
		declaration := feed.Deployment.Declaration
		key := declaration.Key() + "\x00" + feed.Key.DeploymentFeedID
		pin, ok := expected[key]
		if !ok {
			key = declaration.Key() + "\x00"
			pin, ok = expected[key]
		}
		if !ok {
			return errors.New("selected fork has a deployment feed absent from its native child pins")
		}
		if feed.Deployment.VersionID != pin.VersionID || feed.Deployment.SchemaDigest != pin.SchemaDigest || feed.Cardinality != pin.RowCount {
			return errors.New("selected deployment feed differs from its exact child pin metadata")
		}
		if _, duplicate := seen[key]; duplicate {
			return errors.New("selected fork has duplicate deployment feed declarations")
		}
		seen[key] = struct{}{}
	}
	return nil
}

func selectedDeploymentChildPins(pins []durabledata.PinnedSource) (map[string]durabledata.PinnedSource, error) {
	expected := make(map[string]durabledata.PinnedSource, len(pins))
	for _, pin := range pins {
		if err := pin.Declaration.Validate(); err != nil {
			return nil, err
		}
		if err := pin.VersionID.Validate(); err != nil {
			return nil, err
		}
		if err := pin.SchemaDigest.Validate(); err != nil {
			return nil, err
		}
		if pin.RowCount < 0 {
			return nil, errors.New("selected deployment pin has negative cardinality")
		}
		key := pin.Declaration.Key() + "\x00" + pin.PublicationID
		if _, duplicate := expected[key]; duplicate {
			return nil, errors.New("selected deployment has duplicate child pins")
		}
		expected[key] = pin
	}
	return expected, nil
}

func selectedDeploymentSourceDeclarations(plan runfork.RunForkPlan) (map[durabledata.DeclarationRef]int, error) {
	expected := make(map[durabledata.DeclarationRef]int)
	seen := make(map[fanoutobligation.IntentKey]bool)
	for _, obligation := range plan.FanOutObligations {
		request := obligation.Intent.Request
		if request.Deployment == nil {
			continue
		}
		if err := request.Validate(); err != nil {
			return nil, fmt.Errorf("fixed-revision deployment feed: %w", err)
		}
		if request.Key.RunID != plan.SourceRunID {
			return nil, errors.New("fixed-revision deployment feed belongs to another source run")
		}
		if seen[request.Key] {
			return nil, errors.New("fixed revision repeats a deployment feed identity")
		}
		seen[request.Key] = true
		declaration := request.Deployment.Declaration
		expected[declaration]++
	}
	if len(expected) > 0 {
		if err := plan.ForkPoint.Validate(); err != nil {
			return nil, fmt.Errorf("selected deployment feeds require an exact fixed source revision: %w", err)
		}
	}
	return expected, nil
}

func projectSelectedContractSourceEvents(
	sourceRunID string,
	root semanticview.RootExecutionCoordinate,
	eventsIn []runfork.RunForkSelectedContractSourceEvent,
) ([]runfork.RunForkSelectedContractSourceEvent, selectedContractWorkflowProjection, error) {
	projection := selectedContractWorkflowProjection{
		root: root, sourceEvents: make(map[string]struct{}, len(eventsIn)),
	}
	if err := projection.requireChildRun(root.RunID()); err != nil {
		return nil, selectedContractWorkflowProjection{}, err
	}
	out := append([]runfork.RunForkSelectedContractSourceEvent(nil), eventsIn...)
	for index := range out {
		projected, err := runfork.ProjectSelectedContractSourceEvent(sourceRunID, root.RunID(), out[index])
		if err != nil {
			return nil, selectedContractWorkflowProjection{}, err
		}
		if _, duplicate := projection.sourceEvents[projected.SourceEventID]; duplicate {
			return nil, selectedContractWorkflowProjection{}, fmt.Errorf("selected-contract source event %s is duplicated", projected.SourceEventID)
		}
		projection.sourceEvents[projected.SourceEventID] = struct{}{}
		out[index] = projected
	}
	return out, projection, nil
}

func (c selectedContractForkLocalRuntimeContainer) Quiesce(ctx context.Context) error {
	return c.settle(context.WithoutCancel(ctx), startupownership.PreparedForkQuiesce, nil, 0)
}

func (c selectedContractForkLocalRuntimeContainer) activate(ctx context.Context, request runfork.RunForkSelectedContractExecutionActivateRequest) (result runfork.RunForkActivation, err error) {
	if c.req.Prepared == nil || c.req.Prepared.processOwner == nil {
		return result, errors.New("selected activation requires its retained preparation process")
	}
	process := c.req.Prepared.processOwner
	operation, err := startupownership.PreparedForkActivateOperation(ctx, process, c.ports.fork, c.preparation, c.authority, request, &result)
	if err != nil {
		return result, err
	}
	err = process.RunPreparedOperation(ctx, operation)
	return result, err
}

func (c selectedContractForkLocalRuntimeContainer) Close(ctx context.Context) error {
	acknowledged, err := c.closeAcknowledged(ctx)
	if acknowledged {
		return nil
	}
	return err
}

func (c selectedContractForkLocalRuntimeContainer) closeAcknowledged(ctx context.Context) (bool, error) {
	cleanupCtx, err := c.req.Prepared.cleanupContext()
	if err != nil {
		return false, errors.Join(errors.New("selected execution close remains unacknowledged"), err)
	}
	cleanupCtx = c.failureDispositionContext(cleanupCtx)
	acknowledged, err := c.settleAcknowledged(cleanupCtx, startupownership.PreparedForkClose, nil, 0)
	if !acknowledged {
		return false, errors.Join(errors.New("selected execution close remains unacknowledged"), err)
	}
	c.diagnostics.add(err)
	return true, err
}

func (c selectedContractForkLocalRuntimeContainer) Fail(ctx context.Context, cause error) (bool, error) {
	if errors.Is(cause, worklifetime.ErrRetired) || errors.Is(context.Cause(ctx), worklifetime.ErrRetired) {
		// The process owner already withdrew execution. Startup recovery must
		// fence this generation and its open claims before issuing a successor.
		return false, fmt.Errorf("selected predecessor awaits fenced recovery: %w", worklifetime.ErrRetired)
	}
	return c.failJoined(ctx, cause)
}

func (c selectedContractForkLocalRuntimeContainer) failJoined(ctx context.Context, cause error) (bool, error) {
	failure := runtimefailures.FromError(cause, runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, "execute")
	raw, err := json.Marshal(failure.Failure)
	if err != nil {
		return false, err
	}
	if err := c.settle(context.WithoutCancel(ctx), startupownership.PreparedForkFail, raw, 0); err != nil {
		return false, err
	}
	return c.closeAcknowledged(ctx)
}

func (c selectedContractForkLocalRuntimeContainer) FailActivated(ctx context.Context, cause error) (acknowledged, unclassified bool, err error) {
	failure := runtimefailures.FromError(cause, runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, "execute")
	raw, err := json.Marshal(failure.Failure)
	if err != nil {
		return false, false, err
	}
	acknowledged, err = c.settleAcknowledged(context.WithoutCancel(ctx), startupownership.PreparedForkFailActivated, raw, 0)
	return acknowledged, failure.Failure.Class == runtimefailures.ClassInternalFailure && failure.Failure.Detail.Code == "unclassified_runtime_error", err
}

func (c selectedContractForkLocalRuntimeContainer) failureDispositionContext(ctx context.Context) context.Context {
	// Disposition retains preparation's process work, not the retired serving
	// occurrence. Semantic attribution still belongs to the exact selected child.
	fact := c.req.LoadedSource.SourceArtifactFact
	ctx = runtimecorrelation.WithSourceArtifactFact(ctx, fact)
	ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(c.runtimeInstanceID, fact.BundleHash()))
	ctx = selectedContractRuntimeContainerLineageContext(ctx, c.proof)
	return runtimeeffects.WithAuthority(ctx, c.authority)
}

func (c selectedContractForkLocalRuntimeContainer) settle(ctx context.Context, kind startupownership.PreparedForkSettlementKind, failure json.RawMessage, lease time.Duration) error {
	_, err := c.settleAcknowledged(ctx, kind, failure, lease)
	return err
}

func (c selectedContractForkLocalRuntimeContainer) settleAcknowledged(ctx context.Context, kind startupownership.PreparedForkSettlementKind, failure json.RawMessage, lease time.Duration) (bool, error) {
	if c.req.Prepared == nil || c.req.Prepared.processOwner == nil {
		return false, errors.New("selected settlement requires its retained preparation process")
	}
	process := c.req.Prepared.processOwner
	var acknowledged bool
	operation, err := startupownership.PreparedForkSettlementOperation(ctx, process, c.ports.runtimeExecution, c.preparation, c.authority, kind, failure, lease, &acknowledged)
	if err != nil {
		return false, err
	}
	err = process.RunPreparedOperation(ctx, operation)
	return acknowledged, err
}

type selectedContractRuntimeContainerLoggerHook struct {
	logger *runtimepkg.RuntimeLogger
}

func (h selectedContractRuntimeContainerLoggerHook) ProjectLifecycleDiagnostic(ctx context.Context, item diaglog.LifecycleDiagnostic) error {
	return h.logger.ProjectLifecycleDiagnostic(ctx, item)
}

func selectedContractRuntimeContainerLogger(persistence runtimepkg.RuntimeLogPersistence, posture executionposture.Posture, payloadAdmitter runtimebus.PayloadAdmitter) runtimebus.LoggerHook {
	if persistence == nil {
		return nil
	}
	return selectedContractRuntimeContainerLoggerHook{logger: runtimepkg.NewRuntimeLogger(persistence, posture, payloadAdmitter)}
}

func (h selectedContractRuntimeContainerLoggerHook) Log(ctx context.Context, level diaglog.Level, message, component, action, eventID, eventType, agentID, entityID, sessionID string, correlation map[string]string, detail any, failure *runtimefailures.Envelope, durationUS int) error {
	if h.logger == nil {
		return nil
	}
	return h.logger.Log(ctx, runtimepkg.RuntimeLogEntry{
		Level:       level,
		Message:     message,
		Component:   component,
		Action:      action,
		EventID:     eventID,
		EventType:   eventType,
		AgentID:     agentID,
		EntityID:    strings.TrimSpace(entityID),
		SessionID:   sessionID,
		Correlation: correlation,
		Detail:      detail,
		Failure:     runtimefailures.CloneEnvelope(failure),
		DurationUS:  durationUS,
	})
}

func selectedContractRuntimeContainerLineageContext(ctx context.Context, proof SelectedContractForkLocalRuntimeContainer) context.Context {
	ctx = runtimecorrelation.WithRunID(ctx, proof.ForkRunID)
	return runtimecorrelation.WithRuntimeLineage(ctx, selectedContractRuntimeContainerLineage(proof))
}

func selectedContractRuntimeContainerLineage(proof SelectedContractForkLocalRuntimeContainer) runtimecorrelation.RuntimeLineage {
	return runtimecorrelation.RuntimeLineage{
		Owner:               proof.TypedRuntimeLineageOwner,
		RunID:               proof.ForkRunID,
		RowCategory:         runtimecorrelation.RuntimeLineageRowCategoryRuntimeContainer,
		SelectedForkOwner:   proof.Owner,
		Classification:      runtimecorrelation.RuntimeLineageClassificationForkLocal,
		SelectedForkContext: true,
	}
}

func selectedContractRuntimeContainerExecutionOwner(owner string) string {
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return runfork.RunForkSelectedContractExecutionOwner
	}
	return owner
}

func validateSelectedContractRuntimeContainerExecutionOwner(owner string) error {
	switch strings.TrimSpace(owner) {
	case runfork.RunForkSelectedContractExecutionOwner, runfork.RunForkHistoricalReplayContractSwapBootResumeOwner:
		return nil
	default:
		return fmt.Errorf("%s cannot execute for owner %q", runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, owner)
	}
}

func requireSelectedContractRuntimeContainerUUID(name, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("%s requires %s", runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, name)
	}
	if _, err := uuid.Parse(value); err != nil {
		return "", fmt.Errorf("%s requires %s to be a UUID: %w", runfork.RunForkSelectedContractForkLocalRuntimeContainerOwner, name, err)
	}
	return value, nil
}

func validateSelectedContractRuntimeContainerForkPoint(plan runfork.RunForkPlan, admission runfork.RunForkSelectedContractExecutionAdmission, sourceRunID, forkRunID, forkEventID string) (runfork.RunForkPoint, error) {
	point := plan.ForkPoint
	if err := point.Validate(); err != nil {
		return runfork.RunForkPoint{}, fmt.Errorf("selected-contract runtime container fork point: %w", err)
	}
	if plan.SourceRunID != sourceRunID || admission.SourceRunID != sourceRunID || admission.ForkRunID != forkRunID ||
		admission.ForkPoint.Kind != point.Kind || admission.ForkPoint.Revision != point.Revision ||
		admission.ForkPoint.EventID != point.EventID || admission.ForkEventID != point.EventID || forkEventID != point.EventID {
		return runfork.RunForkPoint{}, errors.New("selected-contract runtime container fork point differs from admitted fixed revision")
	}
	return point, nil
}

func normalizeSelectedContractRuntimeContainerSourceEvents(values []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func selectedContractRuntimeContainerInvalidPaths() []runfork.RunForkSelectedContractExecutionBoundary {
	return []runfork.RunForkSelectedContractExecutionBoundary{
		{
			Concept:     "source_row_copy_as_execution_truth",
			Disposition: runfork.RunForkSelectedContractDispositionInvalid,
			Reason:      "source events, deliveries, outcomes, routes, sessions, turns, audits, and runtime diagnostics remain lineage/blocker evidence; the container mints fresh fork-local runtime rows",
		},
		{
			Concept:     "eventbus_descriptor_as_semantic_owner",
			Disposition: runfork.RunForkSelectedContractDispositionInvalid,
			Reason:      "EventBus runtime descriptors are in-memory container evidence only and must not become selected-fork authority outside the container",
		},
		{
			Concept:     "normal_agent_manager_state_as_selected_fork_truth",
			Disposition: runfork.RunForkSelectedContractDispositionInvalid,
			Reason:      "selected-fork agents are ephemeral fork-local handlers and must not persist ordinary current-runtime agent rows as selected-fork truth",
		},
		{
			Concept:     "readiness_or_operator_output_authorizes_runtime",
			Disposition: runfork.RunForkSelectedContractDispositionInvalid,
			Reason:      "readiness JSON, CLI, API, dashboard, and Builder are consumers only and cannot own runtime-container semantics",
		},
	}
}

func selectedContractRuntimeContainerSplitSiblings() []runfork.RunForkSelectedContractExecutionBoundary {
	return []runfork.RunForkSelectedContractExecutionBoundary{
		{
			Concept:     "restart_recovery",
			Disposition: runfork.RunForkSelectedContractDispositionBlockedSibling,
			Owner:       runfork.RunForkHistoricalReplayExecutionAdmissionOwner,
			Reason:      "the live selected-fork runtime container is not restart/recovery ownership",
		},
		{
			Concept:     "sessions_turns_audits",
			Disposition: runfork.RunForkSelectedContractDispositionBlockedSibling,
			Reason:      "historical conversation reconstruction remains split; fresh fork-local rows may only come from normal selected-fork execution",
		},
		{
			Concept:     "non_agent_delivery_replay",
			Disposition: runfork.RunForkSelectedContractDispositionBlockedSibling,
			Owner:       runfork.RunForkHistoricalReplayExecutionAdmissionOwner,
			Reason:      "node/system/platform delivery replay needs separate handler/idempotency/recovery ownership",
		},
	}
}
