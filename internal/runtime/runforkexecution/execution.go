package runforkexecution

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/genericschedule"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type SelectedContractExecutionRequest struct {
	ForkOperation           *runfork.ForkOperationRequest
	Recovery                *runfork.SelectedForkRecoveryResult
	SourceRunID             string
	At                      string
	AtStart                 bool
	ExpectedBundleHash      string
	SourceArtifactFact      runtimecorrelation.SourceArtifactFact
	EffectiveSourceIdentity scenarioexecution.EffectiveSourceIdentity
	LiveRuntime             *runtimepkg.Runtime
	AcquireLiveRuntime      func(context.Context, sourceartifact.RootAdmissionReference) (*runtimepkg.RuntimeContextUse, error)
	LiveContexts            *runtimepkg.RuntimeContextManager
	LiveRuns                runlifecycle.LiveRunReader
	liveSelectionHeld       bool
	requirePausedSource     bool
	fixedPoint              *runfork.RunForkPoint
	DataPinOverrides        []durabledata.ExplicitPin

	Owner             SelectedContractExecutionOwner
	SourceLoader      SelectedContractSourceLoader
	ContractSelection runfork.RunForkContractSelection
	AgentRuntime      SelectedContractAgentRuntimeOptions
}

type SelectedContractExecutionForkEvent struct {
	SourceEventID string `json:"source_event_id"`
	ForkEventID   string `json:"fork_event_id"`
	EventName     string `json:"event_name"`
}

type SelectedContractExecutionResult struct {
	Owner                              string                                             `json:"owner"`
	Materialization                    runfork.RunForkMaterialization                     `json:"materialization"`
	Activation                         runfork.RunForkActivation                          `json:"activation"`
	SelectedContractExecutionAdmission *runfork.RunForkSelectedContractExecutionAdmission `json:"selected_contract_execution_admission,omitempty"`
	AgentRuntimeMaterialization        *SelectedContractAgentRuntimeMaterialization       `json:"selected_agent_runtime_materialization,omitempty"`
	ForkLocalRuntimeContainer          *SelectedContractForkLocalRuntimeContainer         `json:"fork_local_runtime_container,omitempty"`
	ExecutedEventCount                 int                                                `json:"executed_event_count"`
	ForkEvents                         []SelectedContractExecutionForkEvent               `json:"fork_events,omitempty"`
	RefusedBeforePause                 bool                                               `json:"-"`
	liveReconciliationAttempted        bool
	handoffUnacknowledged              bool
	failureContainer                   *selectedContractForkLocalRuntimeContainer
	reconcilePredecessor               func() error
	releaseLatePredecessor             func() error
}

// ResumeRecoveredSelectedFork re-enters the selected execution sequence
// from one durable child and predecessor, never from a new fork materialization.
func (o SelectedContractExecutionOwner) ResumeRecoveredSelectedFork(ctx context.Context, recovered runfork.SelectedForkRecoveryResult, request SelectedContractExecutionRequest) (SelectedContractExecutionResult, error) {
	return o.resumeRecoveredSelectedFork(ctx, recovered, request, nil)
}

func (o SelectedContractExecutionOwner) resumeRecoveredSelectedFork(ctx context.Context, recovered runfork.SelectedForkRecoveryResult, request SelectedContractExecutionRequest, reserved *selectedContractOperation) (SelectedContractExecutionResult, error) {
	if recovered.Disposition != runfork.SelectedForkRecoveryResume && recovered.Disposition != runfork.SelectedForkRecoveryActivate {
		return SelectedContractExecutionResult{}, errors.New("selected resume requires unfinished recovery evidence")
	}
	admitted, err := o.admitSelectedRecovery(ctx, recovered, request)
	if err != nil {
		return SelectedContractExecutionResult{}, err
	}
	if admitted.action != selectedRecoveryResume && admitted.action != selectedRecoveryActivate {
		return SelectedContractExecutionResult{}, errors.New("selected resume received non-executable action")
	}
	admitted.request.Recovery = &recovered
	return executeSelectedContractRunFork(ctx, admitted.request, reserved)
}

func ExecuteSelectedContractRunFork(ctx context.Context, req SelectedContractExecutionRequest) (out SelectedContractExecutionResult, finalErr error) {
	return executeSelectedContractRunFork(ctx, req, nil)
}

func executeSelectedContractRunFork(ctx context.Context, req SelectedContractExecutionRequest, reserved *selectedContractOperation) (out SelectedContractExecutionResult, finalErr error) {
	if req.Recovery == nil && req.ForkOperation != nil {
		result, found, err := req.Owner.replaySelectedForkOperation(ctx, req, nil)
		if found || err != nil {
			return result, err
		}
	}
	prepared, err := req.Owner.prepareWithOperation(ctx, req, reserved)
	if err != nil {
		return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner, RefusedBeforePause: req.Recovery == nil}, err
	}
	finishOrchestration, err := req.Owner.beginSelectedOrchestration(prepared)
	if err != nil {
		return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner}, errors.Join(err, req.Owner.completePreparation(prepared))
	}
	finishOrchestration = sync.OnceFunc(finishOrchestration)
	defer finishOrchestration()
	liveTarget := req.LiveRuntime != nil || req.AcquireLiveRuntime != nil
	if err := admitSelectedRunForkFrontier(prepared.plan, prepared.frontier, liveTarget); err != nil {
		return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner, RefusedBeforePause: req.Recovery == nil}, errors.Join(err, req.Owner.completePreparation(prepared))
	}
	if liveTarget {
		result, err := executePreparedLiveFork(ctx, req, &prepared)
		if replay := isolatedSelectedForkOperationReplay(err); replay != nil {
			req.ForkOperation = prepared.forkOperation
			return req.Owner.continueElectedSelectedForkOperation(ctx, req, replay)
		}
		return result, err
	}
	out, finalErr = executePreparedSelectedContractRunFork(ctx, req, prepared)
	finalErr = finishPreparedSelectedFork(req, prepared, &out, finalErr)
	return out, finalErr
}

func prepareSelectedMaterialization(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork) (runfork.RunForkMaterialization, bool, error) {
	if req.Recovery != nil {
		materialization, err := req.Owner.resumePrepared(ctx, prepared, *req.Recovery)
		return materialization, err == nil, err
	}
	live := req.LiveRuntime != nil || req.AcquireLiveRuntime != nil
	return req.Owner.materializePreparedWithSourceStatus(ctx, prepared, live && req.requirePausedSource)
}

func executePreparedSelectedContractRunFork(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork) (out SelectedContractExecutionResult, finalErr error) {
	callerContext := ctx
	var err error
	ports, operation, loadedSource := req.Owner.ports, prepared.operation, prepared.loadedSource
	forkOperation := prepared.forkOperation
	plan, frontier, routeAdmission := prepared.plan, prepared.frontier, prepared.routeAdmission
	routeTopology, model := prepared.routeTopology, prepared.model
	agentRuntime := prepared.agentRuntime
	deferredWorkAdmission := prepared.deferredWorkAdmission
	sourceEventIDs := selectedContractExecutionFrontierEventIDs(frontier.FrontierEvents)
	materialization, acknowledged, materializationDiagnostic := prepareSelectedMaterialization(operation.PreparationContext(), req, prepared)
	if !acknowledged {
		if materialization.ForkRunID != "" {
			return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner, Materialization: materialization}, materializationDiagnostic
		}
		return continueUnacknowledgedSelectedMaterialization(callerContext, req, prepared, materializationDiagnostic)
	}
	defer func() {
		if !out.Activation.Activated {
			finalErr = errors.Join(finalErr, materializationDiagnostic)
		}
	}()
	ctx = operation.Context()
	fresh := req.Recovery == nil && forkOperation != nil
	cleanup := func(err error) error {
		if fresh {
			return runfork.MarkForkFailureSeat(err, runfork.ForkPrepareChild)
		}
		return prepared.cleanupExecutionFailure(ctx, ports.fork, materialization.ForkRunID, forkOperation, err)
	}
	agentRuntime, err = agentRuntime.bindRun(materialization.ForkRunID, materialization.AgentTopologies)
	if err != nil {
		return SelectedContractExecutionResult{
			Owner: runfork.RunForkSelectedContractExecutionOwner, Materialization: materialization,
			AgentRuntimeMaterialization: &agentRuntime.Proof,
		}, cleanup(err)
	}
	if _, err := RequireSelectedContractAgentDeliveryMaterialization(ctx, SelectedContractAgentDeliveryMaterializationRequest{
		RunID:             materialization.ForkRunID,
		RecipientPlanning: *model.RecipientPlanning,
		AgentRuntime:      agentRuntime.Proof,
	}); err != nil {
		return SelectedContractExecutionResult{
			Owner: runfork.RunForkSelectedContractExecutionOwner, Materialization: materialization,
			AgentRuntimeMaterialization: &agentRuntime.Proof,
		}, cleanup(err)
	}
	admission, err := BuildSelectedContractExecutionAdmission(ctx, SelectedContractExecutionAdmissionRequest{
		ForkRunID:             materialization.ForkRunID,
		SourceRunID:           plan.SourceRunID,
		SourceArtifactFact:    loadedSource.SourceArtifactFact,
		BindingReader:         ports.fork,
		LoadedSource:          loadedSource,
		FrontierAdmission:     frontier,
		RouteAdmission:        routeAdmission,
		RouteTopology:         routeTopology,
		ExecutionModel:        model,
		DeferredWorkAdmission: deferredWorkAdmission,
	})
	if err != nil {
		return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner, Materialization: materialization}, cleanup(err)
	}
	container, err := buildSelectedContractForkLocalRuntimeContainer(ctx, publishSelectedContractForkEventsRequest{
		OriginalLoopCarriage:  prepared.originalLoopCarriage,
		OriginalRootAdmission: prepared.originalSource.RootedSource.Admission(),
		Prepared:              prepared,
		Operation:             operation,
		Owner:                 req.Owner,
		Admission:             admission,
		LoadedSource:          loadedSource,
		RecipientPlanning:     *model.RecipientPlanning,
		AgentRuntime:          agentRuntime,
		SourceRunID:           plan.SourceRunID,
		ForkRunID:             materialization.ForkRunID,
		DataPins:              materialization.DataPins,
		ForkEventID:           plan.ForkPoint.EventID,
		SourceEvents:          sourceEventIDs,
		ExecutionOwner:        runfork.RunForkSelectedContractExecutionOwner,
		DeferredWorkAdmission: deferredWorkAdmission,
		SourcePlan:            plan,
	})
	result := SelectedContractExecutionResult{
		Owner:                              runfork.RunForkSelectedContractExecutionOwner,
		Materialization:                    materialization,
		SelectedContractExecutionAdmission: &admission,
		AgentRuntimeMaterialization:        &agentRuntime.Proof,
	}
	if fresh && container.authority.Valid() {
		result.failureContainer = &container
	}
	ctx = operation.Context()
	containerProof := container.Proof()
	if containerProof.RuntimeExecutionID != "" {
		result.ForkLocalRuntimeContainer = &containerProof
	}
	if err != nil {
		if container.authority.Valid() {
			return result, err
		}
		return result, cleanup(err)
	}
	if err := container.PrepareAttachment(ctx); err != nil {
		if fresh {
			return result, runfork.MarkForkFailureSeat(err, runfork.ForkAttachChild)
		}
		acknowledged, authorityErr := container.Fail(ctx, err)
		err = errors.Join(err, authorityErr)
		if acknowledged {
			err = prepared.cleanupExecutionFailure(ctx, ports.fork, materialization.ForkRunID, forkOperation, err)
		}
		return result, err
	}
	return container.activateOrRestore(prepared, req, result, materializationDiagnostic)
}

func (container selectedContractForkLocalRuntimeContainer) activateOrRestore(prepared *PreparedSelectedFork, req SelectedContractExecutionRequest, result SelectedContractExecutionResult, materializationDiagnostic error) (SelectedContractExecutionResult, error) {
	if req.Recovery != nil {
		committed, activated, err := req.Recovery.ActivatedResult()
		if err != nil {
			return result, err
		}
		if activated {
			if committed.ForkRunStatus == runfork.RunForkLiveStatus {
				container.attachment.liveHandoff = req.LiveContexts
			}
			result.Activation = runfork.RunForkActivation{
				SourceRunID: committed.SourceRunID, ForkRunID: committed.ForkRunID,
				ForkRunStatus: committed.ForkRunStatus, SourceRunStatus: committed.SourceRunStatus,
				ForkPoint: committed.ForkPoint, Activated: true, SourceFrozen: committed.SourceFrozen,
				SelectedContractBinding: result.Materialization.SelectedContractBinding,
			}
			result.ExecutedEventCount = committed.ExecutedEventCount
			container.RetainActivated(prepared, materializationDiagnostic)
			return result, nil
		}
	}
	return container.activatePrepared(prepared, req, result, materializationDiagnostic)
}

func continueUnacknowledgedSelectedMaterialization(ctx context.Context, req SelectedContractExecutionRequest, prepared *PreparedSelectedFork, diagnostic error) (SelectedContractExecutionResult, error) {
	if req.Recovery == nil && prepared.forkOperation != nil {
		if replay := isolatedSelectedForkOperationReplay(diagnostic); replay != nil {
			if cleanupErr := req.Owner.disposePreparation(prepared); cleanupErr != nil {
				return SelectedContractExecutionResult{}, errors.Join(diagnostic, cleanupErr)
			}
			if req.LiveRuntime != nil || req.AcquireLiveRuntime != nil {
				return SelectedContractExecutionResult{}, diagnostic
			}
			req.ForkOperation = prepared.forkOperation
			return req.Owner.continueElectedSelectedForkOperation(ctx, req, replay)
		}
	}
	return SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner}, errors.Join(diagnostic, req.Owner.disposePreparation(prepared))
}

func validateSelectedContractExecutionFrontierForMutation(frontier runfork.RunForkContractFrontierAdmission) error {
	for _, blocker := range frontier.UnsupportedBlockers {
		code := strings.TrimSpace(blocker.Code)
		switch code {
		case "", runfork.RunForkBlockerContractFrontierExecutionUnsupported:
			continue
		case runfork.RunForkBlockerContractFrontierRouteUnresolved:
			return runtimefailures.New(runtimefailures.ClassTargetUnreachable, code,
				"selected-contract-run-fork", "admit-frontier", map[string]any{"owner": frontier.Owner})
		default:
			if msg := strings.TrimSpace(blocker.Message); msg != "" {
				return fmt.Errorf("%s: %s", code, msg)
			}
			return fmt.Errorf("%s", code)
		}
	}
	return nil
}

func admitSelectedRunForkFrontier(plan runfork.RunForkPlan, frontier runfork.RunForkContractFrontierAdmission, liveTarget bool) error {
	if frontier.FrontierEventCount > 0 {
		return nil
	}
	if plan.ForkPoint.Kind == runfork.RunForkPointRunStart {
		_, present, err := plan.OriginalStartFirstTurn()
		if err != nil {
			return err
		}
		if present {
			return fmt.Errorf("run-start first turn is missing from selected frontier")
		}
		return plan.ForkPoint.Validate()
	}
	if plan.ForkPoint.Kind != runfork.RunForkPointDeploymentRevision {
		return admitSelectedEventPointOwedSchedule(plan, liveTarget)
	}
	if err := plan.ForkPoint.Validate(); err != nil {
		return fmt.Errorf("selected-contract deployment fork point: %w", err)
	}
	declarations, err := selectedDeploymentSourceDeclarations(plan)
	if err != nil {
		return err
	}
	if len(declarations) == 0 {
		return fmt.Errorf("selected-contract deployment revision has no fixed-revision feed work")
	}
	return nil
}

func admitSelectedEventPointOwedSchedule(plan runfork.RunForkPlan, liveTarget bool) error {
	// Availability is not execution: native source and child inventory checks
	// still prove every retained obligation before activation and recovery.
	for _, timer := range plan.WorkflowTimers {
		if timer.Status == "active" {
			return plan.ForkPoint.Validate()
		}
	}
	for _, schedule := range plan.JoinSchedules {
		if schedule.Status != genericschedule.StatusActive {
			continue
		}
		if err := schedule.Validate(); err != nil {
			return err
		}
		if schedule.Command.RunID != plan.SourceRunID {
			return fmt.Errorf("selected-contract owed schedule belongs to another source run")
		}
		return plan.ForkPoint.Validate()
	}
	for _, schedule := range plan.OneShotSchedules {
		if schedule.Status != genericschedule.StatusActive {
			continue
		}
		if err := schedule.ValidateForkOneShotRestorationSource(); err != nil {
			return err
		}
		if schedule.Command.RunID != plan.SourceRunID {
			return fmt.Errorf("selected-contract one-shot belongs to another source run")
		}
		return plan.ForkPoint.Validate()
	}
	if plan.ForkPoint.Kind == runfork.RunForkPointStateRevision {
		return plan.ForkPoint.Validate()
	}
	// A resolved event can select live state even when there is no input to replay.
	if liveTarget && plan.ForkPoint.Kind == runfork.RunForkPointEvent {
		if ids, exact := plan.HistoricalEventIDs(plan.ForkPoint.Revision); exact && slices.Contains(ids, plan.ForkPoint.EventID) {
			return plan.ForkPoint.Validate()
		}
	}
	return fmt.Errorf("selected-contract event-point execution requires selected frontier events or an exact owed schedule")
}

type selectedForkFailureDiscard struct {
	store SelectedContractForkLifecycle
	runID string
}

func (p *PreparedSelectedFork) cleanupExecutionFailure(ctx context.Context, store SelectedContractForkLifecycle, forkRunID string, operation *runfork.ForkOperationRequest, cause error) error {
	if cause == nil {
		return nil
	}
	if store == nil || strings.TrimSpace(forkRunID) == "" {
		return cause
	}
	if selectedStopOwnsDisposition(ctx) {
		// The admitted stop use remains process-owned until this execution has
		// joined and the named terminal operation has committed or failed closed.
		return cause
	}
	if operation != nil {
		failure := runfork.ForkOperationFailure{Code: "selected_execution_failed", Reason: cause.Error()}
		if err := p.settleConstructionFailure(context.WithoutCancel(ctx), store, forkRunID, failure, false); err != nil {
			return errors.Join(cause, fmt.Errorf("retain failed selected-contract fork %s: %w", forkRunID, err))
		}
		return cause
	}
	p.bindMu.Lock()
	defer p.bindMu.Unlock()
	if p.cleanupComplete || (p.pendingDiscard != nil && p.pendingDiscard.runID != forkRunID) {
		return errors.Join(cause, errors.New("failed fork discard requires its exact live preparation"))
	}
	// Close joins exact runtime/resource retirement first, then discards while
	// preparation possession still prevents process/store release.
	p.pendingDiscard = &selectedForkFailureDiscard{store: store, runID: forkRunID}
	return cause
}

type publishSelectedContractForkEventsRequest struct {
	OriginalLoopCarriage  semanticview.OriginalLoopCarriage
	OriginalRootAdmission sourceartifact.RootAdmission
	Prepared              *PreparedSelectedFork
	Operation             *selectedContractOperation
	Owner                 SelectedContractExecutionOwner
	Admission             runfork.RunForkSelectedContractExecutionAdmission
	LoadedSource          LoadedSelectedContractSource
	RecipientPlanning     runfork.RunForkSelectedContractRecipientPlanning
	AgentRuntime          selectedContractAgentRuntimePlan
	SourceRunID           string
	ForkRunID             string
	DataPins              []durabledata.Pin
	ForkEventID           string
	SourceEvents          []string
	ExecutionOwner        string
	RuntimeInstanceID     string
	DeferredWorkAdmission selectedContractDeferredWorkAdmission
	SourcePlan            runfork.RunForkPlan
}

func selectedContractForkEvent(sourceRunID, forkRunID, forkEventID string, sourceEvent runfork.RunForkSelectedContractSourceEvent, producerID string) (events.Event, error) {
	var event events.Event
	if sourceEvent.JoinContinuation.Present() {
		original := sourceEvent.JoinContinuation.SourceEvent()
		child := sourceEvent.JoinContinuation.ChildCommand()
		if sourceEvent.JoinContinuation.SourceRunID() != sourceRunID || sourceEvent.JoinContinuation.SourceEventID() != sourceEvent.SourceEventID || child.RunID != forkRunID ||
			child.EventType != sourceEvent.EventName || child.ExecutionMode != sourceEvent.ExecutionMode ||
			child.RoutingSource != sourceEvent.RoutingSource {
			return event, fmt.Errorf("selected arrival contradicts its sealed source/child projection")
		}
		if sourceEvent.JoinContinuation.Published() && (original.RunID() != sourceRunID || original.ID() != sourceEvent.SourceEventID || string(original.Type()) != sourceEvent.EventName || original.ExecutionMode() != sourceEvent.ExecutionMode) {
			return event, fmt.Errorf("selected arrival contradicts its physical source publication")
		}
		projected, err := sourceEvent.JoinContinuation.Event(forkEventID, producerID)
		if err != nil {
			return event, err
		}
		if !bytes.Equal(sourceEvent.Payload, projected.Payload()) {
			return event, fmt.Errorf("selected arrival payload differs from its sealed projection")
		}
		return projected, nil
	}
	if len(sourceEvent.Payload) == 0 {
		return event, fmt.Errorf("selected-contract source event %s has no admitted payload bytes", strings.TrimSpace(sourceEvent.SourceEventID))
	}
	if !json.Valid(sourceEvent.Payload) {
		return event, fmt.Errorf("selected-contract source event %s has invalid admitted payload bytes", strings.TrimSpace(sourceEvent.SourceEventID))
	}
	payload := append(json.RawMessage(nil), sourceEvent.Payload...)
	// Historical scope includes the source event's receiver projection. It is
	// not producer authority for a new event awaiting selected recipient planning.
	envelope := (events.EventEnvelope{}).Normalized()
	routingSource := sourceEvent.RoutingSource
	if sourceRoute := routingSource.Route(); !sourceRoute.Empty() &&
		routingSource.Kind() != events.RoutingSourceExternalIngress &&
		routingSource.Kind() != events.RoutingSourceDeploymentFeed {
		envelope = events.EnvelopeForSourceRoute(envelope, sourceRoute)
	}
	lineage, err := events.NewSelectedForkLineage(forkRunID, sourceRunID, sourceEvent.SourceEventID, producerID, "", sourceEvent.ExecutionMode)
	if err != nil {
		return event, err
	}
	return events.NewSelectedForkReplayEvent(events.SelectedForkReplayEventInput{
		Facts: events.EventFacts{
			ID: strings.TrimSpace(forkEventID), Type: events.EventType(strings.TrimSpace(sourceEvent.EventName)),
			Producer: events.ProducerClaim{Type: events.EventProducerPlatform, ID: producerID},
			Payload:  payload, Envelope: envelope, RoutingSource: routingSource,
			CreatedAt: time.Now().UTC(), ExecutionMode: sourceEvent.ExecutionMode,
		},
		Lineage: lineage,
	})
}

func newSelectedContractPipeline(
	bus *runtimebus.EventBus,
	ports *selectedContractExecutionPorts,
	loaded LoadedSelectedContractSource,
	agentRuntime SelectedContractAgentRuntimeOptions,
	scheduler *runtimepipeline.Scheduler,
	genericSchedules runtimepipeline.GenericScheduleWakeupOwner,
) *runtimepipeline.PipelineCoordinator {
	options := selectedContractPipelineCoordinatorOptions(bus, ports, loaded, agentRuntime)
	options.TimerScheduler = scheduler
	options.GenericSchedules = genericSchedules
	return runtimepipeline.NewPipelineCoordinatorWithOptions(bus, options)
}

func selectedContractPipelineCoordinatorOptions(
	bus *runtimebus.EventBus,
	ports *selectedContractExecutionPorts,
	loaded LoadedSelectedContractSource,
	agentRuntime SelectedContractAgentRuntimeOptions,
) runtimepipeline.PipelineCoordinatorOptions {
	var scenarioProfiles runtimepipeline.ScenarioExecutionProfileReader
	if reader, ok := ports.fork.(runtimepipeline.ScenarioExecutionProfileReader); ok {
		scenarioProfiles = reader
	}
	return runtimepipeline.PipelineCoordinatorOptions{
		ExecutionPosture:          agentRuntime.ExecutionPosture,
		WorkOwner:                 agentRuntime.AgentManagerOptions.WorkOwner,
		TestLifecycleProbe:        agentRuntime.AgentManagerOptions.TestLifecycleProbe,
		ReceiverExecution:         agentRuntime.AgentManagerOptions.ReceiverExecution,
		Module:                    loaded.Module,
		Persistence:               ports.workflow,
		DeliveryStore:             ports.busDurable.DeliveryLifecycle,
		DeadLetters:               ports.busDurable.TargetFailureRecorder,
		PipelineObligations:       ports.pipelineObligations,
		DecisionCards:             ports.decisionCards,
		ProposedEffects:           ports.proposedEffects,
		HumanTasks:                ports.humanTasks,
		DecisionCardDraftExpiry:   ports.decisionCardDraftExpiry,
		HumanTaskExpiry:           ports.humanTaskExpiry,
		DeliveryRuntime:           bus,
		RunLifecycle:              ports.busDurable.RunLifecycle,
		Credentials:               agentRuntime.Credentials,
		ProviderCredentials:       agentRuntime.ProviderCredentials,
		RegisteredAccounts:        agentRuntime.RegisteredAccounts,
		ManagedCredentials:        agentRuntime.ManagedCredentials,
		MockConnectorResponses:    loaded.MockConnectorResponses,
		SourceArtifactFact:        loaded.SourceArtifactFact,
		ScenarioExecutionProfiles: scenarioProfiles,
		EffectiveSourceIdentity:   loaded.EffectiveSourceIdentity,
	}
}

func selectedContractExecutionFrontierEventIDs(events []runfork.RunForkContractFrontierEvent) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(events))
	for _, event := range events {
		eventID := strings.TrimSpace(event.SourceEventID)
		if eventID == "" {
			continue
		}
		if _, ok := seen[eventID]; ok {
			continue
		}
		seen[eventID] = struct{}{}
		out = append(out, eventID)
	}
	return out
}

func normalizeSelectedContractExecutionSelection(selection runfork.RunForkContractSelection) (runfork.RunForkContractSelection, error) {
	selection.Mode = strings.TrimSpace(selection.Mode)
	if selection.Mode == "" {
		selection.Mode = runfork.RunForkContractSelectionModeSelectedContracts
	}
	selection.BundleHash = strings.TrimSpace(selection.BundleHash)
	switch selection.Mode {
	case runfork.RunForkContractSelectionModeSelectedContracts:
		if selection.BundleHash != "" {
			return runfork.RunForkContractSelection{}, fmt.Errorf("selected-contract execution selected_contracts mode cannot carry bundle_hash")
		}
	case runfork.RunForkContractSelectionModeBundleHash:
		if selection.BundleHash == "" {
			return runfork.RunForkContractSelection{}, fmt.Errorf("selected-contract execution requires bundle_hash")
		}
		if err := runtimecontracts.ValidateBundleHash(selection.BundleHash); err != nil {
			return runfork.RunForkContractSelection{}, fmt.Errorf("selected-contract execution bundle_hash invalid: %w", err)
		}
	default:
		return runfork.RunForkContractSelection{}, fmt.Errorf("selected-contract execution requires mode selected_contracts or bundle_hash; got %q", selection.Mode)
	}
	return selection, nil
}
