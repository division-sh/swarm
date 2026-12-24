package runforkexecution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/llm"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/mcp"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkadmission"
	"github.com/division-sh/swarm/internal/runtime/runforkreadiness"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/google/uuid"
)

// PreparedSelectedFork has no executable method, actor, grant or occurrence.
// Only the selected orchestration owner can consume it with real materialization.
type PreparedSelectedFork struct {
	owner                   SelectedContractExecutionOwner
	bindMu                  sync.Mutex
	closed                  bool
	cleanupComplete         bool
	closeErr                error
	pendingDiscard          *selectedForkFailureDiscard
	pendingFreshFailure     *freshForkFailure
	failureMu               sync.Mutex
	pendingExecutionFailure *selectedForkExecutionFailure
	loadedSource            LoadedSelectedContractSource
	originalSource          LoadedSelectedContractSource
	originalLoopCarriage    semanticview.OriginalLoopCarriage
	plan                    runfork.RunForkPlan
	frontier                runfork.RunForkContractFrontierAdmission
	routeAdmission          runfork.RunForkSelectedContractRouteAdmission
	routeTopology           runfork.RunForkSelectedContractRouteTopology
	model                   runfork.RunForkSelectedContractExecution
	agentRuntime            selectedContractAgentRuntimePlan
	retainedRuntime         *selectedContractAgentRuntime
	readiness               runforkreadiness.Admission
	deferredWorkAdmission   selectedContractDeferredWorkAdmission
	dataPinOverrides        []durabledata.ExplicitPin
	forkOperation           *runfork.ForkOperationRequest
	recoveryFromExecutionID string
	recoveryChildRunID      string
	descriptorLease         *runtimeauthoractivity.EventCatalogLease
	operation               *selectedContractOperation
	coordinates             managedcapabilities.SelectedForkPreparationCoordinates
	preparationID           string
	processGeneration       uint64
	processOwner            startupownership.ProcessCapability
	sourceRunID             string
	forkPoint               runfork.RunForkPoint
	declarationRevision     string
	actors                  []runfork.SelectedForkPreparedActor
	catalog                 *runtimepkg.PreparedSelectedForkProviderCatalog
	bound                   bool
	bindingFingerprint      string
	inputs                  map[string]runtimebus.SelectedInputValidation
	inputCoordinates        map[string]string
}

func validateSelectedForkRecoveryRequest(req SelectedContractExecutionRequest) error {
	if req.Recovery == nil {
		return nil
	}
	result := req.Recovery
	if (result.Disposition != runfork.SelectedForkRecoveryResume && result.Disposition != runfork.SelectedForkRecoveryActivate) ||
		result.Continuation == nil || result.Operation == nil || req.ForkOperation == nil {
		return fmt.Errorf("selected resume requires its exact permanent operation")
	}
	ids := []string{result.RunID}
	if result.ExecutionID != "" {
		ids = append(ids, result.ExecutionID)
	}
	for _, id := range ids {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil || parsed.String() != id {
			return fmt.Errorf("selected resume requires canonical child and predecessor identities")
		}
	}
	if err := result.Operation.Validate(); err != nil || result.Operation.ForkRunID != result.RunID {
		return fmt.Errorf("selected resume operation is not exact child evidence: %v", err)
	}
	if err := validateSelectedRecoveryContinuation(*result); err != nil {
		return err
	}
	op, _, err := result.Operation.Request.Canonical()
	if err != nil || op.ResolvedPoint == nil || result.RunID == op.SourceRunID {
		return fmt.Errorf("selected resume operation lacks exact cut: %v", err)
	}
	provided, _, err := req.ForkOperation.Canonical()
	if err != nil {
		return fmt.Errorf("selected resume request: %w", err)
	}
	opHash, err := canonicaljson.Hash(op)
	if err != nil {
		return err
	}
	providedHash, err := canonicaljson.Hash(provided)
	if err != nil {
		return err
	}
	pins, err := durabledata.CanonicalExplicitPins(req.DataPinOverrides)
	if err != nil {
		return err
	}
	pinHash, err := canonicaljson.Hash(pins)
	if err != nil {
		return err
	}
	opPinHash, err := canonicaljson.Hash(op.DataPinOverrides)
	if err != nil {
		return err
	}
	if opHash != providedHash || pinHash != opPinHash || req.SourceRunID != op.SourceRunID ||
		req.At != op.ResolvedPoint.Input || req.AtStart != op.AtStart || req.ExpectedBundleHash != op.TargetBundleHash ||
		req.ContractSelection != op.ContractSelection {
		return fmt.Errorf("selected resume request differs from permanent operation")
	}
	seen := make(map[durabledata.DeclarationRef]bool, len(result.Continuation.Pins))
	for _, pin := range result.Continuation.Pins {
		if err := pin.Validate(); err != nil || pin.RunID != result.RunID || seen[pin.Declaration] {
			return fmt.Errorf("selected resume carries invalid child pin: %v", err)
		}
		seen[pin.Declaration] = true
	}
	return nil
}

// Prepare admits process-owned, non-executable selected work. The caller must
// Close it on every path; only the execution owner can bind it to concrete work.
func (o SelectedContractExecutionOwner) Prepare(ctx context.Context, req SelectedContractExecutionRequest) (_ *PreparedSelectedFork, finalErr error) {
	return o.prepareWithOperationForRefresh(ctx, req, nil, nil, false)
}

func (o SelectedContractExecutionOwner) prepareWithOperation(ctx context.Context, req SelectedContractExecutionRequest, operation *selectedContractOperation) (_ *PreparedSelectedFork, finalErr error) {
	return o.prepareWithOperationForRefresh(ctx, req, operation, nil, req.Recovery == nil)
}

func (o SelectedContractExecutionOwner) refreshPrepared(ctx context.Context, req SelectedContractExecutionRequest, previous *PreparedSelectedFork) (*PreparedSelectedFork, error) {
	if err := o.requireAcceptedRefresh(previous); err != nil {
		return nil, err
	}
	if err := previous.releaseUnboundResources(); err != nil {
		return nil, err
	}
	return o.prepareWithOperationForRefresh(ctx, req, previous.operation, previous, false)
}

func loadPriceCheckedSelectedForkSource(ctx context.Context, req SelectedContractExecutionRequest, load SelectedContractSourceLoadRequest, owned *PreparedSelectedFork, refreshing bool) (LoadedSelectedContractSource, error) {
	loaded, err := loadRunForkSelectedContractSource(ctx, req.SourceLoader, load, &owned.loadedSource)
	if err != nil {
		return loaded, fmt.Errorf("load selected semantic source for execution: %w", err)
	}
	if refreshing || req.Recovery != nil {
		return loaded, nil
	}
	root := loaded.RootedSource.Admission()
	prices, err := runtimepkg.CompileSourcePrices(req.AgentRuntime.Config, loaded.Source, root, req.AgentRuntime.ExecutionPosture)
	if err != nil {
		return loaded, err
	}
	return loaded, prices.CheckAll(root.Reference())
}

func (o SelectedContractExecutionOwner) prepareWithOperationForRefresh(ctx context.Context, req SelectedContractExecutionRequest, operation *selectedContractOperation, previous *PreparedSelectedFork, inspectPins bool) (_ *PreparedSelectedFork, finalErr error) {
	if err := validateSelectedForkRecoveryRequest(req); err != nil {
		return nil, err
	}
	forkOperation, err := detachedSelectedForkOperation(req.ForkOperation)
	if err != nil {
		return nil, fmt.Errorf("capture selected fork operation: %w", err)
	}
	req.ForkOperation = forkOperation
	ports, err := o.require()
	if err != nil {
		return nil, err
	}
	if req.SourceLoader == nil {
		return nil, fmt.Errorf("selected-contract execution requires selected source loader")
	}
	selection, err := normalizeSelectedContractExecutionSelection(req.ContractSelection)
	if err != nil {
		return nil, err
	}
	operation, err = o.admitPreparationOperation(ctx, req, ports, operation, previous)
	if err != nil {
		return nil, err
	}
	owned := &PreparedSelectedFork{owner: o, operation: operation}
	transferred := false
	defer func() {
		if !transferred {
			finalErr = errors.Join(finalErr, o.disposePreparation(owned))
		}
	}()
	ctx = operation.PreparationContext()
	expectedBundleHash, err := selectedPreparationBundleHash(req)
	if err != nil {
		return nil, err
	}
	loadedSource, err := loadPriceCheckedSelectedForkSource(ctx, req, SelectedContractSourceLoadRequest{
		Responsibility:     FreshSelectedSource(expectedBundleHash),
		BundleHash:         expectedBundleHash,
		SourceArtifactFact: req.SourceArtifactFact,
		Selection:          selection,
	}, owned, previous != nil)
	if err != nil {
		return nil, err
	}
	original, err := loadOriginalLoopCarriage(ctx, req.SourceLoader, req.SourceRunID, owned)
	if err != nil {
		return nil, err
	}
	selection = loadedSource.Selection
	ctx, descriptorLease, err := prepareSelectedSourceCatalog(ctx, req, ports, operation, owned, loadedSource)
	if err != nil {
		return nil, err
	}
	planRequest := selectedPreparationPlanRequest(req)
	originalPlanContext := runtimecorrelation.WithRootAdmission(
		runtimecorrelation.WithSourceArtifactFact(ctx, owned.originalSource.SourceArtifactFact),
		owned.originalSource.RootedSource.Admission(),
	)
	plan, err := ports.fork.PlanRunFork(originalPlanContext, planRequest)
	if err != nil {
		return nil, fmt.Errorf("plan selected-contract execution: %w", err)
	}
	forkOperation, err = bindPreparedSelectedForkOperation(forkOperation, plan)
	if err != nil {
		return nil, err
	}
	if err := runforkadmission.ValidateFixedConstructionTree(owned.originalSource.Source, plan); err != nil {
		return nil, fmt.Errorf("admit original atomic construction tree: %w", err)
	}
	if req.Recovery == nil && !owned.originalSource.SourceArtifactFact.Matches(loadedSource.SourceArtifactFact) {
		if err := runforkadmission.RefuseAddedSubFlowAtCut(ctx, owned.originalSource.Source, loadedSource.Source, plan); err != nil {
			return nil, err
		}
	}
	original, err = retainOriginalFanOutHistory(ctx, req.SourceLoader, original, owned.originalSource.RootedSource.Admission(), plan)
	if err != nil {
		return nil, err
	}
	original, err = retainOriginalActivityHistory(ctx, req.SourceLoader, original, plan)
	if err != nil {
		return nil, err
	}
	deferredWorkAdmission, err := admitSelectedContractDeferredWork(plan, loadedSource.Source)
	if err != nil {
		return nil, err
	}
	frontier, err := runforkadmission.AdmitContractFrontier(runforkadmission.ContractFrontierRequest{
		Plan:              plan,
		Source:            loadedSource.Source,
		ContractSelection: selection,
	})
	if err != nil {
		return nil, err
	}
	routeAdmission, err := runforkadmission.AdmitSelectedContractRouteHistory(runforkadmission.SelectedContractRouteHistoryRequest{
		Plan:              plan,
		Source:            loadedSource.Source,
		ContractSelection: selection,
		FrontierAdmission: frontier,
	})
	if err != nil {
		return nil, err
	}
	if err := validateSelectedContractExecutionFrontierForMutation(frontier); err != nil {
		return nil, err
	}
	fresh := previous == nil && req.Recovery == nil
	var pins *runfork.RunForkPinInspection
	if fresh && inspectPins {
		pins = &runfork.RunForkPinInspection{TargetBundleHash: loadedSource.SourceArtifactFact.BundleHash(), Overrides: req.DataPinOverrides,
			LiveAgentPreview: (req.LiveRuntime != nil || req.AcquireLiveRuntime != nil) && planRequest.At == "" &&
				!planRequest.AtStart && planRequest.PublicationID == "" && planRequest.ResolvedPoint == nil}
	}
	if err := inspectSelectedPreparationReplay(ctx, ports.fork, plan, pins); err != nil {
		return nil, err
	}
	routeTopology, err := BuildSelectedContractRouteTopology(SelectedContractRouteTopologyRequest{
		Admission:      frontier,
		RouteAdmission: routeAdmission,
	})
	if err != nil {
		return nil, err
	}
	if blocker, blocked := routeTopology.ReconstructionBlocker(frontier); blocked && fresh {
		missing := slices.DeleteFunc(slices.Clone(routeTopology.DynamicFlowInstances), func(instance string) bool {
			return slices.ContainsFunc(routeTopology.DynamicTopologyProofs, func(proof runfork.RunForkSelectedContractDynamicTopologyProof) bool {
				return proof.FlowInstance == instance
			})
		})
		diaglog.ProcessLog(diaglog.LevelError, "run-fork", "fork refused: these flow instances have waiting messages, but the run's records don't show the message that created them",
			"run_id", plan.SourceRunID, "flow_instances", missing)
		return nil, errors.New(blocker.Message)
	}
	model, err := BuildSelectedContractExecutionModel(SelectedContractExecutionModelRequest{
		Admission:      frontier,
		RouteAdmission: routeAdmission,
		RouteTopology:  routeTopology,
	})
	if err != nil {
		return nil, err
	}
	sourceEventIDs := selectedContractExecutionFrontierEventIDs(frontier.FrontierEvents)
	agentRuntime, readiness, err := prepareSelectedContractWorkflowReadiness(
		ctx, ports.replay, loadedSource, *model.RecipientPlanning, plan, frontier, sourceEventIDs, req.AgentRuntime,
	)
	if err != nil {
		return nil, err
	}
	owned.agentRuntime = agentRuntime
	if err := o.requirePreparationProcess(ctx, req.AgentRuntime.ProcessCapability); err != nil {
		return nil, err
	}
	prepared, err := prepareSelectedFork(ctx, operation, ports, loadedSource, plan, frontier, *model.RecipientPlanning, agentRuntime)
	if err != nil {
		return nil, err
	}

	prepared.loadedSource, prepared.descriptorLease = loadedSource, descriptorLease
	prepared.originalSource = owned.originalSource
	prepared.originalLoopCarriage = original
	prepared.plan, prepared.frontier, prepared.routeAdmission = plan, frontier, routeAdmission
	prepared.forkOperation = forkOperation
	prepared.routeTopology, prepared.model = routeTopology, model
	prepared.owner = o
	prepared.agentRuntime, prepared.readiness = agentRuntime, readiness
	prepared.deferredWorkAdmission = deferredWorkAdmission
	prepared.dataPinOverrides = append([]durabledata.ExplicitPin(nil), req.DataPinOverrides...)
	prepared.forkOperation = forkOperation
	if req.Recovery != nil {
		prepared.recoveryFromExecutionID = req.Recovery.ExecutionID
		prepared.recoveryChildRunID = req.Recovery.RunID
	}
	transferred = true
	return prepared, nil
}

func inspectSelectedPreparationReplay(ctx context.Context, store SelectedContractForkLifecycle, plan runfork.RunForkPlan, pins *runfork.RunForkPinInspection) error {
	blockers, err := store.InspectSelectedMaterializationReplay(ctx, plan, pins)
	if err != nil {
		return err
	}
	if len(blockers) != 0 {
		return fmt.Errorf("selected-contract fork execution materialization blocked: %s", selectedContractBlockerCodes(blockers))
	}
	return nil
}

func (o SelectedContractExecutionOwner) admitPreparationOperation(ctx context.Context, req SelectedContractExecutionRequest, ports *selectedContractExecutionPorts, operation *selectedContractOperation, previous *PreparedSelectedFork) (*selectedContractOperation, error) {
	if operation == nil {
		return o.beginPreparation(ctx)
	}
	if previous != nil {
		return operation, o.requireAcceptedRefresh(previous)
	}
	ports.contexts.mu.Lock()
	entry := ports.contexts.entries[operation]
	valid := !ports.contexts.retired && entry != nil && !entry.retiring && entry.recoveryReserved &&
		req.Recovery != nil && entry.binding.ForkRunID == req.Recovery.RunID
	ports.contexts.mu.Unlock()
	if !valid {
		return nil, errors.New("selected recovery preparation lost its exact reservation")
	}
	return operation, nil
}

func selectedPreparationBundleHash(req SelectedContractExecutionRequest) (string, error) {
	expectedBundleHash := strings.TrimSpace(req.ExpectedBundleHash)
	if req.SourceArtifactFact.BundleHash() != "" {
		if err := req.SourceArtifactFact.Validate(); err != nil {
			return "", fmt.Errorf("selected-contract execution expected bundle source fact is invalid: %w", err)
		}
		if expectedBundleHash != "" && expectedBundleHash != req.SourceArtifactFact.BundleHash() {
			return "", fmt.Errorf(
				"selected-contract execution expected bundle_hash %s does not match source fact %s",
				expectedBundleHash,
				req.SourceArtifactFact.BundleHash(),
			)
		}
		expectedBundleHash = req.SourceArtifactFact.BundleHash()
	}
	return expectedBundleHash, nil
}

func selectedPreparationPlanRequest(req SelectedContractExecutionRequest) runfork.RunForkPlanRequest {
	planRequest := runfork.RunForkPlanRequest{
		SourceRunID: strings.TrimSpace(req.SourceRunID),
		At:          strings.TrimSpace(req.At),
		AtStart:     req.AtStart,
	}
	if req.ForkOperation != nil {
		planRequest.PublicationID = req.ForkOperation.PublicationID
	}
	if req.ForkOperation != nil && req.ForkOperation.ResolvedPoint != nil {
		planRequest.ResolvedPoint = req.ForkOperation.ResolvedPoint
	} else if req.fixedPoint != nil {
		planRequest.ResolvedPoint = req.fixedPoint
	}
	return planRequest
}

func prepareSelectedSourceCatalog(ctx context.Context, req SelectedContractExecutionRequest, ports *selectedContractExecutionPorts, operation *selectedContractOperation, owned *PreparedSelectedFork, loadedSource LoadedSelectedContractSource) (context.Context, *runtimeauthoractivity.EventCatalogLease, error) {
	if loadedSource.Module == nil {
		return ctx, nil, fmt.Errorf("selected-contract execution requires executable selected workflow module")
	}
	if err := loadedSource.SourceArtifactFact.Validate(); err != nil {
		return ctx, nil, fmt.Errorf("selected-contract source loader returned incomplete bundle identity: %w", err)
	}
	if err := loadedSource.EffectiveSourceIdentity.Validate(); err != nil {
		return ctx, nil, fmt.Errorf("selected-contract source loader returned incomplete effective source identity: %w", err)
	}
	if err := req.EffectiveSourceIdentity.Validate(); err == nil && !req.EffectiveSourceIdentity.Equal(loadedSource.EffectiveSourceIdentity) {
		return ctx, nil, fmt.Errorf("selected-contract effective source identity does not match loaded effective source")
	}
	ctx = runtimecorrelation.WithSourceArtifactFact(ctx, loadedSource.SourceArtifactFact)
	ctx = runtimecorrelation.WithRootAdmission(ctx, loadedSource.RootedSource.Admission())
	materializationBundleHash := loadedSource.SourceArtifactFact.BundleHash()
	selectedScope, err := runtimeauthoractivity.BundleScopeForTarget(ctx, materializationBundleHash)
	if err != nil {
		return ctx, nil, fmt.Errorf("resolve selected-contract author activity scope: %w", err)
	}
	ctx = runtimeauthoractivity.WithScope(ctx, selectedScope)
	operation.preparing = ctx
	operation.owned = runtimeauthoractivity.WithScope(runtimecorrelation.WithSourceArtifactFact(operation.owned, loadedSource.SourceArtifactFact), selectedScope)
	operation.owned = runtimecorrelation.WithRootAdmission(operation.owned, loadedSource.RootedSource.Admission())
	descriptors, err := runtimepkg.AuthorActivityEventDescriptors(loadedSource.Source)
	if err != nil {
		return ctx, nil, fmt.Errorf("project selected-contract author activity descriptors: %w", err)
	}
	descriptorLease, err := ports.fork.RegisterAuthorActivityEventCatalog(selectedScope, descriptors)
	if err != nil {
		return ctx, nil, fmt.Errorf("register selected-contract author activity descriptors: %w", err)
	}
	owned.descriptorLease = descriptorLease
	return ctx, descriptorLease, nil
}

func (o SelectedContractExecutionOwner) requireAcceptedRefresh(previous *PreparedSelectedFork) error {
	if previous == nil || previous.operation == nil {
		return errors.New("selected refresh requires its admitted preparation")
	}
	previous.bindMu.Lock()
	unbound := !previous.closed && !previous.bound && previous.recoveryChildRunID == ""
	previous.bindMu.Unlock()
	if !unbound {
		return errors.New("selected refresh requires an unbound preparation")
	}
	contexts := o.ports.contexts
	contexts.mu.Lock()
	entry := contexts.entries[previous.operation]
	valid := !contexts.retired && entry != nil && !entry.closed && !entry.retiring && entry.orchestrating &&
		entry.binding.BindingID == "" && entry.retained == nil && previous.operation.process == contexts.process
	contexts.mu.Unlock()
	if !valid {
		return errors.New("selected refresh lost its accepted orchestration")
	}
	previous.operation.mu.Lock()
	active := !previous.operation.retired && previous.operation.selected == nil && previous.operation.preparation != nil
	previous.operation.mu.Unlock()
	if !active {
		return errors.New("selected refresh lost its unbound operation")
	}
	return nil
}

// MaterializationRequest projects detached evidence for the named store mutation.
// It grants no execution permission; that still requires the owner's exact bind.
func (p *PreparedSelectedFork) MaterializationRequest() (runforkreadiness.MaterializeRequest, error) {
	if p == nil {
		return runforkreadiness.MaterializeRequest{}, errors.New("selected preparation is missing")
	}
	p.bindMu.Lock()
	defer p.bindMu.Unlock()
	if p.closed || p.bound || p.operation == nil {
		return runforkreadiness.MaterializeRequest{}, errors.New("selected preparation is closed or already bound")
	}
	if p.recoveryChildRunID != "" {
		return runforkreadiness.MaterializeRequest{}, errors.New("recovered selected execution cannot rematerialize its child")
	}
	if err := p.operation.PreparationContext().Err(); err != nil {
		return runforkreadiness.MaterializeRequest{}, err
	}
	if p.model.RecipientPlanning == nil {
		return runforkreadiness.MaterializeRequest{}, errors.New("selected preparation has no admitted recipient plan")
	}
	type materializationCoordinates struct {
		Frontier   runfork.RunForkContractFrontierAdmission
		Routes     runfork.RunForkSelectedContractRouteTopology
		Recipients runfork.RunForkSelectedContractRecipientPlanning
	}
	raw, err := json.Marshal(materializationCoordinates{p.frontier, p.routeTopology, *p.model.RecipientPlanning})
	if err != nil {
		return runforkreadiness.MaterializeRequest{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var detached materializationCoordinates
	if err := decoder.Decode(&detached); err != nil {
		return runforkreadiness.MaterializeRequest{}, err
	}
	forkOperation, err := detachedSelectedForkOperation(p.forkOperation)
	if err != nil {
		return runforkreadiness.MaterializeRequest{}, err
	}
	return runforkreadiness.MaterializeRequest{
		OriginalConnectPlans:  pinrouting.CompileConnectGraph(p.originalSource.Source).Plans(),
		RootAdmission:         p.loadedSource.RootedSource.Admission(),
		ForkOperation:         forkOperation,
		OriginalLoopCarriage:  p.originalLoopCarriage,
		OriginalRootAdmission: p.originalSource.RootedSource.Admission(),
		Preparation:           p.evidence(), SourceRunID: p.plan.SourceRunID, At: p.plan.ForkPoint.Input,
		ContractSelection: p.loadedSource.Selection, SourceArtifactFact: p.loadedSource.SourceArtifactFact,
		EffectiveSourceIdentity: p.loadedSource.EffectiveSourceIdentity, FrontierAdmission: detached.Frontier,
		RouteTopology: detached.Routes, RecipientPlanning: detached.Recipients, Readiness: p.readiness,
		DataPinOverrides:    append([]durabledata.ExplicitPin(nil), p.dataPinOverrides...),
		SelectedFanOutPlans: p.deferredWorkAdmission.fanOutPlans,
	}, nil
}

// Close releases only resources owned by this preparation and its selected
// occurrence. It cannot retire a loaded normal runtime or a successor.
func (p *PreparedSelectedFork) Close() (finalErr error) {
	if p == nil {
		return nil
	}
	p.bindMu.Lock()
	defer p.bindMu.Unlock()
	if p.cleanupComplete {
		return p.closeErr
	}
	p.closed = true
	p.closeErr = nil
	var dispositionErr error
	defer func() {
		panicked := recover()
		if panicked != nil {
			p.closeErr = errors.Join(p.closeErr, fmt.Errorf("selected preparation cleanup panicked: %v", panicked))
		}
		if p.owner.ports != nil {
			if p.cleanupComplete {
				p.owner.recordPreparationClosed(p.operation, p.closeErr)
			} else {
				p.owner.recordPreparationCleanupPending(p, p.closeErr)
			}
		}
		finalErr = errors.Join(p.closeErr, dispositionErr)
		if panicked != nil {
			panic(panicked)
		}
	}()
	// Fence admission before draining retained children. Joining the selected
	// occurrence first would wait for leases released by runtime cleanup below.
	p.operation.Retire()
	if p.retainedRuntime != nil {
		if err := p.retainedRuntime.Shutdown(); err != nil {
			p.closeErr = err
			return err
		}
		p.retainedRuntime = nil
	}
	if err := p.settleExecutionFailure(); err != nil {
		p.closeErr = err
		return err
	}
	if err := p.operation.retireSelected(); err != nil {
		p.closeErr = err
		return err
	}
	if p.pendingFreshFailure != nil {
		if err := p.settleFreshFailure(p.pendingFreshFailure); err != nil {
			dispositionErr = fmt.Errorf("end the failed fork: %w", err)
		}
		// Inability to end the child isn't a resource join failure. Return
		// uncertainty to the request without keeping the process lease open.
		p.pendingFreshFailure = nil
	}
	if err := p.releaseUnboundResourcesLocked(); err != nil {
		p.closeErr = err
		return err
	}
	if p.pendingDiscard != nil {
		cleanupCtx, err := p.cleanupContext()
		if err == nil {
			err = p.settleConstructionFailure(cleanupCtx, p.pendingDiscard.store, p.pendingDiscard.runID, runfork.ForkOperationFailure{}, true)
		}
		if err != nil {
			p.closeErr = fmt.Errorf("cleanup selected-contract fork %s: %w", p.pendingDiscard.runID, err)
			return p.closeErr
		}
		p.pendingDiscard = nil
	}
	p.closeErr = p.operation.Finish()
	p.cleanupComplete = p.closeErr == nil
	return p.closeErr
}

func (p *PreparedSelectedFork) releaseUnboundResources() error {
	p.bindMu.Lock()
	defer p.bindMu.Unlock()
	if p.closed || p.bound || p.retainedRuntime != nil || p.pendingDiscard != nil || p.pendingExecutionFailure != nil {
		return errors.New("selected refresh requires unconsumed preparation resources")
	}
	return p.releaseUnboundResourcesLocked()
}

func (p *PreparedSelectedFork) releaseUnboundResourcesLocked() error {
	if err := p.agentRuntime.releaseWorkspaceProjection(); err != nil {
		return err
	}
	p.agentRuntime.workspaceProjection = nil
	p.descriptorLease.Release()
	p.descriptorLease = nil
	// A failed release remains attached to the preparation for retirement.
	if err := cleanupLoadedSelectedContractSource(p.originalSource); err != nil {
		return err
	}
	p.originalSource.Cleanup = nil
	if err := cleanupLoadedSelectedContractSource(p.loadedSource); err != nil {
		return err
	}
	p.loadedSource.Cleanup = nil
	return nil
}

func prepareSelectedFork(ctx context.Context, operation *selectedContractOperation, ports *selectedContractExecutionPorts, loaded LoadedSelectedContractSource, plan runfork.RunForkPlan, frontier runfork.RunForkContractFrontierAdmission, planning runfork.RunForkSelectedContractRecipientPlanning, agentPlan selectedContractAgentRuntimePlan) (*PreparedSelectedFork, error) {
	if operation == nil || operation.preparation == nil || operation.selected != nil {
		return nil, errors.New("selected preparation requires unbound process-owned work")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	options := agentPlan.Options
	if options.ProcessCapability == nil {
		return nil, errors.New("selected preparation requires process capability")
	}
	if err := options.ProcessCapability.ProveCurrent(ctx); err != nil {
		return nil, err
	}
	process, err := options.ProcessCapability.Evidence()
	if err != nil {
		return nil, err
	}
	processOwner, err := selectedPreparationProcessOwner(ports, process)
	if err != nil {
		return nil, err
	}
	sourceFingerprint, err := runfork.SelectedPreparationSourceFingerprint(loaded.EffectiveSourceIdentity)
	if err != nil {
		return nil, err
	}
	planFingerprint, err := runfork.SelectedPreparationPlanFingerprint(plan, frontier, planning, agentPlan.Declarations.Revision)
	if err != nil {
		return nil, err
	}
	configurationFingerprint, err := selectedPreparationFingerprint(options.Config)
	if err != nil {
		return nil, err
	}
	p := &PreparedSelectedFork{
		processOwner:        processOwner,
		declarationRevision: agentPlan.Declarations.Revision,
		operation:           operation, preparationID: uuid.NewString(), processGeneration: process.AuthorityGeneration, sourceRunID: plan.SourceRunID, forkPoint: plan.ForkPoint,
		coordinates: managedcapabilities.SelectedForkPreparationCoordinates{
			ProcessAuthorityID: process.AuthorityID, ProcessOwnerID: process.OwnerID, ProcessBootID: process.BootID,
			BundleHash: loaded.SourceArtifactFact.BundleHash(), SourceFingerprint: sourceFingerprint,
			AdmittedPlanFingerprint: planFingerprint, ConfigurationFingerprint: configurationFingerprint,
		},
	}
	p.inputs = make(map[string]runtimebus.SelectedInputValidation)
	p.inputCoordinates = make(map[string]string)
	admitPayload := runtimepkg.NewRuntimePayloadAdmitter(nil, loaded.Source, loaded.SourceArtifactFact)
	for _, event := range planning.RecipientPlanEvents {
		publication, ok := plan.ExecutionInputPublication(event.SourceEventID)
		if !ok {
			continue
		}
		original, _ := publication.Event()
		input, err := runtimebus.RevalidateSelectedInput(loaded.Source, original)
		if err != nil {
			return nil, err
		}
		payload, _ := original.PayloadAdmission()
		if _, err := admitPayload(ctx, original, events.EventPayloadProducer(original, payload.Binding().FlowID())); err != nil {
			return nil, fmt.Errorf("selected starting input %s: %w", event.SourceEventID, err)
		}
		constructions := make(map[agentidentity.Plan]flowidentity.Instance)
		for _, recipient := range event.Recipients {
			flow := recipient.HandlerNode().FlowPath()
			if recipient.Recipient.IsAgent() {
				agentPlan := recipient.AgentPlan
				instance, err := runforkreadiness.AgentConstruction(loaded.Source, plan, agentPlan)
				if err != nil {
					return nil, fmt.Errorf("selected input %s recipient construction: %w", event.SourceEventID, err)
				}
				var construction semanticview.AgentExecutionConstruction
				if instance.HasStoredPath {
					construction = instance
					constructions[agentPlan] = instance
				}
				scope, err := semanticview.ResolveAgentPlanExecutionSemanticScope(loaded.Source, original.RunID(), agentPlan, construction)
				if err != nil {
					return nil, fmt.Errorf("selected input %s recipient scope: %w", event.SourceEventID, err)
				}
				flow = scope.Declaration().OwnerFlowID
			}
			if _, err := admitPayload(ctx, original, events.EventPayloadProducer(original, flow)); err != nil {
				return nil, fmt.Errorf("selected input %s recipient schema: %w", event.SourceEventID, err)
			}
		}
		p.inputs[event.SourceEventID], err = input.SelectRecipients(event.Recipients, constructions)
		if err != nil {
			return nil, err
		}
		p.inputCoordinates[event.SourceEventID], err = selectedPreparationFingerprint(publication.Coordinates())
		if err != nil {
			return nil, err
		}
	}
	if len(agentPlan.Blueprints) == 0 {
		p.catalog, err = runtimepkg.PrepareSelectedForkProviderCatalog(ctx, nil, nil, nil)
		if err != nil {
			return nil, err
		}
		p.coordinates.CatalogFingerprint = p.catalog.Fingerprint()
		p.actors = p.catalog.Actors()
		return p, p.coordinates.Validate()
	}
	if options.Config == nil {
		return nil, errors.New("selected preparation requires explicit provider configuration for its actor census")
	}
	_, profile, err := selectedContractAgentModelOptions(options)
	if err != nil {
		return nil, err
	}
	turns := mcp.NewTurnContextRegistry(actors.ActorFromContext)
	executor := newSelectedContractToolExecutor(options, loaded.Source, nil, nil, nil)
	work, err := operation.process.Begin(ctx)
	if err != nil {
		return nil, err
	}
	gateway, cleanup, err := startSelectedContractAgentRuntimeGateway(executor, turns, work, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	runtimes, err := llm.NewPreparedAgentRuntimeSet(profile, llm.RuntimeFactory{
		Cfg: options.Config, Workspaces: options.Workspace,
		MCPTurns: turns, ToolGateway: gateway, Credentials: options.ProviderCredentials,
	})
	if err != nil {
		return nil, err
	}
	executor.SetModelRuntimes(runtimes)
	p.catalog, err = runtimepkg.PrepareSelectedForkProviderCatalog(ctx, runtimes, executor, agentPlan.Blueprints)
	if err != nil {
		return nil, err
	}
	p.coordinates.CatalogFingerprint = p.catalog.Fingerprint()
	// The rebound workspace belongs to the already-registered preparation.
	// Non-probing actors do not acquire Docker prerequisites merely for cataloging.
	for _, actor := range p.catalog.Actors() {
		if actor.RequiresProbe() && agentPlan.workspaceProjection != nil {
			if err := agentPlan.workspaceProjection.Initialize(ctx); err != nil {
				return nil, err
			}
			break
		}
	}
	probes := make([]runtimepkg.PreparedSelectedForkProviderProbe, 0, len(agentPlan.Blueprints))
	for _, blueprint := range agentPlan.Blueprints {
		fingerprint, err := blueprint.Identity.Fingerprint()
		if err != nil {
			return nil, err
		}
		probes = append(probes, runtimepkg.PreparedSelectedForkProviderProbe{Agent: blueprint,
			Authority: managedcapabilities.PreparedSelectedForkProbeAuthority{SelectedForkPreparationCoordinates: p.coordinates, ActorPlanFingerprint: fingerprint}})
	}
	receipts := &selectedPreparationSurfaceCapture{store: ports.managedCapabilities, surfaces: make(map[string]managedcapabilities.Surface)}
	ids, err := runtimepkg.ValidatePreparedSelectedForkProviderPreflight(ctx, options.Config, gateway, p.catalog, turns,
		p.preparationID, options.ProcessCapability, probes, effects.NewController(ports.effects).WithExecutionPosture(options.ExecutionPosture), receipts)
	if err != nil {
		return nil, err
	}
	p.actors = p.catalog.Actors()
	remaining := make(map[string]managedcapabilities.Surface, len(ids))
	for _, id := range ids {
		surface, ok := receipts.surface(id)
		if !ok {
			return nil, errors.New("selected preparation returned an unpersisted receipt")
		}
		remaining[id] = surface
	}
	for i := range p.actors {
		actor := &p.actors[i]
		if !actor.RequiresProbe() {
			continue
		}
		for id, surface := range remaining {
			if surface.ActorPlan == actor.Plan {
				actor.SurfaceID, actor.SurfaceIntegrity = id, surface.IntegrityHash
				delete(remaining, id)
				break
			}
		}
		if actor.SurfaceID == "" {
			return nil, fmt.Errorf("selected preparation omitted receipt for %s", actor.Plan.Description())
		}
	}
	if len(remaining) != 0 {
		return nil, errors.New("selected preparation returned receipts outside its actor census")
	}
	return p, nil
}

func selectedPreparationProcessOwner(ports *selectedContractExecutionPorts, supplied startupownership.Authority) (startupownership.ProcessCapability, error) {
	if ports == nil || ports.contexts == nil {
		return nil, errors.New("selected preparation requires its retained process owner")
	}
	ports.contexts.mu.Lock()
	owner := ports.contexts.capability
	ports.contexts.mu.Unlock()
	if owner == nil {
		return nil, errors.New("selected preparation has no retained process owner")
	}
	actual, err := owner.Evidence()
	if err != nil {
		return nil, err
	}
	if actual != supplied {
		return nil, errors.New("selected preparation has contradictory retained process custody")
	}
	return owner, nil
}

func (p *PreparedSelectedFork) cleanupContext() (context.Context, error) {
	if p == nil || p.operation == nil || p.operation.preparation == nil || p.processOwner == nil {
		return nil, errors.New("selected cleanup requires its retained preparation original")
	}
	ctx := context.WithoutCancel(p.operation.preparation.Context())
	if !startupownership.HasMutationAuthority(ctx) {
		return startupownership.WithProcessMutationAuthority(ctx, p.processOwner)
	}
	return ctx, nil
}

func (p *PreparedSelectedFork) settleConstructionFailure(ctx context.Context, store SelectedContractForkLifecycle, runID string, failure runfork.ForkOperationFailure, discard bool) error {
	if p == nil || p.processOwner == nil {
		return errors.New("selected construction cleanup requires its retained preparation")
	}
	operation, err := startupownership.PreparedForkConstructionFailureOperation(ctx, p.processOwner, store, runfork.SelectedForkPreparationBinding{SelectedForkPreparation: p.evidence(), ForkRunID: runID}, failure, discard)
	if err != nil {
		return err
	}
	return p.processOwner.RunPreparedOperation(ctx, operation)
}

func (p *PreparedSelectedFork) bind(ctx context.Context, forkRunID string, loaded LoadedSelectedContractSource, agents selectedContractAgentRuntimePlan) (runfork.SelectedForkPreparationBinding, error) {
	if p != nil && p.recoveryChildRunID != "" && p.recoveryChildRunID != forkRunID {
		return runfork.SelectedForkPreparationBinding{}, errors.New("recovered preparation cannot bind another child")
	}
	if p == nil {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation is missing")
	}
	p.bindMu.Lock()
	defer p.bindMu.Unlock()
	if p.operation == nil || p.closed || p.bound || p.operation.selected != nil {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation is missing or already consumed")
	}
	if err := ctx.Err(); err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	if err := p.operation.Context().Err(); err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	if agents.Options.ProcessCapability == nil {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected binding requires process capability")
	}
	if err := agents.Options.ProcessCapability.ProveCurrent(ctx); err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	evidence, err := agents.Options.ProcessCapability.Evidence()
	if err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	if evidence.AuthorityID != p.coordinates.ProcessAuthorityID || evidence.OwnerID != p.coordinates.ProcessOwnerID || evidence.BootID != p.coordinates.ProcessBootID || evidence.AuthorityGeneration != p.processGeneration {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation process changed")
	}
	fingerprint, err := runfork.SelectedPreparationSourceFingerprint(loaded.EffectiveSourceIdentity)
	if err != nil || fingerprint != p.coordinates.SourceFingerprint {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation source changed")
	}
	fingerprint, err = selectedPreparationFingerprint(agents.Options.Config)
	if err != nil || fingerprint != p.coordinates.ConfigurationFingerprint {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation configuration changed")
	}
	if len(agents.Records) != len(p.actors) || len(agents.Blueprints) != len(p.actors) {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation materialized actor census changed")
	}
	if p.declarationRevision != agents.Declarations.Revision {
		return runfork.SelectedForkPreparationBinding{}, errors.New("selected preparation declaration plan changed")
	}
	if err := p.catalog.ValidateActors(agents.Blueprints); err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	byPlan := make(map[agentidentity.Plan]manager.AgentMaterializationBlueprint, len(agents.Blueprints))
	for _, blueprint := range agents.Blueprints {
		byPlan[blueprint.Identity] = blueprint
	}
	concrete := make(map[agentidentity.Identity]manager.PersistedAgent, len(agents.Records))
	materialized := make([]manager.AgentMaterializationBlueprint, 0, len(agents.Records))
	for _, record := range agents.Records {
		identity, err := record.Config.ConcreteIdentity()
		_, duplicate := concrete[identity]
		if err != nil || duplicate {
			return runfork.SelectedForkPreparationBinding{}, errors.New("selected materialization contains invalid or duplicate actor")
		}
		plan, err := identity.Plan()
		if err != nil {
			return runfork.SelectedForkPreparationBinding{}, err
		}
		concrete[identity] = record
		materialized = append(materialized, manager.AgentMaterializationBlueprint{Identity: plan, Config: record.Config})
	}
	if err := p.catalog.ValidateActors(materialized); err != nil {
		return runfork.SelectedForkPreparationBinding{}, fmt.Errorf("selected materialized configuration: %w", err)
	}
	for _, actor := range p.actors {
		blueprint, ok := byPlan[actor.Plan]
		if !ok {
			return runfork.SelectedForkPreparationBinding{}, errors.New("selected materialization changed declaration owner")
		}
		revision, err := manager.AgentConfigPlanRevision(blueprint.Config, actor.Plan)
		if err != nil || revision != actor.ConfigurationRevision {
			return runfork.SelectedForkPreparationBinding{}, errors.New("selected materialization changed actor configuration")
		}
		identity, err := actor.Plan.Live(forkRunID)
		_, exists := concrete[identity]
		if err != nil || !exists {
			return runfork.SelectedForkPreparationBinding{}, errors.New("selected materialization differs from admitted actor correspondence")
		}
	}
	binding := runfork.SelectedForkPreparationBinding{SelectedForkPreparation: p.evidence(), ForkRunID: forkRunID}
	if err := binding.Validate(); err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	p.bindingFingerprint, err = binding.Fingerprint()
	if err != nil {
		return runfork.SelectedForkPreparationBinding{}, err
	}
	p.bound = true
	return binding, nil
}

func (p *PreparedSelectedFork) evidence() runfork.SelectedForkPreparation {
	return runfork.SelectedForkPreparation{PreparationID: p.preparationID, ProcessGeneration: p.processGeneration, Coordinates: p.coordinates,
		DeclarationPlanFingerprint: p.declarationRevision,
		SourceRunID:                p.sourceRunID, ForkPoint: p.forkPoint, ForkEventID: p.forkPoint.EventID,
		Actors: append(make([]runfork.SelectedForkPreparedActor, 0, len(p.actors)), p.actors...)}
}

func selectedPreparationFingerprint(value any) (string, error) {
	raw, err := canonicaljson.Bytes(value)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// Capture only successfully persisted evidence. This is not a second reader or
// authority: the execution transaction must re-read each original receipt.
type selectedPreparationSurfaceCapture struct {
	store    managedcapabilities.Persistence
	mu       sync.Mutex
	surfaces map[string]managedcapabilities.Surface
}

func (p *selectedPreparationSurfaceCapture) SaveManagedCapabilitySurface(ctx context.Context, surface managedcapabilities.Surface) error {
	if err := p.store.SaveManagedCapabilitySurface(ctx, surface); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.surfaces[surface.ID] = surface.Clone()
	return nil
}

func (p *selectedPreparationSurfaceCapture) surface(id string) (managedcapabilities.Surface, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.surfaces[id]
	return s.Clone(), ok
}
