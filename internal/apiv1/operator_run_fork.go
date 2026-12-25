package apiv1

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/durabledata"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	runtimerunforkexecution "github.com/division-sh/swarm/internal/runtime/runforkexecution"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/google/uuid"
)

type RunForkAvailabilityStore interface {
	LoadRunBundleAvailability(context.Context, string) (runbundle.Availability, error)
}

type RunForkOperationReader interface {
	ReadForkMemoryNotice(context.Context, runfork.ForkOperationRequest) (runfork.ForkMemoryNotice, error)
	LoadForkOperation(context.Context, string, string, string) (runfork.ForkOperationRecord, bool, error)
	LoadForkOperationByID(context.Context, string) (runfork.ForkOperationRecord, bool, error)
}

type RunForkExecutor interface {
	runtimerunforkexecution.SelectedContractSourceInspector
	ExecuteRunFork(context.Context, RunForkExecutionRequest) (RunForkExecutionResult, error)
}

type RunForkExecutionRequest struct {
	ForkOperation     *runfork.ForkOperationRequest
	SourceRunID       string
	ForkEventID       string
	AtStart           bool `json:"at_start,omitempty"`
	BundleHash        string
	DataPinOverrides  []durabledata.ExplicitPin
	ContractSelection runfork.RunForkContractSelection
}

type RunForkExecutionResult struct {
	MemoryNotice           string            `json:"memory_notice,omitempty"`
	InheritedMemoryNotice  string            `json:"inherited_memory_notice,omitempty"`
	SourceLabel            string            `json:"source_label"`
	Owner                  string            `json:"owner"`
	SourceRunID            string            `json:"source_run_id"`
	SourceRunStatus        string            `json:"source_run_status"`
	SourceFrozen           bool              `json:"source_frozen"`
	ForkRunID              string            `json:"fork_run_id"`
	ForkPointKind          string            `json:"fork_point_kind"`
	ForkRevision           int64             `json:"fork_revision"`
	ForkEventID            string            `json:"fork_event_id,omitempty"`
	ForkRunStatus          string            `json:"fork_run_status"`
	BundleHash             string            `json:"bundle_hash"`
	DataPins               []durabledata.Pin `json:"data_pins"`
	activationAcknowledged bool
	refusedBeforePause     bool
}

type SelectedContractRunForkExecutionFunc func(context.Context, runtimerunforkexecution.SelectedContractExecutionRequest) (runtimerunforkexecution.SelectedContractExecutionResult, error)

type SelectedContractRunForkExecutor struct {
	ExecuteSelectedContractRunFork SelectedContractRunForkExecutionFunc
	SourceLoader                   runtimerunforkexecution.SelectedContractSourceLoader
	AgentRuntime                   runtimerunforkexecution.SelectedContractAgentRuntimeOptions
	RuntimeContexts                *runtimepkg.RuntimeContextManager
	LiveRuns                       runtimerunlifecycle.LiveRunReader
	AcquireLiveRuntime             func(context.Context, sourceartifact.RootAdmissionReference) (*runtimepkg.RuntimeContextUse, error)
}

func (e SelectedContractRunForkExecutor) InspectRunForkSelectedContractSourceForRequest(ctx context.Context, req runtimerunforkexecution.SelectedContractSourceLoadRequest) (runtimerunforkexecution.LoadedSelectedContractSource, error) {
	inspector, ok := e.SourceLoader.(runtimerunforkexecution.SelectedContractSourceInspector)
	if !ok {
		return runtimerunforkexecution.LoadedSelectedContractSource{}, fmt.Errorf("run.fork requires selected-contract source inspector")
	}
	return inspector.InspectRunForkSelectedContractSourceForRequest(ctx, req)
}

func (e SelectedContractRunForkExecutor) ExecuteRunFork(ctx context.Context, req RunForkExecutionRequest) (RunForkExecutionResult, error) {
	if req.AtStart && req.ForkEventID != "" {
		return RunForkExecutionResult{}, fmt.Errorf("run.fork at_start and fork_event_id are mutually exclusive")
	}
	if e.ExecuteSelectedContractRunFork == nil {
		return RunForkExecutionResult{}, fmt.Errorf("run.fork requires selected-contract executor")
	}
	var liveRuntime *runtimepkg.Runtime
	if e.RuntimeContexts != nil && e.AcquireLiveRuntime == nil {
		var selected selectedRuntimeContext
		var err error
		ctx, selected, err = runtimeBundleContextByHash(ctx, e.RuntimeContexts, req.BundleHash, req.SourceRunID)
		if err != nil {
			return RunForkExecutionResult{}, err
		}
		liveRuntime = selected.Runtime
		if liveRuntime == nil {
			return RunForkExecutionResult{}, errors.New("run.fork requires its admitted runtime")
		}
	}
	runtimeRequest := runtimerunforkexecution.SelectedContractExecutionRequest{
		ForkOperation:      req.ForkOperation,
		SourceRunID:        strings.TrimSpace(req.SourceRunID),
		At:                 strings.TrimSpace(req.ForkEventID),
		AtStart:            req.AtStart,
		ExpectedBundleHash: strings.TrimSpace(req.BundleHash),

		LiveRuntime:        liveRuntime,
		AcquireLiveRuntime: e.AcquireLiveRuntime,
		LiveContexts:       e.RuntimeContexts,
		LiveRuns:           e.LiveRuns,
		DataPinOverrides:   req.DataPinOverrides,
		SourceLoader:       e.SourceLoader,
		ContractSelection:  req.ContractSelection,
		AgentRuntime:       e.AgentRuntime,
	}
	result, err := e.ExecuteSelectedContractRunFork(ctx, runtimeRequest)
	return selectedRunForkResult(req, result, err)
}

func selectedRunForkResult(req RunForkExecutionRequest, result runtimerunforkexecution.SelectedContractExecutionResult, err error) (RunForkExecutionResult, error) {
	acknowledged := exactSelectedForkActivation(req, result)
	if result.Activation.Activated && !acknowledged {
		return RunForkExecutionResult{}, errors.Join(err, errForkActivationIdentity)
	}
	if err == nil && !acknowledged {
		return RunForkExecutionResult{}, fmt.Errorf("selected fork execution returned no acknowledged activation")
	}
	status := strings.TrimSpace(result.Activation.ForkRunStatus)
	if status == "" {
		status = strings.TrimSpace(result.Materialization.ForkRunStatus)
	}
	pins := make([]durabledata.Pin, len(result.Materialization.DataPins))
	copy(pins, result.Materialization.DataPins)
	for index := range pins {
		pins[index].RunState = status
	}
	return RunForkExecutionResult{
		Owner:                  strings.TrimSpace(result.Owner),
		SourceRunID:            strings.TrimSpace(result.Materialization.SourceRunID),
		SourceRunStatus:        strings.TrimSpace(result.Activation.SourceRunStatus),
		SourceFrozen:           result.Activation.SourceFrozen,
		ForkRunID:              strings.TrimSpace(result.Materialization.ForkRunID),
		ForkPointKind:          string(result.Materialization.ForkPoint.Kind),
		ForkRevision:           result.Materialization.ForkPoint.Revision,
		ForkEventID:            strings.TrimSpace(result.Materialization.ForkPoint.EventID),
		ForkRunStatus:          status,
		BundleHash:             strings.TrimSpace(req.BundleHash),
		DataPins:               pins,
		activationAcknowledged: acknowledged,
		refusedBeforePause:     result.RefusedBeforePause,
	}, err
}

func exactSelectedForkActivation(req RunForkExecutionRequest, result runtimerunforkexecution.SelectedContractExecutionResult) bool {
	materialization, activation := result.Materialization, result.Activation
	if err := materialization.ForkPoint.Validate(); err != nil {
		return false
	}
	if err := activation.ForkPoint.Validate(); err != nil {
		return false
	}
	if req.AtStart != (materialization.ForkPoint.Kind == runfork.RunForkPointRunStart) {
		return false
	}
	if req.ForkOperation != nil && req.ForkOperation.ResolvedPoint != nil && materialization.ForkPoint != *req.ForkOperation.ResolvedPoint {
		return false
	}
	return result.Owner == runfork.RunForkSelectedContractExecutionOwner && activation.Activated &&
		strings.TrimSpace(materialization.SourceRunID) != "" && strings.TrimSpace(materialization.ForkRunID) != "" &&
		activation.SourceRunID == materialization.SourceRunID && activation.ForkRunID == materialization.ForkRunID &&
		activation.ForkPoint.Kind == materialization.ForkPoint.Kind &&
		activation.ForkPoint.Revision == materialization.ForkPoint.Revision &&
		activation.ForkPoint.EventID == materialization.ForkPoint.EventID &&
		(activation.ForkRunStatus == runfork.RunForkActivatedStatus || activation.ForkRunStatus == runfork.RunForkLiveStatus) &&
		(req.SourceRunID == "" || materialization.SourceRunID == req.SourceRunID) &&
		(req.ForkEventID == "" || materialization.ForkPoint.EventID == req.ForkEventID)
}

func OperatorRunForkHandlers(opts RunForkHandlerOptions) map[string]MethodHandler {
	if opts.Availability == nil || opts.Operations == nil || opts.Executor == nil {
		return nil
	}
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return map[string]MethodHandler{
		"run.fork": func(ctx context.Context, req Request) (any, error) {
			return executeRunFork(ctx, req, opts, now().UTC())
		},
	}
}

func executeRunFork(ctx context.Context, req Request, opts RunForkHandlerOptions, now time.Time) (_ any, finalErr error) {
	_ = now
	beforePause, clean := true, true
	var evidence error
	defer func() {
		if finalErr != nil && clean {
			finalErr = reportRunForkRefusal(ctx, req, opts, beforePause, finalErr, evidence)
		}
	}()
	if opts.Availability == nil || opts.Operations == nil || opts.Executor == nil {
		clean = false
		return nil, fmt.Errorf("run.fork requires availability, durable operation and selected executor")
	}
	params, err := runForkParamsFromRequest(req.Params)
	if err != nil {
		return nil, err
	}
	actor := apiidempotency.BearerActor(req.ActorTokenID)
	if err := actor.ValidateMethod("run.fork"); err != nil {
		return nil, err
	}
	actorKey := string(actor.Kind) + ":" + actor.ID
	var operation runfork.ForkOperationRequest
	hadMaterialization := false
	if params.IdempotencyKey != "" {
		stored, found, err := opts.Operations.LoadForkOperation(ctx, actorKey, params.IdempotencyKey, req.RequestHash)
		if err != nil {
			return nil, runForkError(params.SourceRunID, params.ForkEventID, err)
		}
		if found {
			clean = false
			if stored.Request.SourceRunID != params.SourceRunID || stored.Request.ForkEventID != params.ForkEventID || stored.Request.PublicationID != params.PublicationID || stored.Request.AtStart != params.AtStart {
				return nil, runForkError(params.SourceRunID, params.ForkEventID, fmt.Errorf("durable fork operation disagrees with request coordinates"))
			}
			if stored.Status == runfork.ForkOperationActivated {
				return projectForkOperationResult(ctx, opts, stored)
			}
			if refusal := reportEndedFork(ctx, req, opts, stored, nil); refusal != nil {
				return nil, refusal
			}
			if stored.Status != runfork.ForkOperationMaterialized {
				return nil, runForkError(params.SourceRunID, params.ForkEventID, fmt.Errorf("durable fork operation ended with %s", stored.Status))
			}
			hadMaterialization = true
			operation = stored.Request
		}
	}
	if operation.OperationID == "" {
		availability, err := opts.Availability.LoadRunBundleAvailability(ctx, params.SourceRunID)
		if err != nil {
			return nil, runForkError(params.SourceRunID, params.ForkEventID, err)
		}
		if availability.DataIntegrityError() {
			return nil, NewApplicationError(BundleDataIntegrityErrorCode, false, runForkAvailabilityDetails(availability))
		}
		if !availability.Available() {
			return nil, NewApplicationError(BundleUnavailableCode, false, runForkAvailabilityDetails(availability))
		}
		sourceBundleHash := strings.TrimSpace(availability.BundleHash)
		targetBundleHash := strings.TrimSpace(params.BundleHash)
		if targetBundleHash == "" {
			targetBundleHash = sourceBundleHash
		}
		if targetBundleHash == "" {
			return nil, NewApplicationError(BundleDataIntegrityErrorCode, false, map[string]any{
				"source_run_id": availability.RunID,
				"reason":        "source run has no canonical bundle_hash",
			})
		}
		selection := runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeSelectedContracts}
		if targetBundleHash != sourceBundleHash {
			selection = runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeBundleHash, BundleHash: targetBundleHash}
		}
		selected, err := opts.Executor.InspectRunForkSelectedContractSourceForRequest(ctx, runtimerunforkexecution.SelectedContractSourceLoadRequest{
			Responsibility: runtimerunforkexecution.FreshSelectedSource(targetBundleHash), BundleHash: targetBundleHash, Selection: selection,
		})
		if err != nil {
			evidence = err
			return nil, runForkError(params.SourceRunID, params.ForkEventID, err)
		}
		if err := selected.RootedSource.Validate(); err != nil {
			return nil, runForkError(params.SourceRunID, params.ForkEventID, fmt.Errorf("%s: selected target root: %w", runbundle.CodeBundleDataIntegrityError, err))
		}
		targetRoot := selected.RootedSource.Admission().Reference()
		if targetRoot.BundleHash != targetBundleHash {
			return nil, runForkError(params.SourceRunID, params.ForkEventID, fmt.Errorf("%s: selected target root differs from requested content", runbundle.CodeBundleDataIntegrityError))
		}
		operation = runfork.ForkOperationRequest{
			OperationID: uuid.NewString(), Actor: actorKey, IdempotencyKey: params.IdempotencyKey,
			TransportHash: req.RequestHash, SourceRunID: params.SourceRunID, ForkEventID: params.ForkEventID,
			AtStart: params.AtStart, PublicationID: params.PublicationID,
			TargetBundleHash: targetBundleHash, TargetRootReference: targetRoot,
			ContractSelection: selection, DataPinOverrides: params.DataPinOverrides,
		}
	}
	canonical, _, err := operation.Canonical()
	if err != nil {
		return nil, runForkError(params.SourceRunID, params.ForkEventID, err)
	}
	execution, executionErr := opts.Executor.ExecuteRunFork(ctx, RunForkExecutionRequest{
		ForkOperation: &canonical, SourceRunID: canonical.SourceRunID, ForkEventID: canonical.ForkEventID,
		AtStart:          canonical.AtStart,
		BundleHash:       canonical.TargetBundleHash,
		DataPinOverrides: canonical.DataPinOverrides, ContractSelection: canonical.ContractSelection,
	})
	readbackCtx, cancelReadback := runfork.OutcomeReadback(ctx)
	defer cancelReadback()
	stored, found, lookupErr := loadRunForkOutcomeForRequest(readbackCtx, opts.Operations, canonical, executionErr)
	beforePause = execution.refusedBeforePause
	evidence = lookupErr
	clean = clean && !found && !execution.activationAcknowledged && execution.ForkRunID == "" && lookupErr != nil
	knownChild := hadMaterialization || execution.ForkRunID != ""
	if lookupErr != nil {
		if knownChild {
			return nil, unconfirmedMaterializedFork(params, lookupErr)
		}
		if clean && runtimefailures.OnlyBranches(lookupErr, func(branch error) bool {
			return branch == runtimerunforkexecution.ErrHeldForkRecovery
		}) {
			clean = false
			return nil, &runForkReportedRefusal{error: lookupErr, remediation: "This server can't make the fork: Swarm was started while it was paused and has to be restarted first (if it is still paused, after swarm control continue --all). `swarm run list` shows the state of your runs."}
		}
		return nil, runForkError(params.SourceRunID, params.ForkEventID, lookupErr)
	}
	if found && stored.Status == runfork.ForkOperationActivated {
		if executionErr != nil {
			diaglog.ProcessLog(diaglog.LevelWarn, "api", "acknowledged run.fork cleanup failed",
				"source_run_id", canonical.SourceRunID, "fork_run_id", stored.ForkRunID, "error", executionErr.Error())
		}
		return projectForkOperationResult(readbackCtx, opts, stored)
	}
	if found {
		if refusal := reportEndedFork(readbackCtx, req, opts, stored, executionErr); refusal != nil {
			return nil, refusal
		}
	}
	if found || knownChild {
		return nil, unconfirmedMaterializedFork(params, executionErr)
	}
	if executionErr != nil {
		return nil, runForkError(params.SourceRunID, params.ForkEventID, executionErr)
	}
	return nil, runForkError(params.SourceRunID, params.ForkEventID, fmt.Errorf("run.fork returned without a durable activation result"))
}

func unconfirmedMaterializedFork(params runForkParams, cause error) error {
	err := runForkError(params.SourceRunID, params.ForkEventID, cause)
	if failure, ok := runtimefailures.EnvelopeFromError(err); !ok || failure.Class != runtimefailures.ClassOutcomeUncertain || failure.Detail.Code != "run_fork_commit_unconfirmed" {
		err = runtimefailures.Wrap(runtimefailures.ClassOutcomeUncertain, "run_fork_commit_unconfirmed", "run-fork", "confirm", nil, cause)
	}
	return &runForkReportedRefusal{error: runtimefailures.ProjectUnconfirmedForkMessage(err)}
}

var errForkActivationIdentity = errors.New("selected fork activation has no exact acknowledged identity")

func loadRunForkOutcomeForRequest(ctx context.Context, reader RunForkOperationReader, request runfork.ForkOperationRequest, executionErr error) (runfork.ForkOperationRecord, bool, error) {
	var record runfork.ForkOperationRecord
	var found bool
	var err error
	if request.IdempotencyKey != "" {
		record, found, err = reader.LoadForkOperation(ctx, request.Actor, request.IdempotencyKey, request.TransportHash)
	} else {
		record, found, err = reader.LoadForkOperationByID(ctx, request.OperationID)
	}
	if err != nil {
		return record, found, &runForkOutcomeReadbackFailure{execution: executionErr, readback: err}
	}
	if !found {
		return record, false, executionErr
	}
	if err := record.Validate(); err != nil {
		return runfork.ForkOperationRecord{}, false, &runForkOutcomeReadbackFailure{execution: executionErr, readback: err}
	}
	if record.Request.Actor != request.Actor || record.Request.IdempotencyKey != request.IdempotencyKey ||
		record.Request.TransportHash != request.TransportHash || record.Request.SourceRunID != request.SourceRunID ||
		record.Request.ForkEventID != request.ForkEventID || record.Request.AtStart != request.AtStart ||
		(request.IdempotencyKey == "" && record.Request.OperationID != request.OperationID) {
		return runfork.ForkOperationRecord{}, false, &runForkOutcomeReadbackFailure{execution: executionErr, readback: errors.New("durable fork outcome disagrees with original request identity")}
	}
	// A different operation's result is observable only after the execution
	// owner joined it. Arbitrary losing failures are not key-election proof.
	if record.Request.OperationID != request.OperationID && executionErr != nil {
		return runfork.ForkOperationRecord{}, false, executionErr
	}
	return record, true, nil
}

type runForkOutcomeReadbackFailure struct {
	execution error
	readback  error
}

func (f *runForkOutcomeReadbackFailure) Error() string {
	return errors.Join(f.execution, f.readback).Error()
}

func (f *runForkOutcomeReadbackFailure) Unwrap() []error {
	return []error{f.execution, f.readback}
}

func projectForkOperationResult(ctx context.Context, opts RunForkHandlerOptions, record runfork.ForkOperationRecord) (RunForkExecutionResult, error) {
	if err := record.Validate(); err != nil {
		return RunForkExecutionResult{}, err
	}
	if record.Status != runfork.ForkOperationActivated || record.Result == nil {
		return RunForkExecutionResult{}, fmt.Errorf("fork operation has no activated result")
	}
	r := record.Result
	pins := append([]durabledata.Pin(nil), r.DataPins...)
	if pins == nil {
		pins = []durabledata.Pin{}
	}
	result := RunForkExecutionResult{
		Owner:       runfork.RunForkSelectedContractExecutionOwner,
		SourceRunID: r.SourceRunID, SourceRunStatus: r.SourceRunStatus, SourceFrozen: r.SourceFrozen,
		ForkRunID: r.ForkRunID, ForkPointKind: string(r.ForkPoint.Kind), ForkRevision: r.ForkPoint.Revision,
		ForkEventID: r.ForkPoint.EventID, ForkRunStatus: r.ForkRunStatus,
		BundleHash: r.BundleHash, DataPins: pins,
		activationAcknowledged: true,
	}
	if err := validateRunForkExecutionResult(result); err != nil {
		return RunForkExecutionResult{}, err
	}
	if opts.SourceArtifacts != nil {
		label, err := sourceartifact.LoadHumanLabel(ctx, opts.SourceArtifacts, result.BundleHash)
		if err != nil {
			return RunForkExecutionResult{}, err
		}
		result.SourceLabel = label
	}
	notice, err := opts.Operations.ReadForkMemoryNotice(ctx, record.Request)
	if err != nil {
		return RunForkExecutionResult{}, err
	}
	result.MemoryNotice = notice.Named
	if inheritedMemory(ctx, opts.Executor, notice) {
		result.InheritedMemoryNotice = r.SourceRunID + " is a fork itself. Agents that hadn't spoken in it by that point also start without the conversation they brought along."
	}
	return result, nil
}

func inheritedMemory(ctx context.Context, executor RunForkExecutor, notice runfork.ForkMemoryNotice) bool {
	parent := notice.Parent
	if parent.TargetBundleHash == "" || parent.AtStart || parent.PublicationID != "" || parent.ForkEventID != "" {
		return false
	}
	loaded, err := executor.InspectRunForkSelectedContractSourceForRequest(ctx, runtimerunforkexecution.SelectedContractSourceLoadRequest{
		Responsibility: runtimerunforkexecution.RecordedSelectedSource(parent.TargetRootReference), BundleHash: parent.TargetBundleHash, Selection: parent.ContractSelection,
	})
	if err != nil || loaded.RootedSource.Admission().Reference() != parent.TargetRootReference {
		return true
	}
	for _, decl := range semanticview.AgentDeclarations(loaded.Source) {
		name, err := decl.NamePlan()
		if !decl.Entry.Memory || err != nil {
			continue
		}
		for _, actor := range notice.Preparation.Actors {
			if actor.Backend != selection.BackendClaudeCLI && actor.Plan.Name.Owner == name.OwnerURI && actor.Plan.Name.AgentID == name.AgentID {
				return true
			}
		}
	}
	return false
}

func validateRunForkExecutionResult(result RunForkExecutionResult) error {
	if result.ForkRevision <= 0 {
		return fmt.Errorf("run.fork result has no selected revision")
	}
	switch result.ForkPointKind {
	case string(runfork.RunForkPointEvent):
		if result.ForkEventID == "" {
			return fmt.Errorf("event run.fork result has no exact event identity")
		}
	case string(runfork.RunForkPointDeploymentRevision), string(runfork.RunForkPointRunStart), string(runfork.RunForkPointStateRevision):
		if result.ForkEventID != "" {
			return fmt.Errorf("%s run.fork result invented an event identity", result.ForkPointKind)
		}
	default:
		return fmt.Errorf("run.fork result has invalid point kind %q", result.ForkPointKind)
	}
	_, err := runtimerunlifecycle.ParseState(result.SourceRunStatus)
	if err != nil {
		return fmt.Errorf("run.fork result has invalid source_run_status %q", result.SourceRunStatus)
	}
	if result.SourceFrozen {
		return fmt.Errorf("run.fork result source_frozen=%t contradicts source_run_status %q", result.SourceFrozen, result.SourceRunStatus)
	}
	return nil
}

type runForkParams struct {
	SourceRunID      string
	ForkEventID      string
	PublicationID    string
	AtStart          bool
	BundleHash       string
	DataPinOverrides []durabledata.ExplicitPin
	IdempotencyKey   string
}

func runForkParamsFromRequest(params map[string]any) (runForkParams, error) {
	sourceRunID, err := requiredUUIDParam(params, "source_run_id")
	if err != nil {
		return runForkParams{}, err
	}
	var atStart bool
	if raw, present := params["at_start"]; present {
		var valid bool
		atStart, valid = raw.(bool)
		if !valid {
			return runForkParams{}, NewInvalidParamsError(map[string]any{"field": "at_start", "reason": "must be a boolean"})
		}
	}
	if _, eventSelectorPresent := params["fork_event_id"]; atStart && eventSelectorPresent {
		return runForkParams{}, NewInvalidParamsError(map[string]any{"field": "at_start", "reason": "at_start and fork_event_id are mutually exclusive"})
	}
	forkEventID, _, err := optionalUUIDParam(params, "fork_event_id")
	if err != nil {
		return runForkParams{}, err
	}
	publicationID, _, err := optionalUUIDParam(params, "publication_id")
	if err != nil {
		return runForkParams{}, err
	}
	if publicationID != "" && (atStart || forkEventID != "") {
		return runForkParams{}, NewInvalidParamsError(map[string]any{"field": "publication_id", "reason": "publication, start and event selectors are mutually exclusive"})
	}
	bundleHash, _, err := optionalStringParam(params, "bundle_hash")
	if err != nil {
		return runForkParams{}, err
	}
	if bundleHash != "" {
		if err := runtimecontracts.ValidateBundleHash(bundleHash); err != nil {
			return runForkParams{}, NewInvalidParamsError(map[string]any{"field": "bundle_hash", "reason": "must be bundle-v2:sha256:<64 lowercase hex>"})
		}
	}
	idempotencyKey, _, err := optionalStringParam(params, "idempotency_key")
	if err != nil {
		return runForkParams{}, err
	}
	dataPinOverrides, err := runForkDataPinOverrides(params)
	if err != nil {
		return runForkParams{}, err
	}
	return runForkParams{
		SourceRunID:   sourceRunID,
		ForkEventID:   forkEventID,
		PublicationID: publicationID,
		AtStart:       atStart,
		BundleHash:    bundleHash,

		DataPinOverrides: dataPinOverrides,
		IdempotencyKey:   idempotencyKey,
	}, nil
}

func runForkDataPinOverrides(params map[string]any) ([]durabledata.ExplicitPin, error) {
	raw, present := params["data_pin_overrides"]
	if !present {
		return []durabledata.ExplicitPin{}, nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, NewInvalidParamsError(map[string]any{"field": "data_pin_overrides", "reason": "must be an array"})
	}
	if len(items) > durabledata.MaxDataDeclarationsPerBundle {
		return nil, NewInvalidParamsError(map[string]any{"field": "data_pin_overrides", "reason": fmt.Sprintf("must contain at most %d items", durabledata.MaxDataDeclarationsPerBundle)})
	}
	overrides := make([]durabledata.ExplicitPin, 0, len(items))
	for index, rawItem := range items {
		item, ok := rawItem.(map[string]any)
		if !ok {
			return nil, NewInvalidParamsError(map[string]any{"field": fmt.Sprintf("data_pin_overrides[%d]", index), "reason": "must be an object"})
		}
		if err := exactDataParams(item, "declaration", "version_id"); err != nil {
			return nil, err
		}
		declaration, err := dataDeclarationRef(item["declaration"])
		if err != nil {
			return nil, err
		}
		versionID, err := dataVersionID(item["version_id"], fmt.Sprintf("data_pin_overrides[%d].version_id", index))
		if err != nil {
			return nil, err
		}
		overrides = append(overrides, durabledata.ExplicitPin{Declaration: declaration, VersionID: versionID})
	}
	canonical, err := durabledata.CanonicalExplicitPins(overrides)
	if err != nil {
		return nil, NewInvalidParamsError(map[string]any{"field": "data_pin_overrides", "reason": err.Error()})
	}
	return canonical, nil
}

func requiredUUIDParam(params map[string]any, name string) (string, error) {
	value, err := requiredStringParam(params, name)
	if err != nil {
		return "", err
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return "", NewInvalidParamsError(map[string]any{"field": name, "reason": "must be a UUID"})
	}
	return parsed.String(), nil
}

func optionalUUIDParam(params map[string]any, name string) (string, bool, error) {
	value, present, err := optionalStringParam(params, name)
	if err != nil {
		return "", present, err
	}
	if !present || value == "" {
		return "", present, nil
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return "", present, NewInvalidParamsError(map[string]any{"field": name, "reason": "must be a UUID"})
	}
	return parsed.String(), present, nil
}

func runForkAvailabilityDetails(availability runbundle.Availability) map[string]any {
	details := map[string]any{"run_id": strings.TrimSpace(availability.RunID)}
	for key, value := range map[string]string{
		"status":      availability.Status,
		"bundle_hash": availability.BundleHash,
		"cause":       availability.Cause,
	} {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			details[key] = trimmed
		}
	}
	return details
}

func runForkError(sourceRunID, forkEventID string, err error) error {
	const retirementMessage = "dynamic flow runtime readiness retains predecessor retirement"
	if err == nil {
		return nil
	}
	var readback *runForkOutcomeReadbackFailure
	if errors.As(err, &readback) {
		if readback.execution == nil {
			return runtimefailures.Wrap(runtimefailures.ClassOutcomeUncertain, "run_fork_commit_unconfirmed", "run-fork", "confirm", nil, err)
		}
		first := runtimefailures.RunForkExecutionFailure
		if onlyRunForkWriteConflict(readback.execution) {
			first = runtimefailures.RunForkWriterConflict
		}
		return runtimefailures.WrapRunForkUnconfirmed(first, runtimefailures.RunForkOutcomeReadback, err)
	}
	if hasRunForkWriteConflict(err) {
		if onlyRunForkWriteConflict(err) {
			return err
		}
		if strings.Contains(err.Error(), retirementMessage) {
			return runtimefailures.WrapRunForkUnconfirmed(runtimefailures.RunForkWriterConflict, runtimefailures.RunForkPredecessorRetirement, err)
		}
		return runtimefailures.Wrap(runtimefailures.ClassOutcomeUncertain, "run_fork_commit_unconfirmed", "run-fork", "confirm", nil, err)
	}
	var publicationConflict *runtimefailures.RunForkPublicationConflict
	if errors.As(err, &publicationConflict) {
		var retired bool
		runtimefailures.OnlyBranches(err, func(branch error) bool {
			retired = branch.Error() == retirementMessage
			return !retired
		})
		if retired {
			return runtimefailures.WrapRunForkUnconfirmed(runtimefailures.RunForkWriterConflict, runtimefailures.RunForkPredecessorRetirement, err)
		}
	}
	var applicationErr *ApplicationError
	if errors.As(err, &applicationErr) {
		return applicationErr
	}
	var dataErr *durabledata.DomainError
	if errors.As(err, &dataErr) {
		return dataApplicationError(dataErr)
	}
	var conflict *apiidempotency.ConflictError
	if errors.As(err, &conflict) {
		return NewApplicationError(IdempotencyConflictCode, false, map[string]any{
			"original_request_hash":    conflict.OriginalRequestHash,
			"conflicting_request_hash": conflict.ConflictingRequestHash,
			"original_response_ref": map[string]any{
				"method":      conflict.Method,
				"resource_id": conflict.ResourceID,
			},
		})
	}
	var operationConflict *runfork.ForkOperationKeyConflictError
	if errors.As(err, &operationConflict) {
		return NewApplicationError(IdempotencyConflictCode, false, map[string]any{
			"original_request_hash":    operationConflict.OriginalRequestHash,
			"conflicting_request_hash": operationConflict.ConflictingRequestHash,
		})
	}
	var materializationConflict *runfork.RunForkMaterializationConflictError
	if errors.As(err, &materializationConflict) {
		return NewInvalidParamsError(map[string]any{
			"field": "fork_event_id", "reason": materializationConflict.Error(), "fork_run_id": materializationConflict.ForkRunID,
		})
	}
	msg := err.Error()
	switch {
	case errors.Is(err, runtimerunlifecycle.ErrRunNotActive):
		details := map[string]any{"run_id": strings.TrimSpace(sourceRunID)}
		var inactive *runtimerunlifecycle.RunNotActiveError
		if errors.As(err, &inactive) {
			details["current_status"] = string(inactive.State)
		}
		return NewApplicationError(RunAlreadyTerminalCode, false, details)
	case errors.Is(err, runbundle.ErrRunNotFound):
		return NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": strings.TrimSpace(sourceRunID)})
	case strings.Contains(msg, UnsupportedBundleHashForkCode):
		return NewApplicationError(UnsupportedBundleHashForkCode, false, map[string]any{
			"run_id":             strings.TrimSpace(sourceRunID),
			"event_id":           strings.TrimSpace(forkEventID),
			"reason":             msg,
			"unsupported_reason": "run.fork target bundle selection is unsupported for the requested mode",
		})
	case strings.Contains(msg, runbundle.CodeBundleDataIntegrityError):
		return NewApplicationError(BundleDataIntegrityErrorCode, false, map[string]any{
			"run_id":   strings.TrimSpace(sourceRunID),
			"event_id": strings.TrimSpace(forkEventID),
			"reason":   msg,
		})
	case strings.Contains(msg, runbundle.CodeBundleUnavailable):
		return NewApplicationError(BundleUnavailableCode, false, map[string]any{
			"run_id":   strings.TrimSpace(sourceRunID),
			"event_id": strings.TrimSpace(forkEventID),
			"reason":   msg,
		})
	case strings.Contains(msg, "fork point event"):
		eventID := strings.TrimSpace(forkEventID)
		if eventID == "" {
			return NewInvalidParamsError(map[string]any{"field": "fork_event_id", "reason": msg})
		}
		return NewApplicationError(EventNotFoundCode, false, map[string]any{"event_id": eventID})
	case strings.Contains(msg, "no source-run event"):
		return NewInvalidParamsError(map[string]any{"field": "fork_event_id", "reason": msg, "source_run_id": strings.TrimSpace(sourceRunID)})
	case strings.Contains(msg, "fork point --at"):
		return NewInvalidParamsError(map[string]any{"field": "fork_event_id", "reason": msg})
	default:
		return err
	}
}

func onlyRunForkWriteConflict(err error) bool {
	if err == nil {
		return false
	}
	if failure, ok := err.(*runtimefailures.Error); ok {
		return failure.Failure.Class == runtimefailures.ClassLifecycleConflict && failure.Failure.Detail.Code == "run_fork_write_conflict"
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		branches := joined.Unwrap()
		if len(branches) == 0 {
			return false
		}
		for _, branch := range branches {
			if !onlyRunForkWriteConflict(branch) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return onlyRunForkWriteConflict(wrapped.Unwrap())
	}
	return false
}

func hasRunForkWriteConflict(err error) bool {
	if err == nil {
		return false
	}
	if failure, ok := err.(*runtimefailures.Error); ok {
		return failure.Failure.Class == runtimefailures.ClassLifecycleConflict && failure.Failure.Detail.Code == "run_fork_write_conflict"
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, branch := range joined.Unwrap() {
			if hasRunForkWriteConflict(branch) {
				return true
			}
		}
		return false
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return hasRunForkWriteConflict(wrapped.Unwrap())
	}
	return false
}
