package apiv1

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	swruntime "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/google/uuid"
)

const runControlIdempotencyTTL = 24 * time.Hour

type RunControlController interface {
	Stop(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error)
	Pause(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error)
	Continue(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error)
}

type SelectedForkStopOwner interface {
	StopSelectedFork(context.Context, runtimeruncontrol.TransitionRequest, ...*swruntime.RuntimeContextManager) (runtimeruncontrol.TransitionResult, bool, error)
}

type runControlRecoveryResult struct {
	Status     runtimeruncontrol.RecoveryDisposition `json:"status"`
	Diagnostic string                                `json:"diagnostic,omitempty"`
}

type runControlResult struct {
	OK       bool                      `json:"ok"`
	Recovery *runControlRecoveryResult `json:"recovery,omitempty"`
}

func OperatorRunControlHandlers(opts RunControlHandlerOptions) map[string]MethodHandler {
	if opts.Controller == nil || opts.Idempotency == nil {
		return nil
	}
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return map[string]MethodHandler{
		"run.stop": func(ctx context.Context, req Request) (any, error) {
			return executeRunControl(ctx, req, opts, now().UTC(), "stop")
		},
		"run.pause": func(ctx context.Context, req Request) (any, error) {
			return executeRunControl(ctx, req, opts, now().UTC(), "pause")
		},
		"run.continue": func(ctx context.Context, req Request) (any, error) {
			return executeRunControl(ctx, req, opts, now().UTC(), "continue")
		},
	}
}

func executeRunControl(ctx context.Context, req Request, opts RunControlHandlerOptions, now time.Time, action string) (any, error) {
	runID, err := runControlRunIDParam(req.Params)
	if err != nil {
		return nil, err
	}
	selectedContinue, scopedContinue := opts.SelectedForkControls.(interface {
		PausedSelectedContinuation(context.Context, string) (runfork.SelectedForkRecoveryEntry, error)
	})
	scopedContinue = scopedContinue && action == "continue" && opts.ContinueRunRuntime != nil
	if action == "pause" || action == "continue" && !scopedContinue {
		if err := requireNormalRunControl(ctx, opts.SelectedForkControls, runID, runfork.SelectedControl("run."+action)); err != nil {
			return nil, err
		}
	}
	idempotencyKey, _, err := optionalStringParam(req.Params, "idempotency_key")
	if err != nil {
		return nil, err
	}
	completion, replay, err := opts.Idempotency.WithAPIIdempotency(ctx, apiidempotency.Request{
		Method:         req.Method,
		Actor:          apiidempotency.BearerActor(req.ActorTokenID),
		IdempotencyKey: idempotencyKey,
		RequestHash:    req.RequestHash,
		ResourceID:     runID,
		TTL:            runControlIdempotencyTTL,
		Now:            now,
	}, func(ctx context.Context) (apiidempotency.Completion, error) {
		if scopedContinue {
			if _, err := selectedContinue.PausedSelectedContinuation(ctx, runID); err != nil {
				return apiidempotency.Completion{}, selectedForkControlAPIError(err)
			}
		}
		return completeRunControlTransition(ctx, opts, runID, now, action)
	})
	if err != nil {
		return nil, runControlError(runID, err)
	}
	var stored runControlResult
	if err := json.Unmarshal(completion.Response, &stored); err != nil {
		if replay {
			return nil, fmt.Errorf("decode %s idempotency response: %w", req.Method, err)
		}
		return nil, fmt.Errorf("decode %s response: %w", req.Method, err)
	}
	return stored, nil
}

func completeRunControlTransition(ctx context.Context, opts RunControlHandlerOptions, runID string, now time.Time, action string) (apiidempotency.Completion, error) {
	controlReq := runtimeruncontrol.TransitionRequest{
		RunID: runID, Reason: "operator_request", ControlledBy: "api.v1", Now: now,
	}
	var result runtimeruncontrol.TransitionResult
	var err error
	if action == "continue" && opts.ContinueRunRuntime != nil {
		result, err = opts.ContinueRunRuntime(ctx, controlReq)
		err = selectedForkControlAPIError(err)
	} else {
		var selectedStop bool
		if action == "stop" && opts.SelectedForkStop != nil {
			result, selectedStop, err = opts.SelectedForkStop.StopSelectedFork(ctx, controlReq, opts.RuntimeContexts)
			if errors.Is(err, runforkexecution.ErrHeldForkRecovery) {
				return apiidempotency.Completion{}, &runForkReportedRefusal{error: err, remediation: fmt.Sprintf("Run %s was not stopped: Swarm was started while it was paused. If it is still paused, run swarm control continue --all. Then restart Swarm. To keep this run from going on after the restart, first run swarm control pause %s.", runID, runID)}
			}
			if err != nil {
				return apiidempotency.Completion{}, runControlError(runID, selectedForkControlAPIError(err))
			}
		}
		controller := opts.Controller
		if action == "continue" && opts.PrepareRunRuntime != nil {
			if err := opts.PrepareRunRuntime(ctx, runID); err != nil {
				return apiidempotency.Completion{}, runControlError(runID, err)
			}
		}
		if !selectedStop && runtimeContextManager(opts.RuntimeContexts) != nil {
			var selected selectedRuntimeContext
			ctx, selected, err = runControlRuntimeContext(ctx, opts.RuntimeContexts, runID, action)
			if err != nil {
				return apiidempotency.Completion{}, err
			}
			if selected.Runtime == nil {
				if action != "stop" {
					return apiidempotency.Completion{}, fmt.Errorf("run control owner is required for the selected runtime")
				}
			} else {
				if selected.Runtime.RunControl == nil {
					return apiidempotency.Completion{}, fmt.Errorf("run control owner is required for the selected runtime")
				}
				controller = selected.Runtime.RunControl
			}
		}
		switch action {
		case "stop":
			if !selectedStop {
				result, err = stopOrdinaryRun(ctx, controller, controlReq)
			}
		case "pause":
			result, err = controller.Pause(ctx, controlReq)
		case "continue":
			result, err = controller.Continue(ctx, controlReq)
		default:
			err = fmt.Errorf("unsupported run control action %q", action)
		}
	}
	if err != nil {
		return apiidempotency.Completion{}, runControlError(runID, err)
	}
	return runControlTransitionCompletion(result, action)
}

func stopOrdinaryRun(ctx context.Context, controller RunControlController, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error) {
	result, err := controller.Stop(ctx, req)
	if working, ok := runtimeruncontrol.StepWorkingRefusal(err); ok && working.RunID == req.RunID {
		return result, NewApplicationError(RunStepStillWorkingCode, true, map[string]any{
			"run_id": req.RunID, "current_status": working.CurrentStatus,
		})
	}
	return result, err
}

func runControlTransitionCompletion(result runtimeruncontrol.TransitionResult, action string) (apiidempotency.Completion, error) {
	responseResult := runControlResult{OK: true}
	if action == "stop" || (action == "continue" && result.Recovery.Disposition != "") {
		recovery := &runControlRecoveryResult{Status: result.Recovery.Disposition}
		if resumed := result.Recovery.FanOut; resumed != nil && resumed.Admitted {
			recovery.Diagnostic = fmt.Sprintf("handlers observed=%d reopened=%d still_paused=%d changed=%d unresolved=%d", resumed.Observed, resumed.Reopened, resumed.Remaining, resumed.Changed, resumed.Unresolved)
		}
		if result.Recovery.Err != nil {
			if recovery.Diagnostic != "" {
				recovery.Diagnostic += ": "
			}
			recovery.Diagnostic += result.Recovery.Err.Error()
		}
		responseResult.Recovery = recovery
	}
	response, err := json.Marshal(responseResult)
	if err != nil {
		return apiidempotency.Completion{}, err
	}
	return apiidempotency.Completion{ResourceID: result.RunID, Response: response}, nil
}

func runControlRuntimeContext(ctx context.Context, contexts *swruntime.RuntimeContextManager, runID, action string) (context.Context, selectedRuntimeContext, error) {
	if action == "stop" {
		lookup, availability, err := contexts.LookupRunStatus(ctx, runID)
		if errors.Is(err, runbundle.ErrRunNotFound) {
			return ctx, selectedRuntimeContext{}, NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": runID})
		}
		if err != nil {
			return ctx, selectedRuntimeContext{}, err
		}
		if availability.Available() && availability.Status == string(runtimeruncontrol.StatusPaused) && !lookup.Loaded() {
			target, err := startupownership.RunStopSourceContext(ctx, runID, availability.RootReference)
			return target, selectedRuntimeContext{}, err
		}
	}
	ctx, selected, _, err := runtimeBundleContextByRun(ctx, contexts, runID)
	return ctx, selected, err
}

func runControlRunIDParam(params map[string]any) (string, error) {
	runID := stringParam(params, "run_id")
	if runID == "" {
		return "", NewInvalidParamsError(map[string]any{"field": "run_id", "reason": "required parameter is missing"})
	}
	parsed, err := uuid.Parse(runID)
	if err != nil {
		return "", NewInvalidParamsError(map[string]any{"field": "run_id", "reason": "must be a UUID"})
	}
	return parsed.String(), nil
}

func runControlError(runID string, err error) error {
	var live *runtimerunlifecycle.LiveRunConflictError
	if errors.As(err, &live) {
		return NewApplicationError(RunFlowAlreadyLiveCode, false, map[string]any{
			"run_id": runID, "live_run_id": live.LiveRunID, "flow_path": live.Scope.FlowPath,
		})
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
	var stateErr *runtimeruncontrol.StateError
	if errors.As(err, &stateErr) && stateErr != nil {
		if candidate := strings.TrimSpace(stateErr.RunID); candidate != "" {
			runID = candidate
		}
		currentStatus := strings.TrimSpace(stateErr.CurrentStatus)
		switch {
		case errors.Is(stateErr.Err, runtimeruncontrol.ErrRunNotFound):
			return NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": runID})
		case errors.Is(stateErr.Err, runtimeruncontrol.ErrAlreadyTerminal):
			return NewApplicationError(RunAlreadyTerminalCode, false, map[string]any{"run_id": runID, "current_status": currentStatus})
		case errors.Is(stateErr.Err, runtimeruncontrol.ErrAlreadyPaused):
			return NewApplicationError(RunAlreadyPausedCode, false, map[string]any{"run_id": runID})
		case errors.Is(stateErr.Err, runtimeruncontrol.ErrNotPaused):
			data := map[string]any{"run_id": runID, "current_status": currentStatus}
			if stateErr.Detail != "" {
				data["detail"] = stateErr.Detail
			}
			return NewApplicationError(RunNotPausedCode, false, data)
		}
	}
	switch {
	case errors.Is(err, runtimeruncontrol.ErrRunNotFound):
		return NewApplicationError(RunNotFoundCode, false, map[string]any{"run_id": runID})
	case errors.Is(err, runtimeruncontrol.ErrAlreadyTerminal):
		return NewApplicationError(RunAlreadyTerminalCode, false, map[string]any{"run_id": runID})
	case errors.Is(err, runtimeruncontrol.ErrAlreadyPaused):
		return NewApplicationError(RunAlreadyPausedCode, false, map[string]any{"run_id": runID})
	case errors.Is(err, runtimeruncontrol.ErrNotPaused):
		return NewApplicationError(RunNotPausedCode, false, map[string]any{"run_id": runID})
	default:
		return err
	}
}
