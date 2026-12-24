package apiv1

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

type SelectedForkControlAdmission interface {
	RequireNormalControl(context.Context, string, runfork.SelectedControl) error
}

type SelectedForkDecisionControlOwner interface {
	CommitSelectedDecisionCardMutation(context.Context, string, apiidempotency.Request, pipeline.DecisionCardMutation) (json.RawMessage, bool, bool, error)
}

func requireNormalRunControl(ctx context.Context, owner SelectedForkControlAdmission, runID string, operation runfork.SelectedControl) error {
	if owner == nil {
		return nil
	}
	return selectedForkControlAPIError(owner.RequireNormalControl(ctx, runID, operation))
}

func selectedForkControlAPIError(err error) error {
	var unsupported *runfork.SelectedForkControlUnsupported
	var pending *runfork.SelectedForkDecisionTakeoverPending
	if errors.As(err, &pending) {
		unsupported = &pending.SelectedForkControlUnsupported
	} else {
		errors.As(err, &unsupported)
	}
	if unsupported != nil {
		heldPause := unsupported.LiveOwed && unsupported.Operation == runfork.ControlRunPause
		heldStop := unsupported.LiveOwed && unsupported.Operation == runfork.ControlRunStop
		liveOwed := unsupported.LiveOwed && unsupported.Operation.IsOrdinaryAgentOrReplayControl()
		code := "SELECTED_FORK_CONTROL_UNSUPPORTED"
		if heldStop {
			code = RunNotPausedCode
		}
		refusal := NewApplicationError(code, heldPause || liveOwed, map[string]any{
			"operation": unsupported.Operation, "run_id": unsupported.RunID, "binding_id": unsupported.BindingID,
			"required_capability": "selected_fork_deferred_execution",
		})
		switch {
		case pending != nil:
			refusal.message = runfork.DecisionTakeoverMessage
		case heldPause:
			refusal.message = "This fork is still working through what it took over and can't be paused yet. Nothing was changed. Try again later. Stopping `swarm serve` halts it too, together with everything else that runs there. After the next start the fork goes on. It fails if the stop cut off a call that may not be repeated."
		case heldStop:
			refusal.message = "This fork is still working through what it took over and can't be stopped yet. Nothing was changed. Try again later. Stopping `swarm serve` halts it too, together with everything else that runs there. After the next start the fork goes on. It fails if the stop cut off a call that may not be repeated."
		case liveOwed:
			refusal.message = "This fork is still finishing the work it took over from its source run. Nothing was changed. Try again later."
		}
		return refusal
	}
	return err
}
