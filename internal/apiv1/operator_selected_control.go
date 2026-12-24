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
		app := NewApplicationError("SELECTED_FORK_CONTROL_UNSUPPORTED", false, map[string]any{
			"operation": unsupported.Operation, "run_id": unsupported.RunID, "binding_id": unsupported.BindingID,
			"required_capability": "selected_fork_deferred_execution",
		})
		app.decisionTakeover = pending != nil
		return app
	}
	return err
}
