package sourceadmission

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
)

// ObserveLiveHandoff proves source applicability, not executable authority.
// Only the activation owner's immutable live ACK distinguishes the handoff
// from an arbitrarily closed selected executor or detached historical record.
func ObserveLiveHandoff(ctx context.Context, q RowQueryer, runID, bundleHash string) (bool, error) {
	state, err := observeLiveHandoff(ctx, q, runID, bundleHash, false, false, false, nil)
	return state == ForkHandoffComplete, err
}

// A paused handoff stays applicable to controls and retained-source inspection,
// but is not positive evidence for an executable ordinary generation.
func ObserveRetainedLiveHandoff(ctx context.Context, q RowQueryer, runID, bundleHash string) (bool, error) {
	state, err := observeLiveHandoff(ctx, q, runID, bundleHash, true, false, false, nil)
	return state == ForkHandoffComplete, err
}

// Historical diagnostic projection consumes the immutable handoff, including
// after later terminalization. It cannot be used as current execution admission.
func ObserveHistoricalLiveHandoff(ctx context.Context, q RowQueryer, runID, bundleHash string) (bool, error) {
	state, err := observeLiveHandoff(ctx, q, runID, bundleHash, false, true, false, nil)
	return state == ForkHandoffComplete, err
}

func ObserveHandoffForInboundAttachment(ctx context.Context, q RowQueryer, runID, bundleHash string, checkDeferral bool) (applicable, paused, pending bool, err error) {
	state, err := observeLiveHandoff(ctx, q, runID, bundleHash, checkDeferral, false, checkDeferral, &paused)
	return state == ForkHandoffComplete, paused, state == ForkHandoffPending, err
}

type ForkHandoffState uint8

const (
	forkHandoffAbsent ForkHandoffState = iota
	ForkHandoffComplete
	ForkHandoffPending
)

// ObserveStandingForkHandoff can defer ordinary attachment to selected recovery.
// Its pending result is landing evidence only, never execution authority.
func ObserveStandingForkHandoff(ctx context.Context, q RowQueryer, runID, bundleHash string) (ForkHandoffState, error) {
	return observeLiveHandoff(ctx, q, runID, bundleHash, true, false, true, nil)
}

func observeLiveHandoff(ctx context.Context, q RowQueryer, runID, bundleHash string, includePaused, historical, includePending bool, paused *bool) (ForkHandoffState, error) {
	if ctx == nil || q == nil {
		return forkHandoffAbsent, errors.New("live handoff observation requires context and query owner")
	}
	if err := ctx.Err(); err != nil {
		return forkHandoffAbsent, err
	}
	var requestRaw, resultRaw []byte
	var sourceRunID, kind, executionState, status string
	var pausedControl bool
	var revision int64
	var eventID sql.NullString
	err := q.QueryRowContext(ctx, `SELECT operation.request_json,operation.result_json,
		operation.source_run_id,operation.fork_point_kind,operation.fork_revision,operation.fork_event_id,
		execution.state, run.status, EXISTS (SELECT 1 FROM run_control_state control WHERE control.run_id=run.run_id AND control.control_status='paused'
			AND EXISTS (SELECT 1 FROM source_artifacts source WHERE source.bundle_hash=run.bundle_hash))
		FROM runs AS run
		JOIN run_fork_selected_contract_bindings AS binding ON binding.fork_run_id=run.run_id
		JOIN run_fork_operations AS operation ON operation.selected_binding_id=binding.binding_id
			AND operation.fork_run_id=run.run_id AND operation.source_run_id=binding.source_run_id
			AND operation.fork_point_kind=binding.fork_point_kind AND operation.fork_revision=binding.fork_revision
			AND (operation.fork_event_id=binding.fork_event_id OR (operation.fork_event_id IS NULL AND binding.fork_event_id IS NULL))
		JOIN run_fork_selected_contract_runtime_executions AS execution ON execution.binding_id=binding.binding_id
			AND execution.fork_run_id=run.run_id AND execution.source_run_id=operation.source_run_id
			AND execution.fork_point_kind=operation.fork_point_kind AND execution.fork_revision=operation.fork_revision
			AND (execution.fork_event_id=operation.fork_event_id OR (execution.fork_event_id IS NULL AND operation.fork_event_id IS NULL))
		WHERE run.run_id=$1 AND run.bundle_hash=$2 AND ($4 OR run.status='live' OR ($3 AND run.status='paused')) AND run.flow_path IS NOT NULL
			AND operation.state='activated' AND execution.failure IS NULL
			AND execution.generation=(SELECT MAX(current.generation) FROM run_fork_selected_contract_runtime_executions current WHERE current.fork_run_id=run.run_id)
			AND ((execution.state='closed' AND execution.lease_expires_at IS NULL AND execution.terminal_at IS NOT NULL
				AND NOT EXISTS (SELECT 1 FROM run_fork_selected_contract_runtime_executions current WHERE current.fork_run_id=run.run_id AND current.state<>'closed'))
			 OR ($5 AND (execution.state IN ('running','quiesced') OR (run.status='live' AND execution.state='prepared'))))`,
		runID, bundleHash, includePaused, historical, includePending).Scan(&requestRaw, &resultRaw, &sourceRunID, &kind, &revision, &eventID, &executionState, &status, &pausedControl)
	if errors.Is(err, sql.ErrNoRows) {
		return forkHandoffAbsent, nil
	}
	if err != nil {
		return forkHandoffAbsent, fmt.Errorf("read committed live handoff: %w", err)
	}
	var request runfork.ForkOperationRequest
	var result runfork.ForkOperationResult
	if err := canonicaljson.DecodeInto(requestRaw, &request); err != nil {
		return forkHandoffAbsent, err
	}
	if err := canonicaljson.DecodeInto(resultRaw, &result); err != nil {
		return forkHandoffAbsent, err
	}
	if _, _, err := request.Canonical(); err != nil {
		return forkHandoffAbsent, err
	}
	if err := result.Validate(request, runID); err != nil {
		return forkHandoffAbsent, err
	}
	_, start, err := runforkrevision.LoadStartProjection(ctx, q, runID)
	if err != nil {
		return forkHandoffAbsent, err
	}
	if request.SourceRunID != sourceRunID || result.BundleHash != start.SourceBundleHash ||
		string(result.ForkPoint.Kind) != kind || result.ForkPoint.Revision != revision || result.ForkPoint.EventID != eventID.String {
		return forkHandoffAbsent, errors.New("committed live handoff contradicts its exact selected lineage")
	}
	if result.ForkRunStatus != runfork.RunForkLiveStatus {
		return forkHandoffAbsent, nil
	}
	if paused != nil && status == "paused" {
		if !pausedControl {
			return forkHandoffAbsent, nil
		}
		*paused = executionState == "closed"
	}
	if executionState == "closed" {
		return ForkHandoffComplete, nil
	}
	return ForkHandoffPending, nil
}
