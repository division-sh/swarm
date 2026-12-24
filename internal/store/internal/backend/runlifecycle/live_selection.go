package runlifecycle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
	"github.com/lib/pq"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func (s *RunLifecyclePostgresOwner) LoadLiveRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LiveRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	return loadLiveRun(ctx, s.backend, scope)
}

func (s *RunLifecycleSQLiteOwner) LoadLiveRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LiveRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	return loadLiveRun(ctx, s.backend, scope)
}

func (s *RunLifecyclePostgresOwner) LoadOrdinaryStartupLiveRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LiveRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	return loadOrdinaryStartupLiveRun(ctx, scope, s.backend.RunReadTransaction)
}

func (s *RunLifecycleSQLiteOwner) LoadOrdinaryStartupLiveRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LiveRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	return loadOrdinaryStartupLiveRun(ctx, scope, s.backend.RunReadTransaction)
}

func loadOrdinaryStartupLiveRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope, read func(context.Context, func(context.Context, *sql.Tx) error) error) (run runtimerunlifecycle.LiveRun, found bool, err error) {
	err = read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		observed, present, err := loadLiveRun(ctx, tx, scope)
		if err != nil || !present {
			return err
		}
		handoff, err := sourceadmission.ObserveStandingForkHandoff(ctx, tx, observed.RunID, observed.Source.BundleHash())
		if err == nil && handoff != sourceadmission.ForkHandoffPending {
			run, found = observed, true
		}
		return err
	})
	return run, found && err == nil, err
}

func (s *RunLifecyclePostgresOwner) LoadLandingRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LandingRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LandingRun{}, false, err
	}
	return loadLandingRun(ctx, s.backend, scope)
}

func (s *RunLifecycleSQLiteOwner) LoadLandingRun(ctx context.Context, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LandingRun, bool, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LandingRun{}, false, err
	}
	return loadLandingRun(ctx, s.backend, scope)
}

func loadLandingRun(ctx context.Context, q rowQueryer, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LandingRun, bool, error) {
	if err := scope.Validate(); err != nil {
		return runtimerunlifecycle.LandingRun{}, false, err
	}
	result := runtimerunlifecycle.LandingRun{LiveRun: runtimerunlifecycle.LiveRun{Scope: scope}}
	var bundleHash string
	err := q.QueryRowContext(ctx, `SELECT run_id,bundle_hash,status FROM runs
		WHERE flow_path=$1 AND landing_run=TRUE`, scope.FlowPath).Scan(&result.RunID, &bundleHash, &result.State)
	if errors.Is(err, sql.ErrNoRows) {
		return runtimerunlifecycle.LandingRun{}, false, nil
	}
	if err != nil {
		return runtimerunlifecycle.LandingRun{}, false, fmt.Errorf("read landing run: %w", err)
	}
	result.Source, err = runtimecorrelation.DecodeSourceArtifactFact(bundleHash)
	return result, err == nil, err
}

// Only creation/transition to live writes this fact, in the same transaction.
func selectLandingRunTx(ctx context.Context, tx *sql.Tx, runID string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET landing_run=FALSE
		WHERE flow_path=(SELECT flow_path FROM runs WHERE run_id=$1)
		AND run_id<>$1 AND landing_run=TRUE`, runID); err != nil {
		return fmt.Errorf("clear predecessor landing run: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET landing_run=TRUE
		WHERE run_id=$1 AND status='live' AND flow_path IS NOT NULL`, runID); err != nil {
		return fmt.Errorf("select landing run: %w", err)
	}
	return nil
}

func (s *RunLifecyclePostgresOwner) LoadRunLiveScope(ctx context.Context, runID string) (runtimerunlifecycle.LiveRunScope, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRunScope{}, err
	}
	return liveScopeForRun(ctx, s.backend, runID)
}

func (s *RunLifecycleSQLiteOwner) LoadRunLiveScope(ctx context.Context, runID string) (runtimerunlifecycle.LiveRunScope, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimerunlifecycle.LiveRunScope{}, err
	}
	return liveScopeForRun(ctx, s.backend, runID)
}

func loadLiveRun(ctx context.Context, q rowQueryer, scope runtimerunlifecycle.LiveRunScope) (runtimerunlifecycle.LiveRun, bool, error) {
	if err := scope.Validate(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	result := runtimerunlifecycle.LiveRun{Scope: scope}
	var bundleHash string
	var err error
	if scenarioexecution.HasPrivateRunScope(ctx) {
		selected, ok := scenarioexecution.PrivateRunScopeFromContext(ctx)
		if !ok || selected.FlowPath != scope.FlowPath {
			return result, false, fmt.Errorf("private scenario live selection requires its exact run scope")
		}
		err = q.QueryRowContext(ctx, `SELECT r.run_id,r.bundle_hash FROM runs r
			LEFT JOIN run_scenario_execution_profiles p ON p.run_id=r.run_id
			WHERE r.run_id=$1 AND r.status='running' AND COALESCE(p.profile_id,'')=$2
			AND COALESCE(p.profile_digest,'')=$3 AND COALESCE(p.effective_source_digest,'')=$4
			AND r.bundle_hash=$5`, selected.RunID, selected.ProfileID, selected.ProfileDigest,
			selected.EffectiveSourceDigest, selected.Source.BundleHash()).Scan(&result.RunID, &bundleHash)
	} else {
		err = q.QueryRowContext(ctx, `SELECT run_id,bundle_hash FROM runs
			WHERE flow_path=$1 AND status='live'`, scope.FlowPath).Scan(&result.RunID, &bundleHash)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return runtimerunlifecycle.LiveRun{}, false, nil
	}
	if err != nil {
		return runtimerunlifecycle.LiveRun{}, false, fmt.Errorf("read live run: %w", err)
	}
	result.Source, err = runtimecorrelation.DecodeSourceArtifactFact(bundleHash)
	return result, err == nil, err
}

func liveScopeForRun(ctx context.Context, q rowQueryer, runID string) (runtimerunlifecycle.LiveRunScope, error) {
	var scope runtimerunlifecycle.LiveRunScope
	err := q.QueryRowContext(ctx, `SELECT COALESCE(flow_path,'') FROM runs WHERE run_id=$1`, runID).Scan(&scope.FlowPath)
	if errors.Is(err, sql.ErrNoRows) {
		return scope, &runtimerunlifecycle.RunNotFoundError{RunID: runID}
	}
	if err != nil || scope.Empty() {
		return scope, err
	}
	return scope, scope.Validate()
}

// LiveRunForTargetTx uses the same flow selector as SelectLiveRunTx, then locks
// that predecessor before its accepted-work fence is inspected by activation.
func LiveRunForTargetTx(ctx context.Context, tx *sql.Tx, runID string, postgres bool) (runtimerunlifecycle.LiveRun, bool, error) {
	var scope runtimerunlifecycle.LiveRunScope
	var err error
	expectedState := runtimerunlifecycle.StateLive
	privateScenario := scenarioexecution.HasPrivateRunScope(ctx)
	if privateScenario {
		selected, ok := scenarioexecution.PrivateRunScopeFromContext(ctx)
		if !ok || selected.RunID != runID {
			return runtimerunlifecycle.LiveRun{}, false, fmt.Errorf("private scenario handoff requires its exact run scope")
		}
		scope.FlowPath, expectedState = selected.FlowPath, runtimerunlifecycle.StateRunning
	} else {
		scope, err = liveScopeForRun(ctx, tx, runID)
	}
	if err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	if err := scope.Validate(); err != nil {
		return runtimerunlifecycle.LiveRun{}, false, err
	}
	var live runtimerunlifecycle.LiveRun
	if !privateScenario {
		var found bool
		live, found, err = loadLiveRun(ctx, tx, scope)
		if err != nil || !found {
			return live, found, err
		}
		runID = live.RunID
	}
	query := `SELECT status FROM runs WHERE run_id=$1`
	if postgres {
		query += ` FOR UPDATE`
	}
	var status string
	if err := tx.QueryRowContext(ctx, query, runID).Scan(&status); err != nil {
		return live, false, err
	}
	if status != string(expectedState) {
		return live, false, runtimerunlifecycle.ErrLiveRunChanged
	}
	if privateScenario {
		return loadLiveRun(ctx, tx, scope)
	}
	return live, true, nil
}

func requireCreateScope(ctx context.Context, tx *sql.Tx, request runtimerunlifecycle.CreateRequest) error {
	scope, err := liveScopeForRun(ctx, tx, request.RunID)
	if err != nil {
		return err
	}
	if scope != request.LiveScope {
		return errors.New("run creation conflicts with its original flow")
	}
	return nil
}

func continueTargetState(ctx context.Context, tx *sql.Tx, postgres bool, state runtimeruncontrol.State) (runtimerunlifecycle.State, error) {
	scope, err := liveScopeForRun(ctx, tx, state.RunID)
	if err != nil {
		return "", err
	}
	if !scope.Empty() {
		return runtimerunlifecycle.StateLive, nil
	}
	return runtimerunlifecycle.StateRunning, nil
}

func rejectLiveRunStop(ctx context.Context, tx *sql.Tx, runID string) (bool, error) {
	var status string
	var flowPath sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT status,flow_path FROM runs WHERE run_id=$1`, runID).Scan(&status, &flowPath); err != nil {
		return false, err
	}
	if status == string(runtimerunlifecycle.StateLive) {
		return true, &runtimeruncontrol.StateError{Err: runtimeruncontrol.ErrNotPaused, RunID: runID, CurrentStatus: status, Detail: "pause the live run before stopping it"}
	}
	return flowPath.Valid, nil
}

func classifyLiveClaimFailure(ctx context.Context, q rowQueryer, runID string, err error) error {
	if !isLiveClaimConflict(err) || ctx.Err() != nil {
		return err
	}
	scope, readErr := liveScopeForRun(ctx, q, runID)
	if readErr != nil || scope.Empty() {
		return errors.Join(err, readErr)
	}
	return classifyLiveScopeClaimFailure(ctx, q, scope, runID, err)
}

func isLiveClaimConflict(err error) bool {
	var pg *pq.Error
	var sq *sqlite.Error
	return errors.As(err, &pg) && pg.Code == "23505" && pg.Constraint == "idx_runs_live_flow" ||
		errors.As(err, &sq) && sq.Code() == sqlite3.SQLITE_CONSTRAINT_UNIQUE
}

func classifyLiveScopeClaimFailure(ctx context.Context, q rowQueryer, scope runtimerunlifecycle.LiveRunScope, runID string, err error) error {
	if !isLiveClaimConflict(err) || scope.Empty() || ctx.Err() != nil {
		return err
	}
	current, found, readErr := loadLiveRun(ctx, q, scope)
	if readErr != nil || !found || current.RunID == runID {
		return errors.Join(err, readErr)
	}
	return errors.Join(&runtimerunlifecycle.LiveRunConflictError{Scope: scope, LiveRunID: current.RunID}, err)
}

// Publication calls this only after its native mutation has settled.
func (s *RunLifecyclePostgresOwner) ClassifyLiveRunCreationFailure(ctx context.Context, scope runtimerunlifecycle.LiveRunScope, runID string, err error) error {
	return classifyLiveScopeClaimFailure(ctx, s.backend, scope, runID, err)
}

func (s *RunLifecycleSQLiteOwner) ClassifyLiveRunCreationFailure(ctx context.Context, scope runtimerunlifecycle.LiveRunScope, runID string, err error) error {
	return classifyLiveScopeClaimFailure(ctx, s.backend, scope, runID, err)
}

type liveSelectionMutation interface {
	pauseLive(context.Context, *sql.Tx, *mutationprotocol.Attempt, runtimeruncontrol.State, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error)
	resumeLive(context.Context, *sql.Tx, *mutationprotocol.Attempt, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error)
}

func (m postgresRunLifecycleMutation) pauseLive(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, state runtimeruncontrol.State, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error) {
	return m.store.pauseRunControlTx(ctx, tx, attempt, state, req)
}

func (m sqliteRunLifecycleMutation) pauseLive(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, state runtimeruncontrol.State, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error) {
	return m.store.pauseRunControlTx(ctx, tx, attempt, state, req)
}

func (m postgresRunLifecycleMutation) resumeLive(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error) {
	state, err := lockRunControlState(ctx, tx, req.RunID)
	if err != nil {
		return state, err
	}
	if state.ControlStatus != "" {
		return m.store.continueRunControlTx(ctx, tx, attempt, state, req)
	}
	// A newly materialized child is paused without an operator control row.
	_, err = m.TransitionActive(ctx, runtimerunlifecycle.ActiveTransitionRequest{RunID: req.RunID, State: runtimerunlifecycle.StateLive})
	state.Status = string(runtimerunlifecycle.StateLive)
	return state, err
}

func (m sqliteRunLifecycleMutation) resumeLive(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.State, error) {
	state, err := loadSQLiteRunControlState(ctx, tx, req.RunID)
	if err != nil {
		return state, err
	}
	if state.ControlStatus != "" {
		return m.store.continueRunControlTx(ctx, tx, attempt, state, req)
	}
	_, err = m.TransitionActive(ctx, runtimerunlifecycle.ActiveTransitionRequest{RunID: req.RunID, State: runtimerunlifecycle.StateLive})
	state.Status = string(runtimerunlifecycle.StateLive)
	return state, err
}

// SelectLiveRunTx is part of activation's native attempt, never a second commit.
func (s *RunLifecyclePostgresOwner) SelectLiveRunTx(ctx context.Context, attempt *mutationprotocol.Attempt, runID string, now time.Time) (string, error) {
	var paused string
	err := attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) (err error) {
		paused, err = selectLiveRunTx(ctx, tx, attempt, postgresRunLifecycleMutation{store: s, tx: tx, attempt: attempt}, runID, now)
		return err
	})
	return paused, err
}

func (s *RunLifecycleSQLiteOwner) SelectLiveRunTx(ctx context.Context, attempt *mutationprotocol.Attempt, runID string, now time.Time) (string, error) {
	var paused string
	err := attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) (err error) {
		paused, err = selectLiveRunTx(ctx, tx, attempt, sqliteRunLifecycleMutation{store: s, tx: tx, attempt: attempt}, runID, now)
		return err
	})
	return paused, err
}

func selectLiveRunTx(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, mutation liveSelectionMutation, runID string, now time.Time) (string, error) {
	scope, err := liveScopeForRun(ctx, tx, runID)
	if err != nil {
		return "", err
	}
	if err := scope.Validate(); err != nil {
		return "", err
	}
	previous, found, err := loadLiveRun(ctx, tx, scope)
	if err != nil {
		return "", err
	}
	if found && previous.RunID == runID {
		return "", nil
	}
	if found {
		req := runtimeruncontrol.TransitionRequest{RunID: previous.RunID, Now: now, Reason: "fork_live_switch", ControlledBy: "run.fork"}
		_, err := mutation.pauseLive(ctx, tx, attempt, runtimeruncontrol.State{RunID: previous.RunID, Status: string(runtimerunlifecycle.StateLive), BundleHash: previous.Source.BundleHash()}, req)
		if err != nil {
			return "", err
		}
		scope, err := runtimeauthoractivity.BundleScopeForTarget(ctx, previous.Source.BundleHash())
		if err != nil {
			return "", err
		}
		if err := recordRunControlTransition(ctx, attempt, previous.RunID, scope, req, "paused"); err != nil {
			return "", err
		}
	}
	req := runtimeruncontrol.TransitionRequest{RunID: runID, Now: now, Reason: "fork_live_switch", ControlledBy: "run.fork"}
	selected, err := mutation.resumeLive(ctx, tx, attempt, req)
	if err != nil {
		return "", err
	}
	activityScope, err := runtimeauthoractivity.BundleScopeForTarget(ctx, selected.BundleHash)
	if err != nil {
		return "", err
	}
	if err := recordRunControlTransition(ctx, attempt, selected.RunID, activityScope, req, "resumed"); err != nil {
		return "", err
	}
	return previous.RunID, nil
}
