package runforkpersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	runtimeownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	storeeffects "github.com/division-sh/swarm/internal/store/internal/backend/effectpersistence"
	generationauthority "github.com/division-sh/swarm/internal/store/internal/backend/generationauthority"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	privaterunlifecycle "github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
	"github.com/google/uuid"
)

type selectedRecoveryTxOwner interface {
	MarkTerminalTx(context.Context, *mutationprotocol.Attempt, runlifecycle.TerminalRequest, *privaterunlifecycle.ChannelCardChanges) (runlifecycle.Snapshot, runlifecycle.MutationDisposition, error)
	RecoverSelectedForkEffectsTx(context.Context, *mutationprotocol.Attempt, string, runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error)
	CanResumeSelectedProviderEffectsTx(context.Context, *mutationprotocol.Attempt, string, runtimeeffects.RecoveryRequest) (bool, error)
	HasSelectedCanceledOriginsTx(context.Context, *mutationprotocol.Attempt, string) (bool, error)
	ListSelectedCanceledTurnRecoveriesTx(context.Context, *mutationprotocol.Attempt, string, runtimeeffects.RecoveryRequest) ([]runtimeeffects.TurnExecutionResult, error)
	CommitSelectedCanceledTurnRecoveryTx(context.Context, *mutationprotocol.Attempt, string, runtimeeffects.CanceledTurnCommand) (runtimeeffects.CanceledTurnCommit, error)
}

func (s *RunForkPostgresOwner) ListSelectedForkRecoveryEntries(ctx context.Context) ([]runfork.SelectedForkRecoveryEntry, error) {
	var entries []runfork.SelectedForkRecoveryEntry
	err := s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var err error
		entries, err = listSelectedForkRecoveryEntries(ctx, tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func (s *RunForkSQLiteOwner) ListSelectedForkRecoveryEntries(ctx context.Context) ([]runfork.SelectedForkRecoveryEntry, error) {
	var entries []runfork.SelectedForkRecoveryEntry
	err := s.backend.RunReadTransaction(ctx, func(txctx context.Context, tx *sql.Tx) error {
		var err error
		entries, err = listSelectedForkRecoveryEntries(txctx, tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

func listSelectedForkRecoveryEntries(ctx context.Context, tx *sql.Tx) ([]runfork.SelectedForkRecoveryEntry, error) {
	rows, err := tx.QueryContext(ctx, `SELECT b.fork_run_id,r.bundle_hash FROM run_fork_selected_contract_bindings b JOIN runs r ON r.run_id=b.fork_run_id ORDER BY b.fork_run_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []runfork.SelectedForkRecoveryEntry
	for rows.Next() {
		var e runfork.SelectedForkRecoveryEntry
		if err := rows.Scan(&e.Binding.ForkRunID, &e.BundleHash); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for i := range entries {
		entries[i].Binding, err = loadRunForkSelectedContractBinding(ctx, tx, entries[i].Binding.ForkRunID)
		if err != nil {
			return nil, err
		}
	}
	return entries, nil
}

func (s *RunForkPostgresOwner) RecoverSelectedFork(ctx context.Context, req runcontrol.SelectedForkRecoveryRequest) (runfork.SelectedForkRecoveryResult, error) {
	if !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedForkRecover, s) {
		var recovered runfork.SelectedForkRecoveryResult
		err := runPreparedForkOperation(ctx, s.processOperations, runtimeownership.PreparedForkRecoverOperation(s, req, &recovered))
		return recovered, err
	}
	if err := req.Validate(); err != nil {
		return runfork.SelectedForkRecoveryResult{}, err
	}
	var changes privaterunlifecycle.ChannelCardChanges
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runfork.SelectedForkRecoveryResult, error) {
		changes = privaterunlifecycle.ChannelCardChanges{}
		var recovered runfork.SelectedForkRecoveryResult
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, err = s.PrepareSelectedTurnOwnershipTx(txctx, tx, req.Entry.Binding.ForkRunID)
			if err != nil {
				return err
			}
			if err := admitSelectedRecoveryTx(txctx, tx, req, false); err != nil {
				return err
			}
			snapshot, err := s.LoadSnapshotTx(txctx, tx, req.Entry.Binding.ForkRunID, true)
			if err != nil {
				return err
			}
			recovered, err = recoverSelectedForkTx(txctx, tx, s, attempt, snapshot, req, false, &changes)
			return err
		})
		return recovered, err
	})
	if !result.Acknowledged() {
		return runfork.SelectedForkRecoveryResult{}, result.Err()
	}
	recovered, _ := result.Value()
	for index := range recovered.CanceledTurns {
		recovered.CanceledTurns[index] = storeeffects.AcknowledgeCanceledTurn(recovered.CanceledTurns[index], true)
	}
	return recovered, errors.Join(result.Err(), s.publishChannelChanges(result.Acknowledged(), changes.Changed || recovered.Effects.ChannelSourcesChanged))
}

func (s *RunForkSQLiteOwner) RecoverSelectedFork(ctx context.Context, req runcontrol.SelectedForkRecoveryRequest) (runfork.SelectedForkRecoveryResult, error) {
	if !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedForkRecover, s) {
		var recovered runfork.SelectedForkRecoveryResult
		err := runPreparedForkOperation(ctx, s.processOperations, runtimeownership.PreparedForkRecoverOperation(s, req, &recovered))
		return recovered, err
	}
	if err := req.Validate(); err != nil {
		return runfork.SelectedForkRecoveryResult{}, err
	}
	if err := s.requireCurrentSchema(); err != nil {
		return runfork.SelectedForkRecoveryResult{}, err
	}
	var changes privaterunlifecycle.ChannelCardChanges
	result := mutationprotocol.RunSQLite(ctx, s.backend, "recover selected fork", mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runfork.SelectedForkRecoveryResult, error) {
		changes = privaterunlifecycle.ChannelCardChanges{}
		var recovered runfork.SelectedForkRecoveryResult
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, err = s.PrepareSelectedTurnOwnershipTx(txctx, tx, req.Entry.Binding.ForkRunID)
			if err != nil {
				return err
			}
			if _, err := mutationprotocol.RunRowLock(txctx, tx, req.Entry.Binding.ForkRunID, true); err != nil {
				return err
			}
			if err := admitSelectedRecoveryTx(txctx, tx, req, true); err != nil {
				return err
			}
			snapshot, err := s.LoadSnapshotTx(txctx, tx, req.Entry.Binding.ForkRunID)
			if err != nil {
				return err
			}
			recovered, err = recoverSelectedForkTx(txctx, tx, s, attempt, snapshot, req, true, &changes)
			return err
		})
		return recovered, err
	})
	if !result.Acknowledged() {
		return runfork.SelectedForkRecoveryResult{}, result.Err()
	}
	recovered, _ := result.Value()
	for index := range recovered.CanceledTurns {
		recovered.CanceledTurns[index] = storeeffects.AcknowledgeCanceledTurn(recovered.CanceledTurns[index], true)
	}
	return recovered, errors.Join(result.Err(), s.publishChannelChanges(result.Acknowledged(), changes.Changed || recovered.Effects.ChannelSourcesChanged))
}

func admitSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, req runcontrol.SelectedForkRecoveryRequest, sqlite bool) error {
	if _, err := authoractivity.BundleScopeForSource(ctx, req.Entry.BundleHash); err != nil {
		return err
	}
	current, err := generationauthority.ProcessAuthorityCurrent(ctx, tx, req.Process, sqlite, true)
	if err != nil {
		return err
	}
	if !current {
		return fmt.Errorf("selected recovery process is not current")
	}
	return nil
}

type selectedRecoveryRecord struct {
	runfork.SelectedForkRecoveryResult
	binding      runfork.RunForkSelectedContractBinding
	preparation  runfork.SelectedForkPreparationBinding
	state        string
	failure      *failures.Envelope
	hasExecution bool
}

// This is the retained-evidence reader for both boot recovery and verification.
// Only the mutation caller requests a row lock; no authority is fabricated here.
func loadSelectedRecoveryRecordTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, entry runfork.SelectedForkRecoveryEntry, sqlite, lock bool) (selectedRecoveryRecord, error) {
	runID := entry.Binding.ForkRunID
	result := selectedRecoveryRecord{SelectedForkRecoveryResult: runfork.SelectedForkRecoveryResult{RunID: runID}}
	binding, err := loadRunForkSelectedContractBinding(ctx, tx, runID)
	if err != nil {
		return result, err
	}
	if binding.Owner != entry.Binding.Owner || binding.BindingID != entry.Binding.BindingID ||
		binding.ForkRunID != entry.Binding.ForkRunID || binding.SourceRunID != entry.Binding.SourceRunID ||
		binding.ForkPoint.Kind != entry.Binding.ForkPoint.Kind ||
		binding.ForkPoint.Revision != entry.Binding.ForkPoint.Revision ||
		binding.ForkPoint.EventID != entry.Binding.ForkPoint.EventID ||
		binding.ContractSelection != entry.Binding.ContractSelection ||
		binding.TargetRootReference != entry.Binding.TargetRootReference ||
		!binding.CreatedAt.Equal(entry.Binding.CreatedAt) || snapshot.BundleHash != entry.BundleHash {
		return result, fmt.Errorf("selected recovery binding changed")
	}
	wantOrigin, err := runlifecycle.ForkMaterializationRunOrigin(binding.SourceRunID, binding.ForkPoint.Kind, binding.ForkPoint.Revision, binding.ForkPoint.EventID)
	if err != nil {
		return result, err
	}
	if !snapshot.Origin.Equal(wantOrigin) {
		return result, fmt.Errorf("selected recovery fork origin differs from its fixed binding")
	}
	result.binding = binding
	result.Operation, err = loadSelectedForkRecoveryOperationTx(ctx, tx, binding, snapshot.BundleHash, !sqlite && lock)
	if err != nil {
		return result, err
	}
	result, err = loadSelectedRecoveryExecutionTx(ctx, tx, snapshot, result, sqlite, lock)
	if err != nil || binding.TargetRootReference == snapshot.RootReference {
		return result, err
	}
	// A changed root is valid only after the immutable live handoff. Recovery
	// must not resume an executor recorded under the earlier root.
	settled, complete, err := settledSelectedRecoveryTx(ctx, tx, snapshot, result, sqlite, lock)
	if err != nil {
		return result, err
	}
	if !complete {
		return result, fmt.Errorf("selected recovery binding changed")
	}
	if settled.Disposition == runfork.SelectedForkRecoveryTerminal {
		handedOff, err := sourceadmission.ObserveHistoricalLiveHandoff(ctx, tx, result.RunID, snapshot.BundleHash)
		if err != nil {
			return result, err
		}
		if !handedOff {
			return result, fmt.Errorf("selected recovery binding changed without a completed live handoff")
		}
	}
	effectsSettled, err := selectedForkRecoveryEffectsSettledTx(ctx, tx, result.RunID)
	if err != nil {
		return result, err
	}
	if !effectsSettled {
		return result, fmt.Errorf("closed selected execution retains unsettled effects")
	}
	result.SelectedForkRecoveryResult = settled
	return result, nil
}

func loadSelectedRecoveryExecutionTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, result selectedRecoveryRecord, sqlite, lock bool) (selectedRecoveryRecord, error) {
	runID, binding := result.RunID, result.binding
	query := `SELECT execution_id,state,preparation_binding,preparation_fingerprint,failure,
		source_run_id,binding_id,fork_point_kind,fork_revision,COALESCE(CAST(fork_event_id AS TEXT),''),generation,fence_generation,executable_coordinate_fingerprint,
		admission_fingerprint,container_plan_fingerprint,actor_census_fingerprint,effective_config_fingerprint,
		declaration_plan_fingerprint,declaration_plan
		FROM run_fork_selected_contract_runtime_executions WHERE fork_run_id=$1 ORDER BY generation DESC LIMIT 1`
	if !sqlite && lock {
		query += ` FOR UPDATE`
	}
	var state, fingerprint string
	var raw, failureRaw, declarationRaw []byte
	var bindingID, pointKind string
	var forkRevision int64
	execution := runfork.SelectedContractRuntimeExecution{ForkRunID: runID}
	err := tx.QueryRowContext(ctx, query, runID).Scan(&result.ExecutionID, &state, &raw, &fingerprint, &failureRaw,
		&execution.SourceRunID, &bindingID, &pointKind, &forkRevision, &execution.ForkEventID, &execution.Generation, &execution.FenceGeneration,
		&execution.ExecutableCoordinateFingerprint, &execution.AdmissionFingerprint, &execution.ContainerPlanFingerprint,
		&execution.ActorCensusFingerprint, &execution.EffectiveConfigFingerprint, &execution.DeclarationPlanFingerprint, &declarationRaw)
	if err == sql.ErrNoRows {
		return selectedRecoveryWithoutExecution(snapshot, result)
	}
	if err != nil {
		return result, err
	}
	execution.ForkPoint = runfork.RunForkPoint{Kind: runfork.RunForkPointKind(pointKind), Revision: forkRevision, EventID: execution.ForkEventID}
	if err := execution.ForkPoint.Validate(); err != nil {
		return result, fmt.Errorf("selected recovery execution point: %w", err)
	}
	var preparation runfork.SelectedForkPreparationBinding
	if err := canonicaljson.DecodeInto(raw, &preparation); err != nil {
		return result, err
	}
	actual, err := preparation.Fingerprint()
	if err != nil {
		return result, err
	}
	if actual != fingerprint || preparation.ForkRunID != runID || preparation.SourceRunID != binding.SourceRunID ||
		!sameSelectedForkPointIdentity(preparation.ForkPoint, binding.ForkPoint) || preparation.ForkEventID != binding.ForkEventID {
		return result, fmt.Errorf("selected recovery preparation conflicts with binding")
	}
	execution.PreparationFingerprint = fingerprint
	coordinate, err := execution.CoordinateFingerprint()
	if err != nil {
		return result, err
	}
	id, idErr := uuid.Parse(result.ExecutionID)
	if idErr != nil || id == uuid.Nil || id.String() != result.ExecutionID || execution.Generation == 0 || execution.FenceGeneration == 0 ||
		bindingID != binding.BindingID || execution.SourceRunID != binding.SourceRunID ||
		!sameSelectedForkPointIdentity(execution.ForkPoint, binding.ForkPoint) ||
		coordinate != execution.ExecutableCoordinateFingerprint || execution.DeclarationPlanFingerprint != preparation.DeclarationPlanFingerprint {
		return result, fmt.Errorf("selected recovery execution conflicts with preparation")
	}
	if err := requireSelectedRecoveryDeclarations(ctx, tx, runID, declarationRaw, execution.DeclarationPlanFingerprint, preparation.Coordinates.BundleHash); err != nil {
		return result, err
	}
	var failure *failures.Envelope
	if len(failureRaw) != 0 && string(failureRaw) != "null" {
		envelope, err := failures.UnmarshalEnvelope(failureRaw)
		if err != nil {
			return result, err
		}
		failure = &envelope
	}
	result.binding, result.preparation = binding, preparation
	result.state, result.failure, result.hasExecution = state, failure, true
	return result, nil
}

func requireSelectedRecoveryDeclarations(ctx context.Context, tx *sql.Tx, runID string, raw []byte, fingerprint, bundleHash string) error {
	_, start, err := runforkrevision.LoadStartProjection(ctx, tx, runID)
	if err != nil {
		return err
	}
	if bundleHash != start.SourceBundleHash {
		return fmt.Errorf("selected recovery preparation conflicts with binding")
	}
	var declarations agenttopology.SelectedDeclarationPlan
	if err := canonicaljson.DecodeInto(raw, &declarations); err != nil {
		return err
	}
	if err := declarations.Validate(); err != nil {
		return err
	}
	if declarations.Revision != fingerprint || declarations.BundleHash != bundleHash {
		return fmt.Errorf("selected recovery declarations conflict with preparation")
	}
	return nil
}

func selectedRecoveryWithoutExecution(snapshot runlifecycle.Snapshot, result selectedRecoveryRecord) (selectedRecoveryRecord, error) {
	result.Disposition = runfork.SelectedForkRecoveryStaged
	if snapshot.State.Terminal() {
		result.Disposition = runfork.SelectedForkRecoveryTerminal
	} else if result.Operation != nil && result.Operation.Status == runfork.ForkOperationMaterialized {
		if snapshot.State != runlifecycle.StatePaused {
			return result, fmt.Errorf("materialized selected recovery child is not paused")
		}
		result.Disposition = runfork.SelectedForkRecoveryResume
	} else if result.Operation != nil && result.Operation.Status == runfork.ForkOperationActivated {
		return result, fmt.Errorf("activated selected recovery lacks execution evidence")
	}
	if snapshot.State == runlifecycle.StateRunning {
		return result, fmt.Errorf("selected running fork lacks execution evidence")
	}
	return result, nil
}

func recoverSelectedForkTx(ctx context.Context, tx *sql.Tx, owner selectedRecoveryTxOwner, attempt *mutationprotocol.Attempt, snapshot runlifecycle.Snapshot, req runcontrol.SelectedForkRecoveryRequest, sqlite bool, changes *privaterunlifecycle.ChannelCardChanges) (runfork.SelectedForkRecoveryResult, error) {
	record, err := loadSelectedRecoveryRecordTx(ctx, tx, snapshot, req.Entry, sqlite, true)
	result := record.SelectedForkRecoveryResult
	if needsPausedRecoveryCheck(req, snapshot, record, err) {
		if err != nil {
			return result, pausedRecoveryError(req.Entry.Binding.ForkRunID, err)
		}
		result, err = recoverPausedActivatedSelectedForkTx(ctx, tx, owner, attempt, snapshot, req, sqlite, record)
		return result, pausedRecoveryError(req.Entry.Binding.ForkRunID, err)
	}
	if err != nil {
		return result, err
	}
	if !record.hasExecution {
		if len(req.Cancellations) != 0 {
			return result, fmt.Errorf("selected cancellation recovery lacks predecessor execution")
		}
		return planUnexecutedSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite)
	}
	preparation, state := record.preparation, record.state
	pending, err := owner.HasSelectedCanceledOriginsTx(ctx, attempt, result.ExecutionID)
	if err != nil {
		return result, err
	}
	settled, complete, err := settledSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, true)
	if err != nil || complete && !pending && len(req.Cancellations) == 0 {
		return settled, err
	}
	if complete && settled.Disposition == runfork.SelectedForkRecoveryControlOnly {
		return result, errors.New("closed live handoff retains selected cancellation work")
	}
	current, err := generationauthority.PreparedProcessCurrent(ctx, tx, preparation.Coordinates, preparation.ProcessGeneration, sqlite, false)
	if err != nil {
		return result, err
	}
	if current {
		if len(req.Cancellations) != 0 {
			return result, fmt.Errorf("selected cancellation recovery cannot acquire a current process origin")
		}
		result.Disposition = runfork.SelectedForkRecoveryCurrent
		return result, nil
	}
	// The shared loader already proved this original native admitted execution's
	// exact preparation, fingerprint and fork/declaration/origin correspondence.
	// This check orders that evidence against the fenced current process; a
	// different UUID or lower number alone would not establish provenance.
	if preparation.ProcessGeneration >= req.Process.Generation || preparation.Coordinates.ProcessAuthorityID == req.Process.LeaseID {
		return result, fmt.Errorf("selected recovery admitted preparation is not from an earlier process generation")
	}
	var canceled []runtimeeffects.CanceledTurnCommit
	for _, command := range req.Cancellations {
		committed, err := owner.CommitSelectedCanceledTurnRecoveryTx(ctx, attempt, result.ExecutionID, command)
		if err != nil {
			return result, err
		}
		canceled = append(canceled, committed)
	}
	if resumed, ready, err := resumeSelectedProviderForkTx(ctx, tx, owner, attempt, snapshot, req, sqlite, record, pending); err != nil || ready {
		return resumed, err
	}
	plan, err := planSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, true)
	if err != nil {
		return result, err
	}
	result = plan.SelectedForkRecoveryResult
	result.CanceledTurns = canceled
	if err := retireSelectedRecoveryPredecessorTx(ctx, tx, result, state, req.Effects.Now()); err != nil {
		return result, err
	}
	if result.Disposition == runfork.SelectedForkRecoveryFailed {
		return recoverFailedSelectedForkTx(ctx, tx, owner, attempt, snapshot, req, sqlite, record, plan, result, changes)
	}
	if !pending {
		return result, nil
	}
	result.Effects, err = owner.RecoverSelectedForkEffectsTx(ctx, attempt, result.ExecutionID, req.Effects)
	if err != nil {
		return result, err
	}
	result.PendingCancellations, err = owner.ListSelectedCanceledTurnRecoveriesTx(ctx, attempt, result.ExecutionID, req.Effects)
	return result, err
}

func needsPausedRecoveryCheck(req runcontrol.SelectedForkRecoveryRequest, snapshot runlifecycle.Snapshot, record selectedRecoveryRecord, err error) bool {
	return snapshot.State == runlifecycle.StatePaused && (err != nil || isPausedActivatedSelectedRecovery(snapshot, record))
}

func pausedRecoveryError(runID string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("fork %s: verify paused selected recovery: %w; restore the fork's exact retained evidence before starting serve", runID, err)
}

func recoverPausedActivatedSelectedForkTx(ctx context.Context, tx *sql.Tx, owner selectedRecoveryTxOwner, attempt *mutationprotocol.Attempt, snapshot runlifecycle.Snapshot, req runcontrol.SelectedForkRecoveryRequest, sqlite bool, record selectedRecoveryRecord) (runfork.SelectedForkRecoveryResult, error) {
	settled, complete, err := settledSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, true)
	if err != nil {
		return settled, err
	}
	if len(req.Cancellations) != 0 {
		return settled, errors.New("paused selected recovery cannot settle cancellation before Continue")
	}
	if complete {
		pending, err := owner.HasSelectedCanceledOriginsTx(ctx, attempt, settled.ExecutionID)
		if err == nil && pending {
			err = errors.New("closed live handoff retains selected cancellation work")
		}
		return settled, err
	}
	paused, _, err := planPausedActivatedSelectedRecovery(snapshot, record)
	if err != nil {
		return paused.SelectedForkRecoveryResult, err
	}
	p := record.preparation
	if p.ProcessGeneration >= req.Process.Generation || p.Coordinates.ProcessAuthorityID == req.Process.LeaseID {
		return paused.SelectedForkRecoveryResult, errors.New("paused selected recovery requires an abandoned predecessor")
	}
	return paused.SelectedForkRecoveryResult, nil
}

func planUnexecutedSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, record selectedRecoveryRecord, sqlite bool) (runfork.SelectedForkRecoveryResult, error) {
	if record.Disposition == runfork.SelectedForkRecoveryResume {
		plan, err := planSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, true)
		return plan.SelectedForkRecoveryResult, err
	}
	return record.SelectedForkRecoveryResult, nil
}

func resumeSelectedProviderForkTx(ctx context.Context, tx *sql.Tx, owner selectedRecoveryTxOwner, attempt *mutationprotocol.Attempt, snapshot runlifecycle.Snapshot, req runcontrol.SelectedForkRecoveryRequest, sqlite bool, record selectedRecoveryRecord, pending bool) (runfork.SelectedForkRecoveryResult, bool, error) {
	result := record.SelectedForkRecoveryResult
	disposition, eligible, err := selectedRecoveryContinuationDisposition(snapshot.State, record)
	if err != nil || !eligible || pending || len(req.Cancellations) != 0 {
		return result, false, err
	}
	ready, err := owner.CanResumeSelectedProviderEffectsTx(ctx, attempt, result.ExecutionID, req.Effects)
	if err != nil || !ready {
		return result, false, err
	}
	result.Disposition = disposition
	if err := retireSelectedRecoveryPredecessorTx(ctx, tx, result, record.state, req.Effects.Now()); err != nil {
		return result, false, err
	}
	effects, err := owner.RecoverSelectedForkEffectsTx(ctx, attempt, result.ExecutionID, req.Effects)
	if err != nil {
		return result, false, err
	}
	plan, err := planSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, true)
	if err != nil {
		return result, false, err
	}
	if plan.Disposition != disposition {
		return result, false, fmt.Errorf("selected provider retry settlement did not establish its exact continuation")
	}
	result = plan.SelectedForkRecoveryResult
	result.Effects = effects
	return result, true, nil
}

func recoverFailedSelectedForkTx(ctx context.Context, tx *sql.Tx, owner selectedRecoveryTxOwner, attempt *mutationprotocol.Attempt, snapshot runlifecycle.Snapshot, req runcontrol.SelectedForkRecoveryRequest, sqlite bool, record, plan selectedRecoveryRecord, result runfork.SelectedForkRecoveryResult, changes *privaterunlifecycle.ChannelCardChanges) (runfork.SelectedForkRecoveryResult, error) {
	runID, binding, state := result.RunID, record.binding, record.state
	failure := plan.failure
	failureRaw, err := json.Marshal(failure)
	if err != nil {
		return result, err
	}
	if state != "failed" {
		if _, err := tx.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions SET state='failed',fence_generation=fence_generation+1,lease_expires_at=NULL,failure=$2,terminal_at=$3,updated_at=$3 WHERE execution_id=$1`, result.ExecutionID, string(failureRaw), req.Effects.Now()); err != nil {
			return result, err
		}
	}
	result.Effects, err = owner.RecoverSelectedForkEffectsTx(ctx, attempt, result.ExecutionID, req.Effects)
	if err != nil {
		return result, err
	}
	result.PendingCancellations, err = owner.ListSelectedCanceledTurnRecoveriesTx(ctx, attempt, result.ExecutionID, req.Effects)
	if err != nil || len(result.PendingCancellations) != 0 {
		return result, err
	}
	if result.Operation != nil && result.Operation.Status == runfork.ForkOperationMaterialized {
		if err := settleInterruptedSelectedForkOperationTx(ctx, tx, binding, snapshot.BundleHash, *failure,
			result.Effects.OutcomeUncertain != 0 || failure.Class == failures.ClassOutcomeUncertain, req.Effects.Now(), !sqlite); err != nil {
			return result, err
		}
		result.Operation, err = loadSelectedForkRecoveryOperationTx(ctx, tx, binding, snapshot.BundleHash, !sqlite)
		if err != nil {
			return result, err
		}
	}
	if !snapshot.State.Terminal() {
		if _, _, err := owner.MarkTerminalTx(ctx, attempt, runlifecycle.TerminalRequest{RunID: runID, State: runlifecycle.StateFailed, Failure: failure, EndedAt: req.Effects.Now()}, changes); err != nil {
			return result, err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions SET state='closed' WHERE execution_id=$1 AND state='failed'`, result.ExecutionID); err != nil {
		return result, err
	}
	return result, nil
}

func retireSelectedRecoveryPredecessorTx(ctx context.Context, tx *sql.Tx, result runfork.SelectedForkRecoveryResult, state string, now time.Time) error {
	next := ""
	switch result.Disposition {
	case runfork.SelectedForkRecoveryResume, runfork.SelectedForkRecoveryActivate:
		if state != "closed" {
			next = "closed"
		}
	case runfork.SelectedForkRecoveryControlOnly:
		if state == "prepared" || state == "running" {
			next = "quiesced"
		}
	}
	if next == "" {
		return nil
	}
	res, err := tx.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions
		SET state=$4,fence_generation=fence_generation+1,lease_expires_at=NULL,terminal_at=$2,updated_at=$2
		WHERE execution_id=$1 AND state=$3 AND failure IS NULL`, result.ExecutionID, now, state, next)
	return requireExactlyOneMutation(res, err, "fence selected recovery predecessor")
}

func settledSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, record selectedRecoveryRecord, sqlite, lock bool) (runfork.SelectedForkRecoveryResult, bool, error) {
	result := record.SelectedForkRecoveryResult
	if record.state != "closed" || record.failure != nil {
		return result, false, nil
	}
	if result.Operation == nil || result.Operation.Status != runfork.ForkOperationActivated {
		return result, false, nil
	}
	if !snapshot.State.Terminal() {
		if result.Operation.Result == nil || result.Operation.Result.ForkRunStatus != runfork.RunForkLiveStatus {
			return result, false, nil
		}
		handedOff, err := sourceadmission.ObserveRetainedLiveHandoff(ctx, tx, result.RunID, snapshot.BundleHash)
		if err != nil {
			return result, false, err
		}
		if !handedOff {
			return result, false, errors.New("closed live recovery lacks its exact immutable handoff")
		}
	}
	active, err := selectedForkActiveEffectsTx(ctx, tx, result.ExecutionID)
	if err != nil {
		return result, false, err
	}
	if active {
		return result, false, fmt.Errorf("closed selected execution retains unsettled effects")
	}
	result.Disposition = runfork.SelectedForkRecoveryTerminal
	if !snapshot.State.Terminal() {
		result.Disposition = runfork.SelectedForkRecoveryControlOnly
	}
	return result, true, nil
}

// Planning consumes only recorded facts. Process authority, fencing, effect
// settlement and terminal mutations remain exclusively in boot recovery.
func planSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, record selectedRecoveryRecord, sqlite, lock bool) (selectedRecoveryRecord, error) {
	result := record
	settled, complete, err := settledSelectedRecoveryTx(ctx, tx, snapshot, record, sqlite, lock)
	if err != nil || complete {
		result.SelectedForkRecoveryResult = settled
		return result, err
	}
	if paused, found, err := planPausedActivatedSelectedRecovery(snapshot, record); found {
		return paused, err
	}
	disposition, eligible, err := selectedRecoveryContinuationDisposition(snapshot.State, record)
	if err != nil {
		return result, err
	}
	if eligible {
		settled := !record.hasExecution
		if record.hasExecution {
			settled, err = selectedForkRecoveryEffectsSettledTx(ctx, tx, result.RunID)
			if err != nil {
				return result, err
			}
			if !settled {
				settled, err = storeeffects.SelectedProviderEffectsSettledTx(ctx, tx, result.RunID, sqlite)
				if err != nil {
					return result, err
				}
			}
		}
		if settled {
			pins, err := selectedForkRecoveryPinsTx(ctx, tx, result.RunID, snapshot.BundleHash)
			if err != nil {
				return result, err
			}
			topologies, err := selectedForkRecoveryTopologiesTx(ctx, tx, result.RunID, snapshot.BundleHash)
			if err != nil {
				return result, err
			}
			result.Disposition = disposition
			result.Continuation = &runfork.SelectedForkContinuation{ForkRunStatus: string(snapshot.State), Pins: pins, AgentTopologies: topologies}
			return result, nil
		}
		return failedSelectedRecovery(record)
	}
	return planInterruptedSelectedRecoveryTx(ctx, tx, snapshot, record)
}

func isPausedActivatedSelectedRecovery(snapshot runlifecycle.Snapshot, record selectedRecoveryRecord) bool {
	return snapshot.State == runlifecycle.StatePaused && record.Operation != nil && record.Operation.Status == runfork.ForkOperationActivated
}

func planPausedActivatedSelectedRecovery(snapshot runlifecycle.Snapshot, record selectedRecoveryRecord) (selectedRecoveryRecord, bool, error) {
	if !isPausedActivatedSelectedRecovery(snapshot, record) {
		return record, false, nil
	}
	if !record.hasExecution || record.failure != nil || record.Operation.Result == nil || record.Operation.Result.ForkRunStatus != runfork.RunForkLiveStatus ||
		(record.state != "running" && record.state != "quiesced") {
		return record, true, fmt.Errorf("paused activated selected fork lacks exact unfinished execution evidence")
	}
	// This is not a completed handoff. Leave the predecessor and its effect
	// inventory intact until Continue can admit the child for execution.
	record.Disposition, record.Continuation = runfork.SelectedForkRecoveryControlOnly, nil
	return record, true, nil
}

func planInterruptedSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, snapshot runlifecycle.Snapshot, record selectedRecoveryRecord) (selectedRecoveryRecord, error) {
	result := record
	state, failure := record.state, record.failure
	if snapshot.State == runlifecycle.StatePaused && record.Operation == nil && failure == nil && (state == "prepared" || state == "running") {
		return planPausedUnkeyedSelectedRecoveryTx(ctx, tx, record)
	}
	if state == "failed" && failure == nil {
		return result, fmt.Errorf("failed selected execution lacks failure evidence")
	}
	if (snapshot.State.Terminal() && state == "closed") || ((state == "closed" || state == "quiesced") && failure == nil) {
		active, err := selectedForkActiveEffectsTx(ctx, tx, result.ExecutionID)
		if err != nil {
			return result, err
		}
		if active {
			return result, fmt.Errorf("closed selected execution retains unsettled effects")
		}
		if snapshot.State.Terminal() {
			result.Disposition = runfork.SelectedForkRecoveryTerminal
			return result, nil
		}
	}
	switch state {
	case "quiesced", "closed":
		if failure == nil {
			result.Disposition = runfork.SelectedForkRecoveryControlOnly
			if snapshot.State.Terminal() {
				result.Disposition = runfork.SelectedForkRecoveryTerminal
			}
			return result, nil
		}
	case "prepared", "running", "failed":
	default:
		return result, fmt.Errorf("selected recovery state is invalid: %s", state)
	}
	return failedSelectedRecovery(record)
}

func planPausedUnkeyedSelectedRecoveryTx(ctx context.Context, tx *sql.Tx, record selectedRecoveryRecord) (selectedRecoveryRecord, error) {
	// An attached container is not proof that activation released work. No
	// permanent request means recovery may preserve control, never mint replay.
	settled, err := selectedForkRecoveryEffectsSettledTx(ctx, tx, record.RunID)
	if err != nil {
		return record, err
	}
	if !settled {
		return failedSelectedRecovery(record)
	}
	record.Disposition = runfork.SelectedForkRecoveryControlOnly
	return record, nil
}

func failedSelectedRecovery(record selectedRecoveryRecord) (selectedRecoveryRecord, error) {
	result := record
	failure := record.failure
	if failure == nil {
		class, code := failures.ClassLifecycleConflict, "selected_recovery_prelaunch_abandoned"
		if record.state != "prepared" {
			class, code = failures.ClassOutcomeUncertain, "selected_recovery_outcome_unconfirmed"
		}
		envelope, ok := failures.EnvelopeFromError(failures.New(class, code, "selected-fork", "startup_recovery", map[string]any{"execution_id": result.ExecutionID}))
		if !ok {
			return result, fmt.Errorf("selected recovery failure construction failed")
		}
		failure = &envelope
	}
	result.failure = failure
	result.Disposition = runfork.SelectedForkRecoveryFailed
	return result, nil
}

func selectedRecoveryContinuationDisposition(state runlifecycle.State, record selectedRecoveryRecord) (runfork.SelectedForkRecoveryDisposition, bool, error) {
	if state.Terminal() || record.Operation == nil || record.failure != nil {
		return "", false, nil
	}
	switch record.Operation.Status {
	case runfork.ForkOperationMaterialized:
		if state != runlifecycle.StatePaused {
			return "", false, fmt.Errorf("materialized selected recovery requires paused child, got %s", state)
		}
	case runfork.ForkOperationActivated:
		if state == runlifecycle.StatePaused {
			return "", false, nil
		}
		if state != runlifecycle.StateRunning && state != runlifecycle.StateLive {
			return "", false, fmt.Errorf("activated selected recovery requires running or unfinished live child, got %s", state)
		}
		if state == runlifecycle.StateLive && record.state == "closed" {
			return "", false, nil
		}
	default:
		return "", false, nil
	}
	if !record.hasExecution {
		if record.Operation.Status != runfork.ForkOperationMaterialized {
			return "", false, fmt.Errorf("activated selected recovery lacks execution evidence")
		}
		return runfork.SelectedForkRecoveryResume, true, nil
	}
	switch record.state {
	case "quiesced":
		if record.Operation.Status == runfork.ForkOperationActivated {
			return runfork.SelectedForkRecoveryResume, true, nil
		}
		return runfork.SelectedForkRecoveryActivate, true, nil
	case "prepared", "running", "closed":
		return runfork.SelectedForkRecoveryResume, true, nil
	default:
		return "", false, nil
	}
}

func selectedForkRecoveryPinsTx(ctx context.Context, tx *sql.Tx, forkRunID, bundleHash string) ([]durabledata.Pin, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.run_id,r.status,p.flow_path,p.event_name,p.schema_digest,p.version_id,p.selection,
		i.source_resource_version_id,i.deployment_schema_digest,i.bundle_hash
		FROM resource_version_pins p JOIN runs r ON r.run_id=p.run_id
		LEFT JOIN (SELECT DISTINCT run_id,source_resource_flow_path,source_resource_event_name,
			source_resource_version_id,deployment_schema_digest,bundle_hash FROM fan_out_intents WHERE origin_kind='deployment') i
			ON i.run_id=p.run_id AND i.source_resource_flow_path=p.flow_path AND i.source_resource_event_name=p.event_name
			AND i.source_resource_version_id=p.version_id
		WHERE p.run_id=$1 ORDER BY p.flow_path,p.event_name`, forkRunID)
	if err != nil {
		return nil, fmt.Errorf("load selected recovery pins: %w", err)
	}
	defer rows.Close()
	var pins []durabledata.Pin
	seen := make(map[durabledata.DeclarationRef]struct{})
	for rows.Next() {
		var pin durabledata.Pin
		var version, schema, feedBundle sql.NullString
		if err := rows.Scan(&pin.RunID, &pin.RunState, &pin.Declaration.FlowPath, &pin.Declaration.EventName,
			&pin.SchemaDigest, &pin.VersionID, &pin.Selection, &version, &schema, &feedBundle); err != nil {
			return nil, fmt.Errorf("decode selected recovery pin: %w", err)
		}
		if pin.RunID != forkRunID || pin.Validate() != nil || !version.Valid || version.String != string(pin.VersionID) ||
			!schema.Valid || schema.String != string(pin.SchemaDigest) || !feedBundle.Valid || feedBundle.String != bundleHash {
			return nil, fmt.Errorf("selected recovery pin conflicts with fork run")
		}
		if _, duplicate := seen[pin.Declaration]; duplicate {
			return nil, fmt.Errorf("selected recovery pin has duplicate feed declaration %s", pin.Declaration.Key())
		}
		seen[pin.Declaration] = struct{}{}
		pins = append(pins, pin)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read selected recovery pins: %w", err)
	}
	var feeds int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM fan_out_intents i WHERE run_id=$1 AND origin_kind='deployment'
		AND NOT EXISTS (SELECT 1 FROM resource_version_pins p WHERE p.run_id=i.run_id AND p.flow_path=i.source_resource_flow_path
			AND p.event_name=i.source_resource_event_name AND p.version_id=i.source_resource_version_id AND p.schema_digest=i.deployment_schema_digest)
		AND NOT EXISTS (SELECT 1 FROM resource_feed_publication_members m JOIN resource_feed_publications p ON p.publication_id=m.publication_id
			WHERE p.run_id=i.run_id AND m.deployment_feed_id=i.deployment_feed_id AND m.flow_path=i.source_resource_flow_path
			AND m.event_name=i.source_resource_event_name AND m.version_id=i.source_resource_version_id AND m.schema_digest=i.deployment_schema_digest)`, forkRunID).Scan(&feeds); err != nil {
		return nil, fmt.Errorf("count selected deployment feeds for pins: %w", err)
	}
	if feeds != 0 {
		return nil, fmt.Errorf("selected recovery has %d deployment feeds without their exact binding", feeds)
	}
	return pins, nil
}

func selectedForkRecoveryTopologiesTx(ctx context.Context, tx *sql.Tx, forkRunID, bundleHash string) ([]runfork.RunForkSelectedContractAgentTopology, error) {
	rows, err := tx.QueryContext(ctx, `SELECT f.instance_path,f.flow_template,f.mode,r.plan,r.plan_hash
		FROM flow_instances f LEFT JOIN flow_instance_runtime_readiness r
			ON r.run_id=f.run_id AND r.instance_path=f.instance_path
		WHERE f.run_id=$1 ORDER BY f.instance_path`, forkRunID)
	if err != nil {
		return nil, fmt.Errorf("load selected recovery workflow readiness: %w", err)
	}
	defer rows.Close()
	var topologies []runfork.RunForkSelectedContractAgentTopology
	seen := make(map[string]struct{})
	for rows.Next() {
		var path, template, mode string
		var raw []byte
		var planHash sql.NullString
		if err := rows.Scan(&path, &template, &mode, &raw, &planHash); err != nil {
			return nil, fmt.Errorf("decode selected recovery workflow readiness: %w", err)
		}
		if path == "" || template == "" {
			return nil, fmt.Errorf("selected recovery workflow has incomplete identity")
		}
		if _, duplicate := seen[path]; duplicate {
			return nil, fmt.Errorf("selected recovery workflow %s appears more than once", path)
		}
		seen[path] = struct{}{}
		switch mode {
		case "static", "template":
			if len(raw) == 0 {
				return nil, fmt.Errorf("%s selected recovery workflow %s lacks readiness", mode, path)
			}
		default:
			return nil, fmt.Errorf("selected recovery workflow %s has unsupported mode %s", path, mode)
		}
		normalized, err := runtimepipeline.DecodeFlowReadinessPlan(raw, planHash.String)
		if err != nil {
			return nil, fmt.Errorf("validate selected recovery readiness %s: %w", path, err)
		}
		if normalized.RunID != forkRunID ||
			normalized.BundleHash != bundleHash || normalized.Identity.InstancePath != path || normalized.Identity.TemplateID != template {
			return nil, fmt.Errorf("selected recovery readiness %s conflicts with committed workflow", path)
		}
		admission, err := agenttopology.FlowReadinessAdmission(forkRunID, path, planHash.String)
		if err != nil {
			return nil, fmt.Errorf("admit selected recovery readiness %s: %w", path, err)
		}
		for _, agent := range normalized.Agents {
			if mode == "static" && agent.EntityID != "" {
				return nil, fmt.Errorf("static selected recovery agent %v adopts workflow entity", agent.Identity)
			}
			topologies = append(topologies, runfork.RunForkSelectedContractAgentTopology{Identity: agent.Identity, Admission: admission})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read selected recovery workflow readiness: %w", err)
	}
	var orphaned int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM flow_instance_runtime_readiness r
		LEFT JOIN flow_instances f ON f.run_id=r.run_id AND f.instance_path=r.instance_path
		WHERE r.run_id=$1 AND f.run_id IS NULL`, forkRunID).Scan(&orphaned); err != nil {
		return nil, fmt.Errorf("count orphaned selected recovery readiness: %w", err)
	}
	if orphaned != 0 {
		return nil, fmt.Errorf("selected recovery recovery has %d orphaned readiness plans", orphaned)
	}
	return topologies, nil
}

func settleInterruptedSelectedForkOperationTx(ctx context.Context, tx *sql.Tx, binding runfork.RunForkSelectedContractBinding, bundleHash string, failure failures.Envelope, uncertain bool, now time.Time, postgres bool) error {
	operation, err := selectedForkOperationForRecoveryTx(ctx, tx, binding, bundleHash, postgres)
	if err != nil {
		return err
	}
	if operation.Status != runfork.ForkOperationMaterialized {
		return fmt.Errorf("interrupted selected fork operation is %s, not materialized", operation.Status)
	}
	code := strings.TrimSpace(failure.Detail.Code)
	if code == "" {
		return fmt.Errorf("interrupted selected fork failure has no typed code")
	}
	terminal := runfork.ForkOperationFailure{Code: code, Reason: failure.Message}
	if err := terminal.Validate(); err != nil {
		return err
	}
	raw, err := canonicaljson.Bytes(terminal)
	if err != nil {
		return err
	}
	status := runfork.ForkOperationFailed
	if uncertain {
		status = runfork.ForkOperationUncertain
	}
	query := `UPDATE run_fork_operations SET state=$2, failure_json=$3, updated_at=$4
		WHERE operation_id=$1 AND fork_run_id=$5 AND selected_binding_id=$6 AND state='materialized'`
	if postgres {
		query = strings.Replace(query, "failure_json=$3", "failure_json=$3::jsonb", 1)
	}
	mutation, err := tx.ExecContext(ctx, query, operation.Request.OperationID, status, string(raw), now.UTC(), binding.ForkRunID, binding.BindingID)
	if err != nil {
		return err
	}
	return requireExactlyOneMutation(mutation, nil, "settle interrupted selected fork operation")
}

// Existing effect policy owns unsafe predecessor work; recovery must not turn
// an unsettled effect or a missing attempt into permission to replay it.
func selectedForkRecoveryEffectsSettledTx(ctx context.Context, tx *sql.Tx, forkRunID string) (bool, error) {
	var unsafeEffects int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM runtime_external_effect_operations o WHERE o.selected_execution_id IN
		(SELECT execution_id FROM run_fork_selected_contract_runtime_executions WHERE fork_run_id=$1)
		AND (o.state IS NULL OR o.state<>'settled'
			OR NOT EXISTS (SELECT 1 FROM runtime_external_effect_attempts a WHERE a.operation_id=o.operation_id)
			OR EXISTS (SELECT 1 FROM runtime_external_effect_attempts a WHERE a.operation_id=o.operation_id AND (a.state IS NULL OR a.state<>'settled')))`,
		forkRunID).Scan(&unsafeEffects); err != nil {
		return false, fmt.Errorf("read selected recovery effect inventory: %w", err)
	}
	return unsafeEffects == 0, nil
}

func selectedForkActiveEffectsTx(ctx context.Context, tx *sql.Tx, executionID string) (bool, error) {
	var active bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id WHERE o.selected_execution_id=$1 AND a.state IN ('authorized','launched','response_observed'))`, executionID).Scan(&active)
	return active, err
}

func sameSelectedForkPointIdentity(a, b runfork.RunForkPoint) bool {
	return a.SameIdentity(b)
}

func selectedForkOperationForRecoveryTx(ctx context.Context, tx *sql.Tx, binding runfork.RunForkSelectedContractBinding, bundleHash string, postgres bool) (runfork.ForkOperationRecord, error) {
	record, err := loadSelectedForkRecoveryOperationTx(ctx, tx, binding, bundleHash, postgres)
	if err != nil {
		return runfork.ForkOperationRecord{}, err
	}
	if record == nil {
		return runfork.ForkOperationRecord{}, fmt.Errorf("selected recovery lacks permanent fork operation")
	}
	return *record, nil
}

func loadSelectedForkRecoveryOperationTx(ctx context.Context, tx *sql.Tx, binding runfork.RunForkSelectedContractBinding, bundleHash string, postgres bool) (*runfork.ForkOperationRecord, error) {
	var operationID string
	var currentHash sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT CAST(operation.operation_id AS TEXT), run.bundle_hash
		FROM run_fork_operations operation LEFT JOIN runs run ON run.run_id=operation.fork_run_id
		WHERE operation.fork_run_id=$1`, binding.ForkRunID).Scan(&operationID, &currentHash)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load permanent selected fork operation: %w", err)
	}
	if !currentHash.Valid || currentHash.String != bundleHash {
		return nil, fmt.Errorf("selected fork recovery source differs from its current run")
	}
	record, found, err := loadForkOperationByIDTx(ctx, tx, operationID, postgres)
	if err != nil {
		return nil, err
	}
	if !found || record.ForkRunID != binding.ForkRunID || record.BindingID != binding.BindingID ||
		record.Request.TargetRootReference != binding.TargetRootReference ||
		record.Request.SourceRunID != binding.SourceRunID ||
		record.Request.ResolvedPoint == nil || !sameSelectedForkPointIdentity(*record.Request.ResolvedPoint, binding.ForkPoint) ||
		record.Request.ResolvedPoint.EventID != binding.ForkEventID || record.Request.ContractSelection != binding.ContractSelection {
		return nil, fmt.Errorf("permanent selected fork operation conflicts with exact binding")
	}
	_, start, err := runforkrevision.LoadStartProjection(ctx, tx, binding.ForkRunID)
	if err != nil {
		return nil, err
	}
	if record.Request.TargetBundleHash != start.SourceBundleHash {
		return nil, fmt.Errorf("permanent selected fork operation conflicts with its immutable start source")
	}
	return &record, nil
}
