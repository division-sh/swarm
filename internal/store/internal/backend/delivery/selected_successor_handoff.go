package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/generationauthority"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	privaterunforkrevision "github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
	"github.com/google/uuid"
)

func RequireRunContinuationsParkedTx(ctx context.Context, tx *sql.Tx, runID string) error {
	var active int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_deliveries WHERE run_id=$1 AND status='in_progress'`, runID).Scan(&active); err != nil {
		return err
	}
	if active != 0 {
		return fmt.Errorf("live run pause awaits %d admitted delivery claims", active)
	}
	return nil
}

// UntouchedDecisionRouteSQL uses the caller's event_deliveries row. It is
// evidence of durable non-execution, not a substitute for joining foreground
// publication claims before the selected executor transfers.
const UntouchedDecisionRouteSQL = `EXISTS (
	SELECT 1 FROM decision_card_route_obligations route
	JOIN decision_cards card ON card.card_id=route.card_id AND card.run_id=route.run_id
	JOIN events decision ON decision.event_id=route.event_id AND decision.run_id=route.run_id
	JOIN committed_replay_scopes scope ON scope.event_id=route.event_id AND scope.run_id=route.run_id
	WHERE route.event_id=event_deliveries.event_id AND route.run_id=event_deliveries.run_id
	AND decision.event_name='mailbox.card_decided' AND card.status='decided' AND card.decision_event_id=route.event_id
	AND route.status='pending' AND route.attempt_count=0 AND route.last_failure IS NULL
	AND NOT EXISTS (SELECT 1 FROM event_receipts r WHERE r.event_id=route.event_id)
	AND NOT EXISTS (SELECT 1 FROM workflow_publication_stage_receipts r WHERE r.event_id=route.event_id)
	AND NOT EXISTS (SELECT 1 FROM event_deliveries receiver
		WHERE receiver.event_id=route.event_id AND (
			receiver.run_id<>event_deliveries.run_id OR receiver.authority_bundle_hash<>event_deliveries.authority_bundle_hash
			OR receiver.execution_authority_kind<>'selected_contract_fork'
			OR receiver.execution_authority_id<>event_deliveries.execution_authority_id
			OR receiver.execution_authority_generation<>event_deliveries.execution_authority_generation
			OR receiver.status<>'pending' OR receiver.claim_version<>0 OR receiver.retry_count<>0
			OR receiver.continuation_handoff_at IS NOT NULL OR receiver.current_attempt_open IS NOT NULL
			OR EXISTS (SELECT 1 FROM event_delivery_attempts a WHERE a.delivery_id=receiver.delivery_id)
		))
)`

// Materialize before updating; SQLite can otherwise observe a previously
// moved receiver while checking the next receiver of that decision.
const untouchedDecisionsForTransferSQL = `WITH untouched AS MATERIALIZED (
	SELECT DISTINCT event_id FROM event_deliveries
	WHERE run_id=$3 AND execution_authority_kind='selected_contract_fork'
	AND selected_execution_id=$4 AND selected_execution_generation=$5 AND authority_bundle_hash=$6
	AND ` + UntouchedDecisionRouteSQL + `
) `

// TransferSelectedLiveAuthority moves only the exact fenced executor's parked
// continuations. Attempt, claim, route, publication and terminal facts stay intact.
func (a *Adapter) TransferSelectedLiveAuthority(ctx context.Context, attempt *mutationprotocol.Attempt, predecessor effects.Authority, successor runtimedelivery.ExecutionAuthority, parked []runfork.ParkedSelectedPublication) error {
	return attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if !predecessor.Valid() || predecessor.Kind != effects.AuthoritySelectedContractFork || successor.Kind() != runtimedelivery.ExecutionAuthorityNormalRuntime {
			return fmt.Errorf("live delivery handoff requires exact selected and ordinary authorities")
		}
		if err := successor.Validate(); err != nil {
			return err
		}
		grant, present := startupownership.GenerationGrantEvidenceFromContext(ctx)
		if !present || grant.GrantID != successor.ExecutionID() || grant.RuntimeGeneration != successor.Generation() {
			return fmt.Errorf("live delivery handoff contradicts its ordinary generation")
		}
		if err := generationauthority.RequireAdmittedOrdinaryGrantTx(ctx, tx, grant, successor.SourceArtifact().BundleHash(), a.dialect == DialectSQLite); err != nil {
			return err
		}
		runID := predecessor.SelectedFork.ForkRunID
		handedOff, err := sourceadmission.ObserveLiveHandoff(ctx, tx, runID, successor.SourceArtifact().BundleHash())
		if err != nil {
			return err
		}
		if !handedOff {
			return fmt.Errorf("live delivery handoff lacks its exact committed transition")
		}
		var closed bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM run_fork_selected_contract_runtime_executions
			WHERE execution_id=$1 AND fork_run_id=$2 AND generation=$3 AND fence_generation=$4
			AND state='closed' AND lease_expires_at IS NULL AND failure IS NULL AND execution_owner=$5)`,
			predecessor.ID, runID, predecessor.SelectedFork.Generation, predecessor.FenceGeneration+1, predecessor.ExecutionOwner).Scan(&closed); err != nil {
			return err
		}
		if !closed {
			return fmt.Errorf("live delivery handoff has a foreign or unfenced predecessor")
		}
		if err := transferParkedSelectedPublicationsTx(ctx, tx, predecessor, grant, parked); err != nil {
			return err
		}
		// Transfer the pending decision and all its untouched receivers without
		// manufacturing a pipeline receipt or making them claimable yet.
		if _, err := tx.ExecContext(ctx, untouchedDecisionsForTransferSQL+`UPDATE event_deliveries SET execution_authority_kind='normal_runtime',
			execution_authority_id=$1,execution_authority_generation=$2,selected_execution_id=NULL,
			selected_fork_run_id=NULL,selected_execution_generation=NULL
			WHERE run_id=$3 AND execution_authority_kind='selected_contract_fork'
			AND selected_execution_id=$4 AND selected_execution_generation=$5 AND authority_bundle_hash=$6
			AND event_id IN (SELECT event_id FROM untouched)`,
			grant.GrantID, grant.RuntimeGeneration, runID, predecessor.ID, predecessor.SelectedFork.Generation, grant.BundleHash); err != nil {
			return fmt.Errorf("transfer exact pending decision receivers: %w", err)
		}
		// Terminal outcomes retain their historical authority; only executable continuations transfer.
		var blocked int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_deliveries WHERE run_id=$1
			AND execution_authority_kind='selected_contract_fork'
			AND status IN ('pending','failed','in_progress')
			AND (continuation_handoff_at IS NULL OR selected_execution_id<>$2 OR selected_execution_generation<>$3
			OR authority_bundle_hash<>$4 OR current_attempt_open IS NOT NULL OR status='in_progress')`,
			runID, predecessor.ID, predecessor.SelectedFork.Generation, grant.BundleHash).Scan(&blocked); err != nil {
			return err
		}
		if blocked != 0 {
			return fmt.Errorf("live delivery handoff has %d unparked or foreign continuations", blocked)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE event_deliveries SET execution_authority_kind='normal_runtime',
			execution_authority_id=$1,execution_authority_generation=$2,selected_execution_id=NULL,
			selected_fork_run_id=NULL,selected_execution_generation=NULL
			WHERE run_id=$3 AND execution_authority_kind='selected_contract_fork' AND selected_execution_id=$4
			AND selected_execution_generation=$5 AND authority_bundle_hash=$6 AND continuation_handoff_at IS NOT NULL
			AND status IN ('pending','failed') AND current_attempt_open IS NULL`,
			grant.GrantID, grant.RuntimeGeneration, runID, predecessor.ID, predecessor.SelectedFork.Generation, grant.BundleHash); err != nil {
			return err
		}
		return attempt.AddWholeFamily(runID, privaterunforkrevision.FamilyEventDeliveries)
	})
}

func transferParkedSelectedPublicationsTx(ctx context.Context, tx *sql.Tx, predecessor effects.Authority, grant startupownership.GrantEvidence, parked []runfork.ParkedSelectedPublication) error {
	for _, publication := range parked {
		result, err := tx.ExecContext(ctx, `UPDATE event_deliveries SET execution_authority_kind='normal_runtime',
			execution_authority_id=$1,execution_authority_generation=$2,selected_execution_id=NULL,
			selected_fork_run_id=NULL,selected_execution_generation=NULL
			WHERE event_id=$3 AND run_id=$4 AND execution_authority_kind='selected_contract_fork'
			AND selected_execution_id=$5 AND selected_execution_generation=$6 AND authority_bundle_hash=$7
			AND status='pending' AND claim_version=0 AND retry_count=0 AND current_attempt_open IS NULL
			AND continuation_handoff_at IS NULL
			AND NOT EXISTS (SELECT 1 FROM event_delivery_attempts a WHERE a.delivery_id=event_deliveries.delivery_id)`,
			grant.GrantID, grant.RuntimeGeneration, publication.EventID, predecessor.SelectedFork.ForkRunID, predecessor.ID, predecessor.SelectedFork.Generation, grant.BundleHash)
		if err != nil {
			return err
		}
		if rows, err := result.RowsAffected(); err != nil || rows != int64(len(publication.DeliveryIDs)) {
			return fmt.Errorf("parked publication %s lost its untouched delivery cut: rows=%d err=%v", publication.EventID, rows, err)
		}
	}
	return nil
}

// TransferSelectedSuccessorAuthority moves only one fenced selected fork's
// unsettled delivery continuations to its freshly issued execution generation.
func (a *Adapter) TransferSelectedSuccessorAuthority(ctx context.Context, attempt *mutationprotocol.Attempt, predecessorID string, successor runtimedelivery.ExecutionAuthority) error {
	return attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := a.transferSelectedSuccessorAuthorityTx(ctx, tx, predecessorID, successor); err != nil {
			return err
		}
		return declareAuthorityDeliveryRuns(ctx, tx, successor, attempt)
	})
}

func (a *Adapter) transferSelectedSuccessorAuthorityTx(ctx context.Context, tx *sql.Tx, predecessorID string, successor runtimedelivery.ExecutionAuthority) error {
	if tx == nil || successor.Kind() != runtimedelivery.ExecutionAuthoritySelectedContractFork {
		return fmt.Errorf("selected delivery successor requires transaction and selected authority")
	}
	if err := successor.Validate(); err != nil {
		return err
	}
	if id, err := uuid.Parse(predecessorID); err != nil || id == uuid.Nil || id.String() != predecessorID || predecessorID == successor.ExecutionID() {
		return fmt.Errorf("selected delivery successor requires distinct canonical predecessor")
	}
	var priorRunID, nextRunID, priorBindingID, nextBindingID, priorState, nextState, bundleHash string
	var priorGeneration, nextGeneration uint64
	query := `SELECT CAST(previous.fork_run_id AS TEXT),previous.generation,CAST(previous.binding_id AS TEXT),previous.state,
		CAST(next.fork_run_id AS TEXT),next.generation,CAST(next.binding_id AS TEXT),next.state,run.bundle_hash
		FROM run_fork_selected_contract_runtime_executions previous
		JOIN run_fork_selected_contract_runtime_executions next ON next.fork_run_id=previous.fork_run_id
		JOIN runs run ON run.run_id=next.fork_run_id
		WHERE previous.execution_id=$1 AND next.execution_id=$2`
	if a.dialect == DialectPostgres {
		query += ` FOR SHARE OF previous, next`
	}
	if err := tx.QueryRowContext(ctx, query, predecessorID, successor.ExecutionID()).Scan(
		&priorRunID, &priorGeneration, &priorBindingID, &priorState,
		&nextRunID, &nextGeneration, &nextBindingID, &nextState, &bundleHash,
	); err != nil {
		return fmt.Errorf("load selected delivery successor lineage: %w", err)
	}
	if priorRunID != successor.ForkRunID() || nextRunID != successor.ForkRunID() ||
		priorBindingID != nextBindingID || priorState != "closed" || (nextState != "prepared" && nextState != "running") ||
		priorGeneration+1 != nextGeneration || nextGeneration != successor.Generation() ||
		bundleHash != successor.SourceArtifact().BundleHash() {
		return fmt.Errorf("selected delivery successor conflicts with fenced predecessor")
	}
	var foreign int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_deliveries WHERE run_id=$1
		AND execution_authority_kind='selected_contract_fork' AND status IN ('pending','failed','in_progress')
		AND (authority_bundle_hash<>$4 OR NOT (
			(COALESCE(CAST(selected_execution_id AS TEXT),'')=$2 AND COALESCE(selected_execution_generation,-1)=$3) OR
			(COALESCE(CAST(selected_execution_id AS TEXT),'')=$5 AND COALESCE(selected_execution_generation,-1)=$6)))`,
		successor.ForkRunID(), predecessorID, priorGeneration, bundleHash, successor.ExecutionID(), successor.Generation()).Scan(&foreign); err != nil {
		return fmt.Errorf("inspect selected predecessor deliveries: %w", err)
	}
	if foreign != 0 {
		return fmt.Errorf("selected delivery successor found %d foreign nonterminal continuations", foreign)
	}
	now, err := a.databaseNow(ctx, tx)
	if err != nil {
		return err
	}
	reclaimAt := now.Add(time.Millisecond)
	// A predecessor may have claimed a receiver before its publication
	// committed the continuation handoff. Fence that claim now, but transfer
	// executable delivery authority only after the canonical handoff stamp.
	query = `UPDATE event_delivery_attempts AS attempt SET lease_expires_at=$1
		FROM event_deliveries AS delivery
		WHERE attempt.delivery_id=delivery.delivery_id AND attempt.claim_version=delivery.current_attempt_version
		AND attempt.open_marker=TRUE AND delivery.current_attempt_open=TRUE AND delivery.status='in_progress'
		AND delivery.run_id=$2 AND delivery.execution_authority_kind='selected_contract_fork'
		AND delivery.selected_execution_id=$3 AND delivery.selected_execution_generation=$4
		AND attempt.lease_expires_at>$1`
	args := []any{reclaimAt, successor.ForkRunID(), predecessorID, priorGeneration}
	if a.dialect == DialectSQLite {
		query = `UPDATE event_delivery_attempts SET lease_expires_at=$1
			WHERE open_marker=TRUE AND lease_expires_at>$1 AND EXISTS (
			SELECT 1 FROM event_deliveries delivery WHERE delivery.delivery_id=event_delivery_attempts.delivery_id
			AND delivery.current_attempt_version=event_delivery_attempts.claim_version
			AND delivery.current_attempt_open=TRUE AND delivery.status='in_progress'
			AND delivery.run_id=$2 AND delivery.execution_authority_kind='selected_contract_fork'
			AND delivery.selected_execution_id=$3 AND delivery.selected_execution_generation=$4)`
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("fence predecessor selected delivery attempts: %w", err)
	}
	query = untouchedDecisionsForTransferSQL + `UPDATE event_deliveries SET execution_authority_id=$1::text,execution_authority_generation=$2,
		selected_execution_id=$1::uuid,selected_execution_generation=$2,updated_at=GREATEST(updated_at,CURRENT_TIMESTAMP)
		WHERE run_id=$3 AND execution_authority_kind='selected_contract_fork'
		AND selected_execution_id=$4 AND selected_execution_generation=$5
		AND authority_bundle_hash=$6 AND (continuation_handoff_at IS NOT NULL OR event_id IN (SELECT event_id FROM untouched))
		AND status IN ('pending','failed','in_progress')`
	if a.dialect == DialectSQLite {
		query = untouchedDecisionsForTransferSQL + `UPDATE event_deliveries SET execution_authority_id=$1,execution_authority_generation=$2,
			selected_execution_id=$1,selected_execution_generation=$2,
			updated_at=CASE WHEN CURRENT_TIMESTAMP>updated_at THEN CURRENT_TIMESTAMP ELSE updated_at END
			WHERE run_id=$3 AND execution_authority_kind='selected_contract_fork'
			AND selected_execution_id=$4 AND selected_execution_generation=$5
			AND authority_bundle_hash=$6 AND (continuation_handoff_at IS NOT NULL OR event_id IN (SELECT event_id FROM untouched))
			AND status IN ('pending','failed','in_progress')`
	}
	if _, err := tx.ExecContext(ctx, query, successor.ExecutionID(), successor.Generation(), successor.ForkRunID(), predecessorID, priorGeneration, bundleHash); err != nil {
		return fmt.Errorf("transfer selected delivery successor authority: %w", err)
	}
	return nil
}
