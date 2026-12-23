package effectpersistence

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentframe"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/timeridentity"
	runtimecurrentstate "github.com/division-sh/swarm/internal/runtime/currentstate"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/plangeneration"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	runtimeownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	storeagent "github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	storellm "github.com/division-sh/swarm/internal/store/internal/backend/llmpersistence"
	storemanagedcapability "github.com/division-sh/swarm/internal/store/internal/backend/managedcapability"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
)

var _ runtimeeffects.Store = (*EffectPostgresOwner)(nil)
var _ runtimeeffects.Store = (*EffectSQLiteOwner)(nil)
var _ runtimeeffects.ChannelOnboardingOutcomeStore = (*EffectPostgresOwner)(nil)
var _ runtimeeffects.ChannelOnboardingOutcomeStore = (*EffectSQLiteOwner)(nil)
var _ runtimeeffects.CompletionHeartbeatStore = (*EffectPostgresOwner)(nil)
var _ runtimeeffects.CompletionHeartbeatStore = (*EffectSQLiteOwner)(nil)

type WorkspaceEffectPhase struct {
	AttemptID, OperationID, State                             string
	AuthorizedAt, LaunchedAt, ResponseObservedAt, CompletedAt *string
}

// Fixed physical phase facts for an optional private-invocation diagnostic.
// This cannot expose authority evidence, provider inputs/results or credentials.
func ReadWorkspaceInvocationEffectPhases(ctx context.Context, q schemaQueryer) ([]WorkspaceEffectPhase, error) {
	rows, err := q.QueryContext(ctx, `SELECT CAST(attempt_id AS TEXT),CAST(operation_id AS TEXT),state,
		CAST(authorized_at AS TEXT),CAST(launched_at AS TEXT),CAST(response_observed_at AS TEXT),CAST(completed_at AS TEXT)
		FROM runtime_external_effect_attempts ORDER BY authorized_at,attempt_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []WorkspaceEffectPhase{}
	for rows.Next() {
		var row WorkspaceEffectPhase
		if err := rows.Scan(&row.AttemptID, &row.OperationID, &row.State, &row.AuthorizedAt, &row.LaunchedAt, &row.ResponseObservedAt, &row.CompletedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

var _ runtimeeffects.RecoveryStore = (*EffectPostgresOwner)(nil)
var _ runtimeeffects.RecoveryStore = (*EffectSQLiteOwner)(nil)

const postgresExternalEffectActiveOwnerPredicate = `(o.authority_kind = 'conversation_fork_chat'
	OR COALESCE(NULLIF(o.lineage->>'run_id', ''), NULLIF(o.authority_evidence #>> '{usage_target,run_id}', '')) IS NULL
	OR EXISTS (
	SELECT 1 FROM runs run
	WHERE run.run_id = COALESCE(NULLIF(o.lineage->>'run_id', ''), NULLIF(o.authority_evidence #>> '{usage_target,run_id}', ''))::uuid
	  AND run.status IN (` + runLifecycleActiveStateSQLValues + `)
))`

const sqliteExternalEffectActiveOwnerPredicate = `(o.authority_kind = 'conversation_fork_chat'
	OR COALESCE(NULLIF(json_extract(o.lineage, '$.run_id'), ''), NULLIF(json_extract(o.authority_evidence, '$.usage_target.run_id'), '')) IS NULL
	OR EXISTS (
	SELECT 1 FROM runs run
	WHERE run.run_id = COALESCE(NULLIF(json_extract(o.lineage, '$.run_id'), ''), NULLIF(json_extract(o.authority_evidence, '$.usage_target.run_id'), ''))
	  AND run.status IN (` + runLifecycleActiveStateSQLValues + `)
))`

const runLifecycleTerminalStateSQLValues = "'" +
	string(runtimerunlifecycle.StateCompleted) + "', '" +
	string(runtimerunlifecycle.StateFailed) + "', '" +
	string(runtimerunlifecycle.StateCancelled) + "'"

const postgresProviderCompletionRecoveryOwnerPredicate = `(o.authority_kind = 'normal_agent' OR ` + postgresExternalEffectActiveOwnerPredicate + `)`
const sqliteProviderCompletionRecoveryOwnerPredicate = `(o.authority_kind = 'normal_agent' OR ` + sqliteExternalEffectActiveOwnerPredicate + `)`

const postgresTerminalPrelaunchRecoveryPredicate = `(a.state='authorized' AND EXISTS (
	SELECT 1 FROM runs run
	WHERE run.run_id=COALESCE(NULLIF(o.lineage->>'run_id',''),NULLIF(o.authority_evidence #>> '{usage_target,run_id}',''))::uuid
	  AND run.status IN (` + runLifecycleTerminalStateSQLValues + `)
))`
const sqliteTerminalPrelaunchRecoveryPredicate = `(a.state='authorized' AND EXISTS (
	SELECT 1 FROM runs run
	WHERE run.run_id=COALESCE(NULLIF(json_extract(o.lineage,'$.run_id'),''),NULLIF(json_extract(o.authority_evidence,'$.usage_target.run_id'),''))
	  AND run.status IN (` + runLifecycleTerminalStateSQLValues + `)
))`

// The posture census includes terminal prelaunch attempts for cleanup, but
// retains the existing owner policy for launched and observed attempts.
const postgresExternalEffectRecoveryAdmissionPredicate = `(` + postgresExternalEffectActiveOwnerPredicate + ` OR ` + postgresTerminalPrelaunchRecoveryPredicate + ` OR (o.effect_kind='provider_turn' AND a.usage_target_kind IS NOT NULL AND ` + postgresProviderCompletionRecoveryOwnerPredicate + `))`
const sqliteExternalEffectRecoveryAdmissionPredicate = `(` + sqliteExternalEffectActiveOwnerPredicate + ` OR ` + sqliteTerminalPrelaunchRecoveryPredicate + ` OR (o.effect_kind='provider_turn' AND a.usage_target_kind IS NOT NULL AND ` + sqliteProviderCompletionRecoveryOwnerPredicate + `))`

// Selected recovery is admitted by exact predecessor possession, not by a
// normal Manager's startup pass or a wall-clock lease guess.
const postgresRecoveryCandidatePredicate = `((o.authority_kind='selected_contract_fork' AND o.selected_execution_id::text=$1) OR ($1='' AND o.authority_kind<>'selected_contract_fork' AND ` + postgresExternalEffectRecoveryAdmissionPredicate + `))`
const sqliteRecoveryCandidatePredicate = `((o.authority_kind='selected_contract_fork' AND o.selected_execution_id=$1) OR ($1='' AND o.authority_kind<>'selected_contract_fork' AND ` + sqliteExternalEffectRecoveryAdmissionPredicate + `))`

func (s *EffectPostgresOwner) ReconcileExternalEffectAttempts(ctx context.Context, request runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	if err := request.Validate(); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.Story, mutationprotocol.Ordinary, nil, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.RecoverySummary, error) {
		var summary runtimeeffects.RecoverySummary
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			txctx, uncalled, err := prepareNormalStartupRecoveryTx(txctx, tx, mutation, true, s.delivery, s.directives)
			if err != nil {
				return err
			}
			candidates, err := loadExternalEffectRecoveryCandidates(txctx, tx, true, "")
			if err != nil {
				return err
			}
			if err := admitExternalEffectRecoveryCandidates(request, candidates); err != nil {
				return err
			}
			summary, err = reconcileExternalEffectAttemptsPostgres(txctx, s.channelChecks, tx, s.llm, s.delivery, s.directives, mutation, candidates, request.Now())
			if err != nil {
				return err
			}
			if err := s.requestRecoveredExternalEffectCandidates(txctx, tx, mutation, candidates); err != nil {
				return err
			}
			if err := recordRecoveredExternalEffectStories(txctx, mutation, tx, candidates, request.Now(), true); err != nil {
				return err
			}
			counts, err := settleUncalledStartupClaims(txctx, mutation, s.delivery, uncalled, request.Now())
			summary.UncalledAgentClaimsDeadLettered = counts.uncalled
			summary.UncalledRetryExhaustedClaimsDeadLettered = counts.retryExhausted
			summary.UncalledFailedRetryClaimsDeadLettered = counts.failedRetryExhausted
			return err
		})
		return summary, err
	})
	summary, acknowledged := result.Value()
	if !acknowledged {
		return runtimeeffects.RecoverySummary{}, result.Err()
	}
	return summary, errors.Join(result.Err(), s.publishChannelChanges(acknowledged, summary.ChannelSourcesChanged))
}

func (s *EffectSQLiteOwner) ReconcileExternalEffectAttempts(ctx context.Context, request runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	if err := request.Validate(); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite reconcile external effect attempts", mutationprotocol.Story, mutationprotocol.Ordinary, nil, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.RecoverySummary, error) {
		var summary runtimeeffects.RecoverySummary
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			txctx, uncalled, err := prepareNormalStartupRecoveryTx(txctx, tx, mutation, false, s.delivery, s.directives)
			if err != nil {
				return err
			}
			candidates, err := loadExternalEffectRecoveryCandidates(txctx, tx, false, "")
			if err != nil {
				return err
			}
			if err := admitExternalEffectRecoveryCandidates(request, candidates); err != nil {
				return err
			}
			summary, err = reconcileExternalEffectAttemptsSQLiteTx(txctx, s.channelChecks, tx, s.llm, s.delivery, s.directives, mutation, candidates, request.Now())
			if err != nil {
				return err
			}
			if err := s.requestRecoveredExternalEffectCandidates(txctx, tx, mutation, candidates); err != nil {
				return err
			}
			if err := recordRecoveredExternalEffectStories(txctx, mutation, tx, candidates, request.Now(), false); err != nil {
				return err
			}
			counts, err := settleUncalledStartupClaims(txctx, mutation, s.delivery, uncalled, request.Now())
			summary.UncalledAgentClaimsDeadLettered = counts.uncalled
			summary.UncalledRetryExhaustedClaimsDeadLettered = counts.retryExhausted
			summary.UncalledFailedRetryClaimsDeadLettered = counts.failedRetryExhausted
			return err
		})
		return summary, err
	})
	summary, acknowledged := result.Value()
	if !acknowledged {
		return runtimeeffects.RecoverySummary{}, result.Err()
	}
	return summary, errors.Join(result.Err(), s.publishChannelChanges(acknowledged, summary.ChannelSourcesChanged))
}

func (s *EffectPostgresOwner) IsExternalEffectAuthorityCurrent(ctx context.Context, authority runtimeeffects.Authority) (bool, error) {
	if processEffectAuthority(authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectCurrent, s) {
		var current bool
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectCurrentOperation(s, authority, &current))
		if errors.Is(err, runtimeownership.ErrProcessNotCurrent) {
			return false, nil
		}
		return current, err
	}
	return externalEffectAuthorityCurrentPostgres(ctx, s.channelChecks, s.backend, authority)
}

func (s *EffectSQLiteOwner) IsExternalEffectAuthorityCurrent(ctx context.Context, authority runtimeeffects.Authority) (bool, error) {
	if processEffectAuthority(authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectCurrent, s) {
		var current bool
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectCurrentOperation(s, authority, &current))
		if errors.Is(err, runtimeownership.ErrProcessNotCurrent) {
			return false, nil
		}
		return current, err
	}
	return externalEffectAuthorityCurrentSQLite(ctx, s.channelChecks, s.backend, authority)
}

func processEffectAuthority(authority runtimeeffects.Authority) bool {
	return authority.Kind == runtimeeffects.AuthorityStartupProbe || authority.Kind == runtimeeffects.AuthorityServeRegistration
}

func runPreparedEffectOperation(ctx context.Context, owner preparedProcessOwner, operation runtimeownership.PreparedProcessOperation) error {
	if owner == nil {
		return runtimeownership.ErrProcessNotCurrent
	}
	return owner.RunPreparedProcessOperation(ctx, operation)
}

func (s *EffectPostgresOwner) GetExternalEffectOutcome(ctx context.Context, operationID string) (runtimeeffects.OperationOutcome, bool, error) {
	var outcome runtimeeffects.OperationOutcome
	var kind, authorityKind, state, attemptState string
	err := s.backend.QueryRowContext(ctx, `
		SELECT operation_id::text,effect_kind,authority_kind,authority_id,state,
		       (SELECT state FROM runtime_external_effect_attempts WHERE operation_id=runtime_external_effect_operations.operation_id ORDER BY attempt_ordinal DESC LIMIT 1)
		FROM runtime_external_effect_operations WHERE operation_id=$1::uuid
	`, strings.TrimSpace(operationID)).Scan(&outcome.OperationID, &kind, &authorityKind, &outcome.AuthorityID, &state, &attemptState)
	if err == sql.ErrNoRows {
		return runtimeeffects.OperationOutcome{}, false, nil
	}
	if err != nil {
		return runtimeeffects.OperationOutcome{}, false, err
	}
	outcome.Kind, outcome.AuthorityKind = runtimeeffects.Kind(kind), runtimeeffects.AuthorityKind(authorityKind)
	outcome.State, outcome.AttemptState = runtimeeffects.State(state), runtimeeffects.State(attemptState)
	return outcome, true, nil
}

func (s *EffectSQLiteOwner) GetExternalEffectOutcome(ctx context.Context, operationID string) (runtimeeffects.OperationOutcome, bool, error) {
	var outcome runtimeeffects.OperationOutcome
	var kind, authorityKind, state, attemptState string
	err := s.backend.QueryRowContext(ctx, `
		SELECT operation_id,effect_kind,authority_kind,authority_id,state,
		       (SELECT state FROM runtime_external_effect_attempts WHERE operation_id=runtime_external_effect_operations.operation_id ORDER BY attempt_ordinal DESC LIMIT 1)
		FROM runtime_external_effect_operations WHERE operation_id=?
	`, strings.TrimSpace(operationID)).Scan(&outcome.OperationID, &kind, &authorityKind, &outcome.AuthorityID, &state, &attemptState)
	if err == sql.ErrNoRows {
		return runtimeeffects.OperationOutcome{}, false, nil
	}
	if err != nil {
		return runtimeeffects.OperationOutcome{}, false, err
	}
	outcome.Kind, outcome.AuthorityKind = runtimeeffects.Kind(kind), runtimeeffects.AuthorityKind(authorityKind)
	outcome.State, outcome.AttemptState = runtimeeffects.State(state), runtimeeffects.State(attemptState)
	return outcome, true, nil
}

func (s *EffectPostgresOwner) ReconcileChannelOnboardingEffectOutcomes(ctx context.Context, onboardingOperationID string, now time.Time) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
	if err := validateChannelOnboardingEffectReconciliation(onboardingOperationID, now); err != nil {
		return nil, err
	}
	onboardingOperationID = strings.TrimSpace(onboardingOperationID)
	if err := s.requireCurrent(); err != nil {
		return nil, err
	}
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
		var outcomes []runtimeeffects.ChannelOnboardingEffectOutcome
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := reconcileChannelOnboardingEffectAttempts(txctx, tx, mutation, onboardingOperationID, now.UTC(), true); err != nil {
				return err
			}
			var err error
			outcomes, err = queryChannelOnboardingEffectOutcomes(txctx, tx, onboardingOperationID, true)
			return err
		})
		return outcomes, err
	})
	outcomes, acknowledged := result.Value()
	if !acknowledged {
		return nil, result.Err()
	}
	return outcomes, result.Err()
}

func (s *EffectSQLiteOwner) ReconcileChannelOnboardingEffectOutcomes(ctx context.Context, onboardingOperationID string, now time.Time) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
	if err := validateChannelOnboardingEffectReconciliation(onboardingOperationID, now); err != nil {
		return nil, err
	}
	onboardingOperationID = strings.TrimSpace(onboardingOperationID)
	if err := s.requireCurrent(); err != nil {
		return nil, err
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite reconcile channel onboarding effect outcomes", mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
		var outcomes []runtimeeffects.ChannelOnboardingEffectOutcome
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := reconcileChannelOnboardingEffectAttempts(txctx, tx, mutation, onboardingOperationID, now.UTC(), false); err != nil {
				return err
			}
			var err error
			outcomes, err = queryChannelOnboardingEffectOutcomes(txctx, tx, onboardingOperationID, false)
			return err
		})
		return outcomes, err
	})
	outcomes, acknowledged := result.Value()
	if !acknowledged {
		return nil, result.Err()
	}
	return outcomes, result.Err()
}

func validateChannelOnboardingEffectReconciliation(onboardingOperationID string, now time.Time) error {
	if strings.TrimSpace(onboardingOperationID) == "" {
		return fmt.Errorf("channel onboarding operation id is required")
	}
	if now.IsZero() {
		return fmt.Errorf("channel onboarding effect reconciliation time is required")
	}
	return nil
}

func queryChannelOnboardingEffectOutcomes(ctx context.Context, queryer schemaQueryer, onboardingOperationID string, postgres bool) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
	query := `
		SELECT o.operation_id::text,o.effect_kind,o.authority_kind,o.authority_id,o.state,a.state,
		       o.authority_evidence->>'onboarding_operation_id',
		       COALESCE((o.authority_evidence->>'onboarding_revision')::bigint,0),
		       COALESCE(o.authority_evidence->>'bundle_hash',''),
		       COALESCE(o.authority_evidence->>'bundle_identity',''),
		       COALESCE(o.authority_evidence->>'pack_inventory_generation',''),
		       COALESCE(o.authority_evidence->>'runtime_instance_id',''),
		       COALESCE((o.authority_evidence->>'context_publication_generation')::bigint,0),
		       COALESCE(o.authority_evidence->>'plan_generation',''),
		       (a.launched_at IS NOT NULL),COALESCE(a.failure,'{}'::jsonb)::text
		FROM runtime_external_effect_operations o
		JOIN runtime_external_effect_attempts a ON a.operation_id=o.operation_id
		 AND a.attempt_ordinal=(SELECT MAX(latest.attempt_ordinal) FROM runtime_external_effect_attempts latest WHERE latest.operation_id=o.operation_id)
		WHERE o.authority_kind IN ('serve_registration','channel_confirmation')
		  AND o.authority_evidence->>'onboarding_operation_id'=$1
		ORDER BY o.operation_id
	`
	if !postgres {
		query = `
		SELECT o.operation_id,o.effect_kind,o.authority_kind,o.authority_id,o.state,a.state,
		       json_extract(o.authority_evidence,'$.onboarding_operation_id'),
		       COALESCE(json_extract(o.authority_evidence,'$.onboarding_revision'),0),
		       COALESCE(json_extract(o.authority_evidence,'$.bundle_hash'),''),
		       COALESCE(json_extract(o.authority_evidence,'$.bundle_identity'),''),
		       COALESCE(json_extract(o.authority_evidence,'$.pack_inventory_generation'),''),
		       COALESCE(json_extract(o.authority_evidence,'$.runtime_instance_id'),''),
		       COALESCE(json_extract(o.authority_evidence,'$.context_publication_generation'),0),
		       COALESCE(json_extract(o.authority_evidence,'$.plan_generation'),''),
		       (a.launched_at IS NOT NULL),COALESCE(a.failure,'{}')
		FROM runtime_external_effect_operations o
		JOIN runtime_external_effect_attempts a ON a.operation_id=o.operation_id
		 AND a.attempt_ordinal=(SELECT MAX(latest.attempt_ordinal) FROM runtime_external_effect_attempts latest WHERE latest.operation_id=o.operation_id)
		WHERE o.authority_kind IN ('serve_registration','channel_confirmation')
		  AND json_extract(o.authority_evidence,'$.onboarding_operation_id')=?
		ORDER BY o.operation_id
		`
	}
	rows, err := queryer.QueryContext(ctx, query, onboardingOperationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanChannelOnboardingEffectOutcomes(rows)
}

func reconcileChannelOnboardingEffectAttempts(ctx context.Context, tx *sql.Tx, story *mutationprotocol.Attempt, onboardingOperationID string, now time.Time, postgres bool) error {
	prelaunchFailure, err := channelOnboardingEffectRecoveryFailure(runtimefailures.ClassLifecycleConflict, "channel_effect_prelaunch_abandoned", now, true)
	if err != nil {
		return err
	}
	uncertainFailure, err := channelOnboardingEffectRecoveryFailure(runtimefailures.ClassOutcomeUncertain, "channel_effect_outcome_unconfirmed", now, false)
	if err != nil {
		return err
	}
	candidates, err := channelOnboardingActiveEffectCandidates(ctx, tx, onboardingOperationID, postgres)
	if err != nil {
		return err
	}
	if postgres {
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts a SET state='terminal_failure', failure=$1::jsonb, completed_at=$2, updated_at=$2 FROM runtime_external_effect_operations o WHERE o.operation_id=a.operation_id AND a.state='authorized' AND o.authority_kind IN ('serve_registration','channel_confirmation') AND o.authority_evidence->>'onboarding_operation_id'=$3`, string(prelaunchFailure), now, onboardingOperationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts a SET state='outcome_uncertain', failure=$1::jsonb, completed_at=$2, updated_at=$2 FROM runtime_external_effect_operations o WHERE o.operation_id=a.operation_id AND a.state IN ('launched','response_observed') AND o.authority_kind IN ('serve_registration','channel_confirmation') AND o.authority_evidence->>'onboarding_operation_id'=$3`, string(uncertainFailure), now, onboardingOperationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations o SET state=a.state, completed_at=$2, updated_at=$2 FROM runtime_external_effect_attempts a WHERE a.operation_id=o.operation_id AND a.attempt_ordinal=(SELECT MAX(latest.attempt_ordinal) FROM runtime_external_effect_attempts latest WHERE latest.operation_id=o.operation_id) AND a.state IN ('terminal_failure','outcome_uncertain') AND o.authority_kind IN ('serve_registration','channel_confirmation') AND o.authority_evidence->>'onboarding_operation_id'=$1`, onboardingOperationID, now); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET state='terminal_failure', failure=?, completed_at=?, updated_at=? WHERE state='authorized' AND operation_id IN (SELECT o.operation_id FROM runtime_external_effect_operations o WHERE o.operation_id=runtime_external_effect_attempts.operation_id AND o.authority_kind IN ('serve_registration','channel_confirmation') AND json_extract(o.authority_evidence,'$.onboarding_operation_id')=?)`, string(prelaunchFailure), now, now, onboardingOperationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET state='outcome_uncertain', failure=?, completed_at=?, updated_at=? WHERE state IN ('launched','response_observed') AND operation_id IN (SELECT o.operation_id FROM runtime_external_effect_operations o WHERE o.operation_id=runtime_external_effect_attempts.operation_id AND o.authority_kind IN ('serve_registration','channel_confirmation') AND json_extract(o.authority_evidence,'$.onboarding_operation_id')=?)`, string(uncertainFailure), now, now, onboardingOperationID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state=(SELECT a.state FROM runtime_external_effect_attempts a WHERE a.operation_id=runtime_external_effect_operations.operation_id ORDER BY a.attempt_ordinal DESC LIMIT 1), completed_at=?, updated_at=? WHERE authority_kind IN ('serve_registration','channel_confirmation') AND json_extract(authority_evidence,'$.onboarding_operation_id')=? AND EXISTS (SELECT 1 FROM runtime_external_effect_attempts a WHERE a.operation_id=runtime_external_effect_operations.operation_id AND a.attempt_ordinal=(SELECT MAX(latest.attempt_ordinal) FROM runtime_external_effect_attempts latest WHERE latest.operation_id=runtime_external_effect_operations.operation_id) AND a.state IN ('terminal_failure','outcome_uncertain'))`, now, now, onboardingOperationID); err != nil {
			return err
		}
	}
	return recordRecoveredExternalEffectStories(ctx, story, tx, candidates, now, postgres)
}

func channelOnboardingActiveEffectCandidates(ctx context.Context, tx *sql.Tx, onboardingOperationID string, postgres bool) ([]externalEffectRecoveryCandidate, error) {
	query := `SELECT a.attempt_id::text FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id WHERE a.state IN ('authorized','launched','response_observed') AND o.authority_kind IN ('serve_registration','channel_confirmation') AND o.authority_evidence->>'onboarding_operation_id'=$1`
	if !postgres {
		query = `SELECT a.attempt_id FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id WHERE a.state IN ('authorized','launched','response_observed') AND o.authority_kind IN ('serve_registration','channel_confirmation') AND json_extract(o.authority_evidence,'$.onboarding_operation_id')=?`
	}
	rows, err := tx.QueryContext(ctx, query, onboardingOperationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []externalEffectRecoveryCandidate
	for rows.Next() {
		var candidate externalEffectRecoveryCandidate
		if err := rows.Scan(&candidate.AttemptID); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

func channelOnboardingEffectRecoveryFailure(class runtimefailures.Class, code string, now time.Time, launchRejected bool) ([]byte, error) {
	err := runtimefailures.New(class, code, "external-effects", "channel_onboarding_reconcile", map[string]any{
		"recovered_at": now.UTC().Format(time.RFC3339Nano), "launch_rejected": launchRejected,
	})
	envelope, ok := runtimefailures.EnvelopeFromError(err)
	if !ok {
		return nil, fmt.Errorf("construct channel onboarding effect recovery failure")
	}
	return json.Marshal(envelope)
}

func scanChannelOnboardingEffectOutcomes(rows *sql.Rows) ([]runtimeeffects.ChannelOnboardingEffectOutcome, error) {
	out := []runtimeeffects.ChannelOnboardingEffectOutcome{}
	for rows.Next() {
		var item runtimeeffects.ChannelOnboardingEffectOutcome
		var kind, authorityKind, state, attemptState, planGeneration, failureRaw string
		if err := rows.Scan(
			&item.OperationID, &kind, &authorityKind, &item.AuthorityID, &state, &attemptState,
			&item.OnboardingOperationID, &item.OnboardingRevision, &item.BundleHash,
			&item.BundleIdentity, &item.PackInventoryGeneration, &item.RuntimeInstanceID,
			&item.ContextPublicationGeneration, &planGeneration, &item.Launched, &failureRaw,
		); err != nil {
			return nil, err
		}
		var err error
		item.PlanGeneration, err = plangeneration.Parse(planGeneration)
		if err != nil {
			return nil, fmt.Errorf("decode channel onboarding effect %s plan generation: %w", item.OperationID, err)
		}
		item.Kind = runtimeeffects.Kind(kind)
		item.AuthorityKind = runtimeeffects.AuthorityKind(authorityKind)
		item.State = runtimeeffects.State(state)
		item.AttemptState = runtimeeffects.State(attemptState)
		if strings.TrimSpace(failureRaw) != "" && strings.TrimSpace(failureRaw) != "{}" {
			failure, err := runtimefailures.UnmarshalEnvelope([]byte(failureRaw))
			if err != nil {
				return nil, fmt.Errorf("decode channel onboarding effect %s failure: %w", item.OperationID, err)
			}
			item.LaunchRejected, _ = failure.Detail.Attributes["launch_rejected"].(bool)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *EffectPostgresOwner) AuthorizeExternalAttempt(ctx context.Context, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	if processEffectAuthority(authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectAuthorize, s) {
		var attempt runtimeeffects.Attempt
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectAuthorizeOperation(s, authority, req, &attempt))
		return attempt, err
	}
	if authority.StartupProbe.Preparation != nil {
		if err := authority.ValidatePreparedProbeRequest(req); err != nil {
			return runtimeeffects.Attempt{}, err
		}
	}
	var err error
	req.Lineage, err = bindExternalEffectRunLineage(ctx, authority, req.Lineage)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.Attempt{}, err
	}
	if req.Kind == runtimeeffects.KindProviderTurn {
		authority, err = runtimeeffects.BindCompletionRequest(authority, req)
		if err != nil {
			return runtimeeffects.Attempt{}, err
		}
		req.CompletionRequest = authority.CompletionRequest
	}
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(ctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.Attempt, error) {
		var attempt runtimeeffects.Attempt
		err := mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
			var err error
			req.InstanceOwnership, err = prepareProviderTurnOwnership(ctx, tx, authority, req, s.delivery, s.directives)
			if err != nil {
				return err
			}
			ctx = withAdmittedTurnOwnership(ctx, tx, authority.Target.AgentIdentity, req.InstanceOwnership)
			if err := requireExternalEffectAuthorityPostgres(ctx, s.channelChecks, tx, authority, true); err != nil {
				return err
			}
			if err := s.validateProviderOrigin(ctx, tx, authority, req); err != nil {
				return err
			}
			if err := requireProviderResumeParentTx(ctx, tx, true, authority, req); err != nil {
				return err
			}
			if err := requireAttemptSessionGrant(ctx, tx, true, authority, req); err != nil {
				return err
			}
			if err := prepareBusinessTurnTx(ctx, tx, true, authority, req); err != nil {
				return err
			}
			authority.LeaseExpiresAt, err = externalEffectAttemptLeasePostgres(ctx, tx, authority)
			if err != nil {
				return err
			}
			if existing, found, err := loadExistingExternalAttemptPostgres(ctx, tx, req.OperationID); err != nil {
				return err
			} else if found {
				if resumed, ok := resumeProviderRegistrationAuthorization(authority, req, existing); ok {
					attempt = resumed
					return nil
				}
				var retry bool
				attempt, retry, err = authorizePrelaunchRetryPostgres(ctx, tx, authority, req, existing)
				if err != nil {
					return err
				}
				if !retry {
					return externalEffectReplayRefusal(authority, req, existing)
				}
				reservations, err := prepareCompletionBudgetReservationsPostgres(ctx, tx, authority, req.Now.UTC())
				if err != nil {
					return err
				}
				return insertCompletionBudgetReservationsPostgres(ctx, tx, attempt.AttemptID, reservations, req.Now.UTC())
			}
			reservations, err := prepareCompletionBudgetReservationsPostgres(ctx, tx, authority, req.Now.UTC())
			if err != nil {
				return err
			}
			attempt, err = insertExternalAttemptPostgres(ctx, tx, authority, req)
			if err != nil {
				return err
			}
			return insertCompletionBudgetReservationsPostgres(ctx, tx, attempt.AttemptID, reservations, req.Now.UTC())
		})
		if err == nil {
			err = mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
				ctx = withAdmittedTurnOwnership(ctx, tx, authority.Target.AgentIdentity, req.InstanceOwnership)
				return bindBusinessTurnAttemptTx(ctx, tx, true, attempt, req.Now)
			})
		}
		return attempt, err
	})
	attempt, acknowledged := result.Value()
	if !acknowledged {
		return runtimeeffects.Attempt{}, result.Err()
	}
	attempt.AuthorizationAcknowledged = true
	return attempt, result.Err()
}

func requireAttemptSessionGrant(ctx context.Context, tx *sql.Tx, postgres bool, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) error {
	if req.Kind != runtimeeffects.KindProviderTurn || authority.Target.Kind != runtimeeffects.UsageTargetAgentTurn || !authority.Target.Memory.Enabled {
		if req.SessionGrantID != "" || req.SessionLockOwner != "" {
			return fmt.Errorf("session grant cannot attach to a non-memory provider attempt")
		}
		return nil
	}
	if strings.TrimSpace(req.SessionGrantID) == "" || strings.TrimSpace(req.SessionLockOwner) == "" {
		return fmt.Errorf("memory provider attempt requires its exact session grant")
	}
	var checkpoint []string
	if req.ProviderCall != nil {
		checkpoint = []string{req.ProviderCall.ContextCheckpointID}
	}
	current, err := exactSessionGrantCurrentTx(ctx, tx, postgres, authority.Target.SessionID, authority.Target.RunID, req.SessionGrantID, req.SessionLockOwner, checkpoint...)
	if err != nil {
		return fmt.Errorf("check memory provider attempt session grant: %w", err)
	}
	if !current {
		return fmt.Errorf("memory provider attempt session grant is no longer current")
	}
	return nil
}

func exactSessionGrantCurrentTx(ctx context.Context, tx *sql.Tx, postgres bool, sessionID, runID, grantID, lockOwner string, checkpoint ...string) (bool, error) {
	query := `SELECT lease_expires_at FROM agent_sessions WHERE session_id=? AND run_id=? AND lease_grant_id=? AND lease_holder=? AND status='active'`
	args := []any{sessionID, runID, grantID, lockOwner}
	if postgres {
		query = `SELECT lease_expires_at FROM agent_sessions WHERE session_id=$1::uuid AND run_id=$2::uuid AND lease_grant_id=$3 AND lease_holder=$4 AND status='active'`
	}
	if len(checkpoint) != 0 {
		if postgres {
			query += ` AND COALESCE(runtime_state->'context_checkpoints'->-1->>'id','')=$5`
		} else {
			query += ` AND COALESCE(json_extract(runtime_state,'$.context_checkpoints[#-1].id'),'')=?`
		}
		args = append(args, checkpoint[0])
	}
	if postgres {
		query += ` FOR UPDATE`
	}
	var expiresRaw any
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&expiresRaw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	expires, valid, err := sqliteTimeValue(expiresRaw)
	if err != nil {
		return false, fmt.Errorf("decode exact grant expiry: %w", err)
	}
	if !valid {
		return false, nil
	}
	now, err := selectedStoreGrantDecisionNowTx(ctx, tx, postgres)
	if err != nil {
		return false, err
	}
	return expires.After(now), nil
}

func selectedStoreGrantDecisionNowTx(ctx context.Context, tx *sql.Tx, postgres bool) (time.Time, error) {
	if !postgres {
		return time.Now().UTC(), nil
	}
	var now time.Time
	if err := tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read grant decision time after session lock: %w", err)
	}
	return now.UTC(), nil
}

func requireLaunchSessionGrant(ctx context.Context, tx *sql.Tx, postgres bool, attempt runtimeeffects.Attempt, now time.Time) error {
	if attempt.Kind != runtimeeffects.KindProviderTurn || attempt.Authority.Target.Kind != runtimeeffects.UsageTargetAgentTurn || !attempt.Authority.Target.Memory.Enabled {
		return nil
	}
	query := `SELECT session_grant_id, session_lock_owner FROM runtime_external_effect_attempts WHERE attempt_id=? AND operation_id=?`
	if postgres {
		query = `SELECT session_grant_id, session_lock_owner FROM runtime_external_effect_attempts WHERE attempt_id=$1::uuid AND operation_id=$2::uuid FOR UPDATE`
	}
	var storedGrant, storedOwner sql.NullString
	if err := tx.QueryRowContext(ctx, query, attempt.AttemptID, attempt.OperationID).Scan(&storedGrant, &storedOwner); err != nil {
		return fmt.Errorf("read original completion session grant: %w", err)
	}
	if !storedGrant.Valid || !storedOwner.Valid || storedGrant.String != attempt.SessionGrantID || storedOwner.String != attempt.SessionLockOwner {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "completion_session_grant_stale", "external-effects", "launch_attempt", nil)
	}
	return requireAttemptSessionGrant(ctx, tx, postgres, attempt.Authority, runtimeeffects.AuthorizeRequest{
		Kind: attempt.Kind, SessionGrantID: storedGrant.String, SessionLockOwner: storedOwner.String, Now: now,
	})
}

func (s *EffectSQLiteOwner) AuthorizeExternalAttempt(ctx context.Context, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	if processEffectAuthority(authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectAuthorize, s) {
		var attempt runtimeeffects.Attempt
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectAuthorizeOperation(s, authority, req, &attempt))
		return attempt, err
	}
	if authority.StartupProbe.Preparation != nil {
		if err := authority.ValidatePreparedProbeRequest(req); err != nil {
			return runtimeeffects.Attempt{}, err
		}
	}
	var err error
	req.Lineage, err = bindExternalEffectRunLineage(ctx, authority, req.Lineage)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.Attempt{}, err
	}
	if req.Kind == runtimeeffects.KindProviderTurn {
		authority, err = runtimeeffects.BindCompletionRequest(authority, req)
		if err != nil {
			return runtimeeffects.Attempt{}, err
		}
		req.CompletionRequest = authority.CompletionRequest
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite authorize external attempt", mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.Attempt, error) {
		var attempt runtimeeffects.Attempt
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			req.InstanceOwnership, err = prepareProviderTurnOwnership(txctx, tx, authority, req, s.delivery, s.directives)
			if err != nil {
				return err
			}
			txctx = withAdmittedTurnOwnership(txctx, tx, authority.Target.AgentIdentity, req.InstanceOwnership)
			if err := requireExternalEffectAuthoritySQLite(txctx, s.channelChecks, tx, authority, true); err != nil {
				return err
			}
			if err := s.validateProviderOrigin(txctx, tx, authority, req); err != nil {
				return err
			}
			if err := requireProviderResumeParentTx(txctx, tx, false, authority, req); err != nil {
				return err
			}
			if err := requireAttemptSessionGrant(txctx, tx, false, authority, req); err != nil {
				return err
			}
			if err := prepareBusinessTurnTx(txctx, tx, false, authority, req); err != nil {
				return err
			}
			authority.LeaseExpiresAt, err = externalEffectAttemptLeaseSQLite(txctx, tx, authority)
			if err != nil {
				return err
			}
			if existing, found, err := loadExistingExternalAttemptSQLite(txctx, tx, req.OperationID); err != nil {
				return err
			} else if found {
				attempt, err = authorizeExistingExternalAttemptSQLiteTx(txctx, tx, authority, req, existing)
				return err
			}
			reservations, err := prepareCompletionBudgetReservationsSQLite(txctx, tx, authority, req.Now.UTC())
			if err != nil {
				return err
			}
			attempt, err = insertExternalAttemptSQLiteTx(txctx, tx, authority, req)
			if err != nil {
				return err
			}
			return insertCompletionBudgetReservationsSQLite(txctx, tx, attempt.AttemptID, reservations, req.Now.UTC())
		})
		if err == nil {
			err = mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
				txctx = withAdmittedTurnOwnership(txctx, tx, authority.Target.AgentIdentity, req.InstanceOwnership)
				return bindBusinessTurnAttemptTx(txctx, tx, false, attempt, req.Now)
			})
		}
		return attempt, err
	})
	attempt, acknowledged := result.Value()
	if !acknowledged {
		return runtimeeffects.Attempt{}, result.Err()
	}
	attempt.AuthorizationAcknowledged = true
	return attempt, result.Err()
}

func (s *EffectPostgresOwner) validateProviderOrigin(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) error {
	return validateProviderWorkOrigin(ctx, tx, authority, req, s.delivery, s.directives)
}

func (s *EffectSQLiteOwner) validateProviderOrigin(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) error {
	return validateProviderWorkOrigin(ctx, tx, authority, req, s.delivery, s.directives)
}

func bindExternalEffectRunLineage(ctx context.Context, authority runtimeeffects.Authority, lineage map[string]string) (map[string]string, error) {
	out := make(map[string]string, len(lineage)+1)
	for key, value := range lineage {
		out[key] = value
	}
	runID := strings.TrimSpace(authority.SelectedFork.ForkRunID)
	if authority.Kind == runtimeeffects.AuthorityConversationForkChat {
		runID = strings.TrimSpace(authority.ForkChat.SourceRunID)
	}
	if authority.Kind == runtimeeffects.AuthorityNormalAgent {
		runID = strings.TrimSpace(authority.Target.RunID)
		if runID == "" {
			var ok bool
			var err error
			runID, ok, err = runtimecurrentstate.RunIDFromContext(ctx)
			if err != nil {
				return nil, err
			}
			if !ok {
				return out, nil
			}
		}
	}
	if runID == "" {
		return out, nil
	}
	if existing := strings.TrimSpace(out["run_id"]); existing != "" && existing != runID {
		return nil, fmt.Errorf("external effect lineage run_id conflicts with authority run_id")
	}
	out["run_id"] = runID
	return out, nil
}

func authorizeExistingExternalAttemptSQLiteTx(txctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) (runtimeeffects.Attempt, error) {
	if resumed, ok := resumeProviderRegistrationAuthorization(authority, req, existing); ok {
		return resumed, nil
	}
	attempt, retry, err := authorizePrelaunchRetrySQLite(txctx, tx, authority, req, existing)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	if retry {
		reservations, reserveErr := prepareCompletionBudgetReservationsSQLite(txctx, tx, authority, req.Now.UTC())
		if reserveErr != nil {
			return runtimeeffects.Attempt{}, reserveErr
		}
		return attempt, insertCompletionBudgetReservationsSQLite(txctx, tx, attempt.AttemptID, reservations, req.Now.UTC())
	}
	return runtimeeffects.Attempt{}, externalEffectReplayRefusal(authority, req, existing)
}

type existingExternalAttempt struct {
	providerRequestJSON  string
	authorityKind        string
	authorityID          string
	operationMode        string
	attemptMode          string
	kind                 string
	class                string
	agentRunID           string
	agentID              string
	agentNameOwner       string
	agentNameSource      string
	agentRoutePresence   string
	flowScopeKey         string
	flowInstanceID       string
	flowInstance         string
	epoch                int64
	generation           uint64
	fingerprint          string
	capabilityPlan       string
	agentFrame           []byte
	capabilitySurfaceID  string
	bundleHash           sql.NullString
	authorityEvidence    []byte
	evidenceJSON         string
	originDeliveryID     string
	originRunID          string
	originRouteIdentity  string
	originClaimVersion   int64
	originClaimToken     string
	originSubscriberType string
	originSubscriberID   string
	originKind           string
	originDirectiveID    string
	originDirectiveOwner string
	operationState       string
	attemptID            string
	adapter              string
	transport            string
	attemptState         string
	attemptOrdinal       int
	launched             bool
	failureJSON          string
}

type externalEffectStorySource struct {
	AuthorityEvidence []byte

	AttemptID     string
	Kind          string
	Class         string
	Adapter       string
	Transport     string
	AuthorityKind string
	AuthorityID   string
	AgentID       string
	ExecutionMode string
	Ordinal       int
	BundleHash    string
}

type ExternalEffectStorySource = externalEffectStorySource

func externalEffectStorySourceFromAttempt(attempt runtimeeffects.Attempt) externalEffectStorySource {
	evidence, _ := json.Marshal(attempt.Authority.Evidence())
	return externalEffectStorySource{
		AuthorityEvidence: evidence,

		AttemptID: attempt.AttemptID, Kind: string(attempt.Kind), Class: string(attempt.Class),
		Adapter: attempt.Adapter, Transport: attempt.Transport, AuthorityKind: string(attempt.Authority.Kind),
		AuthorityID: attempt.Authority.ID, AgentID: attempt.Authority.Normal.AgentID,
		ExecutionMode: string(attempt.Authority.ExecutionMode), Ordinal: attempt.Ordinal,
	}
}

func loadExternalEffectStorySource(ctx context.Context, tx *sql.Tx, attemptID string, postgres bool) (externalEffectStorySource, error) {
	query := `
		SELECT CAST(a.attempt_id AS TEXT), o.effect_kind, o.effect_class, a.adapter, a.transport,
		       o.authority_kind, o.authority_id, COALESCE(o.agent_id, ''), o.execution_mode, a.attempt_ordinal, COALESCE(o.bundle_hash,''), o.authority_evidence
		FROM runtime_external_effect_attempts a
		JOIN runtime_external_effect_operations o ON o.operation_id = a.operation_id
		WHERE a.attempt_id = ?
	`
	if postgres {
		query = `
			SELECT a.attempt_id::text, o.effect_kind, o.effect_class, a.adapter, a.transport,
			       o.authority_kind, o.authority_id, COALESCE(o.agent_id, ''), o.execution_mode, a.attempt_ordinal, COALESCE(o.bundle_hash,''), o.authority_evidence
			FROM runtime_external_effect_attempts a
			JOIN runtime_external_effect_operations o ON o.operation_id = a.operation_id
			WHERE a.attempt_id = $1::uuid
		`
	}
	var source externalEffectStorySource
	if err := tx.QueryRowContext(ctx, query, strings.TrimSpace(attemptID)).Scan(
		&source.AttemptID, &source.Kind, &source.Class, &source.Adapter, &source.Transport,
		&source.AuthorityKind, &source.AuthorityID, &source.AgentID, &source.ExecutionMode, &source.Ordinal, &source.BundleHash, &source.AuthorityEvidence,
	); err != nil {
		return externalEffectStorySource{}, fmt.Errorf("load external effect author activity source: %w", err)
	}
	return source, nil
}

type externalEffectStoryDisposition struct {
	Launch bool
}

var externalEffectStoryDispositions = map[string]externalEffectStoryDisposition{
	"provider_turn/anthropic_api":                        {Launch: true},
	"provider_turn/openai_compatible":                    {Launch: true},
	"provider_turn/openai_responses":                     {Launch: true},
	"provider_turn/claude_cli":                           {Launch: true},
	"provider_turn/mock_python":                          {Launch: true},
	"provider_startup_probe/claude_cli_startup_probe":    {Launch: true},
	"serve_registration/provider_registration":           {Launch: true},
	"channel_confirmation/channel_confirmation":          {Launch: true},
	"channel_confirmation/channel_confirmation_whatsapp": {Launch: true},
	"channel_delivery/channel_delivery":                  {Launch: true},
	"channel_delivery/channel_delivery_whatsapp":         {Launch: true},
	"channel_native_setting/channel_native_setting":      {Launch: true},
	"channel_logout/channel_logout_whatsapp":             {Launch: true},
	"channel_action_ack/channel_action_ack":              {Launch: true},
	"http_tool_target/authored_http_tool":                {Launch: true},
	"managed_credential_request/managed_credential":      {},
	"native_web_search_http/native_web_search":           {Launch: true},
	"mcp_http_request/mcp_tools_call_http":               {Launch: true},
	"mcp_stdio_request/mcp_tools_call_stdio":             {Launch: true},
	"native_command/native_bash":                         {Launch: true},
	"native_command/native_read_file":                    {Launch: true},
	"native_file_write/native_write_file":                {Launch: true},
	"tool_result_relay/tool_result_relay":                {},
	"claude_tool_result_relay/claude_tool_result_relay":  {},
}

func ExternalEffectStoryDispositionKeys() map[string]bool {
	result := make(map[string]bool, len(externalEffectStoryDispositions))
	for key, disposition := range externalEffectStoryDispositions {
		result[key] = disposition.Launch
	}
	return result
}

func externalEffectStoryDispositionFor(kind, adapter string) (externalEffectStoryDisposition, error) {
	key := strings.TrimSpace(kind) + "/" + strings.TrimSpace(adapter)
	disposition, ok := externalEffectStoryDispositions[key]
	if !ok {
		return externalEffectStoryDisposition{}, fmt.Errorf("external effect registration %q has no author activity disposition", key)
	}
	return disposition, nil
}

func recordExternalEffectStory(ctx context.Context, story *mutationprotocol.Attempt, source externalEffectStorySource, state runtimeeffects.State, failure *runtimefailures.Envelope, occurredAt time.Time) error {
	if story == nil {
		return fmt.Errorf("external effect author activity owner is required")
	}
	disposition, err := externalEffectStoryDispositionFor(source.Kind, source.Adapter)
	if err != nil {
		return err
	}
	if state == runtimeeffects.StateLaunched {
		if !disposition.Launch {
			return nil
		}
	}
	if state != runtimeeffects.StateLaunched && state != runtimeeffects.StateTerminalFailure && state != runtimeeffects.StateOutcomeUncertain {
		return nil
	}
	transition := string(state)
	attempt := source.Ordinal
	identity := source.AttemptID + ":" + transition
	var scope runtimeauthoractivity.Scope
	parent, err := runtimeauthoractivity.DeploymentEffectParent(source.AuthorityKind, source.AuthorityID, source.AuthorityEvidence)
	if err != nil {
		return err
	}
	var deploymentEvidence []byte
	if parent != nil {
		current, ok := runtimeauthoractivity.ScopeFromContext(ctx)
		if !ok || current.RuntimeInstanceID == "" || source.BundleHash != "" {
			return fmt.Errorf("deployment effect lifecycle requires exact runtime scope and no bundle")
		}
		scope = runtimeauthoractivity.RuntimeScope(current.RuntimeInstanceID)
		deploymentEvidence = source.AuthorityEvidence
	} else if strings.TrimSpace(source.BundleHash) != "" {
		current, ok := runtimeauthoractivity.ScopeFromContext(ctx)
		if !ok || strings.TrimSpace(current.RuntimeInstanceID) == "" {
			return fmt.Errorf("external effect author activity requires current runtime scope")
		}
		scope = runtimeauthoractivity.BundleScope(current.RuntimeInstanceID, source.BundleHash)
	}
	return story.Record(ctx, runtimeauthoractivity.Draft{
		Kind: runtimeauthoractivity.KindEffectLifecycle, Transition: transition,
		SourceOwner: "runtime_external_effect_attempts", SourceIdentity: identity, DedupKey: "effect:" + identity,
		OccurredAt: occurredAt.UTC(), AgentID: source.AgentID,
		Scope: scope, EffectAuthorityEvidence: deploymentEvidence,
		Projection: runtimeauthoractivity.Projection{
			EffectClass: source.Class, Attempt: &attempt, Adapter: source.Adapter, Transport: source.Transport,
			AuthorityKind: source.AuthorityKind, AuthorityID: source.AuthorityID, ExecutionMode: source.ExecutionMode,
		},
		Failure: failure,
	})
}

func RecordExternalEffectStory(ctx context.Context, story *mutationprotocol.Attempt, source ExternalEffectStorySource, state runtimeeffects.State, failure *runtimefailures.Envelope, occurredAt time.Time) error {
	return recordExternalEffectStory(ctx, story, source, state, failure, occurredAt)
}

func recordSettledExternalEffectStory(ctx context.Context, story *mutationprotocol.Attempt, tx *sql.Tx, settlement runtimeeffects.Settlement, postgres bool) error {
	if settlement.State != runtimeeffects.StateTerminalFailure && settlement.State != runtimeeffects.StateOutcomeUncertain {
		return nil
	}
	source, err := loadExternalEffectStorySource(ctx, tx, settlement.AttemptID, postgres)
	if err != nil {
		return err
	}
	state, failure, occurredAt, err := loadExternalEffectStorySettlement(ctx, tx, settlement.AttemptID, settlement.OperationID, postgres)
	if err != nil {
		return err
	}
	return recordExternalEffectStory(ctx, story, source, state, failure, occurredAt)
}

func loadExternalEffectStorySettlement(ctx context.Context, tx *sql.Tx, attemptID, operationID string, postgres bool) (runtimeeffects.State, *runtimefailures.Envelope, time.Time, error) {
	query := `SELECT state, COALESCE(failure, 'null'), completed_at FROM runtime_external_effect_attempts WHERE attempt_id = ? AND operation_id = ?`
	if postgres {
		query = `SELECT state, COALESCE(failure, 'null'::jsonb), completed_at FROM runtime_external_effect_attempts WHERE attempt_id = $1::uuid AND operation_id = $2::uuid`
	}
	var state string
	var failureRaw []byte
	var completedAtRaw any
	if err := tx.QueryRowContext(ctx, query, strings.TrimSpace(attemptID), strings.TrimSpace(operationID)).Scan(&state, &failureRaw, &completedAtRaw); err != nil {
		return "", nil, time.Time{}, fmt.Errorf("load settled external effect author activity source: %w", err)
	}
	return decodeExternalEffectStorySettlement(state, failureRaw, completedAtRaw)
}

func decodeExternalEffectStorySettlement(state string, failureRaw []byte, completedAtRaw any) (runtimeeffects.State, *runtimefailures.Envelope, time.Time, error) {
	completedAt, ok, err := sqliteTimeValue(completedAtRaw)
	if err != nil || !ok {
		return "", nil, time.Time{}, fmt.Errorf("load settled external effect completion time: %w", firstNonNilError(err, fmt.Errorf("completed_at is required")))
	}
	var failure *runtimefailures.Envelope
	if raw := strings.TrimSpace(string(failureRaw)); raw != "" && raw != "null" {
		decoded, err := runtimefailures.UnmarshalEnvelope(failureRaw)
		if err != nil {
			return "", nil, time.Time{}, fmt.Errorf("decode settled external effect failure: %w", err)
		}
		failure = &decoded
	}
	return runtimeeffects.State(strings.TrimSpace(state)), failure, completedAt.UTC(), nil
}

type externalEffectRecoveryCandidate struct {
	OperationID        string
	AttemptID          string
	OperationMode      string
	AttemptMode        string
	AuthorityEvidence  string
	LineageRunID       string
	AuthorityRunID     string
	ConcreteAgentRunID string
	AgentRunID         string
	AuthorityKind      string
	EffectKind         string
	HasUsageTarget     bool
	State              string
}

type externalEffectRecoveryAuthorityEvidence struct {
	ExecutionMode string `json:"execution_mode"`
}

func (c externalEffectRecoveryCandidate) admit(request runtimeeffects.RecoveryRequest) error {
	mode, err := c.recoveryMode()
	if err != nil {
		return err
	}
	return request.Admit(mode)
}

func (c externalEffectRecoveryCandidate) recoveryMode() (executionmode.Mode, error) {
	mode, ok := executionmode.Parse(c.OperationMode)
	if !ok || c.AttemptMode != c.OperationMode {
		return mode, fmt.Errorf("external effect recovery execution mode conflicts for attempt %s", c.AttemptID)
	}
	var evidence externalEffectRecoveryAuthorityEvidence
	if err := json.Unmarshal([]byte(c.AuthorityEvidence), &evidence); err != nil {
		return mode, fmt.Errorf("decode external effect recovery authority evidence for attempt %s: %w", c.AttemptID, err)
	}
	if evidence.ExecutionMode != c.OperationMode {
		return mode, fmt.Errorf("external effect recovery authority evidence mode conflicts for attempt %s", c.AttemptID)
	}
	return mode, nil
}

func admitExternalEffectRecoveryCandidates(request runtimeeffects.RecoveryRequest, candidates []externalEffectRecoveryCandidate) error {
	for _, candidate := range candidates {
		if err := candidate.admit(request); err != nil {
			return err
		}
	}
	return nil
}

func (c externalEffectRecoveryCandidate) runID() (string, error) {
	lineageRunID := strings.TrimSpace(c.LineageRunID)
	authorityRunID := strings.TrimSpace(c.AuthorityRunID)
	concreteAgentRunID := strings.TrimSpace(c.ConcreteAgentRunID)
	agentRunID := strings.TrimSpace(c.AgentRunID)
	conflict := lineageRunID != "" && authorityRunID != "" && lineageRunID != authorityRunID
	if c.AuthorityKind == string(runtimeeffects.AuthorityNormalAgent) {
		conflict = conflict || lineageRunID == "" || agentRunID == "" || lineageRunID != agentRunID
		if c.HasUsageTarget {
			conflict = conflict || authorityRunID == "" || concreteAgentRunID == "" ||
				authorityRunID != agentRunID || concreteAgentRunID != agentRunID
		} else {
			conflict = conflict || authorityRunID != "" || concreteAgentRunID != ""
		}
	} else if agentRunID != "" {
		conflict = true
	}
	if conflict {
		return "", runtimefailures.New(
			runtimefailures.ClassLifecycleConflict,
			"external_effect_run_identity_conflict",
			"external-effects",
			"startup_reconcile",
			map[string]any{"attempt_id": strings.TrimSpace(c.AttemptID)},
		)
	}
	if lineageRunID != "" {
		return lineageRunID, nil
	}
	if agentRunID != "" {
		return agentRunID, nil
	}
	return authorityRunID, nil
}

func loadExternalEffectRecoveryCandidates(ctx context.Context, tx *sql.Tx, postgres bool, selectedExecutionID string, mode ...recoveryReadMode) ([]externalEffectRecoveryCandidate, error) {
	query := `SELECT CAST(o.operation_id AS TEXT), CAST(a.attempt_id AS TEXT), o.execution_mode, a.execution_mode, o.authority_evidence, COALESCE(json_extract(o.lineage, '$.run_id'), ''), COALESCE(json_extract(o.authority_evidence, '$.usage_target.run_id'), ''), COALESCE(json_extract(o.authority_evidence, '$.usage_target.agent_identity.run_id'), ''), COALESCE(o.agent_run_id,''), o.authority_kind, o.effect_kind, (a.usage_target_kind IS NOT NULL), a.state FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id WHERE a.state IN ('authorized','launched','response_observed') AND ` + sqliteRecoveryCandidatePredicate + ` AND ? ORDER BY a.attempt_id`
	if postgres {
		query = `SELECT o.operation_id::text, a.attempt_id::text, o.execution_mode, a.execution_mode, o.authority_evidence::text, COALESCE(o.lineage->>'run_id', ''), COALESCE(o.authority_evidence #>> '{usage_target,run_id}', ''), COALESCE(o.authority_evidence #>> '{usage_target,agent_identity,run_id}', ''), COALESCE(o.agent_run_id::text,''), o.authority_kind, o.effect_kind, (a.usage_target_kind IS NOT NULL), a.state FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id WHERE a.state IN ('authorized','launched','response_observed') AND ` + postgresRecoveryCandidatePredicate + ` AND $2::boolean ORDER BY a.attempt_id`
		if recoveryLocks(mode) {
			query += ` FOR UPDATE OF o,a`
		}
	}
	rows, err := tx.QueryContext(ctx, query, selectedExecutionID, recoveryAvailable(mode))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []externalEffectRecoveryCandidate
	for rows.Next() {
		var candidate externalEffectRecoveryCandidate
		if err := rows.Scan(&candidate.OperationID, &candidate.AttemptID, &candidate.OperationMode, &candidate.AttemptMode, &candidate.AuthorityEvidence, &candidate.LineageRunID, &candidate.AuthorityRunID, &candidate.ConcreteAgentRunID, &candidate.AgentRunID, &candidate.AuthorityKind, &candidate.EffectKind, &candidate.HasUsageTarget, &candidate.State); err != nil {
			return nil, err
		}
		if _, err := candidate.runID(); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

func (s *EffectPostgresOwner) requestRecoveredExternalEffectCandidates(ctx context.Context, tx *sql.Tx, mutation *mutationprotocol.Attempt, candidates []externalEffectRecoveryCandidate) error {
	seen := make(map[string]struct{})
	for _, candidate := range candidates {
		runID, err := candidate.runID()
		if err != nil {
			return err
		}
		if runID == "" {
			continue
		}
		terminal, err := externalEffectRunTerminal(ctx, tx, true, runID)
		if err != nil {
			return err
		}
		if terminal {
			continue
		}
		if _, ok := seen[runID]; ok {
			continue
		}
		seen[runID] = struct{}{}
	}
	return nil
}

func (s *EffectSQLiteOwner) requestRecoveredExternalEffectCandidates(ctx context.Context, tx *sql.Tx, mutation *mutationprotocol.Attempt, candidates []externalEffectRecoveryCandidate) error {
	seen := make(map[string]struct{})
	for _, candidate := range candidates {
		runID, err := candidate.runID()
		if err != nil {
			return err
		}
		if runID == "" {
			continue
		}
		terminal, err := externalEffectRunTerminal(ctx, tx, false, runID)
		if err != nil {
			return err
		}
		if terminal {
			continue
		}
		if _, ok := seen[runID]; ok {
			continue
		}
		seen[runID] = struct{}{}
	}
	return nil
}

func recordRecoveredExternalEffectStories(ctx context.Context, story *mutationprotocol.Attempt, tx *sql.Tx, candidates []externalEffectRecoveryCandidate, occurredAt time.Time, postgres bool) error {
	query := `SELECT state, failure FROM runtime_external_effect_attempts WHERE attempt_id = ?`
	if postgres {
		query = `SELECT state, failure FROM runtime_external_effect_attempts WHERE attempt_id = $1::uuid`
	}
	for _, candidate := range candidates {
		attemptID := candidate.AttemptID
		var state string
		var failureRaw []byte
		if err := tx.QueryRowContext(ctx, query, attemptID).Scan(&state, &failureRaw); err != nil {
			return err
		}
		if state != string(runtimeeffects.StateTerminalFailure) && state != string(runtimeeffects.StateOutcomeUncertain) {
			continue
		}
		failure, err := runtimefailures.UnmarshalEnvelope(failureRaw)
		if err != nil {
			return fmt.Errorf("decode recovered external effect failure: %w", err)
		}
		source, err := loadExternalEffectStorySource(ctx, tx, attemptID, postgres)
		if err != nil {
			return err
		}
		if err := recordExternalEffectStory(ctx, story, source, runtimeeffects.State(state), &failure, occurredAt); err != nil {
			return err
		}
	}
	return nil
}

func (e existingExternalAttempt) matchesAuthorityIdentity(authority runtimeeffects.Authority) bool {
	currentEvidence, err := json.Marshal(authority.Evidence())
	if err != nil {
		return false
	}
	storedParent, err := runtimeauthoractivity.DeploymentEffectParent(e.authorityKind, e.authorityID, e.authorityEvidence)
	if err != nil {
		return false
	}
	currentParent, err := runtimeauthoractivity.DeploymentEffectParent(string(authority.Kind), authority.ID, currentEvidence)
	if err != nil || (storedParent == nil) != (currentParent == nil) ||
		storedParent != nil && (e.bundleHash.Valid || *storedParent != *currentParent) {
		return false
	}
	mode := string(authority.ExecutionMode)
	if e.authorityKind != string(authority.Kind) || e.authorityID != authority.ID ||
		e.operationMode != mode || e.attemptMode != mode {
		return false
	}
	if authority.Kind != runtimeeffects.AuthorityNormalAgent {
		return e.agentRunID == "" && e.agentID == "" && e.agentNameOwner == "" && e.agentNameSource == "" &&
			e.agentRoutePresence == "" && e.flowScopeKey == "" &&
			e.flowInstanceID == "" && e.flowInstance == ""
	}
	fields, err := agentIdentityFields(authority.Normal.Identity)
	return err == nil &&
		e.agentRunID == fields.RunID &&
		e.agentID == fields.AgentID &&
		e.agentNameOwner == fields.NameOwner &&
		e.agentNameSource == fields.NameSource &&
		e.agentRoutePresence == fields.RoutePresence &&
		e.flowScopeKey == fields.FlowScopeKey &&
		e.flowInstanceID == fields.FlowInstanceID &&
		e.flowInstance == fields.FlowInstancePath
}

func (e existingExternalAttempt) matchesRetryAuthority(authority runtimeeffects.Authority) bool {
	if !e.matchesAuthorityIdentity(authority) || e.generation != authority.Generation() {
		return false
	}
	if authority.Kind == runtimeeffects.AuthorityNormalAgent {
		return e.agentID == authority.Normal.AgentID && e.epoch == authority.Normal.RuntimeEpoch
	}
	return e.agentID == "" && e.epoch == 0
}

func managedCapabilityPlanFingerprint(surface *managedcapabilities.Surface) (string, error) {
	if surface == nil {
		return "", nil
	}
	if surface.Authority.Kind == managedcapabilities.AuthorityProviderTurn &&
		surface.Authority.ExecutionKind == managedcapabilities.ExecutionNormalAgent {
		return surface.ContinuationFingerprint()
	}
	return surface.PlanFingerprint()
}

func persistManagedCapabilitySurfacePostgres(ctx context.Context, tx *sql.Tx, surface *managedcapabilities.Surface) (string, string, error) {
	planFingerprint, err := managedCapabilityPlanFingerprint(surface)
	if err != nil || surface == nil {
		return "", planFingerprint, err
	}
	raw, err := json.Marshal(surface)
	if err != nil {
		return "", "", fmt.Errorf("marshal managed capability surface: %w", err)
	}
	persisted, err := storemanagedcapability.InsertPostgres(ctx, tx, raw)
	if err != nil {
		return "", "", err
	}
	return persisted.ID, planFingerprint, nil
}

func persistManagedCapabilitySurfaceSQLite(ctx context.Context, tx *sql.Tx, surface *managedcapabilities.Surface) (string, string, error) {
	planFingerprint, err := managedCapabilityPlanFingerprint(surface)
	if err != nil || surface == nil {
		return "", planFingerprint, err
	}
	raw, err := json.Marshal(surface)
	if err != nil {
		return "", "", fmt.Errorf("marshal managed capability surface: %w", err)
	}
	persisted, err := storemanagedcapability.InsertSQLite(ctx, tx, raw)
	if err != nil {
		return "", "", err
	}
	return persisted.ID, planFingerprint, nil
}

func (e existingExternalAttempt) matchesRequest(req runtimeeffects.AuthorizeRequest) bool {
	return e.matchesOperationRequest(req) && existingOriginMatches(e, req.Origin)
}

func (e existingExternalAttempt) matchesOperationRequest(req runtimeeffects.AuthorizeRequest) bool {
	if req.Kind == runtimeeffects.KindProviderTurn {
		var stored runtimeeffects.CompletionRequest
		if json.Unmarshal([]byte(e.providerRequestJSON), &stored) != nil || stored != req.CompletionRequest {
			return false
		}
	}
	planFingerprint, err := managedCapabilityPlanFingerprint(req.CapabilitySurface)
	if err != nil {
		return false
	}
	frameBytes, err := encodeAuthorizeAgentFrame(req)
	if err != nil {
		return false
	}
	return e.kind == string(req.Kind) && e.class == string(req.Class) && e.adapter == req.Adapter &&
		e.transport == req.Transport && e.fingerprint == req.RequestFingerprint && e.capabilityPlan == planFingerprint &&
		bytes.Equal(e.agentFrame, frameBytes)
}

func encodeAuthorizeAgentFrame(req runtimeeffects.AuthorizeRequest) ([]byte, error) {
	if req.AgentFrame == nil {
		return nil, nil
	}
	return agentframe.EncodeDurable(*req.AgentFrame)
}

func existingOriginMatches(existing existingExternalAttempt, origin runtimeeffects.CompletionOrigin) bool {
	if existing.originKind != string(origin.Kind) {
		return false
	}
	switch origin.Kind {
	case runtimeeffects.CompletionOriginDelivery:
		return existing.originDeliveryID == origin.Delivery.DeliveryID() && existing.originClaimToken == origin.Delivery.PersistenceToken() && existing.originClaimVersion == origin.Delivery.Version()
	case runtimeeffects.CompletionOriginDirective:
		return existing.originDirectiveID == origin.Directive.OperationID && existing.originDirectiveOwner == origin.Directive.ExecutionOwnerID
	default:
		return existing.originKind == ""
	}
}

func loadExistingExternalAttemptPostgres(ctx context.Context, tx *sql.Tx, operationID string) (existingExternalAttempt, bool, error) {
	var existing existingExternalAttempt
	err := tx.QueryRowContext(ctx, `
		SELECT o.authority_kind, o.authority_id, o.execution_mode, a.execution_mode,
		       o.effect_kind, o.effect_class,
		       COALESCE(o.agent_run_id::text,''), COALESCE(o.agent_id,''), COALESCE(o.agent_name_owner,''), COALESCE(o.agent_name_source,''),
		       COALESCE(o.agent_route_presence,''), COALESCE(o.flow_scope_key,''),
		       COALESCE(o.flow_instance_id,''), COALESCE(o.flow_instance,''),
		       COALESCE(o.runtime_epoch,0), o.generation,
		       o.request_fingerprint, COALESCE(o.capability_plan_fingerprint,''), o.agent_frame_bytes, o.bundle_hash, o.state, a.attempt_id::text, a.adapter, a.transport, a.state,
		       a.attempt_ordinal, (a.launched_at IS NOT NULL), COALESCE(a.failure, '{}'::jsonb)::text, COALESCE(a.evidence, '{}'::jsonb)::text, COALESCE(a.capability_surface_id::text,''),
		       COALESCE(a.origin_kind,''),COALESCE(a.origin_delivery_id::text,''),COALESCE(a.origin_run_id::text,''),COALESCE(a.origin_route_identity,''),COALESCE(a.origin_claim_token::text,''),COALESCE(a.origin_claim_version,0),COALESCE(a.origin_subscriber_type,''),COALESCE(a.origin_subscriber_id,''),
		       COALESCE(a.origin_directive_operation_id::text,''),COALESCE(a.origin_directive_owner_id,''),COALESCE(o.authority_evidence->'provider_request','{}'::jsonb)::text,o.authority_evidence
		FROM runtime_external_effect_operations o
		JOIN runtime_external_effect_attempts a ON a.operation_id = o.operation_id
		WHERE o.operation_id = $1::uuid
		ORDER BY a.attempt_ordinal DESC
		LIMIT 1
	`, operationID).Scan(&existing.authorityKind, &existing.authorityID, &existing.operationMode, &existing.attemptMode, &existing.kind, &existing.class,
		&existing.agentRunID, &existing.agentID, &existing.agentNameOwner, &existing.agentNameSource, &existing.agentRoutePresence,
		&existing.flowScopeKey, &existing.flowInstanceID, &existing.flowInstance, &existing.epoch, &existing.generation,
		&existing.fingerprint, &existing.capabilityPlan, &existing.agentFrame, &existing.bundleHash, &existing.operationState, &existing.attemptID, &existing.adapter, &existing.transport, &existing.attemptState,
		&existing.attemptOrdinal, &existing.launched, &existing.failureJSON, &existing.evidenceJSON, &existing.capabilitySurfaceID,
		&existing.originKind, &existing.originDeliveryID, &existing.originRunID, &existing.originRouteIdentity, &existing.originClaimToken, &existing.originClaimVersion, &existing.originSubscriberType, &existing.originSubscriberID, &existing.originDirectiveID, &existing.originDirectiveOwner, &existing.providerRequestJSON, &existing.authorityEvidence)
	if err == sql.ErrNoRows {
		return existingExternalAttempt{}, false, nil
	}
	if err != nil {
		return existingExternalAttempt{}, false, fmt.Errorf("load external effect replay authority: %w", err)
	}
	return existing, true, nil
}

func loadExistingExternalAttemptSQLite(ctx context.Context, tx *sql.Tx, operationID string) (existingExternalAttempt, bool, error) {
	var existing existingExternalAttempt
	err := tx.QueryRowContext(ctx, `
		SELECT o.authority_kind, o.authority_id, o.execution_mode, a.execution_mode,
		       o.effect_kind, o.effect_class,
		       COALESCE(o.agent_run_id,''), COALESCE(o.agent_id,''), COALESCE(o.agent_name_owner,''), COALESCE(o.agent_name_source,''),
		       COALESCE(o.agent_route_presence,''), COALESCE(o.flow_scope_key,''),
		       COALESCE(o.flow_instance_id,''), COALESCE(o.flow_instance,''),
		       COALESCE(o.runtime_epoch,0), o.generation,
		       o.request_fingerprint, COALESCE(o.capability_plan_fingerprint,''), o.agent_frame_bytes, o.bundle_hash, o.state, a.attempt_id, a.adapter, a.transport, a.state,
		       a.attempt_ordinal, (a.launched_at IS NOT NULL), COALESCE(a.failure, '{}'), COALESCE(a.evidence, '{}'), COALESCE(a.capability_surface_id,''),
		       COALESCE(a.origin_kind,''),COALESCE(a.origin_delivery_id,''),COALESCE(a.origin_run_id,''),COALESCE(a.origin_route_identity,''),COALESCE(a.origin_claim_token,''),COALESCE(a.origin_claim_version,0),COALESCE(a.origin_subscriber_type,''),COALESCE(a.origin_subscriber_id,''),
		       COALESCE(a.origin_directive_operation_id,''),COALESCE(a.origin_directive_owner_id,''),COALESCE(json_extract(o.authority_evidence,'$.provider_request'),'{}'),o.authority_evidence
		FROM runtime_external_effect_operations o
		JOIN runtime_external_effect_attempts a ON a.operation_id = o.operation_id
		WHERE o.operation_id = ?
		ORDER BY a.attempt_ordinal DESC
		LIMIT 1
	`, operationID).Scan(&existing.authorityKind, &existing.authorityID, &existing.operationMode, &existing.attemptMode, &existing.kind, &existing.class,
		&existing.agentRunID, &existing.agentID, &existing.agentNameOwner, &existing.agentNameSource, &existing.agentRoutePresence,
		&existing.flowScopeKey, &existing.flowInstanceID, &existing.flowInstance, &existing.epoch, &existing.generation,
		&existing.fingerprint, &existing.capabilityPlan, &existing.agentFrame, &existing.bundleHash, &existing.operationState, &existing.attemptID, &existing.adapter, &existing.transport, &existing.attemptState,
		&existing.attemptOrdinal, &existing.launched, &existing.failureJSON, &existing.evidenceJSON, &existing.capabilitySurfaceID,
		&existing.originKind, &existing.originDeliveryID, &existing.originRunID, &existing.originRouteIdentity, &existing.originClaimToken, &existing.originClaimVersion, &existing.originSubscriberType, &existing.originSubscriberID, &existing.originDirectiveID, &existing.originDirectiveOwner, &existing.providerRequestJSON, &existing.authorityEvidence)
	if err == sql.ErrNoRows {
		return existingExternalAttempt{}, false, nil
	}
	if err != nil {
		return existingExternalAttempt{}, false, fmt.Errorf("load sqlite external effect replay authority: %w", err)
	}
	return existing, true, nil
}

func authorizePrelaunchRetryPostgres(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) (runtimeeffects.Attempt, bool, error) {
	if !prelaunchRetryEligible(authority, req, existing) {
		return runtimeeffects.Attempt{}, false, nil
	}
	return insertExternalRetryAttemptPostgres(ctx, tx, authority, req, existing.attemptOrdinal+1)
}

func authorizePrelaunchRetrySQLite(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) (runtimeeffects.Attempt, bool, error) {
	if !prelaunchRetryEligible(authority, req, existing) {
		return runtimeeffects.Attempt{}, false, nil
	}
	attempt, err := insertExternalRetryAttemptSQLiteTx(ctx, tx, authority, req, existing.attemptOrdinal+1)
	return attempt, true, err
}

func prelaunchRetryEligible(authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) bool {
	if (req.Adapter != "claude_cli" && req.Adapter != "provider_registration" && req.Adapter != "channel_confirmation" && req.Adapter != "channel_confirmation_whatsapp" && req.Adapter != "channel_delivery" && req.Adapter != "channel_delivery_whatsapp" && req.Adapter != "channel_native_setting") || existing.operationState != string(runtimeeffects.StateTerminalFailure) ||
		existing.attemptState != string(runtimeeffects.StateTerminalFailure) {
		return false
	}
	if !existing.matchesRetryAuthority(authority) || !existing.matchesOperationRequest(req) {
		return false
	}
	failure, err := runtimefailures.UnmarshalEnvelope([]byte(existing.failureJSON))
	if err != nil {
		return false
	}
	launchRejected, _ := failure.Detail.Attributes["launch_rejected"].(bool)
	if req.Adapter == "provider_registration" {
		return launchRejected && failure.Retryable
	}
	if (req.Adapter == "channel_confirmation" || req.Adapter == "channel_confirmation_whatsapp" || req.Adapter == "channel_delivery" || req.Adapter == "channel_delivery_whatsapp" || req.Adapter == "channel_native_setting") && !existing.launched {
		return failure.Retryable || failure.Detail.Code == "effect_recovery_prelaunch_abandoned"
	}
	if !existing.launched {
		return failure.Retryable || failure.Detail.Code == "effect_recovery_prelaunch_abandoned"
	}
	return launchRejected && failure.Retryable
}

func resumeProviderRegistrationAuthorization(authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) (runtimeeffects.Attempt, bool) {
	if (req.Adapter != "provider_registration" && req.Adapter != "channel_confirmation" && req.Adapter != "channel_confirmation_whatsapp" && req.Adapter != "channel_delivery" && req.Adapter != "channel_delivery_whatsapp" && req.Adapter != "channel_native_setting") || existing.operationState != string(runtimeeffects.StateAuthorized) ||
		existing.attemptState != string(runtimeeffects.StateAuthorized) || existing.launched ||
		!existing.matchesRetryAuthority(authority) || !existing.matchesRequest(req) {
		return runtimeeffects.Attempt{}, false
	}
	return externalAuthorizedAttempt(authority, req, existing.attemptID, existing.attemptOrdinal), true
}

func insertExternalRetryAttemptPostgres(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, ordinal int) (runtimeeffects.Attempt, bool, error) {
	attemptID, err := runtimeeffects.AttemptID(req.OperationID, ordinal)
	if err != nil {
		return runtimeeffects.Attempt{}, false, err
	}
	capabilitySurfaceID, _, err := persistManagedCapabilitySurfacePostgres(ctx, tx, req.CapabilitySurface)
	if err != nil {
		return runtimeeffects.Attempt{}, false, err
	}
	args := []any{attemptID, req.OperationID, ordinal, req.Adapter, req.Transport, authority.RuntimeEpoch(), authority.ExecutionMode, authority.Generation(), authority.ExecutionOwner, authority.LeaseExpiresAt.UTC(), authority.FenceGeneration, string(authority.Target.Kind), authority.Target.ID, authority.Target.Ordinal, capabilitySurfaceID}
	args = append(args, completionOriginValues(req.Origin)...)
	authorityEvidence, err := runtimeeffects.EncodeAttemptAuthorityEvidence(authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, false, err
	}
	args = append(args, req.Now.UTC(), req.SessionGrantID, req.SessionLockOwner, string(authorityEvidence))
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_attempts (
			attempt_id, operation_id, attempt_ordinal, adapter, transport, runtime_epoch,
			execution_mode, generation, execution_owner, lease_expires_at, fence_generation,
			usage_target_kind, usage_target_id, target_ordinal, capability_surface_id,
				origin_kind, origin_delivery_id, origin_run_id, origin_route_identity, origin_claim_token,
				origin_claim_version, origin_subscriber_type, origin_subscriber_id, origin_directive_operation_id, origin_directive_owner_id,
			state, authorized_at, updated_at, session_grant_id, session_lock_owner, authority_evidence
		) VALUES ($1::uuid, $2::uuid, $3, $4, $5, NULLIF($6,0), $7, $8, $9, $10, $11, NULLIF($12,''), NULLIF($13,'')::uuid, NULLIF($14,0), NULLIF($15,'')::uuid,
			          NULLIF($16,''), NULLIF($17,'')::uuid, NULLIF($18,'')::uuid, NULLIF($19,''), NULLIF($20,'')::uuid,
			          NULLIF($21,0), NULLIF($22,''), NULLIF($23,''), NULLIF($24,'')::uuid, NULLIF($25,''), 'authorized', $26, $26, NULLIF($27,''), NULLIF($28,''), $29::jsonb)
	`, args...); err != nil {
		return runtimeeffects.Attempt{}, false, fmt.Errorf("insert external retry attempt: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state='authorized', completed_at=NULL, updated_at=$2 WHERE operation_id=$1::uuid`, req.OperationID, req.Now.UTC()); err != nil {
		return runtimeeffects.Attempt{}, false, err
	}
	return externalAuthorizedAttempt(authority, req, attemptID, ordinal), true, nil
}

func insertExternalRetryAttemptSQLiteTx(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, ordinal int) (runtimeeffects.Attempt, error) {
	attemptID, err := runtimeeffects.AttemptID(req.OperationID, ordinal)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	capabilitySurfaceID, _, err := persistManagedCapabilitySurfaceSQLite(ctx, tx, req.CapabilitySurface)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	args := []any{attemptID, req.OperationID, ordinal, req.Adapter, req.Transport, authority.RuntimeEpoch(), authority.ExecutionMode, authority.Generation(), authority.ExecutionOwner, authority.LeaseExpiresAt.UTC(), authority.FenceGeneration, string(authority.Target.Kind), authority.Target.ID, authority.Target.Ordinal, capabilitySurfaceID}
	args = append(args, completionOriginValues(req.Origin)...)
	authorityEvidence, err := runtimeeffects.EncodeAttemptAuthorityEvidence(authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	args = append(args, req.Now.UTC(), req.Now.UTC(), req.SessionGrantID, req.SessionLockOwner, string(authorityEvidence))
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_attempts (
			attempt_id, operation_id, attempt_ordinal, adapter, transport, runtime_epoch,
			execution_mode, generation, execution_owner, lease_expires_at, fence_generation,
			usage_target_kind, usage_target_id, target_ordinal, capability_surface_id,
				origin_kind, origin_delivery_id, origin_run_id, origin_route_identity, origin_claim_token,
				origin_claim_version, origin_subscriber_type, origin_subscriber_id, origin_directive_operation_id, origin_directive_owner_id,
			state, authorized_at, updated_at, session_grant_id, session_lock_owner, authority_evidence
		) VALUES (?, ?, ?, ?, ?, NULLIF(?,0), ?, ?, ?, ?, ?, NULLIF(?,''), NULLIF(?,''), NULLIF(?,0), NULLIF(?,''),
			          NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,0), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), 'authorized', ?, ?, NULLIF(?,''), NULLIF(?,''), ?)
	`, args...); err != nil {
		return runtimeeffects.Attempt{}, fmt.Errorf("insert sqlite external retry attempt: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state='authorized', completed_at=NULL, updated_at=? WHERE operation_id=?`, req.Now.UTC(), req.OperationID); err != nil {
		return runtimeeffects.Attempt{}, err
	}
	return externalAuthorizedAttempt(authority, req, attemptID, ordinal), nil
}

func externalEffectReplayRefusal(authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, existing existingExternalAttempt) error {
	detail := map[string]any{
		"operation_id": req.OperationID, "attempt_id": existing.attemptID,
		"operation_state": existing.operationState, "attempt_state": existing.attemptState,
	}
	if existing.generation != authority.Generation() {
		detail["existing_generation"] = existing.generation
		detail["authority_generation"] = authority.Generation()
	}
	if !existing.matchesAuthorityIdentity(authority) || !existing.matchesRequest(req) {
		detail["expected_fingerprint"] = existing.fingerprint
		detail["request_fingerprint"] = req.RequestFingerprint
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "external_effect_replay_fingerprint_conflict", "external-effects", "authorize_attempt", detail)
	}
	switch runtimeeffects.State(existing.attemptState) {
	case runtimeeffects.StateLaunched, runtimeeffects.StateResponseObserved, runtimeeffects.StateOutcomeUncertain:
		return runtimefailures.New(runtimefailures.ClassOutcomeUncertain, "external_effect_replay_outcome_uncertain", "external-effects", "authorize_attempt", detail)
	default:
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "external_effect_replay_refused", "external-effects", "authorize_attempt", detail)
	}
}

func supersededExternalAttempt(token runtimeeffects.LifecycleToken, currentEpoch, currentGeneration int64, phase string) error {
	return runtimefailures.New(runtimefailures.ClassSupersededGeneration, "superseded_generation", "external-effects", "authorize_attempt", map[string]any{
		"agent_id": token.AgentID, "runtime_epoch": token.RuntimeEpoch, "generation": token.Generation,
		"current_runtime_epoch": currentEpoch, "current_generation": currentGeneration, "current_phase": strings.TrimSpace(phase),
	})
}

func externalEffectAgentIdentityValues(authority runtimeeffects.Authority) ([8]any, error) {
	var values [8]any
	if authority.Kind != runtimeeffects.AuthorityNormalAgent {
		return values, nil
	}
	fields, err := agentIdentityFields(authority.Normal.Identity)
	if err != nil {
		return values, err
	}
	if fields.AgentID != strings.TrimSpace(authority.Normal.AgentID) {
		return values, fmt.Errorf("external effect agent identity conflicts with lifecycle token agent_id")
	}
	return [8]any{
		fields.AgentID,
		fields.NameOwner,
		fields.NameSource,
		fields.RoutePresence,
		fields.FlowScopeKey,
		fields.FlowInstanceID,
		fields.FlowInstancePath,
		fields.RunID,
	}, nil
}

func insertExternalAttemptPostgres(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	bundleHash, err := externalEffectOperationBundle(ctx, authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	agentIdentity, err := externalEffectAgentIdentityValues(authority)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	lineage, _ := json.Marshal(req.Lineage)
	authorityEvidence, _ := json.Marshal(authority.Evidence())
	attemptEvidence, err := runtimeeffects.EncodeAttemptAuthorityEvidence(authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	capabilitySurfaceID, capabilityPlan, err := persistManagedCapabilitySurfacePostgres(ctx, tx, req.CapabilitySurface)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	agentFrame, err := encodeAuthorizeAgentFrame(req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	attemptArgs := []any{req.AttemptID, req.OperationID, req.Adapter, req.Transport, authority.RuntimeEpoch(), authority.ExecutionMode, authority.Generation(),
		authority.ExecutionOwner, authority.LeaseExpiresAt.UTC(), authority.FenceGeneration,
		string(authority.Target.Kind), authority.Target.ID, authority.Target.Ordinal, capabilitySurfaceID}
	attemptArgs = append(attemptArgs, completionOriginValues(req.Origin)...)
	attemptArgs = append(attemptArgs, req.Now.UTC(), req.SessionGrantID, req.SessionLockOwner, string(attemptEvidence))
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_operations (
			operation_id, effect_kind, effect_class, execution_mode, bundle_hash, authority_kind, authority_id,
			agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, flow_instance,
			runtime_epoch, generation, selected_execution_id, fork_turn_id, startup_authority_id,
			capability_plan_fingerprint, agent_frame_bytes, authority_evidence, lineage, request_fingerprint, state, created_at, updated_at, agent_run_id
		) VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NULLIF($15,0), $16,
		          NULLIF($17,'')::uuid, NULLIF($18,'')::uuid, NULLIF($19,'')::uuid, NULLIF($20,''), $21, $22::jsonb, $23::jsonb, $24, 'authorized', $25, $25, NULLIF($26,'')::uuid)
	`, req.OperationID, string(req.Kind), string(req.Class), authority.ExecutionMode, bundleHash, string(authority.Kind), authority.ID,
		agentIdentity[0], agentIdentity[1], agentIdentity[2], agentIdentity[3], agentIdentity[4], agentIdentity[5], agentIdentity[6],
		authority.RuntimeEpoch(), authority.Generation(), authority.SelectedFork.ExecutionID, authority.ForkChat.ForkTurnID,
		externalEffectStartupAuthorityID(authority), capabilityPlan, agentFrame, string(authorityEvidence), string(lineage), req.RequestFingerprint, req.Now.UTC(), agentIdentity[7]); err != nil {
		return runtimeeffects.Attempt{}, fmt.Errorf("insert external effect operation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_attempts (
			attempt_id, operation_id, attempt_ordinal, adapter, transport, runtime_epoch,
			execution_mode, generation, execution_owner, lease_expires_at, fence_generation,
			usage_target_kind, usage_target_id, target_ordinal, capability_surface_id,
				origin_kind, origin_delivery_id, origin_run_id, origin_route_identity, origin_claim_token,
				origin_claim_version, origin_subscriber_type, origin_subscriber_id, origin_directive_operation_id, origin_directive_owner_id,
			state, authorized_at, updated_at, session_grant_id, session_lock_owner, authority_evidence
		) VALUES ($1::uuid, $2::uuid, 1, $3, $4, NULLIF($5,0), $6, $7, $8, $9, $10,
		          NULLIF($11,''), NULLIF($12,'')::uuid, NULLIF($13,0), NULLIF($14,'')::uuid,
			          NULLIF($15,''), NULLIF($16,'')::uuid, NULLIF($17,'')::uuid, NULLIF($18,''), NULLIF($19,'')::uuid,
			          NULLIF($20,0), NULLIF($21,''), NULLIF($22,''), NULLIF($23,'')::uuid, NULLIF($24,''), 'authorized', $25, $25, NULLIF($26,''), NULLIF($27,''), $28::jsonb)
	`, attemptArgs...); err != nil {
		return runtimeeffects.Attempt{}, fmt.Errorf("insert external effect attempt: %w", err)
	}
	return externalAuthorizedAttempt(authority, req, req.AttemptID, 1), nil
}

func insertExternalAttemptSQLiteTx(ctx context.Context, tx *sql.Tx, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	bundleHash, err := externalEffectOperationBundle(ctx, authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	agentIdentity, err := externalEffectAgentIdentityValues(authority)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	lineage, _ := json.Marshal(req.Lineage)
	authorityEvidence, _ := json.Marshal(authority.Evidence())
	attemptEvidence, err := runtimeeffects.EncodeAttemptAuthorityEvidence(authority, req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	capabilitySurfaceID, capabilityPlan, err := persistManagedCapabilitySurfaceSQLite(ctx, tx, req.CapabilitySurface)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	agentFrame, err := encodeAuthorizeAgentFrame(req)
	if err != nil {
		return runtimeeffects.Attempt{}, err
	}
	attemptArgs := []any{req.AttemptID, req.OperationID, req.Adapter, req.Transport, authority.RuntimeEpoch(), authority.ExecutionMode, authority.Generation(),
		authority.ExecutionOwner, authority.LeaseExpiresAt.UTC(), authority.FenceGeneration,
		string(authority.Target.Kind), authority.Target.ID, authority.Target.Ordinal, capabilitySurfaceID}
	attemptArgs = append(attemptArgs, completionOriginValues(req.Origin)...)
	attemptArgs = append(attemptArgs, req.Now.UTC(), req.Now.UTC(), req.SessionGrantID, req.SessionLockOwner, string(attemptEvidence))
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_operations (
			operation_id, effect_kind, effect_class, execution_mode, bundle_hash, authority_kind, authority_id,
			agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, flow_instance,
			runtime_epoch, generation, selected_execution_id, fork_turn_id, startup_authority_id,
			capability_plan_fingerprint, agent_frame_bytes, authority_evidence, lineage, request_fingerprint, state, created_at, updated_at, agent_run_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?,0), ?, NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), ?, ?, ?, ?, 'authorized', ?, ?, NULLIF(?,''))
	`, req.OperationID, string(req.Kind), string(req.Class), authority.ExecutionMode, bundleHash, string(authority.Kind), authority.ID,
		agentIdentity[0], agentIdentity[1], agentIdentity[2], agentIdentity[3], agentIdentity[4], agentIdentity[5], agentIdentity[6],
		authority.RuntimeEpoch(), authority.Generation(), authority.SelectedFork.ExecutionID, authority.ForkChat.ForkTurnID,
		externalEffectStartupAuthorityID(authority), capabilityPlan, agentFrame, string(authorityEvidence), string(lineage), req.RequestFingerprint, req.Now.UTC(), req.Now.UTC(), agentIdentity[7]); err != nil {
		return runtimeeffects.Attempt{}, fmt.Errorf("insert sqlite external effect operation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO runtime_external_effect_attempts (
			attempt_id, operation_id, attempt_ordinal, adapter, transport, runtime_epoch,
			execution_mode, generation, execution_owner, lease_expires_at, fence_generation,
			usage_target_kind, usage_target_id, target_ordinal, capability_surface_id,
				origin_kind, origin_delivery_id, origin_run_id, origin_route_identity, origin_claim_token,
				origin_claim_version, origin_subscriber_type, origin_subscriber_id, origin_directive_operation_id, origin_directive_owner_id,
			state, authorized_at, updated_at, session_grant_id, session_lock_owner, authority_evidence
		) VALUES (?, ?, 1, ?, ?, NULLIF(?,0), ?, ?, ?, ?, ?, NULLIF(?,''), NULLIF(?,''), NULLIF(?,0), NULLIF(?,''),
			          NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,0), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), NULLIF(?,''), 'authorized', ?, ?, NULLIF(?,''), NULLIF(?,''), ?)
	`, attemptArgs...); err != nil {
		return runtimeeffects.Attempt{}, fmt.Errorf("insert sqlite external effect attempt: %w", err)
	}
	return externalAuthorizedAttempt(authority, req, req.AttemptID, 1), nil
}

func externalEffectOperationBundle(ctx context.Context, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (any, error) {
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	evidence, err := json.Marshal(authority.Evidence())
	if err != nil {
		return nil, err
	}
	parent, err := runtimeauthoractivity.DeploymentEffectParent(string(authority.Kind), authority.ID, evidence)
	if err != nil {
		return nil, err
	}
	if parent != nil {
		if authority.Kind != runtimeeffects.AuthorityServeRegistration && req.OperationID != authority.ID ||
			string(req.Kind) != string(authority.Kind) || req.Class != runtimeeffects.EffectWriteOrUnknown {
			return nil, fmt.Errorf("deployment effect requires its exact operation and request kind")
		}
		if authority.Kind == runtimeeffects.AuthorityChannelConfirmation {
			confirmation := authority.ChannelConfirmation
			native := confirmation.RegisteredRequest == "" && req.Adapter == "channel_confirmation_whatsapp" && req.Transport == "in_process" &&
				req.RequestFingerprint == runtimeeffects.Fingerprint([]byte(confirmation.Destination+"\n"+runtimeeffects.RegisteredOperatorAcknowledgementText))
			telegram := confirmation.RegisteredRequest != "" && req.Adapter == "channel_confirmation" && req.Transport == "http" &&
				req.RequestFingerprint == runtimeeffects.Fingerprint([]byte(confirmation.RegisteredRequest))
			if req.OperationID != authority.ID || req.Kind != runtimeeffects.KindChannelConfirmation || req.Class != runtimeeffects.EffectWriteOrUnknown || !native && !telegram {
				return nil, fmt.Errorf("deployment acknowledgement requires its exact native adapter and fixed message")
			}
		}
		if !authority.Valid() || !ok || scope.Kind != runtimeauthoractivity.ScopeRuntime || scope.RuntimeInstanceID == "" || scope.BundleHash != "" {
			return nil, fmt.Errorf("deployment effect requires valid authority and exact runtime scope")
		}
		return nil, nil
	}
	return requiredExternalEffectBundleHash(ctx, authority)
}

func requiredExternalEffectBundleHash(ctx context.Context, authority runtimeeffects.Authority) (string, error) {
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle || strings.TrimSpace(scope.BundleHash) == "" {
		return "", fmt.Errorf("external effect operation requires exact author activity bundle scope")
	}
	bundleHash := strings.TrimSpace(scope.BundleHash)
	if preparation := authority.StartupProbe.Preparation; preparation != nil && bundleHash != preparation.BundleHash {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with selected preparation")
	}
	if authority.Kind == runtimeeffects.AuthorityConversationForkChat && bundleHash != strings.TrimSpace(authority.ForkChat.BundleHash) {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with forkchat source bundle")
	}
	if authority.Kind == runtimeeffects.AuthorityChannelConfirmation && bundleHash != strings.TrimSpace(authority.ChannelConfirmation.BundleHash) {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with channel confirmation bundle")
	}
	if authority.Kind == runtimeeffects.AuthorityChannelDelivery && bundleHash != strings.TrimSpace(authority.ChannelDelivery.BundleHash) {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with channel delivery bundle")
	}
	if authority.Kind == runtimeeffects.AuthorityChannelActionAck && bundleHash != strings.TrimSpace(authority.ChannelActionAck.BundleHash) {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with channel action acknowledgment bundle")
	}
	if authority.Kind == runtimeeffects.AuthorityChannelNativeSetting && bundleHash != strings.TrimSpace(authority.ChannelNativeSetting.BundleHash) {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with channel native setting bundle")
	}
	if authority.Kind == runtimeeffects.AuthorityChannelLogout && bundleHash != authority.ChannelLogout.BundleHash {
		return "", fmt.Errorf("external effect operation bundle scope conflicts with channel logout bundle")
	}
	return bundleHash, nil
}

func externalEffectStartupAuthorityID(authority runtimeeffects.Authority) string {
	if preparation := authority.StartupProbe.Preparation; preparation != nil {
		return preparation.ProcessAuthorityID
	}
	if authority.Kind == runtimeeffects.AuthorityServeRegistration {
		return authority.ServeRegistration.StartupAuthorityID
	}
	return authority.StartupProbe.StartupAuthorityID
}

func externalAuthorizedAttempt(authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest, attemptID string, ordinal int) runtimeeffects.Attempt {
	return runtimeeffects.Attempt{
		InstanceOwnership: req.InstanceOwnership.Clone(),
		TurnTimeout:       timeridentity.CloneTurnTimeout(req.TurnTimeout),
		OperationID:       req.OperationID, AttemptID: attemptID, Token: authority.Normal, Authority: authority,
		Kind: req.Kind, Class: req.Class, Adapter: req.Adapter, Transport: req.Transport,
		Ordinal: ordinal, AuthorizedAt: req.Now.UTC(), Origin: req.Origin,
		SessionGrantID: req.SessionGrantID, SessionLockOwner: req.SessionLockOwner,
	}
}

func completionOriginValues(origin runtimeeffects.CompletionOrigin) []any {
	if origin.Validate() != nil {
		return []any{"", "", "", "", "", int64(0), "", "", "", ""}
	}
	if origin.Kind == runtimeeffects.CompletionOriginDelivery {
		claim := origin.Delivery
		return []any{string(origin.Kind), claim.DeliveryID(), claim.RunID(), claim.RouteIdentity(), claim.PersistenceToken(), claim.Version(), string(claim.SubscriberClass()), claim.SubscriberID(), "", ""}
	}
	return []any{string(origin.Kind), "", "", "", "", int64(0), "", "", origin.Directive.OperationID, origin.Directive.ExecutionOwnerID}
}

func persistExternalAttemptLaunchPostgresTx(txctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, now time.Time) error {
	res, err := tx.ExecContext(txctx, `UPDATE runtime_external_effect_attempts SET state = 'launched', launched_at = $2, updated_at = $2 WHERE attempt_id = $1::uuid AND operation_id = $3::uuid AND execution_owner=$4 AND fence_generation=$5 AND state = 'authorized'`, attempt.AttemptID, now.UTC(), attempt.OperationID, attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
	if err := requireExternalAttemptTransition(res, err); err == nil {
		operationRes, err := tx.ExecContext(txctx, `UPDATE runtime_external_effect_operations SET state = 'launched', updated_at = $2 WHERE operation_id = $1::uuid AND state = 'authorized'`, attempt.OperationID, now.UTC())
		if err := requireExternalAttemptTransition(operationRes, err); err != nil {
			return err
		}
	} else {
		var state string
		var operationState string
		if queryErr := tx.QueryRowContext(txctx, `SELECT a.state, o.state FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id = a.operation_id WHERE a.attempt_id = $1::uuid AND a.operation_id = $2::uuid`, attempt.AttemptID, attempt.OperationID).Scan(&state, &operationState); queryErr != nil || state != string(runtimeeffects.StateLaunched) || operationState != string(runtimeeffects.StateLaunched) {
			return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "external-effects", "launch_attempt", map[string]any{"attempt_id": attempt.AttemptID})
		}
	}
	return nil
}

func launchExternalBusinessTurnTx(ctx context.Context, tx *sql.Tx, mutation *mutationprotocol.Attempt, postgres bool, attempt runtimeeffects.Attempt) (runtimeeffects.ExternalAttemptLaunch, error) {
	var launch runtimeeffects.ExternalAttemptLaunch
	launchedAt, err := loadExternalEffectLaunchTime(ctx, tx, attempt.AttemptID, attempt.OperationID, postgres)
	if err != nil {
		return launch, err
	}
	launch.Turn, err = launchBusinessTurnTx(ctx, tx, postgres, attempt, launchedAt)
	if err != nil {
		return launch, err
	}
	return launch, recordExternalEffectStory(ctx, mutation, externalEffectStorySourceFromAttempt(attempt), runtimeeffects.StateLaunched, nil, launchedAt)
}

func (s *EffectPostgresOwner) MarkExternalAttemptLaunched(ctx context.Context, attempt runtimeeffects.Attempt, now time.Time) (runtimeeffects.ExternalAttemptLaunch, error) {
	if processEffectAuthority(attempt.Authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectLaunch, s) {
		var launch runtimeeffects.ExternalAttemptLaunch
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectLaunchOperation(s, attempt, now, &launch))
		return launch, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.ExternalAttemptLaunch{}, err
	}
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.ExternalAttemptLaunch, error) {
		var launch runtimeeffects.ExternalAttemptLaunch
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, attempt, err = prepareCurrentTurnAttemptOwnershipTx(txctx, tx, true, s.directives, attempt)
			if err != nil {
				return err
			}
			if err := requireExternalEffectAuthorityPostgres(channelDeliveryLaunchCheckContext(txctx), s.channelChecks, tx, attempt.Authority, false); err != nil {
				return err
			}
			if err := s.validateProviderOrigin(txctx, tx, attempt.Authority, runtimeeffects.AuthorizeRequest{Kind: attempt.Kind, Origin: attempt.Origin}); err != nil {
				return err
			}
			if err := requireExactLaunchAttempt(txctx, tx, true, attempt); err != nil {
				return err
			}
			if err := requireLaunchSessionGrant(txctx, tx, true, attempt, now); err != nil {
				return err
			}
			if err := persistExternalAttemptLaunchPostgresTx(txctx, tx, attempt, now); err != nil {
				return err
			}
			launch, err = launchExternalBusinessTurnTx(txctx, tx, mutation, true, attempt)
			return err
		})
		return launch, err
	})
	launch, committed := result.Value()
	if !committed {
		return runtimeeffects.ExternalAttemptLaunch{}, result.Err()
	}
	launch.Committed = true
	return launch, effectMutationError(true, result.Err(), runtimeeffects.MutationLaunch, attempt)
}

func persistExternalAttemptLaunchSQLiteTx(txctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, now time.Time) error {
	res, err := tx.ExecContext(txctx, `UPDATE runtime_external_effect_attempts SET state = 'launched', launched_at = ?, updated_at = ? WHERE attempt_id = ? AND operation_id = ? AND execution_owner=? AND fence_generation=? AND state = 'authorized'`, now.UTC(), now.UTC(), attempt.AttemptID, attempt.OperationID, attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
	if err := requireExternalAttemptTransition(res, err); err == nil {
		operationRes, err := tx.ExecContext(txctx, `UPDATE runtime_external_effect_operations SET state = 'launched', updated_at = ? WHERE operation_id = ? AND state = 'authorized'`, now.UTC(), attempt.OperationID)
		if err := requireExternalAttemptTransition(operationRes, err); err != nil {
			return err
		}
	} else {
		var state string
		var operationState string
		if queryErr := tx.QueryRowContext(txctx, `SELECT a.state, o.state FROM runtime_external_effect_attempts a JOIN runtime_external_effect_operations o ON o.operation_id = a.operation_id WHERE a.attempt_id = ? AND a.operation_id = ?`, attempt.AttemptID, attempt.OperationID).Scan(&state, &operationState); queryErr != nil || state != string(runtimeeffects.StateLaunched) || operationState != string(runtimeeffects.StateLaunched) {
			return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "external-effects", "launch_attempt", map[string]any{"attempt_id": attempt.AttemptID})
		}
	}
	return nil
}

func (s *EffectSQLiteOwner) MarkExternalAttemptLaunched(ctx context.Context, attempt runtimeeffects.Attempt, now time.Time) (runtimeeffects.ExternalAttemptLaunch, error) {
	if processEffectAuthority(attempt.Authority) && !runtimeownership.PreparedOperationEntered(ctx, runtimeownership.PreparedEffectLaunch, s) {
		var launch runtimeeffects.ExternalAttemptLaunch
		err := runPreparedEffectOperation(ctx, s.processOperations, runtimeownership.PreparedEffectLaunchOperation(s, attempt, now, &launch))
		return launch, err
	}
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.ExternalAttemptLaunch{}, err
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite mark external attempt launched", mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (runtimeeffects.ExternalAttemptLaunch, error) {
		var launch runtimeeffects.ExternalAttemptLaunch
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, attempt, err = prepareCurrentTurnAttemptOwnershipTx(txctx, tx, false, s.directives, attempt)
			if err != nil {
				return err
			}
			if err := requireExternalEffectAuthoritySQLite(channelDeliveryLaunchCheckContext(txctx), s.channelChecks, tx, attempt.Authority, false); err != nil {
				return err
			}
			if err := s.validateProviderOrigin(txctx, tx, attempt.Authority, runtimeeffects.AuthorizeRequest{Kind: attempt.Kind, Origin: attempt.Origin}); err != nil {
				return err
			}
			if err := requireExactLaunchAttempt(txctx, tx, false, attempt); err != nil {
				return err
			}
			if err := requireLaunchSessionGrant(txctx, tx, false, attempt, now); err != nil {
				return err
			}
			if err := persistExternalAttemptLaunchSQLiteTx(txctx, tx, attempt, now); err != nil {
				return err
			}
			launch, err = launchExternalBusinessTurnTx(txctx, tx, mutation, false, attempt)
			return err
		})
		return launch, err
	})
	launch, committed := result.Value()
	if !committed {
		return runtimeeffects.ExternalAttemptLaunch{}, result.Err()
	}
	launch.Committed = true
	return launch, effectMutationError(true, result.Err(), runtimeeffects.MutationLaunch, attempt)
}

func loadExternalEffectLaunchTime(ctx context.Context, tx *sql.Tx, attemptID, operationID string, postgres bool) (time.Time, error) {
	query := `SELECT launched_at FROM runtime_external_effect_attempts WHERE attempt_id = ? AND operation_id = ?`
	if postgres {
		query = `SELECT launched_at FROM runtime_external_effect_attempts WHERE attempt_id = $1::uuid AND operation_id = $2::uuid`
	}
	var launchedAtRaw any
	if err := tx.QueryRowContext(ctx, query, strings.TrimSpace(attemptID), strings.TrimSpace(operationID)).Scan(&launchedAtRaw); err != nil {
		return time.Time{}, fmt.Errorf("load launched external effect author activity source: %w", err)
	}
	launchedAt, ok, err := sqliteTimeValue(launchedAtRaw)
	if err != nil || !ok {
		return time.Time{}, fmt.Errorf("load launched external effect time: %w", firstNonNilError(err, fmt.Errorf("launched_at is required")))
	}
	return launchedAt.UTC(), nil
}

func (s *EffectPostgresOwner) HeartbeatCompletionAttempt(ctx context.Context, attempt runtimeeffects.Attempt, now time.Time, lease time.Duration) error {
	if lease <= 0 {
		return runtimefailures.New(runtimefailures.ClassSchemaInvalid, "completion_heartbeat_lease_invalid", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID})
	}
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (struct{}, error) {
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			permit, err := resolveCompletionSettlementPermitPostgres(txctx, s.channelChecks, tx, attempt)
			if err != nil {
				return err
			}
			var origin runtimeeffects.CompletionOrigin
			if attempt.Authority.HasBusinessTurnOrigin() {
				origin, err = loadProviderAttemptOriginPostgres(txctx, tx, attempt)
				if err != nil {
					return err
				}
				if permit.Kind == completionSettlementDrained && !origin.Same(permit.Drain.Origin) {
					return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "provider_attempt_drain_origin_mismatch", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID})
				}
			}
			expires := now.UTC().Add(lease)
			res, err := tx.ExecContext(txctx, `
			UPDATE runtime_external_effect_attempts
			SET lease_expires_at=GREATEST(lease_expires_at,$3), updated_at=$4
			WHERE attempt_id=$1::uuid AND operation_id=$2::uuid
			  AND execution_owner=$5 AND fence_generation=$6
			  AND state IN ('authorized','launched','response_observed')
		`, attempt.AttemptID, attempt.OperationID, expires, now.UTC(), attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
			if err := requireExternalAttemptTransition(res, err); err != nil {
				return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "completion_heartbeat_conflict", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID}, err)
			}
			if attempt.Authority.HasBusinessTurnOrigin() {
				if err := s.renewProviderOriginTx(txctx, mutation, origin, now, lease); err != nil {
					return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "completion_origin_heartbeat_conflict", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID}, err)
				}
			}
			if permit.Kind == completionSettlementDrained {
				if _, err := tx.ExecContext(txctx, `UPDATE runtime_provider_attempt_drains SET expires_at=GREATEST(expires_at,$2) WHERE drain_id=$1::uuid AND state='pending'`, permit.Drain.DrainID, expires); err != nil {
					return err
				}
			}
			return nil
		})
		return struct{}{}, err
	})
	return effectMutationError(result.Acknowledged(), result.Err(), runtimeeffects.MutationHeartbeat, attempt)
}

func (s *EffectSQLiteOwner) HeartbeatCompletionAttempt(ctx context.Context, attempt runtimeeffects.Attempt, now time.Time, lease time.Duration) error {
	if lease <= 0 {
		return runtimefailures.New(runtimefailures.ClassSchemaInvalid, "completion_heartbeat_lease_invalid", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID})
	}
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite heartbeat completion attempt", mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (struct{}, error) {
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			permit, err := resolveCompletionSettlementPermitSQLite(txctx, s.channelChecks, tx, attempt)
			if err != nil {
				return err
			}
			var origin runtimeeffects.CompletionOrigin
			if attempt.Authority.HasBusinessTurnOrigin() {
				origin, err = loadProviderAttemptOriginSQLite(txctx, tx, attempt)
				if err != nil {
					return err
				}
				if permit.Kind == completionSettlementDrained && !origin.Same(permit.Drain.Origin) {
					return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "provider_attempt_drain_origin_mismatch", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID})
				}
			}
			expires := now.UTC().Add(lease)
			res, err := tx.ExecContext(txctx, `
			UPDATE runtime_external_effect_attempts
			SET lease_expires_at=CASE WHEN lease_expires_at>? THEN lease_expires_at ELSE ? END, updated_at=?
			WHERE attempt_id=? AND operation_id=?
			  AND execution_owner=? AND fence_generation=?
			  AND state IN ('authorized','launched','response_observed')
		`, expires, expires, now.UTC(), attempt.AttemptID, attempt.OperationID, attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
			if err := requireExternalAttemptTransition(res, err); err != nil {
				return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "completion_heartbeat_conflict", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID}, err)
			}
			if attempt.Authority.HasBusinessTurnOrigin() {
				if err := s.renewProviderOriginTx(txctx, mutation, origin, now, lease); err != nil {
					return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "completion_origin_heartbeat_conflict", "external-effects", "heartbeat_attempt", map[string]any{"attempt_id": attempt.AttemptID}, err)
				}
			}
			if permit.Kind == completionSettlementDrained {
				if _, err := tx.ExecContext(txctx, `UPDATE runtime_provider_attempt_drains SET expires_at=CASE WHEN expires_at>? THEN expires_at ELSE ? END WHERE drain_id=? AND state='pending'`, expires, expires, permit.Drain.DrainID); err != nil {
					return err
				}
			}
			return nil
		})
		return struct{}{}, err
	})
	return effectMutationError(result.Acknowledged(), result.Err(), runtimeeffects.MutationHeartbeat, attempt)
}

func (s *EffectPostgresOwner) renewProviderOriginTx(ctx context.Context, mutation *mutationprotocol.Attempt, origin runtimeeffects.CompletionOrigin, now time.Time, lease time.Duration) error {
	switch origin.Kind {
	case runtimeeffects.CompletionOriginDelivery:
		if s.delivery == nil {
			return fmt.Errorf("provider-drain delivery owner is not bound")
		}
		return s.delivery.RenewProviderOriginTx(ctx, mutation, origin.Delivery, lease)
	case runtimeeffects.CompletionOriginDirective:
		if s.directives == nil {
			return fmt.Errorf("provider-drain directive owner is not bound")
		}
		return s.directives.RenewProviderDirectiveOriginTx(ctx, mutation, origin.Directive, now, lease)
	default:
		return fmt.Errorf("provider origin kind %q is invalid", origin.Kind)
	}
}

func (s *EffectSQLiteOwner) renewProviderOriginTx(ctx context.Context, mutation *mutationprotocol.Attempt, origin runtimeeffects.CompletionOrigin, now time.Time, lease time.Duration) error {
	switch origin.Kind {
	case runtimeeffects.CompletionOriginDelivery:
		if s.delivery == nil {
			return fmt.Errorf("provider-drain delivery owner is not bound")
		}
		return s.delivery.RenewProviderOriginTx(ctx, mutation, origin.Delivery, lease)
	case runtimeeffects.CompletionOriginDirective:
		if s.directives == nil {
			return fmt.Errorf("provider-drain directive owner is not bound")
		}
		return s.directives.RenewProviderDirectiveOriginTx(ctx, mutation, origin.Directive, now, lease)
	default:
		return fmt.Errorf("provider origin kind %q is invalid", origin.Kind)
	}
}

func (s *EffectPostgresOwner) MarkExternalAttemptResponseObserved(ctx context.Context, attempt runtimeeffects.Attempt, evidence map[string]any, now time.Time) error {
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunPostgresExternalEffectResult(ctx, s.backend, runtimeeffects.Settlement{OperationID: attempt.OperationID, AttemptID: attempt.AttemptID, Authority: attempt.Authority, InstanceOwnership: attempt.InstanceOwnership.Clone()}, mutationprotocol.RevisionOnly, nil, func(ctx context.Context, mutation *mutationprotocol.Attempt) (struct{}, error) {
		err := mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
			if _, err := resolveCompletionSettlementPermitPostgres(ctx, s.channelChecks, tx, attempt); err != nil {
				return err
			}
			raw, err := json.Marshal(evidence)
			if err != nil {
				return fmt.Errorf("marshal response-observed evidence: %w", err)
			}
			res, err := tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET state='response_observed', evidence=$3::jsonb, response_observed_at=$4, updated_at=$4 WHERE attempt_id=$1::uuid AND operation_id=$2::uuid AND execution_owner=$5 AND fence_generation=$6 AND state='launched'`, attempt.AttemptID, attempt.OperationID, string(raw), now.UTC(), attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
			if err := requireExternalAttemptTransition(res, err); err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state='response_observed', updated_at=$2 WHERE operation_id=$1::uuid AND state='launched'`, attempt.OperationID, now.UTC())
			return err
		})
		return struct{}{}, err
	})
	return effectMutationError(result.Acknowledged(), result.Err(), runtimeeffects.MutationObservation, attempt)
}

func (s *EffectSQLiteOwner) MarkExternalAttemptResponseObserved(ctx context.Context, attempt runtimeeffects.Attempt, evidence map[string]any, now time.Time) error {
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunSQLiteExternalEffectResult(ctx, s.backend, "sqlite mark external attempt response observed", runtimeeffects.Settlement{OperationID: attempt.OperationID, AttemptID: attempt.AttemptID, Authority: attempt.Authority, InstanceOwnership: attempt.InstanceOwnership.Clone()}, mutationprotocol.RevisionOnly, nil, func(txctx context.Context, mutation *mutationprotocol.Attempt) (struct{}, error) {
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if _, err := resolveCompletionSettlementPermitSQLite(txctx, s.channelChecks, tx, attempt); err != nil {
				return err
			}
			raw, err := json.Marshal(evidence)
			if err != nil {
				return fmt.Errorf("marshal sqlite response-observed evidence: %w", err)
			}
			res, err := tx.ExecContext(txctx, `UPDATE runtime_external_effect_attempts SET state='response_observed', evidence=?, response_observed_at=?, updated_at=? WHERE attempt_id=? AND operation_id=? AND execution_owner=? AND fence_generation=? AND state='launched'`, string(raw), now.UTC(), now.UTC(), attempt.AttemptID, attempt.OperationID, attempt.Authority.ExecutionOwner, attempt.Authority.FenceGeneration)
			if err := requireExternalAttemptTransition(res, err); err != nil {
				return err
			}
			_, err = tx.ExecContext(txctx, `UPDATE runtime_external_effect_operations SET state='response_observed', updated_at=? WHERE operation_id=? AND state='launched'`, now.UTC(), attempt.OperationID)
			return err
		})
		return struct{}{}, err
	})
	return effectMutationError(result.Acknowledged(), result.Err(), runtimeeffects.MutationObservation, attempt)
}

func effectMutationError(acknowledged bool, err error, phase runtimeeffects.MutationPhase, attempt runtimeeffects.Attempt) error {
	if err == nil || !acknowledged {
		return err
	}
	return runtimeeffects.NewPostCommitMutationError(phase, attempt, err)
}

func requireExternalAttemptTransition(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "external-effects", "transition_attempt", nil)
	}
	return nil
}

func (s *EffectPostgresOwner) SettleExternalAttempt(ctx context.Context, settlement runtimeeffects.Settlement) error {
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunPostgresExternalEffectResult(ctx, s.backend, settlement, mutationprotocol.Story, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (bool, error) {
		var channelChanged bool
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireChannelSourceSettlementTx(txctx, tx, settlement, true); err != nil {
				return err
			}
			if settlement.Authority.Kind != runtimeeffects.AuthorityChannelDelivery && settlement.Authority.Kind != runtimeeffects.AuthorityChannelNativeSetting && settlement.Authority.Kind != runtimeeffects.AuthorityChannelLogout && settlement.Authority.Valid() && !mutationprotocol.ExternalEffectResultAccepted(txctx, tx, settlement) {
				if err := requireExternalEffectAuthorityPostgres(txctx, s.channelChecks, tx, settlement.Authority, false); err != nil {
					return err
				}
			}
			changed, err := settleExternalAttemptPostgres(txctx, tx, settlement)
			if err != nil {
				return err
			}
			channelChanged, err = projectChannelSourceSettlementTx(txctx, s.channelChecks, tx, settlement, true)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(txctx, `DELETE FROM runtime_effect_budget_reservations WHERE attempt_id=$1::uuid`, settlement.AttemptID); err != nil {
				return fmt.Errorf("release external-effect budget reservations: %w", err)
			}
			if changed {
				runID, err := externalEffectOperationRunID(txctx, tx, settlement.OperationID, true)
				if err != nil {
					return err
				}
				if runID != "" {
					_, err := externalEffectRunTerminal(txctx, tx, true, runID)
					if err != nil {
						return err
					}
				}
			}
			if err := recordSettledExternalEffectStory(txctx, mutation, tx, settlement, true); err != nil {
				return err
			}
			return nil
		})
		return channelChanged, err
	})
	channelChanged, acknowledged := result.Value()
	return effectMutationError(acknowledged, errors.Join(result.Err(), s.publishChannelChanges(acknowledged, channelChanged)), runtimeeffects.MutationSettlement, runtimeeffects.Attempt{OperationID: settlement.OperationID, AttemptID: settlement.AttemptID})
}

func (s *EffectSQLiteOwner) SettleExternalAttempt(ctx context.Context, settlement runtimeeffects.Settlement) error {
	if err := s.requireCurrent(); err != nil {
		return err
	}
	result := mutationprotocol.RunSQLiteExternalEffectResult(ctx, s.backend, "sqlite settle external attempt", settlement, mutationprotocol.Story, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (bool, error) {
		var channelChanged bool
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireChannelSourceSettlementTx(txctx, tx, settlement, false); err != nil {
				return err
			}
			if settlement.Authority.Kind != runtimeeffects.AuthorityChannelDelivery && settlement.Authority.Kind != runtimeeffects.AuthorityChannelNativeSetting && settlement.Authority.Kind != runtimeeffects.AuthorityChannelLogout && settlement.Authority.Valid() && !mutationprotocol.ExternalEffectResultAccepted(txctx, tx, settlement) {
				if err := requireExternalEffectAuthoritySQLite(txctx, s.channelChecks, tx, settlement.Authority, false); err != nil {
					return err
				}
			}
			changed, err := settleExternalAttemptSQLiteTx(txctx, tx, settlement)
			if err != nil {
				return err
			}
			channelChanged, err = projectChannelSourceSettlementTx(txctx, s.channelChecks, tx, settlement, false)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(txctx, `DELETE FROM runtime_effect_budget_reservations WHERE attempt_id=?`, settlement.AttemptID); err != nil {
				return fmt.Errorf("release sqlite external-effect budget reservations: %w", err)
			}
			if changed {
				runID, err := externalEffectOperationRunID(txctx, tx, settlement.OperationID, false)
				if err != nil {
					return err
				}
				if runID != "" {
					_, err := externalEffectRunTerminal(txctx, tx, false, runID)
					if err != nil {
						return err
					}
				}
			}
			if err := recordSettledExternalEffectStory(txctx, mutation, tx, settlement, false); err != nil {
				return err
			}
			return nil
		})
		return channelChanged, err
	})
	channelChanged, acknowledged := result.Value()
	return effectMutationError(acknowledged, errors.Join(result.Err(), s.publishChannelChanges(acknowledged, channelChanged)), runtimeeffects.MutationSettlement, runtimeeffects.Attempt{OperationID: settlement.OperationID, AttemptID: settlement.AttemptID})
}

func requireProviderHeadLifecyclePostgres(ctx context.Context, tx *sql.Tx, req completionProviderHeadRequest) error {
	return requireProviderHeadLifecycle(ctx, tx, req, false)
}

func requireProviderHeadLifecycleSQLiteTx(ctx context.Context, tx *sql.Tx, req completionProviderHeadRequest) error {
	return requireProviderHeadLifecycle(ctx, tx, req, true)
}

func requireProviderHeadLifecycle(ctx context.Context, tx *sql.Tx, req completionProviderHeadRequest, sqlite bool) error {
	if !req.Token.Valid() || req.Token.Identity.Normalize() != req.Identity.Normalize() {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "provider_head_lifecycle_token_invalid", "external-effects", "settle_provider_head", map[string]any{"agent_identity": req.Identity})
	}
	observation, err := storeagent.LockAgentExecutionTx(ctx, tx, req.Identity, req.Token, sqlite)
	if err != nil {
		return fmt.Errorf("lock provider-head lifecycle: %w", err)
	}
	if !observation.Found {
		return supersededExternalAttempt(req.Token, 0, 0, "absent")
	}
	if !observation.Current {
		state := observation.State
		return supersededExternalAttempt(req.Token, state.RuntimeEpoch, int64(state.Generation), string(state.Phase))
	}
	return nil
}

func promoteProviderHeadPostgres(ctx context.Context, tx *sql.Tx, req completionProviderHeadRequest) error {
	fields, err := agentIdentityFields(req.Identity)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE agent_sessions
		SET runtime_state = COALESCE(runtime_state, '{}'::jsonb) || jsonb_build_object('provider_session_id', $1::text),
		    updated_at = $2
		WHERE session_id = $3::uuid
		  AND run_id = $4::uuid
		  AND agent_id = $5
		  AND agent_name_owner = $6 AND agent_name_source = $7
		  AND agent_route_presence = $8 AND flow_scope_key = $9
		  AND flow_instance_id = $10 AND flow_instance = $11
			  AND status = 'active'
			  AND lease_holder = $12
			  AND lease_grant_id = $14
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at > $2
		  AND COALESCE(runtime_state->>'provider_session_id', '') = $13
	`, strings.TrimSpace(req.NewProviderHead), req.Now.UTC(), strings.TrimSpace(req.SessionID), req.Identity.RunID,
		fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath,
		strings.TrimSpace(req.LockOwner), strings.TrimSpace(req.ExpectedProviderHead), strings.TrimSpace(req.GrantID))
	if err != nil {
		return fmt.Errorf("promote provider head: %w", err)
	}
	rows, _ := res.RowsAffected()
	if rows != 1 {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "provider_head_cas_conflict", "external-effects", "settle_provider_head", map[string]any{"session_id": req.SessionID, "expected_provider_head": req.ExpectedProviderHead})
	}
	return nil
}

func promoteProviderHeadSQLiteTx(ctx context.Context, tx *sql.Tx, req completionProviderHeadRequest) error {
	fields, err := agentIdentityFields(req.Identity)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE agent_sessions
		SET runtime_state = json_set(COALESCE(runtime_state, '{}'), '$.provider_session_id', ?),
		    updated_at = ?
		WHERE session_id = ?
		  AND run_id = ?
		  AND agent_id = ?
		  AND agent_name_owner = ? AND agent_name_source = ?
		  AND agent_route_presence = ? AND flow_scope_key = ?
		  AND flow_instance_id = ? AND flow_instance = ?
			  AND status = 'active'
			  AND lease_holder = ?
			  AND lease_grant_id = ?
			  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at > ?
		  AND COALESCE(json_extract(runtime_state, '$.provider_session_id'), '') = ?
	`, strings.TrimSpace(req.NewProviderHead), req.Now.UTC(), strings.TrimSpace(req.SessionID), req.Identity.RunID,
		fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath,
		strings.TrimSpace(req.LockOwner), strings.TrimSpace(req.GrantID), req.Now.UTC(), strings.TrimSpace(req.ExpectedProviderHead))
	if err != nil {
		return fmt.Errorf("promote sqlite provider head: %w", err)
	}
	rows, _ := res.RowsAffected()
	if rows != 1 {
		return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "provider_head_cas_conflict", "external-effects", "settle_provider_head", map[string]any{"session_id": req.SessionID, "expected_provider_head": req.ExpectedProviderHead})
	}
	return nil
}

func externalSettlementPayload(settlement runtimeeffects.Settlement) ([]byte, []byte, error) {
	evidence, err := json.Marshal(settlement.Evidence)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal external effect evidence: %w", err)
	}
	var failure []byte
	if settlement.Failure != nil {
		failure, err = json.Marshal(settlement.Failure)
		if err != nil {
			return nil, nil, fmt.Errorf("marshal external effect failure: %w", err)
		}
	}
	return evidence, failure, nil
}

func settleExternalAttemptPostgres(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) (bool, error) {
	evidence, failure, err := externalSettlementPayload(settlement)
	if err != nil {
		return false, err
	}
	var projectionPhase any
	if settlement.CompletionProjectionPhase.Valid() {
		projectionPhase = string(settlement.CompletionProjectionPhase)
	}
	if settlement.CompletionProjectionPhase == runtimeeffects.CompletionProjectionResponseSettled {
		if err := replaceActiveCompletionContinuationPostgres(ctx, tx, settlement); err != nil {
			return false, err
		}
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE runtime_external_effect_attempts
		SET state = $3, evidence = $4::jsonb, failure = $5::jsonb,
		    completed_at = $6, updated_at = $6, completion_projection_phase = $7,
		    completion_successor_turn = NULL,
		    completion_continuation_active = COALESCE($7 = 'response_settled', FALSE)
		WHERE attempt_id = $1::uuid AND operation_id = $2::uuid
		  AND state IN ('authorized', 'launched', 'response_observed')
	`, settlement.AttemptID, settlement.OperationID, string(settlement.State), string(evidence), nullableJSON(failure), settlement.Now.UTC(), projectionPhase)
	if err := requireExternalAttemptTransition(res, err); err != nil {
		return false, acceptRepeatedPostgresSettlement(ctx, tx, settlement)
	}
	_, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state = $2, completed_at = $3, updated_at = $3 WHERE operation_id = $1::uuid`, settlement.OperationID, string(settlement.State), settlement.Now.UTC())
	return err == nil, err
}

func settleExternalAttemptSQLiteTx(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) (bool, error) {
	evidence, failure, err := externalSettlementPayload(settlement)
	if err != nil {
		return false, err
	}
	var projectionPhase any
	if settlement.CompletionProjectionPhase.Valid() {
		projectionPhase = string(settlement.CompletionProjectionPhase)
	}
	if settlement.CompletionProjectionPhase == runtimeeffects.CompletionProjectionResponseSettled {
		if err := replaceActiveCompletionContinuationSQLite(ctx, tx, settlement); err != nil {
			return false, err
		}
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE runtime_external_effect_attempts
		SET state = ?, evidence = ?, failure = ?, completed_at = ?, updated_at = ?, completion_projection_phase = ?,
		    completion_successor_turn = NULL,
		    completion_continuation_active = CASE WHEN ? = 'response_settled' THEN 1 ELSE 0 END
		WHERE attempt_id = ? AND operation_id = ?
		  AND state IN ('authorized', 'launched', 'response_observed')
	`, string(settlement.State), string(evidence), sqliteNullableJSON(failure), settlement.Now.UTC(), settlement.Now.UTC(), projectionPhase, projectionPhase, settlement.AttemptID, settlement.OperationID)
	if err := requireExternalAttemptTransition(res, err); err != nil {
		return false, acceptRepeatedSQLiteSettlement(ctx, tx, settlement)
	}
	_, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state = ?, completed_at = ?, updated_at = ? WHERE operation_id = ?`, string(settlement.State), settlement.Now.UTC(), settlement.Now.UTC(), settlement.OperationID)
	return err == nil, err
}

func replaceActiveCompletionContinuationPostgres(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) error {
	var deliveryID string
	err := tx.QueryRowContext(ctx, `
		SELECT origin_delivery_id::text
		FROM runtime_external_effect_attempts
		WHERE attempt_id=$1::uuid AND operation_id=$2::uuid
		  AND origin_kind='delivery' AND state IN ('authorized','launched','response_observed')
		FOR UPDATE
	`, settlement.AttemptID, settlement.OperationID).Scan(&deliveryID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lock active completion continuation replacement: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE runtime_external_effect_attempts
		SET completion_continuation_active=FALSE
		WHERE origin_delivery_id=$1::uuid AND completion_continuation_active=TRUE AND attempt_id<>$2::uuid
	`, deliveryID, settlement.AttemptID)
	return err
}

func replaceActiveCompletionContinuationSQLite(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) error {
	var deliveryID string
	err := tx.QueryRowContext(ctx, `
		SELECT origin_delivery_id
		FROM runtime_external_effect_attempts
		WHERE attempt_id=? AND operation_id=?
		  AND origin_kind='delivery' AND state IN ('authorized','launched','response_observed')
	`, settlement.AttemptID, settlement.OperationID).Scan(&deliveryID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lock sqlite active completion continuation replacement: %w", err)
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE runtime_external_effect_attempts
		SET completion_continuation_active=0
		WHERE origin_delivery_id=? AND completion_continuation_active=1 AND attempt_id<>?
	`, deliveryID, settlement.AttemptID)
	return err
}

func externalEffectOperationRunID(ctx context.Context, tx *sql.Tx, operationID string, postgres bool) (string, error) {
	query := `SELECT COALESCE(json_extract(lineage, '$.run_id'), ''), COALESCE(json_extract(authority_evidence, '$.usage_target.run_id'), '') FROM runtime_external_effect_operations WHERE operation_id = ?`
	if postgres {
		query = `SELECT COALESCE(lineage->>'run_id', ''), COALESCE(authority_evidence #>> '{usage_target,run_id}', '') FROM runtime_external_effect_operations WHERE operation_id = $1::uuid`
	}
	var lineageRunID, authorityRunID string
	if err := tx.QueryRowContext(ctx, query, strings.TrimSpace(operationID)).Scan(&lineageRunID, &authorityRunID); err != nil {
		return "", fmt.Errorf("load external effect operation run identity: %w", err)
	}
	lineageRunID = strings.TrimSpace(lineageRunID)
	authorityRunID = strings.TrimSpace(authorityRunID)
	if lineageRunID != "" && authorityRunID != "" && lineageRunID != authorityRunID {
		return "", runtimefailures.New(
			runtimefailures.ClassLifecycleConflict,
			"external_effect_run_identity_conflict",
			"external-effects",
			"settle_attempt",
			map[string]any{"operation_id": strings.TrimSpace(operationID)},
		)
	}
	if lineageRunID != "" {
		return lineageRunID, nil
	}
	return authorityRunID, nil
}

func externalEffectRunTerminal(ctx context.Context, queryer schemaQueryer, postgres bool, runID string) (bool, error) {
	query := `SELECT status IN (` + runLifecycleTerminalStateSQLValues + `) FROM runs WHERE run_id=?`
	if postgres {
		query = `SELECT status IN (` + runLifecycleTerminalStateSQLValues + `) FROM runs WHERE run_id=$1::uuid`
	}
	var terminal bool
	if err := queryer.QueryRowContext(ctx, query, runID).Scan(&terminal); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("classify external effect run %s: %w", runID, err)
	}
	return terminal, nil
}

func acceptRepeatedPostgresSettlement(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) error {
	var state string
	err := tx.QueryRowContext(ctx, `SELECT state FROM runtime_external_effect_attempts WHERE attempt_id = $1::uuid AND operation_id = $2::uuid`, settlement.AttemptID, settlement.OperationID).Scan(&state)
	if err == nil && state == string(settlement.State) {
		return nil
	}
	return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "external-effects", "settle_attempt", map[string]any{"attempt_id": settlement.AttemptID, "current_state": state, "target_state": settlement.State})
}

func acceptRepeatedSQLiteSettlement(ctx context.Context, tx *sql.Tx, settlement runtimeeffects.Settlement) error {
	var state string
	err := tx.QueryRowContext(ctx, `SELECT state FROM runtime_external_effect_attempts WHERE attempt_id = ? AND operation_id = ?`, settlement.AttemptID, settlement.OperationID).Scan(&state)
	if err == nil && state == string(settlement.State) {
		return nil
	}
	return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "lifecycle_transition_conflict", "external-effects", "settle_attempt", map[string]any{"attempt_id": settlement.AttemptID, "current_state": state, "target_state": settlement.State})
}

func nullableJSON(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

func sqliteNullableJSON(raw []byte) any { return nullableJSON(raw) }

func externalEffectRecoveryFailure(class runtimefailures.Class, code string, now time.Time) ([]byte, error) {
	err := runtimefailures.New(class, code, "external-effects", "startup_reconcile", map[string]any{"recovered_at": now.UTC().Format(time.RFC3339Nano)})
	envelope, ok := runtimefailures.EnvelopeFromError(err)
	if !ok {
		return nil, fmt.Errorf("construct external effect recovery failure")
	}
	return json.Marshal(envelope)
}

func reconcileExternalEffectAttemptsPostgres(ctx context.Context, nativeChecks nativeChannelChecks, tx *sql.Tx, llm *storellm.LLMPostgresOwner, delivery providerDrainDeliveryOwner, directives providerDrainDirectiveOwner, mutation *mutationprotocol.Attempt, candidates []externalEffectRecoveryCandidate, now time.Time) (runtimeeffects.RecoverySummary, error) {
	allowed := externalEffectRecoveryAttemptSet(candidates)
	completionSummary, err := reconcileCompletionAttemptsPostgres(ctx, tx, llm, delivery, directives, mutation, allowed, now, "")
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	genericSummary, err := reconcileGenericExternalEffectCandidates(ctx, nativeChecks, tx, true, candidates, now)
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	if err := reconcileCompletionParentAuthoritiesPostgres(ctx, tx, now); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	completionSummary.PrelaunchTerminal += genericSummary.PrelaunchTerminal
	completionSummary.OutcomeUncertain += genericSummary.OutcomeUncertain
	return completionSummary, nil
}

func reconcileExternalEffectAttemptsSQLiteTx(ctx context.Context, nativeChecks nativeChannelChecks, tx *sql.Tx, llm *storellm.LLMSQLiteOwner, delivery providerDrainDeliveryOwner, directives providerDrainDirectiveOwner, mutation *mutationprotocol.Attempt, candidates []externalEffectRecoveryCandidate, now time.Time) (runtimeeffects.RecoverySummary, error) {
	allowed := externalEffectRecoveryAttemptSet(candidates)
	completionSummary, err := reconcileCompletionAttemptsSQLite(ctx, tx, llm, delivery, directives, mutation, allowed, now, "")
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	genericSummary, err := reconcileGenericExternalEffectCandidates(ctx, nativeChecks, tx, false, candidates, now)
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	if err := reconcileCompletionParentAuthoritiesSQLite(ctx, tx, now); err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	completionSummary.PrelaunchTerminal += genericSummary.PrelaunchTerminal
	completionSummary.OutcomeUncertain += genericSummary.OutcomeUncertain
	return completionSummary, nil
}

func externalEffectRecoveryAttemptSet(candidates []externalEffectRecoveryCandidate) map[string]struct{} {
	allowed := make(map[string]struct{}, len(candidates))
	for _, candidate := range candidates {
		allowed[strings.TrimSpace(candidate.AttemptID)] = struct{}{}
	}
	return allowed
}

func reconcileGenericExternalEffectCandidates(ctx context.Context, nativeChecks nativeChannelChecks, tx *sql.Tx, postgres bool, candidates []externalEffectRecoveryCandidate, now time.Time) (runtimeeffects.RecoverySummary, error) {
	prelaunchFailure, err := externalEffectRecoveryFailure(runtimefailures.ClassLifecycleConflict, "effect_recovery_prelaunch_abandoned", now)
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	uncertainFailure, err := externalEffectRecoveryFailure(runtimefailures.ClassOutcomeUncertain, "effect_recovery_outcome_unconfirmed", now)
	if err != nil {
		return runtimeeffects.RecoverySummary{}, err
	}
	var summary runtimeeffects.RecoverySummary
	for _, candidate := range candidates {
		if candidate.EffectKind == string(runtimeeffects.KindProviderTurn) && candidate.HasUsageTarget {
			continue
		}
		targetState := string(runtimeeffects.StateTerminalFailure)
		failure := prelaunchFailure
		if recoveryPostlaunch(candidate.State) {
			targetState = string(runtimeeffects.StateOutcomeUncertain)
			failure = uncertainFailure
		}
		changed, projectionChanged, err := recoverGenericExternalEffectCandidateTx(ctx, nativeChecks, tx, candidate, targetState, failure, now, postgres)
		if err != nil {
			return runtimeeffects.RecoverySummary{}, err
		}
		if !changed {
			continue
		}
		summary.ChannelSourcesChanged = summary.ChannelSourcesChanged || projectionChanged
		if targetState == string(runtimeeffects.StateTerminalFailure) {
			summary.PrelaunchTerminal++
		} else {
			summary.OutcomeUncertain++
		}
	}
	return summary, nil
}

func recoverGenericExternalEffectCandidateTx(ctx context.Context, nativeChecks nativeChannelChecks, tx *sql.Tx, candidate externalEffectRecoveryCandidate,
	targetState string, failure []byte, now time.Time, postgres bool) (bool, bool, error) {
	if candidate.AuthorityKind == string(runtimeeffects.AuthorityChannelDelivery) || candidate.AuthorityKind == string(runtimeeffects.AuthorityChannelNativeSetting) || candidate.AuthorityKind == string(runtimeeffects.AuthorityChannelLogout) {
		changed, projectionChanged, err := recoverChannelSourceSettlementTx(ctx, nativeChecks, tx, candidate, runtimeeffects.State(targetState), failure, now, postgres)
		if err != nil {
			return false, false, runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict,
				"channel_source_recovery_settlement_conflict", "external-effects", "startup_reconcile",
				map[string]any{"attempt_id": candidate.AttemptID}, err)
		}
		return changed, projectionChanged, nil
	}
	var result sql.Result
	var err error
	if postgres {
		result, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET state=$1,failure=$2::jsonb,completed_at=$3,updated_at=$3 WHERE attempt_id=$4::uuid AND state=$5`, targetState, string(failure), now, candidate.AttemptID, candidate.State)
	} else {
		result, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET state=?,failure=?,completed_at=?,updated_at=? WHERE attempt_id=? AND state=?`, targetState, string(failure), now, now, candidate.AttemptID, candidate.State)
	}
	if err != nil {
		return false, false, err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed == 0 {
		return false, false, err
	}
	if postgres {
		_, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state=$1,completed_at=$2,updated_at=$2 WHERE operation_id=$3::uuid`, targetState, now, candidate.OperationID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET state=?,completed_at=?,updated_at=? WHERE operation_id=?`, targetState, now, now, candidate.OperationID)
	}
	return true, false, err
}
