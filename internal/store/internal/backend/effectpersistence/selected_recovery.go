package effectpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/google/uuid"
)

// The selected owner fences predecessor authority in this transaction before
// delegating effect settlement. This operation never grants or retries execution.
func (s *EffectPostgresOwner) RecoverSelectedForkEffectsTx(ctx context.Context, mutation *mutationprotocol.Attempt, executionID string, req runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	var summary runtimeeffects.RecoverySummary
	err := mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		candidates, err := selectedRecoveryCandidates(ctx, tx, true, executionID, req)
		if err != nil {
			return err
		}
		completion, err := reconcileCompletionAttemptsPostgres(ctx, tx, s.llm, s.delivery, s.directives, mutation, externalEffectRecoveryAttemptSet(candidates), req.Now(), executionID)
		if err != nil {
			return err
		}
		generic, err := reconcileGenericExternalEffectCandidates(ctx, tx, true, candidates, req.Now())
		if err != nil {
			return err
		}
		if err := recordRecoveredExternalEffectStories(ctx, mutation, tx, candidates, req.Now(), true); err != nil {
			return err
		}
		summary = runtimeeffects.RecoverySummary{PrelaunchTerminal: completion.PrelaunchTerminal + generic.PrelaunchTerminal, OutcomeUncertain: completion.OutcomeUncertain + generic.OutcomeUncertain}
		return nil
	})
	return summary, err
}

func (s *EffectSQLiteOwner) RecoverSelectedForkEffectsTx(ctx context.Context, mutation *mutationprotocol.Attempt, executionID string, req runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	var summary runtimeeffects.RecoverySummary
	err := mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		candidates, err := selectedRecoveryCandidates(ctx, tx, false, executionID, req)
		if err != nil {
			return err
		}
		completion, err := reconcileCompletionAttemptsSQLite(ctx, tx, s.llm, s.delivery, s.directives, mutation, externalEffectRecoveryAttemptSet(candidates), req.Now(), executionID)
		if err != nil {
			return err
		}
		generic, err := reconcileGenericExternalEffectCandidates(ctx, tx, false, candidates, req.Now())
		if err != nil {
			return err
		}
		if err := recordRecoveredExternalEffectStories(ctx, mutation, tx, candidates, req.Now(), false); err != nil {
			return err
		}
		summary = runtimeeffects.RecoverySummary{PrelaunchTerminal: completion.PrelaunchTerminal + generic.PrelaunchTerminal, OutcomeUncertain: completion.OutcomeUncertain + generic.OutcomeUncertain}
		return nil
	})
	return summary, err
}

func selectedRecoveryCandidates(ctx context.Context, tx *sql.Tx, postgres bool, executionID string, req runtimeeffects.RecoveryRequest) ([]externalEffectRecoveryCandidate, error) {
	id, err := uuid.Parse(executionID)
	if err != nil || id == uuid.Nil || id.String() != executionID {
		return nil, errors.New("selected effect recovery requires exact execution identity")
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}
	var fenced bool
	// The selected recovery owner also retires control-only predecessors to
	// quiesced before settling their admitted cancellations in this transaction.
	// That owner, not this state predicate, proves successor process possession.
	if err := tx.QueryRowContext(ctx, `SELECT state IN ('failed','closed','quiesced') AND lease_expires_at IS NULL FROM run_fork_selected_contract_runtime_executions WHERE execution_id=$1`, executionID).Scan(&fenced); err != nil {
		return nil, err
	}
	if !fenced {
		return nil, errors.New("selected effect recovery requires fenced predecessor authority")
	}
	candidates, err := loadExternalEffectRecoveryCandidates(ctx, tx, postgres, executionID)
	if err != nil {
		return nil, err
	}
	if err := admitExternalEffectRecoveryCandidates(req, candidates); err != nil {
		return nil, err
	}
	return candidates, nil
}

func (s *EffectPostgresOwner) QuiesceSelectedForkEffectsTx(ctx context.Context, mutation *mutationprotocol.Attempt, executionID string, req runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	return quiesceSelectedForkEffects(ctx, mutation, true, executionID, req)
}

func (s *EffectSQLiteOwner) QuiesceSelectedForkEffectsTx(ctx context.Context, mutation *mutationprotocol.Attempt, executionID string, req runtimeeffects.RecoveryRequest) (runtimeeffects.RecoverySummary, error) {
	return quiesceSelectedForkEffects(ctx, mutation, false, executionID, req)
}

// Settle physical attempts only. Ordinary completion recovery can project
// replies, release origin work for retry, and append author activity.
func quiesceSelectedForkEffects(ctx context.Context, mutation *mutationprotocol.Attempt, postgres bool, executionID string, req runtimeeffects.RecoveryRequest) (summary runtimeeffects.RecoverySummary, err error) {
	err = mutation.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		candidates, err := selectedRecoveryCandidates(ctx, tx, postgres, executionID, req)
		if err != nil {
			return err
		}
		for _, candidate := range candidates {
			uncertain, err := quiesceSelectedEffectAttempt(ctx, tx, postgres, candidate, req)
			if err != nil {
				return err
			}
			if uncertain {
				summary.OutcomeUncertain++
			} else {
				summary.PrelaunchTerminal++
			}
		}
		return nil
	})
	return summary, err
}

func quiesceSelectedEffectAttempt(ctx context.Context, tx *sql.Tx, postgres bool, candidate externalEffectRecoveryCandidate, req runtimeeffects.RecoveryRequest) (bool, error) {
	if candidate.AuthorityKind != string(runtimeeffects.AuthoritySelectedContractFork) {
		return false, errors.New("control-only effect recovery crossed the selected execution")
	}
	uncertain := recoveryPostlaunch(candidate.State)
	state, class, code := runtimeeffects.StateTerminalFailure, failures.ClassLifecycleConflict, "effect_recovery_prelaunch_abandoned"
	if uncertain {
		state, class, code = runtimeeffects.StateOutcomeUncertain, failures.ClassOutcomeUncertain, "effect_recovery_outcome_unconfirmed"
	}
	failure, err := externalEffectRecoveryFailure(class, code, req.Now())
	if err != nil {
		return false, err
	}
	changed, projected, err := recoverGenericExternalEffectCandidateTx(ctx, tx, candidate, string(state), failure, req.Now(), postgres)
	if err != nil || !changed || projected {
		return false, errors.Join(err, fmt.Errorf("control-only recovery failed to settle the exact effect attempt"))
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM runtime_effect_budget_reservations WHERE attempt_id=$1`, candidate.AttemptID)
	return uncertain, err
}
