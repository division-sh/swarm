package effectpersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentframe"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	storellm "github.com/division-sh/swarm/internal/store/internal/backend/llmpersistence"
	storemanagedcapability "github.com/division-sh/swarm/internal/store/internal/backend/managedcapability"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	privaterunforkrevision "github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	"github.com/google/uuid"
)

var _ runtimeeffects.CompletionStore = (*EffectPostgresOwner)(nil)
var _ runtimeeffects.CompletionStore = (*EffectSQLiteOwner)(nil)

func (s *EffectPostgresOwner) SettleCompletion(ctx context.Context, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (runtimeeffects.CompletionSettlementResult, error) {
	settlement = settlement.Clone()
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.CompletionSettlementResult{}, err
	}
	type settlementOutcome struct {
		providerHeadErr error
		spendRecorded   bool
		originSettled   bool
		cancellation    *runtimeeffects.TurnCancellation
		finalization    *runtimeeffects.ProviderDrainFinalization
		disposition     runtimeeffects.CompletionSettlementDisposition
		continuation    *runtimeeffects.Attempt
	}
	commit := mutationprotocol.RunPostgresExternalEffectResult(ctx, s.backend, settlement.Settlement, mutationprotocol.Story, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (settlementOutcome, error) {
		var outcome settlementOutcome
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, attempt, err = prepareTurnAttemptOwnershipTx(txctx, tx, true, s.directives, attempt)
			if err != nil {
				return err
			}
			attemptSettlement := settlement
			permit, err := resolveCompletionSettlementPermitPostgres(txctx, tx, attempt)
			if err != nil {
				return err
			}
			if permit.Kind == completionSettlementDrained {
				if attempt.Authority.CompletionRequest.Purpose != runtimeeffects.ContextCompactionPurpose {
					drained, err := runtimeeffects.ProjectDrainedCompletionSettlement(attempt, attemptSettlement)
					if err != nil {
						return err
					}
					attemptSettlement = drained.CompletionSettlement()
				}
				outcome.disposition = runtimeeffects.CompletionSettlementDrained
			} else {
				outcome.disposition = runtimeeffects.CompletionSettlementCurrent
			}
			if attempt.Authority.HasBusinessTurnOrigin() {
				// Timeout admission locks origin before physical attempt. Keep
				// that order while retaining the lifecycle permit above.
				if _, err := providerTurnPendingTx(txctx, tx, attempt, s.delivery, s.directives); err != nil {
					return err
				}
			}
			if err := requireCompletionAttemptPostgres(txctx, tx, attempt, attemptSettlement); err != nil {
				return err
			}
			currentGrant, err := completionSessionGrantCurrent(txctx, tx, true, attempt, attemptSettlement.Now)
			if err != nil {
				return err
			}
			if permit.Kind == completionSettlementCurrent && !currentGrant {
				outcome.disposition = runtimeeffects.CompletionSettlementEvidenceOnly
				outcome.providerHeadErr = runtimefailures.New(runtimefailures.ClassOutcomeUncertain, "completion_session_grant_lost_after_launch", "external-effects", "settle_completion", map[string]any{"attempt_id": attempt.AttemptID})
				attemptSettlement = completionProviderHeadUncertainty(attemptSettlement, outcome.providerHeadErr)
			}
			if permit.Kind == completionSettlementCurrent && currentGrant && attemptSettlement.ProviderHead != nil {
				req := completionProviderHeadSettlement(attempt, attemptSettlement)
				req.Now, err = selectedStoreGrantDecisionNowTx(txctx, tx, true)
				if err != nil {
					return err
				}
				if req.GrantID != attempt.SessionGrantID || req.LockOwner != attempt.SessionLockOwner {
					outcome.providerHeadErr = fmt.Errorf("completion provider head grant differs from original attempt")
				} else {
					outcome.providerHeadErr = requireProviderHeadLifecyclePostgres(txctx, tx, req)
				}
				if outcome.providerHeadErr == nil {
					outcome.providerHeadErr = promoteProviderHeadPostgres(txctx, tx, req)
				}
				if outcome.providerHeadErr != nil {
					attemptSettlement = completionProviderHeadUncertainty(attemptSettlement, outcome.providerHeadErr)
				}
			}
			if err := insertCompletionTargetPostgres(txctx, tx, s.llm, mutation, attempt, attemptSettlement, permit.Kind == completionSettlementCurrent && currentGrant && outcome.providerHeadErr == nil); err != nil {
				return err
			}
			if err := s.llm.RecordCompletionTurnAuthorActivityTx(txctx, mutation, attempt, attemptSettlement); err != nil {
				return err
			}
			outcome.spendRecorded, err = insertCompletionSpendPostgres(txctx, tx, attempt, attemptSettlement)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(txctx, `DELETE FROM runtime_effect_budget_reservations WHERE attempt_id=$1::uuid`, attempt.AttemptID); err != nil {
				return fmt.Errorf("release completion budget reservations: %w", err)
			}
			changed, err := settleExternalAttemptPostgres(txctx, tx, attemptSettlement.Settlement)
			if err != nil {
				return err
			}
			if permit.Kind != completionSettlementDrained && attempt.Authority.HasBusinessTurnOrigin() {
				cancellation, err := observeCanceledProviderOrigin(txctx, tx, true, attempt, s.delivery, s.directives)
				if err != nil {
					return err
				}
				outcome.cancellation = cancellation.intent
			}
			if outcome.cancellation == nil && attemptSettlement.Settlement.CompletionProjectionPhase == runtimeeffects.CompletionProjectionResponseSettled {
				admitted, err := loadSettledCompletionContinuationPostgres(txctx, tx, attempt)
				if err != nil {
					return err
				}
				outcome.continuation = &admitted
			}
			if permit.Kind == completionSettlementDrained && attempt.Authority.CompletionRequest.Purpose != runtimeeffects.ContextCompactionPurpose {
				drain, drainErr := s.settleProviderDrainTx(txctx, tx, mutation, attempt, attemptSettlement, permit.Drain)
				err = drainErr
				if err != nil {
					return err
				}
				outcome.finalization, outcome.originSettled, outcome.cancellation = drain.finalization, drain.originSettled, drain.cancellation
			}
			if outcome.cancellation != nil {
				if err := deactivateCanceledDeliveryContinuationsTx(txctx, tx, true, attempt.Origin); err != nil {
					return err
				}
			}
			if changed && strings.TrimSpace(attempt.Authority.Target.RunID) != "" {
				_, err := externalEffectRunTerminal(txctx, tx, true, attempt.Authority.Target.RunID)
				if err != nil {
					return err
				}
			}
			if err := recordExternalEffectStory(txctx, mutation, externalEffectStorySourceFromAttempt(attempt), attemptSettlement.Settlement.State, attemptSettlement.Settlement.Failure, attemptSettlement.Now.UTC()); err != nil {
				return err
			}
			return nil
		})
		return outcome, err
	})
	outcome, acknowledged := commit.Value()
	if !acknowledged {
		return runtimeeffects.CompletionSettlementResult{}, commit.Err()
	}
	result := runtimeeffects.CompletionSettlementResult{
		Committed: true, Disposition: outcome.disposition, SpendRecorded: outcome.spendRecorded, AttemptID: attempt.AttemptID, EntityID: settlement.Spend.EntityID,
		Origin: attempt.Origin, OriginSettled: outcome.originSettled, Cancellation: outcome.cancellation, Finalization: outcome.finalization,
	}
	if result.Cancellation != nil {
		result.Cancellation.Committed = true
	}
	err := commit.Err()
	if outcome.continuation != nil {
		var continuationErr error
		result, continuationErr = runtimeeffects.AdmitCommittedCompletionContinuation(result, *outcome.continuation)
		err = errors.Join(err, continuationErr)
	}
	return result, errors.Join(err, outcome.providerHeadErr)
}

func (s *EffectSQLiteOwner) SettleCompletion(ctx context.Context, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (runtimeeffects.CompletionSettlementResult, error) {
	settlement = settlement.Clone()
	if err := s.requireCurrent(); err != nil {
		return runtimeeffects.CompletionSettlementResult{}, err
	}
	type settlementOutcome struct {
		providerHeadErr error
		spendRecorded   bool
		originSettled   bool
		cancellation    *runtimeeffects.TurnCancellation
		finalization    *runtimeeffects.ProviderDrainFinalization
		disposition     runtimeeffects.CompletionSettlementDisposition
		continuation    *runtimeeffects.Attempt
	}
	commit := mutationprotocol.RunSQLiteExternalEffectResult(ctx, s.backend, "sqlite settle completion", settlement.Settlement, mutationprotocol.Story, s.candidates, func(txctx context.Context, mutation *mutationprotocol.Attempt) (settlementOutcome, error) {
		var outcome settlementOutcome
		err := mutation.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			var err error
			txctx, attempt, err = prepareTurnAttemptOwnershipTx(txctx, tx, false, s.directives, attempt)
			if err != nil {
				return err
			}
			attemptSettlement := settlement
			permit, err := resolveCompletionSettlementPermitSQLite(txctx, tx, attempt)
			if err != nil {
				return err
			}
			if permit.Kind == completionSettlementDrained {
				if attempt.Authority.CompletionRequest.Purpose != runtimeeffects.ContextCompactionPurpose {
					drained, err := runtimeeffects.ProjectDrainedCompletionSettlement(attempt, attemptSettlement)
					if err != nil {
						return err
					}
					attemptSettlement = drained.CompletionSettlement()
				}
				outcome.disposition = runtimeeffects.CompletionSettlementDrained
			} else {
				outcome.disposition = runtimeeffects.CompletionSettlementCurrent
			}
			if attempt.Authority.HasBusinessTurnOrigin() {
				if _, err := providerTurnPendingTx(txctx, tx, attempt, s.delivery, s.directives); err != nil {
					return err
				}
			}
			if err := requireCompletionAttemptSQLite(txctx, tx, attempt, attemptSettlement); err != nil {
				return err
			}
			currentGrant, err := completionSessionGrantCurrent(txctx, tx, false, attempt, attemptSettlement.Now)
			if err != nil {
				return err
			}
			if permit.Kind == completionSettlementCurrent && !currentGrant {
				outcome.disposition = runtimeeffects.CompletionSettlementEvidenceOnly
				outcome.providerHeadErr = runtimefailures.New(runtimefailures.ClassOutcomeUncertain, "completion_session_grant_lost_after_launch", "external-effects", "settle_completion", map[string]any{"attempt_id": attempt.AttemptID})
				attemptSettlement = completionProviderHeadUncertainty(attemptSettlement, outcome.providerHeadErr)
			}
			if permit.Kind == completionSettlementCurrent && currentGrant && attemptSettlement.ProviderHead != nil {
				req := completionProviderHeadSettlement(attempt, attemptSettlement)
				req.Now, err = selectedStoreGrantDecisionNowTx(txctx, tx, false)
				if err != nil {
					return err
				}
				if req.GrantID != attempt.SessionGrantID || req.LockOwner != attempt.SessionLockOwner {
					outcome.providerHeadErr = fmt.Errorf("completion provider head grant differs from original attempt")
				} else {
					outcome.providerHeadErr = requireProviderHeadLifecycleSQLiteTx(txctx, tx, req)
				}
				if outcome.providerHeadErr == nil {
					outcome.providerHeadErr = promoteProviderHeadSQLiteTx(txctx, tx, req)
				}
				if outcome.providerHeadErr != nil {
					attemptSettlement = completionProviderHeadUncertainty(attemptSettlement, outcome.providerHeadErr)
				}
			}
			if err := insertCompletionTargetSQLite(txctx, tx, s.llm, mutation, attempt, attemptSettlement, permit.Kind == completionSettlementCurrent && currentGrant && outcome.providerHeadErr == nil); err != nil {
				return err
			}
			if err := s.llm.RecordCompletionTurnAuthorActivityTx(txctx, mutation, attempt, attemptSettlement); err != nil {
				return err
			}
			outcome.spendRecorded, err = insertCompletionSpendSQLite(txctx, tx, attempt, attemptSettlement)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(txctx, `DELETE FROM runtime_effect_budget_reservations WHERE attempt_id=?`, attempt.AttemptID); err != nil {
				return fmt.Errorf("release sqlite completion budget reservations: %w", err)
			}
			changed, err := settleExternalAttemptSQLiteTx(txctx, tx, attemptSettlement.Settlement)
			if err != nil {
				return err
			}
			if permit.Kind != completionSettlementDrained && attempt.Authority.HasBusinessTurnOrigin() {
				cancellation, err := observeCanceledProviderOrigin(txctx, tx, false, attempt, s.delivery, s.directives)
				if err != nil {
					return err
				}
				outcome.cancellation = cancellation.intent
			}
			if outcome.cancellation == nil && attemptSettlement.Settlement.CompletionProjectionPhase == runtimeeffects.CompletionProjectionResponseSettled {
				admitted, err := loadSettledCompletionContinuationSQLite(txctx, tx, attempt)
				if err != nil {
					return err
				}
				outcome.continuation = &admitted
			}
			if permit.Kind == completionSettlementDrained && attempt.Authority.CompletionRequest.Purpose != runtimeeffects.ContextCompactionPurpose {
				drain, drainErr := s.settleProviderDrainTx(txctx, tx, mutation, attempt, attemptSettlement, permit.Drain)
				err = drainErr
				if err != nil {
					return err
				}
				outcome.finalization, outcome.originSettled, outcome.cancellation = drain.finalization, drain.originSettled, drain.cancellation
			}
			if outcome.cancellation != nil {
				if err := deactivateCanceledDeliveryContinuationsTx(txctx, tx, false, attempt.Origin); err != nil {
					return err
				}
			}
			if changed && strings.TrimSpace(attempt.Authority.Target.RunID) != "" {
				_, err := externalEffectRunTerminal(txctx, tx, false, attempt.Authority.Target.RunID)
				if err != nil {
					return err
				}
			}
			if err := recordExternalEffectStory(txctx, mutation, externalEffectStorySourceFromAttempt(attempt), attemptSettlement.Settlement.State, attemptSettlement.Settlement.Failure, attemptSettlement.Now.UTC()); err != nil {
				return err
			}
			return nil
		})
		return outcome, err
	})
	outcome, acknowledged := commit.Value()
	if !acknowledged {
		return runtimeeffects.CompletionSettlementResult{}, commit.Err()
	}
	result := runtimeeffects.CompletionSettlementResult{
		Committed: true, Disposition: outcome.disposition, SpendRecorded: outcome.spendRecorded, AttemptID: attempt.AttemptID, EntityID: settlement.Spend.EntityID,
		Origin: attempt.Origin, OriginSettled: outcome.originSettled, Cancellation: outcome.cancellation, Finalization: outcome.finalization,
	}
	if result.Cancellation != nil {
		result.Cancellation.Committed = true
	}
	err := commit.Err()
	if outcome.continuation != nil {
		var continuationErr error
		result, continuationErr = runtimeeffects.AdmitCommittedCompletionContinuation(result, *outcome.continuation)
		err = errors.Join(err, continuationErr)
	}
	return result, errors.Join(err, outcome.providerHeadErr)
}

func completionProviderHeadUncertainty(settlement runtimeeffects.CompletionSettlement, cause error) runtimeeffects.CompletionSettlement {
	failure := runtimefailures.FromError(cause, "llm-completion-authority", "settle_provider_head")
	settlement.ProviderHead = nil
	settlement.Settlement.State = runtimeeffects.StateOutcomeUncertain
	settlement.Settlement.CompletionProjectionPhase = ""
	settlement.Settlement.Failure = &failure.Failure
	if settlement.Settlement.Evidence == nil {
		settlement.Settlement.Evidence = map[string]any{}
	}
	settlement.Settlement.Evidence["provider_head_precondition_conflict"] = true
	settlement.Settlement.Evidence["provider_head_failure_code"] = failure.Failure.Detail.Code
	if settlement.AgentTurn != nil {
		settlement.AgentTurn.Failure = &failure.Failure
	}
	return settlement
}

func completionSessionGrantCurrent(ctx context.Context, tx *sql.Tx, postgres bool, attempt runtimeeffects.Attempt, _ time.Time) (bool, error) {
	target := attempt.Authority.Target
	if target.Kind != runtimeeffects.UsageTargetAgentTurn || !target.Memory.Enabled {
		return true, nil
	}
	if strings.TrimSpace(attempt.SessionGrantID) == "" || strings.TrimSpace(attempt.SessionLockOwner) == "" {
		return false, nil
	}
	query := `SELECT COALESCE(session_grant_id,''), COALESCE(session_lock_owner,'') FROM runtime_external_effect_attempts WHERE attempt_id=? AND operation_id=?`
	if postgres {
		query = `SELECT COALESCE(session_grant_id,''), COALESCE(session_lock_owner,'') FROM runtime_external_effect_attempts WHERE attempt_id=$1::uuid AND operation_id=$2::uuid`
	}
	var recordedGrant, recordedOwner string
	if err := tx.QueryRowContext(ctx, query, attempt.AttemptID, attempt.OperationID).Scan(&recordedGrant, &recordedOwner); err != nil {
		return false, fmt.Errorf("load completion attempt grant: %w", err)
	}
	if recordedGrant != attempt.SessionGrantID || recordedOwner != attempt.SessionLockOwner {
		return false, fmt.Errorf("completion attempt grant attachment differs from durable admission")
	}
	current, err := exactSessionGrantCurrentTx(ctx, tx, postgres, target.SessionID, target.RunID, attempt.SessionGrantID, attempt.SessionLockOwner)
	if err != nil {
		return false, fmt.Errorf("check exact completion session grant: %w", err)
	}
	return current, nil
}

type completionProviderHeadRequest struct {
	runtimeeffects.Settlement
	Token                runtimeeffects.LifecycleToken
	Identity             agentmemory.Identity
	SessionID            string
	LockOwner            string
	GrantID              string
	ExpectedProviderHead string
	NewProviderHead      string
}

func completionProviderHeadSettlement(attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) completionProviderHeadRequest {
	head := settlement.ProviderHead
	return completionProviderHeadRequest{
		Settlement:           settlement.Settlement,
		Token:                attempt.Authority.Normal,
		Identity:             head.Identity,
		SessionID:            head.SessionID,
		LockOwner:            head.LockOwner,
		GrantID:              head.GrantID,
		ExpectedProviderHead: head.ExpectedProviderHead,
		NewProviderHead:      head.NewProviderHead,
	}
}

func requireCompletionAttemptPostgres(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) error {
	var kind, authorityID, operationMode, attemptMode, owner, state, capabilitySurfaceID string
	var fence int64
	err := tx.QueryRowContext(ctx, `
		SELECT o.authority_kind, o.authority_id, o.execution_mode, a.execution_mode,
		       a.execution_owner, a.fence_generation, a.state,
		       COALESCE(a.capability_surface_id::text,'')
		FROM runtime_external_effect_attempts a
		JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id
		WHERE a.attempt_id=$1::uuid AND a.operation_id=$2::uuid
		FOR UPDATE
	`, attempt.AttemptID, attempt.OperationID).Scan(&kind, &authorityID, &operationMode, &attemptMode, &owner, &fence, &state, &capabilitySurfaceID)
	return validateCompletionAttemptRow(attempt, settlement, kind, authorityID, operationMode, attemptMode, owner, uint64(fence), state, capabilitySurfaceID, err)
}

func requireCompletionAttemptSQLite(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) error {
	var kind, authorityID, operationMode, attemptMode, owner, state, capabilitySurfaceID string
	var fence int64
	err := tx.QueryRowContext(ctx, `
		SELECT o.authority_kind, o.authority_id, o.execution_mode, a.execution_mode,
		       a.execution_owner, a.fence_generation, a.state,
		       COALESCE(a.capability_surface_id,'')
		FROM runtime_external_effect_attempts a
		JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id
		WHERE a.attempt_id=? AND a.operation_id=?
	`, attempt.AttemptID, attempt.OperationID).Scan(&kind, &authorityID, &operationMode, &attemptMode, &owner, &fence, &state, &capabilitySurfaceID)
	return validateCompletionAttemptRow(attempt, settlement, kind, authorityID, operationMode, attemptMode, owner, uint64(fence), state, capabilitySurfaceID, err)
}

func validateCompletionAttemptRow(attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement, kind, authorityID, operationMode, attemptMode, owner string, fence uint64, state, capabilitySurfaceID string, err error) error {
	if err != nil {
		if err == sql.ErrNoRows {
			return fmt.Errorf("completion attempt %s does not exist", attempt.AttemptID)
		}
		return fmt.Errorf("lock completion attempt: %w", err)
	}
	mode := string(attempt.Authority.ExecutionMode)
	if kind != string(attempt.Authority.Kind) || authorityID != attempt.Authority.ID || operationMode != mode || attemptMode != mode || owner != attempt.Authority.ExecutionOwner || fence != attempt.Authority.FenceGeneration {
		return fmt.Errorf("completion attempt authority or fence is stale")
	}
	expectedSurfaceID := ""
	if settlement.AgentTurn != nil {
		expectedSurfaceID = strings.TrimSpace(settlement.AgentTurn.CapabilitySurfaceID)
	} else if attempt.Authority.CompletionRequest.Purpose == runtimeeffects.ContextCompactionPurpose {
		expectedSurfaceID = settlement.MaintenanceSurfaceID
	}
	if strings.TrimSpace(capabilitySurfaceID) != expectedSurfaceID {
		return fmt.Errorf("completion attempt capability surface does not match settlement")
	}
	switch runtimeeffects.State(state) {
	case runtimeeffects.StateLaunched, runtimeeffects.StateResponseObserved:
		return nil
	case runtimeeffects.StateAuthorized:
		if settlement.AgentTurn == nil {
			return nil
		}
		return fmt.Errorf("completion attempt cannot materialize an agent turn from state %s", state)
	default:
		return fmt.Errorf("completion attempt is already terminal in state %s", state)
	}
}

func completionAgentFramePostgres(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, turn *runtimeeffects.CompletionAgentTurn, surface managedcapabilities.Surface) ([]byte, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, `
		SELECT o.agent_frame_bytes
		FROM runtime_external_effect_attempts a
		JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id
		WHERE a.attempt_id=$1::uuid AND a.operation_id=$2::uuid
	`, attempt.AttemptID, attempt.OperationID).Scan(&raw)
	return validateCompletionAgentFrame(raw, attempt, turn, surface, err)
}

func completionAgentFrameSQLite(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, turn *runtimeeffects.CompletionAgentTurn, surface managedcapabilities.Surface) ([]byte, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, `
		SELECT o.agent_frame_bytes
		FROM runtime_external_effect_attempts a
		JOIN runtime_external_effect_operations o ON o.operation_id=a.operation_id
		WHERE a.attempt_id=? AND a.operation_id=?
	`, attempt.AttemptID, attempt.OperationID).Scan(&raw)
	return validateCompletionAgentFrame(raw, attempt, turn, surface, err)
}

func validateCompletionAgentFrame(raw []byte, attempt runtimeeffects.Attempt, turn *runtimeeffects.CompletionAgentTurn, surface managedcapabilities.Surface, loadErr error) ([]byte, error) {
	if loadErr != nil {
		return nil, fmt.Errorf("load completion operation frame: %w", loadErr)
	}
	if turn == nil || attempt.Authority.Target.Kind != runtimeeffects.UsageTargetAgentTurn {
		return nil, fmt.Errorf("completion operation frame requires agent-turn settlement")
	}
	frame, err := agentframe.DecodeDurable(raw)
	if err != nil {
		return nil, fmt.Errorf("hydrate completion operation frame: %w", err)
	}
	if err := runtimeeffects.ValidateManagedAgentFrame(frame, attempt.Authority, surface); err != nil {
		return nil, fmt.Errorf("validate completion operation frame authority: %w", err)
	}
	sameActor, err := runtimeagentidentity.Equal(frame.Session.AgentIdentity, turn.Identity)
	if err != nil || !sameActor || frame.Turn.Event.RunID != strings.TrimSpace(turn.RunID) ||
		frame.Turn.Event.ID != strings.TrimSpace(turn.TriggerEventID) || frame.Turn.Event.Type != strings.TrimSpace(turn.TriggerEventType) ||
		frame.Turn.Capability.SurfaceID != strings.TrimSpace(turn.CapabilitySurfaceID) || frame.FrameID != "agent-frame:v1:"+strings.TrimSpace(turn.TurnID) {
		return nil, fmt.Errorf("completion operation frame does not match immutable turn evidence")
	}
	return append([]byte(nil), raw...), nil
}

func insertCompletionTargetPostgres(ctx context.Context, tx *sql.Tx, llm *storellm.LLMPostgresOwner, effects *mutationprotocol.Attempt, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement, projectCurrentMemory ...bool) error {
	if attempt.Authority.CompletionRequest.Purpose == runtimeeffects.ContextCompactionPurpose {
		return runtimellm.ValidateContextCompactionSettlement(attempt, settlement)
	}
	if attempt.Authority.Target.Kind == runtimeeffects.UsageTargetConversationForkCompletion {
		return insertForkCompletionPostgres(ctx, tx, attempt, settlement)
	}
	t := settlement.AgentTurn
	if len(projectCurrentMemory) == 0 || projectCurrentMemory[0] {
		if err := llm.EnsureCompletionTurnMemoryTx(ctx, effects, completionTurnRecord(t)); err != nil {
			return err
		}
	}
	surface, err := storemanagedcapability.InsertPostgres(ctx, tx, t.CapabilitySurface)
	if err != nil {
		return err
	}
	if surface.ID != strings.TrimSpace(t.CapabilitySurfaceID) || surface.Authority.ID != strings.TrimSpace(t.TurnID) {
		return fmt.Errorf("completion turn capability surface identity mismatch")
	}
	if err := storemanagedcapability.ValidateAgentTurn(surface, t.Identity, t.SessionID, t.RunID); err != nil {
		return err
	}
	agentFrame, err := completionAgentFramePostgres(ctx, tx, attempt, t, surface)
	if err != nil {
		return err
	}
	fields, err := agentIdentityFields(t.Identity)
	if err != nil {
		return err
	}
	failure, err := completionFailureJSON(t.Failure)
	if err != nil {
		return err
	}
	u := settlement.Usage
	evidenceJSON, err := u.Evidence.Encode()
	if err != nil {
		return err
	}
	var storedRunID, storedTurnID string
	err = tx.QueryRowContext(ctx, `
		INSERT INTO agent_turns (
			turn_id, run_id, agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, session_id, flow_instance, memory_enabled, entity_id,
			trigger_event_id, trigger_event_type, task_id, capability_surface_id, tool_calls,
			emitted_events,
			request_payload, response_payload, turn_blocks, parse_ok, latency_ms, retry_count,
			agent_frame_bytes, completion_attempt_id, execution_mode, resolved_model, usage_exactness, input_tokens, output_tokens,
			cache_read_input_tokens, cache_creation_input_tokens, cache_creation_5m_input_tokens,
		cache_creation_1h_input_tokens, provider_reported_cost_usd, failure, created_at, completion_evidence
		) SELECT
			$1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9::uuid,$10,$11,NULLIF($12,'')::uuid,
			NULLIF($13,'')::uuid,NULLIF($14,''),NULLIF($15,''),$16::uuid,$17::jsonb,$18::jsonb,
			$19::jsonb,$20::jsonb,$21::jsonb,$22,$23,$24,$25,$26::uuid,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37::jsonb,$38,$39::jsonb
		WHERE (SELECT authority_evidence->'provider_request' FROM runtime_external_effect_attempts WHERE attempt_id=$26::uuid) = $39::jsonb->'request'
		RETURNING run_id::text, turn_id::text
	`, t.TurnID, t.RunID, fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, t.SessionID, fields.FlowInstancePath, t.Memory.Enabled, t.EntityID,
		t.TriggerEventID, t.TriggerEventType, t.TaskID, t.CapabilitySurfaceID, completionJSON(t.ToolCalls, `[]`),
		completionJSON(t.EmittedEvents, `[]`),
		completionNullableJSON(t.RequestPayload), completionNullableJSON(t.ResponsePayload), completionJSON(t.TurnBlocks, `[]`), t.ParseOK, t.LatencyMS, t.RetryCount,
		agentFrame, attempt.AttemptID, attempt.Authority.ExecutionMode, u.ResolvedModel, string(u.Exactness), u.InputTokens, u.OutputTokens, u.CacheReadInputTokens, u.CacheCreationInputTokens,
		u.CacheCreation5mInputTokens, u.CacheCreation1hInputTokens, u.ProviderReportedCostUSD, nullableJSON(failure), settlement.Now.UTC(), string(evidenceJSON)).Scan(&storedRunID, &storedTurnID)
	if err != nil {
		return fmt.Errorf("insert completion agent turn: %w", err)
	}
	if err := insertTurnLiveParentsTx(ctx, tx, storedTurnID); err != nil {
		return err
	}
	return effects.AddFact(storedRunID, privaterunforkrevision.FamilyAgentTurns, storedTurnID)
}

func insertCompletionTargetSQLite(ctx context.Context, tx *sql.Tx, llm *storellm.LLMSQLiteOwner, effects *mutationprotocol.Attempt, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement, projectCurrentMemory ...bool) error {
	if attempt.Authority.CompletionRequest.Purpose == runtimeeffects.ContextCompactionPurpose {
		return runtimellm.ValidateContextCompactionSettlement(attempt, settlement)
	}
	if attempt.Authority.Target.Kind == runtimeeffects.UsageTargetConversationForkCompletion {
		return insertForkCompletionSQLite(ctx, tx, attempt, settlement)
	}
	t := settlement.AgentTurn
	if len(projectCurrentMemory) == 0 || projectCurrentMemory[0] {
		if err := llm.EnsureCompletionTurnMemoryTx(ctx, effects, completionTurnRecord(t), settlement.Now.UTC()); err != nil {
			return err
		}
	}
	surface, err := storemanagedcapability.InsertSQLite(ctx, tx, t.CapabilitySurface)
	if err != nil {
		return err
	}
	if surface.ID != strings.TrimSpace(t.CapabilitySurfaceID) || surface.Authority.ID != strings.TrimSpace(t.TurnID) {
		return fmt.Errorf("sqlite completion turn capability surface identity mismatch")
	}
	if err := storemanagedcapability.ValidateAgentTurn(surface, t.Identity, t.SessionID, t.RunID); err != nil {
		return err
	}
	agentFrame, err := completionAgentFrameSQLite(ctx, tx, attempt, t, surface)
	if err != nil {
		return err
	}
	fields, err := agentIdentityFields(t.Identity)
	if err != nil {
		return err
	}
	failure, err := completionFailureJSON(t.Failure)
	if err != nil {
		return err
	}
	u := settlement.Usage
	evidenceJSON, err := u.Evidence.Encode()
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO agent_turns (
			turn_id, run_id, agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, session_id, flow_instance, memory_enabled, entity_id,
			trigger_event_id, trigger_event_type, task_id, capability_surface_id, tool_calls,
			emitted_events,
			request_payload, response_payload, turn_blocks, parse_ok, latency_ms, retry_count,
			agent_frame_bytes, completion_attempt_id, execution_mode, resolved_model, usage_exactness, input_tokens, output_tokens,
			cache_read_input_tokens, cache_creation_input_tokens, cache_creation_5m_input_tokens,
			cache_creation_1h_input_tokens, provider_reported_cost_usd, failure, created_at, completion_evidence
		) SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
		WHERE (SELECT json_extract(authority_evidence,'$.provider_request') FROM runtime_external_effect_attempts WHERE attempt_id=?) = json_extract(?,'$.request')
	`, t.TurnID, sqliteNullString(t.RunID), fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, t.SessionID, fields.FlowInstancePath, t.Memory.Enabled, sqliteNullString(t.EntityID),
		sqliteNullString(t.TriggerEventID), sqliteNullString(t.TriggerEventType), sqliteNullString(t.TaskID), t.CapabilitySurfaceID, completionJSON(t.ToolCalls, `[]`),
		completionJSON(t.EmittedEvents, `[]`),
		completionNullableJSON(t.RequestPayload), completionNullableJSON(t.ResponsePayload), completionJSON(t.TurnBlocks, `[]`), t.ParseOK, t.LatencyMS, t.RetryCount,
		agentFrame, attempt.AttemptID, attempt.Authority.ExecutionMode, u.ResolvedModel, string(u.Exactness), u.InputTokens, u.OutputTokens, u.CacheReadInputTokens, u.CacheCreationInputTokens,
		u.CacheCreation5mInputTokens, u.CacheCreation1hInputTokens, u.ProviderReportedCostUSD, sqliteNullableJSON(failure), settlement.Now.UTC(), string(evidenceJSON), attempt.AttemptID, string(evidenceJSON))
	if err != nil {
		return fmt.Errorf("insert sqlite completion agent turn: %w", err)
	}
	if err := requireCompletionEvidenceInsert(result); err != nil {
		return err
	}
	if err := insertTurnLiveParentsTx(ctx, tx, t.TurnID); err != nil {
		return err
	}
	return effects.AddFact(t.RunID, privaterunforkrevision.FamilyAgentTurns, t.TurnID)
}

func completionTurnRecord(t *runtimeeffects.CompletionAgentTurn) runtimellm.AgentTurnRecord {
	return runtimellm.AgentTurnRecord{
		RunID: t.RunID, AgentID: t.AgentID, Identity: t.Identity, SessionID: t.SessionID, Memory: t.Memory,
		FlowInstance: t.FlowInstance, EntityID: t.EntityID,
	}
}

func insertForkCompletionPostgres(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) error {
	failure, err := completionFailureJSON(settlement.Settlement.Failure)
	if err != nil {
		return err
	}
	u := settlement.Usage
	evidenceJSON, err := u.Evidence.Encode()
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO conversation_fork_turn_completions (
			completion_id,fork_turn_id,ordinal,attempt_id,execution_mode,resolved_model,usage_exactness,input_tokens,output_tokens,
			cache_read_input_tokens,cache_creation_input_tokens,cache_creation_5m_input_tokens,cache_creation_1h_input_tokens,
			provider_reported_cost_usd,state,failure,evidence,created_at,completion_evidence
		) SELECT $1::uuid,$2::uuid,$3,$4::uuid,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb,$17::jsonb,$18,$19::jsonb
		WHERE (SELECT authority_evidence->'provider_request' FROM runtime_external_effect_attempts WHERE attempt_id=$4::uuid) = $19::jsonb->'request'
	`, completionChildID(attempt.AttemptID), attempt.Authority.ForkChat.ForkTurnID, attempt.Authority.Target.Ordinal, attempt.AttemptID,
		attempt.Authority.ExecutionMode, u.ResolvedModel, string(u.Exactness), u.InputTokens, u.OutputTokens, u.CacheReadInputTokens, u.CacheCreationInputTokens,
		u.CacheCreation5mInputTokens, u.CacheCreation1hInputTokens, u.ProviderReportedCostUSD, completionChildState(settlement.Settlement.State),
		nullableJSON(failure), completionJSON(runtimeeffects.EvidenceJSON(settlement.Settlement.Evidence), `{}`), settlement.Now.UTC(), string(evidenceJSON))
	if err != nil {
		return fmt.Errorf("insert forkchat completion child: %w", err)
	}
	return requireCompletionEvidenceInsert(result)
}

func insertForkCompletionSQLite(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) error {
	failure, err := completionFailureJSON(settlement.Settlement.Failure)
	if err != nil {
		return err
	}
	u := settlement.Usage
	evidenceJSON, err := u.Evidence.Encode()
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO conversation_fork_turn_completions (
			completion_id,fork_turn_id,ordinal,attempt_id,execution_mode,resolved_model,usage_exactness,input_tokens,output_tokens,
			cache_read_input_tokens,cache_creation_input_tokens,cache_creation_5m_input_tokens,cache_creation_1h_input_tokens,
			provider_reported_cost_usd,state,failure,evidence,created_at,completion_evidence
		) SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
		WHERE (SELECT json_extract(authority_evidence,'$.provider_request') FROM runtime_external_effect_attempts WHERE attempt_id=?) = json_extract(?,'$.request')
	`, completionChildID(attempt.AttemptID), attempt.Authority.ForkChat.ForkTurnID, attempt.Authority.Target.Ordinal, attempt.AttemptID,
		attempt.Authority.ExecutionMode, u.ResolvedModel, string(u.Exactness), u.InputTokens, u.OutputTokens, u.CacheReadInputTokens, u.CacheCreationInputTokens,
		u.CacheCreation5mInputTokens, u.CacheCreation1hInputTokens, u.ProviderReportedCostUSD, completionChildState(settlement.Settlement.State),
		sqliteNullableJSON(failure), completionJSON(runtimeeffects.EvidenceJSON(settlement.Settlement.Evidence), `{}`), settlement.Now.UTC(), string(evidenceJSON), attempt.AttemptID, string(evidenceJSON))
	if err != nil {
		return fmt.Errorf("insert sqlite forkchat completion child: %w", err)
	}
	return requireCompletionEvidenceInsert(result)
}

func requireCompletionEvidenceInsert(result sql.Result) error {
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("completion evidence does not match frozen native request")
	}
	return nil
}

func insertCompletionSpendPostgres(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (bool, error) {
	cost, accounting, basis, insert, err := completionSpendValuesPostgres(ctx, tx, attempt, settlement)
	if err != nil || !insert {
		return false, err
	}
	return true, insertCompletionSpendRow(ctx, tx, true, attempt, settlement, cost, accounting, basis)
}

func insertCompletionSpendSQLite(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (bool, error) {
	cost, accounting, basis, insert, err := completionSpendValuesSQLite(ctx, tx, attempt, settlement)
	if err != nil || !insert {
		return false, err
	}
	return true, insertCompletionSpendRow(ctx, tx, false, attempt, settlement, cost, accounting, basis)
}

func completionSpendValuesPostgres(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (float64, string, string, bool, error) {
	if settlement.Usage.Exactness == runtimeeffects.CompletionUsageUnavailable && settlement.Usage.ProviderReportedCostUSD != nil {
		return *settlement.Usage.ProviderReportedCostUSD, "estimated", "reported_cost_without_counts", true, nil
	}
	if settlement.Settlement.State == runtimeeffects.StateTerminalFailure && settlement.Usage.Exactness == runtimeeffects.CompletionUsageUnavailable {
		return 0, "", "", false, nil
	}
	if settlement.Usage.Exactness != runtimeeffects.CompletionUsageUnavailable {
		return settlement.Spend.CostUSD, string(settlement.Usage.Exactness), "", true, nil
	}
	var amount float64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(amount_usd),0) FROM runtime_effect_budget_reservations WHERE attempt_id=$1::uuid`, attempt.AttemptID).Scan(&amount); err != nil {
		return 0, "", "", false, fmt.Errorf("read pessimistic completion reservation: %w", err)
	}
	return amount, "estimated", "accounting_unavailable_exhaustion", amount > 0, nil
}

func completionSpendValuesSQLite(ctx context.Context, tx *sql.Tx, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (float64, string, string, bool, error) {
	if settlement.Usage.Exactness == runtimeeffects.CompletionUsageUnavailable && settlement.Usage.ProviderReportedCostUSD != nil {
		return *settlement.Usage.ProviderReportedCostUSD, "estimated", "reported_cost_without_counts", true, nil
	}
	if settlement.Settlement.State == runtimeeffects.StateTerminalFailure && settlement.Usage.Exactness == runtimeeffects.CompletionUsageUnavailable {
		return 0, "", "", false, nil
	}
	if settlement.Usage.Exactness != runtimeeffects.CompletionUsageUnavailable {
		return settlement.Spend.CostUSD, string(settlement.Usage.Exactness), "", true, nil
	}
	var amount float64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(amount_usd),0) FROM runtime_effect_budget_reservations WHERE attempt_id=?`, attempt.AttemptID).Scan(&amount); err != nil {
		return 0, "", "", false, fmt.Errorf("read sqlite pessimistic completion reservation: %w", err)
	}
	return amount, "estimated", "accounting_unavailable_exhaustion", amount > 0, nil
}

func insertCompletionSpendRow(ctx context.Context, tx *sql.Tx, postgres bool, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement, cost float64, accounting, basis string) error {
	s := settlement.Spend
	var identityFields runtimeagentidentity.StorageFields
	if !s.AgentIdentity.IsZero() {
		var err error
		identityFields, err = s.AgentIdentity.Normalize().StorageFields()
		if err != nil {
			return fmt.Errorf("completion spend agent identity: %w", err)
		}
	}
	var input, output int64
	if settlement.Usage.InputTokens != nil {
		input = *settlement.Usage.InputTokens
	}
	if settlement.Usage.OutputTokens != nil {
		output = *settlement.Usage.OutputTokens
	}
	runID := strings.TrimSpace(attempt.Authority.Target.RunID)
	if _, err := uuid.Parse(runID); err != nil {
		return fmt.Errorf("completion spend run identity: %w", err)
	}
	if identityFields.RunID != "" && identityFields.RunID != runID {
		return fmt.Errorf("completion spend concrete agent run does not match target run")
	}
	evidence := settlement.Usage.Evidence.Clone()
	var amount any = cost
	if settlement.Usage.Exactness != runtimeeffects.CompletionUsageUnavailable && settlement.Usage.CostProvenance() == runtimeeffects.CompletionCostUnavailable {
		amount = nil
	}
	if basis == "accounting_unavailable_exhaustion" {
		evidence.CostProvenance = runtimeeffects.CompletionCostReservation
	}
	evidenceJSON, err := evidence.Encode()
	if err != nil {
		return err
	}
	query := `INSERT INTO spend_ledger (ledger_id,external_effect_attempt_id,execution_mode,run_id,entity_id,flow_instance,agent_id,agent_name_owner,agent_name_source,agent_route_presence,agent_flow_scope_key,agent_flow_instance_id,model,model_alias,backend_profile,provider,transport,resolved_model,input_tokens,output_tokens,cost_usd,invocation_type,usage_accounting,accounting_basis,created_at,completion_evidence) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	args := []any{uuid.NewString(), attempt.AttemptID, attempt.Authority.ExecutionMode, runID, sqliteNullString(s.EntityID), s.FlowInstance, s.AgentID, sqliteNullString(identityFields.NameOwner), sqliteNullString(identityFields.NameSource), sqliteNullString(identityFields.RoutePresence), sqliteNullString(identityFields.FlowScopeKey), sqliteNullString(identityFields.FlowInstanceID), s.Model, defaultCompletionIdentity(s.ModelAlias), s.BackendProfile, s.Provider, s.Transport, s.ResolvedModel, input, output, amount, s.InvocationType, accounting, sqliteNullString(basis), settlement.Now.UTC()}
	args = append(args, string(evidenceJSON))
	if postgres {
		query = `INSERT INTO spend_ledger (ledger_id,external_effect_attempt_id,execution_mode,run_id,entity_id,flow_instance,agent_id,agent_name_owner,agent_name_source,agent_route_presence,agent_flow_scope_key,agent_flow_instance_id,model,model_alias,backend_profile,provider,transport,resolved_model,input_tokens,output_tokens,cost_usd,invocation_type,usage_accounting,accounting_basis,created_at,completion_evidence) VALUES ($1::uuid,$2::uuid,$3,$4::uuid,NULLIF($5,'')::uuid,$6,$7,NULLIF($8,''),NULLIF($9,''),NULLIF($10,''),NULLIF($11,''),NULLIF($12,''),$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,NULLIF($24,''),$25,$26::jsonb)`
		args[4] = strings.TrimSpace(s.EntityID)
		args[23] = basis
	}
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("insert completion spend: %w", err)
	}
	return nil
}

func completionFailureJSON(failure *runtimefailures.Envelope) ([]byte, error) {
	if failure == nil {
		return nil, nil
	}
	raw, err := json.Marshal(failure)
	if err != nil {
		return nil, fmt.Errorf("marshal completion failure: %w", err)
	}
	return raw, nil
}

func completionJSON(raw json.RawMessage, fallback string) string {
	if len(raw) == 0 || !json.Valid(raw) {
		return fallback
	}
	return string(raw)
}

func completionNullableJSON(raw json.RawMessage) any {
	if len(raw) == 0 || !json.Valid(raw) {
		return nil
	}
	return string(raw)
}

func completionChildID(attemptID string) string {
	id, err := uuid.Parse(strings.TrimSpace(attemptID))
	if err != nil {
		return ""
	}
	return uuid.NewSHA1(id, []byte("forkchat-completion")).String()
}

func completionChildState(state runtimeeffects.State) string {
	switch state {
	case runtimeeffects.StateSettled:
		return "succeeded"
	case runtimeeffects.StateTerminalFailure:
		return "failed"
	default:
		return "outcome_uncertain"
	}
}

func defaultCompletionIdentity(value string) string {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return "unknown"
}
