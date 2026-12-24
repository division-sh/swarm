package agentpersistence

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimeagentcontrol "github.com/division-sh/swarm/internal/runtime/agentcontrol"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	storerunstate "github.com/division-sh/swarm/internal/store/internal/backend/runstate"
	"github.com/google/uuid"
)

const directiveOperationDefaultTTL = 24 * time.Hour

const runLifecycleActiveStateSQLValues = storerunstate.ActiveStateSQLValues

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

var _ runtimeagentcontrol.DirectiveOperationStore = (*AgentPostgresOwner)(nil)
var _ runtimeagentcontrol.DirectiveOperationStore = (*AgentSQLiteOwner)(nil)

func (s *AgentPostgresOwner) ReserveDirectiveOperation(ctx context.Context, req runtimeagentcontrol.ReserveDirectiveOperationRequest) (runtimeagentcontrol.DirectiveOperationReservation, error) {
	if s == nil || s.backend == nil {
		return runtimeagentcontrol.DirectiveOperationReservation{}, fmt.Errorf("postgres store is required")
	}
	req.Now = normalizeDirectiveNow(req.Now)
	op, err := validateDirectiveReservation(req)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReservation{}, err
	}
	var reservation runtimeagentcontrol.DirectiveOperationReservation
	acknowledged, err := s.runDirectiveMutation(ctx, mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		reservation = runtimeagentcontrol.DirectiveOperationReservation{}
		if op.IdempotencyKey != "" {
			if _, err := tx.ExecContext(txctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, directiveOperationLockKey(op)); err != nil {
				return fmt.Errorf("lock directive operation key: %w", err)
			}
		}
		if err := purgeExpiredPostgresDirectiveOperations(txctx, tx, req.Now); err != nil {
			return err
		}
		if op.IdempotencyKey != "" {
			existing, ok, err := loadPostgresDirectiveOperationByKey(txctx, tx, op.Method, op.ActorTokenID, op.IdempotencyKey)
			if err != nil {
				return err
			}
			if ok {
				if existing.RequestHash != op.RequestHash {
					return &runtimeagentcontrol.DirectiveIdempotencyConflictError{OriginalRequestHash: existing.RequestHash, ConflictingRequestHash: op.RequestHash, OperationID: existing.OperationID}
				}
				reservation = runtimeagentcontrol.DirectiveOperationReservation{Operation: existing}
				return nil
			}
		}
		outcome, err := s.events.CommitDirectiveEventTx(txctx, attempt, req.Event)
		if err != nil {
			return err
		}
		if outcome == runtimebus.EventAppendExactDuplicate {
			return fmt.Errorf("directive event %s already exists without its operation", op.DirectiveEventID)
		}
		if err := insertPostgresDirectiveOperation(txctx, tx, op, req.Now); err != nil {
			return err
		}
		op.CreatedAt = req.Now
		op.UpdatedAt = req.Now
		reservation = runtimeagentcontrol.DirectiveOperationReservation{Operation: op, Created: true}
		if err := recordDirectiveAuthorActivity(txctx, attempt, op, req.Now, nil); err != nil {
			return err
		}
		return nil
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperationReservation{}, err
	}
	reservation.Acknowledged = true
	return reservation, err
}

func (s *AgentSQLiteOwner) ReserveDirectiveOperation(ctx context.Context, req runtimeagentcontrol.ReserveDirectiveOperationRequest) (runtimeagentcontrol.DirectiveOperationReservation, error) {
	if s == nil || s.backend == nil {
		return runtimeagentcontrol.DirectiveOperationReservation{}, fmt.Errorf("sqlite runtime store is required")
	}
	req.Now = normalizeDirectiveNow(req.Now)
	op, err := validateDirectiveReservation(req)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReservation{}, err
	}
	var reservation runtimeagentcontrol.DirectiveOperationReservation
	acknowledged, err := s.runDirectiveMutation(ctx, "sqlite reserve directive operation", mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		reservation = runtimeagentcontrol.DirectiveOperationReservation{}
		if err := purgeExpiredSQLiteDirectiveOperationsTx(txctx, tx, req.Now); err != nil {
			return err
		}
		if op.IdempotencyKey != "" {
			existing, ok, err := loadSQLiteDirectiveOperationByKey(txctx, tx, op.Method, op.ActorTokenID, op.IdempotencyKey)
			if err != nil {
				return err
			}
			if ok {
				if existing.RequestHash != op.RequestHash {
					return &runtimeagentcontrol.DirectiveIdempotencyConflictError{OriginalRequestHash: existing.RequestHash, ConflictingRequestHash: op.RequestHash, OperationID: existing.OperationID}
				}
				reservation = runtimeagentcontrol.DirectiveOperationReservation{Operation: existing}
				return nil
			}
		}
		outcome, err := s.events.CommitDirectiveEventTx(txctx, attempt, req.Event)
		if err != nil {
			return err
		}
		if outcome == runtimebus.EventAppendExactDuplicate {
			return fmt.Errorf("directive event %s already exists without its operation", op.DirectiveEventID)
		}
		if err := insertSQLiteDirectiveOperationTx(txctx, tx, op, req.Now); err != nil {
			return err
		}
		op.CreatedAt = req.Now
		op.UpdatedAt = req.Now
		reservation = runtimeagentcontrol.DirectiveOperationReservation{Operation: op, Created: true}
		if err := recordDirectiveAuthorActivity(txctx, attempt, op, req.Now, nil); err != nil {
			return err
		}
		return nil
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperationReservation{}, err
	}
	reservation.Acknowledged = true
	return reservation, err
}

func validateDirectiveReservation(req runtimeagentcontrol.ReserveDirectiveOperationRequest) (runtimeagentcontrol.DirectiveOperation, error) {
	op := req.Operation.Normalized()
	if op.Method == "" {
		op.Method = runtimeagentcontrol.DirectiveOperationMethod
	}
	if op.Method != runtimeagentcontrol.DirectiveOperationMethod {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("unsupported directive operation method %q", op.Method)
	}
	for name, value := range map[string]string{
		"operation_id":       op.OperationID,
		"actor_token_id":     op.ActorTokenID,
		"request_hash":       op.RequestHash,
		"directive":          op.Directive,
		"requested_run_id":   op.RequestedRunID,
		"resolved_run_id":    op.ResolvedRunID,
		"run_id_resolution":  op.RunIDResolution,
		"source":             op.Source,
		"directive_event_id": op.DirectiveEventID,
	} {
		if strings.TrimSpace(value) == "" {
			return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("%s is required", name)
		}
	}
	if err := op.AgentIdentity.Validate(); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("agent identity is required: %w", err)
	}
	for name, value := range map[string]string{"operation_id": op.OperationID, "resolved_run_id": op.ResolvedRunID, "directive_event_id": op.DirectiveEventID} {
		if _, err := uuid.Parse(value); err != nil {
			return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("%s must be a UUID: %w", name, err)
		}
	}
	if _, err := uuid.Parse(op.RequestedRunID); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("requested_run_id must be a UUID: %w", err)
	}
	if op.RequestedRunID != op.ResolvedRunID || op.ResolvedRunID != op.AgentIdentity.RunID {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation run identity mismatch")
	}
	if op.RunIDResolution != runtimeagentcontrol.RunResolutionSpecified {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("unsupported run_id_resolution %q", op.RunIDResolution)
	}
	event := req.Event.Event()
	if event.ID() != op.DirectiveEventID || event.RunID() != op.ResolvedRunID || event.Type() != events.EventTypePlatformAgentDirective || req.Event.Class() != events.EventAdmissionDiagnosticDirect {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation event identity mismatch")
	}
	if req.Event.RunDisposition() != events.AdmittedRunRequireActive {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation run disposition %q does not match resolution %q", req.Event.RunDisposition(), op.RunIDResolution)
	}
	if op.State == "" {
		op.State = runtimeagentcontrol.DirectiveOperationPrepared
	}
	if op.State != runtimeagentcontrol.DirectiveOperationPrepared {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("new directive operation state must be prepared")
	}
	if err := runtimeagentcontrol.ValidateDirectiveOperationEvidence(op); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	return op, nil
}

func normalizeDirectiveNow(now time.Time) time.Time {
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}

func directiveOperationLockKey(op runtimeagentcontrol.DirectiveOperation) string {
	return "swarm:agent-directive-operation:" + strings.Join([]string{op.Method, op.ActorTokenID, op.IdempotencyKey}, "|")
}

func insertPostgresDirectiveOperation(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, now time.Time) error {
	fields, err := IdentityFields(op.AgentIdentity)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO agent_directive_operations (
			operation_id, method, actor_token_id, idempotency_key, request_hash,
			agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, flow_instance,
			directive_text, requested_run_id, resolved_run_id, run_id_resolution,
			source, operator_id, directive_event_id, state, created_at, updated_at
		) VALUES (
			$1::uuid, $2, $3, $4, $5,
			$6, $7, $8, $9, $10, $11, $12,
			$13, NULLIF($14, '')::uuid, $15::uuid, $16,
			$17, $18, $19::uuid, $20, $21, $21
		)
	`, op.OperationID, op.Method, op.ActorTokenID, nullableString(op.IdempotencyKey), op.RequestHash,
		fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath,
		op.Directive, op.RequestedRunID, op.ResolvedRunID, op.RunIDResolution, op.Source, nullableString(op.OperatorID), op.DirectiveEventID, string(op.State), now.UTC())
	if err != nil {
		return fmt.Errorf("insert directive operation: %w", err)
	}
	return nil
}

func insertSQLiteDirectiveOperationTx(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, now time.Time) error {
	fields, err := IdentityFields(op.AgentIdentity)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO agent_directive_operations (
			operation_id, method, actor_token_id, idempotency_key, request_hash,
			agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, flow_instance,
			directive_text, requested_run_id, resolved_run_id, run_id_resolution,
			source, operator_id, directive_event_id, state, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, op.OperationID, op.Method, op.ActorTokenID, sqliteNullString(op.IdempotencyKey), op.RequestHash,
		fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath,
		op.Directive, sqliteNullUUID(op.RequestedRunID), op.ResolvedRunID, op.RunIDResolution, op.Source, sqliteNullString(op.OperatorID), op.DirectiveEventID, string(op.State), now.UTC(), now.UTC())
	if err != nil {
		return fmt.Errorf("insert sqlite directive operation: %w", err)
	}
	return nil
}

func (s *AgentPostgresOwner) AdmitDirectiveExecution(ctx context.Context, req runtimeagentcontrol.DirectiveExecutionAdmissionRequest) (runtimeagentcontrol.DirectiveExecutionAdmission, error) {
	var event events.AdmittedEvent
	var ownership events.InstanceOwnership
	token, _ := runtimeeffects.LifecycleTokenFromContext(ctx)
	op, acknowledged, err := s.transitionPostgresDirectiveOperationWithPrefix(ctx, req.OperationID, func(txctx context.Context, tx *sql.Tx) error {
		current, found, err := loadPostgresDirectiveOperationByID(txctx, tx, req.OperationID, false)
		if err != nil || !found {
			return errors.Join(err, fmt.Errorf("directive operation not found"))
		}
		if current.AgentIdentity != token.Identity || current.ResolvedRunID != token.Identity.RunID {
			return fmt.Errorf("directive coordinates changed after actor admission")
		}
		event, err = s.loadAndAdmitDirectiveEvent(txctx, tx, current, req.ExecutionPosture)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'executing', execution_owner_id = $2, execution_admitted_at = $3, execution_lease_expires_at = $4, updated_at = $3 WHERE operation_id = $1::uuid AND state = 'prepared'`, req.OperationID, req.OwnerID, req.Now.UTC(), req.Now.Add(normalizeDirectiveLease(req.Lease)).UTC())
		return requireDirectiveTransition(res, err)
	}, func(txctx context.Context, tx *sql.Tx) error {
		peek, found, err := loadPostgresDirectiveOperationByID(txctx, tx, req.OperationID, false)
		if err != nil || !found || peek.AgentIdentity != token.Identity || peek.ResolvedRunID != token.Identity.RunID {
			return errors.Join(err, fmt.Errorf("directive admission requires its exact acquired actor"))
		}
		ownership, err = s.PrepareAgentTurnOwnershipTx(txctx, tx, req.Source, token)
		return err
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveExecutionAdmission{}, err
	}
	return runtimeagentcontrol.DirectiveExecutionAdmission{Operation: op, Event: event, Ownership: ownership, Acknowledged: true}, err
}

func (s *AgentSQLiteOwner) AdmitDirectiveExecution(ctx context.Context, req runtimeagentcontrol.DirectiveExecutionAdmissionRequest) (runtimeagentcontrol.DirectiveExecutionAdmission, error) {
	var event events.AdmittedEvent
	var ownership events.InstanceOwnership
	token, _ := runtimeeffects.LifecycleTokenFromContext(ctx)
	op, acknowledged, err := s.transitionSQLiteDirectiveOperationWithPrefix(ctx, req.OperationID, func(txctx context.Context, tx *sql.Tx) error {
		current, found, err := loadSQLiteDirectiveOperationByID(txctx, tx, req.OperationID)
		if err != nil || !found {
			return errors.Join(err, fmt.Errorf("directive operation not found"))
		}
		if current.AgentIdentity != token.Identity || current.ResolvedRunID != token.Identity.RunID {
			return fmt.Errorf("directive coordinates changed after actor admission")
		}
		event, err = s.loadAndAdmitDirectiveEvent(txctx, tx, current, req.ExecutionPosture)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'executing', execution_owner_id = ?, execution_admitted_at = ?, execution_lease_expires_at = ?, updated_at = ? WHERE operation_id = ? AND state = 'prepared'`, req.OwnerID, req.Now.UTC(), req.Now.Add(normalizeDirectiveLease(req.Lease)).UTC(), req.Now.UTC(), req.OperationID)
		return requireDirectiveTransition(res, err)
	}, func(txctx context.Context, tx *sql.Tx) error {
		peek, found, err := loadSQLiteDirectiveOperationByID(txctx, tx, req.OperationID)
		if err != nil || !found || peek.AgentIdentity != token.Identity || peek.ResolvedRunID != token.Identity.RunID {
			return errors.Join(err, fmt.Errorf("directive admission requires its exact acquired actor"))
		}
		ownership, err = s.PrepareAgentTurnOwnershipTx(txctx, tx, req.Source, token)
		return err
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveExecutionAdmission{}, err
	}
	return runtimeagentcontrol.DirectiveExecutionAdmission{Operation: op, Event: event, Ownership: ownership, Acknowledged: true}, err
}

func (s *AgentPostgresOwner) loadAndAdmitDirectiveEvent(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, posture executionposture.Posture) (events.AdmittedEvent, error) {
	return loadAndAdmitDirectiveEvent(ctx, tx, s.events, op, posture)
}

func (s *AgentSQLiteOwner) loadAndAdmitDirectiveEvent(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, posture executionposture.Posture) (events.AdmittedEvent, error) {
	return loadAndAdmitDirectiveEvent(ctx, tx, s.events, op, posture)
}

func loadAndAdmitDirectiveEvent(ctx context.Context, tx *sql.Tx, owner DirectiveEventCommitter, op runtimeagentcontrol.DirectiveOperation, posture executionposture.Posture) (events.AdmittedEvent, error) {
	if owner == nil {
		return events.AdmittedEvent{}, fmt.Errorf("directive event owner is required")
	}
	admitted, found, err := owner.LoadDirectiveEventTx(ctx, tx, op.DirectiveEventID)
	if err != nil {
		return events.AdmittedEvent{}, err
	}
	if !found {
		return events.AdmittedEvent{}, fmt.Errorf("directive event %s not found", op.DirectiveEventID)
	}
	event := admitted.Event()
	if event.ID() != op.DirectiveEventID || event.RunID() != op.ResolvedRunID || event.Type() != events.EventTypePlatformAgentDirective {
		return events.AdmittedEvent{}, fmt.Errorf("directive event identity conflicts with operation %s", op.OperationID)
	}
	if err := posture.Admit(event.ExecutionMode(), "prepared directive execution"); err != nil {
		return events.AdmittedEvent{}, err
	}
	return admitted, nil
}

func normalizeDirectiveLease(lease time.Duration) time.Duration {
	if lease <= 0 {
		return 2 * time.Minute
	}
	return lease
}

func requireDirectiveTransition(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 {
		return runtimeagentcontrol.ErrDirectiveTransitionConflict
	}
	return nil
}

func (s *AgentPostgresOwner) RenewDirectiveExecutionLease(ctx context.Context, operationID, ownerID string, now time.Time, lease time.Duration) error {
	_, err := s.runDirectiveMutation(ctx, mutationprotocol.RevisionOnly, func(sqlCtx context.Context, tx *sql.Tx, _ *mutationprotocol.Attempt) error {
		if _, err := requireActivePostgresDirectiveOperation(sqlCtx, tx, operationID); err != nil {
			return err
		}
		res, err := tx.ExecContext(sqlCtx, `UPDATE agent_directive_operations SET execution_lease_expires_at = $4, updated_at = $3 WHERE operation_id = $1::uuid AND execution_owner_id = $2 AND state = 'executing'`, operationID, ownerID, now.UTC(), now.Add(normalizeDirectiveLease(lease)).UTC())
		return requireDirectiveTransition(res, err)
	})
	return err
}

func (s *AgentSQLiteOwner) RenewDirectiveExecutionLease(ctx context.Context, operationID, ownerID string, now time.Time, lease time.Duration) error {
	_, err := s.runDirectiveMutation(ctx, "sqlite renew directive execution lease", mutationprotocol.RevisionOnly, func(txctx context.Context, tx *sql.Tx, _ *mutationprotocol.Attempt) error {
		if _, err := requireActiveSQLiteDirectiveOperation(txctx, tx, operationID); err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET execution_lease_expires_at = ?, updated_at = ? WHERE operation_id = ? AND execution_owner_id = ? AND state = 'executing'`, now.Add(normalizeDirectiveLease(lease)).UTC(), now.UTC(), operationID, ownerID)
		return requireDirectiveTransition(res, err)
	})
	return err
}

func (s *AgentPostgresOwner) RecordDirectiveExecuted(ctx context.Context, operationID, ownerID string, response json.RawMessage, now time.Time) (runtimeagentcontrol.DirectiveOperation, error) {
	if !json.Valid(response) {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive response must be valid JSON")
	}
	op, acknowledged, err := s.transitionPostgresDirectiveOperation(ctx, operationID, func(txctx context.Context, tx *sql.Tx) error {
		if err := requireDirectiveTurnUncanceled(txctx, tx, true, operationID); err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'executed', response = $3::jsonb, executed_at = $4, execution_lease_expires_at = NULL, updated_at = $4 WHERE operation_id = $1::uuid AND execution_owner_id = $2 AND state = 'executing'`, operationID, ownerID, string(response), now.UTC())
		return requireDirectiveTransition(res, err)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	op.Acknowledged = true
	return op, err
}

func (s *AgentSQLiteOwner) RecordDirectiveExecuted(ctx context.Context, operationID, ownerID string, response json.RawMessage, now time.Time) (runtimeagentcontrol.DirectiveOperation, error) {
	if !json.Valid(response) {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive response must be valid JSON")
	}
	op, acknowledged, err := s.transitionSQLiteDirectiveOperation(ctx, operationID, func(txctx context.Context, tx *sql.Tx) error {
		if err := requireDirectiveTurnUncanceled(txctx, tx, false, operationID); err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'executed', response = ?, executed_at = ?, execution_lease_expires_at = NULL, updated_at = ? WHERE operation_id = ? AND execution_owner_id = ? AND state = 'executing'`, string(response), now.UTC(), now.UTC(), operationID, ownerID)
		return requireDirectiveTransition(res, err)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	op.Acknowledged = true
	return op, err
}

func (s *AgentPostgresOwner) FinalizeDirectiveSuccess(ctx context.Context, operationID string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		op, err := requireActivePostgresDirectiveOperation(txctx, tx, operationID)
		if err != nil {
			return err
		}
		if op.State != runtimeagentcontrol.DirectiveOperationExecuted && op.State != runtimeagentcontrol.DirectiveOperationSucceeded {
			return runtimeagentcontrol.ErrorForDirectiveOperation(op)
		}
		if op.State == runtimeagentcontrol.DirectiveOperationSucceeded {
			out = op
			return storePostgresDirectiveProjection(txctx, tx, op, op.CompletedAt, op.ExpiresAt)
		}
		if err := s.pipeline.TerminalizePipelineObligationTx(txctx, attempt, op.DirectiveEventID, runtimepipelineobligation.Acknowledged("processed"), now); err != nil {
			return err
		}
		expires := now.Add(normalizeDirectiveTTL(ttl)).UTC()
		if err := storePostgresDirectiveProjection(txctx, tx, op, now, expires); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'succeeded', completed_at = $2, updated_at = $2, expires_at = $3 WHERE operation_id = $1::uuid AND state = 'executed'`, op.OperationID, now.UTC(), expires); err != nil {
			return err
		}
		out = succeededDirective(op, now, expires)
		return recordDirectiveAuthorActivity(txctx, attempt, out, out.UpdatedAt, nil)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	out.Acknowledged = true
	return out, err
}

func (s *AgentSQLiteOwner) FinalizeDirectiveSuccess(ctx context.Context, operationID string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, "sqlite finalize directive success", mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		op, err := requireActiveSQLiteDirectiveOperation(txctx, tx, operationID)
		if err != nil {
			return err
		}
		if op.State != runtimeagentcontrol.DirectiveOperationExecuted && op.State != runtimeagentcontrol.DirectiveOperationSucceeded {
			return runtimeagentcontrol.ErrorForDirectiveOperation(op)
		}
		if op.State == runtimeagentcontrol.DirectiveOperationSucceeded {
			out = op
			return storeSQLiteDirectiveProjectionTx(txctx, tx, op, op.CompletedAt, op.ExpiresAt)
		}
		if err := s.pipeline.TerminalizePipelineObligationTx(txctx, attempt, op.DirectiveEventID, runtimepipelineobligation.Acknowledged("processed"), now); err != nil {
			return err
		}
		expires := now.Add(normalizeDirectiveTTL(ttl)).UTC()
		if err := storeSQLiteDirectiveProjectionTx(txctx, tx, op, now, expires); err != nil {
			return err
		}
		if _, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = 'succeeded', completed_at = ?, updated_at = ?, expires_at = ? WHERE operation_id = ? AND state = 'executed'`, now.UTC(), now.UTC(), expires, op.OperationID); err != nil {
			return err
		}
		out = succeededDirective(op, now, expires)
		return recordDirectiveAuthorActivity(txctx, attempt, out, out.UpdatedAt, nil)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	out.Acknowledged = true
	return out, err
}

func succeededDirective(op runtimeagentcontrol.DirectiveOperation, now, expires time.Time) runtimeagentcontrol.DirectiveOperation {
	op.State = runtimeagentcontrol.DirectiveOperationSucceeded
	op.CompletedAt = now.UTC()
	op.UpdatedAt = now.UTC()
	op.ExpiresAt = expires
	return op
}

func normalizeDirectiveTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return directiveOperationDefaultTTL
	}
	return ttl
}

func storePostgresDirectiveProjection(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, completed, expires time.Time) error {
	if op.IdempotencyKey == "" {
		return nil
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO api_idempotency (method, actor_kind, actor_id, idempotency_key, request_hash, resource_id, response, created_at, expires_at)
		VALUES ($1, 'bearer_token', $2, $3, $4, $5, $6::json, $7, $8)
		ON CONFLICT (method, actor_kind, actor_id, idempotency_key) DO UPDATE SET
			request_hash = EXCLUDED.request_hash,
			resource_id = EXCLUDED.resource_id, response = EXCLUDED.response, created_at = EXCLUDED.created_at, expires_at = EXCLUDED.expires_at
		WHERE $9 AND (api_idempotency.request_hash = EXCLUDED.request_hash OR api_idempotency.expires_at <= EXCLUDED.created_at)
	`, op.Method, op.ActorTokenID, op.IdempotencyKey, op.RequestHash, op.OperationID, string(op.Response), completed.UTC(), expires.UTC(), op.State == runtimeagentcontrol.DirectiveOperationExecuted)
	if err != nil {
		return fmt.Errorf("store directive API completion projection: %w", err)
	}
	return requireDirectiveProjection(res, op)
}

func storeSQLiteDirectiveProjectionTx(ctx context.Context, tx *sql.Tx, op runtimeagentcontrol.DirectiveOperation, completed, expires time.Time) error {
	if op.IdempotencyKey == "" {
		return nil
	}
	res, err := tx.ExecContext(ctx, `
		INSERT INTO api_idempotency (method, actor_kind, actor_id, idempotency_key, request_hash, resource_id, response, created_at, expires_at)
		VALUES (?, 'bearer_token', ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(method, actor_kind, actor_id, idempotency_key) DO UPDATE SET
			request_hash = excluded.request_hash,
			resource_id = excluded.resource_id, response = excluded.response, created_at = excluded.created_at, expires_at = excluded.expires_at
		WHERE ? AND (api_idempotency.request_hash = excluded.request_hash OR api_idempotency.expires_at <= excluded.created_at)
	`, op.Method, op.ActorTokenID, op.IdempotencyKey, op.RequestHash, op.OperationID, string(op.Response), completed.UTC(), expires.UTC(), op.State == runtimeagentcontrol.DirectiveOperationExecuted)
	if err != nil {
		return fmt.Errorf("store sqlite directive API completion projection: %w", err)
	}
	return requireDirectiveProjection(res, op)
}

func requireDirectiveProjection(res sql.Result, op runtimeagentcontrol.DirectiveOperation) error {
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows != 1 && !(rows == 0 && op.State == runtimeagentcontrol.DirectiveOperationSucceeded) {
		return fmt.Errorf("directive API completion projection request hash conflict")
	}
	return nil
}

func (s *AgentPostgresOwner) FinalizeDirectiveFailure(ctx context.Context, operationID, ownerID string, failure runtimefailures.Envelope, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	return s.finalizePostgresDirectiveFailure(ctx, operationID, ownerID, runtimeagentcontrol.DirectiveOperationExecuting, runtimeagentcontrol.DirectiveOperationFailed, failure, now, ttl)
}

func (s *AgentSQLiteOwner) FinalizeDirectiveFailure(ctx context.Context, operationID, ownerID string, failure runtimefailures.Envelope, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	return s.finalizeSQLiteDirectiveFailure(ctx, operationID, ownerID, runtimeagentcontrol.DirectiveOperationExecuting, runtimeagentcontrol.DirectiveOperationFailed, failure, now, ttl)
}

func (s *AgentPostgresOwner) finalizePostgresDirectiveFailure(ctx context.Context, operationID, ownerID string, from, to runtimeagentcontrol.DirectiveOperationState, failure runtimefailures.Envelope, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	failureRaw, err := runtimefailures.MarshalEnvelope(failure)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("validate directive operation failure: %w", err)
	}
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		op, err := requireActivePostgresDirectiveOperation(txctx, tx, operationID)
		if err != nil {
			return err
		}
		if op.State == to {
			if !sameDirectiveFailure(op.Failure, failureRaw) {
				return fmt.Errorf("directive operation %s terminal failure conflicts with persisted failure", operationID)
			}
			out = op
			return nil
		}
		if op.State != from || (ownerID != "" && op.ExecutionOwnerID != ownerID) {
			return runtimeagentcontrol.ErrorForDirectiveOperation(op)
		}
		if err := requireDirectiveTurnUncanceled(txctx, tx, true, operationID); err != nil {
			return err
		}
		if err := s.pipeline.TerminalizePipelineObligationTx(txctx, attempt, op.DirectiveEventID, runtimepipelineobligation.Terminal("", &failure), now); err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = $3, failure = $4::jsonb, execution_lease_expires_at = NULL, completed_at = $5, updated_at = $5, expires_at = $6 WHERE operation_id = $1::uuid AND state = $2`, operationID, string(from), string(to), string(failureRaw), now.UTC(), terminalDirectiveExpiry(to, now, ttl))
		if err := requireDirectiveTransition(res, err); err != nil {
			return err
		}
		op.State, op.Failure = to, runtimefailures.CloneEnvelope(&failure)
		op.ExecutionLeaseExpiresAt = time.Time{}
		op.CompletedAt, op.UpdatedAt = now.UTC(), now.UTC()
		if to == runtimeagentcontrol.DirectiveOperationFailed {
			op.ExpiresAt = now.Add(normalizeDirectiveTTL(ttl)).UTC()
		}
		out = op
		if err := recordDirectiveAuthorActivity(txctx, attempt, op, now, &failure); err != nil {
			return err
		}
		return nil
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	out.Acknowledged = true
	return out, err
}

func (s *AgentSQLiteOwner) finalizeSQLiteDirectiveFailure(ctx context.Context, operationID, ownerID string, from, to runtimeagentcontrol.DirectiveOperationState, failure runtimefailures.Envelope, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, error) {
	failureRaw, err := runtimefailures.MarshalEnvelope(failure)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("validate directive operation failure: %w", err)
	}
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, "sqlite finalize directive failure", mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		op, err := requireActiveSQLiteDirectiveOperation(txctx, tx, operationID)
		if err != nil {
			return err
		}
		if op.State == to {
			if !sameDirectiveFailure(op.Failure, failureRaw) {
				return fmt.Errorf("directive operation %s terminal failure conflicts with persisted failure", operationID)
			}
			out = op
			return nil
		}
		if op.State != from || (ownerID != "" && op.ExecutionOwnerID != ownerID) {
			return runtimeagentcontrol.ErrorForDirectiveOperation(op)
		}
		if err := requireDirectiveTurnUncanceled(txctx, tx, false, operationID); err != nil {
			return err
		}
		if err := s.pipeline.TerminalizePipelineObligationTx(txctx, attempt, op.DirectiveEventID, runtimepipelineobligation.Terminal("", &failure), now); err != nil {
			return err
		}
		res, err := tx.ExecContext(txctx, `UPDATE agent_directive_operations SET state = ?, failure = ?, execution_lease_expires_at = NULL, completed_at = ?, updated_at = ?, expires_at = ? WHERE operation_id = ? AND state = ?`, string(to), string(failureRaw), now.UTC(), now.UTC(), terminalDirectiveExpiry(to, now, ttl), operationID, string(from))
		if err := requireDirectiveTransition(res, err); err != nil {
			return err
		}
		op.State, op.Failure = to, runtimefailures.CloneEnvelope(&failure)
		op.ExecutionLeaseExpiresAt = time.Time{}
		op.CompletedAt, op.UpdatedAt = now.UTC(), now.UTC()
		if to == runtimeagentcontrol.DirectiveOperationFailed {
			op.ExpiresAt = now.Add(normalizeDirectiveTTL(ttl)).UTC()
		}
		out = op
		if err := recordDirectiveAuthorActivity(txctx, attempt, op, now, &failure); err != nil {
			return err
		}
		return nil
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	out.Acknowledged = true
	return out, err
}

func terminalDirectiveExpiry(state runtimeagentcontrol.DirectiveOperationState, now time.Time, ttl time.Duration) any {
	if state != runtimeagentcontrol.DirectiveOperationFailed && state != runtimeagentcontrol.DirectiveOperationSucceeded && state != runtimeagentcontrol.DirectiveOperationCanceled {
		return nil
	}
	return now.Add(normalizeDirectiveTTL(ttl)).UTC()
}

func sameDirectiveFailure(existing *runtimefailures.Envelope, expected []byte) bool {
	if existing == nil {
		return false
	}
	raw, err := runtimefailures.MarshalEnvelope(*existing)
	return err == nil && bytes.Equal(raw, expected)
}

func (s *AgentPostgresOwner) LoadDirectiveOperation(ctx context.Context, operationID string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return loadPostgresDirectiveOperationByID(ctx, s.backend, operationID, false)
}

func (s *AgentSQLiteOwner) LoadDirectiveOperation(ctx context.Context, operationID string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return loadSQLiteDirectiveOperationByID(ctx, s.backend, operationID)
}

func (s *AgentPostgresOwner) LoadDirectiveOperationByKey(ctx context.Context, method, actorTokenID, idempotencyKey string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return loadPostgresDirectiveOperationByKey(ctx, s.backend, strings.TrimSpace(method), strings.TrimSpace(actorTokenID), strings.TrimSpace(idempotencyKey))
}

func (s *AgentSQLiteOwner) LoadDirectiveOperationByKey(ctx context.Context, method, actorTokenID, idempotencyKey string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return loadSQLiteDirectiveOperationByKey(ctx, s.backend, strings.TrimSpace(method), strings.TrimSpace(actorTokenID), strings.TrimSpace(idempotencyKey))
}

func (s *AgentPostgresOwner) transitionPostgresDirectiveOperation(ctx context.Context, operationID string, transition func(context.Context, *sql.Tx) error) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return s.transitionPostgresDirectiveOperationWithPrefix(ctx, operationID, transition, nil)
}

func (s *AgentPostgresOwner) transitionPostgresDirectiveOperationWithPrefix(ctx context.Context, operationID string, transition func(context.Context, *sql.Tx) error, prefix func(context.Context, *sql.Tx) error) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		if prefix != nil {
			if err := prefix(txctx, tx); err != nil {
				return err
			}
		}
		if _, err := requireActivePostgresDirectiveOperation(txctx, tx, operationID); err != nil {
			return err
		}
		if err := transition(txctx, tx); err != nil {
			if errors.Is(err, runtimeagentcontrol.ErrDirectiveTransitionConflict) {
				op, ok, loadErr := loadPostgresDirectiveOperationByID(txctx, tx, operationID, false)
				if loadErr != nil {
					return loadErr
				}
				if ok {
					return runtimeagentcontrol.ErrorForDirectiveOperation(op)
				}
			}
			return err
		}
		var ok bool
		var err error
		out, ok, err = loadPostgresDirectiveOperationByID(txctx, tx, operationID, false)
		if err == nil && !ok {
			err = fmt.Errorf("directive operation not found")
		}
		if err != nil {
			return err
		}
		return recordDirectiveAuthorActivity(txctx, attempt, out, out.UpdatedAt, out.Failure)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, false, err
	}
	return out, true, err
}

func (s *AgentSQLiteOwner) transitionSQLiteDirectiveOperation(ctx context.Context, operationID string, transition func(context.Context, *sql.Tx) error) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return s.transitionSQLiteDirectiveOperationWithPrefix(ctx, operationID, transition, nil)
}

func (s *AgentSQLiteOwner) transitionSQLiteDirectiveOperationWithPrefix(ctx context.Context, operationID string, transition func(context.Context, *sql.Tx) error, prefix func(context.Context, *sql.Tx) error) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	var out runtimeagentcontrol.DirectiveOperation
	acknowledged, err := s.runDirectiveMutation(ctx, "sqlite transition directive operation", mutationprotocol.Story, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		out = runtimeagentcontrol.DirectiveOperation{}
		if prefix != nil {
			if err := prefix(txctx, tx); err != nil {
				return err
			}
		}
		if _, err := requireActiveSQLiteDirectiveOperation(txctx, tx, operationID); err != nil {
			return err
		}
		if err := transition(txctx, tx); err != nil {
			if errors.Is(err, runtimeagentcontrol.ErrDirectiveTransitionConflict) {
				op, ok, loadErr := loadSQLiteDirectiveOperationByID(txctx, tx, operationID)
				if loadErr != nil {
					return loadErr
				}
				if ok {
					return runtimeagentcontrol.ErrorForDirectiveOperation(op)
				}
			}
			return err
		}
		var ok bool
		var err error
		out, ok, err = loadSQLiteDirectiveOperationByID(txctx, tx, operationID)
		if err == nil && !ok {
			err = fmt.Errorf("directive operation not found")
		}
		if err != nil {
			return err
		}
		return recordDirectiveAuthorActivity(txctx, attempt, out, out.UpdatedAt, out.Failure)
	})
	if !acknowledged {
		return runtimeagentcontrol.DirectiveOperation{}, false, err
	}
	return out, true, err
}

func recordDirectiveAuthorActivity(ctx context.Context, story runtimeauthoractivity.Mutation, op runtimeagentcontrol.DirectiveOperation, occurredAt time.Time, failure *runtimefailures.Envelope) error {
	if story == nil {
		return fmt.Errorf("directive author activity mutation is required")
	}
	transition := ""
	switch op.State {
	case runtimeagentcontrol.DirectiveOperationPrepared:
		transition = "received"
	case runtimeagentcontrol.DirectiveOperationExecuting:
		transition = "in_flight"
	case runtimeagentcontrol.DirectiveOperationSucceeded:
		transition = "completed"
	case runtimeagentcontrol.DirectiveOperationFailed:
		transition = "failed"
	case runtimeagentcontrol.DirectiveOperationIndeterminate:
		transition = "outcome_uncertain"
	case runtimeagentcontrol.DirectiveOperationCanceled:
		transition = "canceled"
	case runtimeagentcontrol.DirectiveOperationExecuted:
		return nil
	default:
		return fmt.Errorf("directive operation state %q has no author activity disposition", op.State)
	}
	if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}
	return story.Record(ctx, runtimeauthoractivity.Draft{
		Kind: runtimeauthoractivity.KindDirectiveLifecycle, Transition: transition,
		SourceOwner: "agent_directive_operations", SourceIdentity: op.OperationID + ":" + string(op.State),
		DedupKey: "directive:" + op.OperationID + ":" + string(op.State), OccurredAt: occurredAt.UTC(),
		RunID: op.ResolvedRunID, AgentID: op.AgentID(), Failure: failure,
		Projection: runtimeauthoractivity.Projection{
			SubjectType: "agent", SubjectID: op.AgentID(), Method: op.Method, Source: op.Source,
			ReasonCode: string(op.CancellationReason),
		},
	})
}

func (s *AgentPostgresOwner) ReconcileDirectiveOperations(ctx context.Context, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperationReconcileResult, error) {
	root, present, err := correlation.RootAdmissionFromContext(ctx)
	if err != nil || !present {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, errors.Join(err, errors.New("directive reconciliation requires its admitted source root"))
	}
	rows, err := s.backend.QueryContext(ctx, `
		SELECT o.operation_id::text
		FROM agent_directive_operations o
		JOIN runs run ON run.run_id = o.resolved_run_id
		WHERE run.status IN (`+runLifecycleActiveStateSQLValues+`)
		  AND run.bundle_hash = $2 AND run.source_root_directory = $3
		  AND (o.state IN ('executed', 'succeeded') OR (o.state = 'executing' AND o.execution_lease_expires_at <= $1) OR (o.state = 'prepared' AND o.idempotency_key IS NULL) OR (o.state IN ('succeeded', 'failed', 'canceled') AND o.expires_at <= $1))
		ORDER BY o.created_at
	`, now.UTC(), root.BundleHash(), root.Reference().RootDirectory)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, err
	}
	ids, err := collectDirectiveOperationIDs(rows)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, err
	}
	return s.reconcilePostgresDirectiveOperationIDs(ctx, ids, now, ttl)
}

func (s *AgentPostgresOwner) ReconcileDirectiveOperation(ctx context.Context, operationID string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	if _, err := s.reconcilePostgresDirectiveOperationIDs(ctx, []string{strings.TrimSpace(operationID)}, now, ttl); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, err
	}
	return s.LoadDirectiveOperation(ctx, operationID)
}

func (s *AgentSQLiteOwner) ReconcileDirectiveOperations(ctx context.Context, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperationReconcileResult, error) {
	root, present, err := correlation.RootAdmissionFromContext(ctx)
	if err != nil || !present {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, errors.Join(err, errors.New("directive reconciliation requires its admitted source root"))
	}
	rows, err := s.backend.QueryContext(ctx, `
		SELECT o.operation_id
		FROM agent_directive_operations o
		JOIN runs run ON run.run_id = o.resolved_run_id
		WHERE run.status IN (`+runLifecycleActiveStateSQLValues+`)
		  AND run.bundle_hash = ? AND run.source_root_directory = ?
		  AND (o.state IN ('executed', 'succeeded') OR (o.state = 'executing' AND o.execution_lease_expires_at <= ?) OR (o.state = 'prepared' AND o.idempotency_key IS NULL) OR (o.state IN ('succeeded', 'failed', 'canceled') AND o.expires_at <= ?))
		ORDER BY o.created_at
	`, root.BundleHash(), root.Reference().RootDirectory, now.UTC(), now.UTC())
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, err
	}
	ids, err := collectDirectiveOperationIDs(rows)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperationReconcileResult{}, err
	}
	return s.reconcileSQLiteDirectiveOperationIDs(ctx, ids, now, ttl)
}

func (s *AgentSQLiteOwner) ReconcileDirectiveOperation(ctx context.Context, operationID string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	if _, err := s.reconcileSQLiteDirectiveOperationIDs(ctx, []string{strings.TrimSpace(operationID)}, now, ttl); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, err
	}
	return s.LoadDirectiveOperation(ctx, operationID)
}

func collectDirectiveOperationIDs(rows *sql.Rows) ([]string, error) {
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *AgentPostgresOwner) reconcilePostgresDirectiveOperationIDs(ctx context.Context, ids []string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperationReconcileResult, error) {
	var out runtimeagentcontrol.DirectiveOperationReconcileResult
	for _, id := range ids {
		op, ok, err := s.LoadDirectiveOperation(ctx, id)
		if err != nil || !ok {
			if err != nil {
				return out, err
			}
			continue
		}
		switch {
		case (op.State == runtimeagentcontrol.DirectiveOperationSucceeded || op.State == runtimeagentcontrol.DirectiveOperationFailed || op.State == runtimeagentcontrol.DirectiveOperationCanceled) && !op.ExpiresAt.IsZero() && !op.ExpiresAt.After(now):
			result := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (int64, error) {
				var deleted int64
				err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
					res, err := tx.ExecContext(txctx, `DELETE FROM agent_directive_operations o WHERE o.operation_id = $1::uuid AND o.state IN ('succeeded', 'failed', 'canceled') AND o.expires_at <= $2 AND EXISTS (SELECT 1 FROM runs run WHERE run.run_id = o.resolved_run_id AND run.status IN (`+runLifecycleActiveStateSQLValues+`))`, id, now.UTC())
					if err != nil {
						return err
					}
					deleted, err = res.RowsAffected()
					return err
				})
				return deleted, err
			})
			if deleted, ok := result.Value(); ok {
				out.Deleted += int(deleted)
			}
			if err := result.Err(); err != nil {
				return out, err
			}
		case op.State == runtimeagentcontrol.DirectiveOperationExecuted || op.State == runtimeagentcontrol.DirectiveOperationSucceeded:
			finalized, err := s.FinalizeDirectiveSuccess(ctx, id, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			if op.State == runtimeagentcontrol.DirectiveOperationExecuted {
				out.Finalized++
			} else {
				out.Repaired++
			}
		case op.State == runtimeagentcontrol.DirectiveOperationExecuting && !op.ExecutionLeaseExpiresAt.After(now):
			failure := runtimeagentcontrol.DirectiveExecutionLeaseExpiredFailure()
			finalized, err := s.finalizePostgresDirectiveFailure(ctx, id, op.ExecutionOwnerID, runtimeagentcontrol.DirectiveOperationExecuting, runtimeagentcontrol.DirectiveOperationIndeterminate, failure, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			out.Indeterminate++
		case op.State == runtimeagentcontrol.DirectiveOperationPrepared && op.IdempotencyKey == "":
			failure := runtimeagentcontrol.DirectiveExecutionNotAdmittedFailure()
			finalized, err := s.finalizePostgresDirectiveFailure(ctx, id, "", runtimeagentcontrol.DirectiveOperationPrepared, runtimeagentcontrol.DirectiveOperationFailed, failure, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			out.Failed++
		}
	}
	return out, nil
}

func (s *AgentSQLiteOwner) reconcileSQLiteDirectiveOperationIDs(ctx context.Context, ids []string, now time.Time, ttl time.Duration) (runtimeagentcontrol.DirectiveOperationReconcileResult, error) {
	var out runtimeagentcontrol.DirectiveOperationReconcileResult
	for _, id := range ids {
		op, ok, err := s.LoadDirectiveOperation(ctx, id)
		if err != nil || !ok {
			if err != nil {
				return out, err
			}
			continue
		}
		switch {
		case (op.State == runtimeagentcontrol.DirectiveOperationSucceeded || op.State == runtimeagentcontrol.DirectiveOperationFailed || op.State == runtimeagentcontrol.DirectiveOperationCanceled) && !op.ExpiresAt.IsZero() && !op.ExpiresAt.After(now):
			result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite delete expired directive operation", mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (int64, error) {
				var deleted int64
				err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
					res, err := tx.ExecContext(txctx, `DELETE FROM agent_directive_operations AS o WHERE o.operation_id = ? AND o.state IN ('succeeded', 'failed', 'canceled') AND o.expires_at <= ? AND EXISTS (SELECT 1 FROM runs run WHERE run.run_id = o.resolved_run_id AND run.status IN (`+runLifecycleActiveStateSQLValues+`))`, id, now.UTC())
					if err != nil {
						return err
					}
					deleted, err = res.RowsAffected()
					return err
				})
				return deleted, err
			})
			if deleted, ok := result.Value(); ok {
				out.Deleted += int(deleted)
			}
			if err := result.Err(); err != nil {
				return out, err
			}
		case op.State == runtimeagentcontrol.DirectiveOperationExecuted || op.State == runtimeagentcontrol.DirectiveOperationSucceeded:
			finalized, err := s.FinalizeDirectiveSuccess(ctx, id, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			if op.State == runtimeagentcontrol.DirectiveOperationExecuted {
				out.Finalized++
			} else {
				out.Repaired++
			}
		case op.State == runtimeagentcontrol.DirectiveOperationExecuting && !op.ExecutionLeaseExpiresAt.After(now):
			failure := runtimeagentcontrol.DirectiveExecutionLeaseExpiredFailure()
			finalized, err := s.finalizeSQLiteDirectiveFailure(ctx, id, op.ExecutionOwnerID, runtimeagentcontrol.DirectiveOperationExecuting, runtimeagentcontrol.DirectiveOperationIndeterminate, failure, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			out.Indeterminate++
		case op.State == runtimeagentcontrol.DirectiveOperationPrepared && op.IdempotencyKey == "":
			failure := runtimeagentcontrol.DirectiveExecutionNotAdmittedFailure()
			finalized, err := s.finalizeSQLiteDirectiveFailure(ctx, id, "", runtimeagentcontrol.DirectiveOperationPrepared, runtimeagentcontrol.DirectiveOperationFailed, failure, now, ttl)
			if !finalized.Acknowledged {
				return out, err
			}
			out.Failed++
		}
	}
	return out, nil
}

func purgeExpiredPostgresDirectiveOperations(ctx context.Context, tx *sql.Tx, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		DELETE FROM agent_directive_operations o
		WHERE o.state IN ('succeeded', 'failed', 'canceled')
		  AND o.expires_at <= $1
		  AND EXISTS (
			SELECT 1 FROM runs run
			WHERE run.run_id = o.resolved_run_id
			  AND run.status IN (`+runLifecycleActiveStateSQLValues+`)
		  )
	`, now.UTC())
	return err
}

func purgeExpiredSQLiteDirectiveOperationsTx(ctx context.Context, tx *sql.Tx, now time.Time) error {
	_, err := tx.ExecContext(ctx, `
		DELETE FROM agent_directive_operations
		WHERE state IN ('succeeded', 'failed', 'canceled')
		  AND expires_at <= ?
		  AND EXISTS (
			SELECT 1 FROM runs run
			WHERE run.run_id = agent_directive_operations.resolved_run_id
			  AND run.status IN (`+runLifecycleActiveStateSQLValues+`)
		  )
	`, now.UTC())
	return err
}

func loadPostgresDirectiveOperationByKey(ctx context.Context, q rowQueryer, method, actor, key string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return scanDirectiveOperation(q.QueryRowContext(ctx, postgresDirectiveOperationSelect+` WHERE method = $1 AND actor_token_id = $2 AND idempotency_key = $3`, method, actor, key))
}

func loadPostgresDirectiveOperationByID(ctx context.Context, q rowQueryer, id string, forUpdate bool) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	suffix := ""
	if forUpdate {
		suffix = " FOR UPDATE"
	}
	return scanDirectiveOperation(q.QueryRowContext(ctx, postgresDirectiveOperationSelect+` WHERE operation_id = $1::uuid`+suffix, id))
}

func loadSQLiteDirectiveOperationByKey(ctx context.Context, q rowQueryer, method, actor, key string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return scanDirectiveOperation(q.QueryRowContext(ctx, sqliteDirectiveOperationSelect+` WHERE method = ? AND actor_token_id = ? AND idempotency_key = ?`, method, actor, key))
}

func loadSQLiteDirectiveOperationByID(ctx context.Context, q rowQueryer, id string) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	return scanDirectiveOperation(q.QueryRowContext(ctx, sqliteDirectiveOperationSelect+` WHERE operation_id = ?`, id))
}

func requireActivePostgresDirectiveOperation(ctx context.Context, tx *sql.Tx, operationID string) (runtimeagentcontrol.DirectiveOperation, error) {
	op, ok, err := loadPostgresDirectiveOperationByID(ctx, tx, operationID, false)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	if !ok {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation not found")
	}
	if err := storerunstate.RequirePostgresActiveTx(ctx, tx, op.ResolvedRunID); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	locked, ok, err := loadPostgresDirectiveOperationByID(ctx, tx, operationID, true)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	if !ok || locked.ResolvedRunID != op.ResolvedRunID {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation identity changed while acquiring run admission")
	}
	return locked, nil
}

func requireActiveSQLiteDirectiveOperation(ctx context.Context, tx *sql.Tx, operationID string) (runtimeagentcontrol.DirectiveOperation, error) {
	op, ok, err := loadSQLiteDirectiveOperationByID(ctx, tx, operationID)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	if !ok {
		return runtimeagentcontrol.DirectiveOperation{}, fmt.Errorf("directive operation not found")
	}
	if err := storerunstate.RequireSQLiteActiveTx(ctx, tx, op.ResolvedRunID); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, err
	}
	return op, nil
}

const postgresDirectiveOperationSelect = `SELECT operation_id::text, method, actor_token_id, COALESCE(idempotency_key, ''), request_hash, agent_id, agent_name_owner, agent_name_source, agent_route_presence, flow_scope_key, flow_instance_id, flow_instance, directive_text, COALESCE(requested_run_id::text, ''), resolved_run_id::text, run_id_resolution, source, COALESCE(operator_id, ''), directive_event_id::text, state, COALESCE(execution_owner_id, ''), execution_lease_expires_at, response, failure, execution_admitted_at, executed_at, completed_at, created_at, updated_at, expires_at, cancellation_reason FROM agent_directive_operations`

const sqliteDirectiveOperationSelect = `SELECT operation_id, method, actor_token_id, COALESCE(idempotency_key, ''), request_hash, agent_id, agent_name_owner, agent_name_source, agent_route_presence, flow_scope_key, flow_instance_id, flow_instance, directive_text, COALESCE(requested_run_id, ''), resolved_run_id, run_id_resolution, source, COALESCE(operator_id, ''), directive_event_id, state, COALESCE(execution_owner_id, ''), execution_lease_expires_at, response, failure, execution_admitted_at, executed_at, completed_at, created_at, updated_at, expires_at, cancellation_reason FROM agent_directive_operations`

type directiveOperationRow interface {
	Scan(...any) error
}

func scanDirectiveOperation(row directiveOperationRow) (runtimeagentcontrol.DirectiveOperation, bool, error) {
	var op runtimeagentcontrol.DirectiveOperation
	var state string
	var cancellation sql.NullString
	var agentID, nameOwner, nameSource, routePresence, flowScopeKey, flowInstanceID, flowInstance string
	var leaseRaw, responseRaw, failureRaw, admittedRaw, executedRaw, completedRaw, createdRaw, updatedRaw, expiresRaw any
	err := row.Scan(
		&op.OperationID, &op.Method, &op.ActorTokenID, &op.IdempotencyKey, &op.RequestHash,
		&agentID, &nameOwner, &nameSource, &routePresence, &flowScopeKey, &flowInstanceID, &flowInstance,
		&op.Directive, &op.RequestedRunID, &op.ResolvedRunID, &op.RunIDResolution, &op.Source, &op.OperatorID,
		&op.DirectiveEventID, &state, &op.ExecutionOwnerID, &leaseRaw, &responseRaw, &failureRaw,
		&admittedRaw, &executedRaw, &completedRaw, &createdRaw, &updatedRaw, &expiresRaw, &cancellation,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return runtimeagentcontrol.DirectiveOperation{}, false, nil
	}
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, fmt.Errorf("scan directive operation: %w", err)
	}
	op.AgentIdentity, err = IdentityFromColumns(
		op.ResolvedRunID, agentID, nameOwner, nameSource, routePresence, flowScopeKey, flowInstanceID, flowInstance,
	)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, fmt.Errorf("scan directive operation agent identity: %w", err)
	}
	op.State = runtimeagentcontrol.DirectiveOperationState(state)
	op.CancellationReason = deliverylifecycle.CancellationReason(cancellation.String)
	op.Response = jsonRawMessageValue(responseRaw)
	op.Failure, err = decodeStoredFailure(failureRaw)
	if err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, fmt.Errorf("decode directive operation failure: %w", err)
	}
	timestamps := []struct {
		raw    any
		target *time.Time
	}{
		{leaseRaw, &op.ExecutionLeaseExpiresAt},
		{admittedRaw, &op.ExecutionAdmittedAt},
		{executedRaw, &op.ExecutedAt},
		{completedRaw, &op.CompletedAt},
		{createdRaw, &op.CreatedAt},
		{updatedRaw, &op.UpdatedAt},
		{expiresRaw, &op.ExpiresAt},
	}
	for _, timestamp := range timestamps {
		if at, ok, parseErr := sqliteTimeValue(timestamp.raw); parseErr != nil {
			return runtimeagentcontrol.DirectiveOperation{}, false, parseErr
		} else if ok {
			*timestamp.target = at
		}
	}
	op = op.Normalized()
	if err := runtimeagentcontrol.ValidateDirectiveOperationEvidence(op); err != nil {
		return runtimeagentcontrol.DirectiveOperation{}, false, err
	}
	return op, true, nil
}

func nullableString(value string) any {
	if value = strings.TrimSpace(value); value != "" {
		return value
	}
	return nil
}
