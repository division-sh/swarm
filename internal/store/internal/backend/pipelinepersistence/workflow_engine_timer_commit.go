package pipelinepersistence

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/core/timeridentity"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	privaterunforkrevision "github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
)

// Keep the prepared command intact for publication and transaction retries.
// Only the successful write supplies the clock for a new stage arm.
func armStageEntryTimers(ctx context.Context, tx *sql.Tx, postgres bool, plan runtimepipeline.WorkflowLifecycleMutationPlan) (runtimepipeline.WorkflowLifecycleMutationPlan, error) {
	var entered time.Time
	for i, mutation := range plan.Timers {
		if !mutation.ArmOnEntry {
			continue
		}
		if entered.IsZero() {
			plan.Timers = slices.Clone(plan.Timers)
			entered = time.Now().UTC().Truncate(time.Microsecond)
		}
		arm := mutation.Activation
		delay := arm.FireAt.Sub(arm.CreatedAt)
		stored, found, err := loadWorkflowEngineTimerActivation(ctx, tx, postgres, arm.Ref)
		if err != nil {
			return plan, err
		}
		arm.CreatedAt = entered
		if found {
			// Replay checks the original delay and all other immutable facts below.
			arm.CreatedAt = stored.CreatedAt
		}
		arm.FireAt = arm.CreatedAt.Add(delay)
		plan.Timers[i].Activation = arm
	}
	return plan, nil
}

func commitWorkflowEngineTimerMutation(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	postgres bool,
	mutation runtimepipeline.WorkflowTimerMutation,
) (timeridentity.WorkflowTimerActivationRef, bool, error) {
	activation := mutation.Activation.Canonical()
	if err := mutation.Validate(activation.RunID, activation.Route, activation.EntityID); err != nil {
		return timeridentity.WorkflowTimerActivationRef{}, false, err
	}
	if mutation.CancelCause == runtimepipeline.WorkflowTimerCancelCauseRuleRemoved && activation.SourceTimerID == "" {
		return timeridentity.WorkflowTimerActivationRef{}, false, fmt.Errorf("ordinary rule removal requires its admitted bundle switch")
	}
	var changed bool
	err := attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) (err error) {
		switch mutation.Kind {
		case runtimepipeline.WorkflowTimerMutationInsert:
			changed, err = insertWorkflowEngineTimerActivation(ctx, tx, postgres, attempt, activation)
		case runtimepipeline.WorkflowTimerMutationCancel:
			changed, err = cancelWorkflowEngineTimerActivation(ctx, tx, postgres, attempt, activation, mutation.CancelCause, mutation.CancelledAt)
		default:
			err = fmt.Errorf("workflow timer mutation kind %q is unsupported", mutation.Kind)
		}
		return err
	})
	return activation.Ref, changed, err
}

type workflowTimerFactSink interface {
	AddFact(string, privaterunforkrevision.Family, string) error
}

func insertWorkflowEngineTimerActivation(ctx context.Context, tx *sql.Tx, postgres bool, facts workflowTimerFactSink, activation runtimepipeline.WorkflowTimerActivation) (bool, error) {
	var (
		result sql.Result
		err    error
		rows   int64
	)
	storedRunID, storedTimerID := activation.RunID, activation.Ref.ActivationID
	interval := ""
	if activation.Recurring {
		interval = activation.RecurrenceInterval.String()
	}
	routingSource, err := json.Marshal(activation.RoutingSource)
	if err != nil {
		return false, fmt.Errorf("encode workflow engine timer routing source: %w", err)
	}
	if postgres {
		err = tx.QueryRowContext(ctx, `
			INSERT INTO timers (
				timer_id, run_id, timer_name, entity_id, flow_scope_key, flow_instance_id,
				flow_instance, fire_event, fire_payload, routing_source, execution_mode,
				fire_at, recurring, recurrence_interval, owner_node, owner_agent, owner_kind, task_type,
				status, created_at, source_timer_id, forked_from_run_id, forked_from_event_id,
				reconstruction_owner, forked_from_point_kind, forked_from_point_revision, source_armed_at
			)
		VALUES ($1::uuid, $2::uuid, $3, $4::uuid, $5, $6, $7, $8, $9::jsonb, $10::jsonb, $11, $12, $13, NULLIF($14, ''),
		        NULL, $15, 'system', 'workflow_timer', 'active', $16, NULLIF($17, '')::uuid,
		        NULLIF($18, '')::uuid, NULLIF($19, '')::uuid, NULLIF($20, ''), NULLIF($21, ''), NULLIF($22, 0), $23)
			ON CONFLICT(timer_id) DO NOTHING
			RETURNING CAST(run_id AS TEXT), CAST(timer_id AS TEXT)
		`, activation.Ref.ActivationID, activation.RunID, activation.Ref.TaskID(), activation.EntityID,
			activation.Route.ScopeKey, activation.Route.InstanceID, activation.Route.InstancePath,
			activation.EventType, string(activation.Payload), string(routingSource), activation.ExecutionMode, activation.FireAt,
			activation.Recurring, interval, activation.OwnerAgent, activation.CreatedAt, activation.SourceTimerID,
			activation.ForkedFromRunID, activation.ForkedFromEventID, activation.ReconstructionOwner,
			activation.ForkedFromPointKind, activation.ForkedFromPointRevision, nullableWorkflowTimerSourceArmedAt(activation.SourceArmedAt)).Scan(&storedRunID, &storedTimerID)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		} else if err == nil {
			rows = 1
		}
	} else {
		result, err = tx.ExecContext(ctx, `
			INSERT INTO timers (
				timer_id, run_id, timer_name, entity_id, flow_scope_key, flow_instance_id,
				flow_instance, fire_event, fire_payload, routing_source, execution_mode,
				fire_at, recurring, recurrence_interval, owner_node, owner_agent, owner_kind, task_type,
				status, created_at, source_timer_id, forked_from_run_id, forked_from_event_id,
				reconstruction_owner, forked_from_point_kind, forked_from_point_revision, source_armed_at
			)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULLIF(?, ''), NULL, ?, 'system', 'workflow_timer', 'active', ?,
			        NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, 0), ?)
			ON CONFLICT(timer_id) DO NOTHING
		`, activation.Ref.ActivationID, activation.RunID, activation.Ref.TaskID(), activation.EntityID,
			activation.Route.ScopeKey, activation.Route.InstanceID, activation.Route.InstancePath,
			activation.EventType, string(activation.Payload), string(routingSource), activation.ExecutionMode, activation.FireAt,
			activation.Recurring, interval, activation.OwnerAgent, activation.CreatedAt, activation.SourceTimerID,
			activation.ForkedFromRunID, activation.ForkedFromEventID, activation.ReconstructionOwner,
			activation.ForkedFromPointKind, activation.ForkedFromPointRevision, nullableWorkflowTimerSourceArmedAt(activation.SourceArmedAt))
		if err == nil {
			rows, err = result.RowsAffected()
		}
	}
	if err != nil {
		return false, fmt.Errorf("insert workflow engine timer activation: %w", err)
	}
	persisted, found, err := loadWorkflowEngineTimerActivation(ctx, tx, postgres, activation.Ref)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("workflow timer activation %s disappeared after insert", activation.Ref.ActivationID)
	}
	if err := persisted.ValidateCauseReplay(activation); err != nil {
		return false, err
	}
	if rows == 1 {
		if err := facts.AddFact(storedRunID, privaterunforkrevision.FamilyTimers, storedTimerID); err != nil {
			return false, err
		}
	}
	return rows == 1, nil
}

func cancelWorkflowEngineTimerActivation(ctx context.Context, tx *sql.Tx, postgres bool, facts workflowTimerFactSink, expected runtimepipeline.WorkflowTimerActivation, cause runtimepipeline.WorkflowTimerCancelCause, at time.Time) (bool, error) {
	cause = runtimepipeline.WorkflowTimerCancelCause(strings.TrimSpace(string(cause)))
	at = at.UTC().Truncate(time.Microsecond)
	if err := expected.ValidateCancellation(cause, at); err != nil {
		return false, err
	}
	persisted, found, err := loadWorkflowEngineTimerActivation(ctx, tx, postgres, expected.Ref)
	if err != nil {
		return false, err
	}
	if !found {
		return false, fmt.Errorf("workflow timer cancellation target %s is missing", expected.Ref.ActivationID)
	}
	if !sameWorkflowEngineTimerCancellationTarget(persisted, expected) {
		return false, fmt.Errorf("workflow timer cancellation target %s changed before commit", expected.Ref.ActivationID)
	}
	if persisted.Status != "active" {
		if cause != "" && (persisted.Status != "cancelled" || persisted.CancelCause != cause || !persisted.CancelledAt.Equal(at)) {
			return false, fmt.Errorf("workflow timer cancellation conflicts with its persisted terminal cause or time")
		}
		return false, nil
	}
	if err := persisted.ValidateCancellation(cause, at); err != nil {
		return false, err
	}
	query := `UPDATE timers SET status = 'cancelled', cancel_cause = NULLIF(?, ''), cancelled_at = ? WHERE timer_id = ? AND task_type = 'workflow_timer' AND status = 'active'`
	args := []any{cause, nullableWorkflowTimerSourceArmedAt(at), expected.Ref.ActivationID}
	storedRunID, storedTimerID := persisted.RunID, persisted.Ref.ActivationID
	var rows int64
	if postgres {
		query = `UPDATE timers SET status = 'cancelled', cancel_cause = NULLIF($1, ''), cancelled_at = $2 WHERE timer_id = $3::uuid AND task_type = 'workflow_timer' AND status = 'active'
			RETURNING CAST(run_id AS TEXT), CAST(timer_id AS TEXT)`
		err = tx.QueryRowContext(ctx, query, args...).Scan(&storedRunID, &storedTimerID)
		if err == nil {
			rows = 1
		}
	} else {
		var result sql.Result
		result, err = tx.ExecContext(ctx, query, args...)
		if err == nil {
			rows, err = result.RowsAffected()
		}
	}
	if err != nil {
		return false, err
	}
	if rows != 1 {
		return false, fmt.Errorf("workflow timer cancellation changed %d rows", rows)
	}
	if err := facts.AddFact(storedRunID, privaterunforkrevision.FamilyTimers, storedTimerID); err != nil {
		return false, err
	}
	return true, nil
}

func sameWorkflowEngineTimerCancellationTarget(left, right runtimepipeline.WorkflowTimerActivation) bool {
	left, right = left.Canonical(), right.Canonical()
	left.FireAt, right.FireAt = time.Time{}, time.Time{}
	left.FiredAt, right.FiredAt = time.Time{}, time.Time{}
	left.CancelCause, right.CancelCause = "", ""
	left.CancelledAt, right.CancelledAt = time.Time{}, time.Time{}
	left.Status, right.Status = "", ""
	return sameWorkflowEngineTimerActivation(left, right)
}

func loadWorkflowEngineTimerActivation(ctx context.Context, tx *sql.Tx, postgres bool, expected timeridentity.WorkflowTimerActivationRef) (runtimepipeline.WorkflowTimerActivation, bool, error) {
	return readWorkflowEngineTimerActivation(ctx, tx, postgres, expected, true)
}

func readWorkflowEngineTimerActivation(ctx context.Context, tx *sql.Tx, postgres bool, expected timeridentity.WorkflowTimerActivationRef, lock bool) (runtimepipeline.WorkflowTimerActivation, bool, error) {
	expected = expected.Normalize()
	activationID := expected.ActivationID
	if !expected.Valid() {
		return runtimepipeline.WorkflowTimerActivation{}, false, fmt.Errorf("workflow timer load requires exact activation identity")
	}
	query := `
		SELECT timer_name, CAST(run_id AS TEXT), CAST(entity_id AS TEXT), flow_scope_key,
		       flow_instance_id, flow_instance,
		       fire_event, fire_payload, routing_source, execution_mode, fire_at, recurring, COALESCE(recurrence_interval, ''),
		       owner_agent, status, fired_at, created_at, COALESCE(CAST(source_timer_id AS TEXT), ''),
		       COALESCE(CAST(forked_from_run_id AS TEXT), ''), COALESCE(CAST(forked_from_event_id AS TEXT), ''),
		       COALESCE(reconstruction_owner, ''), COALESCE(forked_from_point_kind, ''),
		       COALESCE(forked_from_point_revision, 0), source_armed_at, COALESCE(cancel_cause, ''), cancelled_at
		FROM timers WHERE timer_id = ? AND task_type = 'workflow_timer'
	`
	args := []any{activationID}
	if postgres {
		query = strings.Replace(query, "timer_id = ?", "timer_id = $1::uuid", 1)
		if lock {
			query += " FOR UPDATE"
		}
	}
	var (
		taskID, interval, status                                                                            string
		payloadRaw, routingSourceRaw, fireAtRaw, firedAtRaw, createdAtRaw, sourceArmedAtRaw, cancelledAtRaw any
		activation                                                                                          runtimepipeline.WorkflowTimerActivation
	)
	err := tx.QueryRowContext(ctx, query, args...).Scan(
		&taskID, &activation.RunID, &activation.EntityID, &activation.Route.ScopeKey,
		&activation.Route.InstanceID, &activation.Route.InstancePath,
		&activation.EventType, &payloadRaw, &routingSourceRaw, &activation.ExecutionMode, &fireAtRaw, &activation.Recurring, &interval,
		&activation.OwnerAgent, &status, &firedAtRaw, &createdAtRaw, &activation.SourceTimerID,
		&activation.ForkedFromRunID, &activation.ForkedFromEventID, &activation.ReconstructionOwner,
		&activation.ForkedFromPointKind, &activation.ForkedFromPointRevision, &sourceArmedAtRaw,
		&activation.CancelCause, &cancelledAtRaw,
	)
	if err == sql.ErrNoRows {
		return runtimepipeline.WorkflowTimerActivation{}, false, nil
	}
	if err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if strings.TrimSpace(taskID) != expected.TaskID() {
		return runtimepipeline.WorkflowTimerActivation{}, false, fmt.Errorf("workflow timer %s has invalid task identity", activationID)
	}
	activation.Ref = expected
	activation.Status = strings.TrimSpace(status)
	activation.Payload = workflowEngineJSONBytes(payloadRaw)
	if err := json.Unmarshal(workflowEngineJSONBytes(routingSourceRaw), &activation.RoutingSource); err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, fmt.Errorf("decode workflow timer routing source: %w", err)
	}
	var found bool
	if activation.FireAt, found, err = sqliteTimeValue(fireAtRaw); err != nil || !found {
		if err == nil {
			err = fmt.Errorf("workflow timer %s has no fire_at", activationID)
		}
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if activation.CreatedAt, found, err = sqliteTimeValue(createdAtRaw); err != nil || !found {
		if err == nil {
			err = fmt.Errorf("workflow timer %s has no created_at", activationID)
		}
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if activation.FiredAt, _, err = sqliteTimeValue(firedAtRaw); err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if activation.SourceArmedAt, _, err = sqliteTimeValue(sourceArmedAtRaw); err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if activation.CancelledAt, _, err = sqliteTimeValue(cancelledAtRaw); err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	if interval = strings.TrimSpace(interval); interval != "" {
		duration, ok := timeridentity.ParseDelayDuration(interval)
		if !ok {
			return runtimepipeline.WorkflowTimerActivation{}, false, fmt.Errorf("workflow timer %s has invalid recurrence interval %q", activationID, interval)
		}
		activation.RecurrenceInterval = duration
	}
	activation = activation.Canonical()
	if err := activation.Validate(); err != nil {
		return runtimepipeline.WorkflowTimerActivation{}, false, err
	}
	return activation, true, nil
}

func nullableWorkflowTimerSourceArmedAt(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}

func workflowEngineJSONBytes(raw any) []byte {
	switch value := raw.(type) {
	case []byte:
		return append([]byte(nil), value...)
	case string:
		return []byte(value)
	default:
		encoded, _ := json.Marshal(value)
		return encoded
	}
}

func sameWorkflowEngineTimerActivation(left, right runtimepipeline.WorkflowTimerActivation) bool {
	left, right = left.Canonical(), right.Canonical()
	leftPayload, rightPayload := left.Payload, right.Payload
	left.Payload, right.Payload = nil, nil
	if !reflect.DeepEqual(left, right) {
		return false
	}
	var leftValue, rightValue any
	if json.Unmarshal(leftPayload, &leftValue) == nil && json.Unmarshal(rightPayload, &rightValue) == nil {
		return reflect.DeepEqual(leftValue, rightValue)
	}
	return bytes.Equal(leftPayload, rightPayload)
}
