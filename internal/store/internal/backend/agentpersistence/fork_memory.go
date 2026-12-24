package agentpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/llm"
	"github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	"github.com/google/uuid"
)

// The admitted operation distinguishes a latest state from a named rows
// publication at the same kind of revision. No session marker is needed.
func latestForkMemorySource(ctx context.Context, tx *sql.Tx, runID string, lock bool) (string, string, error) {
	query := `SELECT op.request_json, source.run_id, source.status
		FROM run_fork_operations op JOIN runs source ON source.run_id=op.source_run_id
		WHERE op.fork_run_id=$1 AND op.state='materialized' AND op.fork_point_kind='state_revision'`
	if lock {
		query += " FOR SHARE OF source"
	}
	var raw []byte
	var sourceID, status string
	err := tx.QueryRowContext(ctx, query, runID).Scan(&raw, &sourceID, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	var request runfork.ForkOperationRequest
	if err := canonicaljson.DecodeInto(raw, &request); err != nil {
		return "", "", err
	}
	if request.SourceRunID != sourceID || request.ResolvedPoint == nil || request.ResolvedPoint.Kind != runfork.RunForkPointStateRevision {
		return "", "", fmt.Errorf("fork memory source disagrees with the admitted cut")
	}
	if request.AtStart || request.ForkEventID != "" || request.PublicationID != "" {
		return "", "", nil
	}
	return sourceID, status, nil
}

func copyForkMemoryTx(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, fields agentidentity.StorageFields, now time.Time, sqlite bool) error {
	sourceID, status, err := latestForkMemorySource(ctx, tx, fields.RunID, !sqlite)
	if err != nil || sourceID == "" {
		return err
	}
	stateAtEntry, err := runlifecycle.ParseState(status)
	if err != nil {
		return err
	}
	if stateAtEntry.Active() && stateAtEntry != runlifecycle.StatePaused {
		return &runfork.RefusalError{Name: runfork.RefusalSourceResumedDuringCopy}
	}
	// Only the session ended by stopping this run counts, not a prior
	// rotation or a different customer's conversation.
	query := `SELECT session_id, conversation, runtime_state FROM agent_sessions
		WHERE run_id=$1 AND agent_id=$2 AND agent_name_owner=$3 AND agent_name_source=$4
		AND agent_route_presence=$5 AND flow_scope_key=$6 AND flow_instance_id=$7 AND flow_instance=$8
		AND memory_enabled AND successor_session_id IS NULL AND
		(status IN ('active','suspended') OR ($9='cancelled' AND status='terminated' AND termination_reason='cancelled'))`
	var sessionID string
	var conversation, state []byte
	err = tx.QueryRowContext(ctx, query, sourceID, fields.AgentID, fields.NameOwner, fields.NameSource,
		fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath, status).Scan(&sessionID, &conversation, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	childID := uuid.NewString()
	memory, err := llm.ForkMemoryState(sessionID, childID, conversation, state)
	if err != nil {
		return err
	}
	insert := `INSERT INTO agent_sessions (
		session_id,run_id,agent_id,agent_name_owner,agent_name_source,agent_route_presence,
		flow_scope_key,flow_instance_id,flow_instance,memory_enabled,conversation,turn_count,
		runtime_state,status,created_at,updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,TRUE,$10::jsonb,0,$11::jsonb,'active',$12,$12)`
	_, err = tx.ExecContext(ctx, lifecycleCellSQL(insert, sqlite), childID, fields.RunID, fields.AgentID,
		fields.NameOwner, fields.NameSource, fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID,
		fields.FlowInstancePath, string(conversation), string(memory), now.UTC())
	if err != nil {
		return err
	}
	return attempt.AddFact(fields.RunID, runforkrevision.FamilyAgentSessions, childID)
}

// The pre-entry check requires an empty child. At final settlement the
// only exception is a fresh, unleased session belonging to an entered agent.
func OnlyForkMemoryTx(ctx context.Context, tx *sql.Tx, runID string) (bool, error) {
	sourceID, _, err := latestForkMemorySource(ctx, tx, runID, false)
	if err != nil || sourceID == "" {
		return false, err
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT NOT EXISTS (
		SELECT 1 FROM agent_sessions s WHERE s.run_id=$1 AND (
			s.status<>'active' OR NOT s.memory_enabled OR s.turn_count<>0 OR
			s.lease_holder IS NOT NULL OR s.lease_grant_id IS NOT NULL OR s.lease_expires_at IS NOT NULL OR
			s.successor_session_id IS NOT NULL OR NOT EXISTS (
				SELECT 1 FROM agents a WHERE a.run_id=s.run_id AND a.agent_id=s.agent_id
				AND a.agent_name_owner=s.agent_name_owner AND a.agent_name_source=s.agent_name_source
				AND a.agent_route_presence=s.agent_route_presence AND a.flow_scope_key=s.flow_scope_key
				AND a.flow_instance_id=s.flow_instance_id AND a.flow_instance=s.flow_instance
				AND a.memory_enabled AND a.llm_backend<>$2)))`, runID, selection.BackendClaudeCLI).Scan(&valid)
	return valid, err
}
