package runforkpersistence

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

func (s *RunForkPostgresOwner) ReadForkMemoryNotice(ctx context.Context, request runfork.ForkOperationRequest) (runfork.ForkMemoryNotice, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runfork.ForkMemoryNotice{}, err
	}
	return readForkMemoryNotice(ctx, s.backend, request)
}

func (s *RunForkSQLiteOwner) ReadForkMemoryNotice(ctx context.Context, request runfork.ForkOperationRequest) (runfork.ForkMemoryNotice, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runfork.ForkMemoryNotice{}, err
	}
	return readForkMemoryNotice(ctx, s.backend, request)
}

// Turn facts locate the cut, not the contents of a conversation. A rows
// publication can resolve to state_revision just like a latest fork.
func readForkMemoryNotice(ctx context.Context, db conversationForkQueryer, request runfork.ForkOperationRequest) (runfork.ForkMemoryNotice, error) {
	var notice runfork.ForkMemoryNotice
	point := request.ResolvedPoint
	if point == nil {
		return notice, fmt.Errorf("fork memory notice requires the resolved point")
	}
	earlier := request.AtStart || request.PublicationID != "" || request.ForkEventID != "" || point.Kind != runfork.RunForkPointStateRevision
	if earlier {
		var parent, binding []byte
		err := db.QueryRowContext(ctx, `
			SELECT o.request_json, x.preparation_binding FROM run_fork_operations o
			JOIN run_fork_selected_contract_runtime_executions x ON x.binding_id=o.selected_binding_id AND x.generation=1
			WHERE o.fork_run_id=$1 AND o.state='activated' AND o.fork_point_kind='state_revision'`, request.SourceRunID).Scan(&parent, &binding)
		var origin runfork.ForkMemoryNotice
		if err == nil && json.Unmarshal(parent, &origin.Parent) == nil && json.Unmarshal(binding, &origin.Preparation) == nil {
			notice = origin
		}
	}
	if request.AtStart || point.Kind == runfork.RunForkPointRunStart {
		return notice, nil
	}
	rows, err := db.QueryContext(ctx, `
		WITH turns AS (
			SELECT fact_key, present, ROW_NUMBER() OVER (PARTITION BY fact_key ORDER BY revision DESC) AS rank
			FROM run_fork_fact_revisions
			WHERE run_id=$1 AND family='agent_turns' AND revision<=$2
		)
		SELECT DISTINCT t.agent_id, t.agent_name_owner, t.flow_instance
		FROM turns f JOIN agent_turns t ON CAST(t.turn_id AS TEXT)=f.fact_key
		JOIN managed_agent_capability_surfaces s ON s.surface_id=t.capability_surface_id
		WHERE f.rank=1 AND f.present AND t.run_id=$1 AND t.memory_enabled AND ($3 OR s.transport=$4)
		ORDER BY t.agent_id, t.agent_name_owner, t.flow_instance`, request.SourceRunID, point.Revision, earlier, selection.TransportCLI)
	if err != nil {
		return notice, err
	}
	defer rows.Close()
	var agents []string
	for rows.Next() {
		var name, owner, instance string
		if err := rows.Scan(&name, &owner, &instance); err != nil {
			return notice, err
		}
		if instance == "" {
			instance = owner
		}
		agents = append(agents, fmt.Sprintf("%s (%s)", name, instance))
	}
	if err := rows.Err(); err != nil || len(agents) == 0 {
		return notice, err
	}
	notice.Named = "Agents starting without their earlier conversation: " + strings.Join(agents, ", ") + "."
	return notice, nil
}
