package runforkpersistence

import (
	"context"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

func (s *RunForkPostgresOwner) ReadForkMemoryNotice(ctx context.Context, request runfork.ForkOperationRequest) (string, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return "", err
	}
	return readForkMemoryNotice(ctx, s.backend, request)
}

func (s *RunForkSQLiteOwner) ReadForkMemoryNotice(ctx context.Context, request runfork.ForkOperationRequest) (string, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return "", err
	}
	return readForkMemoryNotice(ctx, s.backend, request)
}

// Turn facts locate the cut, not the contents of a conversation. A rows
// publication can resolve to state_revision just like a latest fork.
func readForkMemoryNotice(ctx context.Context, db conversationForkQueryer, request runfork.ForkOperationRequest) (string, error) {
	point := request.ResolvedPoint
	if point == nil {
		return "", fmt.Errorf("fork memory notice requires the resolved point")
	}
	if request.AtStart || point.Kind == runfork.RunForkPointRunStart {
		return "", nil
	}
	earlier := request.PublicationID != "" || request.ForkEventID != "" || point.Kind != runfork.RunForkPointStateRevision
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
		return "", err
	}
	defer rows.Close()
	var agents []string
	for rows.Next() {
		var name, owner, instance string
		if err := rows.Scan(&name, &owner, &instance); err != nil {
			return "", err
		}
		if instance == "" {
			instance = owner
		}
		agents = append(agents, fmt.Sprintf("%s (%s)", name, instance))
	}
	if err := rows.Err(); err != nil || len(agents) == 0 {
		return "", err
	}
	return "Agents starting without their earlier conversation: " + strings.Join(agents, ", ") + ".", nil
}
