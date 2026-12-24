package runforkpersistence

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"

	"github.com/division-sh/swarm/internal/runtime/core/forkpoint"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	storedelivery "github.com/division-sh/swarm/internal/store/internal/backend/delivery"
	"github.com/division-sh/swarm/internal/store/internal/backend/pipelinepersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
)

func (s *RunForkPostgresOwner) ReadSelectedOwedAnchors(ctx context.Context, authority effects.Authority, cut runfork.SelectedLiveOwedCut) ([]string, error) {
	return readSelectedOwedAnchors(ctx, s.backend.RunReadTransaction, s.ObserveCurrentExternalEffectAuthority, authority, cut, true, s.PipelinePostgresOwner.ReadWorkflowTimerActivationTx)
}

func (s *RunForkSQLiteOwner) ReadSelectedOwedAnchors(ctx context.Context, authority effects.Authority, cut runfork.SelectedLiveOwedCut) ([]string, error) {
	return readSelectedOwedAnchors(ctx, s.backend.RunReadTransaction, s.ObserveCurrentExternalEffectAuthority, authority, cut, false, s.PipelineSQLiteOwner.ReadWorkflowTimerActivationTx)
}

func readSelectedOwedAnchors(ctx context.Context, read func(context.Context, func(context.Context, *sql.Tx) error) error,
	current func(context.Context, sourceadmission.ExecutionQuery, effects.Authority) (bool, error),
	authority effects.Authority, cut runfork.SelectedLiveOwedCut, postgres bool, load selectedTimerActivationRead,
) ([]string, error) {
	if authority.Kind != effects.AuthoritySelectedContractFork || !authority.Valid() {
		return nil, errors.New("read owed fork anchors requires exact selected authority")
	}
	var ids []string
	err := read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		ok, err := current(ctx, tx, authority)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("read owed fork anchors requires the current selected executor")
		}
		anchors, err := selectedOwedAnchorsTx(ctx, tx, authority, cut, postgres, load, false)
		if err == nil {
			ids = slices.Sorted(maps.Keys(anchors))
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// selectedOwedAnchorsTx reads positive fork-local anchors. The caller owns the
// exact selected authority and supplies the admitted inputs and feed ordinals.
func selectedOwedAnchorsTx(ctx context.Context, tx *sql.Tx, authority effects.Authority, cut runfork.SelectedLiveOwedCut, postgres bool, load selectedTimerActivationRead, fenced bool) (map[string]bool, error) {
	decisionParents := make(map[string]bool)
	owed, err := readSelectedOwedEventAnchorsTx(ctx, tx, authority, cut, fenced, decisionParents)
	if err != nil {
		return nil, err
	}
	runID := authority.SelectedFork.ForkRunID
	if fenced {
		if err := pipelinepersistence.RequireSelectedOwedFeedDrainTx(ctx, tx, runID, cut.FeedIDs); err != nil {
			return nil, err
		}
	}
	binding, err := loadRunForkSelectedContractBinding(ctx, tx, runID)
	if err != nil {
		return nil, err
	}
	timers, err := selectedContractTimerLineage(ctx, tx, runID, postgres, load, func(eventID, sourceRunID string, kind forkpoint.Kind, revision int64, sourceEventID string) bool {
		point := binding.ForkPoint
		return owed[eventID] || (sourceRunID == binding.SourceRunID && kind == point.Kind && revision == point.Revision && sourceEventID == point.EventID)
	})
	if err != nil {
		return nil, err
	}
	for _, eventID := range timers {
		owed[eventID] = true
	}
	proof := selectedActivityOwedProof{events: owed, decisionParents: decisionParents, authority: authority, predecessor: cut.PredecessorID, readOnly: !fenced}
	_, err = selectedContractActivityLineage(ctx, tx, postgres, runID, cut.SourceEventIDs, cut.Source, &proof)
	return owed, err
}

func readSelectedOwedEventAnchorsTx(ctx context.Context, tx *sql.Tx, authority effects.Authority, cut runfork.SelectedLiveOwedCut, requireInputs bool, decisionParents map[string]bool) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, `
		WITH executor AS (
			SELECT execution_id, fork_run_id, source_run_id, binding_id, generation
			FROM run_fork_selected_contract_runtime_executions
			WHERE fork_run_id=$1 AND execution_id=$2 AND generation=$3
		)
		SELECT 'input', CAST(e.event_id AS TEXT), CAST(COALESCE(x.source_obligation_event_id,x.source_event_id) AS TEXT)
		FROM executor c
		JOIN run_fork_selected_contract_executions x ON x.fork_run_id=c.fork_run_id AND x.source_run_id=c.source_run_id
		JOIN events e ON e.event_id=x.fork_event_id AND e.run_id=c.fork_run_id
		UNION ALL
		SELECT 'feed', CAST(e.event_id AS TEXT), CAST(o.deployment_feed_id AS TEXT)
		FROM executor c
		JOIN fan_out_intents i ON i.run_id=c.fork_run_id AND i.origin_kind='deployment'
		JOIN fan_out_outcomes o ON o.run_id=i.run_id AND o.deployment_feed_id=i.deployment_feed_id
		JOIN events e ON e.event_id=o.event_id AND e.run_id=c.fork_run_id
		WHERE o.ordinal<i.cardinality AND o.outcome_kind IN ('committed','continued')
		UNION ALL
		SELECT 'decision', CAST(e.event_id AS TEXT), CAST(card.card_id AS TEXT)
		FROM executor c
		JOIN decision_card_route_obligations route ON route.run_id=c.fork_run_id AND route.status='pending'
		JOIN decision_cards card ON card.run_id=route.run_id AND card.card_id=route.card_id AND card.decision_event_id=route.event_id
		JOIN events e ON e.run_id=route.run_id AND e.event_id=route.event_id AND e.event_name='mailbox.card_decided'
		UNION ALL
		SELECT 'receiver', CAST(event_deliveries.event_id AS TEXT), COALESCE(CAST(e.event_id AS TEXT),'')
		FROM executor c
		JOIN run_fork_selected_contract_runtime_executions x ON x.fork_run_id=c.fork_run_id AND x.binding_id=c.binding_id
		JOIN event_deliveries ON event_deliveries.run_id=x.fork_run_id
			AND event_deliveries.selected_execution_id=x.execution_id AND event_deliveries.selected_execution_generation=x.generation
		LEFT JOIN events e ON e.event_id=event_deliveries.event_id AND e.run_id=event_deliveries.run_id
		WHERE event_deliveries.execution_authority_kind='selected_contract_fork'
		AND (x.execution_id=c.execution_id OR (CAST(x.execution_id AS TEXT)=$4 AND x.state='closed' AND x.generation+1=c.generation))
		AND NOT `+storedelivery.UntouchedDecisionRouteSQL+`
	`, authority.SelectedFork.ForkRunID, authority.ID, authority.SelectedFork.Generation, cut.PredecessorID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	owed := make(map[string]bool)
	seenInputs := make(map[string]bool)
	for rows.Next() {
		var kind, eventID, anchorID string
		if err := rows.Scan(&kind, &eventID, &anchorID); err != nil {
			return nil, err
		}
		if kind == "receiver" && anchorID == "" {
			return nil, runForkReplayResumeError("fork_deliveries_not_selected_contract_lineage", runfork.RunForkReplayResumeFactForkReplayState, "fork activation blocked: fork_deliveries_not_selected_contract_lineage")
		}
		// An ordinary pending route is not owed solely because it is a decision.
		// It can still prove the ancestry of a committed selected child.
		if kind == "decision" {
			decisionParents[eventID] = true
		}
		if kind == "receiver" || (kind == "input" && slices.Contains(cut.SourceEventIDs, anchorID)) || (kind == "feed" && slices.Contains(cut.FeedIDs, anchorID)) {
			owed[eventID] = true
		}
		if kind == "input" {
			seenInputs[anchorID] = true
		}
	}
	if requireInputs && rows.Err() == nil {
		for _, id := range uniqueNonEmptyStrings(cut.SourceEventIDs) {
			if !seenInputs[id] {
				return nil, runForkReplayResumeError("fork_selected_contract_execution_lineage_missing", runfork.RunForkReplayResumeFactForkReplayState, "fork activation blocked: fork_selected_contract_execution_lineage_missing")
			}
		}
	}
	return owed, rows.Err()
}
