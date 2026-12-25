package pipelinepersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/fanoutbarrier"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/store/internal/backend/activityjournal"
	"github.com/division-sh/swarm/internal/store/internal/backend/decisionpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/effectpersistence"
	eventrecordpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventrecordsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
)

type bundleUpgradeReadOwner interface {
	ReadActiveRunDeliverySnapshotsTx(context.Context, *sql.Tx, string) ([]deliverylifecycle.Snapshot, error)
	ListDecisionCardsTx(context.Context, *sql.Tx, decisioncard.ListOptions) ([]decisioncard.ListItem, string, error)
}

func (s *PipelinePostgresOwner) ReadBundleUpgradeActivities(ctx context.Context, runID string, source semanticview.Source, moved bool) ([]runbundle.UpgradeActivity, error) {
	return readBundleUpgradeActivities(ctx, s.backend.RunReadTransaction, false, runID, source, moved)
}

func (s *PipelineSQLiteOwner) ReadBundleUpgradeActivities(ctx context.Context, runID string, source semanticview.Source, moved bool) ([]runbundle.UpgradeActivity, error) {
	return readBundleUpgradeActivities(ctx, s.backend.RunReadTransaction, true, runID, source, moved)
}

func readBundleUpgradeActivities(ctx context.Context, read func(context.Context, func(context.Context, *sql.Tx) error) error, sqlite bool, runID string, source semanticview.Source, moved bool) (activities []runbundle.UpgradeActivity, err error) {
	err = read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		activities, err = readBundleUpgradeActivitiesTx(ctx, tx, sqlite, runID, source, moved)
		return err
	})
	if err != nil {
		return nil, err
	}
	return activities, nil
}

func readBundleUpgradeActivitiesTx(ctx context.Context, tx *sql.Tx, sqlite bool, runID string, source semanticview.Source, moved bool) ([]runbundle.UpgradeActivity, error) {
	if err := requireUpgradeSourceTx(ctx, tx, sqlite, runID, source); err != nil {
		return nil, err
	}
	dialect := activityjournal.DialectPostgres
	if sqlite {
		dialect = activityjournal.DialectSQLite
	}
	return activityjournal.ReadRunUpgradeActivitiesTx(ctx, tx, dialect, runID, moved)
}

func (s *PipelinePostgresOwner) ReadBundleUpgradeState(ctx context.Context, runID string, source semanticview.Source) (state runbundle.UpgradeState, err error) {
	if s == nil || s.backend == nil {
		return state, errors.New("PostgreSQL bundle upgrade reader is required")
	}
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		state, err = readBundleUpgradeStateTx(ctx, tx, s, false, runID, source)
		return err
	})
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	return state, nil
}

func (s *PipelineSQLiteOwner) ReadBundleUpgradeState(ctx context.Context, runID string, source semanticview.Source) (state runbundle.UpgradeState, err error) {
	if s == nil || s.backend == nil {
		return state, errors.New("SQLite bundle upgrade reader is required")
	}
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		state, err = readBundleUpgradeStateTx(ctx, tx, s, true, runID, source)
		return err
	})
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	return state, nil
}

// The same reader can be called with the native source-switch transaction;
// no pool read or second transaction is needed at that boundary.
func readBundleUpgradeStateTx(ctx context.Context, tx *sql.Tx, owner bundleUpgradeReadOwner, sqlite bool, runID string, source semanticview.Source) (runbundle.UpgradeState, error) {
	state := runbundle.UpgradeState{RunID: runID}
	if err := requireUpgradeSourceTx(ctx, tx, sqlite, runID, source); err != nil {
		return runbundle.UpgradeState{}, err
	}
	instances, err := listWorkflowInstances(ctx, tx, sqlite, runID)
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	committedGates := map[string]bool{}
	if err := projectUpgradeInstances(source, instances, &state, committedGates); err != nil {
		return runbundle.UpgradeState{}, err
	}
	state.Deliveries, err = owner.ReadActiveRunDeliverySnapshotsTx(ctx, tx, runID)
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	state.OpenTurnActors, err = effectpersistence.ReadUpgradeTurnActorsTx(ctx, tx, runID)
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	if len(state.Deliveries) != 0 {
		err = tx.QueryRowContext(ctx, `SELECT COALESCE(r.flow_path,'')='' AND NOT EXISTS
			(SELECT 1 FROM run_fork_selected_contract_bindings b WHERE b.fork_run_id=r.run_id)
			FROM runs r WHERE r.run_id=$1`, runID).Scan(&state.NonStanding)
		if err != nil {
			return runbundle.UpgradeState{}, err
		}
	}
	for cursor := ""; ; {
		cards, next, err := owner.ListDecisionCardsTx(ctx, tx, decisioncard.ListOptions{RunID: runID, Cursor: cursor, Limit: 200})
		if err != nil {
			return runbundle.UpgradeState{}, err
		}
		for _, card := range cards {
			if card.Status == "pending" {
				state.Cards = append(state.Cards, card)
			}
			if err := appendCommittedUpgradeGateCard(ctx, tx, sqlite, &state, card, committedGates); err != nil {
				return runbundle.UpgradeState{}, err
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	for _, status := range []fanoutbarrier.Status{fanoutbarrier.StatusArmed, fanoutbarrier.StatusClosedPending} {
		barriers, err := loadFanOutBarriers(ctx, tx, !sqlite, runID, status, nil, false)
		if err != nil {
			return runbundle.UpgradeState{}, err
		}
		state.Barriers = append(state.Barriers, barriers...)
	}
	state.Events, state.PublicationEvents, err = readUpgradeEvents(ctx, tx, sqlite, runID, state.Deliveries)
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	state.OpenFeeds, err = readUpgradeOpenFeeds(ctx, tx, runID)
	if err != nil {
		return runbundle.UpgradeState{}, err
	}
	return state, ctx.Err()
}

func projectUpgradeInstances(source semanticview.Source, instances []runtimepipeline.WorkflowInstance, state *runbundle.UpgradeState, committedGates map[string]bool) error {
	for _, instance := range instances {
		persisted, err := flowidentity.StoredPersisted(source, instance.WorkflowName, instance.StorageRef, instance.StorageRef, instance.InstanceID, instance.EntityID, instance.ParentEntityID)
		if err != nil {
			return err
		}
		state.Instances = append(state.Instances, runbundle.UpgradeInstance{
			Route: persisted.Route(), EntityID: instance.EntityID, FlowID: persisted.TemplateID,
			Status: instance.Status, Terminated: !instance.TerminatedAt.IsZero(),
			Stage: instance.CurrentState, Fields: instance.Fields, StateBuckets: instance.StateBuckets,
		})
		if err := collectUpgradeCommittedGateCards(instance.StateBuckets, committedGates); err != nil {
			return err
		}
	}
	return nil
}

func readUpgradeOpenFeeds(ctx context.Context, tx *sql.Tx, runID string) ([]runbundle.UpgradeFeed, error) {
	rows, err := tx.QueryContext(ctx, `SELECT CAST(deployment_feed_id AS TEXT), bundle_hash, cursor, cardinality FROM fan_out_intents
		WHERE run_id=$1 AND origin_kind='deployment' AND status='open' ORDER BY deployment_feed_id`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var feeds []runbundle.UpgradeFeed
	for rows.Next() {
		var feed runbundle.UpgradeFeed
		if err := rows.Scan(&feed.ID, &feed.BundleHash, &feed.Cursor, &feed.Total); err != nil {
			return nil, err
		}
		feeds = append(feeds, feed)
	}
	return feeds, rows.Err()
}

func appendCommittedUpgradeGateCard(ctx context.Context, tx *sql.Tx, sqlite bool, state *runbundle.UpgradeState, card decisioncard.ListItem, committed map[string]bool) error {
	if committed[card.CardID] && card.Status == decisioncard.StatusDecided && card.Anchor.Kind() == decisioncard.AnchorKindStageGate {
		full, err := decisionpersistence.ReadDecisionCardInTx(ctx, tx, card.CardID, !sqlite)
		if err != nil {
			return err
		}
		state.CommittedGateCards = append(state.CommittedGateCards, full)
	}
	return nil
}

func collectUpgradeCommittedGateCards(buckets map[string]any, committed map[string]bool) error {
	carrier, err := runtimeengine.StateCarrierFromPersisted(nil, nil, buckets)
	if err != nil {
		return err
	}
	activations, err := gateruntime.List(carrier.StateBuckets)
	if err != nil {
		return err
	}
	for _, activation := range activations {
		if activation.Status == gateruntime.StatusDecisionCommitted {
			committed[activation.CardID] = true
		}
	}
	return nil
}

func requireUpgradeSourceTx(ctx context.Context, tx *sql.Tx, sqlite bool, runID string, source semanticview.Source) error {
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		return errors.New("bundle upgrade read requires the admitted source")
	}
	identity, err := contracts.BootBundleIdentity(bundle)
	if err != nil {
		return err
	}
	expected, err := correlation.NewSourceArtifactFact(identity.BundleHash)
	if err != nil {
		return err
	}
	load := sourceadmission.LoadPostgresTx
	if sqlite {
		load = sourceadmission.LoadSQLiteTx
	}
	actual, err := load(ctx, tx, runID, true, true)
	if err != nil {
		return err
	}
	if !actual.Matches(expected) {
		return errors.New("bundle upgrade read differs from the run's admitted source")
	}
	return nil
}

func readUpgradeEvents(ctx context.Context, tx *sql.Tx, sqlite bool, runID string, deliveries []deliverylifecycle.Snapshot) ([]events.Event, map[string]bool, error) {
	args := diagnosticDirectReplayEventArgs()
	query := `SELECT e.event_id::text FROM events e
		LEFT JOIN event_receipts receipt ON receipt.event_id=e.event_id AND receipt.subscriber_type='platform' AND receipt.subscriber_id='pipeline'
		WHERE e.run_id=$%d::uuid AND receipt.event_id IS NULL AND %s
		UNION SELECT event_id::text FROM decision_card_route_obligations WHERE run_id=$%d::uuid AND status='pending'`
	query = fmt.Sprintf(query, len(args)+1, postgresDiagnosticDirectReplayExclusionSQL("e", 1), len(args)+1)
	args = append(args, runID)
	if sqlite {
		query = `SELECT e.event_id FROM events e
			LEFT JOIN event_receipts receipt ON receipt.event_id=e.event_id AND receipt.subscriber_type='platform' AND receipt.subscriber_id='pipeline'
			WHERE ` + sqliteDiagnosticDirectReplayExclusionSQL("e") + ` AND e.run_id=? AND receipt.event_id IS NULL
			UNION SELECT event_id FROM decision_card_route_obligations WHERE run_id=? AND status='pending'`
		args = append(args, runID)
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, nil, err
	}
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		ids[id] = true
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, nil, err
	}
	publication := make(map[string]bool, len(ids))
	for id := range ids {
		publication[id] = true
	}
	for _, delivery := range deliveries {
		ids[delivery.EventID] = true
		if delivery.ContinuationHandoffAt.IsZero() {
			publication[delivery.EventID] = true
		}
	}
	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)
	var result []events.Event
	for _, id := range ordered {
		var event events.AdmittedEvent
		var found bool
		if sqlite {
			event, _, found, err = eventrecordsqlite.LoadAdmitted(ctx, tx, id)
		} else {
			event, _, found, err = eventrecordpostgres.LoadAdmitted(ctx, tx, id)
		}
		if err != nil || !found {
			return nil, nil, errors.Join(fmt.Errorf("queued upgrade event %s cannot be read", id), err)
		}
		result = append(result, event.Event())
	}
	return result, publication, nil
}
