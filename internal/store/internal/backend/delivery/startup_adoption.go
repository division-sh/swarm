package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	eventpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
	"github.com/division-sh/swarm/internal/store/internal/backend/generationauthority"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
)

type adoptionUnit = func(context.Context, *mutationprotocol.Attempt) ([]string, error)

func (s *DeliveryPostgresOwner) AdoptBundleDeliveries(ctx context.Context, source semanticview.Source, authority deliverylifecycle.ExecutionAuthority, probe lifecycleprobe.Observer) ([]string, error) {
	return adoptBundleDeliveries(ctx, postgresDeliveryAdapter, source, authority, probe, s.backend.RunReadTransaction, func(unit adoptionUnit) ([]string, error) {
		outcome := mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, unit)
		return adoptionOutcome(outcome.Value, outcome.Err())
	})
}

func (s *DeliverySQLiteOwner) AdoptBundleDeliveries(ctx context.Context, source semanticview.Source, authority deliverylifecycle.ExecutionAuthority, probe lifecycleprobe.Observer) ([]string, error) {
	return adoptBundleDeliveries(ctx, sqliteDeliveryAdapter, source, authority, probe, s.backend.RunReadTransaction, func(unit adoptionUnit) ([]string, error) {
		outcome := mutationprotocol.RunSQLite(ctx, s.backend, "adopt retained deliveries", mutationprotocol.RevisionOnly, mutationprotocol.Ordinary, nil, nil, unit)
		return adoptionOutcome(outcome.Value, outcome.Err())
	})
}

func adoptionOutcome(value func() ([]string, bool), err error) ([]string, error) {
	message, acknowledged := value()
	if !acknowledged && err == nil {
		err = errors.New("delivery adoption was not acknowledged")
	}
	return message, err
}

// Select by the current run source, never the older delivery or feed stamp.
const adoptionRuns = `SELECT CAST(r.run_id AS TEXT) FROM runs r
	WHERE r.bundle_hash=$1 AND r.source_root_directory=$2
	AND (r.status IN ('live','running') OR (r.status='paused' AND r.landing_run))`

const staleDelivery = `run_id=$1 AND execution_authority_kind='normal_runtime' AND authority_bundle_hash<>$2
	AND (status IN ('pending','failed') OR (status='in_progress' AND subscriber_type='node'))`

func adoptBundleDeliveries(ctx context.Context, a *Adapter, source semanticview.Source, authority deliverylifecycle.ExecutionAuthority,
	probe lifecycleprobe.Observer, read func(context.Context, func(context.Context, *sql.Tx) error) error, run func(adoptionUnit) ([]string, error)) ([]string, error) {
	grant, present := startupownership.GenerationGrantEvidenceFromContext(ctx)
	root, rooted, err := correlation.RootAdmissionFromContext(ctx)
	if err != nil || !present || !rooted || root.BundleHash() != grant.BundleHash || authority.ExecutionID() != grant.GrantID || authority.Generation() != grant.RuntimeGeneration {
		return nil, errors.Join(err, errors.New("delivery adoption requires the admitted successor source and grant"))
	}
	var ids []string
	err = read(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var err error
		ids, err = adoptionIDs(ctx, tx, adoptionRuns+` AND (EXISTS (SELECT 1 FROM event_deliveries d WHERE d.run_id=r.run_id
			AND d.execution_authority_kind='normal_runtime' AND d.authority_bundle_hash<>r.bundle_hash
			AND (d.status IN ('pending','failed') OR (d.status='in_progress' AND d.subscriber_type='node')))
			OR EXISTS (SELECT 1 FROM fan_out_intents f WHERE f.run_id=r.run_id AND f.origin_kind='deployment'
			AND f.status='blocked' AND f.bundle_hash<>r.bundle_hash)) ORDER BY 1`, grant.BundleHash, root.RootDirectory())
		return err
	})
	if err != nil {
		return nil, err
	}
	var notices []string
	for _, id := range ids {
		if probe != nil {
			probe.NotifyLifecycle(ctx, lifecycleprobe.Signal{Kind: lifecycleprobe.DeliveryAdoptionStarted, SubscriberID: id})
		}
		messages, err := run(func(ctx context.Context, attempt *mutationprotocol.Attempt) (messages []string, err error) {
			err = attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
				messages, err = a.adoptRunDeliveries(ctx, tx, attempt, source, grant, authority, root.RootDirectory(), id)
				return err
			})
			return messages, err
		})
		if err != nil {
			return notices, fmt.Errorf("run %s: %w", id, err)
		}
		notices = append(notices, messages...)
		if probe != nil {
			probe.NotifyLifecycle(ctx, lifecycleprobe.Signal{Kind: lifecycleprobe.DeliveryAdoptionCommitted, SubscriberID: id})
		}
	}
	return notices, nil
}

func adoptionIDs(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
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

func (a *Adapter) adoptRunDeliveries(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, source semanticview.Source, grant startupownership.GrantEvidence, authority deliverylifecycle.ExecutionAuthority, root, runID string) ([]string, error) {
	sqlite := a.dialect == DialectSQLite
	if err := generationauthority.RequireAdmittedOrdinaryGrantTx(ctx, tx, grant, grant.BundleHash, sqlite); err != nil {
		return nil, err
	}
	if _, err := mutationprotocol.RunRowLock(ctx, tx, runID, true); err != nil {
		return nil, err
	}
	owner, err := agentpersistence.InspectRunExecutionOwnershipTx(ctx, tx, grant, runID, sqlite)
	if err != nil || (owner != manager.RunExecutionOwned && owner != manager.RunExecutionPaused) {
		return nil, err
	}
	landing, err := adoptionIDs(ctx, tx, adoptionRuns+` AND r.run_id=$3`, grant.BundleHash, root, runID)
	if err != nil || len(landing) == 0 {
		return nil, err
	}
	ids, err := adoptionIDs(ctx, tx, `SELECT CAST(delivery_id AS TEXT) FROM event_deliveries WHERE `+staleDelivery+` ORDER BY created_at, delivery_id`, runID, grant.BundleHash)
	if err != nil {
		return nil, err
	}
	first, count, adopted := "", 0, false
	for _, id := range ids {
		record, err := a.loadByID(ctx, tx, id, true)
		if err != nil {
			return nil, err
		}
		claimedNode := record.Status == deliverylifecycle.StatusInProgress && record.SubscriberClass == deliverylifecycle.SubscriberNode
		if record.Status != deliverylifecycle.StatusPending && record.Status != deliverylifecycle.StatusFailed && !claimedNode {
			continue
		}
		event, reason, err := adoptionEligibility(ctx, tx, sqlite, source, record, runID)
		if err != nil {
			return nil, err
		}
		if reason != "" {
			if count == 0 {
				first = fmt.Sprintf("%s for %s: %s", event.Type(), record.Route.Recipient.LocalID(), reason)
			}
			count++
			continue
		}
		if err := a.adoptDelivery(ctx, tx, authority, record, claimedNode); err != nil {
			return nil, err
		}
		adopted = true
	}
	if adopted {
		if err := attempt.AddWholeFamily(runID, runforkrevision.FamilyEventDeliveries); err != nil {
			return nil, err
		}
	}
	return adoptionNotices(ctx, tx, grant, runID, count, first)
}

func (a *Adapter) adoptDelivery(ctx context.Context, tx *sql.Tx, authority deliverylifecycle.ExecutionAuthority, record deliveryRecord, claimedNode bool) error {
	if claimedNode {
		now, err := a.databaseNow(ctx, tx)
		if err != nil {
			return err
		}
		if err := expireNormalDeliveryAttempts(ctx, tx, authority, record.Authority.SourceArtifact().BundleHash(), record.RunID, record.DeliveryID, now.Add(time.Millisecond)); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE event_deliveries SET authority_bundle_hash=$1, execution_authority_id=$2, execution_authority_generation=$3
		WHERE delivery_id=$4 AND run_id=$5`, authority.SourceArtifact().BundleHash(), authority.ExecutionID(), authority.Generation(), record.DeliveryID, record.RunID)
	return err
}

func adoptionEligibility(ctx context.Context, tx *sql.Tx, sqlite bool, source semanticview.Source, record deliveryRecord, runID string) (events.Event, string, error) {
	var stored events.AdmittedEvent
	var found bool
	var err error
	if sqlite {
		stored, _, found, err = eventsqlite.LoadAdmitted(ctx, tx, record.EventID)
	} else {
		stored, _, found, err = eventpostgres.LoadAdmitted(ctx, tx, record.EventID)
	}
	if err != nil || !found || stored.Event().RunID() != runID || record.RunID != runID {
		return events.Event{}, "", errors.Join(err, errors.New("retained delivery lacks its exact same-run event"))
	}
	reason, err := runbundle.DeliveryAdoptionReason(source, record.Snapshot, stored.Event())
	return stored.Event(), reason, err
}

func adoptionNotices(ctx context.Context, tx *sql.Tx, grant startupownership.GrantEvidence, runID string, count int, first string) ([]string, error) {
	var notices []string
	if count != 0 {
		notices = append(notices, fmt.Sprintf("Run %s: %d waiting message(s) can't go on with the present files. The first is %s. They stay stored. If you put back what is missing, the next start takes them up.", runID, count, first))
	}
	var feed string
	var sent, total int
	err := tx.QueryRowContext(ctx, `SELECT CAST(deployment_feed_id AS TEXT), cursor, cardinality FROM fan_out_intents WHERE run_id=$1
		AND origin_kind='deployment' AND status='blocked' AND bundle_hash<>$2 ORDER BY deployment_feed_id LIMIT 1`, runID, grant.BundleHash).Scan(&feed, &sent, &total)
	if err == nil {
		notices = append(notices, fmt.Sprintf("Run %s: feed %s has stopped with an error at %d of %d, and the rest can't be sent with the changed files. To send it, put the previous files back, start again and run `swarm control continue %s`.", runID, feed, sent, total, runID))
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return notices, nil
}
