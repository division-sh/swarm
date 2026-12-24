package activityjournal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	runtimeownership "github.com/division-sh/swarm/internal/runtime/startupownership"
)

func ReadRunUpgradeActivitiesTx(ctx context.Context, tx *sql.Tx, dialect Dialect, runID string, moved bool) ([]runbundle.UpgradeActivity, error) {
	// An unresolved pipeline request without an attempt is work, not history.
	// If no move is planned, only the previously issued approval pin can differ.
	query := `SELECT CAST(e.event_id AS TEXT) FROM events e
		WHERE e.run_id=$1 AND e.event_name='platform.activity_requested' AND e.execution_mode='live'
		AND NOT EXISTS (SELECT 1 FROM activity_attempts a WHERE a.request_event_id=e.event_id)
		AND NOT EXISTS (SELECT 1 FROM event_receipts r WHERE r.event_id=e.event_id
			AND r.subscriber_type='platform' AND r.subscriber_id='pipeline')`
	if moved {
		query += ` UNION ALL SELECT CAST(a.request_event_id AS TEXT) FROM activity_attempts a
			WHERE a.run_id=$1 AND a.execution_mode='live'
			AND NOT EXISTS (SELECT 1 FROM events e WHERE e.event_id=a.result_event_id)`
	} else {
		query += ` AND EXISTS (SELECT 1 FROM events d WHERE d.event_id=e.source_event_id
			AND d.event_name='mailbox.card_decided')`
	}
	rows, err := tx.QueryContext(ctx, query+` ORDER BY 1`, runID)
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
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	var result []runbundle.UpgradeActivity
	for _, id := range ids {
		work, err := readRunUpgradeActivityTx(ctx, tx, dialect, runID, id)
		if err != nil {
			return nil, fmt.Errorf("run %s activity request %s: %w", runID, id, err)
		}
		if work.RunID != "" {
			result = append(result, work)
		}
	}
	return result, ctx.Err()
}

func readRunUpgradeActivityTx(ctx context.Context, tx *sql.Tx, dialect Dialect, runID, requestID string) (runbundle.UpgradeActivity, error) {
	var absent runbundle.UpgradeActivity
	record, started, err := Load(ctx, tx, dialect, requestID)
	if err != nil {
		return absent, err
	}
	var origin string
	if started {
		if record.ExecutionBinding.IsZero() && record.Status != runtimepipeline.ActivityAttemptStatusStarted {
			return absent, nil // unbound terminal fork/legacy history
		}
		grant, err := ReadActivityExecutionGrantTx(ctx, tx, record.ExecutionBinding.GrantID, record.ExecutionBinding.StateVersion)
		if err != nil {
			return absent, err
		}
		if grant.SelectedFork != nil {
			return absent, nil
		}
		if grant.State != runtimeownership.GrantAdmitted || record.RunID != runID {
			return absent, errors.New("activity upgrade journal lacks its exact original grant and run")
		}
		origin = grant.BundleHash
	}
	request, found, err := ReadActivityRecoveryEventTx(ctx, tx, dialect, requestID)
	if err != nil || !found || request.RunID() != runID {
		return absent, errors.Join(err, errors.New("activity upgrade lacks its exact run request"))
	}
	return runtimepipeline.InspectActivityUpgradeRequest(request, record, origin, func(parent string) (*runtimepipeline.ActivityRecoveryApproval, error) {
		return ReadActivityRecoveryApprovalTx(ctx, tx, dialect, parent)
	})
}
