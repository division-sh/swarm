package delivery

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/failures"
	eventrecordpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventrecordsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
	"github.com/division-sh/swarm/internal/store/internal/backend/runstate"
)

func (a *Adapter) materializationEvent(ctx context.Context, q queryer, eventID string) (events.Event, error) {
	var absent events.Event
	var admitted events.AdmittedEvent
	var found bool
	var err error
	if a.dialect == DialectSQLite {
		admitted, _, found, err = eventrecordsqlite.LoadAdmitted(ctx, q, eventID)
	} else {
		admitted, _, found, err = eventrecordpostgres.LoadAdmitted(ctx, q, eventID)
	}
	if err != nil {
		return absent, err
	}
	if !found {
		return absent, fmt.Errorf("receiver materialization publication %s is missing", eventID)
	}
	return admitted.Event(), nil
}

func (a *Adapter) materializationReady(ctx context.Context, q queryer, record deliveryRecord, claimTx *sql.Tx) (bool, error) {
	ready, err := a.creatingPredecessorReady(ctx, q, record)
	if earlierDeliveryLife(err, record.Route.Target) {
		ready, err = true, nil
	}
	if err != nil || !ready {
		return ready, err
	}
	if !record.Route.Recipient.IsAgent() {
		return true, nil
	}
	if record.Route.Initialization.Empty() {
		if record.Route.Target.MaterializingEntity() {
			return false, fmt.Errorf("receiver claim omitted its construction dependency")
		}
		if record.Route.Target.Empty() {
			return true, nil
		}
		tx, ok := q.(*sql.Tx)
		if !ok || a.receiverExecution == nil {
			return false, fmt.Errorf("receiver execution admission requires its transactional owner")
		}
		return a.receiverExecution.ReceiverExecutionReadyTx(ctx, tx, record.Route, record.Authority, claimTx != nil)
	}
	if !record.Route.Initialization.FlowLifecycle() {
		return false, fmt.Errorf("receiver claim requires a canonical flow construction receipt, not node completion")
	}
	event, err := a.materializationEvent(ctx, q, record.EventID)
	if err != nil {
		return false, err
	}
	if err := events.ValidateReceiverMaterializations(event, []events.DeliveryRoute{record.Route}); err != nil {
		return false, err
	}
	return a.materializedReceiverExecutionReady(ctx, q, record, claimTx)
}

func (a *Adapter) materializedReceiverExecutionReady(ctx context.Context, q queryer, record deliveryRecord, claimTx *sql.Tx) (bool, error) {
	tx, ok := q.(*sql.Tx)
	if !ok || a.receiverExecution == nil {
		return false, fmt.Errorf("receiver execution admission requires its transactional owner")
	}
	materialized, err := a.receiverMaterialized(ctx, tx, record.Route)
	if earlierDeliveryLife(err, record.Route.Initialization.ConstructionTarget()) {
		materialized, err = true, nil
	}
	if err != nil {
		return false, err
	}
	if !materialized {
		return false, fmt.Errorf("receiver construction receipt has no exact persisted target")
	}
	return a.receiverExecution.ReceiverExecutionReadyTx(ctx, tx, record.Route, record.Authority, claimTx != nil)
}

// An earlier life is a receiver refusal, not a damaged delivery. Continue
// through the ordinary execution fences so the receiver can settle its claim.
func earlierDeliveryLife(err error, target events.DeliveryTargetOwnership) bool {
	return failures.OnlyBranches(err, func(branch error) bool {
		f, ok := failures.EnvelopeFromError(branch)
		if !ok || f.Class != failures.ClassStaleArrival || f.Detail.Code != "instance_restarted" ||
			f.Component != "flow-instance" || f.Operation != "admit" {
			return false
		}
		path, _ := f.Detail.Attributes["flow_instance"].(string)
		life, _ := f.Detail.Attributes["life"].(int64)
		current, _ := f.Detail.Attributes["current_life"].(int64)
		return path != "" && path == target.Route().FlowInstance && life == target.Life() && life > 0 && current > life
	})
}

func (a *Adapter) receiverMaterialized(ctx context.Context, tx *sql.Tx, route events.DeliveryRoute) (bool, error) {
	if a.receiverTarget == nil {
		return false, fmt.Errorf("receiver materialization requires canonical target persistence")
	}
	return a.receiverTarget.ReceiverMaterializedTx(ctx, tx, route)
}

func (a *Adapter) continuationWithMaterialization(ctx context.Context, q queryer, record deliveryRecord, now time.Time) (deliverylifecycle.ClaimDisposition, deliverylifecycle.ContinuationWake, error) {
	disposition := continuationDisposition(record, now)
	wake := continuationWake(record, disposition, now)
	if disposition != deliverylifecycle.ClaimTerminal && disposition != deliverylifecycle.ClaimInvariantInvalid {
		parked, err := a.normalDispatchParked(ctx, q, record)
		if err != nil {
			return deliverylifecycle.ClaimInvariantInvalid, deliverylifecycle.ContinuationWake{}, err
		}
		if parked {
			return deliverylifecycle.ClaimParked, deliverylifecycle.ContinuationWake{}, nil
		}
	}
	if disposition == deliverylifecycle.ClaimTerminal || disposition == deliverylifecycle.ClaimInvariantInvalid {
		return disposition, wake, nil
	}
	ready, err := a.materializationReady(ctx, q, record, nil)
	if err != nil {
		return deliverylifecycle.ClaimInvariantInvalid, deliverylifecycle.ContinuationWake{}, err
	}
	if !ready {
		// Construction/readiness and predecessor settlement signal the existing
		// continuation owner; deferral never consumes a claim or starts a timer.
		return deliverylifecycle.ClaimDeferred, deliverylifecycle.ContinuationWake{}, nil
	}
	return disposition, wake, nil
}

// A staged selected child can execute before its first activation, but an
// activated child must not start another delivery once it has been paused.
func (a *Adapter) normalDispatchParked(ctx context.Context, q queryer, record deliveryRecord) (bool, error) {
	switch record.Authority.Kind() {
	case deliverylifecycle.ExecutionAuthorityNormalRuntime:
		return runstate.DeliveryDispatchParked(ctx, q, a.dialect == DialectPostgres, record.RunID)
	case deliverylifecycle.ExecutionAuthoritySelectedContractFork:
		var parked bool
		err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runs r JOIN run_fork_operations o ON o.fork_run_id=r.run_id
			WHERE r.run_id=$1 AND r.status='paused' AND o.state='activated')`, record.RunID).Scan(&parked)
		return parked, err
	default:
		return false, nil
	}
}
