package pipelinepersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"

	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/google/uuid"
)

// These fixture-only mutations run between joined serve processes. The caller
// supplies no SQL, and the fault can only target a hash change on one delivery.
func SetAdoptionWriteFaultForTest(ctx context.Context, backend, location, delivery string, enabled bool) error {
	id, err := uuid.Parse(delivery)
	if err != nil || id == uuid.Nil || id.String() != delivery {
		return errors.New("adoption fault requires its exact delivery")
	}
	statements := []string{"DROP TRIGGER fail_adoption"}
	if backend == "postgres" {
		statements = []string{"DROP TRIGGER fail_adoption ON event_deliveries", "DROP FUNCTION fail_adoption()"}
	}
	if enabled {
		const trigger = "CREATE TRIGGER fail_adoption BEFORE UPDATE OF authority_bundle_hash ON event_deliveries "
		condition := fmt.Sprintf("WHEN (OLD.delivery_id='%s' AND OLD.authority_bundle_hash<>NEW.authority_bundle_hash) ", id)
		statements = []string{trigger + condition + "BEGIN SELECT RAISE(ABORT,'adoption write fault'); END"}
		if backend == "postgres" {
			statements = []string{
				`CREATE FUNCTION fail_adoption() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'adoption write fault'; END $$`,
				trigger + "FOR EACH ROW " + condition + "EXECUTE FUNCTION fail_adoption()",
			}
		}
	}
	return withStoppedAdoptionFixture(ctx, backend, location, func(tx *sql.Tx) error {
		for _, statement := range statements {
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return err
			}
		}
		return nil
	})
}

func BlockStoppedNumericFeedForTest(ctx context.Context, backend, location, run, feed string, cursor, total int) error {
	failure := runtimeengine.NormalizeFailure(&runtimeengine.EmitPayloadContractError{
		Event: "item.registered", Kind: runtimeengine.EmitPayloadSchemaMismatch,
		Path: "$.item_id", Constraint: "type", Expected: "string", Actual: "integer", Detail: "injected feed failure",
	}, "test", "commit")
	reason, err := runtimefailures.MarshalEnvelope(failure.Failure)
	if err != nil {
		return err
	}
	return withStoppedAdoptionFixture(ctx, backend, location, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `UPDATE fan_out_intents SET status='blocked', blocked_reason=$1, claim_owner=NULL, lease_expires_at=NULL
			WHERE run_id=$2 AND deployment_feed_id=$3 AND status='open' AND cursor=$4 AND cardinality=$5 AND origin_kind='deployment'`, string(reason), run, feed, cursor, total)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("blocked %d feeds: %v", n, err)
		}
		return nil
	})
}

func withStoppedAdoptionFixture(ctx context.Context, backend, location string, change func(*sql.Tx) error) error {
	switch backend {
	case "sqlite":
		path := url.URL{Scheme: "file", Path: location, RawQuery: "mode=rw"}
		location = path.String()
	case "postgres":
	default:
		return errors.New("adoption fixture requires the original store")
	}
	db, err := sql.Open(backend, location)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := change(tx); err != nil {
		return err
	}
	return tx.Commit()
}
