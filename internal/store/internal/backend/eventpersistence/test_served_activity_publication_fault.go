package eventpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"

	"github.com/google/uuid"
)

// SetServedActivityResultPublicationFaultForTest fences one synthetic release
// proof result. No SQL handle or ability to choose other events escapes.
func SetServedActivityResultPublicationFaultForTest(ctx context.Context, backend, location, runID string, success, enabled bool) error {
	if !validServedActivityFixtureID(runID) {
		return fmt.Errorf("activity proof requires its exact run ID")
	}
	result := "send.failed"
	if success {
		result = "send.succeeded"
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		return applyServedActivityResultFault(ctx, db, backend == "postgres", runID, result, enabled)
	})
}

func ReplaceServedActivityFixtureDecisionForTest(ctx context.Context, backend, location, run, request, old, replacement string) error {
	if old == replacement || !validServedActivityFixtureID(run) || !validServedActivityFixtureID(request) ||
		!validServedActivityFixtureID(old) || !validServedActivityFixtureID(replacement) {
		return fmt.Errorf("activity decision fixture requires distinct canonical decision identities and the exact run and request")
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		result, err := db.ExecContext(ctx, `UPDATE events SET source_event_id=$1
			WHERE event_id=$2 AND source_event_id=$3 AND run_id=$4 AND event_name='platform.activity_requested'
			AND EXISTS (SELECT 1 FROM events decision WHERE decision.event_id=$1 AND decision.run_id=$4 AND decision.event_name='mailbox.card_decided')`,
			replacement, request, old, run)
		if err != nil {
			return err
		}
		if changed, err := result.RowsAffected(); err != nil || changed != 1 {
			return fmt.Errorf("replace exactly one fixture request parent, changed=%d: %v", changed, err)
		}
		return nil
	})
}

func validServedActivityFixtureID(id string) bool {
	value, err := uuid.Parse(id)
	return err == nil && value != uuid.Nil && value.String() == id
}

func withServedActivityFixtureStore(backend, location string, use func(*sql.DB) error) error {
	switch backend {
	case "sqlite":
		path := url.URL{Scheme: "file", Path: location, RawQuery: "mode=rw&_pragma=busy_timeout(3000)"}
		location = path.String()
	case "postgres":
	default:
		return fmt.Errorf("activity proof requires its original selected store")
	}
	db, err := sql.Open(backend, location)
	if err != nil {
		return fmt.Errorf("open activity proof fixture store")
	}
	return errors.Join(use(db), db.Close())
}

func applyServedActivityResultFault(ctx context.Context, db *sql.DB, postgres bool, run, result string, enabled bool) error {
	statements := []string{"DROP TRIGGER test_activity_result_cut"}
	if postgres {
		statements = []string{"DROP TRIGGER test_activity_result_cut ON events", "DROP FUNCTION test_activity_result_cut()"}
	}
	if enabled {
		statements = []string{fmt.Sprintf(`CREATE TRIGGER test_activity_result_cut BEFORE INSERT ON events
			WHEN NEW.run_id='%s' AND NEW.event_name='%s'
			BEGIN SELECT RAISE(ABORT,'test activity result publication blocked'); END`, run, result)}
		if postgres {
			statements = []string{
				`CREATE FUNCTION test_activity_result_cut() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test activity result publication blocked'; END $$`,
				fmt.Sprintf(`CREATE TRIGGER test_activity_result_cut BEFORE INSERT ON events FOR EACH ROW
					WHEN (NEW.run_id='%s'::uuid AND NEW.event_name='%s') EXECUTE FUNCTION test_activity_result_cut()`, run, result),
			}
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return tx.Commit()
}
