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
	if id, err := uuid.Parse(runID); err != nil || id == uuid.Nil || id.String() != runID {
		return fmt.Errorf("activity proof requires its exact run ID")
	}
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
	result := "send.failed"
	if success {
		result = "send.succeeded"
	}
	err = applyServedActivityResultFault(ctx, db, backend == "postgres", runID, result, enabled)
	return errors.Join(err, db.Close())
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
