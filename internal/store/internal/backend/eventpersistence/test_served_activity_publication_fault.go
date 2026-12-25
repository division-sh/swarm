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
		return applyServedActivityFault(ctx, db, backend == "postgres", "events", "test_activity_result_cut", runID, " AND NEW.event_name='"+result+"'", "test activity result publication blocked", enabled)
	})
}

func SetServedActivityStartFaultForTest(ctx context.Context, backend, location, runID string, enabled bool) error {
	if !validServedActivityFixtureID(runID) {
		return fmt.Errorf("activity proof requires its exact run ID")
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		return applyServedActivityFault(ctx, db, backend == "postgres", "activity_attempts", "test_activity_start_cut", runID, " AND NEW.activity_id='send'", "test activity attempt start blocked", enabled)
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

// RemoveServedClaudeHeadForTest loses Claude Code's session number of the one conversation that has it.
func RemoveServedClaudeHeadForTest(ctx context.Context, backend, location, runID, number string) error {
	if !validServedActivityFixtureID(runID) || !validServedActivityFixtureID(number) {
		return fmt.Errorf("Claude session proof requires its exact run ID and session number")
	}
	without, head := `json_remove(runtime_state,'$.provider_session_id')`, `json_extract(runtime_state,'$.provider_session_id')`
	if backend == "postgres" {
		without, head = `runtime_state - 'provider_session_id'`, `runtime_state->>'provider_session_id'`
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		result, err := db.ExecContext(ctx, `UPDATE agent_sessions SET runtime_state=`+without+` WHERE run_id=$1 AND status='active' AND `+head+`=$2`, runID, number)
		if err != nil {
			return err
		}
		if changed, err := result.RowsAffected(); err != nil || changed != 1 {
			return fmt.Errorf("lose exactly one session number, changed=%d: %v", changed, err)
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

func applyServedActivityFault(ctx context.Context, db *sql.DB, postgres bool, table, name, run, predicate, reason string, enabled bool) error {
	statements := []string{"DROP TRIGGER " + name}
	if postgres {
		statements = []string{"DROP TRIGGER " + name + " ON " + table, "DROP FUNCTION " + name + "()"}
	}
	if enabled {
		statements = []string{fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON %s WHEN NEW.run_id='%s'%s
			BEGIN SELECT RAISE(ABORT,'%s'); END`, name, table, run, predicate, reason)}
		if postgres {
			statements = []string{
				fmt.Sprintf(`CREATE FUNCTION %s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION '%s'; END $$`, name, reason),
				fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT ON %s FOR EACH ROW
					WHEN (NEW.run_id='%s'::uuid%s) EXECUTE FUNCTION %s()`, name, table, run, predicate, name),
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
