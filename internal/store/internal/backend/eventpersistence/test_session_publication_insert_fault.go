package eventpersistence

import (
	"context"
	"database/sql"
)

func (s *EventPostgresOwner) SetSessionPublicationInsertFaultForTest(ctx context.Context, enabled bool) error {
	return s.backend.RunTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return setSessionPublicationInsertFaultTx(ctx, tx, "inbound_publication_events", true, enabled)
	})
}

func (s *EventSQLiteOwner) SetSessionPublicationInsertFaultForTest(ctx context.Context, enabled bool) error {
	return s.backend.RunTransaction(ctx, "session publication insert fault fixture", func(ctx context.Context, tx *sql.Tx) error {
		return setSessionPublicationInsertFaultTx(ctx, tx, "inbound_publication_events", false, enabled)
	})
}

func SetServedSessionPublicationFaultForTest(ctx context.Context, backend, location string, operator, enabled bool) error {
	table := "inbound_publication_events"
	if operator {
		table = "operator_channel_text_intents"
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := setSessionPublicationInsertFaultTx(ctx, tx, table, backend == "postgres", enabled); err != nil {
			return err
		}
		return tx.Commit()
	})
}

// LoseServedSessionPublicationForTest takes the stored copy of a customer's
// message away as soon as the flow answers it, or makes it another account's.
func LoseServedSessionPublicationForTest(ctx context.Context, backend, location string, foreign bool) error {
	change := `DELETE FROM inbound_publications WHERE provider='whatsapp'`
	if foreign {
		change = `UPDATE inbound_publications SET provider_event_id=replace(provider_event_id,'15551234567@','15551234599@') WHERE provider='whatsapp'`
	}
	statement := `CREATE TRIGGER lose_whatsapp_publication AFTER INSERT ON activity_attempts BEGIN ` + change + `; END`
	if backend == "postgres" {
		statement = `CREATE FUNCTION lose_whatsapp_publication() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ` + change + `; RETURN NULL; END $$;
			CREATE TRIGGER lose_whatsapp_publication AFTER INSERT ON activity_attempts FOR EACH ROW EXECUTE FUNCTION lose_whatsapp_publication()`
	}
	return withServedActivityFixtureStore(backend, location, func(db *sql.DB) error {
		_, err := db.ExecContext(ctx, statement)
		return err
	})
}

func setSessionPublicationInsertFaultTx(ctx context.Context, tx *sql.Tx, table string, postgres, enabled bool) error {
	statements := []string{`DROP TRIGGER reject_whatsapp_publication`}
	if enabled {
		statements = []string{`CREATE TRIGGER reject_whatsapp_publication BEFORE INSERT ON ` + table + ` BEGIN SELECT RAISE(ABORT,'publication rollback proof'); END`}
	}
	if postgres {
		statements = []string{`DROP TRIGGER reject_whatsapp_publication ON ` + table, `DROP FUNCTION reject_whatsapp_publication()`}
		if enabled {
			statements = []string{
				`CREATE FUNCTION reject_whatsapp_publication() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'publication rollback proof'; END $$`,
				`CREATE TRIGGER reject_whatsapp_publication BEFORE INSERT ON ` + table + ` FOR EACH ROW EXECUTE FUNCTION reject_whatsapp_publication()`,
			}
		}
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
