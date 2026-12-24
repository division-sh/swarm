package runtimepersistence

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// WithForkPublicationFailureForTest limits the fault to replay publication or
// the first executor claim. It never gives the caller the competing writer.
func WithForkPublicationFailureForTest(ctx context.Context, selected any, claimRefused bool, invoke func()) (finalErr error) {
	if _, err := eventFixtureDialectForTest(selected); err != nil {
		return err
	}
	switch owner := selected.(type) {
	case *SQLiteRuntimeStore:
		write := func(ctx context.Context, statement string) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			for {
				_, err := owner.backend.ExecContext(ctx, statement)
				var coded interface{ Code() int }
				if err == nil || !errors.As(err, &coded) || coded.Code()&0xff != 5 {
					return err
				}
				select {
				case <-ctx.Done():
					return errors.Join(ctx.Err(), err)
				case <-time.After(10 * time.Millisecond):
				}
			}
		}
		cut := `BEFORE INSERT ON events WHEN NEW.event_class='selected_fork_replay'`
		if claimRefused {
			cut = `BEFORE UPDATE OF state ON run_fork_selected_contract_runtime_executions WHEN OLD.state='prepared' AND NEW.state='running'`
		}
		if err := write(ctx, "CREATE TRIGGER test_selected_replay "+cut+
			" BEGIN SELECT RAISE(ABORT,'test selected fork write refused'); END"); err != nil {
			return err
		}
		defer func() {
			finalErr = errors.Join(finalErr, write(context.WithoutCancel(ctx), `DROP TRIGGER test_selected_replay`))
		}()
		invoke()
		return nil
	case *PostgresStore:
		if claimRefused {
			return withPostgresForkClaimRefusal(ctx, owner, invoke)
		}
		return withPostgresForkPublicationClash(ctx, owner, invoke)
	default:
		return fmt.Errorf("selected publication fault requires a disposable runtime store")
	}
}

func withPostgresForkClaimRefusal(ctx context.Context, owner *PostgresStore, invoke func()) (finalErr error) {
	if _, err := owner.backend.ExecContext(ctx, `CREATE FUNCTION test_selected_claim() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'test selected fork write refused'; END $$;
		CREATE TRIGGER test_selected_claim BEFORE UPDATE OF state ON run_fork_selected_contract_runtime_executions FOR EACH ROW
		WHEN (OLD.state='prepared' AND NEW.state='running') EXECUTE FUNCTION test_selected_claim()`); err != nil {
		return err
	}
	defer func() {
		_, err := owner.backend.ExecContext(context.WithoutCancel(ctx), `DROP TRIGGER test_selected_claim ON run_fork_selected_contract_runtime_executions; DROP FUNCTION test_selected_claim()`)
		finalErr = errors.Join(finalErr, err)
	}()
	invoke()
	return nil
}

func withPostgresForkPublicationClash(ctx context.Context, owner *PostgresStore, invoke func()) (finalErr error) {
	backend := owner.backend
	if _, err := backend.ExecContext(ctx, `CREATE FUNCTION test_selected_replay() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(31410051); RETURN NEW; END $$;
		CREATE TRIGGER test_selected_replay BEFORE INSERT ON events FOR EACH ROW
		WHEN (NEW.event_class='selected_fork_replay') EXECUTE FUNCTION test_selected_replay()`); err != nil {
		return err
	}
	defer func() {
		_, err := backend.ExecContext(context.WithoutCancel(ctx), `DROP TRIGGER test_selected_replay ON events; DROP FUNCTION test_selected_replay()`)
		finalErr = errors.Join(finalErr, err)
	}()
	holder, err := backend.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer holder.Rollback()
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock(31410051)`); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() { defer close(done); invoke() }()
	defer func() { _ = holder.Rollback(); <-done }()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var blocked bool
		err := backend.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory'
			AND objid=31410051 AND NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))`).Scan(&blocked)
		if err != nil {
			return err
		}
		if blocked {
			break
		}
		select {
		case <-done:
			return errors.New("fork returned before the selected publication reached the clash")
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	if _, err := holder.ExecContext(ctx, `UPDATE author_activity_order SET last_sequence=last_sequence WHERE singleton_id=1`); err != nil {
		return err
	}
	return holder.Commit()
}
