package agentpersistence

import (
	"context"
	"database/sql"
	"errors"
)

// PostgresRunRowHoldForTest keeps a served fixture's run locked, as an inbound
// post does. No SQL handle escapes.
type PostgresRunRowHoldForTest struct {
	db  *sql.DB
	tx  *sql.Tx
	pid int
}

func HoldPostgresRunRowForTest(ctx context.Context, dsn, run string) (*PostgresRunRowHoldForTest, error) {
	return holdPostgresForTest(ctx, dsn, `SELECT 1 FROM runs WHERE run_id=$1::uuid FOR UPDATE`, run)
}

// SharePostgresRunRowForTest shares the run, as every write of an agent's turn does.
func SharePostgresRunRowForTest(ctx context.Context, dsn, run string) (*PostgresRunRowHoldForTest, error) {
	return holdPostgresForTest(ctx, dsn, `SELECT 1 FROM runs WHERE run_id=$1::uuid FOR SHARE`, run)
}

// HoldPostgresSpendForTest keeps the settling of a model call from ending.
func HoldPostgresSpendForTest(ctx context.Context, dsn string) (*PostgresRunRowHoldForTest, error) {
	return holdPostgresForTest(ctx, dsn, `LOCK TABLE spend_ledger IN SHARE MODE`)
}

func holdPostgresForTest(ctx context.Context, dsn, lock string, args ...any) (*PostgresRunRowHoldForTest, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	hold := &PostgresRunRowHoldForTest{db: db}
	if hold.tx, err = db.BeginTx(ctx, nil); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := hold.tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&hold.pid); err != nil {
		return nil, errors.Join(err, hold.Release())
	}
	if _, err := hold.tx.ExecContext(ctx, lock, args...); err != nil {
		return nil, errors.Join(err, hold.Release())
	}
	return hold, nil
}

// Waited says whether somebody waits for this hold.
func (h *PostgresRunRowHoldForTest) Waited(ctx context.Context) (waits bool, err error) {
	err = h.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity a
		WHERE a.datname=current_database() AND $1=ANY(pg_blocking_pids(a.pid)))`, h.pid).Scan(&waits)
	return waits, err
}

// WaiterWaited says whether somebody waits for one who waits for this hold.
func (h *PostgresRunRowHoldForTest) WaiterWaited(ctx context.Context) (waits bool, err error) {
	err = h.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity a JOIN pg_stat_activity b ON b.pid=ANY(pg_blocking_pids(a.pid))
		WHERE a.datname=current_database() AND b.datname=current_database() AND $1=ANY(pg_blocking_pids(b.pid)))`, h.pid).Scan(&waits)
	return waits, err
}

// AgentWaited says whether somebody waits for an agent's own lock.
func (h *PostgresRunRowHoldForTest) AgentWaited(ctx context.Context) (waits bool, err error) {
	err = h.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
		WHERE datname=current_database() AND wait_event='advisory')`).Scan(&waits)
	return waits, err
}

// SourceSetHeadReaderWaits says whether somebody who has locked the source-set
// head's row waits for the run.
func (h *PostgresRunRowHoldForTest) SourceSetHeadReaderWaits(ctx context.Context) (waits bool, err error) {
	err = h.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity a
		JOIN pg_locks head ON head.pid=a.pid AND head.granted AND head.relation='agent_topology_source_set_head'::regclass
		WHERE a.datname=current_database() AND $1=ANY(pg_blocking_pids(a.pid)) AND head.mode='RowShareLock')`, h.pid).Scan(&waits)
	return waits, err
}

// ShareSourceSetHead reads the head as the process owner's check does, and
// fails instead of waiting.
func (h *PostgresRunRowHoldForTest) ShareSourceSetHead(ctx context.Context) error {
	var revision string
	return h.tx.QueryRowContext(ctx, `SELECT revision FROM agent_topology_source_set_head WHERE singleton_id=1 FOR SHARE NOWAIT`).Scan(&revision)
}

func (h *PostgresRunRowHoldForTest) Release() error {
	err := h.tx.Rollback()
	if errors.Is(err, sql.ErrTxDone) {
		err = nil
	}
	return errors.Join(err, h.db.Close())
}
