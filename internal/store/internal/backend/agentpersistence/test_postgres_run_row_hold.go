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
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	hold := &PostgresRunRowHoldForTest{db: db}
	if hold.tx, err = db.BeginTx(ctx, nil); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := hold.tx.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM runs WHERE run_id=$1::uuid FOR UPDATE`, run).Scan(&hold.pid); err != nil {
		return nil, errors.Join(err, hold.Release())
	}
	return hold, nil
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
