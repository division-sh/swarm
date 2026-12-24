package runtimepersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// WithPostgresForkEndingContentionForTest holds the story row while the winner
// holds the child. Queue a readback gate before the loser so the caller can
// compare the committed winner with the state after the loser returns.
func WithPostgresForkEndingContentionForTest(ctx context.Context, selected any, child string, winner, contender, observe func()) error {
	owner, ok := selected.(*PostgresStore)
	if !ok || !selectedForkSnapshotObserverInitialized(owner) {
		return errors.New("fork ending contention requires a PostgreSQL fixture")
	}
	if err := validateSelectedForkStorageIdentity(child); err != nil {
		return err
	}
	holder, err := owner.backend.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer holder.Rollback()
	gate, err := owner.backend.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer gate.Rollback()
	var holderPID, gatePID int
	for tx, pid := range map[*sql.Tx]*int{holder: &holderPID, gate: &gatePID} {
		if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(pid); err != nil {
			return err
		}
	}
	if _, err := holder.ExecContext(ctx, `UPDATE author_activity_order SET last_sequence=last_sequence WHERE singleton_id=1`); err != nil {
		return err
	}
	var running []<-chan struct{}
	defer func() {
		_ = holder.Rollback()
		_ = gate.Rollback()
		for _, done := range running {
			<-done
		}
	}()
	start := func(fn func()) <-chan struct{} {
		done := make(chan struct{})
		running = append(running, done)
		go func() { defer close(done); fn() }()
		return done
	}
	winnerDone := start(winner)
	winnerPID, err := waitForkEndingBlocker(ctx, owner, winnerDone, "%FROM author_activity_order%", holderPID, holderPID, 0)
	if err != nil {
		return err
	}
	var gateErr error
	gateDone := start(func() {
		var found string
		gateErr = gate.QueryRowContext(ctx, `SELECT run_id::text FROM runs WHERE run_id=$1 FOR UPDATE`, child).Scan(&found)
	})
	if _, err := waitForkEndingBlocker(ctx, owner, gateDone, "%FROM runs%", winnerPID, winnerPID, 0); err != nil {
		return err
	}
	loserDone := start(contender)
	if _, err := waitForkEndingBlocker(ctx, owner, loserDone, "%FROM runs%", winnerPID, gatePID, gatePID); err != nil {
		return err
	}
	if err := holder.Commit(); err != nil {
		return err
	}
	<-winnerDone
	<-gateDone
	if gateErr != nil {
		return gateErr
	}
	observe()
	return gate.Rollback()
}

func waitForkEndingBlocker(ctx context.Context, owner *PostgresStore, done <-chan struct{}, query string, first, second, exclude int) (int, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var pid int
		err := owner.backend.QueryRowContext(ctx, `SELECT COALESCE(MIN(pid), 0) FROM pg_stat_activity
			WHERE datname=current_database() AND query LIKE $1 AND pid<>$4
			AND ($2=ANY(pg_blocking_pids(pid)) OR $3=ANY(pg_blocking_pids(pid)))`, query, first, second, exclude).Scan(&pid)
		if err != nil || pid != 0 {
			return pid, err
		}
		select {
		case <-done:
			return 0, fmt.Errorf("fork mutation returned before waiting on %s", query)
		case <-ctx.Done():
			return 0, fmt.Errorf("fork mutation did not wait on %s: %w", query, ctx.Err())
		case <-ticker.C:
		}
	}
}
