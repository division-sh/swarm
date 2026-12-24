package runtimepersistence_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
)

// The owner check locks the run, then the source-set head; the flow grant locks
// the head, then the run. An inbound post waiting for the run queues them.
func TestFlowGrantRunAndSourceSetHeadLockOrderPostgres(t *testing.T) {
	f := newDynamicFlowCreationAtomicityFixture(t, "postgres")
	steps := map[string]func(context.Context) error{
		"owner": func(ctx context.Context) error {
			ownership, err := f.grant.InspectRunExecutionOwnership(ctx, f.runID)
			if err == nil && ownership != runtimemanager.RunExecutionOwned {
				err = fmt.Errorf("ownership=%v", ownership)
			}
			return err
		},
		"grant": func(ctx context.Context) error {
			return f.selected.VerifyDynamicFlowRuntimeActivationAttempt(ctx, f.attempt)
		},
		"post": func(ctx context.Context) error {
			tx, err := f.db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			_, err = tx.ExecContext(ctx, `SELECT 1 FROM runs WHERE run_id=$1::uuid FOR UPDATE`, f.runID)
			return err
		},
	}
	for _, order := range []string{
		"owner post grant", "owner grant post", "post owner grant",
		"post grant owner", "grant owner post", "grant post owner",
	} {
		t.Run(strings.ReplaceAll(order, " ", "_"), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(f.ctx, 30*time.Second)
			defer cancel()
			earlier, err := f.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = earlier.Rollback() }()
			if _, err := earlier.ExecContext(ctx, `SELECT 1 FROM runs WHERE run_id=$1::uuid FOR UPDATE`, f.runID); err != nil {
				t.Fatal(err)
			}
			type outcome struct {
				name string
				err  error
			}
			done := make(chan outcome, len(steps))
			for i, name := range strings.Fields(order) {
				go func() { done <- outcome{name, steps[name](ctx)} }()
				for waiting := 0; waiting != i+1; time.Sleep(time.Millisecond) {
					if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`).Scan(&waiting); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := earlier.Rollback(); err != nil {
				t.Fatal(err)
			}
			for range steps {
				if got := <-done; got.err != nil {
					t.Errorf("%s: %v", got.name, got.err)
				}
			}
		})
	}
}
