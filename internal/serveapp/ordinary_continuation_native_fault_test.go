package serveapp

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/store/storetest"
)

func TestOrdinaryContinuationNativeStoreFailureFencesRuntimeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			opts, start := clockDeploymentHarness(t, backend, writeServedEventPublishFollowUpFixture(t))
			opts.TestLLMRuntime = servedNoopLLMRuntime{}
			var db *sql.DB
			var selected any
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
				db, _, _ = selectedRuntimeStoreForTest(t, p)
				selected = p.deps.EventStore
			})
			process, _ := start()
			rt := servedTestProcessRuntime(t, process)
			coord, ok := rt.Bus.DeliveryContinuationOwner().(*deliverycontinuation.Coordinator)
			authority, err := rt.Bus.DeliveryAuthority()
			if !ok || err != nil || authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime || !rt.Manager.IsRunning() {
				t.Fatalf("expected a live ordinary continuation owner, kind=%v err=%v", authority.Kind(), err)
			}
			probe := storetest.CollectTransactions(t, selected, storetest.TransactionProbeOptions{})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := coord.Synchronize(ctx); err != nil {
				t.Fatalf("healthy continuation scan: %v", err)
			}

			// Withhold only the scan column in this test's own database. The native
			// driver, read transaction and ordinary coordinator all remain real.
			if _, err := db.ExecContext(ctx, `ALTER TABLE event_deliveries RENAME COLUMN continuation_handoff_at TO r342_held_handoff_at`); err != nil {
				t.Fatal(err)
			}
			restore := sync.OnceFunc(func() {
				restoreCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				if _, err := db.ExecContext(restoreCtx, `ALTER TABLE event_deliveries RENAME COLUMN r342_held_handoff_at TO continuation_handoff_at`); err != nil {
					t.Errorf("restore scan column: %v", err)
				}
			})
			t.Cleanup(restore)
			code := requireContinuationNativeCode(t, backend, coord.Synchronize(ctx))
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for rt.Manager.IsRunning() {
				select {
				case <-ctx.Done():
					t.Fatal("runtime stayed live after its ordinary coordinator failed")
				case <-tick.C:
				}
			}
			lease, err := rt.WorkOccurrence().Begin(ctx)
			if lease != nil {
				_ = lease.Done()
			}
			if !errors.Is(err, worklifetime.ErrAdmissionFenced) {
				t.Fatalf("the failed runtime did not fence work: %v", err)
			}
			if err := probe.StopAndJoin(ctx); err != nil {
				t.Fatal(err)
			}
			scan := probe.Snapshot().ByOperation[storetest.TransactionDeliveryContinuationScan]
			if scan.ReadCommits == 0 || scan.Failed != 1 {
				t.Fatalf("native scan receipt: commits=%d failures=%d", scan.ReadCommits, scan.Failed)
			}
			restore()
			t.Logf("ordinary runtime fenced before serve stop: native code=%s; scan commits=%d failures=%d", code, scan.ReadCommits, scan.Failed)
			process.stop()
		})
	}
}

func requireContinuationNativeCode(t *testing.T, backend string, err error) string {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "scan delivery continuations") {
		t.Fatalf("ordinary coordinator did not return the native scan error: %v", err)
	}
	if backend == "postgres" {
		var pg interface{ SQLState() string }
		if !errors.As(err, &pg) || pg.SQLState() != "42703" {
			t.Fatalf("want PostgreSQL undefined-column SQLSTATE, got %v", err)
		}
		return pg.SQLState()
	}
	var sqlite interface{ Code() int }
	if !errors.As(err, &sqlite) || sqlite.Code() != 1 {
		t.Fatalf("want SQLite SQLITE_ERROR, got %v", err)
	}
	return "SQLITE_ERROR (1)"
}
