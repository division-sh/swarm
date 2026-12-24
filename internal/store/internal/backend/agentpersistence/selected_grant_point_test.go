package agentpersistence

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

func TestSelectedGenerationGrantExecutionRequiresExactForkPointBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var db *sql.DB
			if backend == "postgres" {
				_, opened, cleanup := testutil.StartEmptyPostgres(t)
				db = opened
				t.Cleanup(cleanup)
			} else {
				opened, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "grant.db"))
				if err != nil {
					t.Fatal(err)
				}
				db = opened
				t.Cleanup(func() { _ = db.Close() })
			}
			db.SetMaxOpenConns(1)
			if backend == "postgres" {
				db.SetMaxOpenConns(2)
			}
			for _, ddl := range []string{
				`CREATE TABLE runs (run_id TEXT PRIMARY KEY, bundle_hash TEXT NOT NULL, status TEXT NOT NULL)`,
				`CREATE TABLE run_fork_selected_contract_bindings (
					binding_id TEXT PRIMARY KEY, fork_run_id TEXT NOT NULL, source_run_id TEXT NOT NULL,
					fork_point_kind TEXT NOT NULL, fork_revision BIGINT NOT NULL, fork_event_id TEXT,
					mode TEXT NOT NULL, bundle_hash TEXT)`,
				`CREATE TABLE run_fork_selected_contract_runtime_executions (
					execution_id TEXT PRIMARY KEY, binding_id TEXT NOT NULL, fork_run_id TEXT NOT NULL,
					source_run_id TEXT NOT NULL, fork_point_kind TEXT NOT NULL, fork_revision BIGINT NOT NULL,
					fork_event_id TEXT, generation BIGINT NOT NULL, fence_generation BIGINT NOT NULL,
					execution_owner TEXT NOT NULL, admission_fingerprint TEXT NOT NULL,
					container_plan_fingerprint TEXT NOT NULL, actor_census_fingerprint TEXT NOT NULL,
					effective_config_fingerprint TEXT NOT NULL, declaration_plan_fingerprint TEXT NOT NULL,
					declaration_plan TEXT NOT NULL, preparation_fingerprint TEXT NOT NULL,
					preparation_binding TEXT NOT NULL, state TEXT NOT NULL, lease_expires_at TIMESTAMPTZ NOT NULL, failure TEXT)`,
				`CREATE TABLE run_fork_operations (
					operation_id TEXT PRIMARY KEY, selected_binding_id TEXT, fork_run_id TEXT, source_run_id TEXT,
					fork_point_kind TEXT, fork_revision BIGINT, fork_event_id TEXT, state TEXT, result_json TEXT, failure_json TEXT, request_json TEXT)`,
				`CREATE TABLE agent_sessions (
					session_id TEXT, run_id TEXT, agent_id TEXT, agent_name_owner TEXT, agent_name_source TEXT,
					agent_route_presence TEXT, flow_scope_key TEXT, flow_instance_id TEXT, flow_instance TEXT,
					memory_enabled BOOLEAN, successor_session_id TEXT, status TEXT, termination_reason TEXT,
					conversation TEXT, runtime_state TEXT)`,
				`CREATE TABLE run_fork_operation_live_parents (
					operation_id TEXT PRIMARY KEY, selected_binding_id TEXT, fork_run_id TEXT, source_run_id TEXT,
					fork_point_kind TEXT, fork_revision BIGINT, fork_event_id TEXT)`,
				`CREATE TABLE run_fork_selected_contract_execution_live_parents (
					execution_id TEXT PRIMARY KEY, binding_id TEXT NOT NULL, fork_run_id TEXT NOT NULL,
					source_run_id TEXT NOT NULL, fork_point_kind TEXT NOT NULL, fork_revision BIGINT NOT NULL,
					fork_event_id TEXT, generation BIGINT NOT NULL)`,
			} {
				if _, err := db.Exec(ddl); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			for _, status := range []string{"completed", "failed", "live", "running"} {
				t.Run("memory/"+status, func(t *testing.T) {
					source, child := uuid.NewString(), uuid.NewString()
					point := runfork.RunForkPoint{Kind: runfork.RunForkPointStateRevision, Revision: 1}
					raw, err := canonicaljson.Bytes(runfork.ForkOperationRequest{SourceRunID: source, ResolvedPoint: &point})
					if err != nil {
						t.Fatal(err)
					}
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback()
					if _, err := tx.ExecContext(ctx, `INSERT INTO runs VALUES ($1,'bundle',$2)`, source, status); err != nil {
						t.Fatal(err)
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO run_fork_operations
						(operation_id,fork_run_id,source_run_id,fork_point_kind,state,request_json)
						VALUES ($1,$2,$3,'state_revision','materialized',$4)`, uuid.NewString(), child, source, string(raw)); err != nil {
						t.Fatal(err)
					}
					fields := agentidentity.StorageFields{RunID: child, AgentID: "new-agent"}
					err = copyForkMemoryTx(ctx, tx, nil, fields, time.Now(), backend == "sqlite")
					var refusal *runfork.RefusalError
					if status == "live" || status == "running" {
						if !errors.As(err, &refusal) || refusal.Name != runfork.RefusalSourceResumedDuringCopy {
							t.Fatalf("expected resumed source: %v", err)
						}
					} else if err != nil {
						t.Fatalf("terminal source without a matching session: %v", err)
					}
				})
			}
			for _, arm := range []struct {
				kind     string
				revision int64
				eventID  any
				status   string
			}{
				{"event", 2, uuid.NewString(), "running"},
				{"deployment_revision", 3, nil, "running"},
				{"event", 2, uuid.NewString(), "paused"},
				{"event", 2, uuid.NewString(), "stopped"},
			} {
				forkID, sourceID, bindingID, executionID := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
				const bundleHash = "bundle-v2:sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
				if _, err := db.ExecContext(ctx, `INSERT INTO runs VALUES ($1,$2,$3)`, forkID, bundleHash, arm.status); err != nil {
					t.Fatal(err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_bindings VALUES ($1,$2,$3,$4,$5,$6,'selected_contracts',NULL)`,
					bindingID, forkID, sourceID, arm.kind, arm.revision, arm.eventID); err != nil {
					t.Fatal(err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_runtime_executions VALUES
					($1,$2,$3,$4,$5,$6,$7,1,1,'owner',$9,$9,$9,$9,$9,'{}',$9,'{}','running',$8,NULL)`,
					executionID, bindingID, forkID, sourceID, arm.kind, arm.revision, arm.eventID, time.Now().Add(time.Hour), "sha256:"+strings.Repeat("1", 64)); err != nil {
					t.Fatal(err)
				}
				pair := func() {
					t.Helper()
					if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_execution_live_parents
						SELECT execution_id,binding_id,fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,generation
						FROM run_fork_selected_contract_runtime_executions WHERE execution_id=$1`, executionID); err != nil {
						t.Fatal(err)
					}
				}
				pair()
				binding := startupownership.SelectedForkGrantBinding{ExecutionID: executionID}
				var observed startupownership.GrantEvidence
				load := func(want bool) {
					t.Helper()
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback()
					row, err := loadSelectedForkGrantExecutionTx(ctx, tx, binding, backend == "sqlite")
					if want && (err != nil || row.Binding.ForkRunID != forkID || row.BundleHash != bundleHash) {
						t.Fatalf("exact %s point refused: row=%+v err=%v", arm.kind, row, err)
					}
					if want && backend == "postgres" {
						readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
						defer cancel()
						reader, err := db.BeginTx(readCtx, nil)
						if err != nil {
							t.Fatal(err)
						}
						defer reader.Rollback()
						if _, err := reader.ExecContext(readCtx, `SET LOCAL lock_timeout='250ms'`); err != nil {
							t.Fatal(err)
						}
						if _, err := loadSelectedForkGrantExecutionTx(readCtx, reader, binding, false); err != nil {
							t.Fatalf("concurrent selected generation proof required an exclusive lock: %v", err)
						}
					}
					if !want && err == nil {
						t.Fatalf("contradictory %s point admitted", arm.kind)
					}
					if want {
						grant := startupownership.GrantEvidence{GrantID: uuid.NewString(), ProcessAuthorityID: uuid.NewString(), ProcessOwnerID: "owner",
							ProcessBootID: uuid.NewString(), RuntimeInstanceID: uuid.NewString(), RuntimeGeneration: 1,
							BundleHash: bundleHash, StateVersion: 1, State: startupownership.GrantAdmitted, SelectedFork: &row.Binding}
						observed = grant
						// A real read-only transaction must not acquire the mutation
						// fence or FOR UPDATE locks. Observation never authorizes work.
						_ = tx.Rollback()
						read, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
						if err != nil {
							t.Fatal(err)
						}
						defer read.Rollback()
						active, err := ObserveSelectedForkGenerationGrantTx(ctx, read, grant, backend == "sqlite")
						if err != nil || active != (arm.status == "running") {
							t.Fatalf("selected %s read-only observation status=%s active=%t error=%v", arm.kind, arm.status, active, err)
						}
						wrong := *grant.SelectedFork
						wrong.FenceGeneration++
						grant.SelectedFork = &wrong
						if active, err := ObserveSelectedForkGenerationGrantTx(ctx, read, grant, backend == "sqlite"); err != nil || active {
							t.Fatalf("read-only observation borrowed a replaced fence: active=%t error=%v", active, err)
						}
					}
				}
				load(true)
				if _, err := db.ExecContext(ctx, `DELETE FROM run_fork_selected_contract_execution_live_parents WHERE execution_id=$1`, executionID); err != nil {
					t.Fatal(err)
				}
				load(false)
				if arm.status == "running" {
					read, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
					if err != nil {
						t.Fatal(err)
					}
					active, err := ObserveSelectedForkGenerationGrantTx(ctx, read, observed, backend == "sqlite")
					_ = read.Rollback()
					if err == nil || active || !strings.Contains(err.Error(), "lacks its exact live-parent association") {
						t.Fatalf("missing pair became ordinary read-only ineligibility: active=%t error=%v", active, err)
					}
				}
				pair()
				load(true)
				if _, err := db.ExecContext(ctx, `UPDATE run_fork_selected_contract_execution_live_parents SET generation=generation+1 WHERE execution_id=$1`, executionID); err != nil {
					t.Fatal(err)
				}
				load(false)
				if _, err := db.ExecContext(ctx, `UPDATE run_fork_selected_contract_execution_live_parents SET generation=generation-1 WHERE execution_id=$1`, executionID); err != nil {
					t.Fatal(err)
				}
				load(true)
				if _, err := db.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions SET fork_revision=fork_revision+1 WHERE execution_id=$1`, executionID); err != nil {
					t.Fatal(err)
				}
				load(false)
				if _, err := db.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions SET fork_revision=fork_revision-1, fork_point_kind='event' WHERE execution_id=$1`, executionID); err != nil {
					t.Fatal(err)
				}
				if arm.kind == "deployment_revision" {
					load(false)
				}
				if _, err := db.ExecContext(ctx, `UPDATE run_fork_selected_contract_runtime_executions SET fork_point_kind=$2, fork_event_id=$3 WHERE execution_id=$1`,
					executionID, arm.kind, uuid.NewString()); err != nil {
					t.Fatal(err)
				}
				load(false)
			}
		})
	}
}
