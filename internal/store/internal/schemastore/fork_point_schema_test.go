package schemastore

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	postgresbackend "github.com/division-sh/swarm/internal/store/internal/backend/postgres"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

func TestForkPointSchemaClosedArmsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			db := bootstrappedForkPointSchemaDB(t, backend)
			ctx := context.Background()
			sourceRunID := uuid.NewString()
			source, _ := sourceartifactfixture.Rooted(t, "fork-schema", sourceartifactfixture.Artifact())
			bundleHash := source.Admission().BundleHash()
			if _, err := db.ExecContext(ctx, `INSERT INTO runs (run_id,bundle_hash,origin_kind,source_root_directory) VALUES ($1,$2,'scenario_setup',$3)`, sourceRunID, bundleHash, source.Admission().RootDirectory()); err != nil {
				t.Fatalf("create source run: %v", err)
			}
			t.Run("one_live_run_per_flow", func(t *testing.T) {
				verifyLiveRunSelectionConstraint(t, db, bundleHash, source.Admission().RootDirectory())
			})
			t.Run("activity_execution_binding", func(t *testing.T) {
				verifyActivityExecutionBindingColumn(t, db, sourceRunID)
			})
			eventID := uuid.NewString()
			otherEventID := uuid.NewString()
			createdAt := time.Now().UTC()
			runOwnerKey := "COALESCE('run:' || CAST($2 AS TEXT), '')"
			if backend == "postgres" {
				runOwnerKey = "COALESCE('run:' || CAST($2::uuid AS TEXT), '')"
			}
			insertSourceEvent := func(id string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, `INSERT INTO events
				(event_class,event_id,run_id,event_name,scope,payload,payload_bytes,payload_schema_bundle_hash,
				 payload_schema_event_key,payload_schema_digest,payload_schema_class,execution_mode,chain_depth,
				 produced_by,produced_by_type,created_at,routing_source_kind,routing_source_authority,
				 source_route,target_route,target_set,route_settlement,run_owner_key)
				VALUES ('root_ingress',$1,$2,'test.received','global','{}',$3,$4,'test.received',$5,
				'schema_less','live',0,'external','external',$6,'external_ingress','test',
				'{"flow_path":"."}','{}','[]','{}',`+runOwnerKey+`)`, id, sourceRunID, []byte("{}"), bundleHash, "sha256:"+strings.Repeat("b", 64), createdAt); err != nil {
					t.Fatalf("create source event: %v", err)
				}
			}
			insertSourceEvent(eventID)
			insertSourceEvent(otherEventID)
			var directory string
			if err := db.QueryRowContext(ctx, `SELECT source_root_directory FROM runs WHERE run_id=$1`, sourceRunID).Scan(&directory); err != nil {
				t.Fatal(err)
			}
			insertForkRun := func(kind string, revision int64, eventID any) (string, error) {
				t.Helper()
				runID := uuid.NewString()
				_, err := db.ExecContext(ctx, `INSERT INTO runs
					(run_id,bundle_hash,origin_kind,forked_from_run_id,forked_from_point_kind,forked_from_revision,forked_from_event_id,source_root_directory)
					VALUES ($1,$2,'fork_materialization',$3,$4,$5,$6,$7)`, runID, bundleHash, sourceRunID, kind, revision, eventID, directory)
				return runID, err
			}
			eventRunID, err := insertForkRun("event", 1, eventID)
			if err != nil {
				t.Fatalf("event fork lineage refused: %v", err)
			}
			deploymentRunID, err := insertForkRun("deployment_revision", 2, nil)
			if err != nil {
				t.Fatalf("deployment revision lineage refused: %v", err)
			}
			stateRunID, err := insertForkRun("state_revision", 2, nil)
			if err != nil {
				t.Fatalf("state revision lineage refused: %v", err)
			}
			t.Run("activity_reply_live_parents", func(t *testing.T) {
				verifyActivityReplyLiveParents(t, db, backend, sourceRunID, deploymentRunID, eventID)
			})
			for _, invalid := range []struct {
				name, kind string
				revision   int64
				eventID    any
			}{
				{"event_without_id", "event", 1, nil},
				{"deployment_with_id", "deployment_revision", 1, uuid.NewString()},
				{"zero_revision", "deployment_revision", 0, nil},
				{"state_with_id", "state_revision", 2, eventID},
				{"state_zero_revision", "state_revision", 0, nil},
				{"unknown_kind", "unknown", 1, nil},
			} {
				t.Run(invalid.name, func(t *testing.T) {
					if _, err := insertForkRun(invalid.kind, invalid.revision, invalid.eventID); err == nil {
						t.Fatal("contradictory fork lineage committed")
					}
				})
			}
			bindingID := uuid.NewString()
			insertBinding := func(id, kind string, eventID any) error {
				t.Helper()
				_, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_bindings
					(binding_id,fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,mode,target_bundle_hash,source_root_directory)
					VALUES ($1,$2,$3,$4,2,$5,'selected_contracts',$6,$7)`, id, deploymentRunID, sourceRunID, kind, eventID, bundleHash, directory)
				return err
			}
			if err := insertBinding(uuid.NewString(), "event", nil); err == nil {
				t.Fatal("event binding without fork event committed")
			}
			if err := insertBinding(bindingID, "deployment_revision", nil); err != nil {
				t.Fatalf("deployment binding refused: %v", err)
			}
			insertOperation := func(id, kind string, eventID any) error {
				t.Helper()
				_, err := db.ExecContext(ctx, `INSERT INTO run_fork_operations
					(operation_id,actor,transport_hash,semantic_hash,request_json,source_run_id,fork_point_kind,fork_revision,fork_event_id,fork_run_id,selected_binding_id,state)
					VALUES ($1,'actor','transport','semantic','{}',$2,$3,2,$4,$5,$6,'materialized')`, id, sourceRunID, kind, eventID, deploymentRunID, bindingID)
				return err
			}
			if err := insertOperation(uuid.NewString(), "event", nil); err == nil {
				t.Fatal("event operation without fork event committed")
			}
			if err := insertOperation(uuid.NewString(), "deployment_revision", nil); err != nil {
				t.Fatalf("deployment operation refused: %v", err)
			}
			fingerprint := "sha256:" + strings.Repeat("a", 64)
			insertExecution := func(kind string, eventID any) error {
				t.Helper()
				_, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_runtime_executions
					(execution_id,fork_run_id,source_run_id,binding_id,fork_point_kind,fork_revision,fork_event_id,generation,
					 executable_coordinate_fingerprint,admission_fingerprint,container_plan_fingerprint,actor_census_fingerprint,
					 effective_config_fingerprint,declaration_plan_fingerprint,declaration_plan,preparation_fingerprint,preparation_binding,state,terminal_at)
					VALUES ($1,$2,$3,$4,$5,2,$6,1,'executable','admission','container','actors','config',$7,'{}',$7,'{}','failed',CURRENT_TIMESTAMP)`,
					uuid.NewString(), deploymentRunID, sourceRunID, bindingID, kind, eventID, fingerprint)
				return err
			}
			if err := insertExecution("event", nil); err == nil {
				t.Fatal("event runtime execution without fork event committed")
			}
			if err := insertExecution("deployment_revision", nil); err != nil {
				t.Fatalf("deployment runtime execution refused: %v", err)
			}
			t.Run("state_revision_selected_owners", func(t *testing.T) {
				stateBindingID := uuid.NewString()
				if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_bindings
					(binding_id,fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,mode,target_bundle_hash,source_root_directory)
					VALUES ($1,$2,$3,'state_revision',2,NULL,'selected_contracts',$4,$5)`, stateBindingID, stateRunID, sourceRunID, bundleHash, directory); err != nil {
					t.Fatalf("state revision binding refused: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_operations
					(operation_id,actor,transport_hash,semantic_hash,request_json,source_run_id,fork_point_kind,fork_revision,fork_event_id,fork_run_id,selected_binding_id,state)
					VALUES ($1,'actor','state-transport','state-semantic','{}',$2,'state_revision',2,NULL,$3,$4,'materialized')`,
					uuid.NewString(), sourceRunID, stateRunID, stateBindingID); err != nil {
					t.Fatalf("state revision operation refused: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_runtime_executions
					(execution_id,fork_run_id,source_run_id,binding_id,fork_point_kind,fork_revision,fork_event_id,generation,
					 executable_coordinate_fingerprint,admission_fingerprint,container_plan_fingerprint,actor_census_fingerprint,
					 effective_config_fingerprint,declaration_plan_fingerprint,declaration_plan,preparation_fingerprint,preparation_binding,state,terminal_at)
					VALUES ($1,$2,$3,$4,'state_revision',2,NULL,1,'state-executable','state-admission','state-container','state-actors','state-config',$5,'{}',$5,'{}','failed',CURRENT_TIMESTAMP)`,
					uuid.NewString(), stateRunID, sourceRunID, stateBindingID, fingerprint); err != nil {
					t.Fatalf("state revision execution refused: %v", err)
				}
			})
			eventBindingID := uuid.NewString()
			if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_bindings
				(binding_id,fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,mode,target_bundle_hash,source_root_directory)
				VALUES ($1,$2,$3,'event',1,$4,'selected_contracts',$5,$6)`, eventBindingID, eventRunID, sourceRunID, eventID, bundleHash, directory); err != nil {
				t.Fatalf("event binding refused: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_operations
				(operation_id,actor,transport_hash,semantic_hash,request_json,source_run_id,fork_point_kind,fork_revision,fork_event_id,fork_run_id,selected_binding_id,state)
				VALUES ($1,'actor','event-transport','event-semantic','{}',$2,'event',1,$3,$4,$5,'materialized')`,
				uuid.NewString(), sourceRunID, eventID, eventRunID, eventBindingID); err != nil {
				t.Fatalf("event operation refused: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_runtime_executions
				(execution_id,fork_run_id,source_run_id,binding_id,fork_point_kind,fork_revision,fork_event_id,generation,
				 executable_coordinate_fingerprint,admission_fingerprint,container_plan_fingerprint,actor_census_fingerprint,
				 effective_config_fingerprint,declaration_plan_fingerprint,declaration_plan,preparation_fingerprint,preparation_binding,state,terminal_at)
				VALUES ($1,$2,$3,$4,'event',1,$5,1,'event-executable','event-admission','event-container','event-actors','event-config',$6,'{}',$6,'{}','failed',CURRENT_TIMESTAMP)`,
				uuid.NewString(), eventRunID, sourceRunID, eventBindingID, eventID, fingerprint); err != nil {
				t.Fatalf("event runtime execution refused: %v", err)
			}
			t.Run("exact_live_parent_pairs", func(t *testing.T) {
				verifyForkLiveParentPairs(t, db, eventID, otherEventID)
			})
			t.Run("selected_grant_exact_execution", func(t *testing.T) {
				verifySelectedGrantExactExecution(t, db, bundleHash, deploymentRunID, bindingID, eventBindingID)
			})
			t.Run("turn_exact_live_parents", func(t *testing.T) {
				verifyTurnLiveParents(t, db, bundleHash, deploymentRunID, sourceRunID)
			})
			t.Run("selected_surface_projection", func(t *testing.T) {
				verifySelectedSurfaceProjection(t, db, deploymentRunID, eventRunID)
			})
			t.Run("selected_completion_reference_pairs", func(t *testing.T) {
				verifySelectedCompletionReferencePairs(t, db, deploymentRunID, eventRunID)
			})
			insertRoute := func(forkRunID, kind string, revision int64, forkEventID any) error {
				t.Helper()
				_, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_route_recoveries
					(fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,
					 owner,runtime_recovery_owner,mode,route_topology_owner,recipient_planning_owner,
					 frontier_evidence_fingerprint,route_topology_fingerprint,recipient_planning_fingerprint,
					 route_topology,recipient_planning)
					VALUES ($1,$2,$3,$4,$5,'route-owner','runtime-owner','selected_contracts',
					 'topology-owner','planning-owner','frontier','topology','planning','{}','{}')`,
					forkRunID, sourceRunID, kind, revision, forkEventID)
				return err
			}
			for _, invalid := range []struct {
				kind     string
				revision int64
				eventID  any
			}{
				{"event", 1, nil},
				{"deployment_revision", 2, eventID},
				{"deployment_revision", 0, nil},
				{"unknown", 2, nil},
			} {
				if err := insertRoute(deploymentRunID, invalid.kind, invalid.revision, invalid.eventID); err == nil {
					t.Fatalf("contradictory route recovery point committed: %+v", invalid)
				}
			}
			if err := insertRoute(deploymentRunID, "deployment_revision", 2, nil); err != nil {
				t.Fatalf("deployment route recovery refused: %v", err)
			}
			if err := insertRoute(eventRunID, "event", 1, eventID); err != nil {
				t.Fatalf("event route recovery refused: %v", err)
			}
			insertDivergence := func(forkRunID, kind string, revision int64, forkEventID any) error {
				t.Helper()
				_, err := db.ExecContext(ctx, `INSERT INTO run_fork_selected_contract_branch_divergences
					(fork_run_id,source_run_id,fork_point_kind,fork_revision,fork_event_id,owner,policy,
					 source_run_status_at_activation,source_run_status_after_activation)
					VALUES ($1,$2,$3,$4,$5,'branch-owner','selected_contract_source_advanced_branch','running','running')`,
					forkRunID, sourceRunID, kind, revision, forkEventID)
				return err
			}
			for _, invalid := range []struct {
				kind     string
				revision int64
				eventID  any
			}{
				{"event", 1, nil},
				{"deployment_revision", 2, eventID},
				{"deployment_revision", 0, nil},
				{"unknown", 2, nil},
			} {
				if err := insertDivergence(deploymentRunID, invalid.kind, invalid.revision, invalid.eventID); err == nil {
					t.Fatalf("contradictory branch divergence point committed: %+v", invalid)
				}
			}
			if err := insertDivergence(deploymentRunID, "deployment_revision", 2, nil); err != nil {
				t.Fatalf("deployment branch divergence refused: %v", err)
			}
			if err := insertDivergence(eventRunID, "event", 1, eventID); err != nil {
				t.Fatalf("event branch divergence refused: %v", err)
			}
			for _, route := range []struct {
				runID, kind, eventID string
				revision             int64
			}{
				{deploymentRunID, "deployment_revision", "", 2},
				{eventRunID, "event", eventID, 1},
			} {
				var kind, recoveredEventID string
				var revision int64
				if err := db.QueryRowContext(ctx, `SELECT fork_point_kind,fork_revision,COALESCE(CAST(fork_event_id AS TEXT),'')
					FROM run_fork_selected_contract_route_recoveries WHERE fork_run_id=$1`, route.runID).
					Scan(&kind, &revision, &recoveredEventID); err != nil {
					t.Fatal(err)
				}
				if kind != route.kind || revision != route.revision || recoveredEventID != route.eventID {
					t.Fatalf("route recovery point = (%s,%d,%s), want %+v", kind, revision, recoveredEventID, route)
				}
				var branchEventID sql.NullString
				if err := db.QueryRowContext(ctx, `SELECT fork_point_kind,fork_revision,CAST(fork_event_id AS TEXT)
					FROM run_fork_selected_contract_branch_divergences WHERE fork_run_id=$1`, route.runID).
					Scan(&kind, &revision, &branchEventID); err != nil {
					t.Fatal(err)
				}
				if kind != route.kind || revision != route.revision || branchEventID.String != route.eventID || branchEventID.Valid != (route.kind == "event") {
					t.Fatalf("branch divergence point = (%s,%d,%+v), want %+v", kind, revision, branchEventID, route)
				}
			}
		})
	}
}

func verifyLiveRunSelectionConstraint(t *testing.T, db *sql.DB, bundleHash, rootDirectory string) {
	t.Helper()
	ctx := context.Background()
	first, sibling := uuid.NewString(), uuid.NewString()
	insert := `INSERT INTO runs (run_id,bundle_hash,origin_kind,flow_path,status,source_root_directory)
		VALUES ($1,$2,'deployment',$3,$4,$5)`
	for _, row := range []struct{ id, flow, status string }{
		{first, "orders", "live"},
		{sibling, "orders", "paused"},
		{uuid.NewString(), "support", "live"},
	} {
		if _, err := db.ExecContext(ctx, insert, row.id, bundleHash, row.flow, row.status, rootDirectory); err != nil {
			t.Fatalf("create %s run for %s: %v", row.status, row.flow, err)
		}
	}
	if _, err := db.ExecContext(ctx, insert, uuid.NewString(), bundleHash, "orders", "live", rootDirectory); err == nil {
		t.Fatal("two live runs claimed the same flow")
	}
	if _, err := db.ExecContext(ctx, insert, uuid.NewString(), bundleHash, "", "live", rootDirectory); err == nil {
		t.Fatal("live run without a flow was admitted")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET status='paused' WHERE run_id=$1`, first); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE runs SET status='live' WHERE run_id=$1`, sibling); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var selected string
	if err := db.QueryRowContext(ctx, `SELECT run_id FROM runs WHERE flow_path=$1 AND status='live'`, "orders").Scan(&selected); err != nil || selected != first {
		t.Fatalf("rollback changed live selection: selected=%s error=%v", selected, err)
	}
}

// Schema constraints share this existing physical prerequisite fixture; adding
// a new matrix must not create a second run/event constructor.
func seedForkPointSchemaRunAndEvent(t *testing.T, db *sql.DB) (sourceRunID, eventID, bundleHash string) {
	t.Helper()
	ctx := context.Background()
	sourceRunID = uuid.NewString()
	source, _ := sourceartifactfixture.Rooted(t, "fork-schema", sourceartifactfixture.Artifact())
	bundleHash = source.Admission().BundleHash()
	if _, err := db.ExecContext(ctx, `INSERT INTO runs (run_id,bundle_hash,origin_kind,source_root_directory) VALUES ($1,$2,'scenario_setup',$3)`, sourceRunID, bundleHash, source.Admission().RootDirectory()); err != nil {
		t.Fatalf("create source run: %v", err)
	}
	eventID = uuid.NewString()
	if _, err := db.ExecContext(ctx, `INSERT INTO events
		(event_class,event_id,run_id,event_name,scope,payload,payload_bytes,payload_schema_bundle_hash,
		 payload_schema_event_key,payload_schema_digest,payload_schema_class,execution_mode,chain_depth,
		 produced_by,produced_by_type,created_at,routing_source_kind,routing_source_authority,
		 source_route,target_route,target_set,route_settlement,run_owner_key)
		VALUES ('root_ingress',$1,$2,'test.received','global','{}',$3,$4,'test.received',$5,
		'schema_less','live',0,'external','external',CURRENT_TIMESTAMP,'external_ingress','test',
		'{"flow_path":"."}','{}','[]','{}',$6)`, eventID, sourceRunID, []byte("{}"), bundleHash, "sha256:"+strings.Repeat("b", 64), "run:"+sourceRunID); err != nil {
		t.Fatalf("create source event: %v", err)
	}
	return sourceRunID, eventID, bundleHash
}

func bootstrappedForkPointSchemaDB(t *testing.T, backend string) *sql.DB {
	t.Helper()
	ctx := context.Background()
	spec := loadPlatformSpecForSQLiteSchemaTest(t)
	plans, err := GeneratePlatformTableDDLs(spec)
	if err != nil {
		t.Fatal(err)
	}
	request := SchemaBootstrapRequest{PlatformPlans: plans, Origin: RuntimeStoreOrigin{
		SwarmVersion: "fork-point-schema-test", PlatformVersion: spec.Platform.Version, CreatedAt: time.Now().UTC(),
	}}
	if backend == "postgres" {
		_, db, cleanup := testutil.StartEmptyPostgres(t)
		t.Cleanup(cleanup)
		owner, err := postgresbackend.New(db)
		if err != nil {
			t.Fatal(err)
		}
		store, err := NewPostgres(owner)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.BootstrapSchema(ctx, request); err != nil {
			t.Fatal(err)
		}
		return db
	}
	store, err := NewSQLite(filepath.Join(t.TempDir(), ".swarm", "dev.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.BootstrapSchema(ctx, request); err != nil {
		t.Fatal(err)
	}
	return store.backend.ConstructionHandle()
}
