package schemastore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	postgresbackend "github.com/division-sh/swarm/internal/store/internal/backend/postgres"
	"github.com/division-sh/swarm/tests/support/testutil"
)

func TestRegisteredAcknowledgementSchemaRefusesUpgradeAndDowngrade(t *testing.T) {
	spec := loadPlatformSpecForSQLiteSchemaTest(t)
	plans, err := GeneratePlatformTableDDLs(spec)
	if err != nil {
		t.Fatal(err)
	}
	old := append([]SchemaTableDDL(nil), plans...)
	changed := false
	for i, plan := range old {
		if plan.TableName != "runtime_external_effect_operations" {
			continue
		}
		old[i].Statements = append([]string(nil), plan.Statements...)
		for j, statement := range plan.Statements {
			lines := strings.Split(statement, "\n")
			var restored []string
			for _, line := range lines {
				if strings.Contains(line, "authority_evidence -> 'transport_parent'") {
					changed = true // Exact predecessor had no deployment-parent CHECK.
					continue
				}
				if strings.TrimSpace(line) == "bundle_hash        TEXT," {
					line = strings.Replace(line, "TEXT,", "TEXT NOT NULL,", 1)
				}
				restored = append(restored, line)
			}
			old[i].Statements[j] = strings.Join(restored, "\n")
		}
	}
	if !changed {
		t.Fatal("current closed deployment-parent schema was not found")
	}
	proveSchemaRefusalPreservesStore(t, spec.Platform.Version, old, plans, "runtime_external_effect_operations", nil)
}

func TestSpendLedgerSchemaRefusesIncompatibleAmountBothStores(t *testing.T) {
	spec := loadPlatformSpecForSQLiteSchemaTest(t)
	plans, err := GeneratePlatformTableDDLs(spec)
	if err != nil {
		t.Fatal(err)
	}
	old := append([]SchemaTableDDL(nil), plans...)
	var amountRestored, basisRestored bool
	for i, plan := range old {
		if plan.TableName != "spend_ledger" {
			continue
		}
		old[i].Statements = append([]string(nil), plan.Statements...)
		for j, statement := range plan.Statements {
			const amount = "cost_usd                   NUMERIC(10,6),"
			const basis = "CHECK (accounting_basis IN ('accounting_unavailable_exhaustion', 'reported_cost_without_counts'))"
			if strings.Contains(statement, amount) {
				amountRestored = true
				statement = strings.Replace(statement, amount, strings.TrimSuffix(amount, ",")+" NOT NULL DEFAULT 0,", 1)
			}
			if strings.Contains(statement, basis) {
				basisRestored = true
				statement = strings.Replace(statement, basis, "CHECK (accounting_basis IS NULL OR accounting_basis = 'accounting_unavailable_exhaustion')", 1)
			}
			old[i].Statements[j] = statement
		}
	}
	if !amountRestored || !basisRestored {
		t.Fatal("current ledger amount and accounting basis were not found")
	}
	proveSchemaRefusalPreservesStore(t, spec.Platform.Version, old, plans, "spend_ledger", func(t *testing.T, db *sql.DB) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO spend_ledger (run_id, execution_mode, flow_instance, agent_id, model, cost_usd, invocation_type)
			VALUES ('00000000-0000-4000-8000-000000000001', 'live', '', 'agent', 'model', 0.125, 'api')`); err != nil {
			t.Fatal("seed a previously recorded amount", err)
		}
	})
}

func proveSchemaRefusalPreservesStore(t *testing.T, version string, old, plans []SchemaTableDDL, table string, seed func(*testing.T, *sql.DB)) {
	t.Helper()
	for _, dialect := range []SchemaDialect{SchemaDialectSQLite, SchemaDialectPostgres} {
		for _, direction := range []string{"upgrade", "downgrade"} {
			t.Run(string(dialect)+"/"+direction, func(t *testing.T) {
				ctx := context.Background()
				var bootstrap func(context.Context, SchemaBootstrapRequest) error
				var db *sql.DB
				if dialect == SchemaDialectSQLite {
					s, err := NewSQLite(filepath.Join(t.TempDir(), "fresh.db"))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = s.Close() })
					db, bootstrap = s.backend.ConstructionHandle(), s.BootstrapSchema
				} else {
					_, db, _ = testutil.StartEmptyPostgres(t)
					backend, err := postgresbackend.New(db)
					if err != nil {
						t.Fatal(err)
					}
					s, err := NewPostgres(backend)
					if err != nil {
						t.Fatal(err)
					}
					bootstrap = s.BootstrapSchema
				}
				first, second := old, plans
				if direction == "downgrade" {
					first, second = second, first
				}
				request := SchemaBootstrapRequest{PlatformPlans: first, Origin: RuntimeStoreOrigin{
					SwarmVersion: "schema-compatibility-test", PlatformVersion: version, CreatedAt: time.Now().UTC()}}
				if err := bootstrap(ctx, request); err != nil {
					t.Fatal("create exact source schema", err)
				}
				if seed != nil {
					seed(t, db)
				}
				request.PlatformPlans = second
				var incompatible *SchemaCompatibilityError
				if err := bootstrap(ctx, request); !errors.As(err, &incompatible) {
					t.Fatal("incompatible schema did not refuse", err)
				}
				// A refusal is not an implicit migration, including on an empty journal.
				request.PlatformPlans = first
				if err := bootstrap(ctx, request); err != nil {
					t.Fatal("refusal changed the original schema", err)
				}
				if seed != nil {
					var count int
					var cost float64
					if err := db.QueryRowContext(ctx, `SELECT COUNT(*), SUM(cost_usd) FROM spend_ledger`).Scan(&count, &cost); err != nil || count != 1 || cost != 0.125 {
						t.Fatal("schema refusal changed retained spend", count, cost, err)
					}
					return
				}
				var count int
				if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil || count != 0 {
					t.Fatal("compatibility inspection created journal evidence", count, err)
				}
			})
		}
	}
}
