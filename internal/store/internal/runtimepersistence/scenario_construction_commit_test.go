package runtimepersistence

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/google/uuid"
)

func TestScenarioConstructionNativeCommitBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, commit := range []bool{false, true} {
			cut := "rollback_before_ack"
			if commit {
				cut = "commit_before_lost_ack"
			}
			t.Run(backend+"/"+cut, func(t *testing.T) {
				selected, db, connector := newP16RaceStore(t, backend)
				f := newReceiverConfigActivationFixtureForStore(t, selected.(agentFixtureFlowStore), false, map[string]string{
					"nested/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
					"schema.yaml":          "# fixture: scenario-construction\nstages:\n  pending: {}\n",
					"state.yaml":           "marker: text\n",
					"nested/schema.yaml":   "stages: []\n",
				}, nil, ownStoreTestAgentManager, nil)
				runID := uuid.NewString()
				ctx := correlation.WithRunID(f.ctx, runID)
				at := time.Now().UTC().Truncate(time.Microsecond)
				seed := pipeline.ScenarioSetupEntityRequest{
					Alias: "root", EntityID: runID, FlowInstance: runID, EntityType: "state",
					CurrentState: mutationlog.PresentLifecycleState("pending"), Fields: map[string]any{"marker": "imported"},
				}
				source := semanticview.Wrap(f.bundle)
				plan, err := f.manager.PrepareFlowInstanceActivation(ctx, pipeline.FlowInstanceActivationRequest{
					ContractBundle: source, OccurredAt: at, ScenarioSeed: &seed,
					Instance: flowidentity.Stored(source, semanticview.RootExecutionFlowID(source), runID, runID, "", ""),
				})
				if err != nil {
					t.Fatal(err)
				}
				if len(plan.Children) != 1 {
					t.Fatalf("expected the complete eligible tree, got %d children", len(plan.Children))
				}
				command := runtimebus.ScenarioSetupCommand{Setup: pipeline.ScenarioSetupRequest{
					RunID: runID, CreatedAt: at, Entities: []pipeline.ScenarioSetupEntityRequest{seed},
				}, Activations: []runtimebus.FlowInstanceActivationCommand{{Plan: plan}}}
				command.RunPrice = runlifecycle.SourcePricesFromContext(ctx).ForRun(runID, ".")
				owner := selected.(runtimebus.ScenarioSetupCommitOwner)
				unchanged := snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")
				if !commit {
					root, ok, err := correlation.RootAdmissionFromContext(ctx)
					if err != nil || !ok {
						t.Fatalf("no exact scenario root: %v", err)
					}
					prices, err := runlifecycle.NewSourcePriceFact(root.Reference(), map[string][]runlifecycle.MissingModelPrice{
						".": {{Flow: ".", Provider: "openai", Model: "unlisted", Cap: "budget.system_monthly_cap"}},
					})
					if err != nil {
						t.Fatal(err)
					}
					denied := command
					denied.RunPrice = runlifecycle.RunPriceDecision{}
					writes := connector.writeCommits.Load()
					if result, err := owner.CommitScenarioSetup(ctx, denied); !errors.Is(err, runlifecycle.ErrSourcePriceFactMissing) || result.Acknowledged {
						t.Fatalf("missing price authority returned %+v (%v)", result, err)
					}
					denied.RunPrice = prices.ForRun(runID, ".")
					requests := 1
					if backend == "postgres" {
						requests = 2
					}
					start := make(chan struct{})
					results := make(chan error, requests)
					for range requests {
						go func() {
							<-start
							result, err := owner.CommitScenarioSetup(ctx, denied)
							failure, ok := failures.As(err)
							if result.Acknowledged || len(result.Activations) != 0 || !ok || failure.Failure.Detail.Code != "run_model_price_missing" {
								results <- fmt.Errorf("denied setup returned %+v (%v)", result, err)
								return
							}
							results <- nil
						}()
					}
					close(start)
					for range requests {
						if err := <-results; err != nil {
							t.Error(err)
						}
					}
					if connector.writeCommits.Load() != writes || !reflect.DeepEqual(unchanged, snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")) {
						t.Fatal("price refusal committed a write or changed application evidence")
					}
				}
				for _, mismatch := range []string{"fields", "stage", "run"} {
					hostile := command
					hostile.Setup.Entities = append([]pipeline.ScenarioSetupEntityRequest(nil), command.Setup.Entities...)
					switch mismatch {
					case "fields":
						hostile.Setup.Entities[0].Fields = map[string]any{"marker": "different"}
					case "stage":
						hostile.Setup.Entities[0].CurrentState = mutationlog.PresentLifecycleState("foreign")
					case "run":
						hostile.Setup.RunID = uuid.NewString()
					}
					if result, err := owner.CommitScenarioSetup(ctx, hostile); err == nil || result.Acknowledged || !reflect.DeepEqual(unchanged, snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")) {
						t.Fatalf("%s mismatch mutated or admitted setup: %+v err=%v", mismatch, result, err)
					}
				}
				fault := errors.New("injected scenario physical COMMIT acknowledgment loss")
				var commits atomic.Int32
				connector.arm(func(tx driver.Tx) error {
					commits.Add(1)
					if commit {
						return errors.Join(fault, tx.Commit())
					}
					return errors.Join(fault, tx.Rollback())
				})
				result, err := owner.CommitScenarioSetup(ctx, command)
				if !errors.Is(err, fault) || result.Acknowledged || len(result.Activations) != 0 || commits.Load() != 1 {
					t.Fatalf("uncertain setup returned authority: %+v err=%v commits=%d", result, err, commits.Load())
				}
				want := 0
				if commit {
					want = 1
				}
				for _, check := range []struct {
					table string
					rows  int
				}{{"runs", want}, {"flow_instances", 2 * want}, {"entity_state", want}, {"flow_instance_runtime_readiness", 2 * want}} {
					var rows int
					if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+check.table+" WHERE run_id=$1", runID).Scan(&rows); err != nil || rows != check.rows {
						t.Fatalf("atomic %s: rows=%d want=%d err=%v", check.table, rows, check.rows, err)
					}
				}
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				if result, err := owner.CommitScenarioSetup(cancelled, command); !errors.Is(err, context.Canceled) || result.Acknowledged {
					t.Fatalf("cancelled setup returned authority: %+v err=%v", result, err)
				}
				result, err = owner.CommitScenarioSetup(ctx, command)
				if err != nil || !result.Acknowledged || len(result.Activations) != 1 || result.Activations[0].Created == commit || commits.Load() != 1 {
					t.Fatalf("exact setup reconciliation: %+v err=%v commits=%d", result, err, commits.Load())
				}
				before := snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")
				if replay, err := owner.CommitScenarioSetup(ctx, command); err != nil || !replay.Acknowledged || replay.Activations[0].Created || !reflect.DeepEqual(before, snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")) {
					t.Fatalf("setup replay repeated construction: %+v err=%v", replay, err)
				}
				var fields, stage string
				if err := db.QueryRowContext(ctx, `SELECT CAST(es.fields AS TEXT), fi.current_state FROM entity_state es JOIN flow_instances fi ON fi.run_id=es.run_id AND fi.entity_id=es.entity_id AND fi.instance_path=es.flow_instance WHERE es.run_id=$1 AND es.entity_id=$1`, runID).Scan(&fields, &stage); err != nil || stage != "pending" {
					t.Fatalf("setup changed imported meaning: fields=%s stage=%s err=%v", fields, stage, err)
				}
				var decoded map[string]any
				if err := json.Unmarshal([]byte(fields), &decoded); err != nil || !reflect.DeepEqual(decoded, seed.Fields) {
					t.Fatalf("setup changed imported fields: %#v err=%v", decoded, err)
				}
				var occurrences int
				if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE run_id=$1`, runID).Scan(&occurrences); err != nil || occurrences != 0 {
					t.Fatalf("setup fabricated a creating event: %d err=%v", occurrences, err)
				}
			})
		}
	}
}
