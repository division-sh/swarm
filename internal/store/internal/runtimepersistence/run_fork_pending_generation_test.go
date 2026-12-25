package runtimepersistence

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/google/uuid"
)

// This is a selected-store adapter proof. The card uses its real writer; the
// loop snapshot/child row are explicit fixtures, not a served source journey.
func TestForkPendingGenerationCorrespondenceBothStores(t *testing.T) {
	for _, backend := range eventRecordContractBackends() {
		t.Run(backend.name, func(t *testing.T) {
			fixture := backend.open(t)
			store := fixture.store.(runForkGateSelectedStore)
			original := originalStoreFixtureContext(t, testAuthorActivityContext(), fixture.store)
			for _, geometry := range []string{"current", "historical_closed", "foreign_first", "foreign_last", "missing_child", "wrong_activation", "wrong_cap", "wrong_run", "wrong_entity", "unknown_source", "duplicate_child", "missing_correspondence", "zero_correspondence", "wrong_destination"} {
				t.Run(geometry, func(t *testing.T) {
					ctx := original
					now := time.Date(2026, 9, 8, 12, 0, 0, 0, time.UTC)
					sourceRun, childRun := uuid.NewString(), uuid.NewString()
					ctx = originalStoreFixtureContext(t, ctx, store)
					requireRunningRunForTest(t, ctx, store, sourceRun, now)
					ctx = originalStoreFixtureContext(t, ctx, store)
					requireRunningRunForTest(t, ctx, store, childRun, now)
					card, effect := newProposedEffectTestCard(t, sourceRun, now, attemptgeneration.Generation{})
					// Generation correspondence has no reply row to project.
					effect.ReplyContextID = ""
					source, err := loopruntime.New(sourceRun, effect.EntityID, "", "review", "revision", "start", "draft", 4, now)
					if err != nil {
						t.Fatal(err)
					}
					effect.Generation = source.Generation()
					if geometry == "historical_closed" {
						if _, err := source.Repeat("draft", "repeat", now.Add(time.Second)); err != nil {
							t.Fatal(err)
						}
						if err := source.Close("done", "close", now.Add(2*time.Second)); err != nil {
							t.Fatal(err)
						}
					}
					value, err := effect.EffectValue()
					if err != nil {
						t.Fatal(err)
					}
					effect.EffectContentHash, err = canonicaljson.HashValue(value)
					if err != nil {
						t.Fatal(err)
					}
					card.EffectContentHash = effect.EffectContentHash
					card, err = decisioncard.New(card)
					if err != nil {
						t.Fatal(err)
					}
					if err := store.CreateProposedEffectCard(ctx, card, effect); err != nil {
						t.Fatal(err)
					}
					projection, err := projectRunForkEntityOwnership(sourceRun, childRun, effect.EntityID, effect.FlowInstance)
					if err != nil {
						t.Fatal(err)
					}
					c, err := loopruntime.NewForkCorrespondence([]loopruntime.Activation{source}, childRun, projection.Fork.EntityID)
					if err != nil {
						t.Fatal(err)
					}
					actual := c.ProjectedActivations()
					foreign, err := loopruntime.New(sourceRun, effect.EntityID, "foreign", "review", "revision", "start", "draft", 4, now)
					if err != nil {
						t.Fatal(err)
					}
					foreign, err = loopruntime.Fork(foreign, childRun, effect.EntityID)
					if err != nil {
						t.Fatal(err)
					}
					wantFailure := false
					switch geometry {
					case "foreign_first":
						actual = append([]loopruntime.Activation{foreign}, actual...)
					case "foreign_last":
						actual = append(actual, foreign)
					case "missing_child":
						actual = nil
						wantFailure = true
					case "wrong_activation":
						other, err := loopruntime.New(sourceRun, effect.EntityID, "", "review", "revision", "other-start", "draft", 4, now)
						if err != nil {
							t.Fatal(err)
						}
						actual[0], err = loopruntime.Fork(other, childRun, effect.EntityID)
						if err != nil {
							t.Fatal(err)
						}
						wantFailure = true
					case "wrong_cap":
						actual[0].MaxAttempts++
						wantFailure = true
					case "wrong_run", "wrong_entity":
						runID, entityID := childRun, effect.EntityID
						if geometry == "wrong_run" {
							runID = uuid.NewString()
						} else {
							entityID = uuid.NewString()
						}
						actual[0], err = loopruntime.Fork(source, runID, entityID)
						if err != nil {
							t.Fatal(err)
						}
						wantFailure = true
					case "unknown_source":
						c, err = loopruntime.NewForkCorrespondence(nil, childRun, effect.EntityID)
						if err != nil {
							t.Fatal(err)
						}
						wantFailure = true
					case "duplicate_child":
						wantFailure = true
					case "missing_correspondence":
						c = nil
						wantFailure = true
					case "zero_correspondence":
						c = &loopruntime.ForkCorrespondence{}
						wantFailure = true
					case "wrong_destination":
						c, err = loopruntime.NewForkCorrespondence([]loopruntime.Activation{source}, uuid.NewString(), effect.EntityID)
						if err != nil {
							t.Fatal(err)
						}
						wantFailure = true
					}
					buckets := map[string]map[string]any{}
					for _, activation := range actual {
						if err := loopruntime.Store(buckets, activation); err != nil {
							t.Fatal(err)
						}
					}
					if geometry == "duplicate_child" {
						buckets[loopruntime.BucketKey]["duplicate"] = buckets[loopruntime.BucketKey][actual[0].Key()]
					}
					raw, err := json.Marshal(runtimeengine.NewStateCarrier(nil, buckets).PersistedStateBuckets())
					if err != nil {
						t.Fatal(err)
					}
					seedWorkflowHeaderProjectionFixture(t, ctx, fixture.db, childRun, effect.EntityID, effect.FlowInstance, effect.FlowID, "default", "operating", string(raw), now)
					if _, err := fixture.db.ExecContext(ctx, `INSERT INTO entity_state
				(run_id, entity_id, flow_instance, entity_type, fields, created_at, updated_at)
				VALUES ($1,$2,$3,'default','{}',$4,$4)`, childRun, effect.EntityID, effect.FlowInstance, now); err != nil {
						t.Fatal(err)
					}
					before := snapshotForkHistoricalExecutionTables(t, fixture.db, backend.name == "postgres")
					point := runfork.RunForkPoint{Kind: runfork.RunForkPointStateRevision, Revision: 1, EventID: uuid.NewString(), Timestamp: now.Add(time.Minute)}
					plan := (runfork.RunForkPlan{SourceRunID: sourceRun, ForkPoint: point}).WithHistoricalEvents(1, nil)
					apply := func() error {
						return runSelectedFixtureMutation(ctx, fixture.store, "test exact pending generation", func(txctx context.Context, attempt *mutationprotocol.Attempt) error {
							switch s := fixture.store.(type) {
							case *PostgresStore:
								return s.runForkPostgresOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, childRun, runtimecontracts.BundleIdentity{BundleHash: effect.BundleHash, WorkflowVersion: effect.WorkflowVersion}, projection, c, now.Add(2*time.Minute), nil)
							case *SQLiteRuntimeStore:
								return s.runForkSQLiteOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, childRun, runtimecontracts.BundleIdentity{BundleHash: effect.BundleHash, WorkflowVersion: effect.WorkflowVersion}, projection, c, now.Add(2*time.Minute), nil)
							default:
								return fmt.Errorf("unsupported store %T", fixture.store)
							}
						})
					}
					err = apply()
					if wantFailure {
						if err == nil {
							t.Fatal("accepted contradictory pending-effect generation")
						}
						if (geometry == "missing_correspondence" || geometry == "zero_correspondence" || geometry == "wrong_destination") && err.Error() != "fork correspondence does not own the exact child run and entity" {
							t.Fatalf("correspondence refusal lost its exact cause: %v", err)
						}
						if after := snapshotForkHistoricalExecutionTables(t, fixture.db, backend.name == "postgres"); !reflect.DeepEqual(before, after) {
							t.Fatal("rejected correspondence mutated durable tables")
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					items, _, err := store.ListDecisionCards(ctx, decisioncard.ListOptions{RunID: childRun, Limit: 10})
					if err != nil || len(items) != 1 {
						t.Fatalf("child cards: %v %v", items, err)
					}
					got, err := store.LoadProposedEffectContinuation(ctx, items[0].CardID)
					if err != nil {
						t.Fatal(err)
					}
					want, err := loopruntime.ForkGeneration(effect.Generation, childRun, effect.EntityID)
					if err != nil {
						t.Fatal(err)
					}
					if got.Generation != want || got.RunID != childRun || got.SourceRunID != childRun || effect.ReplyContextID != "" || got.ReplyContextID != "" || got.State != decisioncard.ProposedEffectPending || !got.Input.Equal(effect.Input) || got.RequestEventID == effect.RequestEventID || got.EffectContentHash == effect.EffectContentHash {
						t.Fatalf("pending effect lost exact fresh authority: %#v", got)
					}
					original, err := store.LoadProposedEffectContinuation(ctx, effect.CardID)
					if err != nil || !reflect.DeepEqual(original, effect) {
						t.Fatalf("source effect changed: %v", err)
					}
					beforeRepeat := snapshotForkHistoricalExecutionTables(t, fixture.db, backend.name == "postgres")
					if err := apply(); err != nil {
						t.Fatalf("repeat pending materialization: %v", err)
					}
					if after := snapshotForkHistoricalExecutionTables(t, fixture.db, backend.name == "postgres"); !reflect.DeepEqual(beforeRepeat, after) {
						t.Fatal("repeated pending materialization changed durable evidence")
					}
				})
			}
		})
	}
}
