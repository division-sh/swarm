package runtimepersistence

import (
	"context"
	"database/sql"
	"reflect"
	"testing"
	"time"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
)

func Test2376ForkRejectedEffectHistoricalBoundaryBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, afterPoint := range []bool{false, true} {
			name := "rejected_before_point"
			if afterPoint {
				name = "rejected_after_point"
			}
			t.Run(backend+"/"+name, func(t *testing.T) {
				var db *sql.DB
				var selected runForkGateSelectedStore
				if backend == "sqlite" {
					s := newBootstrappedSQLiteRuntimeStoreForTest(t)
					db, selected = s.backend.ConstructionHandle(), s
				} else {
					_, db, _ = testutil.StartPostgres(t)
					selected = admitTestPostgresStore(t, db)
				}
				sourceCtx := originalStoreFixtureContext(t, testAuthorActivityContext(), selected)
				targetBundle := runForkRootGateBundleForTest(t)
				target, err := runtimecontracts.BootBundleIdentity(targetBundle)
				if err != nil {
					t.Fatal(err)
				}
				targetCtx := originalStoreFixtureContext(t, testAuthorActivityContextForBundle(target.BundleHash), selected)
				registerTestAuthorActivityCatalogForContext(t, selected, targetCtx)
				now := time.Date(2026, 10, 2, 22, 0, 0, 0, time.UTC)
				sourceRun, childRun := uuid.NewString(), uuid.NewString()
				sourceCtx = originalStoreFixtureContext(t, sourceCtx, selected)
				requireRunningRunForTest(t, sourceCtx, selected, sourceRun, now)
				targetCtx = originalStoreFixtureContext(t, targetCtx, selected)
				requireRunFixtureForTest(t, targetCtx, selected, semanticRunFixture{Origin: semanticScenarioSetupRunOriginForTest(), RunID: childRun, BundleHash: target.BundleHash, Artifact: targetBundle.SourceArtifact, StartedAt: now})
				card, effect := newRootProposedEffectTestCard(t, sourceRun, now)
				card, effect = runForkProposedEffectWithoutReplyForTest(t, card, effect)
				if err := selected.CreateProposedEffectCard(sourceCtx, card, effect); err != nil {
					t.Fatal(err)
				}
				decisionAt := now.Add(30 * time.Second)
				if afterPoint {
					decisionAt = now.Add(90 * time.Second)
				}
				if _, err := DecisionCardDomainForTest(selected).ApplyDecisionForTest(sourceCtx, decisioncard.DecideRequest{CardID: card.CardID, Verdict: "reject", PrincipalID: "operator", ObservedContentHash: card.CardContentHash, DecisionEventID: uuid.NewString(), Now: decisionAt}); err != nil {
					t.Fatal(err)
				}
				card, err = selected.GetDecisionCard(sourceCtx, card.CardID)
				if err != nil || card.Status != decisioncard.StatusDecided || card.Verdict != "reject" {
					t.Fatalf("source rejection: %+v, %v", card, err)
				}
				effect, err = selected.LoadProposedEffectContinuation(sourceCtx, card.CardID)
				if err != nil {
					t.Fatal(err)
				}
				seedWorkflowHeaderProjectionFixture(t, targetCtx, db, childRun, childRun, childRun, effect.FlowID, "default", "operating", "{}", now)
				if _, err := db.ExecContext(targetCtx, `INSERT INTO entity_state
				(run_id,entity_id,flow_instance,entity_type,fields,created_at,updated_at)
				VALUES ($1,$1,$2,'default','{}',$3,$3)`, childRun, childRun, now); err != nil {
					t.Fatal(err)
				}
				projection, err := projectRunForkEntityOwnership(sourceRun, childRun, sourceRun, sourceRun)
				if err != nil {
					t.Fatal(err)
				}
				correspondence, err := loopruntime.NewForkCorrespondence(nil, childRun, projection.Fork.EntityID)
				if err != nil {
					t.Fatal(err)
				}
				// The cut's events decide, not the time.
				inCut := []string{effect.SourceEventID}
				if !afterPoint {
					inCut = append(inCut, decisioncard.ProposedEffectOutcomeEventID(card.CardID, effect.DecisionEventID, "reject"))
				}
				point := runfork.RunForkPoint{Kind: runfork.RunForkPointEvent, Revision: 1, EventID: uuid.NewString(), Timestamp: now.Add(time.Minute)}
				plan := (runfork.RunForkPlan{SourceRunID: sourceRun, ForkPoint: point}).WithHistoricalEvents(1, inCut)
				apply := func(c *loopruntime.ForkCorrespondence) error {
					return runSelectedFixtureMutation(targetCtx, selected, "materialize rejected effect history", func(ctx context.Context, attempt *mutationprotocol.Attempt) error {
						switch s := selected.(type) {
						case *PostgresStore:
							return s.runForkPostgresOwner.MaterializeRunForkProposedEffectCardsTx(ctx, attempt, plan, childRun, target, projection, c, now.Add(2*time.Minute), nil)
						case *SQLiteRuntimeStore:
							return s.runForkSQLiteOwner.MaterializeRunForkProposedEffectCardsTx(ctx, attempt, plan, childRun, target, projection, c, now.Add(2*time.Minute), nil)
						default:
							t.Fatalf("unsupported selected owner %T", selected)
							return nil
						}
					})
				}
				if !afterPoint {
					crossed, err := loopruntime.NewForkCorrespondence(nil, childRun, uuid.NewString())
					if err != nil {
						t.Fatal(err)
					}
					for _, invalid := range []*loopruntime.ForkCorrespondence{nil, {}, crossed} {
						before := snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")
						if err := apply(invalid); err == nil || err.Error() != "fork correspondence does not own the exact child run and entity" {
							t.Fatalf("nonpending source card bypassed exact correspondence: %v", err)
						}
						if !reflect.DeepEqual(before, snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")) {
							t.Fatal("refused nonpending correspondence changed durable evidence")
						}
					}
				}
				if err := apply(correspondence); err != nil {
					t.Fatal(err)
				}
				beforeRepeat := snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")
				if err := apply(correspondence); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(beforeRepeat, snapshotForkHistoricalExecutionTables(t, db, backend == "postgres")) {
					t.Fatal("repeat duplicated rejected-effect authority or evidence")
				}
				items, _, err := selected.ListDecisionCards(targetCtx, decisioncard.ListOptions{RunID: childRun, Limit: 10})
				if err != nil {
					t.Fatal(err)
				}
				if !afterPoint && len(items) != 0 {
					t.Fatal("historical rejection created child executable authority")
				}
				if afterPoint {
					if len(items) != 1 {
						t.Fatalf("pending-at-point child cards: %d", len(items))
					}
					child, err := selected.GetDecisionCard(targetCtx, items[0].CardID)
					if err != nil || child.Status != decisioncard.StatusPending || child.Verdict != "" || child.DecisionEventID != "" || child.BundleHash != target.BundleHash || child.WorkflowVersion != target.WorkflowVersion {
						t.Fatalf("child inherited later source rejection: %+v, %v", child, err)
					}
					pending, err := selected.LoadProposedEffectContinuation(targetCtx, child.CardID)
					if err != nil || pending.Validate(child) != nil || pending.RequestEventID == effect.RequestEventID || effect.ReplyContextID != "" || pending.ReplyContextID != "" || pending.State != decisioncard.ProposedEffectPending || pending.DecisionEventID != "" {
						t.Fatalf("child continuation inherited historical authority: %+v, %v", pending, err)
					}
				}
				originalCard, err := selected.GetDecisionCard(sourceCtx, card.CardID)
				if err != nil || !reflect.DeepEqual(originalCard, card) {
					t.Fatalf("source rejection changed: %v", err)
				}
				originalEffect, err := selected.LoadProposedEffectContinuation(sourceCtx, effect.CardID)
				if err != nil || !reflect.DeepEqual(originalEffect, effect) {
					t.Fatalf("source effect history changed: %v", err)
				}
			})
		}
	}
}
