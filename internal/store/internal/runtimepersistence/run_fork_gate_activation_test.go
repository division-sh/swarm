package runtimepersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/store/internal/backend/activityjournal"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runstate"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
)

type runForkGateSelectedStore interface {
	workflowTestSelectedStore
	storeTestDurableEventBusStore
	testAuthorActivityCatalogRegistrar
}

type runForkGateWorkflowModule struct {
	source semanticview.Source
}

func (m runForkGateWorkflowModule) SemanticSource() semanticview.Source { return m.source }

func (runForkGateWorkflowModule) WorkflowNodes() []runtimepipeline.WorkflowNode { return nil }

type runForkGateSelectedStoreProof struct {
	StageGatePending            bool
	StageGateForkLocal          bool
	StageGateProvenanceRetained bool
	ProposedEffectPending       bool
	ProposedEffectForkLocal     bool
	ProposedEffectReplyAbsent   bool
	ProposedEffectInputRetained bool
}

func runForkRootGateBundleForTest(t *testing.T) *runtimecontracts.WorkflowContractBundle {
	t.Helper()
	root := t.TempDir()
	for name, contents := range map[string]string{
		"schema.yaml": "stages:\n  awaiting_review:\n    gate:\n      decision: root_review\n      outcomes:\n        approve:\n          advances_to: done\n          emit: run_fork.compiled_root_gate_approved\n  done: {final: true}\n",

		"events.yaml": "run_fork.compiled_root_gate_approved:\n", "manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	repoRoot := runtimepipeline.WorkflowRepoRoot()
	bundle, err := runtimecontracts.LoadWorkflowContractBundleWithOverrides(repoRoot, root, runtimecontracts.DefaultPlatformSpecFile(repoRoot))
	if err != nil {
		t.Fatalf("compile root gate declaration: %v", err)
	}
	return bundle
}

func TestMaterializeRunForkGateAuthoritiesSelectedStoreParity(t *testing.T) {
	proofs := make(map[string]runForkGateSelectedStoreProof, 2)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := testAuthorActivityContext()
			var db *sql.DB
			var selected runForkGateSelectedStore
			if backend == "sqlite" {
				store := newBootstrappedSQLiteRuntimeStoreForTest(t)
				db, selected = store.backend.ConstructionHandle(), store
			} else {
				_, db, _ = testutil.StartPostgres(t)
				selected = admitTestPostgresStore(t, db)
			}
			sourceRunID := "00000000-0000-0000-0000-000000023610"
			ctx = originalStoreFixtureContext(t, ctx, selected)
			forkRunID := "00000000-0000-0000-0000-000000023611"
			entityID := "00000000-0000-0000-0000-000000023612"
			now := time.Date(2026, 8, 26, 15, 0, 0, 0, time.UTC)
			ctx = originalStoreFixtureContext(t, ctx, selected)
			requireRunningRunForTest(t, ctx, selected, sourceRunID, now)
			ctx = originalStoreFixtureContext(t, ctx, selected)
			requireRunningRunForTest(t, ctx, selected, forkRunID, now)

			sourceActivation, err := gateruntime.New(sourceRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", authorActivityTestBundleHash, testGateRoutes(t), "event-1", now)
			if err != nil {
				t.Fatal(err)
			}
			sourceCard, err := decisioncard.New(decisioncard.Card{
				CardID: sourceActivation.CardID, RunID: sourceRunID, ExecutionMode: "live",
				Anchor: newDecisionCardTestStageAnchor("launch/review", "launch", entityID, sourceActivation.Stage, sourceActivation.ActivationID),
				Snapshot: freezeDecisionCardTestSnapshot(t, sourceActivation.DecisionID, map[string]any{"summary": "source snapshot"}, map[string]runtimecontracts.WorkflowGateOutcomePlan{
					"approve": {Verdict: "approve", AdvancesTo: "done"},
				}),
				BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1", CreatedAt: now,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := selected.CreateDecisionCard(ctx, sourceCard); err != nil {
				t.Fatalf("create source stage gate: %v", err)
			}
			sourceEffectCard, sourceEffect := newProposedEffectTestCard(t, sourceRunID, now, attemptgeneration.Generation{})
			sourceEffectCard, sourceEffect = runForkProposedEffectWithoutReplyForTest(t, sourceEffectCard, sourceEffect)
			if err := selected.CreateProposedEffectCard(ctx, sourceEffectCard, sourceEffect); err != nil {
				t.Fatalf("create source proposed effect: %v", err)
			}
			seedWorkflowHeaderProjectionFixture(t, ctx, db, forkRunID, sourceEffect.EntityID, "root", sourceEffect.FlowID, "default", "operating", "{}", now)
			if _, err := db.ExecContext(ctx, `
				INSERT INTO entity_state (
					run_id, entity_id, flow_instance, entity_type, fields, created_at, updated_at
				) VALUES ($1, $2, 'root', 'default', '{}', $3, $3)
			`, forkRunID, sourceEffect.EntityID, now); err != nil {
				t.Fatalf("create fork proposed-effect entity: %v", err)
			}
			forkActivation, err := gateruntime.New(forkRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", sourceActivation.BundleHash, sourceActivation.RoutesJSON, sourceActivation.StartedByEvent, sourceActivation.OpenedAt)
			if err != nil {
				t.Fatal(err)
			}
			decisionProjection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, entityID, "launch/review")
			if err != nil {
				t.Fatal(err)
			}
			effectProjection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, sourceEffect.EntityID, "root")
			if err != nil {
				t.Fatal(err)
			}
			if err := materializeRunForkGateAuthoritiesForTest(ctx, selected, sourceRunID, forkRunID, runtimecontracts.BundleIdentity{BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1"}, decisionProjection, effectProjection, sourceActivation, forkActivation, runfork.RunForkPoint{EventID: uuid.NewString(), Timestamp: now.Add(time.Minute)}, now.Add(2*time.Minute)); err != nil {
				t.Fatalf("materialize fork-local gate authorities: %v", err)
			}

			forkStageCard, err := selected.GetDecisionCard(ctx, forkActivation.CardID)
			if err != nil {
				t.Fatalf("load fork stage gate: %v", err)
			}
			forkedFrom, _ := forkStageCard.Provenance.Lookup("forked_from_card_id")
			items, _, err := selected.ListDecisionCards(ctx, decisioncard.ListOptions{RunID: forkRunID, Limit: 10})
			if err != nil {
				t.Fatalf("list fork gate authorities: %v", err)
			}
			var forkEffectCard decisioncard.Card
			for _, item := range items {
				card, loadErr := selected.GetDecisionCard(ctx, item.CardID)
				if loadErr != nil {
					t.Fatalf("load fork gate authority %s: %v", item.CardID, loadErr)
				}
				if card.Anchor.Kind() == decisioncard.AnchorKindProposedEffect {
					forkEffectCard = card
				}
			}
			if forkEffectCard.CardID == "" {
				t.Fatalf("fork proposed-effect authority missing: %#v", items)
			}
			forkEffect, err := selected.LoadProposedEffectContinuation(ctx, forkEffectCard.CardID)
			if err != nil {
				t.Fatalf("load fork proposed-effect continuation: %v", err)
			}
			proofs[backend] = runForkGateSelectedStoreProof{
				StageGatePending:            forkStageCard.Status == decisioncard.StatusPending,
				StageGateForkLocal:          forkStageCard.RunID == forkRunID && forkStageCard.CardID != sourceCard.CardID,
				StageGateProvenanceRetained: forkedFrom.Interface() == sourceCard.CardID,
				ProposedEffectPending:       forkEffectCard.Status == decisioncard.StatusPending && forkEffect.State == decisioncard.ProposedEffectPending,
				ProposedEffectForkLocal:     forkEffect.RunID == forkRunID && forkEffect.CardID != sourceEffect.CardID && forkEffect.SourceRunID == forkRunID,
				ProposedEffectReplyAbsent:   sourceEffect.ReplyContextID == "" && forkEffect.ReplyContextID == "",
				ProposedEffectInputRetained: forkEffect.Input.Equal(sourceEffect.Input),
			}
		})
	}
	if !reflect.DeepEqual(proofs["sqlite"], proofs["postgres"]) {
		t.Fatalf("selected-store fork gate materialization differs:\nsqlite=%#v\npostgres=%#v", proofs["sqlite"], proofs["postgres"])
	}
	for backend, proof := range proofs {
		if !proof.StageGatePending || !proof.StageGateForkLocal || !proof.StageGateProvenanceRetained || !proof.ProposedEffectPending || !proof.ProposedEffectForkLocal || !proof.ProposedEffectReplyAbsent || !proof.ProposedEffectInputRetained {
			t.Fatalf("%s fork gate proof incomplete: %#v", backend, proof)
		}
	}
}

func materializeRunForkGateAuthoritiesForTest(ctx context.Context, selected runForkGateSelectedStore, sourceRunID, forkRunID string, target runtimecontracts.BundleIdentity, decisionProjection, effectProjection runForkEntityProjection, sourceActivation, forkActivation gateruntime.Activation, point runfork.RunForkPoint, now time.Time) error {
	// These fixtures explicitly have no source loops or generation-bearing effect.
	point.Kind, point.Revision = runfork.RunForkPointStateRevision, 1
	plan := (runfork.RunForkPlan{SourceRunID: sourceRunID, ForkPoint: point}).WithHistoricalEvents(1, nil)
	correspondence, err := loopruntime.NewForkCorrespondence(nil, forkRunID, effectProjection.Fork.EntityID)
	if err != nil {
		return err
	}
	return runSelectedFixtureMutation(ctx, selected, "materialize run-fork gate authorities", func(txctx context.Context, attempt *mutationprotocol.Attempt) error {
		bindings := []runForkGateActivationBinding{{Source: sourceActivation, Fork: forkActivation}}
		switch store := selected.(type) {
		case *PostgresStore:
			if err := store.runForkPostgresOwner.MaterializeRunForkDecisionCardsTx(txctx, attempt, forkRunID, target, decisionProjection, bindings, now, nil); err != nil {
				return err
			}
			return store.runForkPostgresOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, forkRunID, target, effectProjection, correspondence, now, nil)
		case *SQLiteRuntimeStore:
			if err := store.runForkSQLiteOwner.MaterializeRunForkDecisionCardsTx(txctx, attempt, forkRunID, target, decisionProjection, bindings, now, nil); err != nil {
				return err
			}
			return store.runForkSQLiteOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, forkRunID, target, effectProjection, correspondence, now, nil)
		default:
			return fmt.Errorf("unsupported selected-store gate test owner %T", selected)
		}
	})
}

func TestMaterializeRunForkRootAuthoritiesExecuteWithForkIdentitySelectedStoreParity(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := testAuthorActivityContext()
			var db *sql.DB
			var selected runForkGateSelectedStore
			if backend == "sqlite" {
				store := newBootstrappedSQLiteRuntimeStoreForTest(t)
				db, selected = store.backend.ConstructionHandle(), store
			} else {
				_, db, _ = testutil.StartPostgres(t)
				selected = admitTestPostgresStore(t, db)
				registerTestAuthorActivityCatalog(t, selected)
			}

			sourceRunID := "00000000-0000-0000-0000-000000023620"
			ctx = originalStoreFixtureContext(t, ctx, selected)
			forkRunID := "00000000-0000-0000-0000-000000023621"
			now := time.Date(2026, 8, 28, 9, 0, 0, 0, time.UTC)
			ctx = originalStoreFixtureContext(t, ctx, selected)
			requireRunningRunForTest(t, ctx, selected, sourceRunID, now)

			rootBundle := runForkRootGateBundleForTest(t)
			rootPlan, found := rootBundle.WorkflowGateForStage(".", "awaiting_review")
			if !found || rootPlan.Decision != "root_review" {
				t.Fatal("root gate declaration has no exact admitted plan")
			}
			rootOutcomes, err := decisioncard.ResolveGateOutcomes(semanticview.Wrap(rootBundle), rootPlan)
			if err != nil {
				t.Fatal(err)
			}
			target, err := runtimecontracts.BootBundleIdentity(rootBundle)
			if err != nil {
				t.Fatal(err)
			}
			targetCtx := testAuthorActivityContextForBundle(target.BundleHash)
			targetCtx = originalStoreFixtureContext(t, targetCtx, selected)
			registerTestAuthorActivityCatalogForContext(t, selected, targetCtx)
			targetCtx = originalStoreFixtureContext(t, targetCtx, selected)
			requireRunFixtureForTest(t, targetCtx, selected, semanticRunFixture{Origin: semanticScenarioSetupRunOriginForTest(), RunID: forkRunID, BundleHash: target.BundleHash, Artifact: rootBundle.SourceArtifact, StartedAt: now})
			rootGraph, found := rootBundle.WorkflowStageTopology(".")
			if !found {
				t.Fatal("root gate declaration has no compiled topology")
			}
			rootTransition, err := rootGraph.AdmitTransition(runtimecontracts.WorkflowTransitionSite{DecisionID: "root_review", Verdict: "approve"}, "awaiting_review", "done")
			if err != nil {
				t.Fatal(err)
			}
			rootRoutes, err := gateruntime.FreezeRoutes(rootOutcomes, map[string]runtimecontracts.CompiledTransition{"approve": rootTransition})
			if err != nil {
				t.Fatal(err)
			}
			sourceActivation, err := gateruntime.New(sourceRunID, sourceRunID, sourceRunID, ".", "awaiting_review", "root_review", authorActivityTestBundleHash, rootRoutes, "event-root", now)
			if err != nil {
				t.Fatal(err)
			}
			sourceAnchor, err := decisioncard.NewStageGateAnchor(decisioncard.StageGateAnchor{
				Route: runtimeflowidentity.StoredRoute(".", sourceRunID, sourceRunID), FlowID: ".", EntityID: sourceRunID,
				Source: eventtest.RootRoutingSource(sourceRunID), Stage: sourceActivation.Stage,
				StageActivationID: sourceActivation.ActivationID,
			})
			if err != nil {
				t.Fatal(err)
			}
			sourceCard, err := decisioncard.New(decisioncard.Card{
				CardID: sourceActivation.CardID, RunID: sourceRunID, ExecutionMode: "live", Anchor: sourceAnchor,
				Snapshot:   freezeDecisionCardTestSnapshot(t, sourceActivation.DecisionID, map[string]any{"summary": "root source"}, rootOutcomes),
				BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1", CreatedAt: now,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := selected.CreateDecisionCard(ctx, sourceCard); err != nil {
				t.Fatalf("create source root stage gate: %v", err)
			}
			stageDecisionEventID := uuid.NewString()
			decisionAt := now.Add(30 * time.Second)
			if _, err := DecisionCardDomainForTest(selected).ApplyDecisionForTest(ctx, decisioncard.DecideRequest{
				CardID: sourceCard.CardID, Verdict: "approve", Fields: admitDecisionCardTestObject(t, map[string]any{}),
				PrincipalID: "operator", ObservedContentHash: sourceCard.CardContentHash,
				DecisionEventID: stageDecisionEventID, Now: decisionAt,
			}); err != nil {
				t.Fatalf("commit source decision before fork: %v", err)
			}
			if err := sourceActivation.CommitDecision(stageDecisionEventID, decisionAt); err != nil {
				t.Fatal(err)
			}
			sourceEffectCard, sourceEffect := newRootProposedEffectTestCard(t, sourceRunID, now)
			sourceEffectCard, sourceEffect = runForkProposedEffectWithoutReplyForTest(t, sourceEffectCard, sourceEffect)
			if err := selected.CreateProposedEffectCard(ctx, sourceEffectCard, sourceEffect); err != nil {
				t.Fatalf("create source root proposed effect: %v", err)
			}
			ctx = targetCtx
			forkActivation, err := gateruntime.New(forkRunID, forkRunID, forkRunID, ".", "awaiting_review", "root_review", target.BundleHash, sourceActivation.RoutesJSON, sourceActivation.StartedByEvent, sourceActivation.OpenedAt)
			if err != nil {
				t.Fatal(err)
			}
			// The source's decision has no effect yet. The fork decides for itself.
			forkDecisionEventID, decided := uuid.NewString(), forkActivation
			if err := decided.CommitDecision(forkDecisionEventID, now.Add(3*time.Minute)); err != nil {
				t.Fatal(err)
			}
			buckets := map[string]map[string]any{}
			if err := gateruntime.Store(buckets, decided); err != nil {
				t.Fatal(err)
			}
			commitPreparedWorkflowAggregateFixture(t, ctx, selected.(agentFixtureFlowStore), forkRunID, runtimepipeline.WorkflowInstance{
				InstanceID: forkRunID, StorageRef: forkRunID, EntityID: forkRunID,
				WorkflowName: ".", WorkflowVersion: target.WorkflowVersion, Mode: "static", StageDefined: true,
				CurrentState: forkActivation.Stage, Fields: map[string]any{}, StateBuckets: runtimeengine.NewStateCarrier(nil, buckets).PersistedStateBuckets(),
				EnteredStageAt: now, CreatedAt: now, UpdatedAt: now,
			}, now)

			projection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, sourceRunID, sourceRunID)
			if err != nil {
				t.Fatal(err)
			}
			if err := materializeRunForkGateAuthoritiesForTest(ctx, selected, sourceRunID, forkRunID, target, projection, projection, sourceActivation, forkActivation, runfork.RunForkPoint{EventID: uuid.NewString(), Timestamp: now.Add(time.Minute)}, now.Add(2*time.Minute)); err != nil {
				t.Fatalf("materialize fork-local root authorities: %v", err)
			}

			forkStageCard, err := selected.GetDecisionCard(ctx, forkActivation.CardID)
			if err != nil {
				t.Fatalf("load fork root stage gate: %v", err)
			}
			forkStageAnchor := mustDecisionCardTestStageAnchor(t, forkStageCard)
			stageSourceRoute := forkStageAnchor.Source.Route()
			if forkStageAnchor.Route.InstancePath != forkRunID || forkStageAnchor.EntityID != forkRunID || stageSourceRoute.EntityID != forkRunID ||
				forkStageAnchor.Route != runtimeflowidentity.StoredRoute(".", forkRunID, forkRunID) {
				t.Fatalf("fork root stage authority retained source identity: anchor=%#v source=%#v", forkStageAnchor, stageSourceRoute)
			}
			pipelineCtx := runtimecorrelation.WithRunID(ctx, forkRunID)
			pipelineCtx, err = eventreceiver.NormalExecution().Bind(pipelineCtx, executionmode.Live)
			if err != nil {
				t.Fatal(err)
			}
			gateBundle := semanticview.Wrap(rootBundle)
			eventBus, err := newStoreTestEventBus(t, selected, runtimebus.EventBusOptions{
				ContractBundle:     gateBundle,
				SourceArtifactFact: mustStoreTestSourceArtifactFact(target.BundleHash),
			})
			if err != nil {
				t.Fatalf("construct fork root gate event bus: %v", err)
			}
			options := completeWorkflowTestCoordinatorOptions(runtimepipeline.NewWorkflowPersistence(selected), selected)
			options.Module = runForkGateWorkflowModule{source: gateBundle}
			options.SourceArtifactFact = mustStoreTestSourceArtifactFact(target.BundleHash)
			coordinator := runtimepipeline.NewPipelineCoordinatorWithOptions(eventBus, options)
			if coordinator == nil {
				t.Fatal("construct fork root gate coordinator")
			}
			if forkStageCard.Status != decisioncard.StatusPending || forkStageCard.DecisionEventID != "" {
				t.Fatalf("fork took over the source's decision: %+v", forkStageCard)
			}
			if _, err := DecisionCardDomainForTest(selected).ApplyDecisionForTest(ctx, decisioncard.DecideRequest{
				CardID: forkStageCard.CardID, Verdict: "approve", Fields: admitDecisionCardTestObject(t, map[string]any{}),
				PrincipalID: "operator", ObservedContentHash: forkStageCard.CardContentHash,
				DecisionEventID: forkDecisionEventID, Now: now.Add(3 * time.Minute),
			}); err != nil {
				t.Fatalf("decide in the fork: %v", err)
			}
			decisionPayload, err := canonicaljson.Bytes(map[string]any{"card_id": forkStageCard.CardID})
			if err != nil {
				t.Fatal(err)
			}
			decisionEvent := eventtest.RuntimeControl(
				forkDecisionEventID,
				events.EventType("mailbox.card_decided"),
				"platform",
				"",
				decisionPayload,
				0,
				forkRunID,
				"",
				events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, forkRunID), forkRunID),
				now.Add(3*time.Minute),
			)
			if err := commitSemanticEventFixture(pipelineCtx, selected, decisionEvent); err != nil {
				t.Fatalf("commit fork root gate decision event: %v", err)
			}
			forward, emitted, outcome, err := coordinator.Intercept(pipelineCtx, decisionEvent)
			if err != nil || forward || len(emitted) != 0 {
				t.Fatalf("execute fork root gate through coordinator = forward:%v emitted:%d outcome:%#v error:%v", forward, len(emitted), outcome, err)
			}
			var currentState string
			stateQuery := `SELECT current_state FROM flow_instances WHERE run_id = ? AND entity_id = ? AND instance_path = ?`
			if backend == "postgres" {
				stateQuery = `SELECT current_state FROM flow_instances WHERE run_id = $1::uuid AND entity_id = $2::uuid AND instance_path = $3`
			}
			routedActivation := loadDecisionCardGateActivation(t, db, backend == "postgres", forkRunID, forkRunID)
			var outputCount int
			outputCountQuery := `SELECT COUNT(*) FROM events WHERE event_name = ? AND run_id = ?`
			if backend == "postgres" {
				outputCountQuery = `SELECT COUNT(*) FROM events WHERE event_name = $1 AND run_id = $2::uuid`
			}
			stateErr := db.QueryRowContext(pipelineCtx, stateQuery, forkRunID, forkRunID, forkRunID).Scan(&currentState)
			outputErr := db.QueryRowContext(pipelineCtx, outputCountQuery, "run_fork.compiled_root_gate_approved", forkRunID).Scan(&outputCount)
			if stateErr != nil || currentState != "done" {
				t.Fatalf("fork root gate state=%q state_err=%v activation=%#v output_count=%d output_err=%v intercept_outcome=%#v, want done/routed/one", currentState, stateErr, routedActivation, outputCount, outputErr, outcome)
			}
			if routedActivation.Status != gateruntime.StatusRouted || routedActivation.DecisionEventID != forkDecisionEventID {
				t.Fatalf("fork root routed activation = %#v", routedActivation)
			}
			var outputEventID, outputRunID, outputEntityID, outputFlowInstance, outputParentID string
			outputQuery := `
				SELECT event_id, run_id, entity_id, flow_instance, source_event_id
				FROM events
				WHERE event_name = ? AND run_id = ?
			`
			if backend == "postgres" {
				outputQuery = `
					SELECT event_id::text, run_id::text, entity_id::text, flow_instance, source_event_id::text
					FROM events
					WHERE event_name = $1 AND run_id = $2::uuid
				`
			}
			if err := db.QueryRowContext(pipelineCtx, outputQuery, "run_fork.compiled_root_gate_approved", forkRunID).Scan(&outputEventID, &outputRunID, &outputEntityID, &outputFlowInstance, &outputParentID); err != nil {
				t.Fatalf("load fork root gate output: %v", err)
			}
			if outputEventID == "" || outputRunID != forkRunID || outputEntityID != forkRunID || outputFlowInstance != forkRunID || outputParentID != forkDecisionEventID {
				t.Fatalf("fork root gate output retained source identity: event=%q run=%q entity=%q flow=%q parent=%q", outputEventID, outputRunID, outputEntityID, outputFlowInstance, outputParentID)
			}
			if _, _, _, err := coordinator.Intercept(pipelineCtx, decisionEvent); err != nil {
				t.Fatalf("repeat committed gate route: %v", err)
			}
			if err := db.QueryRowContext(pipelineCtx, outputCountQuery, "run_fork.compiled_root_gate_approved", forkRunID).Scan(&outputCount); err != nil || outputCount != 1 {
				t.Fatalf("repeat duplicated gate outcome: count=%d error=%v", outputCount, err)
			}

			items, _, err := selected.ListDecisionCards(ctx, decisioncard.ListOptions{RunID: forkRunID, Limit: 10})
			if err != nil {
				t.Fatalf("list fork root authorities: %v", err)
			}
			var forkEffectCard decisioncard.Card
			for _, item := range items {
				if item.Anchor.Kind() == decisioncard.AnchorKindProposedEffect {
					forkEffectCard, err = selected.GetDecisionCard(ctx, item.CardID)
					if err != nil {
						t.Fatalf("load fork root proposed effect: %v", err)
					}
				}
			}
			if forkEffectCard.CardID == "" {
				t.Fatalf("fork root proposed-effect authority missing: %#v", items)
			}
			forkEffectAnchor, err := forkEffectCard.Anchor.ProposedEffect()
			if err != nil {
				t.Fatal(err)
			}
			effectSourceRoute := forkEffectAnchor.Source.Route()
			if forkEffectAnchor.Scope.FlowInstance != forkRunID || forkEffectAnchor.Scope.EntityID != forkRunID || effectSourceRoute.EntityID != forkRunID {
				t.Fatalf("fork root proposed-effect authority retained source identity: anchor=%#v source=%#v", forkEffectAnchor, effectSourceRoute)
			}
			pending, err := selected.LoadProposedEffectContinuation(ctx, forkEffectCard.CardID)
			if err != nil || pending.Validate(forkEffectCard) != nil || forkEffectCard.Status != decisioncard.StatusPending || pending.DecisionEventID != "" || pending.RunID != forkRunID || pending.SourceRunID != forkRunID || pending.EntityID != forkRunID || pending.FlowInstance != forkRunID || pending.BundleHash != target.BundleHash || pending.WorkflowVersion != target.WorkflowVersion || pending.ReplyContextID != "" {
				t.Fatalf("fork pending effect identity/authority = %#v, %v", pending, err)
			}
		})
	}
}

func runForkProposedEffectWithoutReplyForTest(t *testing.T, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation) (decisioncard.Card, decisioncard.ProposedEffectContinuation) {
	t.Helper()
	// These authority fixtures have no captured reply row. Real reply transfer is
	// covered by TestIssue642PendingEffectRetainsOwnChildReplyBothStores.
	continuation.ReplyContextID = ""
	continuation = continuation.Canonical()
	effect, err := continuation.EffectValue()
	if err != nil {
		t.Fatal(err)
	}
	continuation.EffectContentHash, err = canonicaljson.HashValue(effect)
	if err != nil {
		t.Fatal(err)
	}
	card.EffectContentHash = continuation.EffectContentHash
	card, err = decisioncard.New(card)
	if err != nil {
		t.Fatal(err)
	}
	return card, continuation
}

func newRootProposedEffectTestCard(t *testing.T, runID string, now time.Time) (decisioncard.Card, decisioncard.ProposedEffectContinuation) {
	t.Helper()
	card, continuation := newProposedEffectTestCard(t, runID, now, attemptgeneration.Generation{})
	continuation.EntityID = runID
	continuation.FlowInstance = runID
	continuation.SourceRunID = runID
	continuation = continuation.Canonical()
	effect, err := continuation.EffectValue()
	if err != nil {
		t.Fatal(err)
	}
	continuation.EffectContentHash, err = canonicaljson.HashValue(effect)
	if err != nil {
		t.Fatal(err)
	}
	anchor, err := decisioncard.NewProposedEffectAnchor(decisioncard.ProposedEffectAnchor{
		RequestEventID: continuation.RequestEventID, ActivityID: continuation.ActivityID, Decision: "support_reply",
		Scope:  decisioncard.Scope{Kind: decisioncard.ScopeEntity, FlowInstance: runID, EntityID: runID},
		Source: eventtest.RootRoutingSource(runID),
	})
	if err != nil {
		t.Fatal(err)
	}
	card.Anchor = anchor
	card.EffectContentHash = continuation.EffectContentHash
	card, err = decisioncard.New(card)
	if err != nil {
		t.Fatal(err)
	}
	return card, continuation
}

func TestMaterializeRunForkDecisionCardsCreatesForkLocalPendingAuthority(t *testing.T) {
	_, db, _ := testutil.StartPostgres(t)
	cardStore := admitTestPostgresStore(t, db)
	ctx := originalStoreFixtureContext(t, testAuthorActivityContext(), cardStore)
	sourceRunID, forkRunID, entityID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	now := time.Date(2026, 7, 12, 15, 0, 0, 0, time.UTC)
	requireRunningPostgresRunForTest(t, ctx, db, sourceRunID, now)
	requireRunningPostgresRunForTest(t, ctx, db, forkRunID, now)
	sourceActivation, err := gateruntime.New(sourceRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", authorActivityTestBundleHash, testGateRoutes(t), "event-1", now)
	if err != nil {
		t.Fatal(err)
	}
	sourceCard, err := decisioncard.New(decisioncard.Card{
		CardID: sourceActivation.CardID, RunID: sourceRunID,
		ExecutionMode: "live",
		Anchor:        newDecisionCardTestStageAnchor("launch/review", "launch", entityID, sourceActivation.Stage, sourceActivation.ActivationID),
		Snapshot:      freezeDecisionCardTestSnapshot(t, sourceActivation.DecisionID, map[string]any{"summary": "source snapshot"}, map[string]runtimecontracts.WorkflowGateOutcomePlan{"approve": {Verdict: "approve", AdvancesTo: "done"}}),
		BundleHash:    sourceActivation.BundleHash, WorkflowVersion: "1", CreatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cardStore.CreateDecisionCard(ctx, sourceCard); err != nil {
		t.Fatalf("create source card: %v", err)
	}
	forkActivation, err := gateruntime.New(forkRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", sourceActivation.BundleHash, sourceActivation.RoutesJSON, sourceActivation.StartedByEvent, sourceActivation.OpenedAt)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, entityID, "launch/review")
	if err != nil {
		t.Fatal(err)
	}
	if err := runSelectedFixtureMutation(ctx, cardStore, "materialize decision cards", func(txctx context.Context, attempt *mutationprotocol.Attempt) error {
		return cardStore.runForkPostgresOwner.MaterializeRunForkDecisionCardsTx(txctx, attempt, forkRunID, runtimecontracts.BundleIdentity{BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1"}, projection, []runForkGateActivationBinding{{Source: sourceActivation, Fork: forkActivation}}, now.Add(time.Minute), nil)
	}); err != nil {
		t.Fatalf("materialize fork cards: %v", err)
	}
	forkCard, err := cardStore.GetDecisionCard(ctx, forkActivation.CardID)
	if err != nil {
		t.Fatalf("load fork card: %v", err)
	}
	forkAnchor := mustDecisionCardTestStageAnchor(t, forkCard)
	sourceAnchor := mustDecisionCardTestStageAnchor(t, sourceCard)
	if forkCard.RunID != forkRunID || forkCard.CardID == sourceCard.CardID || forkAnchor.StageActivationID == sourceAnchor.StageActivationID || forkCard.Status != decisioncard.StatusPending {
		t.Fatalf("fork card retained source authority: source=%#v fork=%#v", sourceCard, forkCard)
	}
	summary, _ := forkCard.Snapshot.Context.Lookup("summary")
	forkedFrom, _ := forkCard.Provenance.Lookup("forked_from_card_id")
	if forkCard.CardContentHash != sourceCard.CardContentHash || summary.Interface() != "source snapshot" || forkedFrom.Interface() != sourceCard.CardID {
		t.Fatalf("fork card snapshot/provenance = %#v", forkCard)
	}
	forkCards, _, err := cardStore.ListDecisionCards(ctx, decisioncard.ListOptions{RunID: forkRunID, Limit: 10})
	if err != nil {
		t.Fatalf("list fork cards: %v", err)
	}
	if len(forkCards) != 1 || forkCards[0].CardID != forkCard.CardID || forkCards[0].Anchor.Kind() != decisioncard.AnchorKindStageGate {
		t.Fatalf("stage-gate materializer produced unexpected cards: %#v", forkCards)
	}
}

func TestMaterializeRunForkDecisionCardsPreservesCommittedSemanticFields(t *testing.T) {
	const safeInteger = int64(9007199254740991)
	_, db, _ := testutil.StartPostgres(t)
	cardStore := admitTestPostgresStore(t, db)
	ctx := originalStoreFixtureContext(t, testAuthorActivityContext(), cardStore)
	sourceRunID, forkRunID, entityID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	now := time.Date(2026, 7, 13, 15, 0, 0, 0, time.UTC)
	requireRunningPostgresRunForTest(t, ctx, db, sourceRunID, now)
	requireRunningPostgresRunForTest(t, ctx, db, forkRunID, now)
	sourceActivation, err := gateruntime.New(sourceRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", authorActivityTestBundleHash, testGateRoutes(t), "event-1", now)
	if err != nil {
		t.Fatal(err)
	}
	sourceCard, err := decisioncard.New(decisioncard.Card{
		CardID: sourceActivation.CardID, RunID: sourceRunID,
		ExecutionMode: "live",
		Anchor:        newDecisionCardTestStageAnchor("launch/review", "launch", entityID, sourceActivation.Stage, sourceActivation.ActivationID),
		Snapshot: freezeDecisionCardTestSnapshot(t, sourceActivation.DecisionID, map[string]any{"safe_integer": safeInteger}, map[string]runtimecontracts.WorkflowGateOutcomePlan{
			"approve": {Verdict: "approve", AdvancesTo: "done", Input: map[string]runtimecontracts.WorkflowGateInputField{"score": {Type: "integer", Required: true}}, InputOrder: []string{"score"}},
		}),
		BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1", CreatedAt: now,
		Provenance: admitDecisionCardTestObject(t, map[string]any{"safe_integer": safeInteger}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cardStore.CreateDecisionCard(ctx, sourceCard); err != nil {
		t.Fatalf("create source card: %v", err)
	}
	decisionEventID := uuid.NewString()
	if _, err := DecisionCardDomainForTest(cardStore).ApplyDecisionForTest(ctx, decisioncard.DecideRequest{
		CardID: sourceCard.CardID, Verdict: "approve", Fields: admitDecisionCardTestObject(t, map[string]any{"score": safeInteger}),
		PrincipalID: "operator", ObservedContentHash: sourceCard.CardContentHash, DecisionEventID: decisionEventID, Now: now.Add(time.Minute),
	}); err != nil {
		t.Fatalf("decide source card: %v", err)
	}
	if err := sourceActivation.CommitDecision(decisionEventID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := sourceActivation.Route(decisionEventID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	forkActivation, err := gateruntime.New(forkRunID, "launch/review", entityID, "launch", "awaiting_review", "launch_review", sourceActivation.BundleHash, sourceActivation.RoutesJSON, sourceActivation.StartedByEvent, sourceActivation.OpenedAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := forkActivation.CommitDecision(decisionEventID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := forkActivation.Route(decisionEventID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	projection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, entityID, "launch/review")
	if err != nil {
		t.Fatal(err)
	}
	if err := runSelectedFixtureMutation(ctx, cardStore, "materialize committed decision cards", func(txctx context.Context, attempt *mutationprotocol.Attempt) error {
		return cardStore.runForkPostgresOwner.MaterializeRunForkDecisionCardsTx(txctx, attempt, forkRunID, runtimecontracts.BundleIdentity{BundleHash: sourceActivation.BundleHash, WorkflowVersion: "1"}, projection, []runForkGateActivationBinding{{Source: sourceActivation, Fork: forkActivation}}, now.Add(2*time.Minute), nil)
	}); err != nil {
		t.Fatalf("materialize committed fork card: %v", err)
	}
	forkCard, err := cardStore.GetDecisionCard(ctx, forkActivation.CardID)
	if err != nil {
		t.Fatal(err)
	}
	field, _ := forkCard.Fields.Lookup("score")
	fieldNumber, ok := field.Number()
	contextNumber, _ := forkCard.Snapshot.Context.Lookup("safe_integer")
	contextValue, _ := contextNumber.Number()
	provenanceNumber, _ := forkCard.Provenance.Lookup("safe_integer")
	provenanceValue, _ := provenanceNumber.Number()
	if forkCard.Status != decisioncard.StatusDecided || forkCard.DecisionEventID != decisionEventID || !ok || fieldNumber != float64(safeInteger) || contextValue != float64(safeInteger) || provenanceValue != float64(safeInteger) {
		t.Fatalf("committed fork card lost semantic authority: %#v", forkCard)
	}
}

func TestMaterializeRunForkProposedEffectCreatesFreshPendingAuthority(t *testing.T) {
	for _, backend := range eventRecordContractBackends() {
		for _, fields := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fields_%t", backend.name, fields), func(t *testing.T) {
				opened := backend.open(t)
				files := map[string]string{"schema.yaml": "stages:\n  operating: {}\n", "manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n"}
				if fields {
					files["state.yaml"] = "label: text?\n"
				}
				f := newReceiverConfigActivationFixtureForStore(t, opened.store.(agentFixtureFlowStore), false, files, nil, ownStoreTestAgentManager, nil)
				target, err := runtimecontracts.BootBundleIdentity(f.bundle)
				if err != nil {
					t.Fatal(err)
				}
				ctx := f.ctx
				sourceRunID, forkRunID := runtimecorrelation.RunIDFromContext(ctx), uuid.NewString()
				cards := opened.store.(interface {
					decisioncard.Store
					decisioncard.ProposedEffectStore
				})
				now := time.Date(2026, 7, 14, 18, 0, 0, 0, time.UTC)
				ctx = originalStoreFixtureContext(t, ctx, f.store)
				requireRunFixtureForTest(t, ctx, f.store, semanticRunFixture{Origin: semanticScenarioSetupRunOriginForTest(), RunID: forkRunID, Artifact: f.bundle.SourceArtifact, BundleHash: f.bundle.SourceArtifact.BundleHash()})
				for _, runID := range []string{sourceRunID, forkRunID} {
					constructHistoricalSourceFixture(t, runtimecorrelation.WithRunID(ctx, runID), f.store, sqliteFlowActivationRequest(f.bundle, ".", runID, "", runID))
				}
				sourceCard, sourceContinuation := newProposedEffectTestCard(t, sourceRunID, now, attemptgeneration.Generation{})
				// This component fixture proves fresh authority with lawful reply absence,
				// not deletion of a fake source-only reply reference.
				sourceContinuation.ReplyContextID = ""
				sourceContinuation.EntityID, sourceContinuation.FlowInstance = sourceRunID, sourceRunID
				sourceContinuation.BundleHash = f.bundle.SourceArtifact.BundleHash()
				sourceContinuation.WorkflowVersion = f.bundle.WorkflowVersion()
				sourceContinuation = sourceContinuation.Canonical()
				effect, err := sourceContinuation.EffectValue()
				if err != nil {
					t.Fatal(err)
				}
				sourceContinuation.EffectContentHash, err = canonicaljson.HashValue(effect)
				if err != nil {
					t.Fatal(err)
				}
				sourceCard.Anchor, err = decisioncard.NewProposedEffectAnchor(decisioncard.ProposedEffectAnchor{
					RequestEventID: sourceContinuation.RequestEventID, ActivityID: sourceContinuation.ActivityID, Decision: "support_reply",
					Scope: decisioncard.Scope{Kind: decisioncard.ScopeEntity, FlowInstance: sourceRunID, EntityID: sourceRunID}, Source: eventtest.RootRoutingSource(sourceRunID),
				})
				if err != nil {
					t.Fatal(err)
				}
				sourceCard.BundleHash, sourceCard.WorkflowVersion = sourceContinuation.BundleHash, sourceContinuation.WorkflowVersion
				sourceCard.EffectContentHash = sourceContinuation.EffectContentHash
				sourceCard, err = decisioncard.New(sourceCard)
				if err != nil {
					t.Fatal(err)
				}
				if err := cards.CreateProposedEffectCard(ctx, sourceCard, sourceContinuation); err != nil {
					t.Fatal(err)
				}
				point := runfork.RunForkPoint{Kind: runfork.RunForkPointStateRevision, Revision: 1, EventID: uuid.NewString(), Timestamp: now.Add(time.Minute)}
				plan := (runfork.RunForkPlan{SourceRunID: sourceRunID, ForkPoint: point}).WithHistoricalEvents(1, nil)
				projection, err := projectRunForkEntityOwnership(sourceRunID, forkRunID, sourceContinuation.EntityID, sourceContinuation.FlowInstance)
				if err != nil {
					t.Fatal(err)
				}
				correspondence, err := loopruntime.NewForkCorrespondence(nil, forkRunID, projection.Fork.EntityID)
				if err != nil {
					t.Fatal(err)
				}
				materialize := func(c *loopruntime.ForkCorrespondence) error {
					return runSelectedFixtureMutation(ctx, opened.store, "materialize proposed effect cards", func(txctx context.Context, attempt *mutationprotocol.Attempt) error {
						if store, ok := opened.store.(*PostgresStore); ok {
							return store.runForkPostgresOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, forkRunID, target, projection, c, now.Add(2*time.Minute), nil)
						}
						return opened.store.(*SQLiteRuntimeStore).runForkSQLiteOwner.MaterializeRunForkProposedEffectCardsTx(txctx, attempt, plan, forkRunID, target, projection, c, now.Add(2*time.Minute), nil)
					})
				}
				crossed, err := loopruntime.NewForkCorrespondence(nil, forkRunID, uuid.NewString())
				if err != nil {
					t.Fatal(err)
				}
				for _, invalid := range []*loopruntime.ForkCorrespondence{nil, {}, crossed} {
					before := snapshotForkHistoricalExecutionTables(t, f.db, backend.name == "postgres")
					if err := materialize(invalid); err == nil || err.Error() != "fork correspondence does not own the exact child run and entity" {
						t.Fatalf("actual proposed effect lost exact correspondence refusal: %v", err)
					}
					if !reflect.DeepEqual(before, snapshotForkHistoricalExecutionTables(t, f.db, backend.name == "postgres")) {
						t.Fatal("refused proposed-effect correspondence changed source or child state")
					}
				}
				if err := materialize(correspondence); err != nil {
					t.Fatal(err)
				}
				items, _, err := cards.ListDecisionCards(ctx, decisioncard.ListOptions{RunID: forkRunID, Limit: 10})
				if err != nil || len(items) != 1 {
					t.Fatalf("fork proposed cards = %#v, %v", items, err)
				}
				forkCard, err := cards.GetDecisionCard(ctx, items[0].CardID)
				if err != nil {
					t.Fatal(err)
				}
				forkContinuation, err := cards.LoadProposedEffectContinuation(ctx, forkCard.CardID)
				if err != nil {
					t.Fatal(err)
				}
				if sourceContinuation.ReplyContextID != "" || forkContinuation.ReplyContextID != "" {
					t.Fatalf("fork reply absence = source:%q fork:%q, want both absent", sourceContinuation.ReplyContextID, forkContinuation.ReplyContextID)
				}
				if forkCard.Status != decisioncard.StatusPending || forkCard.CardID == sourceCard.CardID || forkContinuation.RequestEventID == sourceContinuation.RequestEventID || forkContinuation.SourceRunID != forkRunID {
					t.Fatalf("fork authority retained source identity: source=%#v/%#v fork=%#v/%#v", sourceCard, sourceContinuation, forkCard, forkContinuation)
				}
				if forkContinuation.Input.Equal(sourceContinuation.Input) == false || forkContinuation.EffectContentHash == sourceContinuation.EffectContentHash {
					t.Fatalf("fork effect content = source:%#v fork:%#v", sourceContinuation, forkContinuation)
				}
				if attempt, found, err := opened.store.(activityTimestampJournal).LoadActivityAttempt(ctx, forkContinuation.RequestEventID); err != nil || found {
					t.Fatalf("fresh pending fork card borrowed historical dispatch: %+v found=%t error=%v", attempt, found, err)
				}
				readback, err := cards.ProposedEffectReadback(ctx, forkCard.CardID)
				if err != nil || readback.DispatchState != "held" || readback.RequestEventID != forkContinuation.RequestEventID {
					t.Fatalf("fresh fork-card dispatch depends on copied evidence: %+v error=%v", readback, err)
				}
				forkedFrom, ok := forkCard.Provenance.Lookup("forked_from_card_id")
				if value, stringOK := forkedFrom.String(); !ok || !stringOK || value != sourceCard.CardID {
					t.Fatalf("fork provenance = %#v", forkCard.Provenance)
				}
			})
		}
	}
}

func TestPrepareRunForkApprovedProposedEffectRequiresUnambiguousTerminalEvidence(t *testing.T) {
	for _, backend := range eventRecordContractBackends() {
		for _, tc := range []struct {
			name         string
			status       string
			wantErr      string
			wantCopied   bool
			requestFault string
		}{
			{name: "succeeded", status: "succeeded", wantCopied: true},
			{name: "failed", status: "failed", wantCopied: true},
			{name: "uncertain", status: "uncertain", wantErr: "ambiguous dispatch evidence"},
			{name: "started", status: "started", wantErr: "recorded evidence is not terminal"},
			{name: "missing", status: "missing", wantErr: "cannot authorize a fork-local call"},
			{name: "unstarted_without_own_proposal", status: "unstarted", wantErr: "cannot authorize a fork-local call"},
			{name: "foreign_request_run", status: "succeeded", requestFault: "source_run_id", wantErr: "foreign request coordinates"},
			{name: "changed_request_input", status: "succeeded", requestFault: "input", wantErr: "changed its exact released request"},
		} {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				fixture := backend.open(t)
				db := fixture.db
				sourceRunID := uuid.NewString()
				now := time.Date(2026, 7, 14, 19, 0, 0, 0, time.UTC)
				if tc.status == "unstarted" {
					// The fork copies this approval as open, with its deadlines.
					now = time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
				}
				cards := fixture.store.(interface {
					selectedActivityProjectionStore
					storeTestDurableEventBusStore
					decisioncard.Store
					decisioncard.ProposedEffectStore
				})
				source := selectedActivityProducerSourceWithLoops(t, false, false)
				ctx := seedSelectedActivitySourceRun(t, fixture, sourceRunID, source)
				card, continuation := newDeclaredRootActivityCard(t, sourceRunID, now, source)
				parent := eventtest.ExistingRunRootIngress(continuation.SourceEventID, "support.drafted", "test", "", []byte(`{}`), 0, sourceRunID, events.EventEnvelope{}, now)
				if err := commitSemanticPipelineProcessedEventFixture(ctx, cards, parent); err != nil {
					t.Fatal(err)
				}
				constructSelectedActivityProducerFixture(t, ctx, fixture.store.(agentFixtureFlowStore), source, parent, ".", now)
				captureFanOutBarrierForkRevision(t, ctx, db, sourceRunID, backend.name == "postgres")
				if err := cards.CreateProposedEffectCard(ctx, card, continuation); err != nil {
					t.Fatal(err)
				}
				decisionEventID := uuid.NewString()
				if _, err := DecisionCardDomainForTest(cards).ApplyDecisionForTest(ctx, decisioncard.DecideRequest{
					CardID: card.CardID, Verdict: "approve", PrincipalID: "operator",
					ObservedContentHash: card.CardContentHash, DecisionEventID: decisionEventID, Now: now.Add(time.Minute),
				}); err != nil {
					t.Fatal(err)
				}
				decisionEvent := eventtest.RuntimeControl(decisionEventID, "mailbox.card_decided", "platform", "", []byte(`{"card_id":"`+card.CardID+`"}`), 0, sourceRunID, "", events.EventEnvelope{}, now.Add(time.Minute))
				if err := commitSemanticPipelineProcessedEventFixture(ctx, cards, decisionEvent); err != nil {
					t.Fatal(err)
				}
				owner, err := activityidentity.ParseOwnerKey(continuation.NodeID)
				if err != nil {
					t.Fatal(err)
				}
				resultEventID := activityidentity.ResultEventID(activityidentity.Fact{
					RunID: sourceRunID, SourceEventID: continuation.SourceEventID, EntityID: continuation.EntityID,
					Owner: owner, ExecutionFlowID: continuation.FlowID,
					HandlerEventKey: continuation.HandlerEventKey,
					ActivityID:      continuation.ActivityID, Tool: continuation.Tool, Attempt: 1,
				}, continuation.SuccessEvent)
				var storedResultEventID any = resultEventID
				var resultEventType any = continuation.SuccessEvent
				var resultPayload any = `{"activity_id":"send_support_reply","result":{"ok":true}}`
				var failure any
				startedAt := now.Add(3 * time.Minute).Format(time.RFC3339Nano)
				var completedAt any = startedAt
				switch tc.status {
				case "failed":
					resultEventType = continuation.FailureEvent
					storedResultEventID = activityidentity.ResultEventID(activityidentity.Fact{
						RunID: sourceRunID, SourceEventID: continuation.SourceEventID, EntityID: continuation.EntityID,
						Owner: owner, ExecutionFlowID: continuation.FlowID, HandlerEventKey: continuation.HandlerEventKey,
						ActivityID: continuation.ActivityID, Tool: continuation.Tool, Attempt: 1,
					}, continuation.FailureEvent)
					envelope, ok := failures.EnvelopeFromError(failures.New(failures.ClassLifecycleConflict, "provider_rejected", "activity-runtime", "execute", nil))
					if !ok {
						t.Fatal("missing failed activity evidence")
					}
					failure = forkTestJSON(t, envelope)
					resultPayload = forkTestJSON(t, map[string]any{"activity_id": continuation.ActivityID, "failure": envelope})
				case "uncertain":
					resultEventType = continuation.FailureEvent
					envelope, ok := failures.EnvelopeFromError(failures.New(failures.ClassOutcomeUncertain, "provider_outcome_uncertain", "activity-runtime", "execute", nil))
					if !ok {
						t.Fatal("missing uncertain activity evidence")
					}
					failure = forkTestJSON(t, envelope)
					resultPayload = forkTestJSON(t, map[string]any{"activity_id": continuation.ActivityID, "failure": envelope})
				case "started":
					storedResultEventID, resultEventType, resultPayload, failure, completedAt = nil, nil, nil, nil, nil
				}
				if tc.status != "missing" && tc.status != "unstarted" {
					record := runtimepipeline.ActivityAttemptRecord{
						RequestEventID: continuation.RequestEventID, RunID: sourceRunID, ExecutionMode: executionmode.Live,
						SourceEventID: continuation.SourceEventID, EntityID: continuation.EntityID, FlowInstance: continuation.FlowInstance,
						NodeID: continuation.NodeID, HandlerEventKey: continuation.HandlerEventKey, ActivityID: continuation.ActivityID,
						Tool: continuation.Tool, Attempt: 1, Status: tc.status, SuccessEvent: continuation.SuccessEvent,
						FailureEvent: continuation.FailureEvent, InputHash: "input-hash", Generation: continuation.Generation,
					}
					if tc.status != "started" {
						record.ResultEventID = storedResultEventID.(string)
						record.ResultEventType = resultEventType.(string)
						if err := json.Unmarshal([]byte(resultPayload.(string)), &record.ResultPayload); err != nil {
							t.Fatal(err)
						}
						if failure != nil {
							if err := json.Unmarshal([]byte(failure.(string)), &record.Failure); err != nil {
								t.Fatal(err)
							}
						}
					}
					seedApprovedActivityRecordedEvidence(t, ctx, fixture, backend.name == "postgres", record, startedAt, completedAt)
				}

				requestPayload := map[string]any{
					"activity_id": continuation.ActivityID, "tool": continuation.Tool, "input": continuation.Input.Interface(),
					"bundle_hash": continuation.BundleHash, "workflow_version": continuation.WorkflowVersion,
					"success_event":  continuation.SuccessEvent,
					"failure_event":  continuation.FailureEvent,
					"revision_event": continuation.RevisionEvent, "rejected_event": continuation.RejectedEvent,
					"entity_id": continuation.EntityID, "node_id": continuation.NodeID, "flow_id": continuation.FlowID,
					"flow_instance":     continuation.FlowInstance,
					"handler_event_key": continuation.HandlerEventKey, "source_event_id": continuation.SourceEventID,
					"source_run_id": sourceRunID, "source_task_id": continuation.SourceTaskID,
					"parent_event_id": continuation.ParentEventID, "chain_depth": continuation.ChainDepth,
				}
				switch tc.requestFault {
				case "source_run_id":
					requestPayload["source_run_id"] = uuid.NewString()
				case "input":
					requestPayload["input"] = map[string]any{"foreign_request": true}
				}
				payload, err := json.Marshal(requestPayload)
				if err != nil {
					t.Fatal(err)
				}
				anchor, err := card.Anchor.ProposedEffect()
				if err != nil {
					t.Fatal(err)
				}
				request := eventtest.ChildForProducerWithRoutingSource(continuation.RequestEventID, runForkActivityRequestEvent, eventtest.Producer(events.EventProducerPlatform, "workflow"), "", payload, 1,
					events.EventLineage{RunID: sourceRunID, ParentEventID: decisionEventID, ExecutionMode: continuation.ExecutionMode}, events.EventEnvelope{}, anchor.Source, now.Add(2*time.Minute))
				fact, err := runtimecorrelation.NewSourceArtifactFact(continuation.BundleHash)
				if err != nil {
					t.Fatal(err)
				}
				admission, err := runtimepkg.NewRuntimePayloadAdmitter(nil, source, fact)(ctx, request, events.EventPayloadProducer(request, continuation.FlowID))
				if err != nil {
					t.Fatalf("admit exact approved activity request: %v", err)
				}
				request, err = events.ApplyPayloadAdmission(request, admission)
				if err != nil {
					t.Fatal(err)
				}
				admitted, err := events.AdmitForPublish(request, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
				if err != nil {
					t.Fatal(err)
				}
				acknowledged := pipelineobligation.Acknowledged("pipeline_persisted")
				disposition := &acknowledged
				if tc.status == "unstarted" {
					disposition = nil
				}
				if _, err := commitAdmittedSemanticEventFixtureOutcomeWithDisposition(ctx, cards, admitted, nil, pipelineobligation.ScopeDirect, disposition); err != nil {
					t.Fatal(err)
				}
				if _, err := cards.CompleteProposedEffectRoute(ctx, card.CardID, decisionEventID, now.Add(2*time.Minute)); err != nil {
					t.Fatal(err)
				}
				if tc.requestFault == "source_run_id" {
					before := historicalContextDatabaseRows(t, db, backend.name == "postgres")
					_, err := cards.PlanRunFork(ctx, runfork.RunForkPlanRequest{SourceRunID: sourceRunID, At: request.ID()})
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("foreign request planning refusal = %v, want %q", err, tc.wantErr)
					}
					historicalContextRequireUnchanged(t, before, historicalContextDatabaseRows(t, db, backend.name == "postgres"))
					return
				}
				// Removing selected approval cannot replace the original declaration
				// or turn its ambiguous/missing evidence into a fresh child call.
				parentBundle, ok := semanticview.Bundle(source)
				if !ok {
					t.Fatal("source fixture has no admitted bundle")
				}
				targetRoot := t.TempDir()
				for _, entry := range parentBundle.SourceArtifact.Entries() {
					path := filepath.Join(targetRoot, filepath.FromSlash(entry.Label()))
					if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
						t.Fatal(err)
					}
					contents := entry.Bytes()
					if entry.Label() == "nodes.yaml" {
						contents = []byte(strings.ReplaceAll(string(contents), ", approval: {decision: support_reply}", ""))
					}
					if err := os.WriteFile(path, contents, 0600); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(filepath.Join(targetRoot, "README.md"), []byte("Exact target C, unchanged effect declaration.\n"), 0600); err != nil {
					t.Fatal(err)
				}
				repo := runtimepipeline.WorkflowRepoRoot()
				targetBundle, err := runtimecontracts.LoadWorkflowContractBundleWithOverrides(repo, targetRoot, runtimecontracts.DefaultPlatformSpecFile(repo))
				if err != nil {
					t.Fatal(err)
				}
				if targetBundle.Nodes["support"].EventHandlers["support.drafted"].Activity.Approval != nil ||
					parentBundle.Nodes["support"].EventHandlers["support.drafted"].Activity.Approval.Decision != "support_reply" {
					t.Fatal("selected declaration replaced the exact retained original approval")
				}
				materializationRequest := selectedSourceMaterializationRequest(t, ctx, cards, sourceRunID, request.ID(), semanticview.Wrap(targetBundle))
				targetCtx := runtimecorrelation.WithRootAdmission(runtimecorrelation.WithSourceArtifactFact(ctx, materializationRequest.SourceArtifactFact), materializationRequest.RootAdmission)
				targetCtx = authoractivity.WithScope(targetCtx, authoractivity.BundleScope(authorActivityTestRuntimeInstanceID, materializationRequest.SourceArtifactFact.BundleHash()))
				child, err := cards.MaterializeRunForkForSelectedContractExecution(targetCtx, materializationRequest)
				if err != nil {
					t.Fatal(err)
				}
				if child.MaterializedEntityCount != 2 || child.SelectedContractBinding == nil {
					t.Fatalf("approved-effect fixture requires its bound source state: %#v", child)
				}
				if child.SelectedContractBinding.ContractSelection.BundleHash != targetBundle.SourceArtifact.BundleHash() || child.SelectedContractBinding.ContractSelection.BundleHash == parentBundle.SourceArtifact.BundleHash() {
					t.Fatal("recorded-result fork did not consume independent target C")
				}
				forkRunID := child.ForkRunID
				if tc.status == "unstarted" {
					removed, err := db.ExecContext(ctx, `DELETE FROM proposed_effect_continuations WHERE run_id=$1`, forkRunID)
					if err != nil {
						t.Fatal(err)
					}
					if rows, err := removed.RowsAffected(); err != nil || rows != 1 {
						t.Fatalf("the fork's own proposals = %d, want one: %v", rows, err)
					}
				}
				if tc.requestFault == "" {
					requireOriginalActivityProposalComparisonControls(t, ctx, cards, request, card.CardID, continuation.BundleHash, targetBundle.SourceArtifact.BundleHash())
				}
				if tc.wantCopied {
					lateFact := activityidentity.Fact{RunID: sourceRunID, SourceEventID: request.ID(),
						EntityID: continuation.EntityID, Owner: owner, ExecutionFlowID: continuation.FlowID,
						HandlerEventKey: continuation.HandlerEventKey, ActivityID: continuation.ActivityID, Tool: continuation.Tool, Attempt: 1}
					latePayload := make(map[string]any, len(requestPayload))
					for key, value := range requestPayload {
						latePayload[key] = value
					}
					latePayload["source_event_id"] = request.ID()
					lateRaw, err := json.Marshal(latePayload)
					if err != nil {
						t.Fatal(err)
					}
					late := eventtest.ChildForProducerWithRoutingSource(activityidentity.RequestEventID(lateFact), runForkActivityRequestEvent,
						request.Producer(), "", lateRaw, 1, events.EventLineage{RunID: sourceRunID, ParentEventID: request.ID(), ExecutionMode: continuation.ExecutionMode},
						events.EventEnvelope{}, anchor.Source, now.Add(4*time.Minute))
					if err := commitSemanticPipelineProcessedEventFixture(ctx, cards, late); err != nil {
						t.Fatal(err)
					}
					before := historicalContextDatabaseRows(t, db, backend.name == "postgres")
					// The loader processes these by committed time: the reusable
					// first attempt is inserted before the later input refuses.
					loaded, err := cards.LoadRunForkSelectedContractSourceEvents(targetCtx, sourceRunID, forkRunID, []string{request.ID(), late.ID()}, materializationRequest.OriginalLoopCarriage, originalRootAdmissionForRun(t, cards, sourceRunID))
					if err == nil || !strings.Contains(err.Error(), "outside the bound fork revision") || len(loaded) != 0 {
						t.Fatalf("late input did not roll back the earlier approved copy: loaded=%d error=%v", len(loaded), err)
					}
					historicalContextRequireUnchanged(t, before, historicalContextDatabaseRows(t, db, backend.name == "postgres"))
				}
				var prepared runfork.RunForkSelectedContractSourceEvent
				sourceEventBefore := selectedActivityPersistedSourceEvidence(t, db, request.ID())
				sourceAttemptBefore, sourceAttemptFound, err := fixture.store.(activityTimestampJournal).LoadActivityAttempt(ctx, request.ID())
				if err != nil || sourceAttemptFound == (tc.status == "missing" || tc.status == "unstarted") {
					t.Fatalf("original journal inventory: found=%t error=%v", sourceAttemptFound, err)
				}
				beforePrepare := historicalContextDatabaseRows(t, db, backend.name == "postgres")
				// An unrelated caller reply must not fill an empty original binding.
				loadCtx := events.WithDeliveryContext(targetCtx, events.DeliveryContext{Reply: &events.ReplyContextRef{ID: "foreign-caller-reply"}})
				loaded, err := cards.LoadRunForkSelectedContractSourceEvents(loadCtx, sourceRunID, forkRunID, []string{continuation.RequestEventID}, materializationRequest.OriginalLoopCarriage, originalRootAdmissionForRun(t, cards, sourceRunID))
				if err == nil {
					if len(loaded) != 1 {
						t.Fatalf("prepared count=%d", len(loaded))
					}
					prepared = loaded[0]
				}
				if tc.wantErr != "" {
					historicalContextRequireUnchanged(t, beforePrepare, historicalContextDatabaseRows(t, db, backend.name == "postgres"))
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("prepare error = %v, want %q", err, tc.wantErr)
					}
					var copied int
					if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM activity_attempts WHERE run_id=$1`, forkRunID).Scan(&copied); err != nil || copied != 0 {
						t.Fatalf("rejected evidence copied child attempts: count=%d err=%v", copied, err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				var forkPayload runForkActivityRequestPayload
				if err := json.Unmarshal(prepared.Payload, &forkPayload); err != nil {
					t.Fatal(err)
				}
				if prepared.RoutingSource != eventtest.RootRoutingSource(forkRunID) || forkPayload.EntityID != forkRunID || forkPayload.SourceRunID != forkRunID {
					t.Fatalf("approved effect lost root identity or confirmation policy: source=%#v payload=%#v", prepared.RoutingSource, forkPayload)
				}
				forkOwner, err := activityidentity.ParseOwnerKey(forkPayload.NodeID)
				if err != nil {
					t.Fatal(err)
				}
				forkRequestID := activityidentity.RequestEventID(activityidentity.Fact{
					RunID: forkRunID, SourceEventID: forkPayload.SourceEventID, ParentEventID: forkPayload.ParentEventID,
					EntityID: forkPayload.EntityID, Owner: forkOwner, ExecutionFlowID: forkPayload.FlowID,
					HandlerEventKey: forkPayload.HandlerEventKey, ActivityID: forkPayload.ActivityID, Tool: forkPayload.Tool, Attempt: 1,
				})
				var copiedStatus, copiedEntity, copiedFlow string
				if err := db.QueryRowContext(ctx, `SELECT status, entity_id, flow_instance FROM activity_attempts WHERE request_event_id = $1`, forkRequestID).Scan(&copiedStatus, &copiedEntity, &copiedFlow); err != nil {
					t.Fatal(err)
				}
				if !tc.wantCopied || copiedStatus != tc.status || copiedEntity != forkRunID || copiedFlow != forkRunID {
					t.Fatalf("copied status=%q entity=%q flow=%q", copiedStatus, copiedEntity, copiedFlow)
				}
				copied, found, err := fixture.store.(activityTimestampJournal).LoadActivityAttempt(ctx, forkRequestID)
				if err != nil || !found || copied.ResultEventType != resultEventType || copied.ResultEventID == storedResultEventID || copied.InputHash != "input-hash" || copied.ReplyContextID != "" {
					t.Fatalf("terminal approved result lost fork-local identity: %#v found=%v err=%v", copied, found, err)
				}
				if tc.status == "failed" && (copied.Failure == nil || copied.Failure.Detail.Code != "provider_rejected") {
					t.Fatalf("approved failed result lost its terminal failure: %#v", copied.Failure)
				}
				sourceAttemptAfter, found, err := fixture.store.(activityTimestampJournal).LoadActivityAttempt(ctx, request.ID())
				if err != nil || !found || !reflect.DeepEqual(sourceAttemptBefore, sourceAttemptAfter) ||
					!reflect.DeepEqual(sourceEventBefore, selectedActivityPersistedSourceEvidence(t, db, request.ID())) {
					t.Fatalf("child preparation changed the physical original request or journal: found=%t error=%v", found, err)
				}
			})
		}
	}
}

// The native journal owns the coupled live-parent write. Only the recorded
// clock representation is substituted, as in the timestamp reuse controls.
func seedApprovedActivityRecordedEvidence(t *testing.T, ctx context.Context, fixture authorActivityReceiptFixture, postgres bool, record runtimepipeline.ActivityAttemptRecord, startedAt string, completedAt any) {
	t.Helper()
	err := func() error {
		fixtureContext := ctx
		fixtureOwner := any(fixture.store)
		write := func(ctx context.Context, tx *sql.Tx) error {
			dialect := activityjournal.DialectSQLite
			active := func(ctx context.Context, runID string) error { return runstate.RequireSQLiteActiveTx(ctx, tx, runID) }
			if postgres {
				dialect = activityjournal.DialectPostgres
				active = func(ctx context.Context, runID string) error { return runstate.RequirePostgresActiveTx(ctx, tx, runID) }
			}
			story := &activityStorySpy{}
			if _, inserted, err := activityjournal.Start(ctx, tx, dialect, active, story, record); err != nil {
				return err
			} else if !inserted {
				return fmt.Errorf("approved recorded activity already exists")
			}
			if record.Status != runtimepipeline.ActivityAttemptStatusStarted {
				if _, committed, err := activityjournal.Complete(ctx, tx, dialect, active, story, record); err != nil {
					return err
				} else if !committed {
					return fmt.Errorf("approved recorded activity did not settle")
				}
			}
			_, err := tx.ExecContext(ctx, `UPDATE activity_attempts SET started_at=$1,completed_at=$2,updated_at=$1 WHERE request_event_id=$3`, startedAt, completedAt, record.RequestEventID)
			return err
		}
		switch owner := fixtureOwner.(type) {
		case *PostgresStore:
			if owner == nil || owner.backend == nil {
				return fmt.Errorf("postgres event fixture store is required")
			}
			return owner.backend.RunTransaction(fixtureContext, write)
		case *SQLiteRuntimeStore:
			if owner == nil || owner.backend == nil {
				return fmt.Errorf("sqlite event fixture store is required")
			}
			return owner.backend.RunTransaction(fixtureContext, "unrevisioned event fixture", write)
		default:
			return fmt.Errorf("event fixture store %T is unsupported", fixtureOwner)
		}
	}()
	if err != nil {
		t.Fatal(err)
	}
}

func requireOriginalActivityProposalComparisonControls(t *testing.T, ctx context.Context, cards interface {
	decisioncard.Store
	decisioncard.ProposedEffectStore
}, request events.Event, cardID, originalBundle, selectedBundle string) {
	t.Helper()
	card, err := cards.GetDecisionCard(ctx, cardID)
	if err != nil {
		t.Fatal(err)
	}
	continuation, err := cards.LoadProposedEffectContinuation(ctx, cardID)
	if err != nil {
		t.Fatal(err)
	}
	if continuation.ReplyContextID != "" || request.DeliveryContext().ReplyContextID() != "" {
		t.Fatal("empty-original control acquired a fabricated reply")
	}
	if err := runtimepipeline.ValidateRecordedActivityProposal(request, card, continuation, "support_reply", originalBundle); err != nil {
		t.Fatalf("exact original native proposal: %v", err)
	}
	for _, fault := range []string{"foreign_proposal_run", "foreign_proposal_request", "selected_bundle", "foreign_reply"} {
		t.Run(fault, func(t *testing.T) {
			candidateCard, candidateContinuation, candidateRequest, bundle := card, continuation, request, originalBundle
			switch fault {
			case "foreign_proposal_run":
				candidateCard.RunID = uuid.NewString()
			case "foreign_proposal_request":
				candidateContinuation.RequestEventID = uuid.NewString()
			case "selected_bundle":
				bundle = selectedBundle
			case "foreign_reply":
				candidateRequest = events.NewContextDeliveryEvent(request, events.DeliveryContext{Reply: &events.ReplyContextRef{ID: "foreign-reply"}}).Event()
			}
			if err := runtimepipeline.ValidateRecordedActivityProposal(candidateRequest, candidateCard, candidateContinuation, "support_reply", bundle); err == nil {
				t.Fatal("foreign proposal/request evidence was admitted")
			}
		})
	}
	if request.DeliveryContext().ReplyContextID() != "" {
		t.Fatal("proposal comparison changed immutable physical history")
	}
}
