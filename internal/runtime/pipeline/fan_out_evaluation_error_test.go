package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
)

type joinedFanOutEvaluationOwner struct {
	*fanOutClaimOutcomeOwner
	failure error
	group   pipelineobligation.PublicationGroup
	input   FanOutEvaluationInput
}

func (o *joinedFanOutEvaluationOwner) BeginFanOutEvaluation(context.Context, fanoutobligation.Claim, func(FanOutEvaluationInput) error) (FanOutEvaluationInput, pipelineobligation.PublicationGroup, error) {
	return o.input, o.group, o.failure
}

func (o *joinedFanOutEvaluationOwner) BlockFanOutClaim(_ context.Context, block FanOutBlockRequest) (FanOutClaimSettlement, error) {
	o.blocks = append(o.blocks, block)
	return FanOutClaimSettlement{}, nil
}

type failedFanOutEvaluationClose struct {
	pipelineobligation.PublicationGroup
	failure error
}

func (g failedFanOutEvaluationClose) Close(context.Context) error { return g.failure }

type fanOutCarrySnapshotTestStore struct {
	deliverylifecycle.Store
	failure error
	readID  string
}

func (s *fanOutCarrySnapshotTestStore) Snapshot(_ context.Context, id string) (deliverylifecycle.Snapshot, error) {
	s.readID = id
	return deliverylifecycle.Snapshot{EventID: "different"}, s.failure
}

func TestFanOutCarryReadPreservesClaimDisposition(t *testing.T) {
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	source := loadWorkflowTempSource(t, map[string]string{
		"manifest.yaml": manifest, "child/manifest.yaml": manifest,
		"schema.yaml":       "inputs: [batch.ready]\noutputs: [batch.ready]\nconnect: [{event: batch.ready, from: ., to: child, resolution: create, key_from: generated.uuid}]\n",
		"events.yaml":       "batch.ready: {items: [integer]}\n",
		"child/schema.yaml": "instance: child_id\ninputs: [batch.ready]\noutputs: [item.ready]\nstages: {ready: {}}\n",
		"child/events.yaml": "batch.ready: {items: [integer], child_id: uuid}\nitem.ready: {value: integer}\n",
		"child/state.yaml":  "child_id: uuid\n",
		"child/nodes.yaml":  "worker:\n  batch.ready:\n    fan_out: {items_from: payload.items, as: row, identity: 'string(row)', emit: {event: item.ready, fields: {value: row}}}\n",
	})
	node := pipelineSourceNode(t, source, "child", "worker")
	plan := source.FanOutPlansForHandler(node, "batch.ready")[0]
	claim := fanOutFailureTestClaim()
	claim.Key.ElementRef = plan.Ref.ElementRef
	trigger := eventtest.RunCreatingRootIngress(eventtest.UUID("carry-trigger"), "batch.ready", "", "", []byte(`{"items":[1]}`), 0, claim.Key.RunID, "", events.EventEnvelope{}, time.Now())
	target := events.MustExistingEntityTarget(events.RouteIdentity{FlowID: "child", FlowInstance: "child/one", EntityID: "one"})
	ref := fanoutobligation.SourceRef{Kind: fanoutobligation.SourceEventPayloadField, Field: "items", EventID: trigger.ID()}
	intent := fanoutobligation.Intent{Request: fanoutobligation.IntentRequest{Key: claim.Key, PlanRef: plan.Ref, Source: ref, Cardinality: 1,
		Capsule: fanoutobligation.Capsule{NodeKey: node.Key(), ExecutionFlowID: "child", HandlerEventKey: "batch.ready", EntityID: "one",
			Route: flowidentity.RouteForInstancePath("child/one"), Receiver: &fanoutobligation.ExecutionReceiver{Node: node, Target: target},
			ProducerSource: events.NewPlatformControlRoutingSource(), SourcePlanRef: plan.Ref, SourceProjection: plan.SemanticEvidence(),
			Lineage: events.EventLineage{RunID: trigger.RunID(), ParentEventID: trigger.ID(), ExecutionMode: trigger.ExecutionMode()}}},
		Source: ref, Status: fanoutobligation.StatusOpen, NextChunkSize: 1, CreatedAt: trigger.CreatedAt(), UpdatedAt: trigger.CreatedAt()}
	closing := errors.New("publication group closed")
	unknown := errors.New("delivery read failed")
	retry := &FanOutEvaluationLoadError{Cause: unknown, Stage: "validate_carry", Disposition: FanOutReadRetry}
	for _, tc := range []struct {
		name string
		err  error
		want fanOutTurnDisposition
	}{
		{"canceled", context.Canceled, fanOutTurnYielded}, {"unknown", unknown, fanOutTurnYielded},
		{"not_found", deliverylifecycle.ErrNotFound, fanOutTurnYielded}, {"mixed", errors.Join(retry, context.Canceled), fanOutTurnYielded},
		{"typed_retry", retry, fanOutTurnRetryWait}, {"contradiction", nil, fanOutTurnReleased},
	} {
		t.Run(tc.name, func(t *testing.T) {
			releases := 0
			owner := &joinedFanOutEvaluationOwner{
				group: failedFanOutEvaluationClose{failure: closing}, input: FanOutEvaluationInput{Trigger: trigger, Items: []any{1}},
				fanOutClaimOutcomeOwner: &fanOutClaimOutcomeOwner{
					claimFn: func(context.Context, FanOutClaimRequest) (fanoutobligation.Intent, fanoutobligation.Claim, bool, error) {
						return intent, claim, true, nil
					},
					releaseFn: func(ctx context.Context, got fanoutobligation.Claim) (FanOutClaimSettlement, error) {
						if got != claim || ctx.Err() != nil {
							t.Fatal("release lost the exact live claim")
						}
						releases++
						return FanOutClaimSettlement{Acknowledged: true}, nil
					},
				},
			}
			store, bus := &fanOutCarrySnapshotTestStore{failure: tc.err}, &fanOutClaimOutcomeBus{}
			pc := &PipelineCoordinator{module: staticSemanticWorkflowModule{source}, deliveryStore: store, bus: bus,
				sourceArtifactFact: mustPipelineTestSourceArtifactFact(plan.Ref.BundleHash), fanOutOwnerID: claim.Owner}
			got, err := pc.claimAndServeFanOutTurn(context.Background(), owner, nil, time.Now())
			if got != tc.want || store.readID != claim.Key.TriggeringDeliveryID || !errors.Is(err, closing) ||
				(tc.err != nil && !errors.Is(err, tc.err)) || (releases == 1) != (tc.want != fanOutTurnRetryWait) ||
				(len(owner.blocks) != 0) != (tc.err == nil) || (len(owner.retryRelease) != 0) != (tc.want == fanOutTurnRetryWait) ||
				len(owner.commands) != 0 || bus.prepares != 0 {
				t.Fatalf("carry: disposition=%v releases=%d blocks=%v retries=%v err=%v", got, releases, owner.blocks, owner.retryRelease, err)
			}
			if len(owner.blocks) > 0 && owner.blocks[0].Claim != claim || len(owner.retryRelease) > 0 && (owner.retryRelease[0].Claim != claim || !owner.retryRelease[0].ReadEvaluation) {
				t.Fatal("wrong claim or retry class in carry settlement")
			}
		})
	}
}

func TestFanOutCompositeLoadPreservesJoinedFailureAndCleanup(t *testing.T) {
	hydration := errors.New("independent hydration failure")
	sibling := errors.New("independent composite cleanup failure")
	closing := errors.New("group close failure")
	releasing := errors.New("exact claim release failure")
	claim := fanOutFailureTestClaim()
	owner := &joinedFanOutEvaluationOwner{
		failure: errors.Join(&FanOutEvaluationLoadError{Cause: hydration}, sibling),
		group:   failedFanOutEvaluationClose{failure: closing},
		fanOutClaimOutcomeOwner: &fanOutClaimOutcomeOwner{
			claimFn: func(context.Context, FanOutClaimRequest) (fanoutobligation.Intent, fanoutobligation.Claim, bool, error) {
				return fanoutobligation.Intent{Request: fanoutobligation.IntentRequest{Key: claim.Key}}, claim, true, nil
			},
			releaseFn: func(ctx context.Context, got fanoutobligation.Claim) (FanOutClaimSettlement, error) {
				if got != claim || ctx.Err() != nil {
					t.Fatal("release lost exact claim or retained cancellation")
				}
				return FanOutClaimSettlement{}, releasing
			},
		},
	}
	pc := &PipelineCoordinator{sourceArtifactFact: mustPipelineTestSourceArtifactFact(pipelineTestBundleHash), fanOutOwnerID: claim.Owner}
	_, err := pc.claimAndServeFanOutTurn(context.Background(), owner, nil, time.Now())
	for _, cause := range []error{hydration, sibling, closing, releasing} {
		if !errors.Is(err, cause) {
			t.Errorf("lost joined failure %v: %v", cause, err)
		}
	}
	if len(owner.retryRelease) != 0 || len(owner.commands) != 0 {
		t.Fatal("load failure entered retry or durable commit")
	}
	for _, test := range []struct {
		name      string
		failure   error
		wantBlock bool
		wantRetry bool
	}{
		{"canceled", &FanOutEvaluationLoadError{Cause: context.Canceled, Disposition: FanOutReadYield}, false, false},
		{"deadline", &FanOutEvaluationLoadError{Cause: context.DeadlineExceeded, Disposition: FanOutReadRetry}, false, true},
		{"joined_cancellation", errors.Join(&FanOutEvaluationLoadError{Cause: context.Canceled}, context.DeadlineExceeded), false, false},
		{"independent_sibling", errors.Join(&FanOutEvaluationLoadError{Cause: context.Canceled, Disposition: FanOutReadRetry}, sibling), false, false},
		{"independent_hydration", &FanOutEvaluationLoadError{Cause: errors.Join(context.Canceled, hydration)}, false, false},
		{"disposed_unknown", &FanOutEvaluationLoadError{Cause: hydration, Disposition: FanOutReadRetry}, false, true},
		{"proved_defect", &FanOutEvaluationLoadError{Cause: hydration, Disposition: FanOutReadDefect}, true, false},
		{"defect_with_unevidenced_cleanup", errors.Join(&FanOutEvaluationLoadError{Cause: hydration, Disposition: FanOutReadDefect}, sibling), false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			releases := 0
			owner := &joinedFanOutEvaluationOwner{
				failure: test.failure,
				group:   failedFanOutEvaluationClose{failure: closing},
				fanOutClaimOutcomeOwner: &fanOutClaimOutcomeOwner{
					claimFn: func(context.Context, FanOutClaimRequest) (fanoutobligation.Intent, fanoutobligation.Claim, bool, error) {
						return fanoutobligation.Intent{Request: fanoutobligation.IntentRequest{Key: claim.Key}}, claim, true, nil
					},
					releaseFn: func(ctx context.Context, got fanoutobligation.Claim) (FanOutClaimSettlement, error) {
						releases++
						if got != claim || ctx.Err() != nil {
							t.Fatal("release lost exact claim or retained cancellation")
						}
						return FanOutClaimSettlement{}, releasing
					},
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			disposition, err := pc.claimAndServeFanOutTurn(ctx, owner, nil, time.Now())
			if (len(owner.blocks) != 0) != test.wantBlock || (!test.wantBlock && !test.wantRetry && disposition != fanOutTurnYielded) {
				t.Errorf("disposition=%v blocks=%d wantBlock=%v", disposition, len(owner.blocks), test.wantBlock)
			}
			causes := []error{test.failure, closing}
			if !test.wantRetry {
				causes = append(causes, releasing)
			}
			for _, cause := range causes {
				if !errors.Is(err, cause) {
					t.Errorf("lost failure %v: %v", cause, err)
				}
			}
			wantReleases, wantRetries := 1, 0
			if test.wantRetry {
				wantReleases, wantRetries = 0, 1
			}
			if releases != wantReleases || len(owner.retryRelease) != wantRetries || len(owner.commands) != 0 {
				t.Fatalf("release=%d retry=%d commit=%d", releases, len(owner.retryRelease), len(owner.commands))
			}
			if test.wantRetry && (!owner.retryRelease[0].ReadEvaluation || disposition != fanOutTurnRetryWait) {
				t.Fatal("safe read retry did not retain read-specific disposition")
			}
		})
	}
}
