package apiv1

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"

	operatorread "github.com/division-sh/swarm/internal/operatorread"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store"
	"github.com/division-sh/swarm/internal/store/storetest"
	eventtestsql "github.com/division-sh/swarm/internal/store/testsql"
	runtimebustest "github.com/division-sh/swarm/tests/support/runtime/bus/bustest"
	"github.com/division-sh/swarm/tests/support/store/testutil/agentfixture"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/flowactivationfixture"
	"github.com/google/uuid"
)

const operatorReplayRunID = "00000000-0000-4000-8000-000000002279"

func TestReplayEarlierLifeRefusalUsesExactDelivery(t *testing.T) {
	route := func(path string) events.DeliveryRoute {
		return events.DeliveryRoute{Target: events.MustEntitylessReceiverTarget(events.RouteIdentity{FlowID: "account", FlowInstance: path})}
	}
	deliveries := []eventReplayDelivery{
		{DeliveryID: "other", SubscriberID: "clerk", Status: "delivered", route: route("account/b")},
		{DeliveryID: "old", SubscriberID: "clerk", Status: "failed", route: route("account/a")},
	}
	stale := pipeline.InstanceRestarted(flowidentity.RunScopedFlowInstance{Route: flowidentity.RouteForInstancePath("account/a")}, 1, 2)
	var refusal *ApplicationError
	if !errors.As(replayEarlierLifeError("event", deliveries, fmt.Errorf("publish: %w", stale)), &refusal) ||
		refusal.Code != EventReplayNotEligibleCode || refusal.Retryable {
		t.Fatalf("unexpected refusal: %+v", refusal)
	}
	want := map[string]any{"event_id": "event", "delivery_id": "old", "subscriber_id": "clerk", "status": "failed",
		"reason": "This message belongs to an earlier round of account/a, which has ended and started anew since. It can't be replayed. If it should be handled now and its event is one of the flow's inputs, publish its content as a new message."}
	if !reflect.DeepEqual(refusal.Details, want) {
		t.Fatalf("refusal details: %+v", refusal.Details)
	}
	if replayEarlierLifeError("event", deliveries[:1], stale) != nil ||
		replayEarlierLifeError("event", deliveries, errors.Join(stale, errors.New("independent error"))) != nil {
		t.Fatal("foreign or mixed failure was reported as an earlier life")
	}
}

func TestOperatorEventReplayPublishesDistinctReplayEventAuditAndIdempotency(t *testing.T) {
	ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
	pg := storetest.StartPostgresRuntimeStore(t)
	bus := eventReplayTestBus(t, pg)
	ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-b")
	chA := subscribeOperatorReplayAgent(t, bus, "agent-a")
	defer runtimebustest.Unsubscribe(bus, "agent-a")
	chB := subscribeOperatorReplayAgent(t, bus, "agent-b")
	defer runtimebustest.Unsubscribe(bus, "agent-b")
	original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a", "agent-b"}, runtimedelivery.StatusDelivered)
	handler := eventReplayTestHandler(t, pg, bus)

	body := eventReplayBody(original.EventID, nil, "idem-replay")
	resp := rpcCall(t, handler, body)
	if resp.Error != nil {
		t.Fatalf("event.replay error = %#v", resp.Error)
	}
	result := asMap(t, resp.Result)
	replayEventID := stringValue(t, result["replay_event_id"], "replay_event_id")
	auditEventID := stringValue(t, result["audit_event_id"], "audit_event_id")
	if replayEventID == original.EventID || auditEventID == original.EventID || auditEventID == replayEventID {
		t.Fatalf("event IDs not distinct: original=%s replay=%s audit=%s", original.EventID, replayEventID, auditEventID)
	}
	assertStringSet(t, stringSliceValue(t, result["subscribers_replayed"], "subscribers_replayed"), []string{"agent-a", "agent-b"})
	if got := len(asSlice(t, result["original_deliveries"])); got != 2 {
		t.Fatalf("original deliveries = %d, want 2", got)
	}
	newDeliveries := asSlice(t, result["new_deliveries"])
	if got := len(newDeliveries); got != 2 {
		t.Fatalf("new deliveries = %d, want 2", got)
	}
	for _, item := range newDeliveries {
		delivery := asMap(t, item)
		if strings.TrimSpace(fmt.Sprint(delivery["source_delivery_id"])) == "" {
			t.Fatalf("new delivery missing source_delivery_id: %#v", delivery)
		}
	}
	assertReplayEventDelivered(t, chA, replayEventID, original.EventID)
	assertReplayEventDelivered(t, chB, replayEventID, original.EventID)
	assertReplayPersistence(t, pg, original.EventID, replayEventID, auditEventID, 2)
	if count := countAPIIdempotencyRows(t, pg); count != 1 {
		t.Fatalf("api_idempotency rows = %d, want 1", count)
	}

	replayed := rpcCall(t, handler, body)
	if replayed.Error != nil {
		t.Fatalf("event.replay idempotent retry error = %#v", replayed.Error)
	}
	replayedResult := asMap(t, replayed.Result)
	if replayedResult["replay_event_id"] != replayEventID || replayedResult["audit_event_id"] != auditEventID {
		t.Fatalf("idempotent result = %#v, want original replay/audit IDs", replayedResult)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after idempotent retry = %d, want original+replay", count)
	}

	conflict := rpcCall(t, handler, eventReplayBody(original.EventID, []string{"agent-a"}, "idem-replay"))
	if conflict.Error == nil {
		t.Fatal("event.replay idempotency conflict error = nil")
	}
	if data := asMap(t, conflict.Error.Data); data["code"] != IdempotencyConflictCode {
		t.Fatalf("event.replay conflict data = %#v, want %s", data, IdempotencyConflictCode)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after conflict = %d, want no duplicate replay", count)
	}
}

func TestOperatorReplayMockOnlyRejectsLiveOriginalBeforeMutation(t *testing.T) {
	for _, replay := range []struct {
		name string
		body func(eventID string) string
	}{
		{name: "event.replay", body: func(eventID string) string {
			return eventReplayBody(eventID, nil, "mock-only-event-replay")
		}},
		{name: "agent.replay", body: func(eventID string) string {
			return agentReplayBody(eventID, "agent-a", "mock-only-agent-replay")
		}},
	} {
		t.Run(replay.name, func(t *testing.T) {
			ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
			pg := storetest.StartPostgresRuntimeStore(t)
			bus := eventReplayTestBus(t, pg)
			ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
			seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
			original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
			if original.ExecutionMode != "live" {
				t.Fatalf("original execution mode = %q, want live", original.ExecutionMode)
			}
			beforeEvents := countOperatorReplayEvents(t, ctx, pg)
			beforeDeliveries := countEventDeliveriesForEvent(t, context.Background(), pg, original.EventID)

			response := rpcCall(t, eventReplayTestHandlerWithPosture(t, pg, bus, executionposture.MockOnly), replay.body(original.EventID))
			if response.Error == nil {
				t.Fatalf("%s response = %#v, want mock-only live replay rejection", replay.name, response)
			}
			if got := countOperatorReplayEvents(t, ctx, pg); got != beforeEvents {
				t.Fatalf("events after rejected %s = %d, want %d", replay.name, got, beforeEvents)
			}
			if got := countEventDeliveriesForEvent(t, context.Background(), pg, original.EventID); got != beforeDeliveries {
				t.Fatalf("original deliveries after rejected %s = %d, want %d", replay.name, got, beforeDeliveries)
			}
			if got := countAPIIdempotencyRows(t, pg); got != 0 {
				t.Fatalf("idempotency rows after rejected %s = %d, want 0", replay.name, got)
			}
		})
	}
}

func TestEventReplayTargetsPreserveAndValidateEveryExactSubscriberRoute(t *testing.T) {
	delivered := operatorread.OperatorEventDelivery{
		DeliveryID: "delivery-delivered", SubscriberType: eventReplaySubscriberTypeAgent,
		SubscriberID: "agent-a", Status: string(runtimedelivery.StatusDelivered), Terminal: true,
	}
	pending := operatorread.OperatorEventDelivery{
		DeliveryID: "delivery-pending", SubscriberType: eventReplaySubscriberTypeAgent,
		SubscriberID: "agent-a", Status: string(runtimedelivery.StatusPending), Terminal: false,
	}
	for _, deliveries := range [][]operatorread.OperatorEventDelivery{
		{delivered, pending},
		{pending, delivered},
	} {
		_, subscribers, err := eventReplayTargets(operatorread.OperatorEventFull{
			EventID: "event-routes", Deliveries: deliveries,
		}, []string{"agent-a"}, "")
		var applicationErr *ApplicationError
		if !errors.As(err, &applicationErr) || applicationErr.Code != EventReplayNotEligibleCode {
			t.Fatalf("eventReplayTargets error = %v, want %s", err, EventReplayNotEligibleCode)
		}
		if len(subscribers) != 0 {
			t.Fatalf("selected subscribers on failed validation = %#v, want none", subscribers)
		}
		details, ok := applicationErr.Details.(map[string]any)
		if !ok || details["delivery_id"] != pending.DeliveryID {
			t.Fatalf("not-eligible details = %#v, want exact pending delivery %s", applicationErr.Details, pending.DeliveryID)
		}
	}

	failed := pending
	failed.DeliveryID = "delivery-failed"
	failed.Status = string(runtimedelivery.StatusFailed)
	failed.Terminal = false
	targets, subscribers, err := eventReplayTargets(operatorread.OperatorEventFull{
		EventID: "event-routes", Deliveries: []operatorread.OperatorEventDelivery{delivered, failed},
	}, []string{"agent-a"}, "")
	if err != nil {
		t.Fatalf("eventReplayTargets terminal siblings: %v", err)
	}
	if !reflect.DeepEqual(subscribers, []string{"agent-a"}) {
		t.Fatalf("selected subscribers = %#v, want [agent-a]", subscribers)
	}
	if len(targets) != 2 || targets[0].DeliveryID != delivered.DeliveryID || targets[1].DeliveryID != failed.DeliveryID {
		t.Fatalf("terminal route targets = %#v, want both exact delivery rows", targets)
	}

	originalEvent := eventtest.ExistingRunRootIngress(uuid.NewString(), "scan.requested", "source", "", []byte(`{}`), 0, operatorReplayRunID, events.EventEnvelope{}, time.Now().UTC())
	originalEvent, err = eventtest.AdmitPayload(originalEvent, "", "scan.requested")
	if err != nil {
		t.Fatal(err)
	}
	target, err := events.NewExistingEntityTarget(events.RouteIdentity{FlowID: ".", FlowInstance: operatorReplayRunID, EntityID: operatorReplayRunID})
	if err != nil {
		t.Fatal(err)
	}
	route := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient("agent-a"), AgentIdentity: runtimebustest.IdentityForRun(t, operatorReplayRunID, "agent-a", ""),
		Target: target, Context: events.DeliveryContext{Reply: &events.ReplyContextRef{ID: "original-reply"}}}
	deliveryID, err := runtimedelivery.DeliveryID(originalEvent.ID(), route)
	if err != nil {
		t.Fatal(err)
	}
	original, err := operatorread.NewOperatorEventFull(originalEvent)
	if err != nil {
		t.Fatal(err)
	}
	original.Deliveries = []operatorread.OperatorEventDelivery{{DeliveryID: deliveryID, SubscriberID: "agent-a", Route: route, Status: "delivered"}}
	selection, err := operatorread.SelectReplayDeliveries(original, []string{deliveryID})
	if err != nil {
		t.Fatal(err)
	}
	if err := selection.ValidateRecorded(originalEvent, []events.DeliveryRoute{route}); err != nil {
		t.Fatal(err)
	}
	replay, err := replayEventFromOriginal(original, uuid.NewString(), time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if err := selection.ValidateEvent(replay); err == nil {
		t.Fatal("replay selection accepted the unprojected original envelope")
	}
	replay, err = events.ResolveEnvelope(replay, events.EnvelopeForTargetSet(replay.Envelope(), []events.RouteIdentity{target.Route()}))
	if err != nil {
		t.Fatal(err)
	}
	if err := selection.ValidateEvent(replay); err != nil {
		t.Fatal(err)
	}
	foreignEnvelope := events.EnvelopeForTargetRoute(replay.Envelope(), events.RouteIdentity{FlowID: "foreign", FlowInstance: uuid.NewString(), EntityID: uuid.NewString()})
	foreignReplay, err := events.ResolveEnvelope(replay, foreignEnvelope)
	if err != nil {
		t.Fatal(err)
	}
	if err := selection.ValidateEvent(foreignReplay); err == nil {
		t.Fatal("replay selection accepted a substituted event envelope")
	}
	for _, ids := range [][]string{nil, {deliveryID, deliveryID}, {"foreign-delivery"}} {
		if _, err := operatorread.SelectReplayDeliveries(original, ids); err == nil {
			t.Fatalf("invalid original delivery selection accepted: %v", ids)
		}
	}
	for _, status := range []string{"pending", "processing", "unknown"} {
		pendingView := original
		pendingView.Deliveries = append([]operatorread.OperatorEventDelivery(nil), original.Deliveries...)
		pendingView.Deliveries[0].Status = status
		if _, err := operatorread.SelectReplayDeliveries(pendingView, []string{deliveryID}); err == nil {
			t.Fatalf("non-replayable original delivery accepted: %s", status)
		}
	}
	tampered := selection.Routes()
	tampered[0].Context.Reply.ID = "caller-substituted"
	if selection.Routes()[0].Context.ReplyContextID() != "original-reply" {
		t.Fatal("caller mutated the frozen replay selection")
	}
	if err := selection.ValidateRecorded(originalEvent, tampered); err == nil {
		t.Fatal("replay selection accepted substituted native route context")
	}
	wrongID := original
	wrongID.Deliveries = append([]operatorread.OperatorEventDelivery(nil), original.Deliveries...)
	wrongID.Deliveries[0].DeliveryID = "substituted-delivery"
	forged, err := operatorread.SelectReplayDeliveries(wrongID, []string{"substituted-delivery"})
	if err != nil {
		t.Fatal(err)
	}
	if err := forged.ValidateRecorded(originalEvent, []events.DeliveryRoute{route}); err == nil {
		t.Fatal("replay publication lost its exact native delivery identity")
	}
	if err := (operatorread.ReplaySelection{}).ValidateRecorded(originalEvent, []events.DeliveryRoute{route}); err == nil {
		t.Fatal("zero replay evidence accepted native rows")
	}
}

type completeOperatorReplayProofStore interface {
	apiTestBundleDataCatalogRegistrar
	runtimebus.EventStore
	runtimedelivery.Store
	RunReadStore
	ObservabilityReadStore
	APIIdempotencyStore
	AgentIdentityResolver
	activeAPIV1RuntimeBusAgentStore
}

func TestOperatorEventReplayDispatchesCompleteCanonicalSnapshotParity(t *testing.T) {
	type fixture struct {
		store  completeOperatorReplayProofStore
		db     *sql.DB
		sqlite bool
	}
	routeShapes := []struct {
		name     string
		fanOut   bool
		envelope func(string, string) events.EventEnvelope
	}{
		{
			name: "singular_target",
			envelope: func(entityID, _ string) events.EventEnvelope {
				return events.EventEnvelope{
					EntityID: entityID, FlowInstance: "target-flow/instance", Scope: events.EventScopeEntity,
					Source: events.RouteIdentity{FlowID: "source-flow", FlowInstance: "source-flow/instance", EntityID: uuid.NewString()},
					Target: events.RouteIdentity{FlowID: "target-flow/instance", FlowInstance: "target-flow/instance", EntityID: entityID},
				}
			},
		},
		{
			name:   "fan_out_target_set",
			fanOut: true,
			envelope: func(entityID, auditEntityID string) events.EventEnvelope {
				return events.EventEnvelope{
					Scope:  events.EventScopeGlobal,
					Source: events.RouteIdentity{FlowID: "source-flow", FlowInstance: "source-flow/instance", EntityID: uuid.NewString()},
					TargetSet: []events.RouteIdentity{
						{FlowID: "target-flow/instance", FlowInstance: "target-flow/instance", EntityID: entityID},
						{FlowID: "audit-flow/instance", FlowInstance: "audit-flow/instance", EntityID: auditEntityID},
					},
				}
			},
		},
	}
	for _, tc := range []struct {
		name string
		open func(*testing.T, context.Context) fixture
	}{
		{
			name: "sqlite",
			open: func(t *testing.T, ctx context.Context) fixture {
				sqliteStore := storetest.StartSQLiteRuntimeStoreWithContext(t, ctx)
				return fixture{store: sqliteStore, db: storetest.DatabaseForTest(sqliteStore), sqlite: true}
			},
		},
		{
			name: "postgres",
			open: func(t *testing.T, _ context.Context) fixture {
				_, db, cleanup := testutil.StartPostgres(t)
				t.Cleanup(cleanup)
				return fixture{store: storetest.AdmitPostgresRuntimeStore(t, db), db: db}
			},
		},
	} {
		for _, routeShape := range routeShapes {
			t.Run(tc.name+"/"+routeShape.name, func(t *testing.T) {
				ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
				f := tc.open(t, ctx)
				source := completeOperatorReplaySource(t)
				ctx = admittedAPICompiledSourceContext(t, context.Background(), f.store, source)
				ctx = originalAPIFixtureContext(t, ctx, f.store)
				runID := uuid.NewString()
				parentID := uuid.NewString()
				originalID := uuid.NewString()
				entityID := flowidentity.EntityID("target-flow/instance")
				auditEntityID := flowidentity.EntityID("audit-flow/instance")
				deliveryTarget := events.RouteIdentity{FlowID: "target-flow/instance", FlowInstance: "target-flow/instance", EntityID: entityID}
				auditTarget := events.RouteIdentity{FlowID: "audit-flow/instance", FlowInstance: "audit-flow/instance", EntityID: auditEntityID}
				createdAt := time.Unix(1700001300, 123456000).UTC()
				seedCompleteReplayRun(t, ctx, f.store.(storetest.RunFixtureStore), runID, createdAt.Add(-time.Minute))
				opts := runtimebus.EventBusOptions{ContractBundle: source, SourceArtifactFact: mustAPITestSourceArtifactFact(runStartTestBundleHashForSource(source))}
				constructor, err := newAPITestFlowConstructor(t, f.store, nil, opts)
				if err != nil {
					t.Fatal(err)
				}
				root, err := flowidentity.StandingForGeneration(source, semanticview.RootExecutionFlowID(source), runID)
				if err != nil {
					t.Fatal(err)
				}
				plan, err := constructor.PrepareFlowInstanceActivation(effects.WithExecutionMode(correlation.WithRunID(ctx, runID), executionmode.Mock), pipeline.FlowInstanceActivationRequest{
					ContractBundle: source, Instance: root, OccurredAt: createdAt.Add(-time.Minute),
				})
				if err != nil {
					t.Fatal(err)
				}
				var agentIdentity, auditIdentity agentidentity.Identity
				for _, construction := range plan.ConstructionPlans() {
					for _, actor := range construction.Readiness.Agents {
						switch construction.Identity.TemplateID {
						case deliveryTarget.FlowID:
							agentIdentity = actor.Identity
						case auditTarget.FlowID:
							auditIdentity = actor.Identity
						}
					}
				}
				if agentIdentity.Validate() != nil || auditIdentity.Validate() != nil {
					t.Fatal("authored replay receivers are missing from the constructed roster")
				}
				agentID := agentIdentity.AgentID()
				envelope := routeShape.envelope(entityID, auditEntityID)
				if err := storetest.UpsertStaticAgentFixtureForSource(t, ctx, f.store, runtimemanager.PersistedAgent{
					Config: withAPITestIntent(t, runtimeactors.AgentConfig{
						Identity: agentIdentity, ID: agentID, Role: "observer",
						FlowID: deliveryTarget.FlowID, FlowPath: agentIdentity.FlowInstance(), EntityID: entityID,
						Type: "stub", Model: "regular", ExecutionMode: "live", ResolvedLLMBackend: "anthropic", Config: []byte(`{}`), Subscriptions: []string{"scan.requested"},
					}),
					Status: "active", HiredBy: "test", StartedAt: createdAt,
				}, mustAPITestSourceArtifactFact(runStartTestBundleHashForSource(source))); err != nil {
					t.Fatalf("UpsertAgent(%s): %v", agentID, err)
				}
				if routeShape.fanOut {
					if err := storetest.UpsertStaticAgentFixtureForSource(t, ctx, f.store, runtimemanager.PersistedAgent{
						Config: withAPITestIntent(t, runtimeactors.AgentConfig{
							Identity: auditIdentity, ID: auditIdentity.AgentID(), Role: "auditor",
							FlowID: auditTarget.FlowID, FlowPath: auditIdentity.FlowInstance(), EntityID: auditEntityID,
							Type: "stub", Model: "regular", ExecutionMode: "live", ResolvedLLMBackend: "anthropic", Config: []byte(`{}`), Subscriptions: []string{"scan.requested"},
						}),
						Status: "active", HiredBy: "test", StartedAt: createdAt,
					}, mustAPITestSourceArtifactFact(runStartTestBundleHashForSource(source))); err != nil {
						t.Fatalf("UpsertAgent(%s): %v", auditIdentity.AgentID(), err)
					}
				}
				authority := admitOperatorReplayReceiverGeneration(t, ctx, f.store, runID)
				opts.DeliveryAuthority = authority
				bus, err := newScopedAPITestEventBus(t, f.store, opts)
				if err != nil {
					t.Fatal(err)
				}
				committed, err := bus.CommitFlowInstanceActivation(ctx, plan)
				if err != nil || !committed.Acknowledged || !committed.Created {
					t.Fatalf("construct replay receivers: acknowledged=%t created=%t err=%v", committed.Acknowledged, committed.Created, err)
				}
				ch := subscribeOperatorReplayIdentity(t, bus, agentIdentity)
				defer runtimebustest.Unsubscribe(bus, agentID)
				var auditCh <-chan *runtimebus.LocalDelivery
				if routeShape.fanOut {
					auditCh = subscribeOperatorReplayIdentity(t, bus, auditIdentity)
					defer runtimebustest.Unsubscribe(bus, auditIdentity.AgentID())
				}
				parent := eventtest.InExecutionMode(eventtest.PersistedRuntimeControlForProducer(
					parentID, events.EventType("filler.event"), eventtest.Producer(events.EventProducerPlatform, "replay-proof"), "parent-task",
					json.RawMessage(`{"parent":true}`), 0, runID, "", events.EventEnvelope{}, createdAt.Add(-time.Minute),
				), "mock")
				original := eventtest.InExecutionMode(eventtest.PersistedChildForProducer(
					originalID, events.EventType("source-flow/instance/scan.requested"), eventtest.Producer(events.EventProducerAgent, "origin-agent"), "event-owned-task",
					json.RawMessage("{\n  \"topic\": \"medicine\", \"score\": 1.0, \"task_id\": \"payload-owned-task\"\n}"), 4, runID, parentID, envelope, createdAt,
				), "mock")
				originalRoute := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient(agentID), AgentIdentity: agentIdentity, Target: events.MustExistingEntityTarget(deliveryTarget)}
				originalRoutes := []events.DeliveryRoute{originalRoute}
				if routeShape.fanOut {
					originalRoutes = append(originalRoutes, events.DeliveryRoute{
						Recipient: events.MustAgentDeliveryRecipient(auditIdentity.AgentID()), AgentIdentity: auditIdentity,
						Target: events.MustExistingEntityTarget(auditTarget),
					})
				}
				original, _, err = runtimebus.ResolvePreparedPublishEventTargetProjection(original, originalRoutes)
				if err != nil {
					t.Fatal(err)
				}
				storetest.CommitSemanticEvent(t, ctx, f.store, parent)
				storetest.CommitNativeDeliveryPublication(t, ctx, f.store, f.store.(apiTestDurableWorkflowRoles).PipelineObligations(), storetest.AdmitNativeDeliveryEvent(t, original), originalRoutes, authority, nil)
				frameStore, ok := f.store.(storetest.ManagedAgentTurnFixtureStore)
				if !ok {
					t.Fatalf("%T does not support managed-turn replay proof", f.store)
				}
				sourceTurnID := uuid.NewString()
				sourceFrame := storetest.PersistManagedAgentTurnFixture(t, ctx, storetest.ManagedAgentTurnFixture{
					Store: frameStore, Selected: f.store, Identity: agentIdentity, RunID: runID,
					SessionID: uuid.NewString(), TurnID: sourceTurnID, Memory: agentmemory.Plan{Enabled: false},
					Event: original, DeliveryRoute: &originalRoute, DeliveryCommitted: true, ParseOK: true, CreatedAt: createdAt.Add(time.Minute), ExecutionMode: executionmode.Mock, Adapter: "mock_python",
				})
				for _, route := range originalRoutes {
					if route.Recipient.ID() == agentID {
						continue
					}
					markOperatorReplayDeliveryTerminal(t, ctx, f.store, f.db, f.sqlite, original, route)
				}
				persistedOriginal, err := f.store.LoadOperatorEvent(ctx, originalID)
				if err != nil {
					t.Fatalf("LoadOperatorEvent original: %v", err)
				}
				persistedOriginalSnapshot, err := persistedOriginal.EventSnapshot()
				if err != nil {
					t.Fatalf("EventSnapshot original: %v", err)
				}
				assertOperatorReplaySnapshot(t, persistedOriginalSnapshot, original)

				replayAt := createdAt.Add(2 * time.Minute)
				handler := completeOperatorReplayTestHandler(t, f.store, bus, replayAt)
				if _, err := updateCompleteReplayChainDepth(ctx, f.db, f.sqlite, originalID, -1); err == nil {
					t.Fatal("event schema admitted negative chain_depth")
				}
				storetest.CorruptTargetRouteScalar(t, ctx, f.store, eventtestsql.EventCorruptionClaim{
					Invariant: "store.event_record.canonical_readback",
					Reason:    "prove operator replay rejects a durable target route that is valid JSON but not a route object",
				}, originalID)
				if _, err := f.store.LoadOperatorEvent(ctx, originalID); err == nil || !strings.Contains(err.Error(), "target_route") {
					t.Fatalf("canonical corrupt read error = %v, want target_route failure", err)
				}
				failed := rpcCall(t, handler, eventReplayBody(originalID, nil, "complete-corrupt-"+tc.name+"-"+routeShape.name))
				if failed.Error == nil {
					t.Fatal("corrupt event.replay error = nil")
				}
				assertNoReplayEvent(t, ch)
				if got := countOperatorReplayEvents(t, ctx, f.store); got != 2 {
					t.Fatalf("event rows after corrupt replay = %d, want parent+original", got)
				}

				targetRoute, err := json.Marshal(original.Envelope().Target)
				if err != nil {
					t.Fatalf("encode original target route: %v", err)
				}
				if err := updateCompleteReplayTargetRoute(ctx, f.db, f.sqlite, originalID, targetRoute); err != nil {
					t.Fatalf("restore original target route: %v", err)
				}
				response := rpcCall(t, handler, eventReplayBody(originalID, nil, "complete-success-"+tc.name+"-"+routeShape.name))
				if response.Error != nil {
					t.Fatalf("event.replay error = %#v", response.Error)
				}
				replayID := stringValue(t, asMap(t, response.Result)["replay_event_id"], "replay_event_id")
				persistedEnvelope := original.Envelope()
				if routeShape.fanOut {
					persistedEnvelope = events.EnvelopeForTargetSet(persistedEnvelope, []events.RouteIdentity{auditTarget, deliveryTarget})
				}
				persistedWant := eventtest.Replay(
					replayID, original.Type(), original.SourceAgent(), original.TaskID(), original.Payload(), original.ChainDepth()+1,
					events.EventLineage{RunID: runID, ParentEventID: originalID, TaskID: original.TaskID(), ExecutionMode: original.ExecutionMode()},
					persistedEnvelope, replayAt,
				)
				got := requireAPIV1RuntimeBusEvent(t, ch, "complete operator replay")
				deliveryWant := eventtest.Replay(
					replayID, original.Type(), original.SourceAgent(), original.TaskID(), original.Payload(), original.ChainDepth()+1,
					events.EventLineage{RunID: runID, ParentEventID: originalID, TaskID: original.TaskID(), ExecutionMode: original.ExecutionMode()},
					events.EnvelopeForTargetRoute(original.Envelope(), deliveryTarget), replayAt,
				)
				assertOperatorReplaySnapshot(t, got, deliveryWant)
				if routeShape.fanOut {
					auditGot := requireAPIV1RuntimeBusEvent(t, auditCh, "complete operator replay audit branch")
					auditWant := eventtest.Replay(
						replayID, original.Type(), original.SourceAgent(), original.TaskID(), original.Payload(), original.ChainDepth()+1,
						events.EventLineage{RunID: runID, ParentEventID: originalID, TaskID: original.TaskID(), ExecutionMode: original.ExecutionMode()},
						events.EnvelopeForTargetRoute(original.Envelope(), auditTarget), replayAt,
					)
					assertOperatorReplaySnapshot(t, auditGot, auditWant)
				}
				persisted, err := f.store.LoadOperatorEvent(ctx, replayID)
				if err != nil {
					t.Fatalf("LoadOperatorEvent replay: %v", err)
				}
				persistedSnapshot, err := persisted.EventSnapshot()
				if err != nil {
					t.Fatalf("EventSnapshot replay: %v", err)
				}
				assertOperatorReplaySnapshot(t, persistedSnapshot, persistedWant)
				var replayRoute events.DeliveryRoute
				for _, delivery := range persisted.Deliveries {
					if delivery.SubscriberID == agentID {
						replayRoute = delivery.Route.Normalized()
						break
					}
				}
				if replayRoute.Recipient.ID() != agentID {
					t.Fatalf("replay event is missing exact managed-agent route: %#v", persisted.Deliveries)
				}
				replayTurnID := uuid.NewString()
				replayFrame := storetest.PersistManagedAgentTurnFixture(t, ctx, storetest.ManagedAgentTurnFixture{
					Store: frameStore, Selected: f.store, Identity: agentIdentity, RunID: runID,
					SessionID: uuid.NewString(), TurnID: replayTurnID, Memory: agentmemory.Plan{Enabled: false},
					Event: persistedSnapshot, DeliveryRoute: &replayRoute, DeliveryCommitted: true, ParseOK: true, CreatedAt: replayAt.Add(time.Minute), ExecutionMode: executionmode.Mock, Adapter: "mock_python",
				})
				if sourceFrame.Frame.FrameID != "agent-frame:v1:"+sourceTurnID || replayFrame.Frame.FrameID != "agent-frame:v1:"+replayTurnID {
					t.Fatalf("replay frame occurrence IDs source=%q replay=%q", sourceFrame.Frame.FrameID, replayFrame.Frame.FrameID)
				}
				if sourceFrame.Frame.FrameID == replayFrame.Frame.FrameID || sourceFrame.Frame.ContentHash == replayFrame.Frame.ContentHash {
					t.Fatalf("public replay reused source frame identity: source=%#v replay=%#v", sourceFrame.Frame, replayFrame.Frame)
				}
			})
		}
	}
}

func TestOperatorReplayPreservesFailedEligibilityAndEveryExactRouteSiblingParity(t *testing.T) {
	type fixture struct {
		store completeOperatorReplayProofStore
		db    *sql.DB
	}
	for _, tc := range []struct {
		name string
		open func(*testing.T, context.Context) fixture
	}{
		{
			name: "sqlite",
			open: func(t *testing.T, ctx context.Context) fixture {
				s := storetest.StartSQLiteRuntimeStoreWithContext(t, ctx)
				return fixture{store: s, db: storetest.DatabaseForTest(s)}
			},
		},
		{
			name: "postgres",
			open: func(t *testing.T, _ context.Context) fixture {
				_, db, cleanup := testutil.StartPostgres(t)
				t.Cleanup(cleanup)
				return fixture{store: storetest.AdmitPostgresRuntimeStore(t, db), db: db}
			},
		},
	} {
		for _, mode := range []string{"event", "agent", "event_retry_wins", "agent_retry_wins"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
				f := tc.open(t, ctx)
				source := completeOperatorReplaySource(t)
				ctx = admittedAPICompiledSourceContext(t, context.Background(), f.store, source)
				ctx = originalAPIFixtureContext(t, ctx, f.store)
				runID := uuid.NewString()
				const agentID = "route-sibling-replay-agent"
				identity := runtimebustest.IdentityForRun(t, runID, agentID, "target-flow/instance")

				parentID := uuid.NewString()
				originalID := uuid.NewString()
				createdAt := time.Unix(1700001400, 0).UTC()
				seedCompleteReplayRun(t, ctx, f.store.(storetest.RunFixtureStore), runID, createdAt.Add(-time.Minute))
				if err := storetest.UpsertStaticAgentFixtureForSource(t, ctx, f.store, runtimemanager.PersistedAgent{
					Config: withAPITestIntent(t, runtimeactors.AgentConfig{
						Identity: identity, ID: agentID,
						Role: "observer", Type: "stub", Model: "regular", ExecutionMode: "live", ResolvedLLMBackend: "anthropic",
						FlowID: "target-flow", FlowPath: identity.FlowInstance(),
						Config: []byte(`{}`), Subscriptions: []string{"scan.requested"},
					}),
					Status: "active", HiredBy: "test", StartedAt: createdAt,
				}, mustAPITestSourceArtifactFact(runStartTestBundleHashForSource(source))); err != nil {
					t.Fatalf("UpsertAgent(%s): %v", identity, err)
				}
				authority := admitOperatorReplayReceiverGeneration(t, ctx, f.store, runID)
				bus, err := newScopedAPITestEventBus(t, f.store, runtimebus.EventBusOptions{
					ContractBundle: source, DeliveryAuthority: authority, SourceArtifactFact: mustAPITestSourceArtifactFact(runStartTestBundleHashForSource(source)),
				})
				if err != nil {
					t.Fatalf("NewEventBusWithOptions: %v", err)
				}
				ch := subscribeOperatorReplayIdentity(t, bus, identity)
				defer runtimebustest.UnsubscribeIdentity(bus, identity)
				firstProjection, err := events.NewDeliveryPayloadProjection(map[string]string{"route_marker": "first"})
				if err != nil {
					t.Fatal(err)
				}
				secondProjection, err := events.NewDeliveryPayloadProjection(map[string]string{"route_marker": "second"})
				if err != nil {
					t.Fatal(err)
				}
				routes := []events.DeliveryRoute{
					{Recipient: events.MustAgentDeliveryRecipient(agentID), AgentIdentity: identity,
						Target:  events.MustEntitylessReceiverTarget(events.RouteIdentity{FlowID: "target-flow", FlowInstance: identity.FlowInstance()}),
						Context: events.DeliveryContext{Reply: &events.ReplyContextRef{ID: "reply-first"}}, PayloadProjection: firstProjection,
					},
					{Recipient: events.MustAgentDeliveryRecipient(agentID), AgentIdentity: identity,
						Target:  events.MustEntitylessReceiverTarget(events.RouteIdentity{FlowID: "target-flow", FlowInstance: identity.FlowInstance()}),
						Context: events.DeliveryContext{Reply: &events.ReplyContextRef{ID: "reply-second"}}, PayloadProjection: secondProjection,
					},
				}
				parent := eventtest.InExecutionMode(eventtest.PersistedRuntimeControlForProducer(
					parentID, events.EventType("replay.parent"), eventtest.Producer(events.EventProducerPlatform, "replay-proof"), "",
					json.RawMessage(`{"parent":true}`), 0, runID, "", events.EventEnvelope{}, createdAt.Add(-time.Second),
				), "mock")
				original := eventtest.InExecutionMode(eventtest.PersistedChildForProducer(
					originalID, events.EventType("scan.requested"), eventtest.Producer(events.EventProducerAgent, "origin-agent"), "",
					json.RawMessage(`{"topic":"medicine"}`), 0, runID, parentID, events.EventEnvelope{Scope: events.EventScopeGlobal}, createdAt,
				), "mock")
				original, _, err = runtimebus.ResolvePreparedPublishEventTargetProjection(original, routes)
				if err != nil {
					t.Fatal(err)
				}
				storetest.CommitSemanticEvent(t, ctx, f.store, parent)
				storetest.CommitNativeDeliveryPublication(t, ctx, f.store, f.store.(apiTestDurableWorkflowRoles).PipelineObligations(), storetest.AdmitNativeDeliveryEvent(t, original), routes, authority, nil)

				firstClaim, err := storetest.ClaimDelivery(ctx, f.store, original, routes[0])
				if err != nil {
					t.Fatalf("claim delivered route: %v", err)
				}
				if _, err := f.store.SettleSuccess(ctx, firstClaim.Claim, nil, time.Millisecond, runtimedelivery.NotApplicableHandlerRuleSelection()); err != nil {
					t.Fatalf("settle delivered route: %v", err)
				}
				secondClaim, err := storetest.ClaimDelivery(ctx, f.store, original, routes[1])
				if err != nil {
					t.Fatalf("claim failed route: %v", err)
				}
				retryBase := time.Hour
				if strings.HasSuffix(mode, "retry_wins") {
					retryBase = time.Nanosecond
				}
				if snapshot, err := f.store.SettleFailure(ctx, secondClaim.Claim, runtimedelivery.Settlement{
					Disposition: runtimedelivery.FailureRetry, Failure: testFailure("handler_failed"), RetryBase: retryBase, RuleSelection: runtimedelivery.NotApplicableHandlerRuleObservation(),
				}); err != nil || snapshot.Status != runtimedelivery.StatusFailed || snapshot.Terminal() {
					t.Fatalf("settle retryable failed route snapshot=%#v err=%v", snapshot, err)
				}

				doc, _ := loadComplianceOpenRPC(t, complianceOpenRPCPath(repoRoot(t)))
				validator := newOpenRPCResultSchemaValidator(t, doc)
				method := "event.replay"
				body := eventReplayBody(originalID, []string{agentID}, "exact-routes-"+tc.name)
				if strings.HasPrefix(mode, "agent") {
					method = "agent.replay"
					body = agentReplayBodyWithRun(originalID, runID, agentID, "exact-agent-routes-"+tc.name)
				}
				if strings.HasSuffix(mode, "retry_wins") {
					before := countOperatorReplayEvents(t, ctx, f.store)
					publisher := replayRetryWinner{eventReplayPublisher: bus, before: func() {
						retry, err := storetest.ClaimDelivery(ctx, f.store, original, routes[1])
						if err != nil {
							t.Fatal(err)
						}
						if _, err := f.store.SettleSuccess(ctx, retry.Claim, nil, time.Millisecond, runtimedelivery.NotApplicableHandlerRuleSelection()); err != nil {
							t.Fatal(err)
						}
					}}
					handler := completeOperatorReplayTestHandler(t, f.store, publisher, createdAt.Add(time.Minute))
					refused := rpcCall(t, handler, body)
					if refused.Error == nil {
						t.Fatal("retry won but replay succeeded")
					}
					data := asMap(t, refused.Error.Data)
					validator.validateMethodErrorData(t, method, refused.Error.Code, data)
					details := asMap(t, data["details"])
					if data["code"] != EventReplayNotEligibleCode || details["event_id"] != originalID ||
						details["delivery_id"] != secondClaim.Claim.DeliveryID() || details["subscriber_id"] != agentID ||
						details["status"] != "delivered" || details["reason"] == "" || details["replay_event_id"] != nil {
						t.Fatalf("wrong retry-winner refusal: %+v", data)
					}
					if countOperatorReplayEvents(t, ctx, f.store) != before {
						t.Fatal("losing replay or audit survived")
					}
					return
				}
				handler := completeOperatorReplayTestHandler(t, f.store, bus, createdAt.Add(time.Minute))
				observed, err := f.store.LoadOperatorEvent(ctx, originalID)
				if err != nil {
					t.Fatal(err)
				}
				stale, err := operatorread.SelectReplayDeliveries(observed, []string{firstClaim.Claim.DeliveryID(), secondClaim.Claim.DeliveryID()})
				if err != nil {
					t.Fatal(err)
				}
				response := rpcCall(t, handler, body)
				if response.Error != nil {
					t.Fatalf("event.replay error = %#v", response.Error)
				}
				result := asMap(t, response.Result)
				replayID := stringValue(t, result["replay_event_id"], "replay_event_id")
				originalRows := asSlice(t, result["original_deliveries"])
				newRows := asSlice(t, result["new_deliveries"])
				if len(originalRows) != 2 || len(newRows) != 2 {
					t.Fatalf("replay route rows original=%#v new=%#v, want two exact siblings", originalRows, newRows)
				}
				sourceByNew := map[string]string{}
				for _, raw := range newRows {
					row := asMap(t, raw)
					sourceByNew[fmt.Sprint(row["delivery_id"])] = fmt.Sprint(row["source_delivery_id"])
				}
				for _, route := range routes {
					originalDeliveryID, err := runtimedelivery.DeliveryID(originalID, route)
					if err != nil {
						t.Fatal(err)
					}
					newDeliveryID, err := runtimedelivery.DeliveryID(replayID, route)
					if err != nil {
						t.Fatal(err)
					}
					if got := sourceByNew[newDeliveryID]; got != originalDeliveryID {
						t.Fatalf("new delivery %s source = %q, want exact sibling %s", newDeliveryID, got, originalDeliveryID)
					}
				}

				persistedReplay, err := f.store.LoadOperatorEvent(ctx, replayID)
				if err != nil {
					t.Fatalf("LoadOperatorEvent replay: %v", err)
				}
				if len(persistedReplay.Deliveries) != 2 {
					t.Fatalf("persisted replay deliveries = %#v, want two", persistedReplay.Deliveries)
				}
				for _, route := range routes {
					matched := false
					for _, delivery := range persistedReplay.Deliveries {
						if events.SameDeliveryRouteIdentity(route, delivery.Route) {
							matched = true
							break
						}
					}
					if !matched {
						t.Fatalf("persisted replay omitted exact route %#v", route)
					}
				}

				received := map[string]events.Event{}
				for index := range routes {
					delivery := requireAPIV1RuntimeBusEvent(t, ch, "exact route sibling replay")
					var payload map[string]any
					if err := json.Unmarshal(delivery.Payload(), &payload); err != nil {
						t.Fatalf("decode projected payload %d: %v", index, err)
					}
					received[fmt.Sprint(payload["route_marker"])] = delivery
				}
				for index, marker := range []string{"first", "second"} {
					delivery, ok := received[marker]
					if !ok {
						t.Fatalf("received route markers = %#v, missing %s", received, marker)
					}
					if delivery.TargetRoute() != routes[index].Target.Route().Normalized() || delivery.DeliveryContext().ReplyContextID() != routes[index].Context.ReplyContextID() {
						t.Fatalf("received %s route target/context = %#v/%q, want %#v/%q", marker, delivery.TargetRoute(), delivery.DeliveryContext().ReplyContextID(), routes[index].Target, routes[index].Context.ReplyContextID())
					}
				}

				first, err := f.store.Snapshot(ctx, firstClaim.Claim.DeliveryID())
				if err != nil || first.Status != runtimedelivery.StatusDelivered {
					t.Fatalf("delivered sibling changed: %+v %v", first, err)
				}
				old, err := f.store.Snapshot(ctx, secondClaim.Claim.DeliveryID())
				if err != nil || old.Status != runtimedelivery.StatusCanceled || old.ReasonCode != runtimedelivery.ReplayReplaced ||
					!old.Terminal() || old.RetryScheduled || !old.NextEligibleAt.IsZero() || old.Failure != nil || old.ClaimVersion != secondClaim.Claim.Version() {
					t.Fatalf("replaced retry: %+v %v", old, err)
				}
				attempts, err := f.store.Outcomes(ctx, old.DeliveryID)
				if err != nil || len(attempts) != 1 || attempts[0].Outcome != "retry_scheduled" || attempts[0].Failure == nil || attempts[0].Failure.Detail.Code != "handler_failed" {
					t.Fatalf("original attempt: %+v %v", attempts, err)
				}
				before := countOperatorReplayEvents(t, ctx, f.store)
				// A second request can pass the read-side check before the first
				// commits. Its stale selection must roll back the new publication.
				competing, err := replayEventFromOriginal(observed, uuid.NewString(), createdAt.Add(time.Minute))
				if err != nil {
					t.Fatal(err)
				}
				targets := []events.RouteIdentity{routes[0].Target.Route(), routes[1].Target.Route()}
				competing, err = events.ResolveEnvelope(competing, events.EnvelopeForTargetSet(competing.Envelope(), targets))
				if err != nil {
					t.Fatal(err)
				}
				if err := bus.PublishRecordedReplay(ctx, competing, stale); !errors.Is(err, runtimedelivery.ErrReplaySourceChanged) {
					t.Fatalf("stale publication: %v", err)
				}
				if _, err := f.store.LoadOperatorEvent(ctx, competing.ID()); !errors.Is(err, operatorread.ErrEventNotFound) {
					t.Fatalf("stale publication left an event: %v", err)
				}
				again := rpcCall(t, handler, body)
				if again.Error != nil || asMap(t, again.Result)["replay_event_id"] != replayID {
					t.Fatalf("same key: %+v", again)
				}
				for method, body := range map[string]string{
					"event.replay": eventReplayBody(originalID, []string{agentID}, "different-key"),
					"agent.replay": agentReplayBodyWithRun(originalID, runID, agentID, "different-agent-key"),
				} {
					refused := rpcCall(t, handler, body)
					if refused.Error == nil {
						t.Fatal("fresh replay of a replaced retry succeeded")
					}
					data := asMap(t, refused.Error.Data)
					validator.validateMethodErrorData(t, method, refused.Error.Code, data)
					details := asMap(t, data["details"])
					if data["code"] != EventReplayNotEligibleCode || details["replay_event_id"] != replayID || details["delivery_id"] != old.DeliveryID {
						t.Fatalf("wrong replacement evidence: %v", data)
					}
				}
				if got := countOperatorReplayEvents(t, ctx, f.store); got != before {
					t.Fatalf("repeated original replay added events: before=%d after=%d", before, got)
				}
			})
		}
	}
}

type replayRetryWinner struct {
	eventReplayPublisher
	before func()
}

func (p replayRetryWinner) PublishRecordedReplay(ctx context.Context, event events.Event, selection operatorread.ReplaySelection) error {
	p.before()
	return p.eventReplayPublisher.PublishRecordedReplay(ctx, event, selection)
}

func TestOpaqueMissingEventIDReturnsNotFoundAcrossOperatorConsumersParity(t *testing.T) {
	type fixture struct {
		store completeOperatorReplayProofStore
		db    *sql.DB
	}
	for _, tc := range []struct {
		name string
		open func(*testing.T, context.Context) fixture
	}{
		{
			name: "sqlite",
			open: func(t *testing.T, ctx context.Context) fixture {
				sqliteStore := storetest.StartSQLiteRuntimeStoreWithContext(t, ctx)
				return fixture{store: sqliteStore, db: storetest.DatabaseForTest(sqliteStore)}
			},
		},
		{
			name: "postgres",
			open: func(t *testing.T, _ context.Context) fixture {
				_, db, cleanup := testutil.StartPostgres(t)
				t.Cleanup(cleanup)
				return fixture{store: storetest.AdmitPostgresRuntimeStore(t, db), db: db}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
			f := tc.open(t, ctx)
			source := completeOperatorReplaySource(t)
			ctx = admittedAPICompiledSourceContext(t, context.Background(), f.store, source)
			ctx = originalAPIFixtureContext(t, ctx, f.store)
			bundle, ok := semanticview.Bundle(source)
			if !ok {
				t.Fatal("missing captured replay source")
			}
			if _, err := f.store.EnsureSourceArtifactWithData(ctx, bundle.SourceArtifact, durabledata.Catalog{BundleHash: bundle.SourceArtifact.BundleHash()}); err != nil {
				t.Fatalf("admit replay fixture source: %v", err)
			}
			seedActiveOperatorReplayAgent(t, ctx, f.store, "agent-a")
			if _, err := f.store.LoadOperatorEvent(ctx, "missing"); !errors.Is(err, operatorread.ErrEventNotFound) {
				t.Fatalf("operator reader error = %v, want ErrEventNotFound", err)
			}
			bus, err := newScopedAPITestEventBus(t, f.store, runtimebus.EventBusOptions{
				ContractBundle: source, SourceArtifactFact: sourceArtifactFactForTestBundle(t, bundle),
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			handler := completeOperatorReplayTestHandler(t, f.store, bus, time.Now().UTC())
			for _, method := range []struct {
				name string
				body string
			}{
				{name: "event.get", body: `{"jsonrpc":"2.0","id":"get","method":"event.get","params":{"event_id":"missing"}}`},
				{name: "event.replay", body: eventReplayBody("missing", nil, "missing-event-replay")},
				{name: "agent.replay", body: agentReplayBody("missing", "agent-a", "missing-agent-replay")},
			} {
				t.Run(method.name, func(t *testing.T) {
					response := rpcCall(t, handler, method.body)
					if response.Error == nil {
						t.Fatal("opaque missing event ID error = nil")
					}
					if data := asMap(t, response.Error.Data); data["code"] != EventNotFoundCode {
						t.Fatalf("opaque missing event ID data = %#v, want %s", data, EventNotFoundCode)
					}
				})
			}
			for _, table := range []string{"events", "event_deliveries", "api_idempotency"} {
				var count int
				if err := f.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
					t.Fatalf("count %s: %v", table, err)
				}
				if count != 0 {
					t.Fatalf("%s rows after opaque missing reads = %d, want 0", table, count)
				}
			}
		})
	}
}

func admitOperatorReplayReceiverGeneration(t *testing.T, ctx context.Context, selected completeOperatorReplayProofStore, runID string) runtimedelivery.ExecutionAuthority {
	t.Helper()
	fixture := selected.(storetest.AgentFixtureStore)
	capability, err := agentfixture.ProcessCapability(t, ctx, fixture)
	if err != nil {
		t.Fatal(err)
	}
	plan, found, err := capability.CurrentSourceSet(ctx)
	if err != nil || !found {
		t.Fatalf("replay receiver source plan: found=%t err=%v", found, err)
	}
	root, present, err := correlation.RootAdmissionFromContext(ctx)
	if err != nil || !present {
		t.Fatalf("replay receiver root admission: present=%t err=%v", present, err)
	}
	coordinate, err := agenttopology.NewSourceCoordinate(root)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := agentfixture.AdmitGeneration(t, ctx, fixture, plan, coordinate)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := grant.ProcessExecutionBinding()
	if err != nil {
		t.Fatal(err)
	}
	for _, receiver := range plan.Agents {
		identity, err := receiver.Identity.Live(runID)
		if err != nil {
			t.Fatal(err)
		}
		state, found, err := fixture.LoadAgentLifecycleState(ctx, identity)
		if err != nil || !found || state.ProcessBinding != binding || state.Phase != runtimemanager.AgentLifecycleRunning {
			t.Fatalf("replay receiver retained generation: state=%+v found=%t err=%v", state, found, err)
		}
	}
	if _, err := grant.MarkProbesSettled(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := grant.AdmitExecution(ctx); err != nil {
		t.Fatal(err)
	}
	authority, err := runtimedelivery.NewNormalExecutionAuthority(mustAPITestSourceArtifactFact(root.BundleHash()), binding.GenerationGrantID, binding.RuntimeGeneration)
	if err != nil {
		t.Fatal(err)
	}
	if err := selected.ActivateDeliveryAuthority(ctx, authority); err != nil {
		t.Fatal(err)
	}
	return authority
}

func completeOperatorReplayTestHandler(t *testing.T, owner completeOperatorReplayProofStore, bus eventReplayPublisher, now time.Time) *Handler {
	t.Helper()
	bus = diagnosingReplayPublisher{eventReplayPublisher: bus, t: t}
	return testHandler(t, Options{
		AuthTokens: []string{testToken},
		Handlers: testOperatorHandlers(t, testOperatorCapabilities{
			Now: func() time.Time { return now }, Ready: func() bool { return true }, Database: fakePinger{},
			Runs: owner, Observability: owner, AgentConversations: owner, Idempotency: owner, Events: bus,
			Source: completeOperatorReplaySource(t),
			Bundle: runtimecontracts.BundleIdentity{WorkflowName: "review", WorkflowVersion: "1.0.0", BundleHash: runStartTestBundleHash},
		}),
	})
}

func completeOperatorReplaySource(t *testing.T) semanticview.Source {
	t.Helper()
	members := map[string][]byte{}
	for _, entry := range runStartTestArtifact("scan.requested").Entries() {
		members[entry.Label()] = entry.Bytes()
	}
	members["source-flow/manifest.yaml"] = []byte("version: 1.0.0\nplatform_version: '*'\n")
	members["source-flow/schema.yaml"] = []byte("stages: []\n")
	members["source-flow/events.yaml"] = []byte("scan.requested:\n")
	for _, receiver := range []struct{ flow, agent string }{{"target-flow", "complete-replay-agent"}, {"audit-flow", "complete-replay-auditor"}} {
		for _, flow := range []string{receiver.flow, receiver.flow + "/instance"} {
			members[flow+"/manifest.yaml"] = []byte("version: 1.0.0\nplatform_version: '*'\n")
			members[flow+"/schema.yaml"] = []byte("stages: []\n")
		}
		members[receiver.flow+"/instance/events.yaml"] = []byte("scan.requested:\n")
		members[receiver.flow+"/instance/agents.yaml"] = []byte(receiver.agent + ":\n  role: observer\n  intent: prompts/observer.md\n  subscriptions: [scan.requested]\n")
		members[receiver.flow+"/instance/prompts/observer.md"] = []byte("Observe the synthetic replay.\n")
	}
	artifact, err := sourceartifact.AdmitMembers(members)
	if err != nil {
		t.Fatal(err)
	}
	return semanticview.Wrap(loadAPIAuthoredBundle(t, artifact))
}

type diagnosingReplayPublisher struct {
	eventReplayPublisher
	t *testing.T
}

func (p diagnosingReplayPublisher) PublishRecordedReplay(ctx context.Context, event events.Event, selection operatorread.ReplaySelection) error {
	err := p.eventReplayPublisher.PublishRecordedReplay(ctx, event, selection)
	if err != nil {
		p.t.Logf("direct replay publication: %v", err)
	}
	return err
}

func (p diagnosingReplayPublisher) CheckRecordedReplay(ctx context.Context, event events.Event, selection operatorread.ReplaySelection) (runtimebus.ExactDirectRouteStatus, error) {
	status, err := p.eventReplayPublisher.CheckRecordedReplay(ctx, event, selection)
	if err != nil {
		p.t.Logf("direct replay admission: %v", err)
	}
	return status, err
}

type operatorReplayDeliverySessionStore interface {
	runtimedelivery.Store
	storetest.AgentFixtureStore
}

func markOperatorReplayDeliveryTerminal(t *testing.T, ctx context.Context, owner operatorReplayDeliverySessionStore, db *sql.DB, sqlite bool, evt events.Event, route events.DeliveryRoute) {
	t.Helper()
	claimed, err := storetest.ClaimDelivery(ctx, owner, evt, route)
	if err != nil {
		t.Fatalf("claim original delivery: %v", err)
	}
	sessionID := seedOperatorReplayDeliverySession(t, ctx, owner, db, sqlite, evt.RunID(), route.AgentIdentity)
	if _, err := owner.BindAgentSession(ctx, claimed.Claim, sessionID); err != nil {
		t.Fatalf("bind original delivery session: %v", err)
	}
	if _, err := owner.SettleSuccess(ctx, claimed.Claim, nil, 0, runtimedelivery.NotApplicableHandlerRuleSelection()); err != nil {
		t.Fatalf("settle original delivery: %v", err)
	}
}

func seedOperatorReplayDeliverySession(t testing.TB, ctx context.Context, selected storetest.AgentFixtureStore, db *sql.DB, sqlite bool, runID string, identity agentidentity.Identity) string {
	t.Helper()
	identity = identity.Normalize()
	fields, err := identity.StorageFields()
	if err != nil {
		t.Fatalf("operator replay identity fields: %v", err)
	}
	sessionID := uuid.NewString()
	if _, found, err := selected.LoadAgentLifecycleState(ctx, identity); err != nil {
		t.Fatalf("load operator replay delivery agent: %v", err)
	} else if !found {
		if err := storetest.UpsertStaticAgentFixture(t, ctx, selected, runtimemanager.PersistedAgent{
			Config: withAPITestIntent(t, runtimeactors.AgentConfig{
				Identity: identity, ID: identity.AgentID(), Role: "operator-replay-test", Type: "stub",
				Model: "regular", ExecutionMode: "live", ResolvedLLMBackend: "anthropic",
				FlowPath: identity.FlowInstance(), Config: []byte(`{}`),
			}),
			Status: "active", StartedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatalf("seed operator replay delivery agent: %v", err)
		}
	}
	identityArgs := []any{
		fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath,
	}
	query := `
		INSERT INTO agent_sessions (
			session_id, run_id, agent_id, agent_name_owner, agent_name_source, agent_route_presence,
			flow_scope_key, flow_instance_id, flow_instance
		) VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8, $9)
	`
	if sqlite {
		query = `
			INSERT INTO agent_sessions (
				session_id, run_id, agent_id, agent_name_owner, agent_name_source, agent_route_presence,
				flow_scope_key, flow_instance_id, flow_instance
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		`
	}
	sessionArgs := append([]any{sessionID, runID}, identityArgs...)
	if _, err := db.ExecContext(ctx, query, sessionArgs...); err != nil {
		t.Fatalf("seed operator replay delivery session: %v", err)
	}
	return sessionID
}

func updateCompleteReplayChainDepth(ctx context.Context, db *sql.DB, sqlite bool, eventID string, depth int) (sql.Result, error) {
	if sqlite {
		return db.ExecContext(ctx, `UPDATE events SET chain_depth = ? WHERE event_id = ?`, depth, eventID)
	}
	return db.ExecContext(ctx, `UPDATE events SET chain_depth = $1 WHERE event_id = $2::uuid`, depth, eventID)
}

func updateCompleteReplayTargetRoute(ctx context.Context, db *sql.DB, sqlite bool, eventID string, route []byte) error {
	query := `UPDATE events SET target_route = $1::jsonb WHERE event_id = $2::uuid`
	if sqlite {
		query = `UPDATE events SET target_route = ? WHERE event_id = ?`
	}
	_, err := db.ExecContext(ctx, query, string(route), eventID)
	return err
}

func countOperatorReplayEvents(t *testing.T, ctx context.Context, selected any) int {
	t.Helper()
	count, err := storetest.CountPhysicalEvents(ctx, selected)
	if err != nil {
		t.Fatalf("count operator replay events: %v", err)
	}
	return count
}

func assertOperatorReplaySnapshot(t *testing.T, got, want events.Event) {
	t.Helper()
	if got.ID() != want.ID() || got.Type() != want.Type() || !got.Producer().Equal(want.Producer()) ||
		got.TaskID() != want.TaskID() || got.ChainDepth() != want.ChainDepth() || got.RunID() != want.RunID() ||
		got.ParentEventID() != want.ParentEventID() || got.ExecutionMode() != want.ExecutionMode() ||
		!got.CreatedAt().Truncate(time.Microsecond).Equal(want.CreatedAt().Truncate(time.Microsecond)) ||
		!bytes.Equal(got.Payload(), want.Payload()) || !reflect.DeepEqual(got.Envelope(), want.Envelope()) {
		t.Fatalf("complete operator replay snapshot changed\n got: id=%s type=%s producer=%s/%s task=%s depth=%d run=%s parent=%s mode=%s at=%s payload=%s envelope=%#v\nwant: id=%s type=%s producer=%s/%s task=%s depth=%d run=%s parent=%s mode=%s at=%s payload=%s envelope=%#v",
			got.ID(), got.Type(), got.ProducerType(), got.SourceAgent(), got.TaskID(), got.ChainDepth(), got.RunID(), got.ParentEventID(), got.ExecutionMode(), got.CreatedAt(), got.Payload(), got.Envelope(),
			want.ID(), want.Type(), want.ProducerType(), want.SourceAgent(), want.TaskID(), want.ChainDepth(), want.RunID(), want.ParentEventID(), want.ExecutionMode(), want.CreatedAt(), want.Payload(), want.Envelope())
	}
}

func TestReplayEventFromOriginalUsesCanonicalEventEntityOnly(t *testing.T) {
	now := time.Unix(1700001200, 0).UTC()
	envelope := events.EnvelopeForSourceRoute(
		events.EventEnvelope{EntityID: "canonical-entity"},
		events.RouteIdentity{FlowID: "source-flow", FlowInstance: "source-flow/one", EntityID: "source-entity"},
	)
	snapshot := eventtest.InExecutionMode(eventtest.PersistedProjectionForProducer(
		"evt-original",
		events.EventType("scan.requested"),
		eventtest.Producer(events.EventProducerAgent, "origin-agent"),
		"event-task",
		json.RawMessage(`{"entity_id":"payload-entity","topic":"medicine"}`),
		4,
		"run-1",
		"parent-before-replay",
		envelope,
		now.Add(-time.Minute),
	), "mock")
	snapshot, err := eventtest.AdmitPayload(snapshot, "source-flow", "scan.requested")
	if err != nil {
		t.Fatalf("admit source payload: %v", err)
	}
	original, err := operatorread.NewOperatorEventFull(snapshot)
	if err != nil {
		t.Fatalf("NewOperatorEventFull: %v", err)
	}

	replay, err := replayEventFromOriginal(original, "evt-replay", now)
	if err != nil {
		t.Fatalf("replayEventFromOriginal: %v", err)
	}
	if replay.TaskID() != "event-task" || replay.ChainDepth() != 5 {
		t.Fatalf("replay task/depth = %q/%d, want event-task/5", replay.TaskID(), replay.ChainDepth())
	}
	if replay.ParentEventID() != "evt-original" || replay.RunID() != "run-1" {
		t.Fatalf("replay lineage = run:%q parent:%q, want run-1/evt-original", replay.RunID(), replay.ParentEventID())
	}
	if got := replay.Envelope(); got.EntityID != envelope.EntityID || got.FlowInstance != envelope.FlowInstance || got.Scope != envelope.Scope || got.Source != envelope.Source || got.Target != envelope.Target || len(got.TargetSet) != len(envelope.TargetSet) {
		t.Fatalf("replay envelope = %#v, want %#v", got, envelope)
	}
	if replay.ExecutionMode() != "mock" {
		t.Fatalf("replay execution mode = %q, want mock", replay.ExecutionMode())
	}
	sourceAdmission, sourceAdmitted := snapshot.PayloadAdmission()
	replayAdmission, replayAdmitted := replay.PayloadAdmission()
	if !sourceAdmitted || !replayAdmitted || !replayAdmission.Binding().Equal(sourceAdmission.Binding()) || !bytes.Equal(replayAdmission.Payload(), sourceAdmission.Payload()) {
		t.Fatalf("replay payload admission = %#v/%v, want exact source admission %#v/%v", replayAdmission.Binding(), replayAdmitted, sourceAdmission.Binding(), sourceAdmitted)
	}
	var replayPayload map[string]any
	if err := json.Unmarshal(replay.Payload(), &replayPayload); err != nil {
		t.Fatalf("unmarshal replay payload: %v", err)
	}
	if replayPayload["entity_id"] != "payload-entity" {
		t.Fatalf("replay payload = %#v, want payload entity_id preserved", replayPayload)
	}

	auditPayload, err := eventReplayAuditPayload(
		Request{ActorTokenID: "actor-1"},
		original,
		"evt-replay",
		"evt-audit",
		[]string{"agent-a"},
		nil,
	)
	if err != nil {
		t.Fatalf("eventReplayAuditPayload: %v", err)
	}
	var audit map[string]any
	if err := json.Unmarshal(auditPayload, &audit); err != nil {
		t.Fatalf("unmarshal audit payload: %v", err)
	}
	if audit["entity_id"] == "payload-entity" {
		t.Fatalf("audit entity_id = %#v, want canonical top-level identity only", audit["entity_id"])
	}
	if audit["entity_id"] != "canonical-entity" {
		t.Fatalf("audit entity_id = %#v, want canonical-entity", audit["entity_id"])
	}
}

func TestReplayEventFromOriginalRejectsMissingPayloadAdmission(t *testing.T) {
	snapshot := eventtest.PersistedProjection(
		"evt-original", events.EventType("scan.requested"), "origin-agent", "", json.RawMessage(`{"topic":"medicine"}`),
		0, "run-1", "", events.EventEnvelope{}, time.Unix(1700001200, 0).UTC(),
	)
	original, err := operatorread.NewOperatorEventFull(snapshot)
	if err != nil {
		t.Fatalf("NewOperatorEventFull: %v", err)
	}
	if _, err := replayEventFromOriginal(original, "evt-replay", time.Unix(1700001300, 0).UTC()); err == nil {
		t.Fatal("replayEventFromOriginal accepted a source without payload admission evidence")
	}
}

func TestEventReplayAuditPayloadOmitsAbsentTargetlessEntity(t *testing.T) {
	originalEvent := eventtest.ExistingRunRootIngress(
		eventtest.UUID("targetless-replay-original"),
		events.EventType("item.processed"),
		"operator",
		"",
		json.RawMessage(`{"item_id":"hold"}`),
		0,
		eventtest.UUID("targetless-replay-run"),
		events.EventEnvelope{},
		time.Unix(1700001200, 0).UTC(),
	)
	original, err := operatorread.NewOperatorEventFull(originalEvent)
	if err != nil {
		t.Fatalf("NewOperatorEventFull: %v", err)
	}
	raw, err := eventReplayAuditPayload(
		Request{ActorTokenID: "actor-1"},
		original,
		eventtest.UUID("targetless-replay-event"),
		eventtest.UUID("targetless-replay-audit"),
		[]string{"load-agent"},
		nil,
	)
	if err != nil {
		t.Fatalf("eventReplayAuditPayload: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal audit payload: %v", err)
	}
	if entityID, present := payload["entity_id"]; present {
		t.Fatalf("targetless audit entity_id = %#v, want field absent", entityID)
	}
}

func seedCompleteReplayRun(t testing.TB, ctx context.Context, selected storetest.RunFixtureStore, runID string, startedAt time.Time) {
	t.Helper()
	root, present, err := correlation.RootAdmissionFromContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !present {
		t.Fatal("complete replay fixture requires its admitted root")
	}
	ctx = apiTestOriginalProcessContext(t, ctx, selected)
	storetest.RequireRun(t, ctx, selected, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(),
		RunID: runID, StartedAt: startedAt, BundleHash: root.BundleHash(), RootAdmission: root,
	})
}

func TestOperatorEventReplayStoresIdempotencyBeforeAuditPublishReadiness(t *testing.T) {
	ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
	pg := storetest.StartPostgresRuntimeStore(t)
	inner := eventReplayTestBus(t, pg)
	ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
	publisher := &failOnceAuditEventPublisher{inner: inner, err: errors.New("audit publish temporarily unavailable")}
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
	ch := subscribeOperatorReplayAgent(t, inner, "agent-a")
	defer runtimebustest.Unsubscribe(inner, "agent-a")
	original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
	handler := eventReplayTestHandler(t, pg, publisher)
	body := eventReplayBody(original.EventID, nil, "idem-audit-failure")

	first := rpcCall(t, handler, body)
	requireRPCFailure(t, first.Error, runtimefailures.ClassInternalFailure, "unclassified_runtime_error")
	assertReplayEventDelivered(t, ch, latestEventIDByName(t, pg, "scan.requested", original.EventID), original.EventID)
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after audit failure = %d, want original+replay", count)
	}
	if count := countEventsByName(t, pg, "event.replayed"); count != 0 {
		t.Fatalf("event.replayed events after failed audit publish = %d, want 0", count)
	}
	if count := countAPIIdempotencyRows(t, pg); count != 1 {
		t.Fatalf("api_idempotency rows after audit failure = %d, want 1", count)
	}

	retry := rpcCall(t, handler, body)
	if retry.Error != nil {
		t.Fatalf("retry event.replay after audit recovery error = %#v", retry.Error)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after retry = %d, want no duplicate replay", count)
	}
	if count := countEventsByName(t, pg, "event.replayed"); count != 1 {
		t.Fatalf("event.replayed events after retry = %d, want 1", count)
	}
	result := asMap(t, retry.Result)
	if stringValue(t, result["event_id"], "event_id") != original.EventID {
		t.Fatalf("retry result = %#v, want original event id %s", result, original.EventID)
	}
}

func TestOperatorEventReplayStoresIdempotencyBeforeDirectPublishFanoutError(t *testing.T) {
	ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
	pg := storetest.StartPostgresRuntimeStore(t)
	bus := eventReplayTestBus(t, pg)
	ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
	source := semanticview.Wrap(runStartTestBundle(t, "scan.requested"))
	flow := semanticview.RootExecutionFlowID(source)
	schema, declared := source.FlowSchemaByID(flow)
	topology, staged := semanticview.WorkflowStageTopology(source, flow)
	if !declared || !staged || !schema.Instance.Empty() {
		t.Fatal("replay filler requires its admitted keyless root")
	}
	initial, err := topology.InitialStoredStage()
	if err != nil {
		t.Fatal(err)
	}
	identity, err := flowidentity.StandingForGeneration(source, flow, operatorReplayRunID)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	constructionCtx := effects.WithExecutionMode(correlation.WithRunID(ctx, operatorReplayRunID), executionmode.Live)
	command, err := flowactivationfixture.Command(constructionCtx, pipeline.WorkflowInstance{
		Life: 1, WorkflowName: flow, WorkflowVersion: source.WorkflowVersion(), Mode: schema.EffectiveMode(),
		InstanceID: identity.InstanceID, StorageRef: identity.InstancePath, EntityID: identity.EntityID,
		CurrentState: initial.ID(), StageDefined: !initial.IsStatelessPosture(), CreatedAt: at, EnteredStageAt: at,
	}, pipeline.WorkflowLifecycleMutationPlan{}, at)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := pg.CommitFlowInstanceActivation(constructionCtx, command)
	if err != nil || !committed.Acknowledged || !committed.Created {
		t.Fatalf("construct exact replay filler source: %+v %v", committed, err)
	}
	ch := subscribeOperatorReplayAgent(t, bus, "agent-a")
	defer runtimebustest.Unsubscribe(bus, "agent-a")
	fillAgentChannel(t, ctx, pg, bus, "agent-a", cap(ch))
	retained, err := pg.LoadOperatorAgent(ctx, operatorReplayAgentIdentity(t, "agent-a"))
	if err != nil {
		t.Fatalf("read filler delivery session: %v", err)
	}
	original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered, retained)
	handler := eventReplayTestHandler(t, pg, bus)
	body := eventReplayBody(original.EventID, nil, "idem-direct-fanout-failure")

	first := rpcCall(t, handler, body)
	if first.Error == nil {
		t.Fatal("first event.replay unexpectedly succeeded")
	}
	failure := asMap(t, asMap(t, asMap(t, first.Error.Data)["details"])["failure"])
	detail := asMap(t, failure["detail"])
	if failure["class"] != string(runtimefailures.ClassTargetUnreachable) || detail["code"] != "authoritative_delivery_incomplete" {
		t.Fatalf("first event.replay failure = %#v, want canonical authoritative delivery failure", failure)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after fanout error = %d, want original+replay", count)
	}
	replayEventID := latestEventIDByName(t, pg, "scan.requested", original.EventID)
	if count := countAPIIdempotencyRows(t, pg); count != 1 {
		t.Fatalf("api_idempotency rows after fanout error = %d, want 1", count)
	}
	if count := countEventsByName(t, pg, "event.replayed"); count != 1 {
		t.Fatalf("event.replayed events after fanout error = %d, want 1", count)
	}

	drainAgentChannel(t, ch, cap(ch))
	retry := rpcCall(t, handler, body)
	if retry.Error != nil {
		t.Fatalf("retry event.replay after direct fanout recovery error = %#v", retry.Error)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after retry = %d, want no duplicate replay", count)
	}
	if count := countEventsByName(t, pg, "event.replayed"); count != 1 {
		t.Fatalf("event.replayed events after retry = %d, want no duplicate audit", count)
	}
	result := asMap(t, retry.Result)
	if got := stringValue(t, result["replay_event_id"], "replay_event_id"); got != replayEventID {
		t.Fatalf("retry replay_event_id = %s, want persisted replay %s", got, replayEventID)
	}
}

func TestOperatorEventReplaySubsetAndFailClosedCases(t *testing.T) {
	t.Run("subset targets only requested original subscriber", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-b")
		chA := subscribeOperatorReplayAgent(t, bus, "agent-a")
		defer runtimebustest.Unsubscribe(bus, "agent-a")
		chB := subscribeOperatorReplayAgent(t, bus, "agent-b")
		defer runtimebustest.Unsubscribe(bus, "agent-b")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a", "agent-b"}, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)

		resp := rpcCall(t, handler, eventReplayBody(original.EventID, []string{"agent-a"}, "idem-subset"))
		if resp.Error != nil {
			t.Fatalf("event.replay subset error = %#v", resp.Error)
		}
		result := asMap(t, resp.Result)
		assertStringSet(t, stringSliceValue(t, result["subscribers_replayed"], "subscribers_replayed"), []string{"agent-a"})
		assertReplayEventDelivered(t, chA, stringValue(t, result["replay_event_id"], "replay_event_id"), original.EventID)
		assertNoReplayEvent(t, chB)
	})

	t.Run("missing event", func(t *testing.T) {
		pg := storetest.StartPostgresRuntimeStore(t)
		handler := eventReplayTestHandler(t, pg, eventReplayTestBus(t, pg))
		resp := rpcCall(t, handler, eventReplayBody(uuid.NewString(), nil, "idem-missing"))
		if resp.Error == nil {
			t.Fatal("missing event.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventNotFoundCode {
			t.Fatalf("missing event data = %#v, want %s", data, EventNotFoundCode)
		}
		if count := countEventsByName(t, pg, "event.replayed"); count != 0 {
			t.Fatalf("audit event count = %d, want 0", count)
		}
	})

	t.Run("zero original agent delivery history", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", nil, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)
		resp := rpcCall(t, handler, eventReplayBody(original.EventID, nil, "idem-empty"))
		if resp.Error == nil {
			t.Fatal("zero-history event.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplayNoDeliveryHistoryCode {
			t.Fatalf("zero-history data = %#v, want %s", data, EventReplayNoDeliveryHistoryCode)
		}
	})

	t.Run("pending node-only delivery is not replay eligible and does not mutate", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		eventID := uuid.NewString()
		runID := uuid.NewString()
		ctx = originalAPIFixtureContext(t, ctx, pg)
		storetest.RequireRun(t, ctx, pg, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: runID, StartedAt: time.Now().UTC(), BundleHash: runStartTestBundleHash})
		nodeOnlyEvent := eventtest.PersistedProjection(
			eventID,
			events.EventType("scan.requested"),
			"workflow-runtime",
			"",
			[]byte(`{"topic":"medicine"}`),
			0,
			runID,
			"",
			events.EventEnvelope{EntityID: runID},
			time.Now().UTC())
		storetest.CommitSemanticEventWithRoutes(t, ctx, pg, nodeOnlyEvent, []events.DeliveryRoute{{
			Recipient: events.MustNodeDeliveryRecipient(identitytest.RootNode(t, "workflow-runtime")),
			Target: events.MustEntitylessReceiverTarget(events.RouteIdentity{
				FlowID: "workflow-runtime", FlowInstance: runID,
			}),
		}}, runtimepipelineobligation.ScopeSubscribed)
		handler := eventReplayTestHandler(t, pg, bus)
		resp := rpcCall(t, handler, eventReplayBody(eventID, nil, "idem-node-only-pending"))
		if resp.Error == nil {
			t.Fatal("node-only event.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplayNoDeliveryHistoryCode {
			t.Fatalf("node-only data = %#v, want %s", data, EventReplayNoDeliveryHistoryCode)
		}
		if count := countEventsByName(t, pg, "scan.requested"); count != 1 {
			t.Fatalf("scan.requested events after node-only replay = %d, want original only", count)
		}
		if count := countEventsByName(t, pg, "event.replayed"); count != 0 {
			t.Fatalf("event.replayed events after node-only replay = %d, want 0", count)
		}
		if count := countAPIIdempotencyRows(t, pg); count != 0 {
			t.Fatalf("api_idempotency rows after node-only replay = %d, want 0", count)
		}
		workflowRuntimeNodeID := identitytest.RootNode(t, "workflow-runtime").Key()
		pending, err := storetest.ReadServedDeliveryStatusCount(ctx, pg, eventID, "node", workflowRuntimeNodeID, string(runtimedelivery.StatusPending))
		if err != nil {
			t.Fatalf("load node-only delivery status: %v", err)
		}
		if pending != 1 {
			t.Fatalf("pending node-only deliveries = %d, want one", pending)
		}
	})

	t.Run("requested subscriber was not original", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-b")
		subscribeOperatorReplayAgent(t, bus, "agent-a")
		defer runtimebustest.Unsubscribe(bus, "agent-a")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)
		resp := rpcCall(t, handler, eventReplayBody(original.EventID, []string{"agent-b"}, "idem-not-original"))
		if resp.Error == nil {
			t.Fatal("non-original event.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplaySubscriberNotOriginalCode {
			t.Fatalf("non-original data = %#v, want %s", data, EventReplaySubscriberNotOriginalCode)
		}
		if count := countEventsByName(t, pg, "scan.requested"); count != 1 {
			t.Fatalf("scan.requested events = %d, want original only", count)
		}
	})

	t.Run("original subscriber no longer deliverable", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)
		resp := rpcCall(t, handler, eventReplayBody(original.EventID, nil, "idem-unavailable"))
		if resp.Error == nil {
			t.Fatal("unavailable subscriber event.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplaySubscriberUnavailableCode {
			t.Fatalf("unavailable data = %#v, want %s", data, EventReplaySubscriberUnavailableCode)
		}
		if count := countEventsByName(t, pg, "scan.requested"); count != 1 {
			t.Fatalf("scan.requested events = %d, want original only", count)
		}
	})

	for _, status := range []runtimedelivery.Status{runtimedelivery.StatusPending, runtimedelivery.StatusInProgress} {
		t.Run("nonterminal original delivery is not eligible "+string(status), func(t *testing.T) {
			ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
			pg := storetest.StartPostgresRuntimeStore(t)
			bus := eventReplayTestBus(t, pg)
			ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
			seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
			subscribeOperatorReplayAgent(t, bus, "agent-a")
			defer runtimebustest.Unsubscribe(bus, "agent-a")
			original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, status)
			handler := eventReplayTestHandler(t, pg, bus)
			resp := rpcCall(t, handler, eventReplayBody(original.EventID, nil, "idem-not-eligible-"+string(status)))
			if resp.Error == nil {
				t.Fatal("not-eligible event.replay error = nil")
			}
			data := asMap(t, resp.Error.Data)
			details := asMap(t, data["details"])
			if data["code"] != EventReplayNotEligibleCode || details["status"] != string(status) {
				t.Fatalf("not-eligible data = %#v, want %s status %s", data, EventReplayNotEligibleCode, status)
			}
			if count := countEventsByName(t, pg, "event.replayed"); count != 0 {
				t.Fatalf("event.replayed events after nonterminal replay = %d, want 0", count)
			}
			if count := countAPIIdempotencyRows(t, pg); count != 0 {
				t.Fatalf("api_idempotency rows after nonterminal replay = %d, want 0", count)
			}
			persistedStatus, err := storetest.ReadExactAgentDeliveryStatus(ctx, pg, original.EventID, "agent-a")
			if err != nil {
				t.Fatalf("load original delivery after nonterminal replay: %v", err)
			}
			if persistedStatus != string(status) {
				t.Fatalf("original delivery status after replay = %q, want unchanged %q", persistedStatus, status)
			}
		})
	}
}

func TestOperatorAgentReplayProjectsSingletonEventReplayOwner(t *testing.T) {
	ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
	pg := storetest.StartPostgresRuntimeStore(t)
	bus := eventReplayTestBus(t, pg)
	ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
	seedActiveOperatorReplayAgent(t, ctx, pg, "agent-b")
	chA := subscribeOperatorReplayAgent(t, bus, "agent-a")
	defer runtimebustest.Unsubscribe(bus, "agent-a")
	chB := subscribeOperatorReplayAgent(t, bus, "agent-b")
	defer runtimebustest.Unsubscribe(bus, "agent-b")
	original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a", "agent-b"}, runtimedelivery.StatusDelivered)
	handler := eventReplayTestHandler(t, pg, bus)

	body := agentReplayBody(original.EventID, "agent-a", "idem-agent-replay")
	resp := rpcCall(t, handler, body)
	if resp.Error != nil {
		t.Fatalf("agent.replay error = %#v", resp.Error)
	}
	result := asMap(t, resp.Result)
	if result["event_id"] != original.EventID || result["agent_id"] != "agent-a" {
		t.Fatalf("agent.replay identity result = %#v, want event %s agent-a", result, original.EventID)
	}
	replayEventID := stringValue(t, result["replay_event_id"], "replay_event_id")
	auditEventID := stringValue(t, result["audit_event_id"], "audit_event_id")
	if replayEventID == original.EventID || auditEventID == original.EventID || auditEventID == replayEventID {
		t.Fatalf("event IDs not distinct: original=%s replay=%s audit=%s", original.EventID, replayEventID, auditEventID)
	}
	originalDeliveries := asSlice(t, result["original_deliveries"])
	if len(originalDeliveries) != 1 {
		t.Fatalf("original_deliveries = %#v, want one", originalDeliveries)
	}
	originalDelivery := asMap(t, originalDeliveries[0])
	if originalDelivery["subscriber_id"] != "agent-a" || strings.TrimSpace(fmt.Sprint(originalDelivery["delivery_id"])) == "" {
		t.Fatalf("original_deliveries = %#v, want agent-a delivery", originalDeliveries)
	}
	newDeliveries := asSlice(t, result["new_deliveries"])
	if len(newDeliveries) != 1 {
		t.Fatalf("new_deliveries = %#v, want one", newDeliveries)
	}
	newDelivery := asMap(t, newDeliveries[0])
	if newDelivery["subscriber_id"] != "agent-a" || newDelivery["source_delivery_id"] != originalDelivery["delivery_id"] {
		t.Fatalf("new_deliveries = %#v, want agent-a source delivery %s", newDeliveries, originalDelivery["delivery_id"])
	}
	assertReplayEventDelivered(t, chA, replayEventID, original.EventID)
	assertNoReplayEvent(t, chB)
	assertAgentReplayPersistence(t, pg, original.EventID, replayEventID, auditEventID, "agent-a", 2)
	if count := countAPIIdempotencyRows(t, pg); count != 1 {
		t.Fatalf("api_idempotency rows = %d, want 1", count)
	}

	replayed := rpcCall(t, handler, body)
	if replayed.Error != nil {
		t.Fatalf("agent.replay idempotent retry error = %#v", replayed.Error)
	}
	replayedResult := asMap(t, replayed.Result)
	if replayedResult["replay_event_id"] != replayEventID || replayedResult["audit_event_id"] != auditEventID {
		t.Fatalf("idempotent agent.replay result = %#v, want original replay/audit IDs", replayedResult)
	}
	if count := countEventsByName(t, pg, "scan.requested"); count != 2 {
		t.Fatalf("scan.requested events after idempotent retry = %d, want original+replay", count)
	}

	conflict := rpcCall(t, handler, agentReplayBody(original.EventID, "agent-b", "idem-agent-replay"))
	if conflict.Error == nil {
		t.Fatal("agent.replay idempotency conflict error = nil")
	}
	if data := asMap(t, conflict.Error.Data); data["code"] != IdempotencyConflictCode {
		t.Fatalf("agent.replay conflict data = %#v, want %s", data, IdempotencyConflictCode)
	}
}

func TestOperatorAgentReplayFailClosedCases(t *testing.T) {
	t.Run("requested agent was not original subscriber", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-b")
		subscribeOperatorReplayAgent(t, bus, "agent-a")
		defer runtimebustest.Unsubscribe(bus, "agent-a")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)

		resp := rpcCall(t, handler, agentReplayBody(original.EventID, "agent-b", "idem-agent-not-original"))
		if resp.Error == nil {
			t.Fatal("non-original agent.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplaySubscriberNotOriginalCode {
			t.Fatalf("non-original data = %#v, want %s", data, EventReplaySubscriberNotOriginalCode)
		}
		if count := countEventsByName(t, pg, "scan.requested"); count != 1 {
			t.Fatalf("scan.requested events = %d, want original only", count)
		}
	})

	t.Run("original agent no longer deliverable", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
		handler := eventReplayTestHandler(t, pg, bus)

		resp := rpcCall(t, handler, agentReplayBody(original.EventID, "agent-a", "idem-agent-unavailable"))
		if resp.Error == nil {
			t.Fatal("unavailable agent.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplaySubscriberUnavailableCode {
			t.Fatalf("unavailable data = %#v, want %s", data, EventReplaySubscriberUnavailableCode)
		}
		if count := countEventsByName(t, pg, "scan.requested"); count != 1 {
			t.Fatalf("scan.requested events = %d, want original only", count)
		}
	})

	t.Run("nonterminal original delivery is not eligible", func(t *testing.T) {
		ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
		pg := storetest.StartPostgresRuntimeStore(t)
		bus := eventReplayTestBus(t, pg)
		ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
		seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
		subscribeOperatorReplayAgent(t, bus, "agent-a")
		defer runtimebustest.Unsubscribe(bus, "agent-a")
		original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusPending)
		handler := eventReplayTestHandler(t, pg, bus)

		resp := rpcCall(t, handler, agentReplayBody(original.EventID, "agent-a", "idem-agent-not-eligible"))
		if resp.Error == nil {
			t.Fatal("not-eligible agent.replay error = nil")
		}
		if data := asMap(t, resp.Error.Data); data["code"] != EventReplayNotEligibleCode {
			t.Fatalf("not-eligible data = %#v, want %s", data, EventReplayNotEligibleCode)
		}
	})
}

func TestOperatorEventReplayQueuesWhenDispatchGated(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts runtimebus.EventBusOptions
	}{
		{name: "runtime paused", opts: runtimebus.EventBusOptions{RuntimeIngressDispatchGate: pausedRuntimeIngressGate{}}},
		{name: "run dispatch blocked", opts: runtimebus.EventBusOptions{RunDispatchGate: blockedRunDispatchGate{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testAuthorActivityContextForSource(context.Background(), runStartTestSourceArtifactFact())
			pg := storetest.StartPostgresRuntimeStore(t)
			opts := tc.opts
			opts.ContractBundle = semanticview.Wrap(runStartTestBundle(t, "scan.requested"))
			opts.SourceArtifactFact = runStartTestSourceArtifactFact()
			bus, err := newScopedAPITestEventBus(t, pg, opts)
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			ctx = admittedAPICompiledSourceContext(t, ctx, pg, semanticview.Wrap(runStartTestBundle(t, "scan.requested")))
			seedActiveOperatorReplayAgent(t, ctx, pg, "agent-a")
			ch := subscribeOperatorReplayAgent(t, bus, "agent-a")
			defer runtimebustest.Unsubscribe(bus, "agent-a")
			original := seedReplayableOperatorEvent(t, ctx, pg, "scan.requested", []string{"agent-a"}, runtimedelivery.StatusDelivered)
			handler := eventReplayTestHandler(t, pg, bus)

			resp := rpcCall(t, handler, eventReplayBody(original.EventID, nil, "idem-"+strings.ReplaceAll(tc.name, " ", "-")))
			if resp.Error != nil {
				t.Fatalf("gated event.replay error = %#v", resp.Error)
			}
			result := asMap(t, resp.Result)
			assertNoReplayEvent(t, ch)
			replayEventID := stringValue(t, result["replay_event_id"], "replay_event_id")
			if got := countEventDeliveriesForEvent(t, context.Background(), pg, replayEventID); got != 1 {
				t.Fatalf("queued replay deliveries = %d, want 1", got)
			}
			if got := countPipelineReceiptsForEvent(t, ctx, pg, replayEventID); got != 0 {
				t.Fatalf("queued replay pipeline receipts = %d, want 0 before release", got)
			}
		})
	}
}

type pausedRuntimeIngressGate struct{}

func (pausedRuntimeIngressGate) QueueableIngressPaused(context.Context) (bool, error) {
	return true, nil
}

type blockedRunDispatchGate struct{}

func (blockedRunDispatchGate) QueueableRunDispatchBlocked(context.Context, string) (bool, error) {
	return true, nil
}

func (blockedRunDispatchGate) QueueableRunDispatchParked(context.Context, string) (bool, error) {
	return false, nil
}

func eventReplayTestBus(t *testing.T, pg *store.PostgresStore) *runtimebus.EventBus {
	t.Helper()
	bus, err := newScopedAPITestEventBus(t, pg, runtimebus.EventBusOptions{
		ContractBundle:     semanticview.Wrap(runStartTestBundle(t, "scan.requested")),
		SourceArtifactFact: runStartTestSourceArtifactFact(),
	})
	if err != nil {
		t.Fatalf("NewEventBusWithOptions: %v", err)
	}
	return bus
}

type failOnceAuditEventPublisher struct {
	inner *runtimebus.EventBus
	err   error
}

func (p *failOnceAuditEventPublisher) Publish(ctx context.Context, evt events.Event) error {
	if strings.TrimSpace(string(evt.Type())) == eventReplaySyntheticEventName && p.err != nil {
		err := p.err
		p.err = nil
		return err
	}
	return p.inner.Publish(ctx, evt)
}

func (p *failOnceAuditEventPublisher) PublishRecordedReplay(ctx context.Context, evt events.Event, selection operatorread.ReplaySelection) error {
	return p.inner.PublishRecordedReplay(ctx, evt, selection)
}

func (p *failOnceAuditEventPublisher) CheckRecordedReplay(ctx context.Context, evt events.Event, selection operatorread.ReplaySelection) (runtimebus.ExactDirectRouteStatus, error) {
	return p.inner.CheckRecordedReplay(ctx, evt, selection)
}

func eventReplayTestHandler(t *testing.T, pg *store.PostgresStore, bus eventReplayPublisher) *Handler {
	return eventReplayTestHandlerWithPosture(t, pg, bus, executionposture.Live)
}

func eventReplayTestHandlerWithPosture(t *testing.T, pg *store.PostgresStore, bus eventReplayPublisher, posture executionposture.Posture) *Handler {
	t.Helper()
	return testHandler(t, Options{
		AuthTokens: []string{testToken},
		Handlers: testOperatorHandlers(t, testOperatorCapabilities{
			ExecutionPosture:   posture,
			Now:                func() time.Time { return time.Now().UTC() },
			Ready:              func() bool { return true },
			Database:           fakePinger{},
			Runs:               pg,
			Observability:      pg,
			AgentConversations: pg,
			Idempotency:        pg,
			Events:             bus,
			Source:             semanticview.Wrap(runStartTestBundle(t, "scan.requested")),
			Bundle: runtimecontracts.BundleIdentity{
				WorkflowName:    "review",
				WorkflowVersion: "1.0.0",
				BundleHash:      runStartTestBundleHash,
			},
		}),
	})
}

func seedReplayableOperatorEvent(t *testing.T, ctx context.Context, pg *store.PostgresStore, eventName string, subscribers []string, status runtimedelivery.Status, retained ...operatorread.OperatorAgentDetail) operatorread.OperatorEventFull {
	t.Helper()
	ctx = originalAPIFixtureContext(t, ctx, pg)
	eventID := uuid.NewString()
	runID := operatorReplayRunID
	ctx = apiTestOriginalProcessContext(t, ctx, pg)
	storetest.RequireRun(t, ctx, pg, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: runID})
	semanticEvent := eventtest.PersistedProjection(
		eventID,
		events.EventType(eventName),
		"origin-agent",
		"",
		[]byte(`{"topic":"medicine"}`),
		0,
		runID,
		"",
		events.EnvelopeForEntityID(events.EventEnvelope{}, runID),
		time.Now().UTC(),
	)
	routes := make([]events.DeliveryRoute, 0, len(subscribers))
	for _, subscriber := range subscribers {
		routes = append(routes, events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient(subscriber), AgentIdentity: operatorReplayAgentIdentity(t, subscriber)})
	}
	scope := runtimepipelineobligation.ScopeDirect
	if len(routes) > 0 {
		scope = runtimepipelineobligation.ScopeSubscribed
	}
	storetest.CommitSemanticEventWithRoutes(t, ctx, pg, semanticEvent, routes, scope)
	for _, route := range routes {
		subscriber := route.Recipient.ID()
		switch status {
		case runtimedelivery.StatusPending:
			continue
		case runtimedelivery.StatusInProgress, runtimedelivery.StatusDelivered:
			claimed, err := storetest.ClaimDelivery(ctx, pg, semanticEvent, route)
			if err != nil {
				t.Fatalf("claim original delivery %s %s: %v", eventID, subscriber, err)
			}
			var sessionID string
			if len(retained) == 0 {
				sessionID = seedOperatorReplayDeliverySession(t, ctx, pg, storetest.DatabaseForTest(pg), false, runID, route.AgentIdentity)
			} else {
				if len(retained) != 1 || retained[0].Agent.Identity != route.AgentIdentity || retained[0].CurrentSessionRef == nil || retained[0].CurrentSessionRef.SessionID == "" {
					t.Fatal("retained replay fixture requires its exact agent and current session")
				}
				sessionID = retained[0].CurrentSessionRef.SessionID
			}
			if _, err := pg.BindAgentSession(ctx, claimed.Claim, sessionID); err != nil {
				t.Fatalf("bind original delivery %s %s: %v", eventID, subscriber, err)
			}
			if status == runtimedelivery.StatusDelivered {
				if _, err := pg.SettleSuccess(ctx, claimed.Claim, nil, 0, runtimedelivery.NotApplicableHandlerRuleSelection()); err != nil {
					t.Fatalf("settle original delivery %s %s: %v", eventID, subscriber, err)
				}
			}
		default:
			t.Fatalf("unsupported replay fixture delivery status %q", status)
		}
	}
	event, err := pg.LoadOperatorEvent(ctx, eventID)
	if err != nil {
		t.Fatalf("LoadOperatorEvent(%s): %v", eventID, err)
	}
	return event
}

func eventReplayBody(eventID string, subscribers []string, idempotencyKey string) string {
	parts := []string{
		fmt.Sprintf(`"event_id":%q`, eventID),
		fmt.Sprintf(`"idempotency_key":%q`, idempotencyKey),
	}
	if subscribers != nil {
		raw, _ := json.Marshal(subscribers)
		parts = append(parts, fmt.Sprintf(`"subscribers":%s`, raw))
	}
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":"replay","method":"event.replay","params":{%s}}`, strings.Join(parts, ","))
}

func agentReplayBody(eventID, agentID, idempotencyKey string) string {
	return agentReplayBodyWithRun(eventID, operatorReplayRunID, agentID, idempotencyKey)
}

func agentReplayBodyWithRun(eventID, runID, agentID, idempotencyKey string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":"agent-replay","method":"agent.replay","params":{"event_id":%q,"agent_id":%q,"run_id":%q,"idempotency_key":%q}}`, eventID, agentID, runID, idempotencyKey)
}

func assertReplayEventDelivered(t *testing.T, ch <-chan *runtimebus.LocalDelivery, replayEventID, originalEventID string) {
	t.Helper()
	got := requireAPIV1RuntimeBusEvent(t, ch, "replay event "+replayEventID)
	if got.ID() != replayEventID || got.ParentEventID() != originalEventID {
		t.Fatalf("delivered replay event id=%s parent=%s, want id=%s parent=%s", got.ID(), got.ParentEventID(), replayEventID, originalEventID)
	}
}

func assertNoReplayEvent(t *testing.T, ch <-chan *runtimebus.LocalDelivery) {
	t.Helper()
	requireNoAPIV1RuntimeBusEvent(t, ch, "replay assertion")
}

func fillAgentChannel(t *testing.T, ctx context.Context, pg *store.PostgresStore, bus *runtimebus.EventBus, agentID string, count int) {
	t.Helper()
	original := seedReplayableOperatorEvent(t, ctx, pg, "filler.event", []string{agentID}, runtimedelivery.StatusDelivered)
	ids := make([]string, 0, len(original.Deliveries))
	for _, row := range original.Deliveries {
		ids = append(ids, row.DeliveryID)
	}
	selection, err := operatorread.SelectReplayDeliveries(original, ids)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		event, err := replayEventFromOriginal(original, uuid.NewString(), time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		err = bus.PublishRecordedReplay(ctx, event, selection)
		if err != nil {
			t.Fatalf("fill agent channel publish %d: %v", i, err)
		}
	}
}

func drainAgentChannel(t *testing.T, ch <-chan *runtimebus.LocalDelivery, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		requireAPIV1RuntimeBusEvent(t, ch, fmt.Sprintf("agent channel drain item %d", i))
	}
}

func assertReplayPersistence(t *testing.T, selected any, originalEventID, replayEventID, auditEventID string, wantDeliveries int) {
	t.Helper()
	evidence, err := storetest.ReadAPIEventReplayStorage(context.Background(), selected, originalEventID, replayEventID, auditEventID)
	if err != nil {
		t.Fatalf("load replay storage evidence: %v", err)
	}
	if got := evidence.ReplayAgentDeliveries; got != wantDeliveries {
		t.Fatalf("replay event deliveries = %d, want %d", got, wantDeliveries)
	}
	if got := evidence.OriginalAgentDeliveries; got != wantDeliveries {
		t.Fatalf("original event deliveries = %d, want preserved %d", got, wantDeliveries)
	}
	if got := evidence.AuditEventCount; got != 1 {
		t.Fatalf("event.replayed count = %d, want 1", got)
	}
	sourceEventID, payloadRaw := evidence.ReplaySourceEventID, evidence.AuditPayload
	if sourceEventID != originalEventID {
		t.Fatalf("replay source_event_id = %q, want original %q", sourceEventID, originalEventID)
	}
	sourceEventID = evidence.AuditSourceEventID
	if sourceEventID != originalEventID {
		t.Fatalf("audit source_event_id = %q, want original %q", sourceEventID, originalEventID)
	}
	if !strings.Contains(payloadRaw, replayEventID) || !strings.Contains(payloadRaw, originalEventID) {
		t.Fatalf("audit payload = %s, want original and replay IDs", payloadRaw)
	}
}

func assertAgentReplayPersistence(t *testing.T, selected any, originalEventID, replayEventID, auditEventID, agentID string, wantOriginalDeliveries int) {
	t.Helper()
	evidence, err := storetest.ReadAPIEventReplayStorage(context.Background(), selected, originalEventID, replayEventID, auditEventID)
	if err != nil {
		t.Fatalf("load replay storage evidence: %v", err)
	}
	if got := evidence.ReplayAgentDeliveries; got != 1 {
		t.Fatalf("agent replay event deliveries = %d, want 1", got)
	}
	if got := evidence.OriginalAgentDeliveries; got != wantOriginalDeliveries {
		t.Fatalf("original event deliveries = %d, want preserved %d", got, wantOriginalDeliveries)
	}
	if got := evidence.AuditEventCount; got != 1 {
		t.Fatalf("event.replayed count = %d, want 1", got)
	}
	sourceEventID, payloadRaw := evidence.ReplaySourceEventID, evidence.AuditPayload
	if sourceEventID != originalEventID {
		t.Fatalf("agent replay source_event_id = %q, want original %q", sourceEventID, originalEventID)
	}
	sourceEventID = evidence.AuditSourceEventID
	if sourceEventID != originalEventID {
		t.Fatalf("agent replay audit source_event_id = %q, want original %q", sourceEventID, originalEventID)
	}
	if !strings.Contains(payloadRaw, replayEventID) || !strings.Contains(payloadRaw, originalEventID) || !strings.Contains(payloadRaw, agentID) {
		t.Fatalf("agent replay audit payload = %s, want original/replay IDs and %s", payloadRaw, agentID)
	}
}

func latestEventIDByName(t *testing.T, selected any, eventName, excludeEventID string) string {
	t.Helper()
	eventID, err := storetest.ReadLatestNamedEventIdentityStorage(context.Background(), selected, eventName, excludeEventID)
	if err != nil {
		t.Fatalf("latest event by name %s: %v", eventName, err)
	}
	return eventID
}

func stringSliceValue(t *testing.T, value any, field string) []string {
	t.Helper()
	items := asSlice(t, value)
	out := make([]string, 0, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			t.Fatalf("%s item = %#v, want string", field, item)
		}
		out = append(out, text)
	}
	return out
}

func operatorReplayAgentIdentity(t testing.TB, agentID string) agentidentity.Identity {
	t.Helper()
	return runtimebustest.IdentityForRun(t, operatorReplayRunID, agentID, "operator-replay/"+agentID)
}

func seedActiveOperatorReplayAgent(
	t *testing.T,
	ctx context.Context,
	owner activeAPIV1RuntimeBusAgentStore,
	agentID string,
) {
	t.Helper()
	seedActiveAPIV1RuntimeBusAgentForRun(t, ctx, owner, operatorReplayRunID, agentID, operatorReplayAgentIdentity(t, agentID).FlowInstance())
}

func subscribeOperatorReplayAgent(
	t *testing.T,
	bus *runtimebus.EventBus,
	agentID string,
) <-chan *runtimebus.LocalDelivery {
	t.Helper()
	return subscribeOperatorReplayIdentity(t, bus, operatorReplayAgentIdentity(t, agentID))
}

func subscribeOperatorReplayIdentity(
	t *testing.T,
	bus *runtimebus.EventBus,
	identity agentidentity.Identity,
) <-chan *runtimebus.LocalDelivery {
	t.Helper()
	flowID, _, _ := strings.Cut(identity.FlowInstance(), "/")
	admission, err := semanticview.AdmitFlowOwnedAgentSubscriptions(nil, semanticview.FlowOwnedAgentSubscriptionRequest{
		AgentID:  identity.AgentID(),
		FlowID:   flowID,
		FlowPath: identity.FlowInstance(),
	})
	if err != nil {
		t.Fatalf("admit operator replay agent %s: %v", identity, err)
	}
	return runtimebustest.SubscribeIdentity(t, bus, identity, admission)
}

func assertStringSet(t *testing.T, got, want []string) {
	t.Helper()
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("strings = %#v, want %#v", got, want)
	}
}
