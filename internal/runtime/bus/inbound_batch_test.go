package bus

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimeprovideroutput "github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/eventschema"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/semanticviewtest"
	"github.com/division-sh/swarm/internal/runtime/triggergeneration"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestPrepareInboundDeliveryBatchRejectsInvalidProviderOutputAuthorizationBeforeMutation(t *testing.T) {
	source, catalog, original := authenticatedTelegramBatchFixture(t, "telegram-ingress", true)
	expected := original.Events[1].Authorization
	if _, err := runtimeprovideroutput.NewAuthorization(
		expected.Provider(), expected.Event(), expected.PackID(), expected.PackVersion(), "", expected.Generation(),
	); err == nil {
		t.Fatal("incomplete provider-output authorization acquired authority")
	}
	testCases := []struct {
		name   string
		mutate func(*InboundDeliveryBatch)
	}{
		{name: "missing authorization", mutate: func(batch *InboundDeliveryBatch) {
			batch.Events[1].Authorization = runtimeprovideroutput.Authorization{}
		}},
		{name: "provider mismatch", mutate: func(batch *InboundDeliveryBatch) {
			batch.Provider = "telegram-stale"
		}},
		{name: "event mismatch", mutate: func(batch *InboundDeliveryBatch) {
			event := batch.Events[1].Event
			batch.Events[1].Event = eventtest.ExistingRunRootIngressWithRoutingSource(event.ID(), "inbound.telegram.edited_message", "inbound-gateway", "", event.Payload(), 0,
				event.RunID(), events.EventEnvelope{}, event.RoutingSource(), event.CreatedAt())
		}},
		{name: "pack id mismatch", mutate: func(batch *InboundDeliveryBatch) {
			a := batch.Events[1].Authorization
			batch.Events[1].Authorization = runtimeprovideroutput.MustAuthorization(
				a.Provider(), a.Event(), "stale-telegram", a.PackVersion(), a.ManifestHash(), a.Generation(),
			)
		}},
		{name: "pack version mismatch", mutate: func(batch *InboundDeliveryBatch) {
			a := batch.Events[1].Authorization
			batch.Events[1].Authorization = runtimeprovideroutput.MustAuthorization(
				a.Provider(), a.Event(), a.PackID(), "0.9.0", a.ManifestHash(), a.Generation(),
			)
		}},
		{name: "manifest hash mismatch", mutate: func(batch *InboundDeliveryBatch) {
			a := batch.Events[1].Authorization
			batch.Events[1].Authorization = runtimeprovideroutput.MustAuthorization(
				a.Provider(), a.Event(), a.PackID(), a.PackVersion(), "sha256:"+strings.Repeat("b", 64), a.Generation(),
			)
		}},
		{name: "stale generation", mutate: func(batch *InboundDeliveryBatch) {
			a := batch.Events[1].Authorization
			batch.Events[1].Authorization = runtimeprovideroutput.MustAuthorization(
				a.Provider(), a.Event(), a.PackID(), a.PackVersion(), a.ManifestHash(),
				triggergeneration.FromCanonicalBytes([]byte("generation-stale")),
			)
		}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store := &InMemoryEventStore{}
			bus, err := newScopedTestEventBus(store, EventBusOptions{
				ContractBundle: source, ProviderOutputVerifier: catalog,
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			batch := original
			batch.Events = append([]InboundDeliveryEvent(nil), original.Events...)
			tc.mutate(&batch)
			if _, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch); err == nil {
				t.Fatal("PrepareInboundDeliveryBatch error = nil, want fail-closed authorization rejection")
			}
		})
	}
}

func TestPrepareInboundDeliveryBatchAcceptsOnlyExactCurrentProviderOutputAuthorizationIntoMutation(t *testing.T) {
	t.Run("immutable_root_key_refusal_boundary", func(t *testing.T) {
		conflict := &rootConstructorKeyConflict{key: "private-key-name"}
		cleanup := errors.New("independent publication cleanup")
		for _, cell := range []struct {
			name string
			err  error
			want bool
		}{
			{"exact", conflict, true},
			{"wrapped", fmt.Errorf("internal prefix: %w", conflict), true},
			{"same_refusal_join", errors.Join(conflict, fmt.Errorf("wrapped: %w", conflict)), true},
			{"cleanup_last", errors.Join(conflict, cleanup), false},
			{"cleanup_first", errors.Join(cleanup, conflict), false},
			{"nested_cleanup", errors.Join(fmt.Errorf("wrapped: %w", errors.Join(conflict, cleanup)), conflict), false},
			{"lookalike_text", errors.New(conflict.Error()), false},
			{"missing", nil, false},
			{"typed_nil", (*rootConstructorKeyConflict)(nil), false},
		} {
			t.Run(cell.name, func(t *testing.T) {
				if got := IsRootConstructorKeyConflict(cell.err); got != cell.want {
					t.Fatalf("root constructor refusal classification=%t, want %t", got, cell.want)
				}
			})
		}
	})
	source, catalog, batch := authenticatedTelegramBatchFixture(t, "telegram-ingress", true)
	store := newTargetRouteMemoryStore()
	bus, err := newScopedTestEventBus(store, EventBusOptions{
		ContractBundle: source, ProviderOutputVerifier: catalog,
		Durable: DurableDependencies{RunLifecycle: &publicationRunPreflightTestStore{runID: busInternalTestRunID}},
	})
	if err != nil {
		t.Fatalf("NewEventBusWithOptions: %v", err)
	}
	plan, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch)
	if err != nil {
		t.Fatalf("PrepareInboundDeliveryBatch: %v", err)
	}
	if got := len(plan.CommitCommands()); got != 2 {
		t.Fatalf("CommitCommands = %d, want 2", got)
	}
	for _, command := range plan.CommitCommands() {
		if err := command.ValidateInbound(plan.Admission()); err != nil {
			t.Fatalf("sealed inbound command: %v", err)
		}
		if err := command.Validate(); err == nil {
			t.Fatal("fresh inbound command entered generic publication")
		}
		unsealed := command
		unsealed.Commit.inbound = nil
		if err := unsealed.Validate(); err == nil {
			t.Fatal("removing the seal admitted fresh provider input")
		}

		original := command.Commit.Event.Event()
		for _, change := range []string{"payload", "source", "run", "type", "bare receiver"} {
			t.Run(string(original.Type())+"/post-admission/"+change, func(t *testing.T) {
				payload, routing, runID, eventType, envelope := original.Payload(), original.RoutingSource(), original.RunID(), original.Type(), original.NormalizedEnvelope()
				switch change {
				case "payload":
					payload = []byte(`{"changed":true}`)
				case "source":
					routing, err = events.NewExternalIngressRoutingSource("foreign", events.RoutingSourceAuthorityProviderAdmissionPlan)
					if err != nil {
						t.Fatal(err)
					}
				case "run":
					runID = eventtest.UUID("foreign-post-admission-run")
				case "type":
					eventType = "changed.output"
				case "bare receiver":
					envelope = events.EventEnvelope{EntityID: eventtest.UUID("bare-post-admission-receiver")}
				}
				changed := command
				changed.Commit.Event, err = events.AdmitForPersistence(eventtest.ExistingRunRootIngressWithRoutingSource(
					original.ID(), eventType, "inbound-gateway", "", payload, 0, runID, envelope, routing, original.CreatedAt(),
				), events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
				if err != nil {
					t.Fatal(err)
				}
				if err := changed.ValidateInbound(plan.Admission()); err == nil {
					t.Fatal("changed post-admission publication was accepted")
				}
			})
		}
		route := events.DeliveryRoute{
			Recipient:     events.MustAgentDeliveryRecipient("listener"),
			AgentIdentity: agentidentitytest.RootDeclaredForRun(t, original.RunID(), "listener", "provider-replay"),
		}
		replay, selection := recordedReplaySelectionForTest(t, original, []events.DeliveryRoute{route})
		admitted, err := events.AdmitForPersistence(replay, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		replayCommand := unsealed
		replayCommand.Commit.Event = admitted
		replayCommand.Commit.recordedReplay = selection
		replayCommand.Commit.DeliveryRoutes = selection.Routes()
		replayCommand.Commit.RouteSettlement, err = events.NewDeliverySettlement(events.EventWriteNormalPublication, newRoutePlan(replay).ConnectEvaluation)
		if err != nil {
			t.Fatal(err)
		}
		replayCommand.Activations = nil
		replayCommand.StageFeedback = nil
		if err := replayCommand.Validate(); err != nil {
			t.Fatalf("recorded replay keeps provider provenance without becoming fresh input: %v", err)
		}
		t.Run(string(original.Type())+"/replay_without_selected_delivery", func(t *testing.T) {
			missing := replayCommand
			missing.Commit.recordedReplay = unsealed.Commit.recordedReplay
			if err := missing.Validate(); err == nil || !strings.Contains(err.Error(), "replay publication changed its original event") {
				t.Fatalf("replay without a recorded original delivery: %v", err)
			}
		})
		replayCommand.Commit.inbound = command.Commit.inbound
		if err := replayCommand.Validate(); err == nil {
			t.Fatal("replay repurposed an original inbound output seal")
		}
	}
	if err := bus.AbandonInboundDeliveryPlan(inboundBatchAuthorContext(t, source), plan); err != nil {
		t.Fatal(err)
	}
	for _, cleanupFails := range []bool{false, true} {
		name := "submitted_validation_only"
		if cleanupFails {
			name = "submitted_validation_with_independent_release_failure"
		}
		t.Run(name, func(t *testing.T) {
			source, catalog, batch := authenticatedTelegramBatchFixture(t, "telegram-ingress", true)
			owner := newTerminalReleasePipelineOwner()
			cleanup := errors.New("independent publication claim release")
			if cleanupFails {
				owner.releaseError[batch.Events[0].Event.ID()] = func(int) error { return cleanup }
			}
			violation := &eventschema.Violation{Path: "$.data.user_id", Detail: "required field"}
			bus, err := newScopedTestEventBus(newTargetRouteMemoryStore(), EventBusOptions{
				ContractBundle: source, ProviderOutputVerifier: catalog, PipelineObligations: owner,
				Durable: DurableDependencies{RunLifecycle: &publicationRunPreflightTestStore{runID: busInternalTestRunID}},
				PayloadAdmitter: func(ctx context.Context, event events.Event, producer events.PayloadProducer) (events.PayloadAdmission, error) {
					if !IsSubmittedInboundEvent(ctx, event) || IsSubmittedInboundEvent(context.Background(), event) || IsSubmittedInboundEvent(ctx, events.Event{}) {
						t.Fatal("submitted diagnostic ownership escaped its authenticated event")
					}
					if event.ID() == batch.Events[1].Event.ID() {
						return events.PayloadAdmission{}, violation
					}
					return eventtest.PayloadAdmission(event, producer.FlowID(), string(event.Type()))
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch)
			var typed *eventschema.Violation
			if !errors.Is(err, ErrPayloadValidation) || !errors.As(err, &typed) || typed != violation || owner.releaseCalls[batch.Events[0].Event.ID()] != 1 {
				t.Fatalf("validation/actual preparation release not reached: error=%v releases=%v", err, owner.releaseCalls)
			}
			path, permanent := SubmittedInboundValidationPath(err)
			if permanent == cleanupFails || permanent && path != violation.Path || cleanupFails && !errors.Is(err, cleanup) {
				t.Fatalf("input/independent release disposition: path=%q permanent=%t error=%v", path, permanent, err)
			}
			if !cleanupFails {
				for _, joined := range []error{
					errors.Join(err, cleanup), errors.Join(cleanup, err), errors.Join(fmt.Errorf("outer: %w", errors.Join(cleanup, err)), err),
					errors.Join(err, ErrPayloadValidation), errors.Join(ErrPayloadValidation, err),
					errors.Join(err, &eventschema.Violation{Path: "$.generated", Detail: "independent internal validation"}),
				} {
					if _, permanent := SubmittedInboundValidationPath(joined); permanent {
						t.Fatalf("nested/ordered independent release was hidden: %v", joined)
					}
				}
				if _, permanent := SubmittedInboundValidationPath(fmt.Errorf("validation wrapper: %w", errors.Join(err, err))); !permanent {
					t.Fatal("validation-only nested wrapping lost its input provenance")
				}
			}
		})
	}
}

func TestPrepareInboundDeliveryBatchRejectsNonExclusiveOrMisorderedOutputsBeforeMutation(t *testing.T) {
	source, catalog, original := authenticatedTelegramBatchFixture(t, "telegram-ingress", true)
	testCases := []struct {
		name   string
		mutate func(*InboundDeliveryBatch)
	}{
		{name: "normalized only", mutate: func(batch *InboundDeliveryBatch) { batch.Events = batch.Events[1:] }},
		{name: "raw at ordinal one", mutate: func(batch *InboundDeliveryBatch) { batch.Events[0], batch.Events[1] = batch.Events[1], batch.Events[0] }},
		{name: "two normalized branches", mutate: func(batch *InboundDeliveryBatch) {
			second := batch.Events[1]
			event := second.Event
			second.Event = eventtest.ExistingRunRootIngressWithRoutingSource(eventtest.UUID("inbound-batch:inbound.telegram.edited_message"), "inbound.telegram.edited_message", "inbound-gateway", "", event.Payload(), 0,
				event.RunID(), events.EventEnvelope{}, event.RoutingSource(), event.CreatedAt())
			a := second.Authorization
			second.Authorization = runtimeprovideroutput.MustAuthorization(
				a.Provider(), "inbound.telegram.edited_message", a.PackID(), a.PackVersion(), a.ManifestHash(), a.Generation(),
			)
			batch.Events = append(batch.Events, second)
		}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store := &InMemoryEventStore{}
			bus, err := newScopedTestEventBus(store, EventBusOptions{
				ContractBundle: source, ProviderOutputVerifier: catalog,
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			batch := original
			batch.Events = append([]InboundDeliveryEvent(nil), original.Events...)
			tc.mutate(&batch)
			if _, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch); err == nil {
				t.Fatal("PrepareInboundDeliveryBatch error = nil, want cardinality/order rejection")
			}
		})
	}
}

func TestProviderRawSettlementAdmissionRequiresCompleteInboundAuthority(t *testing.T) {
	entityID := eventtest.UUID("provider-raw-settlement-entity")
	exactTarget := events.RouteIdentity{FlowInstance: "telegram-ingress/standing", EntityID: entityID}
	source, _, batch := authenticatedTelegramBatchFixture(t, "telegram-ingress", false)
	exactEvent := batch.Events[0].Event
	externalSource := exactEvent.RoutingSource()
	fact, err := runtimecorrelation.NewSourceArtifactFact(batch.Admission.SourceBundleHash())
	if err != nil {
		t.Fatal(err)
	}
	exactBus := &EventBus{semanticSource: source, sourceArtifactFact: fact}

	admission := exactBus.admitProviderRawSettlement(batch, 0, exactEvent, runtimepinrouting.NewOutputConsumerResolver(exactBus.semanticSource))
	liveNoSubscriber := RoutePlan{ordinarySource: ordinaryPublicationSource{route: events.RouteIdentity{
		FlowID: "telegram-ingress", FlowInstance: exactTarget.FlowInstance, EntityID: entityID,
	}}}
	if !admission.authorizes(exactEvent, exactEvent, liveNoSubscriber) {
		t.Fatal("complete provider raw ingress authority did not admit deliberate empty settlement")
	}
	declarationOnly := RoutePlan{ordinarySource: ordinaryPublicationSource{route: events.RouteIdentity{FlowID: "telegram-ingress"}}}
	if !admission.authorizes(exactEvent, exactEvent, declarationOnly) {
		t.Fatal("exact declaration required a fabricated concrete sender or receiver")
	}

	testCases := []struct {
		name  string
		bus   *EventBus
		kind  runtimeprovideroutput.Kind
		event events.Event
		plan  RoutePlan
	}{
		{name: "raw kind alone", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(events.NoRoutingSource(), exactTarget), plan: liveNoSubscriber},
		{name: "provider source alone", bus: &EventBus{semanticSource: inboundRawSettlementSource(t, false)}, kind: runtimeprovideroutput.KindRaw, event: exactEvent, plan: liveNoSubscriber},
		{name: "declared ingress alone", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(events.NoRoutingSource(), exactTarget), plan: liveNoSubscriber},
		{name: "normalized kind", bus: exactBus, kind: runtimeprovideroutput.KindNormalized, event: exactEvent, plan: liveNoSubscriber},
		{name: "foreign entity target", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(externalSource, events.RouteIdentity{FlowInstance: exactTarget.FlowInstance, EntityID: eventtest.UUID("foreign-provider-raw-target")}), plan: liveNoSubscriber},
		{name: "foreign flow scope", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(externalSource, events.RouteIdentity{FlowInstance: "other-flow/standing", EntityID: entityID}), plan: liveNoSubscriber},
		{name: "contradictory target flow id", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(externalSource, events.RouteIdentity{FlowID: "other-flow", FlowInstance: exactTarget.FlowInstance, EntityID: entityID}), plan: liveNoSubscriber},
		{name: "preassigned local target", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: inboundRawSettlementEvent(externalSource, exactTarget), plan: liveNoSubscriber},
		{name: "foreign source owner", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: exactEvent, plan: RoutePlan{ordinarySource: ordinaryPublicationSource{route: events.RouteIdentity{FlowID: "other-flow", FlowInstance: exactTarget.FlowInstance, EntityID: entityID}}}},
		{name: "missing declaration owner", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: exactEvent, plan: RoutePlan{ordinarySource: ordinaryPublicationSource{route: events.RouteIdentity{FlowInstance: exactTarget.FlowInstance, EntityID: entityID}}}},
		{name: "terminated target", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: exactEvent, plan: RoutePlan{TargetFailure: runtimepinrouting.FailureTargetUnreachableTerminated}},
		{name: "unproved live target", bus: exactBus, kind: runtimeprovideroutput.KindRaw, event: exactEvent, plan: RoutePlan{}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := batch
			candidate.Events = append([]InboundDeliveryEvent(nil), batch.Events...)
			candidate.Events[0].Kind = tc.kind
			got := tc.bus.admitProviderRawSettlement(candidate, 0, tc.event, runtimepinrouting.NewOutputConsumerResolver(tc.bus.semanticSource))
			if got.authorizes(tc.event, tc.event, tc.plan) {
				t.Fatal("partial or hostile facts minted deliberate provider raw settlement")
			}
		})
	}
	changedSource, err := events.NewExternalIngressRoutingSource("other-flow", events.RoutingSourceAuthorityProviderAdmissionPlan)
	if err != nil {
		t.Fatal(err)
	}
	for _, changed := range []events.Event{
		eventtest.ExistingRunRootIngressWithRoutingSource(eventtest.UUID("changed-raw-publication"), exactEvent.Type(), "inbound-gateway", "", exactEvent.Payload(), 0,
			exactEvent.RunID(), events.EventEnvelope{}, externalSource, exactEvent.CreatedAt()),
		inboundRawSettlementEvent(changedSource, events.RouteIdentity{}),
	} {
		if admission.authorizes(changed, exactEvent, declarationOnly) || admission.authorizes(exactEvent, changed, declarationOnly) {
			t.Fatal("raw settlement authority transferred to a different publication or declaring source")
		}
	}
}

func TestPrepareInboundDeliveryBatchUsesLiveSourceOwnerAndSettlesConsumerlessRawByDesign(t *testing.T) {
	for _, state := range []string{"zero receivers", "constructed receiver without consumer"} {
		t.Run(state, func(t *testing.T) {
			store := newTargetRouteMemoryStore()
			source, catalog, batch := authenticatedTelegramBatchFixture(t, "telegram-ingress", false)
			bus, err := newScopedTestEventBus(store, EventBusOptions{ContractBundle: source, ProviderOutputVerifier: catalog,
				Durable: DurableDependencies{RunLifecycle: &publicationRunPreflightTestStore{runID: busInternalTestRunID}},
			})
			if err != nil {
				t.Fatalf("NewEventBusWithOptions: %v", err)
			}
			if state == "constructed receiver without consumer" {
				instance := installConnectionSourceConstructionForRun(t, bus, source, "telegram-ingress", batch.Events[0].Event.RunID())
				store.setTargetOwners(runtimepipeline.DeliveryTargetOwnerCandidate{
					Route: events.RouteIdentity{FlowInstance: instance.InstancePath,
						EntityID: instance.EntityID},
				})
			}
			plan, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch)
			if err != nil {
				t.Fatalf("PrepareInboundDeliveryBatch: %v", err)
			}
			prepared := plan.PreparedPublications()
			commands := plan.CommitCommands()
			if len(prepared) != 1 || len(commands) != 1 {
				t.Fatalf("prepared/commands = %d/%d, want 1/1", len(prepared), len(commands))
			}
			if !prepared[0].plan.TargetFailure.Empty() || prepared[0].targetFailure {
				t.Fatalf("exact declaration acquired an executable target failure: %+v", prepared[0].plan)
			}
			commit := commands[0].Commit
			if !commit.RouteSettlement.NoDelivery() || commit.RouteSettlement.Reason() != events.NoDeliveryNoSubscriberByDesign {
				t.Fatalf("settlement = delivered:%t reason:%q, want no_subscriber_by_design", commit.RouteSettlement.Delivered(), commit.RouteSettlement.Reason().Code())
			}
			if len(commit.DeliveryRoutes) != 0 || commit.Disposition != nil || commit.DeadLetter != nil {
				t.Fatalf("deliberate raw empty materialized work/failure: routes=%#v disposition=%#v dead_letter=%#v", commit.DeliveryRoutes, commit.Disposition, commit.DeadLetter)
			}
		})
	}
}

func TestPrepareInboundDeliveryBatchRejectsChangedAuthenticatedPublicationBeforeMutation(t *testing.T) {
	for _, change := range []string{"missing admission", "foreign admission owner", "missing selected source", "foreign selected bundle", "foreign source", "provider", "output", "payload"} {
		t.Run(change, func(t *testing.T) {
			source, catalog, batch := authenticatedTelegramBatchFixture(t, "telegram-ingress", true)
			store := newTargetRouteMemoryStore()
			opts := EventBusOptions{ContractBundle: source, ProviderOutputVerifier: catalog}
			raw := batch.Events[0].Event
			routing := raw.RoutingSource()
			name, payload := raw.Type(), raw.Payload()
			switch change {
			case "missing admission":
				batch.Admission = providertriggers.PublicationAdmission{}
			case "foreign admission owner":
				_, foreign := authenticatedTelegramBatchForSource(t, source, "foreign", true)
				batch.Admission = foreign.Admission
			case "missing selected source":
				opts.ContractBundle = nil
			case "foreign selected bundle":
				var err error
				opts.SourceArtifactFact, err = runtimecorrelation.NewSourceArtifactFact("bundle-v2:sha256:" + strings.Repeat("f", 64))
				if err != nil {
					t.Fatal(err)
				}
			case "foreign source":
				var err error
				routing, err = events.NewExternalIngressRoutingSource("foreign", events.RoutingSourceAuthorityProviderAdmissionPlan)
				if err != nil {
					t.Fatal(err)
				}
			case "provider":
				batch.Provider = "other"
			case "output":
				name = "changed.output"
			case "payload":
				payload = []byte(`{"update_id":999}`)
			}
			batch.Events[0].Event = eventtest.ExistingRunRootIngressWithRoutingSource(raw.ID(), name, "inbound-gateway", "", payload, 0,
				raw.RunID(), events.EventEnvelope{}, routing, raw.CreatedAt())
			bus, err := newScopedTestEventBus(store, opts)
			switch change {
			case "missing selected source", "foreign selected bundle":
				want := "durable event bus requires its compiled rooted source"
				if change == "foreign selected bundle" {
					want = "event bus source fact differs from its compiled rooted source"
				}
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("invalid selected source passed construction: %v", err)
				}
			default:
				if err != nil {
					t.Fatal(err)
				}
				if _, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, source), batch); err == nil {
					t.Fatal("changed authenticated publication was accepted")
				}
			}
			if len(store.events) != 0 || len(store.routes) != 0 || len(store.instanceObservations) != 0 || len(store.constructions) != 0 {
				t.Fatal("refused authenticated publication changed event, delivery or construction state")
			}
		})
	}
}

func TestAuthenticatedRawSettlementCannotEraseGenuineLocalConsumer(t *testing.T) {
	const flow = "telegram-ingress"
	base := loadInboundRawSettlementSource(t, true, true)
	catalog, batch := authenticatedTelegramBatchForSource(t, base, flow, false)
	entry, present := catalog.EntryByProvider("telegram")
	if !present {
		t.Fatal("authenticated fixture lost its provider catalog entry")
	}
	compiled, err := runtimecontracts.CompileImportedEventSchema(flow, "inbound.telegram.raw", entry.Manifest.EventCatalogEntries()["inbound.telegram.raw"], runtimecontracts.CompiledEventSchemaSource{Layer: "provider_trigger_pack", File: entry.Source})
	if err != nil {
		t.Fatal(err)
	}
	pin, present := base.FlowInputEventPin(flow, "inbound.telegram.raw")
	if !present {
		t.Fatal("consumer fixture lost its declared input")
	}
	pin, err = pin.BindImportedEventSchema(compiled)
	if err != nil {
		t.Fatal(err)
	}
	base = providerOutputAuthorizedTestSource{Source: base, declaringFlow: flow, generation: catalog.Generation(), input: pin}
	store := newTargetRouteMemoryStore()
	instance := ConstructedFlowInstanceIdentityFixture(base, flow, "", busInternalTestRunID)
	store.setTargetOwners(runtimepipeline.DeliveryTargetOwnerCandidate{
		Route: events.RouteIdentity{FlowInstance: instance.InstancePath,
			EntityID: instance.EntityID},
	})
	bus, err := newScopedTestEventBus(store, EventBusOptions{ContractBundle: base, ProviderOutputVerifier: catalog,
		Durable: DurableDependencies{RunLifecycle: &publicationRunPreflightTestStore{runID: busInternalTestRunID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	installConnectionSourceConstruction(t, bus, base, flow)
	plan, err := bus.PrepareInboundDeliveryBatch(inboundBatchAuthorContext(t, base), batch)
	if err != nil {
		t.Fatal(err)
	}
	commands := plan.CommitCommands()
	if len(commands) != 1 || len(commands[0].Commit.DeliveryRoutes) != 1 || !commands[0].Commit.RouteSettlement.Delivered() {
		t.Fatalf("authenticated raw emptiness erased its real consumer: %+v", commands)
	}
	route := commands[0].Commit.DeliveryRoutes[0]
	if route.Recipient != events.MustNodeDeliveryRecipient(testFlowNode(t, flow, "observer")) || route.Target.Route().EntityID != instance.EntityID || !route.ConnectClaim.Empty() {
		t.Fatalf("raw local consumer lost ordinary exact-owner authority: %+v", route)
	}
}

func TestGenericPublicationCannotMintProviderRawSettlementAdmission(t *testing.T) {
	entityID := eventtest.UUID("generic-provider-raw-settlement-entity")
	target := events.RouteIdentity{FlowInstance: "telegram-ingress/standing", EntityID: entityID}
	store := newTargetRouteMemoryStore()
	store.setTargetOwners(runtimepipeline.DeliveryTargetOwnerCandidate{
		Route: events.RouteIdentity{FlowInstance: target.FlowInstance,
			EntityID: target.EntityID},
	})
	source := inboundRawSettlementSource(t, true)
	bus, err := newScopedTestEventBus(store, EventBusOptions{ContractBundle: source})
	if err != nil {
		t.Fatalf("NewEventBusWithOptions: %v", err)
	}
	event := inboundRawSettlementEvent(inboundRawSettlementRoutingSource(t), events.RouteIdentity{})
	admitted, err := events.AdmitForPublish(event, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
	if err != nil {
		t.Fatalf("AdmitForPublish: %v", err)
	}
	_, _, err = bus.prepareClosedPublication(inboundBatchAuthorContext(t, source), eventBusCommitPublishPlan{
		bus: bus, event: admitted.Event(), admitted: admitted,
	})
	if err == nil || !strings.Contains(err.Error(), "provider declaration publication requires its authenticated admission owner") {
		t.Fatalf("generic provider-looking publication refusal = %v", err)
	}
	if len(store.events) != 0 || len(store.routes) != 0 {
		t.Fatal("refused generic publication mutated persistence")
	}
}

func authenticatedTelegramBatchFixture(t testing.TB, flowID string, withText bool) (semanticview.Source, *providertriggers.CatalogSnapshot, InboundDeliveryBatch) {
	t.Helper()
	base := inboundRawSettlementSource(t, true)
	catalog, batch := authenticatedTelegramBatchForSource(t, base, flowID, withText)
	var authorizations []runtimeprovideroutput.Authorization
	for _, output := range batch.Events {
		if !output.Authorization.Empty() {
			authorizations = append(authorizations, output.Authorization)
		}
	}
	return providerOutputAuthorizedTestSource{Source: base, declaringFlow: flowID, generation: catalog.Generation(), authorizations: authorizations}, catalog, batch
}

func authenticatedTelegramBatchForSource(t testing.TB, source semanticview.Source, flowID string, withText bool) (*providertriggers.CatalogSnapshot, InboundDeliveryBatch) {
	t.Helper()
	bundle, found := semanticview.Bundle(source)
	if !found {
		t.Fatal("authenticated batch requires its compiled source")
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	providers, err := packadmission.AdmitProviderSource(rooted, bundle.Platform)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := providers.Scope("telegram-ingress")
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := scope.TriggerCatalog()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := catalog.CompileAdmission(providertriggers.CompileAdmissionRequest{Alias: "fixture", Provider: "telegram", SigningSecret: "fixture-secret"})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"update_id":1}`)
	if withText {
		body = []byte(`{"update_id":1,"message":{"message_id":7,"from":{"id":42},"chat":{"id":42,"type":"private"},"text":"hello"}}`)
	}
	var payload map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(body, &payload); err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1, 0).UTC()
	admitted, err := plan.AdmitRequest(providertriggers.Request{Provider: "telegram", Target: providertriggers.Target{WebhookSecret: "fixture-secret"}, Body: body,
		Payload: payload, Headers: http.Header{"X-Telegram-Bot-Api-Secret-Token": {"fixture-secret"}}, Received: at})
	if err != nil {
		t.Fatal(err)
	}
	fact, err := runtimecorrelation.NewSourceArtifactFact(rooted.Admission().BundleHash())
	if err != nil {
		t.Fatal(err)
	}
	delivery, admission, err := plan.ProjectPublication(admitted, fact.BundleHash(), flowID)
	if err != nil {
		t.Fatal(err)
	}
	routing, err := events.NewExternalIngressRoutingSource(flowID, events.RoutingSourceAuthorityProviderAdmissionPlan)
	if err != nil {
		t.Fatal(err)
	}
	batch := InboundDeliveryBatch{Provider: "telegram", Admission: admission}
	for _, output := range delivery.Events {
		payload, err := canonicaljson.Bytes(output.Payload)
		if err != nil {
			t.Fatal(err)
		}
		event := eventtest.ExistingRunRootIngressWithRoutingSource(eventtest.UUID(t.Name()+":"+string(output.Name)), output.Name, "inbound-gateway", "", payload, 0, busInternalTestRunID, events.EventEnvelope{}, routing, at)
		batch.Events = append(batch.Events, InboundDeliveryEvent{Event: event, Kind: runtimeprovideroutput.Kind(output.Kind), Authorization: output.Authorization})
	}
	return catalog, batch
}

func inboundRawSettlementSource(t testing.TB, admitted bool) semanticview.Source {
	t.Helper()
	return loadInboundRawSettlementSource(t, admitted, false)
}

func loadInboundRawSettlementSource(t testing.TB, admitted, withConsumer bool) semanticview.Source {
	t.Helper()
	root := filepath.Join(t.TempDir(), "inbound-batch")
	flow := filepath.Join(root, "telegram-ingress")
	if err := os.MkdirAll(flow, 0o700); err != nil {
		t.Fatal(err)
	}
	for label, body := range map[string][]byte{
		"manifest.yaml":                  []byte("version: 1.0.0\nplatform_version: '*'\n"),
		"schema.yaml":                    []byte("stages: []\n"),
		"telegram-ingress/manifest.yaml": []byte("version: 1.0.0\nplatform_version: '*'\n"),
		"telegram-ingress/schema.yaml":   []byte("stages: []\ninputs: [inbound.telegram.raw]\n"),
	} {
		if err := os.WriteFile(filepath.Join(root, label), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(flow, "telegram"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"manifest.yaml", "trigger.yaml"} {
		body, err := os.ReadFile(filepath.Join(canonicalrouting.RepoRoot(t), "packs/providers/telegram", label))
		if err != nil {
			t.Fatal(err)
		}
		if label == "manifest.yaml" {
			body = []byte("version: 0.1.0\nplatform_version: '*'\n")
		}
		if err := os.WriteFile(filepath.Join(flow, "telegram", label), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if withConsumer {
		const nodes = "observer:\n  inbound.telegram.raw: {}\n"
		if err := os.WriteFile(filepath.Join(flow, "nodes.yaml"), []byte(nodes), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	repo := canonicalrouting.RepoRoot(t)
	bundle, err := runtimecontracts.LoadWorkflowContractBundleWithOptions(repo, root, runtimecontracts.DefaultPlatformSpecFile(repo), runtimecontracts.WorkflowContractLoadOptions{AdmitPackInventory: packadmission.AdmitInventory})
	if err != nil {
		t.Fatal(err)
	}
	base := semanticview.Wrap(bundle)
	if !admitted {
		return base
	}
	return semanticviewtest.WithProviderIngress(base, map[string][]string{"telegram-ingress": {"inbound.telegram.raw"}})
}

func inboundBatchAuthorContext(t testing.TB, source semanticview.Source) context.Context {
	t.Helper()
	bundle, present := semanticview.Bundle(source)
	if !present {
		t.Fatal("inbound fixture requires its compiled source")
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	fact, err := runtimecorrelation.NewSourceArtifactFact(rooted.Admission().BundleHash())
	if err != nil {
		t.Fatal(err)
	}
	ctx := runtimecorrelation.WithSourceArtifactFact(context.Background(), fact)
	ctx = runtimecorrelation.WithRootAdmission(ctx, rooted.Admission())
	return runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, fact.BundleHash()))
}

func inboundRawSettlementRoutingSource(t testing.TB) events.RoutingSource {
	t.Helper()
	source, err := events.NewExternalIngressRoutingSource("telegram-ingress", events.RoutingSourceAuthorityProviderAdmissionPlan)
	if err != nil {
		t.Fatalf("NewExternalIngressRoutingSource: %v", err)
	}
	return source
}

func inboundRawSettlementEvent(source events.RoutingSource, target events.RouteIdentity) events.Event {
	envelope := events.EventEnvelope{}
	if !target.Empty() {
		envelope = events.EnvelopeForTargetRoute(envelope, target)
	}
	return eventtest.ExistingRunRootIngressWithRoutingSource(
		eventtest.UUID("provider-raw-settlement:"+target.FlowInstance+":"+target.EntityID+":"+source.Kind().StorageCode()),
		events.EventType("inbound.telegram.raw"), "inbound-gateway", "", []byte(`{"update_id":1}`), 0,
		eventtest.UUID("provider-raw-settlement-run"), envelope, source, time.Unix(1, 0).UTC(),
	)
}
