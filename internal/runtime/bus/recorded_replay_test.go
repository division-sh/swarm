package bus

import (
	"reflect"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
)

func TestRecordedReplayRetainsConstructionWithoutCreatingAgain(t *testing.T) {
	actor := agentidentitytest.Declared(t, "clerk", "replay", "account", "a", "account/a")
	target := events.RouteIdentity{FlowID: "account", FlowInstance: "account/a", EntityID: eventtest.UUID("replay-header")}
	owner, err := events.MustMaterializingEntityTarget(target).WithLife(3)
	if err != nil {
		t.Fatal(err)
	}
	original := eventtest.ExistingRunRootIngressWithRoutingSource(eventtest.UUID("replay-first"), "work.requested", "test", "", []byte(`{}`), 0, actor.RunID,
		events.EnvelopeForTargetRoute(events.EventEnvelope{}, target), eventtest.RootRoutingSource(actor.RunID), time.Now())
	init, err := events.AdmitFlowReceiverInitialization(original, owner, actor.Route)
	if err != nil {
		t.Fatal(err)
	}
	route := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient("clerk"), AgentIdentity: actor, Target: owner, Initialization: init}
	for _, entityless := range []bool{false, true} {
		if entityless {
			target.EntityID = ""
			route.Target, err = events.MustEntitylessReceiverTarget(target).WithLife(owner.Life())
			if err != nil {
				t.Fatal(err)
			}
		}
		replay, selection := recordedReplaySelectionForTest(t, original, []events.DeliveryRoute{route})
		got, err := operatorread.ProjectReplayDeliveryRoute(route, selection.OriginalEventID())
		if err != nil || got.Initialization.ValidateEvent(replay) != nil || init.ValidateEvent(replay) == nil {
			t.Fatalf("replay must use stored construction, not authorize a new one: %+v %v", got, err)
		}
		want := route
		stored, err := events.MustExistingEntityTarget(owner.Route()).WithLife(3)
		if err != nil {
			t.Fatal(err)
		}
		want.Initialization, err = events.AdmitStoredFlowReceiverInitialization(actor.RunID, original.ID(), stored, actor.Route)
		if !entityless {
			want.Target = stored
		}
		if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(selection.Routes(), []events.DeliveryRoute{route}) {
			t.Fatalf("replay changed original evidence or actor: %+v want %+v: %v", got, want, err)
		}
		if _, err := operatorread.ProjectReplayDeliveryRoute(route, replay.ID()); err == nil {
			t.Fatal("foreign creating event was accepted")
		}
	}
}
