package operatorread

import (
	"bytes"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
)

// ReplaySelection freezes a one-to-one selection of an observed event's delivery
// rows. It cannot be constructed from an arbitrary recipient or route list.
type ReplaySelection struct {
	original   events.Event
	routes     []events.DeliveryRoute
	deliveries map[events.DeliveryRouteIdentity]runtimedelivery.Snapshot
}

func SelectReplayDeliveries(original OperatorEventFull, deliveryIDs []string) (ReplaySelection, error) {
	snapshot, err := original.EventSnapshot()
	if err != nil {
		return ReplaySelection{}, err
	}
	if snapshot.ID() != original.EventID || len(deliveryIDs) == 0 {
		return ReplaySelection{}, fmt.Errorf("replay requires original delivery rows and their exact event")
	}
	rows := make(map[string]OperatorEventDelivery, len(original.Deliveries))
	for _, row := range original.Deliveries {
		id := strings.TrimSpace(row.DeliveryID)
		if _, duplicate := rows[id]; duplicate {
			return ReplaySelection{}, fmt.Errorf("replay original delivery identity is ambiguous")
		}
		rows[id] = row
	}
	routes := make([]events.DeliveryRoute, 0, len(deliveryIDs))
	selected := make(map[events.DeliveryRouteIdentity]runtimedelivery.Snapshot, len(deliveryIDs))
	seen := make(map[string]struct{}, len(deliveryIDs))
	for _, id := range deliveryIDs {
		row, found := rows[id]
		if _, duplicate := seen[id]; !found || duplicate || id == "" {
			return ReplaySelection{}, fmt.Errorf("replay selection does not identify distinct original deliveries")
		}
		seen[id] = struct{}{}
		status, err := runtimedelivery.ParseStatus(row.Status)
		if err != nil || (status != runtimedelivery.StatusDelivered && status != runtimedelivery.StatusFailed && status != runtimedelivery.StatusDeadLetter) {
			return ReplaySelection{}, fmt.Errorf("replay original delivery is not terminal and replayable")
		}
		route := row.Route.Normalized()
		if !route.Recipient.IsAgent() || route.Recipient.ID() != strings.TrimSpace(row.SubscriberID) {
			return ReplaySelection{}, fmt.Errorf("replay original delivery has no exact agent route")
		}
		identity, err := route.Identity()
		if err != nil {
			return ReplaySelection{}, err
		}
		selected[identity] = runtimedelivery.Snapshot{
			DeliveryID: id, EventID: snapshot.ID(), RunID: snapshot.RunID(), RouteIdentity: identity,
			Status: status, ClaimVersion: row.ClaimVersion,
		}
		routes = append(routes, route)
	}
	routes = events.NormalizeDeliveryRoutes(routes)
	if err := events.ValidateDeliveryRoutes(routes); err != nil {
		return ReplaySelection{}, err
	}
	if len(routes) != len(deliveryIDs) {
		return ReplaySelection{}, fmt.Errorf("replay routes are not one-to-one with original deliveries")
	}
	return ReplaySelection{original: snapshot.Clone(), routes: routes, deliveries: selected}, nil
}

// Originals returns the selected identities and observed claim generations
// in stable lock order for competing replays.
func (s ReplaySelection) Originals() []runtimedelivery.Snapshot {
	out := make([]runtimedelivery.Snapshot, 0, len(s.deliveries))
	for _, row := range s.deliveries {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DeliveryID < out[j].DeliveryID })
	return out
}

func (s ReplaySelection) Empty() bool { return s.original.ID() == "" }

func (s ReplaySelection) OriginalEventID() string { return s.original.ID() }

func (s ReplaySelection) Routes() []events.DeliveryRoute {
	return events.NormalizeDeliveryRoutes(s.routes)
}

// The original delivery created the receiver. A replay depends on that same
// construction, but must never become a second construction publication.
func ProjectReplayDeliveryRoute(route events.DeliveryRoute, originalID string) (events.DeliveryRoute, error) {
	initial := route.Initialization
	if !initial.ConstructionTarget().MaterializingEntity() {
		return route, nil
	}
	if err := initial.ValidatePublication(route.AgentIdentity.RunID, originalID); err != nil {
		return events.DeliveryRoute{}, err
	}
	if err := initial.ValidateRoute(route); err != nil {
		return events.DeliveryRoute{}, err
	}
	target := initial.ConstructionTarget()
	existing, err := events.NewExistingEntityTarget(target.Route())
	if err != nil {
		return events.DeliveryRoute{}, err
	}
	existing, err = existing.WithLife(target.Life())
	if err != nil {
		return events.DeliveryRoute{}, err
	}
	route.Initialization, err = events.AdmitStoredFlowReceiverInitialization(
		route.AgentIdentity.RunID, initial.CreatingEventID(), existing, initial.ReceiverRoute())
	if err != nil {
		return events.DeliveryRoute{}, err
	}
	if route.Target.MaterializingEntity() {
		route.Target = existing
	}
	return route, route.Initialization.ValidateRoute(route)
}

func (s ReplaySelection) ValidateEvent(replay events.Event) error {
	original := s.original
	targets := make([]events.RouteIdentity, 0, len(s.routes))
	for _, route := range s.routes {
		targets = append(targets, route.Target.Route())
	}
	envelope := events.EnvelopeForTargetSet(original.Envelope(), targets)
	if s.Empty() || replay.AdmissionClass() != events.EventAdmissionReplay || replay.ID() == "" || replay.ID() == original.ID() || replay.ParentEventID() != original.ID() ||
		replay.RunID() != original.RunID() || replay.Type() != original.Type() || !replay.Producer().Equal(original.Producer()) ||
		replay.RoutingSource() != original.RoutingSource() || replay.TaskID() != original.TaskID() ||
		replay.ChainDepth() != original.ChainDepth()+1 || replay.ExecutionMode() != original.ExecutionMode() ||
		!reflect.DeepEqual(replay.NormalizedEnvelope(), envelope) ||
		!bytes.Equal(replay.Payload(), original.Payload()) {
		return fmt.Errorf("replay publication differs from its selected original event")
	}
	return nil
}

// ValidateRecorded compares the selection with the native prepared-event owner,
// not current descriptors or subscriptions. All route-owned facts must match.
func (s ReplaySelection) ValidateRecorded(original events.Event, routes []events.DeliveryRoute) error {
	if s.Empty() {
		return fmt.Errorf("replay requires original delivery evidence")
	}
	want, err := events.IntegrityProjection(s.original)
	if err != nil {
		return err
	}
	actual, err := events.IntegrityProjection(original)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(want, actual) {
		return fmt.Errorf("replay original event differs from its native record")
	}
	return s.validateRoutes(routes, false)
}

// ValidatePublicationRoutes checks the new replay's routes, which depend on
// the original construction without being allowed to create the receiver again.
func (s ReplaySelection) ValidatePublicationRoutes(routes []events.DeliveryRoute) error {
	if len(routes) != len(s.routes) {
		return fmt.Errorf("replay publication changed its selected routes")
	}
	return s.validateRoutes(routes, true)
}

func (s ReplaySelection) validateRoutes(routes []events.DeliveryRoute, projected bool) error {
	routes = events.NormalizeDeliveryRoutes(routes)
	for _, selected := range s.routes {
		identity, err := selected.Identity()
		if err != nil {
			return err
		}
		deliveryID, err := runtimedelivery.DeliveryID(s.original.ID(), selected)
		if err != nil || s.deliveries[identity].DeliveryID != deliveryID {
			return fmt.Errorf("replay source delivery identity differs from its native route")
		}
		if projected {
			selected, err = ProjectReplayDeliveryRoute(selected, s.original.ID())
			if err != nil {
				return err
			}
		}
		matches := 0
		for _, recorded := range routes {
			if reflect.DeepEqual(selected, recorded) {
				matches++
			}
		}
		if matches != 1 {
			if projected {
				return fmt.Errorf("replay publication differs from its exact projected delivery route")
			}
			return fmt.Errorf("replay selection is not an exact original delivery route")
		}
	}
	return nil
}
