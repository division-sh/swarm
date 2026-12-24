package bus

import (
	"context"
	"errors"

	"github.com/division-sh/swarm/internal/events"
)

// LoadActivityReplayResult reads the canonical prepared event without
// replanning its delivery or granting permission to publish it.
func (eb *EventBus) LoadActivityReplayResult(ctx context.Context, runID, eventID string) (events.Event, bool, error) {
	var empty events.Event
	if eb == nil || eb.durable.PreparedEvents == nil {
		return empty, false, errors.New("activity result replay requires its native publication reader")
	}
	prepared, found, err := loadValidatedPreparedPublishEvent(ctx, eb.durable.PreparedEvents, eventID)
	if err != nil || !found {
		return empty, false, err
	}
	event := prepared.Event.Event()
	if event.RunID() != runID {
		return empty, false, errors.New("activity result replay belongs to another run")
	}
	return event, true, nil
}
