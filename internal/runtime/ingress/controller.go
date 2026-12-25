package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/google/uuid"
)

const (
	StatusRunning Status = "running"
	StatusPaused  Status = "paused"
)

var (
	ErrAlreadyPaused       = errors.New("runtime ingress already paused")
	ErrNotPaused           = errors.New("runtime ingress is not paused")
	ErrStateNotInitialized = errors.New("runtime ingress state is not initialized")
)

type Status string

type State struct {
	Status            Status
	Reason            string
	ControlledBy      string
	TransitionEventID string
	UpdatedAt         time.Time
}

type TransitionRequest struct {
	Reason       string
	ControlledBy string
	Now          time.Time
	LastFailure  *runtimefailures.Envelope
}

type TransitionResult struct {
	Status          Status
	TransitionID    string
	ReleasedCount   int
	RestartRequired bool
}

type Store interface {
	EnsureRuntimeIngressState(context.Context, time.Time) (State, error)
	LoadRuntimeIngressState(context.Context) (State, error)
	TransitionRuntimeIngressState(context.Context, Status, string, string, time.Time) (State, bool, error)
	SetRuntimeIngressTransitionEvent(context.Context, Status, string, time.Time) (bool, error)
}

type EventPublisher interface {
	Publish(context.Context, events.Event) error
	PreflightRuntimeIngressQueue(context.Context) error
	ReleaseRuntimeIngressQueue(context.Context, int) (runtimepipelineobligation.SweepResult, error)
}

// RestartHold is shared by the runtimes of one serve process. Only a new
// process may clear a hold, even if the durable pause has been lifted.
type RestartHold struct {
	bootMu   sync.Mutex
	booted   bool
	required atomic.Bool
}

type Options struct {
	RestartHold      *RestartHold
	Now              func() time.Time
	ReleaseLimit     int
	ExecutionPosture executionposture.Posture
}

type Controller struct {
	// A paused boot never starts recovery, and a safety pause stops the manager.
	// Neither can be repaired by changing the durable ingress state alone.
	restartHold  *RestartHold
	mu           sync.Mutex
	store        Store
	publisher    EventPublisher
	now          func() time.Time
	releaseLimit int
	posture      executionposture.Posture
	memory       State
	memoryInit   bool
}

func NewController(store Store, publisher EventPublisher, opts Options) *Controller {
	now := opts.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	limit := opts.ReleaseLimit
	if limit <= 0 {
		limit = 200
	}
	hold := opts.RestartHold
	if hold == nil {
		hold = &RestartHold{}
	}
	return &Controller{
		restartHold:  hold,
		store:        store,
		publisher:    publisher,
		now:          now,
		releaseLimit: limit,
		posture:      opts.ExecutionPosture,
	}
}

func (c *Controller) SyncState(ctx context.Context) error {
	state, err := c.ensureState(ctx, c.currentTime())
	if err != nil {
		return err
	}
	// A replacement runtime also observes an ordinary pause, but only
	// the initial boot can turn that observation into a restart requirement.
	hold := c.restartHold
	hold.bootMu.Lock()
	if !hold.booted && state.Status == StatusPaused {
		hold.required.Store(true)
	}
	hold.booted = true
	hold.bootMu.Unlock()
	syncRuntimeBus(state.Status)
	return nil
}

func (c *Controller) RestartRequired() bool {
	return c != nil && c.restartHold != nil && c.restartHold.required.Load()
}

func (c *Controller) PauseStatus(ctx context.Context) (string, bool, error) {
	state, err := c.ensureState(ctx, c.currentTime())
	if err != nil {
		return "", false, err
	}
	if state.Status != StatusPaused {
		return "", c.RestartRequired(), nil
	}
	switch state.Reason {
	case "authentication_intervention_required", "provider_credit_intervention_required", "operator_request":
		return state.Reason, c.RestartRequired(), nil
	default:
		return "paused", c.RestartRequired(), nil
	}
}

func PauseNotice(reason string, restartRequired bool) string {
	switch reason {
	case "authentication_intervention_required":
		reason = "a provider rejected a key"
	case "provider_credit_intervention_required":
		reason = "a provider's credit is used up"
	case "operator_request":
		reason = "paused by an operator"
	default:
		reason = "reason unavailable"
	}
	notice := "Swarm is paused: " + reason + ". New messages are stored, and no work is started. To go on: swarm control continue --all"
	if restartRequired {
		notice += ", then restart Swarm"
	}
	return notice + "."
}

func (c *Controller) Pause(ctx context.Context, req TransitionRequest) (TransitionResult, error) {
	return c.transition(ctx, StatusPaused, req, ErrAlreadyPaused)
}

func (c *Controller) Resume(ctx context.Context, req TransitionRequest) (TransitionResult, error) {
	return c.transition(ctx, StatusRunning, req, ErrNotPaused)
}

// SafetyPause is used by internal safety triggers such as auth breakers. It
// consumes the same owner but intentionally does not expose public API
// idempotency/resource-state semantics.
func (c *Controller) SafetyPause(ctx context.Context, req TransitionRequest) (TransitionResult, error) {
	if c != nil {
		c.restartHold.required.Store(true)
	}
	return c.transition(ctx, StatusPaused, req, nil)
}

func (c *Controller) QueueableIngressPaused(ctx context.Context) (bool, error) {
	state, err := c.ensureState(ctx, c.currentTime())
	if err != nil {
		return false, err
	}
	syncRuntimeBus(state.Status)
	return state.Status == StatusPaused || c.RestartRequired(), nil
}

func (c *Controller) RequestResponseIngressPaused(ctx context.Context) (bool, error) {
	return c.QueueableIngressPaused(ctx)
}

func (c *Controller) AdmitQueueableIngress(ctx context.Context, _ string) error {
	_, err := c.ensureState(ctx, c.currentTime())
	return err
}

func (c *Controller) transition(ctx context.Context, target Status, req TransitionRequest, alreadyErr error) (TransitionResult, error) {
	if c == nil {
		return TransitionResult{}, fmt.Errorf("runtime ingress controller is required")
	}
	now := req.Now
	if now.IsZero() {
		now = c.currentTime()
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "operator_request"
	}
	controlledBy := strings.TrimSpace(req.ControlledBy)
	if controlledBy == "" {
		controlledBy = "api.v1"
	}
	if target == StatusRunning && c.publisher != nil {
		if err := c.publisher.PreflightRuntimeIngressQueue(ctx); err != nil {
			return TransitionResult{}, err
		}
	}
	state, changed, err := c.transitionState(ctx, target, reason, controlledBy, now)
	if err != nil {
		return TransitionResult{}, err
	}
	syncRuntimeBus(state.Status)
	result := TransitionResult{Status: state.Status, TransitionID: state.TransitionEventID, RestartRequired: target == StatusRunning && c.RestartRequired()}
	if !changed {
		if alreadyErr != nil {
			return result, alreadyErr
		}
		return result, nil
	}
	// Once the owner state has committed, callers must see the transition as
	// successful so API idempotency can record and replay the completed write.
	eventID, err := c.publishTransitionEvent(ctx, target, reason, controlledBy, req.LastFailure, now)
	if err != nil {
		return result, nil
	}
	result.TransitionID = eventID
	if eventID != "" {
		_, _ = c.setTransitionEvent(ctx, target, eventID, state.UpdatedAt)
	}
	if target == StatusRunning && !result.RestartRequired {
		released, err := c.releaseQueued(ctx)
		if err != nil {
			result.ReleasedCount = released
			return result, nil
		}
		result.ReleasedCount = released
	}
	return result, nil
}

func (c *Controller) transitionState(ctx context.Context, target Status, reason, controlledBy string, now time.Time) (State, bool, error) {
	if c.store != nil {
		return c.store.TransitionRuntimeIngressState(ctx, target, reason, controlledBy, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.memoryInit {
		c.memory = State{Status: StatusRunning, ControlledBy: "runtime", UpdatedAt: now}
		c.memoryInit = true
	}
	if c.memory.Status == target {
		return c.memory, false, nil
	}
	c.memory.Status = target
	c.memory.Reason = reason
	c.memory.ControlledBy = controlledBy
	c.memory.TransitionEventID = ""
	c.memory.UpdatedAt = now
	return c.memory, true, nil
}

func (c *Controller) ensureState(ctx context.Context, now time.Time) (State, error) {
	if c == nil {
		return State{Status: StatusRunning}, nil
	}
	if c.store != nil {
		state, err := c.store.LoadRuntimeIngressState(ctx)
		if err == nil {
			return state, nil
		}
		if !errors.Is(err, ErrStateNotInitialized) {
			return State{}, err
		}
		return c.store.EnsureRuntimeIngressState(ctx, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.memoryInit {
		status := StatusRunning
		if runtimebus.RuntimeIngressPaused() {
			status = StatusPaused
		}
		c.memory = State{Status: status, ControlledBy: "runtime", UpdatedAt: now}
		c.memoryInit = true
	}
	return c.memory, nil
}

func (c *Controller) setTransitionEvent(ctx context.Context, target Status, eventID string, now time.Time) (bool, error) {
	if strings.TrimSpace(eventID) == "" {
		return false, nil
	}
	if c.store != nil {
		return c.store.SetRuntimeIngressTransitionEvent(ctx, target, eventID, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.memory.Status != target || !c.memory.UpdatedAt.Equal(now) {
		return false, nil
	}
	c.memory.TransitionEventID = strings.TrimSpace(eventID)
	c.memory.UpdatedAt = now
	return true, nil
}

func (c *Controller) publishTransitionEvent(ctx context.Context, target Status, reason, controlledBy string, lastFailure *runtimefailures.Envelope, now time.Time) (string, error) {
	if c == nil || !c.posture.Valid() {
		return "", fmt.Errorf("runtime ingress execution posture is invalid")
	}
	if c.publisher == nil {
		return "", nil
	}
	eventType := events.EventType("platform.paused")
	payload := map[string]any{
		"reason":    reason,
		"paused_by": controlledBy,
		"timestamp": now.Format(time.RFC3339Nano),
	}
	if lastFailure != nil {
		if err := runtimefailures.ValidateEnvelope(*lastFailure); err != nil {
			return "", fmt.Errorf("publish runtime pause failure: %w", err)
		}
		payload["last_failure"] = *lastFailure
	}
	if target == StatusRunning {
		eventType = events.EventType("platform.resumed")
		payload = map[string]any{
			"reason":     reason,
			"resumed_by": controlledBy,
			"timestamp":  now.Format(time.RFC3339Nano),
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	eventID := uuid.NewString()
	facts := events.EventFacts{
		ID: eventID, Type: eventType, Producer: events.ProducerClaim{Type: events.EventProducerPlatform, ID: "runtime"},
		Payload: raw, RoutingSource: events.NewPlatformControlRoutingSource(), CreatedAt: now, ExecutionMode: c.posture.RootMode(),
	}
	var evt events.Event
	if inbound, ok := runtimecorrelation.InboundEventFromContext(ctx); ok {
		evt, err = events.NewCausalRuntimeControlEvent(events.CausalRuntimeEventInput{Facts: facts, Lineage: events.LineageFromEvent(inbound)})
	} else {
		evt, err = events.NewStandaloneRuntimeControlEvent(events.StandaloneRuntimeEventInput{Facts: facts})
	}
	if err != nil {
		return "", err
	}
	if err := c.publisher.Publish(ctx, evt); err != nil {
		return "", err
	}
	return eventID, nil
}

func (c *Controller) releaseQueued(ctx context.Context) (int, error) {
	if c == nil || c.publisher == nil {
		return 0, nil
	}
	total := 0
	for {
		result, err := c.publisher.ReleaseRuntimeIngressQueue(ctx, c.releaseLimit)
		total += result.Settled
		if err != nil {
			return total, err
		}
		if result.Exhausted || result.Blocked {
			return total, nil
		}
	}
}

func (c *Controller) currentTime() time.Time {
	if c == nil || c.now == nil {
		return time.Now().UTC()
	}
	return c.now().UTC()
}

func syncRuntimeBus(status Status) {
	switch status {
	case StatusPaused:
		runtimebus.PauseRuntimeIngress()
	default:
		runtimebus.ResumeRuntimeIngress()
	}
}
