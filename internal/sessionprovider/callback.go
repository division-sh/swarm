package sessionprovider

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/sessioncapture"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow"
)

type callbackFailure = sessioncapture.CallbackFailure

var errIncomingAdmissionPending = errors.New("WhatsApp incoming account admission is pending")

// callbackGuard catches inside the SDK's success-status handler. The SDK's
// outer panic recovery does not change its successful return value.
type callbackGuard struct {
	mu           sync.Mutex
	connectionID string
	occurrenceID string
	ctx          context.Context
	handle       func(context.Context, any) error
	record       func(context.Context, callbackFailure) error
	fenced       bool
	failure      error
	inFlight     int
	drained      chan struct{}
	waiting      context.Context // ends when the open callbacks are joined
	endWaiting   context.CancelFunc
}

func newCallbackGuard(ctx context.Context, connectionID, occurrenceID string,
	handle func(context.Context, any) error, record func(context.Context, callbackFailure) error,
) (*callbackGuard, error) {
	if ctx == nil || uuid.Validate(connectionID) != nil || uuid.Validate(occurrenceID) != nil || handle == nil || record == nil {
		return nil, fmt.Errorf("WhatsApp callback requires exact connection/occurrence and handler/failure owners")
	}
	waiting, endWaiting := context.WithCancel(ctx)
	return &callbackGuard{ctx: ctx, connectionID: connectionID, occurrenceID: occurrenceID,
		handle: handle, record: record, drained: make(chan struct{}), waiting: waiting, endWaiting: endWaiting}, nil
}

func (g *callbackGuard) install(client *whatsmeow.Client) (uint32, error) {
	if client == nil {
		return 0, fmt.Errorf("WhatsApp callback requires its owned SDK client")
	}
	return client.AddEventHandlerWithSuccessStatus(g.receive), nil
}

func (g *callbackGuard) receive(event any) (success bool) {
	g.mu.Lock()
	if g.fenced || g.ctx.Err() != nil {
		g.mu.Unlock()
		return false
	}
	g.inFlight++
	g.mu.Unlock()
	defer g.release()
	defer func() {
		if recover() != nil {
			// Panic payloads can contain private messages or provider state.
			g.fail("crash", errors.New("WhatsApp callback panicked"))
			success = false
		}
	}()
	if err := g.handle(g.ctx, event); err != nil {
		switch {
		case runtimefailures.OnlyBranches(err, func(branch error) bool { return branch == errIncomingAdmissionPending }):
			return false
		case runtimefailures.OnlyBranches(err, func(branch error) bool { return branch == errIncomingUnsupported }):
			diaglog.ProcessLog(diaglog.LevelWarn, "whatsapp", "unsupported incoming content discarded", "disposition", "discarded")
		default:
			diaglog.ProcessLog(diaglog.LevelError, "whatsapp", "incoming callback failed",
				"sender_phone_read", errors.Is(err, errSenderPhoneRead),
				"unsupported", errors.Is(err, errIncomingUnsupported), "malformed", errors.Is(err, errIncomingMalformed),
				"scope_changed", errors.Is(err, errCaptureScopeChanged), "account_invalid", errors.Is(err, errSessionAccount),
				"occurrence_fenced", errors.Is(err, errClientOccurrenceFenced), "runtime_unavailable", errors.Is(err, errRuntimeConnection),
				"cancelled", errors.Is(err, context.Canceled), "deadline", errors.Is(err, context.DeadlineExceeded))
			g.fail("capture_failed", err)
			return false
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.fenced && g.ctx.Err() == nil
}

func (g *callbackGuard) fail(reason string, cause error) {
	g.fence()
	g.mu.Lock()
	g.failure = errors.Join(g.failure, cause)
	g.mu.Unlock()
	if err := g.recordFailure(callbackFailure{
		ConnectionID: g.connectionID, OccurrenceID: g.occurrenceID, Reason: reason,
	}); err != nil {
		g.mu.Lock()
		g.failure = errors.Join(g.failure, err)
		g.mu.Unlock()
	}
}

func (g *callbackGuard) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inFlight--
	if g.fenced && g.inFlight == 0 {
		close(g.drained)
	}
}

func (g *callbackGuard) fence() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.fenced {
		return
	}
	g.fenced = true
	if g.inFlight == 0 {
		close(g.drained)
	}
}

// The callback lease includes both capture and failure evidence. Cancellation
// refuses new callbacks but is not proof that an admitted callback has finished.
func (g *callbackGuard) join(ctx context.Context) error {
	g.fence()
	g.endWaiting()
	select {
	case <-g.drained:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("join WhatsApp callback: %w", context.Cause(ctx))
	}
}

func (g *callbackGuard) recordFailure(failure callbackFailure) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("WhatsApp callback failure recorder panicked")
		}
	}()
	return g.record(context.WithoutCancel(g.ctx), failure)
}

func (g *callbackGuard) currentFailure() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failure
}
