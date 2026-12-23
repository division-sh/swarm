package pipelinepersistence

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
)

// selectedPublicationObserver keeps the writer within its native owner.
type selectedPublicationObserver struct {
	writer  SelectedForkCommitTxOwner
	fixture context.Context
	started chan<- struct{}
	release <-chan struct{}
	entries chan<- time.Time
	mu      sync.Mutex
	first   string
}

// ObserveSelectedPublicationCutForTest installs the observer before serving.
// The fixture can only observe entry and release its first-attempt hold.
func (s *PipelinePostgresOwner) ObserveSelectedPublicationCutForTest(ctx context.Context, started chan<- struct{}, release <-chan struct{}, entries chan<- time.Time) error {
	if s == nil || s.selectedFork == nil || ctx == nil || started == nil || release == nil || cap(entries) < 3 {
		return errors.New("selected publication cut requires the fixture's bound native writer and bounded observation")
	}
	if _, decorated := s.selectedFork.(*selectedPublicationObserver); decorated {
		return errors.New("selected publication cut already installed on this fixture")
	}
	s.selectedFork = &selectedPublicationObserver{
		writer: s.selectedFork, fixture: ctx, started: started, release: release, entries: entries,
	}
	return nil
}

func (c *selectedPublicationObserver) CommitSelectedForkTx(ctx context.Context, attempt *mutationprotocol.Attempt, request bus.CommitSelectedForkEventRequest) (bus.CommittedSelectedForkEvent, error) {
	c.mu.Lock()
	first := c.first == ""
	if first {
		c.first = request.Commit.Event.ID()
	}
	if c.first == request.Commit.Event.ID() {
		select {
		case c.entries <- time.Now():
		default: // Three entries already falsify the fixture's two-attempt invariant.
		}
	}
	c.mu.Unlock()
	if first {
		close(c.started)
		select {
		case <-c.release:
		case <-c.fixture.Done():
			return bus.CommittedSelectedForkEvent{}, c.fixture.Err()
		}
	}
	return c.writer.CommitSelectedForkTx(ctx, attempt, request)
}
