package pipelinepersistence

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
)

// SelectedPublicationCutForTest decorates the fixture's existing writer binding
// before serving. It lends neither a transaction nor a mutation callback.
type SelectedPublicationCutForTest struct {
	writer           SelectedForkCommitTxOwner
	fixture          context.Context
	hold             bool
	started, release chan struct{}
	releaseOnce      sync.Once
	mu               sync.Mutex
	first            string
	entries          []time.Time
}

func (s *PipelinePostgresOwner) ObserveSelectedPublicationCutForTest(ctx context.Context, hold bool) (*SelectedPublicationCutForTest, error) {
	if s == nil || s.selectedFork == nil || ctx == nil {
		return nil, errors.New("selected publication cut requires the fixture's bound native writer")
	}
	if _, decorated := s.selectedFork.(*SelectedPublicationCutForTest); decorated {
		return nil, errors.New("selected publication cut already installed on this fixture")
	}
	cut := &SelectedPublicationCutForTest{
		writer: s.selectedFork, fixture: ctx, hold: hold, started: make(chan struct{}), release: make(chan struct{}),
	}
	s.selectedFork = cut
	return cut, nil
}

func (c *SelectedPublicationCutForTest) Started() <-chan struct{} { return c.started }

func (c *SelectedPublicationCutForTest) Release() { c.releaseOnce.Do(func() { close(c.release) }) }

func (c *SelectedPublicationCutForTest) Entries() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Time(nil), c.entries...)
}

func (c *SelectedPublicationCutForTest) CommitSelectedForkTx(ctx context.Context, attempt *mutationprotocol.Attempt, request bus.CommitSelectedForkEventRequest) (bus.CommittedSelectedForkEvent, error) {
	c.mu.Lock()
	first := c.first == ""
	if first {
		c.first = request.Commit.Event.ID()
	}
	if c.first == request.Commit.Event.ID() {
		c.entries = append(c.entries, time.Now())
	}
	c.mu.Unlock()
	if first {
		close(c.started)
		if c.hold {
			select {
			case <-c.release:
			case <-c.fixture.Done():
				return bus.CommittedSelectedForkEvent{}, c.fixture.Err()
			}
		}
	}
	return c.writer.CommitSelectedForkTx(ctx, attempt, request)
}
