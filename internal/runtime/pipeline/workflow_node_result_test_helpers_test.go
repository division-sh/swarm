package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

// captureServerLog returns what the server's own log gets until the test ends.
func captureServerLog(t *testing.T) func() string {
	t.Helper()
	var mu sync.Mutex
	var written strings.Builder
	previous := log.Writer()
	log.SetOutput(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return written.Write(p)
	}))
	t.Cleanup(func() { log.SetOutput(previous) })
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		return written.String()
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func (pc *PipelineCoordinator) executeNodeHandlerPlan(ctx context.Context, node identity.ExecutableNode, evt events.Event) bool {
	handled, _ := pc.executeNodeHandlerPlanResult(ctx, node, evt)
	return handled
}

func (pc *PipelineCoordinator) executeNodeHandlerPlanResult(ctx context.Context, node identity.ExecutableNode, evt events.Event) (bool, error) {
	handled, _, err := pc.executeNodeHandlerPlanResultWithEmissionPlan(ctx, node, evt, nil)
	return handled, err
}

func (pc *PipelineCoordinator) dispatchWorkflowNodeEventResult(ctx context.Context, evt events.Event) (bool, error) {
	handled, outcome, err := pc.dispatchWorkflowNodeEventResultWithEmissionPlan(ctx, evt, nil)
	if released, open := outcome.RetryRelease(); open {
		err = errors.Join(err, fmt.Errorf("%s: %w", released.ReasonCode(), runtimefailures.FromEnvelope(*released.Failure())))
	}
	return handled, err
}
