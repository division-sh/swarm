package pipelinepersistence

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/lib/pq"
)

func TestSelectedForkRepeatRejectsUnsealedOutcomes(t *testing.T) {
	conflict := &pq.Error{Code: "40001"}
	for name, cause := range map[string]error{
		"unsealed_conflict_or_commit_error": conflict,
		"conflict_with_cleanup_failure":     errors.Join(conflict, errors.New("session cleanup failed")),
		"cancellation":                      context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			_, err := repeatSelectedForkPostgresCommit(context.Background(), nil, nil, func(context.Context) mutationprotocol.Result[bus.CommittedSelectedForkEvent] {
				calls++
				return mutationprotocol.Reject[bus.CommittedSelectedForkEvent](cause)
			})
			if err != cause || calls != 1 {
				t.Fatalf("unsealed result entered repeat: calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestSelectedForkRepeatBackoffReturnsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- waitSelectedForkRepeat(ctx, time.Hour) }()
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("repeat wait lost cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("repeat wait did not terminate on cancellation")
	}
}
