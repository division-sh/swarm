package pipelinepersistence

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
)

func TestRunnablePipelinePresenceValidatesHeldCandidateBeforeExclusion(t *testing.T) {
	ctx := mutationlog.WithStartupHeldRuns(t.Context(), mutationlog.NewStartupRunHolds([]string{"held"}))
	held := pipelineCandidate{runID: "held", createdAt: time.Unix(1, 0)}
	healthy := pipelineCandidate{runID: "healthy", createdAt: time.Unix(2, 0)}
	boundary := func(_ context.Context, query pipelineobligation.ClaimQuery) (*pipelineCandidate, error) {
		if query.Purpose == pipelineobligation.PurposeDecisionRoute {
			return nil, nil
		}
		return &healthy, nil
	}
	candidates := func(context.Context, pipelineobligation.ClaimQuery, *pipelineCandidate, *pipelineCandidate, map[int64]struct{}, int) ([]pipelineCandidate, error) {
		return []pipelineCandidate{held, healthy}, nil
	}
	integrityErr := errors.New("paused run lacks paused control")
	heldErr := integrityErr
	parked := func(_ context.Context, id string) (bool, error) {
		if id == held.runID {
			return false, heldErr
		}
		return false, nil
	}
	if _, err := runnablePipelinePresence(ctx, boundary, candidates, parked); err != integrityErr {
		t.Fatalf("held candidate hid the native error: %v", err)
	}
	heldErr = nil
	got, err := runnablePipelinePresence(ctx, boundary, candidates, parked)
	if err != nil || !got.ProcessingEligible || !got.OldestEligibleEvent.Equal(healthy.createdAt) {
		t.Fatalf("verified held candidate changed healthy presence: %+v, %v", got, err)
	}
}
