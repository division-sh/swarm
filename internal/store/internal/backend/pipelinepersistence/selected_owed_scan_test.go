package pipelinepersistence

import (
	"context"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/google/uuid"
)

func TestSelectedOwedScanAdvancesPastExcludedDecisionPage(t *testing.T) {
	run, owed := uuid.NewString(), uuid.NewString()
	request := pipelineobligation.SelectedOwedScanRequest(run, []string{owed}).WithExecutionPosture(executionposture.Live)
	state := &pipelineScanState{request: request}
	page := make([]pipelineCandidate, pipelineCandidatePageSize+1)
	for i := range page {
		page[i] = pipelineCandidate{eventID: uuid.NewString(), runID: run, insertionSequence: int64(i + 1), executionMode: executionmode.Live}
	}
	page[len(page)-1].eventID = owed
	var attempted []string
	backend := pipelineBatchBackend{
		boundary: func(_ context.Context, query pipelineobligation.ClaimQuery) (*pipelineCandidate, error) {
			if query.Purpose != pipelineobligation.PurposeDecisionRoute {
				return nil, nil
			}
			return &page[len(page)-1], nil
		},
		candidates: func(_ context.Context, _ pipelineobligation.ClaimQuery, _, _ *pipelineCandidate, examined map[int64]struct{}, limit int) ([]pipelineCandidate, error) {
			out := make([]pipelineCandidate, 0, limit)
			for _, candidate := range page {
				if _, seen := examined[candidate.insertionSequence]; !seen && len(out) < limit {
					out = append(out, candidate)
				}
			}
			return out, nil
		},
		parked:  func(context.Context, string) (bool, error) { return false, nil },
		reserve: func(string) (func(), bool) { return func() {}, true },
		claim: func(_ context.Context, id string, _ pipelineobligation.Purpose) (pipelineobligation.Claim, error) {
			attempted = append(attempted, id)
			return pipelineobligation.Claim{}, pipelineobligation.ErrIneligible
		},
	}
	first, err := claimPipelineBatch(t.Context(), state, pipelineCandidatePageSize, backend)
	if err != nil || first.Examined != pipelineCandidatePageSize || first.Exhausted || len(attempted) != 0 {
		t.Fatalf("excluded page was not traversed without claims: %+v %v, attempts=%v", first, err, attempted)
	}
	next, err := claimPipelineBatch(t.Context(), state, pipelineCandidatePageSize, backend)
	if err != nil || next.Examined != 1 || !next.Exhausted || len(attempted) != 1 || attempted[0] != owed {
		t.Fatalf("scan did not reach later owed work and exhaust: %+v %v, attempts=%v", next, err, attempted)
	}
}
