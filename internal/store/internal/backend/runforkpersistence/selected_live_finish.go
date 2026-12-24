package runforkpersistence

import (
	"context"
	"database/sql"
	"errors"

	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
)

// FinishActivatedSelectedFork transfers the selected executor only after its
// initial owed work has settled. The immutable activation result is not changed.
func (s *RunForkPostgresOwner) FinishActivatedSelectedFork(ctx context.Context, authority effects.Authority, grant startupownership.GenerationGrant, cut runfork.SelectedLiveOwedCut, source semanticview.Source) (bool, error) {
	if s == nil || s.backend == nil || grant == nil {
		return false, errors.New("final selected handoff requires its postgres owner and ordinary grant")
	}
	if err := s.requireRunForkSelectedContractExecutionAccess(); err != nil {
		return false, err
	}
	evidence, err := grant.Evidence()
	if err != nil {
		return false, err
	}
	result := mutationprotocol.RunPostgresWithOptions(ctx, s.backend, &sql.TxOptions{Isolation: sql.LevelReadCommitted},
		mutationprotocol.Story, mutationprotocol.Ordinary, nil, s.candidates,
		func(txctx context.Context, attempt *mutationprotocol.Attempt) (struct{}, error) {
			return struct{}{}, attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
				return finishSelectedLiveHandoffTx(txctx, tx, attempt, authority, evidence, grant,
					s.EffectPostgresOwner, s.PipelinePostgresOwner.ReadWorkflowTimerActivationTx, cut,
					postgresDeliveryAdapter, s.RunLifecyclePostgresOwner, false)
			})
		})
	return result.Acknowledged(), classifyRunForkNativeResult(result)
}

func (s *RunForkSQLiteOwner) FinishActivatedSelectedFork(ctx context.Context, authority effects.Authority, grant startupownership.GenerationGrant, cut runfork.SelectedLiveOwedCut, source semanticview.Source) (bool, error) {
	if s == nil || s.backend == nil || grant == nil {
		return false, errors.New("final selected handoff requires its sqlite owner and ordinary grant")
	}
	if err := s.requireCurrentSchema(); err != nil {
		return false, err
	}
	if err := s.requireRunForkSelectedContractExecutionAccess(); err != nil {
		return false, err
	}
	evidence, err := grant.Evidence()
	if err != nil {
		return false, err
	}
	result := mutationprotocol.RunSQLite(ctx, s.backend, "finish activated selected fork", mutationprotocol.Story,
		mutationprotocol.Ordinary, nil, s.candidates,
		func(txctx context.Context, attempt *mutationprotocol.Attempt) (struct{}, error) {
			return struct{}{}, attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
				return finishSelectedLiveHandoffTx(txctx, tx, attempt, authority, evidence, grant,
					s.EffectSQLiteOwner, s.PipelineSQLiteOwner.ReadWorkflowTimerActivationTx, cut,
					sqliteDeliveryAdapter, s.RunLifecycleSQLiteOwner, true)
			})
		})
	return result.Acknowledged(), classifyRunForkNativeResult(result)
}
