package runtimepersistence

import (
	"context"
	"database/sql"
)

type SelectedExecutionStorage struct {
	State, RunStatus            string
	Occurrences                 int
	ExecutionID, TerminalAt     string
	Generation, FenceGeneration uint64
	LeaseAbsent                 bool
}

func ReadSelectedExecutionStorageForTest(ctx context.Context, selected any, runID string) (SelectedExecutionStorage, error) {
	var out SelectedExecutionStorage
	if err := validateSelectedForkStorageIdentity(runID); err != nil {
		return out, err
	}
	if err := validateChannelObservationOwner(selected); err != nil {
		return out, err
	}
	err := readServedDeliveryObservation(ctx, selected, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `SELECT e.state,r.status,(SELECT COUNT(*) FROM run_fork_selected_contract_runtime_executions WHERE fork_run_id=$1),
		e.execution_id,COALESCE(CAST(e.terminal_at AS TEXT),''),e.generation,e.fence_generation,e.lease_expires_at IS NULL
		FROM run_fork_selected_contract_runtime_executions e JOIN runs r ON r.run_id=e.fork_run_id WHERE r.run_id=$1`, runID).
			Scan(&out.State, &out.RunStatus, &out.Occurrences, &out.ExecutionID, &out.TerminalAt, &out.Generation, &out.FenceGeneration, &out.LeaseAbsent)
	})
	if err != nil {
		return SelectedExecutionStorage{}, err
	}
	return out, nil
}
