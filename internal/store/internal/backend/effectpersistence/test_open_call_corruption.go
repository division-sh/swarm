package effectpersistence

import (
	"context"
	"database/sql"
	"fmt"
)

const openCallFrameCorruption = `
	WHERE operation_id IN (SELECT operation_id FROM runtime_external_effect_attempts WHERE state IN ('launched','response_observed'))`

func (s *EffectPostgresOwner) CorruptOpenCallFrameForTest(ctx context.Context) error {
	result, err := s.backend.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET agent_frame_bytes='\x00'::bytea`+openCallFrameCorruption)
	return requireOneCorruptedOpenCall(result, err)
}

func (s *EffectSQLiteOwner) CorruptOpenCallFrameForTest(ctx context.Context) error {
	result, err := s.backend.ExecContext(ctx, `UPDATE runtime_external_effect_operations SET agent_frame_bytes=x'00'`+openCallFrameCorruption)
	return requireOneCorruptedOpenCall(result, err)
}

// The open call of this run names another receiver than its agent.
func (s *EffectPostgresOwner) CorruptOpenCallReceiverForTest(ctx context.Context, runID string) error {
	result, err := s.backend.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET origin_subscriber_id='another-agent'
		WHERE state IN ('authorized','launched','response_observed') AND operation_id IN (SELECT operation_id FROM runtime_external_effect_operations WHERE agent_run_id=$1::uuid)`, runID)
	return requireOneCorruptedOpenCall(result, err)
}

func (s *EffectSQLiteOwner) CorruptOpenCallReceiverForTest(ctx context.Context, runID string) error {
	result, err := s.backend.ExecContext(ctx, `UPDATE runtime_external_effect_attempts SET origin_subscriber_id='another-agent'
		WHERE state IN ('authorized','launched','response_observed') AND operation_id IN (SELECT operation_id FROM runtime_external_effect_operations WHERE agent_run_id=?)`, runID)
	return requireOneCorruptedOpenCall(result, err)
}

func requireOneCorruptedOpenCall(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	if changed, err := result.RowsAffected(); err != nil || changed != 1 {
		return fmt.Errorf("corrupted open calls=%d, want 1: %w", changed, err)
	}
	return nil
}
