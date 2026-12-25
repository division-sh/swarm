package runtimepersistence

import (
	"context"
	"fmt"
)

func CorruptOpenCallFrameForTest(ctx context.Context, selected any) error {
	switch owner := selected.(type) {
	case *PostgresStore:
		return owner.effectPostgresOwner.CorruptOpenCallFrameForTest(ctx)
	case *SQLiteRuntimeStore:
		return owner.effectSQLiteOwner.CorruptOpenCallFrameForTest(ctx)
	}
	return fmt.Errorf("open call corruption requires the original native selected owner, got %T", selected)
}

func CorruptOpenCallReceiverForTest(ctx context.Context, selected any, runID string) error {
	switch owner := selected.(type) {
	case *PostgresStore:
		return owner.effectPostgresOwner.CorruptOpenCallReceiverForTest(ctx, runID)
	case *SQLiteRuntimeStore:
		return owner.effectSQLiteOwner.CorruptOpenCallReceiverForTest(ctx, runID)
	}
	return fmt.Errorf("open call corruption requires the original native selected owner, got %T", selected)
}
