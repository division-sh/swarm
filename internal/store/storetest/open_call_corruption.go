package storetest

import (
	"context"
	"testing"

	private "github.com/division-sh/swarm/internal/store/internal/runtimepersistence"
)

// CorruptOpenCallFrame makes the record of the store's only open call unreadable.
func CorruptOpenCallFrame(t testing.TB, ctx context.Context, selected any) {
	t.Helper()
	if err := private.CorruptOpenCallFrameForTest(ctx, selected); err != nil {
		t.Fatal(err)
	}
}

// CorruptOpenCallReceiver makes the run's only open call name another receiver.
func CorruptOpenCallReceiver(t testing.TB, ctx context.Context, selected any, runID string) {
	t.Helper()
	if err := private.CorruptOpenCallReceiverForTest(ctx, selected, runID); err != nil {
		t.Fatal(err)
	}
}
