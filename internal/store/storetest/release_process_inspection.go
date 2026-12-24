package storetest

import (
	"context"

	"github.com/division-sh/swarm/internal/store"
	"github.com/division-sh/swarm/internal/store/internal/backend/pipelinepersistence"
)

func SetAdoptionWriteFault(ctx context.Context, backend, location, delivery string, enabled bool) error {
	return pipelinepersistence.SetAdoptionWriteFaultForTest(ctx, backend, location, delivery, enabled)
}

func BlockStoppedNumericFeed(ctx context.Context, backend, location, run, feed string, cursor, total int) error {
	return pipelinepersistence.BlockStoppedNumericFeedForTest(ctx, backend, location, run, feed, cursor, total)
}

type ReleaseProcessReadOnlyInspection = store.ReadOnlyInspection

// The location belongs to the already-started release-process fixture. Opening
// this independent reader never bootstraps, activates, or recovers that process.
func OpenReleaseProcessReadOnlyInspection(backend, location string) (ReleaseProcessReadOnlyInspection, error) {
	return store.OpenReadOnlyInspection(backend, location)
}
