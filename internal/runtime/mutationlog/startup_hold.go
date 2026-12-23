package mutationlog

import (
	"context"
	"maps"
	"slices"
)

type startupHoldKey struct{}

const StartupHoldReason = "stored state disagrees with run history"

type StartupRunHolds struct{ ids map[string]struct{} }

func NewStartupRunHolds(ids []string) StartupRunHolds {
	if len(ids) == 0 {
		return StartupRunHolds{}
	}
	held := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		held[id] = struct{}{}
	}
	return StartupRunHolds{ids: held}
}

func (h StartupRunHolds) Contains(id string) bool {
	_, found := h.ids[id]
	return found
}

func (h StartupRunHolds) IDs() []string { return slices.Sorted(maps.Keys(h.ids)) }

// WithStartupHeldRuns propagates exact boot-local exclusions, not permission to
// read or mutate a run. Native ownership and lifecycle checks remain mandatory.
func WithStartupHeldRuns(ctx context.Context, held StartupRunHolds) context.Context {
	if len(held.ids) == 0 {
		return ctx
	}
	return context.WithValue(ctx, startupHoldKey{}, held)
}

func StartupHeldRuns(ctx context.Context) StartupRunHolds {
	held, _ := ctx.Value(startupHoldKey{}).(StartupRunHolds)
	return held
}

func StartupHeld(ctx context.Context, id string) bool {
	return StartupHeldRuns(ctx).Contains(id)
}
