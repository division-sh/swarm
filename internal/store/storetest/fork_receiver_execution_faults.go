package storetest

import (
	"context"

	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	private "github.com/division-sh/swarm/internal/store/internal/runtimepersistence"
)

func InstallActiveForkReceiverHeaderDoneFault(ctx context.Context, selected any, runID, entityID string) error {
	return private.InstallActiveForkReceiverHeaderDoneFaultForTest(ctx, selected, runID, entityID)
}

func ExpireExactDeliveryClaimFault(ctx context.Context, selected any, claim deliverylifecycle.Claim) error {
	return private.ExpireExactDeliveryClaimFaultForTest(ctx, selected, claim)
}

// SetContinuationScanColumnUnavailable toggles only the native scan fault on
// the original fixture store. It does not expose a SQL handle to the caller.
func SetContinuationScanColumnUnavailable(ctx context.Context, selected any, unavailable bool) error {
	return private.SetContinuationScanColumnUnavailableForTest(ctx, selected, unavailable)
}
