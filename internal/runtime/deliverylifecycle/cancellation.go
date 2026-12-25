package deliverylifecycle

import "fmt"

// CancellationReason describes authored intent; it is not settlement authority.
// Operational shutdown, supersession and context cancellation use their own owners.
type CancellationReason string

const (
	CancellationTerminate   CancellationReason = "terminate"
	CancellationTurnTimeout CancellationReason = "turn_timeout"
	// ReplayReplaced is a delivery disposition, never an authored turn intent.
	ReplayReplaced = "replay_replaced"
)

func ParseCancellationReason(raw string) (CancellationReason, error) {
	reason := CancellationReason(raw)
	switch reason {
	case CancellationTerminate, CancellationTurnTimeout:
		return reason, nil
	default:
		return "", fmt.Errorf("authored cancellation reason %q is invalid", raw)
	}
}

func validateCanceledReason(raw string, class SubscriberClass, retries int) error {
	if raw == ReplayReplaced {
		if class != SubscriberAgent || retries == 0 {
			return fmt.Errorf("a replay can replace only an agent retry")
		}
		return nil
	}
	_, err := ParseCancellationReason(raw)
	return err
}

// ValidateCanceledSnapshot is shared by live and immutable-history decoders.
// Intent alone is not a settled outcome; independent effect/session work can
// still block completion after the exact delivery owner acknowledges settlement.
func ValidateCanceledSnapshot(snapshot Snapshot) error {
	if snapshot.Status != StatusCanceled {
		return nil
	}
	if err := validateCanceledReason(snapshot.ReasonCode, snapshot.SubscriberClass, snapshot.RetryCount); err != nil {
		return err
	}
	if snapshot.Failure != nil || snapshot.SettledAt.IsZero() || !snapshot.NextEligibleAt.IsZero() ||
		snapshot.RetryScheduled || snapshot.ClaimReclaimable || !snapshot.ClaimExpiresAt.IsZero() {
		return fmt.Errorf("canceled delivery must be settled without failure, retry or open claim")
	}
	return nil
}
