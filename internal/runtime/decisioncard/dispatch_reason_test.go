package decisioncard_test

import (
	"fmt"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/managedcredentials"
)

func TestDispatchReasonNamesLoginThatCouldNotBeRenewed(t *testing.T) {
	for _, reason := range []string{"no answer", "the provider answered the renewal with an unrecognized error: odd"} {
		err := managedcredentials.InterruptedRenewalFailure(fmt.Errorf("%s: %w", reason, managedcredentials.ErrRenewalInterrupted), "activity-runtime", "access_managed_credential", "send_reply")
		failure, ok := failures.As(err)
		if !ok {
			t.Fatalf("no failure: %v", err)
		}
		if got, want := decisioncard.DispatchReason("failed", failure.Failure), "Failed: the login for this tool couldn't be renewed, so the call wasn't carried out."; got != want {
			t.Errorf("%s (%s): %q", reason, failure.Failure.Detail.Code, got)
		}
	}
}
