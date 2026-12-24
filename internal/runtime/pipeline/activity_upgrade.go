package pipeline

import (
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
)

// InspectActivityUpgradeRequest verifies saved content without creating a
// journal attempt or granting permission to run it under either source.
func InspectActivityUpgradeRequest(request events.Event, record ActivityAttemptRecord, origin string, readApproval func(string) (*ActivityRecoveryApproval, error)) (runbundle.UpgradeActivity, error) {
	var absent runbundle.UpgradeActivity
	if request.Type() != activityRequestEventType {
		return absent, fmt.Errorf("activity upgrade requires its exact persisted request")
	}
	intent, err := activityIntentFromRequestEvent(request)
	if err != nil {
		return absent, err
	}
	if !intent.Owner.IsNode() || strings.HasPrefix(intent.Tool, contracts.PrivateChannelActivityPrefix) {
		return absent, nil
	}
	work := runbundle.UpgradeActivity{RunID: request.RunID(), Intent: intent, Started: record.RequestEventID != ""}
	var approval *ActivityRecoveryApproval
	if parent := request.ParentEventID(); parent != intent.SourceEventID && (intent.SourceEventID != "" || parent != intent.ParentEventID) {
		approval, err = readApproval(parent)
		if err != nil {
			return absent, err
		}
		if approval == nil {
			return absent, fmt.Errorf("activity upgrade approval evidence is missing")
		}
		work.ApprovalCard = approval.cardID
	}
	if work.Started {
		recovery := RecoveredHTTPActivity{Request: request, ActivityAttemptRecord: record, OriginBundleHash: origin, Approval: approval}
		if _, err := recovery.PrepareResult(); err != nil {
			return absent, err
		}
		work.TerminalEvent = record.ResultEventType
		return work, nil
	}
	if approval != nil {
		err = validateActivityRecoveryRequestEvent(request, approval.request)
	} else {
		expected, constructErr := activityRequestEmitIntentFromAdmittedSource(intent)
		if constructErr != nil {
			return absent, constructErr
		}
		err = validateActivityRecoveryRequestEvent(request, expected.Event)
	}
	return work, err
}
