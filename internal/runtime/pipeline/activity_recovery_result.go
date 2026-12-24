package pipeline

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

// DisplacedHTTPActivityResult prepares journal content, not execution or recovery
// authority. The native owner must prove displacement before writing this value.
func DisplacedHTTPActivityResult(request events.Event, record ActivityAttemptRecord, bundleHash string) (ActivityAttemptRecord, error) {
	return (RecoveredHTTPActivity{Request: request, ActivityAttemptRecord: record, OriginBundleHash: bundleHash}).PrepareResult()
}

func (recovered RecoveredHTTPActivity) PrepareResult() (ActivityAttemptRecord, error) {
	record := recovered.ActivityAttemptRecord
	intent, err := admitActivityRecoveryRequest(recovered)
	if err != nil {
		return ActivityAttemptRecord{}, err
	}
	if record.Status != ActivityAttemptStatusStarted {
		if err := validateActivityRecoveryTerminal(intent, record); err != nil {
			return ActivityAttemptRecord{}, err
		}
		return record, nil
	}
	if record.ResultEventID != "" || record.ResultEventType != "" || record.ResultPayload != nil || record.Failure != nil || record.CompletedAt != nil {
		return ActivityAttemptRecord{}, fmt.Errorf("started activity recovery has contradictory terminal evidence")
	}
	publication, err := admitActivityPublication(intent, intent.FailureEvent)
	if err != nil {
		return ActivityAttemptRecord{}, err
	}
	cause := runtimefailures.New(runtimefailures.ClassOutcomeUncertain, "activity_provider_outcome_uncertain", "activity-runtime", "recover_displaced_http_activity", map[string]any{
		"activity_id": intent.ActivityID, "tool": intent.Tool,
	})
	failure := runtimefailures.Normalize(cause, "activity-runtime", "recover_displaced_http_activity")
	return record.withTerminal(ActivityAttemptStatusUncertain, publication.eventID, string(publication.eventType), activityFailurePayload(intent, cause), &failure), nil
}

func (recovered RecoveredHTTPActivity) requestIntent() (runtimeengine.ActivityIntent, error) {
	intent, err := activityIntentFromRequestEvent(recovered.Request)
	if err != nil {
		return runtimeengine.ActivityIntent{}, err
	}
	if reply := recovered.Reply; reply != nil {
		if err := reply.Validate(); err != nil {
			return runtimeengine.ActivityIntent{}, err
		}
		carried := intent.Context.ReplyContextID()
		if reply.ID != recovered.ReplyContextID || reply.RunID != recovered.Request.RunID() || (carried != "" && carried != reply.ID) {
			return runtimeengine.ActivityIntent{}, fmt.Errorf("activity recovery reply differs from its original attempt")
		}
		intent.Context.Reply = &events.ReplyContextRef{ID: reply.ID}
	}
	return intent, nil
}

func admitActivityRecoveryRequest(recovered RecoveredHTTPActivity) (runtimeengine.ActivityIntent, error) {
	request, record, bundleHash := recovered.Request, recovered.ActivityAttemptRecord, recovered.OriginBundleHash
	if request.Type() != activityRequestEventType || request.ID() != record.RequestEventID || request.RunID() != record.RunID ||
		request.ExecutionMode() != runtimeeffects.ExecutionModeLive || record.ExecutionMode != runtimeeffects.ExecutionModeLive {
		return runtimeengine.ActivityIntent{}, fmt.Errorf("activity recovery requires its exact original live request")
	}
	intent, err := recovered.requestIntent()
	if err != nil {
		return runtimeengine.ActivityIntent{}, err
	}
	// The exact displaced grant supplies the origin, not the current run.
	// Ordinary requests omit both pins; the decoder rejects partial pins, and
	// canonical readback below still compares the payload.
	if bundleHash == "" || record.StartedAt.IsZero() ||
		(intent.BundleHash != "" && intent.BundleHash != bundleHash) ||
		(intent.BundleHash == "" && strings.HasPrefix(intent.Tool, runtimecontracts.PrivateChannelActivityPrefix)) {
		return runtimeengine.ActivityIntent{}, fmt.Errorf("activity recovery differs from its admitted source or start evidence")
	}
	var expected events.Event
	if recovered.Approval != nil {
		if recovered.Approval.replyID != intent.Context.ReplyContextID() {
			return runtimeengine.ActivityIntent{}, fmt.Errorf("activity recovery reply differs from its approved request")
		}
		expected = recovered.Approval.request
	} else {
		constructed, err := activityRequestEmitIntentFromAdmittedSource(intent)
		if err != nil {
			return runtimeengine.ActivityIntent{}, err
		}
		expected = constructed.Event
	}
	if err := validateActivityRecoveryRequestEvent(request, expected); err != nil {
		return runtimeengine.ActivityIntent{}, err
	}
	expectedRecord := activityAttemptStartRecord(intent, activityInputHash(intent.Input))
	expectedRecord.ExecutionBinding = record.ExecutionBinding
	if err := record.ExecutionBinding.Validate(); err != nil {
		return runtimeengine.ActivityIntent{}, err
	}
	if err := ValidateActivityAttemptExecutionIdentity(record, expectedRecord); err != nil {
		return runtimeengine.ActivityIntent{}, err
	}
	return intent, nil
}

func validateActivityRecoveryRequestEvent(request, expected events.Event) error {
	actualPayload, err := canonicaljson.Decode(request.Payload())
	if err != nil {
		return err
	}
	canonicalPayload, err := canonicaljson.Encode(actualPayload)
	if err != nil {
		return err
	}
	if request.ID() != expected.ID() || request.RunID() != expected.RunID() || request.ParentEventID() != expected.ParentEventID() ||
		request.ExecutionMode() != expected.ExecutionMode() ||
		request.TaskID() != expected.TaskID() || request.ChainDepth() != expected.ChainDepth() || !request.Producer().Equal(expected.Producer()) ||
		request.RoutingSource() != expected.RoutingSource() || !bytes.Equal(canonicalPayload, expected.Payload()) {
		return fmt.Errorf("activity recovery request differs from canonical construction")
	}
	return nil
}

// ActivityRecoveryApproval freezes the expected request for both comparisons.
type ActivityRecoveryApproval struct {
	request events.Event
	cardID  string
	replyID string
}

func ProveActivityRecoveryApproval(decision events.Event, card decisioncard.Card, effect decisioncard.ProposedEffectContinuation) (*ActivityRecoveryApproval, error) {
	if decision.Type() != workflowGateDecisionEventType || decision.RunID() != card.RunID || decision.RunID() != effect.SourceRunID ||
		effect.ExecutionMode != decision.ExecutionMode() ||
		card.Status != decisioncard.StatusDecided || card.Verdict != "approve" || card.DecisionEventID != decision.ID() ||
		effect.State != decisioncard.ProposedEffectRequestReleased || effect.Verdict != "approve" ||
		effect.DecisionEventID != decision.ID() || effect.RouteEventID != decision.ID() {
		return nil, fmt.Errorf("activity recovery request differs from canonical construction")
	}
	if err := effect.Validate(card); err != nil {
		return nil, err
	}
	source, err := card.Anchor.ExecutionRoutingSource()
	if err != nil {
		return nil, err
	}
	approvedIntent, err := activityIntentFromProposedEffect(effect, source)
	if err != nil {
		return nil, err
	}
	request, err := activityRequestEmitIntentWithParent(approvedIntent, decision.ID())
	if err != nil {
		return nil, err
	}
	if request.Event.ID() != effect.RequestEventID {
		return nil, fmt.Errorf("activity recovery request differs from canonical construction")
	}
	return &ActivityRecoveryApproval{request: request.Event, cardID: card.CardID, replyID: request.Context.ReplyContextID()}, nil
}

func validateActivityRecoveryTerminal(intent runtimeengine.ActivityIntent, record ActivityAttemptRecord) error {
	if err := ValidateActivityAttemptTerminal(record); err != nil {
		return err
	}
	if record.CompletedAt == nil || record.CompletedAt.IsZero() || record.CompletedAt.Before(record.StartedAt) {
		return fmt.Errorf("activity recovery requires its original terminal completion time")
	}
	resultType := intent.FailureEvent
	var expectedPayload map[string]any
	if record.Status == ActivityAttemptStatusSucceeded {
		resultType = intent.SuccessEvent
		result, found := record.ResultPayload["result"]
		if !found {
			return fmt.Errorf("activity recovery success has no result")
		}
		expectedPayload = activitySuccessPayload(intent, result)
	} else {
		if err := runtimefailures.ValidateEnvelope(*record.Failure); err != nil {
			return err
		}
		expectedPayload = activityFailurePayload(intent, runtimefailures.FromEnvelope(*record.Failure))
	}
	publication, err := admitActivityPublication(intent, resultType)
	if err != nil {
		return err
	}
	actual, err := canonicaljson.MarshalPreservingNumberKinds(record.ResultPayload)
	if err != nil {
		return err
	}
	expected, err := canonicaljson.MarshalPreservingNumberKinds(expectedPayload)
	if err != nil {
		return err
	}
	if record.ResultEventID != publication.eventID || record.ResultEventType != string(publication.eventType) || !bytes.Equal(actual, expected) {
		return fmt.Errorf("activity recovery terminal result differs from its original request")
	}
	return nil
}
