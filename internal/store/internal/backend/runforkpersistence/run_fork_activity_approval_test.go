package runforkpersistence

import (
	"testing"

	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/google/uuid"
)

func TestProjectedApprovalRequiresExactPredecessor(t *testing.T) {
	parent := decisioncard.Card{RunID: uuid.NewString(), CardID: uuid.NewString(), Snapshot: decisioncard.Snapshot{Decision: "approve"}}
	prior := decisioncard.ProposedEffectContinuation{
		SourceRunID: parent.RunID, SourceEventID: uuid.NewString(), RequestEventID: uuid.NewString(),
		ActivityID: "send", HandlerEventKey: "work.requested", FlowID: ".", NodeID: "sender", Tool: "provider.send",
		Input: semanticvalue.MustObject(map[string]semanticvalue.Value{"body": semanticvalue.MustString("original")}),
	}
	child := decisioncard.Card{RunID: uuid.NewString(), Snapshot: parent.Snapshot}
	effect := prior
	effect.SourceRunID = child.RunID
	effect.SourceEventID = activityidentity.ForkLineageEventID(child.RunID, prior.SourceEventID)
	origin, err := projectedApprovalOrigin(child, effect, parent, prior, parent.RunID, parent.CardID, prior.RequestEventID)
	if err != nil || origin != effect.SourceEventID {
		t.Fatalf("exact predecessor: origin=%s err=%v", origin, err)
	}
	for _, test := range []struct {
		name, card, request string
	}{
		{"foreign_card", uuid.NewString(), prior.RequestEventID},
		{"changed_request", parent.CardID, uuid.NewString()},
	} {
		t.Run(test.name, func(t *testing.T) {
			origin, err := projectedApprovalOrigin(child, effect, parent, prior, parent.RunID, test.card, test.request)
			if err == nil || origin != "" {
				t.Fatalf("accepted foreign proposal: origin=%s err=%v", origin, err)
			}
		})
	}
}
