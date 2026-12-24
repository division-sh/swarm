package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/google/uuid"
)

type activityReplayJournalProbe struct {
	capturedActivityJournalProbe
	proof RecoveredHTTPActivity
	reads int
}

func (j *activityReplayJournalProbe) LoadActivityReplayEvidence(context.Context, events.Event) (RecoveredHTTPActivity, error) {
	j.reads++
	return j.proof, nil
}

type activityReplayBusProbe struct {
	recordingPipelineBus
	result events.Event
	reads  int
}

func (b *activityReplayBusProbe) LoadActivityReplayResult(_ context.Context, runID, eventID string) (events.Event, bool, error) {
	b.reads++
	return b.result, b.result.ID() == eventID && b.result.RunID() == runID, nil
}

func TestApprovedActivityPinReplayNeedsExactPublishedTerminalEvidence(t *testing.T) {
	terminal := recoveredHTTPActivityForTest(t, ActivityAttemptStatusSucceeded)
	intent, err := activityIntentFromRequestEvent(terminal.Request)
	if err != nil {
		t.Fatal(err)
	}
	approved, err := activityRequestEmitIntentWithParent(intent, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	terminal.Request = approved.Event
	terminal.Approval = &ActivityRecoveryApproval{request: approved.Event}
	writer := &recordingPipelineBus{}
	publisher := pipelineActivityDispatcher{coordinator: &PipelineCoordinator{bus: writer}, publicationParentEventID: approved.Event.ParentEventID()}
	if err := publisher.publishJournaledActivityResult(t.Context(), intent, terminal.ActivityAttemptRecord); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"exact", "fresh", "partial", "unresolved", "unstarted", "unpublished", "foreign_decision", "terminal_time_differs"} {
		t.Run(name, func(t *testing.T) {
			request := approved.Event
			bus := &activityReplayBusProbe{result: writer.publishes[0]}
			journal := &activityReplayJournalProbe{proof: terminal}
			switch name {
			case "fresh", "unstarted":
				journal.proof = RecoveredHTTPActivity{}
				if name == "fresh" {
					fresh, err := activityRequestEmitIntentFromAdmittedSource(intent)
					if err != nil {
						t.Fatal(err)
					}
					request = fresh.Event
				}
			case "partial":
				pin := intent
				pin.WorkflowVersion = ""
				partial, err := activityRequestEmitIntentWithParent(pin, request.ParentEventID())
				if err != nil {
					t.Fatal(err)
				}
				request = partial.Event
			case "unresolved":
				// Leave the matching result ID, time and payload in place.
				journal.proof.Status = ActivityAttemptStatusStarted
			case "unpublished":
				bus.result = events.Event{}
			case "foreign_decision":
				foreign, err := activityRequestEmitIntentWithParent(intent, uuid.NewString())
				if err != nil {
					t.Fatal(err)
				}
				journal.proof.Approval = &ActivityRecoveryApproval{request: foreign.Event}
			case "terminal_time_differs":
				at := terminal.CompletedAt.Add(time.Second)
				journal.proof.CompletedAt = &at
			}
			pc := &PipelineCoordinator{bus: bus, workflowStore: &workflowInstanceStore{activityJournal: journal}}
			handled, outcome, err := pc.handleActivityRequestEvent(t.Context(), request)
			if !handled || journal.claims.Load() != 0 || journal.terminals.Load() != 0 || bus.outboxCount() != 0 {
				t.Fatalf("replay claimed, settled or published work: handled=%t, claims=%d, settlements=%d, publications=%d", handled, journal.claims.Load(), journal.terminals.Load(), bus.outboxCount())
			}
			switch name {
			case "partial":
				if err == nil || !strings.Contains(err.Error(), "incomplete contract pin") || journal.reads != 0 || bus.reads != 0 {
					t.Fatalf("partial pin reached replay proof: %v", err)
				}
			case "exact":
				if err != nil || !outcome.ContinueDispatch() || journal.reads != 1 || bus.reads != 1 {
					t.Fatalf("exact terminal replay not acknowledged: %+v %v", outcome, err)
				}
			default:
				retry, ok := outcome.RetryRelease()
				if err != nil || !ok || retry.ReasonCode() != "activity_contract_pin_unavailable" {
					t.Fatalf("unproved replay changed the pin refusal: %+v %v", outcome, err)
				}
				if name == "unresolved" && bus.reads != 0 {
					t.Fatal("started row reached prepared result proof")
				}
			}
		})
	}
}
