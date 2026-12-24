package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/google/uuid"
)

func VerifyActivityTerminalPostCommitErrorPublishesJournaledResultBothStoresForTest(t *testing.T, open func(*testing.T, string, map[string]runtimecontracts.ToolSchemaEntry) WorkflowActivityNativeFixtureForTest) {
	for _, tc := range activityBoringStoreCases() {
		for _, uncertain := range []bool{false, true} {
			name := "complete"
			if uncertain {
				name = "uncertain"
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {

				runID := uuid.NewString()

				fault := errors.New("injected activity post-commit cleanup fault")

				calls := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					calls++
					_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":42}}`)
				}))
				defer server.Close()
				tool := testCompiledChannelActivityTool(server.URL)
				fixture := open(t, tc.name, map[string]runtimecontracts.ToolSchemaEntry{"channel.ops.deliver": tool})
				source := fixture.Source
				ctx := fixture.Context
				store := fixture.Persistence.store
				if err := fixture.RequireRun(ctx, runID); err != nil {
					t.Fatal(err)
				}

				bus := &recordingPipelineBus{}
				pc, faultCount := fixture.CleanupFaultCoordinator(bus, PipelineCoordinatorOptions{Module: staticSemanticWorkflowModule{source: source}}, fault)
				if err := pc.InstallActivityJournal(pc.workflowStore.activityJournal); err != nil {
					t.Fatal(err)
				}
				dispatcher := pipelineActivityDispatcher{coordinator: pc}
				if uncertain {
					dispatcher.client = &http.Client{Transport: activityRoundTripFunc(func(*http.Request) (*http.Response, error) {
						calls++
						return nil, fmt.Errorf("connection reset after dispatch")
					})}
				}
				intent := testNonIdempotentActivityIntent(runID, uuid.NewString(), uuid.NewString())
				intent.Tool = "channel.ops.deliver"
				intent.ActivityID = "channel_deliver"
				intent.SuccessEvent = "channel.deliver.succeeded"
				intent.FailureEvent = "channel.deliver.failed"
				intent.Input = mustActivityInput(map[string]any{"message_id": 42})
				intent = intent.Normalized()
				if err := dispatcher.executeNonIdempotentActivityIntent(ctx, intent, tool, nil); !errors.Is(err, fault) {
					t.Fatalf("terminal execution error = %v, want post-commit fault", err)
				}
				if faultCount() != 1 || calls != 1 || len(bus.publishes) != 1 {
					t.Fatalf("committed activity follow-up: faults=%d provider_calls=%d publications=%d", faultCount(), calls, len(bus.publishes))
				}
				stored, found, err := store.LoadActivityAttempt(ctx, activityRequestEventID(intent))
				if err != nil || !found {
					t.Fatalf("load terminal attempt: found=%t err=%v", found, err)
				}
				wantStatus := ActivityAttemptStatusSucceeded
				if uncertain {
					wantStatus = ActivityAttemptStatusUncertain
				}
				if stored.Status != wantStatus || bus.publishes[0].ID() != stored.ResultEventID {
					t.Fatalf("journaled publication = status %q event %q, persisted = status %q event %q", wantStatus, bus.publishes[0].ID(), stored.Status, stored.ResultEventID)
				}
				if err := dispatcher.executeNonIdempotentActivityIntent(ctx, intent, tool, nil); err != nil {
					t.Fatalf("replay terminal attempt: %v", err)
				}
				if calls != 1 || len(bus.publishes) != 2 || bus.publishes[1].ID() != stored.ResultEventID {
					t.Fatalf("terminal replay: provider_calls=%d publications=%d", calls, len(bus.publishes))
				}
			})
		}
	}
}

func TestActivityTerminalNonzeroRecordWithoutAcknowledgmentDoesNotPublish(t *testing.T) {
	bus := &recordingPipelineBus{}
	dispatcher := pipelineActivityDispatcher{coordinator: &PipelineCoordinator{bus: bus}}
	fault := errors.New("commit was not acknowledged")
	record := ActivityAttemptRecord{RequestEventID: uuid.NewString(), ResultEventID: uuid.NewString(), ResultEventType: "activity.succeeded", ResultPayload: map[string]any{"ok": true}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"missing result", nil},
		{"cancellation only", ctx.Err()},
		{"independent failure", fault},
		{"cancellation and independent failure", errors.Join(ctx.Err(), fault)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := dispatcher.publishCommittedActivityAttempt(ctx, testActivityIntent("https://example.com"), record, false, tc.cause, "complete_activity_attempt")
			wantText := "activity attempt terminal mutation has no acknowledged result"
			if tc.cause != nil {
				wantText = tc.cause.Error() + "\n" + wantText
			}
			if cause := errors.Unwrap(err); cause == nil || cause.Error() != wantText || errors.Unwrap(cause) != tc.cause || len(bus.publishes) != 0 {
				t.Fatalf("unacknowledged terminal record: error=%v publications=%d", err, len(bus.publishes))
			}
		})
	}
}
