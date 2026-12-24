package llm

import (
	"context"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/sessions"
)

func stagedAnswerFixture(t *testing.T) (*Conversation, func(...Message)) {
	t.Helper()
	identity := testMemoryIdentity("worker", "scope/instance")
	registry := sessions.NewInMemoryRegistry(time.Minute)
	lease, err := registry.Acquire(t.Context(), identity, "owner")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := registry.ReleaseOutcome(t.Context(), lease); err != nil {
		t.Fatal(err)
	}
	conversation := &Conversation{Memory: testMemory(), Session: &Session{ID: lease.SessionID, AgentID: identity.AgentID(), Memory: testMemory(), MemoryIdentity: identity}}
	if err := conversation.InjectAsyncToolResult(t.Context(), "ask_human", true, map[string]any{"answer": "yes"}, ""); err != nil {
		t.Fatal(err)
	}
	return conversation, func(stored ...Message) {
		t.Helper()
		acquirer := &settlementMemoryAcquirer{Registry: registry, record: ConversationRecord{SessionID: lease.SessionID,
			AgentID: identity.AgentID(), Identity: identity, Memory: testMemory(), Messages: stored, Status: "active"}}
		ctx := agentmemory.WithExecution(context.Background(), testMemory(), identity)
		current, _, err := acquireContinuedMemory(ctx, acquirer, conversation.Session, "owner")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := registry.ReleaseOutcome(ctx, current); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStagedAnswerOfAFailedTurnDoesNotReachTheNextMessage(t *testing.T) {
	conversation, load := stagedAnswerFixture(t)
	conversation.attachPendingAsync()
	// The turn fails here, before its session is loaded.
	conversation.ClearPendingAsync()
	load()
	if got := conversation.Session.Messages; len(got) != 0 {
		t.Fatalf("the next message carries the failed turn's answer: %+v", got)
	}
}

func TestInterruptedCallWithAnAnswerIsComparedWithTheStoredMemory(t *testing.T) {
	conversation, load := stagedAnswerFixture(t)
	message, contract := Message{Role: "user", Content: "the decision"}, AnthropicAPIProviderContract()
	history := Message{Role: "user", Content: "the customer's message"}
	first := &managedProviderCall{message: message}
	conversation.Session.Messages = []Message{history, *conversation.pendingAsync}
	if err := freezeManagedProviderInput(conversation.Session, first, contract); err != nil {
		t.Fatal(err)
	}
	for name, stored := range map[string][]Message{"same": {history}, "changed": {history, {Role: "user", Content: "a later message"}}} {
		t.Run(name, func(t *testing.T) {
			conversation.Session.pendingAsync = conversation.pendingAsync
			load(stored...)
			repeat := &managedProviderCall{message: message, resume: &runtimeeffects.ProviderCallRecovery{Journal: runtimeeffects.ProviderCallJournal{Call: *first.frozen}}}
			err := freezeManagedProviderInput(conversation.Session, repeat, contract)
			if name == "same" {
				if err != nil {
					t.Fatalf("the same call was refused: %v", err)
				}
				return
			}
			failure, ok := runtimefailures.As(err)
			if !ok || failure.Failure.Detail.Code != "effect_recovery_outcome_unconfirmed" || failure.Failure.Operation != "compare_provider_resume" {
				t.Fatalf("a changed memory was not refused: %v", err)
			}
		})
	}
}
