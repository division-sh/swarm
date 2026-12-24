package llm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

type eventPublisherStub struct {
	events      []events.Event
	marks       []string
	runtimeLogs []runtimepipeline.RuntimeLogEntry
	publishErr  error
	markErr     error
	markChanged bool
}

func (s *eventPublisherStub) Publish(_ context.Context, evt events.Event) error {
	if s.publishErr != nil {
		return s.publishErr
	}
	s.events = append(s.events, evt)
	return nil
}

func (s *eventPublisherStub) MarkDeliveryInProgress(_ context.Context, agentID, sessionID string) (bool, error) {
	s.marks = append(s.marks, strings.TrimSpace(agentID)+"|"+strings.TrimSpace(sessionID))
	return s.markChanged, s.markErr
}

func TestInboundDeliveryBindingAcknowledgedCleanupDoesNotRetry(t *testing.T) {
	cleanup := errors.New("binding cleanup failed after commit")
	publisher := &eventPublisherStub{markChanged: true, markErr: cleanup}
	session := &Session{ID: "session-1", AgentID: "agent-1", Memory: agentmemory.Plan{Enabled: true}}
	if err := requireInboundDeliveryActiveForSession(context.Background(), publisher, session, diaglog.LevelWarn, "bind reused session", nil, ""); err != nil {
		t.Fatalf("acknowledged binding was retried: %v", err)
	}
	if len(publisher.marks) != 1 || publisher.marks[0] != "agent-1|session-1" {
		t.Fatalf("binding calls = %#v, want one exact session binding", publisher.marks)
	}
	if len(publisher.runtimeLogs) != 1 || publisher.runtimeLogs[0].Action != "mark_delivery_in_progress_postcommit_cleanup_failed" || publisher.runtimeLogs[0].Failure == nil {
		t.Fatalf("acknowledged cleanup diagnostic = %#v", publisher.runtimeLogs)
	}
}

func (s *eventPublisherStub) LogRuntime(_ context.Context, entry runtimepipeline.RuntimeLogEntry) error {
	s.runtimeLogs = append(s.runtimeLogs, entry)
	return nil
}

type failingConversationStore struct {
	err error
}

func (s *failingConversationStore) UpsertConversation(context.Context, *sessions.Lease, ConversationRecord) error {
	return s.err
}

func (s *failingConversationStore) LoadActiveConversation(context.Context, string, string, string, string) (ConversationRecord, bool, error) {
	return ConversationRecord{}, false, nil
}

func (s *failingConversationStore) UpdateLiveSessionWatchdog(context.Context, *sessions.Lease, ConversationWatchdogUpdate) error {
	return s.err
}

type captureConversationStore struct {
	record         ConversationRecord
	upsertCount    int
	load           ConversationRecord
	loadOK         bool
	watchdogMu     sync.Mutex
	watchdogUpdate ConversationWatchdogUpdate
}

type atomicLiveSessionTestRegistry struct {
	sessions.Registry
	hydrated ConversationRecord
}

func (r atomicLiveSessionTestRegistry) AcquireLiveSession(ctx context.Context, identity agentmemory.Identity, lockOwner string) (*sessions.Lease, ConversationRecord, error) {
	lease, err := r.Registry.Acquire(ctx, identity, lockOwner)
	if err != nil {
		return nil, ConversationRecord{}, err
	}
	record := r.hydrated
	record.SessionID = lease.SessionID
	record.AgentID = identity.AgentID()
	record.Identity = identity
	record.Memory = testMemory()
	record.Status = "active"
	return lease, record, nil
}

type exactAcquireFailureRegistry struct {
	*sessions.InMemoryRegistry
	err error
}

func (r exactAcquireFailureRegistry) AcquireLiveSession(context.Context, agentmemory.Identity, string) (*sessions.Lease, ConversationRecord, error) {
	return nil, ConversationRecord{}, r.err
}

type sessionStarter interface {
	StartSession(context.Context, string, string, []ToolDefinition) (*Session, error)
}

func TestProviderRuntimesFailBeforeAgentStartedWhenExactAcquireHydrateFails(t *testing.T) {
	wantErr := errors.New("exact acquire-hydrate failed")
	constructors := map[string]func(sessions.Registry, LiveSessionAcquirer, EventPublisher) sessionStarter{
		"anthropic_api": func(registry sessions.Registry, acquirer LiveSessionAcquirer, publisher EventPublisher) sessionStarter {
			runtime := NewAnthropicAPIRuntime(&config.Config{}, registry, "worker-1", nil, publisher)
			runtime.liveSessions = acquirer
			return runtime
		},
		"claude_cli": func(registry sessions.Registry, acquirer LiveSessionAcquirer, publisher EventPublisher) sessionStarter {
			runtime := NewClaudeCLIRuntime(&config.Config{}, registry, "worker-1", nil, nil, publisher)
			runtime.liveSessions = acquirer
			return runtime
		},
		"openai_compatible": func(registry sessions.Registry, acquirer LiveSessionAcquirer, publisher EventPublisher) sessionStarter {
			runtime := NewOpenAICompatibleRuntime(&config.Config{}, registry, "worker-1", nil, publisher)
			runtime.liveSessions = acquirer
			return runtime
		},
		"openai_responses": func(registry sessions.Registry, acquirer LiveSessionAcquirer, publisher EventPublisher) sessionStarter {
			runtime := NewOpenAIResponsesRuntime(&config.Config{}, registry, "worker-1", nil, publisher)
			runtime.liveSessions = acquirer
			return runtime
		},
	}
	for name, construct := range constructors {
		t.Run(name, func(t *testing.T) {
			publisher := &eventPublisherStub{}
			registry := exactAcquireFailureRegistry{InMemoryRegistry: sessions.NewInMemoryRegistry(0), err: wantErr}
			runtime := construct(registry, registry, publisher)
			ctx := withTestMemory(unmanagedLLMTestContext(), "agent-1", "support/instance-1")
			ctx = runtimeactors.WithActor(ctx, runtimeactors.AgentConfig{
				ExecutionMode: "live",
				ID:            "agent-1", Model: "regular", Memory: testMemory(), FlowPath: "support/instance-1",
			})
			if _, err := runtime.StartSession(ctx, "agent-1", "system", nil); !errors.Is(err, wantErr) {
				t.Fatalf("StartSession error = %v, want exact acquire-hydrate failure", err)
			}
			registry.err = sessions.ErrSessionLeased
			runtime = construct(registry, registry, publisher)
			_, err := runtime.StartSession(ctx, "agent-1", "system", nil)
			failure, ok := failures.EnvelopeFromError(err)
			if !errors.Is(err, sessions.ErrSessionLeased) || !ok || failure.Class != failures.ClassDependencyUnavailable || failure.Detail.Code != "session_currently_leased" {
				t.Fatalf("session contention at start: %v (%+v)", err, failure)
			}
			if len(publisher.events) != 0 || len(publisher.marks) != 0 {
				t.Fatalf("failed acquire published startup surface: events=%d marks=%d", len(publisher.events), len(publisher.marks))
			}
		})
	}
}

func (s *captureConversationStore) UpsertConversation(_ context.Context, _ *sessions.Lease, rec ConversationRecord) error {
	s.record = rec
	s.upsertCount++
	return nil
}

func (s *captureConversationStore) LoadActiveConversation(context.Context, string, string, string, string) (ConversationRecord, bool, error) {
	return s.load, s.loadOK, nil
}

func (s *captureConversationStore) UpdateLiveSessionWatchdog(_ context.Context, _ *sessions.Lease, update ConversationWatchdogUpdate) error {
	s.watchdogMu.Lock()
	defer s.watchdogMu.Unlock()
	s.watchdogUpdate = update
	return nil
}

func (s *captureConversationStore) capturedWatchdogUpdate() ConversationWatchdogUpdate {
	s.watchdogMu.Lock()
	defer s.watchdogMu.Unlock()
	return s.watchdogUpdate
}

func TestAnthropicAPIRuntime_StartSessionPublishesAgentStarted(t *testing.T) {
	publisher := &eventPublisherStub{}
	runtime := NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, publisher)
	ctx := runtimeactors.WithActor(withTestStatelessMemory(t, liveLLMTestContext(), "agent-1", ""), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "agent-1",
		Model:         "regular",
		EntityID:      "entity-1",
	})

	s, err := runtime.StartSession(ctx, "agent-1", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if s == nil {
		t.Fatal("expected session")
	}
	if len(publisher.events) != 1 {
		t.Fatalf("expected 1 platform.agent_started event, got %d", len(publisher.events))
	}
	if len(publisher.marks) != 0 {
		t.Fatalf("stateless session delivery marks = %d, want 0", len(publisher.marks))
	}
	if len(publisher.runtimeLogs) != 0 {
		t.Fatalf("expected no delivery lifecycle log without a real delivery mark, got %d", len(publisher.runtimeLogs))
	}
	evt := publisher.events[0]
	if evt.Type() != events.EventType("platform.agent_started") {
		t.Fatalf("event type = %s, want platform.agent_started", evt.Type())
	}
	var payload map[string]any
	if err := json.Unmarshal(evt.Payload(), &payload); err != nil {
		t.Fatalf("Unmarshal payload: %v", err)
	}
	if got := payload["agent_id"]; got != "agent-1" {
		t.Fatalf("agent_id = %#v, want agent-1", got)
	}
	if got := payload["memory_enabled"]; got != false {
		t.Fatalf("memory_enabled = %#v, want false", got)
	}
	if _, ok := payload["memory_source"]; ok {
		t.Fatal("retired memory source is still exposed")
	}
	if got := payload["model"]; got != "regular" {
		t.Fatalf("model = %#v, want regular", got)
	}
	if evt.EntityID() != "entity-1" {
		t.Fatalf("entity_id = %q, want entity-1", evt.EntityID())
	}
}

func TestClaudeCLIRuntime_StartSessionPublishesAgentStarted(t *testing.T) {
	publisher := &eventPublisherStub{}
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, publisher)
	ctx := runtimeactors.WithActor(withTestStatelessMemory(t, liveLLMTestContext(), "agent-2", ""), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "agent-2",
		Model:         "cheap",
	})

	s, err := runtime.StartSession(ctx, "agent-2", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if s == nil {
		t.Fatal("expected session")
	}
	if len(publisher.events) != 1 {
		t.Fatalf("expected 1 platform.agent_started event, got %d", len(publisher.events))
	}
	if len(publisher.marks) != 0 {
		t.Fatalf("stateless session delivery marks = %d, want 0", len(publisher.marks))
	}
	if len(publisher.runtimeLogs) != 0 {
		t.Fatalf("expected no delivery lifecycle log without a real delivery mark, got %d", len(publisher.runtimeLogs))
	}
	evt := publisher.events[0]
	if evt.Type() != events.EventType("platform.agent_started") {
		t.Fatalf("event type = %s, want platform.agent_started", evt.Type())
	}
	var payload map[string]any
	if err := json.Unmarshal(evt.Payload(), &payload); err != nil {
		t.Fatalf("Unmarshal payload: %v", err)
	}
	if got := payload["agent_id"]; got != "agent-2" {
		t.Fatalf("agent_id = %#v, want agent-2", got)
	}
	if got := payload["model"]; got != "cheap" {
		t.Fatalf("model = %#v, want cheap", got)
	}
}

func TestClaudeCLIRuntime_StartSessionPreservesBusinessPrompt(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	ctx := withTestStatelessMemory(t, unmanagedLLMTestContext(), "agent-2", "")

	s, err := runtime.StartSession(ctx, "agent-2", "base prompt", []ToolDefinition{
		{Name: "emit_market_research_scan_complete"},
		{Name: "read_file"},
	})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if s == nil {
		t.Fatal("expected session")
	}
	if s.SystemPrompt != "base prompt" {
		t.Fatalf("system prompt = %q, want business intent unchanged", s.SystemPrompt)
	}
}

func TestAnthropicAPIRuntime_StartSessionPreservesBusinessPrompt(t *testing.T) {
	runtime := NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil)
	ctx := runtimeactors.WithActor(
		withTestStatelessMemory(t, unmanagedLLMTestContext(), "agent-3", ""),
		runtimeactors.AgentConfig{
			ExecutionMode: "live",
			ID:            "agent-3",
			NativeTools: runtimeactors.NativeToolConfig{
				FileIO: true,
			},
		},
	)
	s, err := runtime.StartSession(ctx, "agent-3", "base prompt", []ToolDefinition{
		{Name: "emit_market_research_scan_complete"},
		{Name: "query_entities"},
		{
			Name: "save_entity_field",
			Schema: map[string]any{
				"properties": map[string]any{
					"field": map[string]any{
						"enum": []any{"metadata", "metadata.region", "status"},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if s == nil {
		t.Fatal("expected session")
	}
	if s.SystemPrompt != "base prompt" {
		t.Fatalf("system prompt = %q, want business intent unchanged", s.SystemPrompt)
	}
}

func TestPublishAgentStarted_LogsActiveTransitionOnlyAfterRealDeliveryMark(t *testing.T) {
	publisher := &eventPublisherStub{markChanged: true}
	ctx := runtimeactors.WithActor(liveLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "agent-1",
		EntityID:      "entity-1",
	})

	publishAgentStarted(ctx, publisher, &Session{
		ID:      "session-1",
		AgentID: "agent-1",
		Memory:  agentmemory.Plan{Enabled: true},
	}, events.EventType("platform.agent_started"))

	if len(publisher.runtimeLogs) != 1 {
		t.Fatalf("expected 1 runtime log, got %d", len(publisher.runtimeLogs))
	}
	if publisher.runtimeLogs[0].Action != "delivery_lifecycle_transition" {
		t.Fatalf("runtime log action = %q, want delivery_lifecycle_transition", publisher.runtimeLogs[0].Action)
	}
	detail, ok := publisher.runtimeLogs[0].Detail.(map[string]any)
	if !ok {
		t.Fatalf("runtime log detail = %#v", publisher.runtimeLogs[0].Detail)
	}
	if detail["delivery_state"] != "active" || detail["delivery_previous_state"] != "launching" || detail["delivery_reason"] != "session_started" {
		t.Fatalf("active delivery detail = %#v", detail)
	}
}

func TestPublishAgentStartedPreservesExactContextualLineage(t *testing.T) {
	publisher := &eventPublisherStub{}
	runID := "10000000-0000-4000-8000-000000000001"
	parentID := "20000000-0000-4000-8000-000000000002"
	inbound := eventtest.RunCreatingRootIngressWithMode(
		parentID,
		events.EventType("work.requested"),
		"gateway",
		"task-agent-started",
		[]byte(`{}`),
		0,
		runID,
		"",
		events.EventEnvelope{EntityID: "entity-1", FlowInstance: "review/inst-1"},
		time.Now().UTC(),
		executionmode.Mock,
	)
	ctx := runtimecorrelation.WithInboundEvent(unmanagedLLMTestContext(), inbound)
	ctx = runtimeactors.WithActor(ctx, runtimeactors.AgentConfig{
		ExecutionMode: "mock",
		ID:            "agent-1",
		EntityID:      "entity-1",
		FlowPath:      "review/inst-1",
	})

	publishAgentStarted(ctx, publisher, &Session{
		ID:      "session-1",
		AgentID: "agent-1",
		Memory:  agentmemory.Plan{Enabled: false},
	}, events.EventType("platform.agent_started"))

	if len(publisher.events) != 1 {
		t.Fatalf("published events = %d, want 1", len(publisher.events))
	}
	got := publisher.events[0]
	if got.RunID() != runID || got.ParentEventID() != parentID || got.TaskID() != "task-agent-started" || got.ExecutionMode() != executionmode.Mock {
		t.Fatalf("agent-started lineage = run:%q parent:%q task:%q mode:%q", got.RunID(), got.ParentEventID(), got.TaskID(), got.ExecutionMode())
	}
}

func TestEnrichTurnRecord_CarriesInboundFlowInstance(t *testing.T) {
	ctx := runtimebus.WithInboundEvent(unmanagedLLMTestContext(), eventtest.RunCreatingRootIngress(
		"11111111-1111-1111-1111-111111111111",
		events.EventType("analysis.requested"),
		"tester",
		"",
		nil,
		0,
		"run-123",
		"",
		events.EventEnvelope{FlowInstance: "review/inst-1"},
		time.Now(),
	))
	rec := enrichTurnRecord(ctx, &Session{
		ID: "session-1",
	}, AgentTurnRecord{
		AgentID:   "analysis-agent",
		SessionID: "session-1",
	}, nil)

	if rec.FlowInstance != "review/inst-1" {
		t.Fatalf("flow_instance = %q, want review/inst-1", rec.FlowInstance)
	}
	if rec.EntityID != "" {
		t.Fatalf("entity_id = %q, want empty for flow-only inbound event", rec.EntityID)
	}
}

func TestEnrichTurnRecord_RootAgentIdentityRejectsInboundFlowProjection(t *testing.T) {
	ctx := runtimebus.WithInboundEvent(unmanagedLLMTestContext(), eventtest.RunCreatingRootIngress(
		"11111111-1111-1111-1111-111111111111",
		events.EventType("analysis.requested"),
		"tester",
		"",
		nil,
		0,
		testMemoryRunID,
		"",
		events.EventEnvelope{FlowInstance: "review/inst-1"},
		time.Now(),
	))
	identity := agentidentitytest.RootRuntimeForRun(t, testMemoryRunID, "analysis-agent", "llm-root-agent-test")
	rec := enrichTurnRecord(ctx, &Session{
		ID:             "session-1",
		Memory:         agentmemory.Plan{Enabled: false},
		MemoryIdentity: identity,
	}, AgentTurnRecord{
		AgentID:   "analysis-agent",
		SessionID: "session-1",
	}, nil)

	if rec.Identity != identity {
		t.Fatalf("identity = %#v, want %#v", rec.Identity, identity)
	}
	if rec.FlowInstance != "" {
		t.Fatalf("flow_instance = %q, want explicit root absence", rec.FlowInstance)
	}
}

func TestEnrichTurnRecord_PrefersObservedToolCallsForPersistenceWhenExecutionCallsAreSuppressed(t *testing.T) {
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "analysis-agent",
	})
	rec := enrichTurnRecord(ctx, &Session{
		ID: "session-1",
		Tools: []ToolDefinition{
			{Name: "emit_category_assessed"},
		},
	}, AgentTurnRecord{
		AgentID:   "analysis-agent",
		SessionID: "session-1",
	}, &Response{
		ToolCalls: []ToolCall{},
		ObservedToolCalls: []ToolCall{
			{Name: "emit_category_assessed", Arguments: map[string]any{"category": "payments"}},
		},
	})

	if len(rec.ToolCalls) != 1 || rec.ToolCalls[0].Name != "emit_category_assessed" {
		t.Fatalf("tool_calls = %#v", rec.ToolCalls)
	}
}

func TestEnrichTurnRecordIncludesSessionIdentity(t *testing.T) {
	record := enrichTurnRecord(unmanagedLLMTestContext(), &Session{
		ID: "session-1",
	}, AgentTurnRecord{AgentID: "agent-1"}, nil)

	if record.SessionID != "session-1" {
		t.Fatalf("session_id = %q, want session-1", record.SessionID)
	}
}

func TestEnrichTurnRecordDefersTurnBlockCanonicalizationToStore(t *testing.T) {
	record := enrichTurnRecord(unmanagedLLMTestContext(), &Session{
		ID: "session-1",
	}, AgentTurnRecord{
		AgentID:        "agent-1",
		ResponseRaw:    []byte(`{"result":"done"}`),
		TriggerEventID: "evt-1",
	}, nil)

	if len(record.TurnBlocks) != 0 {
		t.Fatalf("persisted turn blocks = %#v, want store-side canonicalization", record.TurnBlocks)
	}
}

func TestPublishAgentStarted_LogsRuntimeFailures(t *testing.T) {
	publisher := &eventPublisherStub{
		markErr:    errors.New("mark boom"),
		publishErr: errors.New("publish boom"),
	}
	ctx := runtimeactors.WithActor(liveLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "agent-1",
		EntityID:      "entity-1",
	})

	publishAgentStarted(ctx, publisher, &Session{
		ID:                "session-1",
		AgentID:           "agent-1",
		Memory:            agentmemory.Plan{Enabled: true},
		ProviderSessionID: "provider-1",
	}, events.EventType("platform.agent_started"))

	if len(publisher.runtimeLogs) != 2 {
		t.Fatalf("runtime log count = %d, want 2", len(publisher.runtimeLogs))
	}
	if publisher.runtimeLogs[0].Action != "mark_delivery_in_progress_failed" {
		t.Fatalf("first action = %q", publisher.runtimeLogs[0].Action)
	}
	if publisher.runtimeLogs[1].Action != "publish_agent_started_failed" {
		t.Fatalf("second action = %q", publisher.runtimeLogs[1].Action)
	}
}

func TestAnthropicAPIRuntime_PersistConversationFailureLogsRuntime(t *testing.T) {
	publisher := &eventPublisherStub{}
	runtime := NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", &failingConversationStore{err: errors.New("conversation boom")}, publisher)

	runtime.persistConversation(unmanagedLLMTestContext(), nil, &Session{
		ID:             "session-3",
		AgentID:        "agent-3",
		Memory:         testMemory(),
		MemoryIdentity: testMemoryIdentity("agent-3", "review/inst-3"),
	})

	if len(publisher.runtimeLogs) != 1 {
		t.Fatalf("runtime logs = %#v, want one mark failure", publisher.runtimeLogs)
	}
	if publisher.runtimeLogs[0].Action != "persist_api_conversation_failed" {
		t.Fatalf("action = %q", publisher.runtimeLogs[0].Action)
	}
}

func TestAnthropicAPIRuntime_PersistConversationIncludesExactMemoryIdentity(t *testing.T) {
	store := &captureConversationStore{}
	runtime := NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", store, nil)

	runtime.persistConversation(unmanagedLLMTestContext(), nil, &Session{
		ID:             "session-3",
		AgentID:        "agent-3",
		Memory:         testMemory(),
		MemoryIdentity: testMemoryIdentity("agent-3", "review/inst-1"),
	})

	if store.record.Identity != testMemoryIdentity("agent-3", "review/inst-1") || store.record.Memory != testMemory() {
		t.Fatalf("stored memory = identity=%+v plan=%+v", store.record.Identity, store.record.Memory)
	}
}

func TestClaudeCLIRuntime_PersistConversationIncludesExactMemoryIdentity(t *testing.T) {
	store := &captureConversationStore{}
	registry := atomicLiveSessionTestRegistry{Registry: sessions.NewInMemoryRegistry(0), hydrated: store.load}
	runtime := NewClaudeCLIRuntime(&config.Config{}, registry, "worker-1", nil, store, nil)
	runtime.liveSessions = registry

	runtime.persistConversation(unmanagedLLMTestContext(), nil, &Session{
		ID:             "session-4",
		AgentID:        "agent-4",
		Memory:         testMemory(),
		MemoryIdentity: testMemoryIdentity("agent-4", "support/inst-4"),
	})

	if store.record.Identity != testMemoryIdentity("agent-4", "support/inst-4") || store.record.Memory != testMemory() {
		t.Fatalf("stored memory = identity=%+v plan=%+v", store.record.Identity, store.record.Memory)
	}
}

func TestClaudeCLIRuntime_StatelessConversationIsNotPersisted(t *testing.T) {
	store := &captureConversationStore{}
	publisher := &eventPublisherStub{}
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, store, publisher)

	runtime.persistConversation(unmanagedLLMTestContext(), nil, &Session{
		ID:        "session-stateless",
		AgentID:   "agent-stateless",
		Memory:    agentmemory.Plan{Enabled: false},
		Messages:  []Message{{Role: "assistant", Content: "done"}},
		TurnCount: 1,
	})

	if store.upsertCount != 0 {
		t.Fatalf("conversation upserts = %d, want zero for stateless execution", store.upsertCount)
	}
	if len(publisher.runtimeLogs) != 0 {
		t.Fatalf("runtime log count = %d, want 0 after successful task conversation persistence", len(publisher.runtimeLogs))
	}
}

func TestClaudeCLIRuntime_StartSessionLoadsRetryLineage(t *testing.T) {
	store := &captureConversationStore{
		load: ConversationRecord{
			SessionID:            "session-previous",
			Messages:             []Message{{Role: "assistant", Content: "hello again"}},
			TurnCount:            2,
			RetryReason:          "session not found",
			RetriesFromSessionID: "session-original",
		},
		loadOK: true,
	}
	registry := atomicLiveSessionTestRegistry{Registry: sessions.NewInMemoryRegistry(0), hydrated: store.load}
	runtime := NewClaudeCLIRuntime(&config.Config{}, registry, "worker-1", nil, store, nil)
	runtime.liveSessions = registry
	ctx := withTestMemory(unmanagedLLMTestContext(), "agent-4", "review/inst-4")

	s, err := runtime.StartSession(ctx, "agent-4", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if s.RetryReason != "session not found" {
		t.Fatalf("RetryReason = %q, want session not found", s.RetryReason)
	}
	if s.RetriesFromSessionID != "session-original" {
		t.Fatalf("RetriesFromSessionID = %q, want session-original", s.RetriesFromSessionID)
	}
	if s.TurnCount != 2 || len(s.Messages) != 1 {
		t.Fatalf("unexpected restored session: %+v", s)
	}
}

func TestAnthropicAPIRuntime_ContinueSessionReMarksInboundDeliveryForReusedSession(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"model":"claude-test",
			"usage":{"input_tokens":1,"output_tokens":1},
			"content":[{"type":"text","text":"ok"}]
		}`))
	}))
	defer server.Close()

	publisher := &eventPublisherStub{}
	effects := effecttest.New()
	setEffectHarnessAgent(t, effects, "agent-1", "support/inst-1")
	runtime := NewAnthropicAPIRuntime(&config.Config{
		LLM: config.LLMConfig{
			Models: map[string]map[string]string{"regular": {"anthropic": "claude-test"}},
		},
	}, sessions.NewInMemoryRegistry(0), "worker-1", nil, publisher)

	runtime.apiURL = server.URL
	runtime.credentialCache = providerCredentialCache{value: "test-key"}
	runtime.httpClient = server.Client()
	runtime.completionController = liveTestCompletionController(effects, effects, effects, effects)

	ctx := runtimeactors.WithActor(
		runtimebus.WithInboundEvent(
			withTestMemory(effects.Context("anthropic-reused-session"), "agent-1", "support/inst-1"), eventtest.RunCreatingRootIngress("evt-1", events.EventType("session.requested"), "", "", nil, 0, "", "", events.EventEnvelope{}, time.Time{}),
		),
		runtimeactors.AgentConfig{
			ExecutionMode: "live",
			ID:            "agent-1",
			Model:         "regular",
			Memory:        testMemory(),
			FlowPath:      "support/inst-1",
		},
	)
	ctx = llmTestWorkContext(t, ctx)

	s, err := runtime.StartSession(ctx, "agent-1", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	if len(publisher.marks) != 1 {
		t.Fatalf("start-session marks = %d, want 1", len(publisher.marks))
	}
	publisher.marks = nil
	ctx = managedProviderTestContext(t, ctx, runtime, s, nil)

	if _, err := runtime.continueSession(ctx, s, Message{Role: "user", Content: "hello"}, managedProviderCallForEffectTest(t, ctx)); err != nil {
		t.Fatalf("ContinueSession: %v", err)
	}
	if len(publisher.marks) != 1 {
		t.Fatalf("continue-session marks = %d, want 1", len(publisher.marks))
	}
	if got := publisher.marks[0]; got != "agent-1|"+s.ID {
		t.Fatalf("continue-session mark = %q, want %q", got, "agent-1|"+s.ID)
	}
}

func TestAnthropicAPIRuntime_ContinueSessionFailsClosedWhenDeliveryRestampFails(t *testing.T) {
	publisher := &eventPublisherStub{}
	runtime := NewAnthropicAPIRuntime(&config.Config{
		LLM: config.LLMConfig{
			Models: map[string]map[string]string{"regular": {"anthropic": "claude-test"}},
		},
	}, sessions.NewInMemoryRegistry(0), "worker-1", nil, publisher)

	ctx := runtimeactors.WithActor(
		runtimebus.WithInboundEvent(
			withTestMemory(unmanagedLLMTestContext(), "agent-1", "support/inst-1"), eventtest.RunCreatingRootIngress("evt-1", events.EventType("session.requested"), "", "", nil, 0, testMemoryRunID, "", events.EventEnvelope{}, time.Time{}),
		),
		runtimeactors.AgentConfig{
			ExecutionMode: "live",
			ID:            "agent-1",
			Model:         "regular",
			Memory:        testMemory(),
			FlowPath:      "support/inst-1",
		},
	)
	ctx = llmTestWorkContext(t, ctx)

	s, err := runtime.StartSession(ctx, "agent-1", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	publisher.marks = nil
	publisher.markErr = errors.New("mark boom")

	_, err = runtime.continueSession(ctx, s, Message{Role: "user", Content: "hello"}, nil)
	if err == nil || !strings.Contains(err.Error(), "mark inbound delivery active for reused api session: mark boom") {
		t.Fatalf("ContinueSession err = %v, want mark failure", err)
	}
	if len(publisher.runtimeLogs) != 1 {
		t.Fatalf("runtime logs = %#v, want one mark failure", publisher.runtimeLogs)
	}
	if publisher.runtimeLogs[0].Action != "mark_delivery_in_progress_failed" {
		t.Fatalf("runtime log action = %q, want mark_delivery_in_progress_failed", publisher.runtimeLogs[0].Action)
	}
}

func TestClaudeCLIRuntime_ContinueSessionFailsClosedWhenDeliveryRestampFails(t *testing.T) {
	publisher := &eventPublisherStub{}
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, publisher)
	ctx := runtimeactors.WithActor(
		runtimebus.WithInboundEvent(
			withTestMemory(unmanagedLLMTestContext(), "agent-1", "support/inst-1"), eventtest.RunCreatingRootIngress("evt-1", events.EventType("session.requested"), "", "", nil, 0, testMemoryRunID, "", events.EventEnvelope{}, time.Time{}),
		),
		runtimeactors.AgentConfig{
			ExecutionMode: "live",
			ID:            "agent-1",
			Model:         "regular",
			Memory:        testMemory(),
			FlowPath:      "support/inst-1",
		},
	)
	ctx = llmTestWorkContext(t, ctx)

	s, err := runtime.StartSession(ctx, "agent-1", "system", nil)
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}
	publisher.marks = nil
	publisher.markErr = errors.New("mark boom")

	_, err = runtime.continueSession(ctx, s, Message{Role: "user", Content: "hello"}, nil)
	if err == nil || !strings.Contains(err.Error(), "mark inbound delivery active for reused cli session: mark boom") {
		t.Fatalf("ContinueSession err = %v, want mark failure", err)
	}
	if len(publisher.runtimeLogs) != 1 {
		t.Fatalf("runtime log count = %d, want 1", len(publisher.runtimeLogs))
	}
	if publisher.runtimeLogs[0].Action != "mark_delivery_in_progress_failed" {
		t.Fatalf("runtime log action = %q, want mark_delivery_in_progress_failed", publisher.runtimeLogs[0].Action)
	}
}

func TestEnrichTurnRecordIncludesTriggerToolsAndEmits(t *testing.T) {
	ctx := runtimecorrelation.WithRunID(unmanagedLLMTestContext(), "run-123")
	ctx = runtimebus.WithInboundEvent(ctx, eventtest.RunCreatingRootIngress(
		"11111111-1111-1111-1111-111111111111",
		events.EventType("scan.requested"),
		"",
		"",
		[]byte(`{"entity_id":"22222222-2222-2222-2222-222222222222"}`),
		0,
		"run-123",
		"",
		events.EventEnvelope{EntityID: "22222222-2222-2222-2222-222222222222"},
		time.Time{},
	))
	recorder := runtimebus.NewEmittedEventsRecorder()
	recorder.Append(eventtest.RunCreatingRootIngress("", events.EventType("discovery/category.assessed"), "", "", nil, 0, "", "", events.EventEnvelope{}, time.Time{}))
	recorder.Append(eventtest.RunCreatingRootIngress("", events.EventType("discovery/category.assessed"), "", "", nil, 0, "", "", events.EventEnvelope{}, time.Time{}))
	recorder.Append(eventtest.RunCreatingRootIngress("", events.EventType("discovery/scan_complete"), "", "", nil, 0, "", "", events.EventEnvelope{}, time.Time{}))
	recorder.AppendPublish(runtimebus.PublishDiagnostic{
		EventID:   "44444444-4444-4444-4444-444444444444",
		EventType: "discovery/category.assessed",
		EntityID:  "22222222-2222-2222-2222-222222222222",
		RoutedRecipients: []runtimebus.PublishDiagnosticRecipient{
			{
				ID:             "scan-orchestrator",
				Type:           "node",
				Path:           "discovery",
				MatchedPattern: "producer/category.assessed",
				RouteSource:    "pin_auto_wire",
				LocalizedEvent: "category.assessed",
			},
		},
		SubscriptionRecipients: []string{"direct-agent"},
	})
	recorder.AppendRuntimeLog(diaglog.RunEntry{
		Level:     "info",
		Message:   "Emit tool target was resolved",
		Component: "tool-executor",
		Action:    "emit_target_resolved",
		AgentID:   "market-research-agent",
		EntityID:  "22222222-2222-2222-2222-222222222222",
		Detail: map[string]any{
			"tool_name": "emit_category_assessed",
		},
	})
	ctx = runtimebus.WithEmittedEventsRecorder(ctx, recorder)

	session := &Session{
		ID: "33333333-3333-3333-3333-333333333333",
		Tools: []ToolDefinition{
			{Name: "emit_category_assessed"},
			{Name: "read_file"},
		},
	}
	resp := &Response{
		MCPServers: map[string]string{
			"runtime-tools": "connected",
		},
		MCPVisibleTools: []string{
			"mcp__runtime-tools__emit_category_assessed",
		},
		ToolCalls: []ToolCall{
			{Name: "emit_category_assessed", Arguments: map[string]any{"subcategory": "x"}},
		},
	}

	rec := enrichTurnRecord(ctx, session, AgentTurnRecord{
		AgentID:   "market-research-agent",
		SessionID: session.ID,
	}, resp)

	if rec.RunID != "run-123" {
		t.Fatalf("run_id = %q, want run-123", rec.RunID)
	}
	if rec.TriggerEventID != "11111111-1111-1111-1111-111111111111" {
		t.Fatalf("trigger_event_id = %q", rec.TriggerEventID)
	}
	if rec.TriggerEventType != "scan.requested" {
		t.Fatalf("trigger_event_type = %q", rec.TriggerEventType)
	}
	if rec.EntityID != "22222222-2222-2222-2222-222222222222" {
		t.Fatalf("entity_id = %q", rec.EntityID)
	}
	if len(rec.ToolCalls) != 1 || rec.ToolCalls[0].Name != "emit_category_assessed" {
		t.Fatalf("tool_calls = %#v", rec.ToolCalls)
	}
	if len(rec.EmittedEvents) != 2 || rec.EmittedEvents[0] != "discovery/category.assessed" || rec.EmittedEvents[1] != "discovery/scan_complete" {
		t.Fatalf("emitted_events = %#v", rec.EmittedEvents)
	}
	if len(rec.FlightRecorder) != 2 {
		t.Fatalf("flight_recorder = %#v", rec.FlightRecorder)
	}
	if rec.FlightRecorder[0].Kind != "publish" || rec.FlightRecorder[0].EventType != "discovery/category.assessed" {
		t.Fatalf("flight_recorder[0] = %#v", rec.FlightRecorder[0])
	}
	if rec.FlightRecorder[1].Message != "Emit tool target was resolved" {
		t.Fatalf("flight_recorder[1].message = %q", rec.FlightRecorder[1].Message)
	}
}
