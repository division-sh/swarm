package llm

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/config"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/internal/yamlsource"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

func TestProviderContractsValidateShippedRuntimes(t *testing.T) {
	t.Run("compaction budget and replay boundary", func(t *testing.T) {
		for _, cell := range []struct{ window, output, trigger, keep int }{
			{200000, 1024, 133440, 31836},
			{1000000, 1024, 800000, 159836},
			{400000, 128000, 206464, 43520},
			{1050000, 128000, 840000, 147520},
			{1000000, 65536, 800000, 149514},
		} {
			budget, err := resolveContextCompactionBudget(cell.window, cell.output)
			if err != nil || budget.Trigger != cell.trigger || budget.Keep != cell.keep {
				t.Fatalf("budget %d/%d = %+v, %v", cell.window, cell.output, budget, err)
			}
		}
		for _, cell := range [][2]int{{0, 0}, {100000, 0}, {100000, 100000}, {65536, 1}, {-1, 1}} {
			if _, err := resolveContextCompactionBudget(cell[0], cell[1]); err == nil {
				t.Fatalf("invalid/unknown budget accepted: %v", cell)
			}
		}
		messages := []Message{{Role: "user", Content: strings.Repeat("old fact ", 100)},
			{Role: "assistant", ToolCalls: []ToolCall{{ID: "call-1", Name: "lookup"}}},
			{Role: "tool", Content: `[{"tool_call_id":"call-1","result":"kept"}]`},
			{Role: "user", Content: "continue"}}
		keep := contextCompactionMessageTokens(messages[2]) + contextCompactionMessageTokens(messages[3])
		if cut, err := contextCompactionCut(messages, 0, keep); err != nil || cut != 1 {
			t.Fatalf("tool pair split: cut=%d err=%v", cut, err)
		}
		if _, err := contextCompactionCut(messages[:2], 0, 0); err == nil {
			t.Fatal("unfinished tool chain was compacted")
		}
		if tokens, err := contextCompactionRequestTokens([]byte(`{"system":"1234","messages":[{"role":"user","content":"1234"}]}`)); err != nil || tokens != 10 {
			t.Fatalf("rendered request estimate = %d, %v", tokens, err)
		}
		const trigger = 133440
		toolHeavy := openAICompatibleRequest{Messages: []openAICompatibleMessage{{
			Role: "assistant", ToolCalls: []openAICompatibleToolCall{{
				Type: "function", Function: openAICompatibleToolCallFunction{
					Name: "retain_fact", Arguments: strings.Repeat("x", 4*trigger),
				},
			}},
		}}}
		raw, err := json.Marshal(toolHeavy)
		if err != nil {
			t.Fatal(err)
		}
		if tokens, err := contextCompactionRequestTokens(raw); err != nil || tokens < trigger {
			t.Fatalf("retained tool arguments did not reach pressure trigger: tokens=%d trigger=%d err=%v", tokens, trigger, err)
		}
		if contextCompactionTextTokens("\U0001f600\U0001f600\U0001f600") != 2 {
			t.Fatal("pressure estimate lost UTF-16 surrogate width")
		}
		if llmselection.NativeCompactionMethod("openai_responses", "https://compatible.example/v1/responses", "gpt-5.4") != "" ||
			llmselection.NativeCompactionMethod("anthropic", "https://api.anthropic.com/v1/messages", "claude-opus-4-6-suffix") != "" {
			t.Fatal("protocol or model prefix inferred native capability")
		}
		for _, model := range []string{"claude-sonnet-4-5", "claude-haiku-4-5"} {
			window, output := llmselection.ContextCompactionBudget("anthropic", "https://api.anthropic.com/v1/messages", model)
			if window != 200000 || output != 1024 || llmselection.NativeCompactionMethod("anthropic", "https://api.anthropic.com/v1/messages", model) != "" {
				t.Fatalf("legacy summary route became native or lost its budget: %s", model)
			}
		}
		for _, model := range []string{"claude-sonnet-5-6", "claude-opus-5-6"} {
			const messages = "https://api.anthropic.com/v1/messages"
			window, output := llmselection.ContextCompactionBudget(llmselection.BackendAnthropic, messages, model)
			if method := llmselection.NativeCompactionMethod(llmselection.BackendAnthropic, messages, model); method != "anthropic_native" || window != 1000000 || output != 1024 {
				t.Errorf("compaction for %s = %q, %d/%d; want anthropic_native, 1000000/1024", model, method, window, output)
			}
			const compatible = "https://compatible.example/v1/messages"
			window, output = llmselection.ContextCompactionBudget(llmselection.BackendAnthropic, compatible, model)
			if method := llmselection.NativeCompactionMethod(llmselection.BackendAnthropic, compatible, model); method != "" || window != 0 || output != 0 {
				t.Errorf("wrong endpoint accepted for %s: %q, %d/%d", model, method, window, output)
			}
		}
	})
	t.Run("only confirmed context rejection retries", func(t *testing.T) {
		const rejected = `{"error":{"code":"context_length_exceeded"}}`
		dispatch := &completionDispatch{handle: &runtimeeffects.Handle{}, state: runtimeeffects.StateTerminalFailure, invocation: completionProviderInvocationStarted, evidence: map[string]any{"status": 400}}
		if !confirmedContextWindowRejection(dispatch, []byte(rejected)) {
			t.Fatal("exact pre-inference context rejection was not recognized")
		}
		for _, raw := range []string{`{"error":{"code":"invalid_request_error"}}`, `{"finish_reason":"length"}`, `{"error":{"code":"context_length_exceeded"},"usage":{"input_tokens":1}}`, `{"error":{"code":"context_length_exceeded","code":"other"}}`} {
			if confirmedContextWindowRejection(dispatch, []byte(raw)) {
				t.Fatalf("non-context/charged/malformed response retries: %s", raw)
			}
		}
		dispatch.mutationErr = errors.New("independent native refusal")
		if confirmedContextWindowRejection(dispatch, []byte(rejected)) {
			t.Fatal("independent native refusal was swallowed")
		}
	})
	t.Run("summary cannot execute tools or install empty output", func(t *testing.T) {
		for _, raw := range []string{
			`{"content":[{"type":"tool_use","id":"call-1","name":"emit","input":{}}]}`,
			`{"content":[]}`,
			`{"content":[{"type":"text","text":"partial"}],"stop_reason":"max_tokens"}`,
			`{"content":[{"type":"text","text":"partial"}],"stop_reason":"pause_turn"}`,
			`{"content":[{"type":"text","text":"refused"}],"stop_reason":"refusal"}`,
			`{"content":`,
		} {
			_, err := contextCompactionSummaryResult("anthropic", []byte(raw))
			failure, typed := runtimefailures.As(err)
			if !typed || failure.Failure.Detail.Code != "context_compaction_unavailable" {
				t.Fatalf("invalid summary lost its typed limitation: %v", err)
			}
		}
	})
	tests := []struct {
		name              string
		mode              string
		runtime           Runtime
		provider          string
		transport         ProviderTransport
		usageAccounting   BudgetUsageAccounting
		strictNativeTools bool
		startupProbe      bool
		caps              NativeToolCapabilities
	}{
		{
			name:            "anthropic api",
			mode:            "api",
			runtime:         NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil),
			provider:        "anthropic",
			transport:       ProviderTransportAPI,
			usageAccounting: BudgetUsageExact,
		},
		{
			name:              "claude cli",
			mode:              "cli_test",
			runtime:           NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil),
			provider:          "claude",
			transport:         ProviderTransportCLI,
			usageAccounting:   BudgetUsageExact,
			strictNativeTools: true,
			startupProbe:      true,
			caps: NativeToolCapabilities{
				Bash:      true,
				WebSearch: true,
				FileIO:    true,
			},
		},
		{
			name:            "openai compatible",
			mode:            "openai_compatible",
			runtime:         NewOpenAICompatibleRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil),
			provider:        "openai_compatible",
			transport:       ProviderTransportAPI,
			usageAccounting: BudgetUsageExact,
		},
		{
			name:            "openai responses",
			mode:            "openai_responses",
			runtime:         NewOpenAIResponsesRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil),
			provider:        "openai",
			transport:       ProviderTransportAPI,
			usageAccounting: BudgetUsageExact,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			contract, err := RequireProviderContract(tt.mode, tt.runtime)
			if err != nil {
				t.Fatalf("RequireProviderContract: %v", err)
			}
			if contract.Provider != tt.provider {
				t.Fatalf("provider = %q, want %q", contract.Provider, tt.provider)
			}
			if contract.Transport != tt.transport {
				t.Fatalf("transport = %q, want %q", contract.Transport, tt.transport)
			}
			if contract.Budget.UsageAccounting != tt.usageAccounting {
				t.Fatalf("usage accounting = %q, want %q", contract.Budget.UsageAccounting, tt.usageAccounting)
			}
			if contract.NativeTools.StrictProviderNativeSupport != tt.strictNativeTools {
				t.Fatalf("strict native tools = %v, want %v", contract.NativeTools.StrictProviderNativeSupport, tt.strictNativeTools)
			}
			if contract.NativeTools.StartupVisibleSurfaceProbe != tt.startupProbe {
				t.Fatalf("startup probe = %v, want %v", contract.NativeTools.StartupVisibleSurfaceProbe, tt.startupProbe)
			}
			if contract.NativeTools.Capabilities != tt.caps {
				t.Fatalf("capabilities = %#v, want %#v", contract.NativeTools.Capabilities, tt.caps)
			}
		})
	}
}

func TestRuntimeFactoryValidatesProviderContract(t *testing.T) {
	tests := []struct {
		backend     string
		runtimeMode string
		provider    string
	}{
		{backend: "anthropic", runtimeMode: "api", provider: "anthropic"},
		{backend: "claude_cli", runtimeMode: "cli_test", provider: "claude"},
		{backend: "openai_compatible", runtimeMode: "openai_compatible", provider: "openai_compatible"},
		{backend: "openai_responses", runtimeMode: "openai_responses", provider: "openai"},
	}
	for _, tt := range tests {
		t.Run(tt.backend, func(t *testing.T) {
			harness := effecttest.New()
			registry := sessions.NewInMemoryRegistry(0)
			cfg := &config.Config{
				LLM: config.LLMConfig{
					Backend: tt.backend,
				},
			}
			if tt.backend == "openai_compatible" {
				cfg.LLM.OpenAICompatible.BaseURL = "https://example.test/v1"
			}
			runtime, err := RuntimeFactory{
				Cfg:                  cfg,
				Sessions:             registry,
				LiveSessions:         NewTransientLiveSessionAcquirer(registry),
				CompletionController: liveTestCompletionController(harness, harness, harness, harness),
			}.Build()
			if err != nil {
				t.Fatalf("Build: %v", err)
			}
			contract, err := RequireProviderContract(tt.runtimeMode, runtime)
			if err != nil {
				t.Fatalf("RequireProviderContract: %v", err)
			}
			if contract.Provider != tt.provider {
				t.Fatalf("provider = %q, want %q", contract.Provider, tt.provider)
			}
		})
	}
}

func TestMockRuntimeUsesCanonicalProviderContractWithoutPublicBackendSelector(t *testing.T) {
	runtime := NewMockRuntime(nil, sessions.NewInMemoryRegistry(0), "", nil, nil, nil, MockRuntimeOptions{})
	contract, err := RequireProviderContract("mock", runtime)
	if err != nil || contract.Provider != "mock" {
		t.Fatalf("mock provider contract = %#v, error=%v", contract, err)
	}
}

func TestRuntimeFactoryRejectsRetiredRuntimeMode(t *testing.T) {
	var cfg config.Config
	source, err := yamlsource.Load([]byte("llm:\n  runtime_mode: cli_test\n"))
	if err != nil {
		t.Fatal(err)
	}
	if err := config.DecodeSource(source.Document("swarm.yaml").Root(), &cfg); err == nil || !strings.Contains(err.Error(), "runtime_mode") || !strings.Contains(err.Error(), "Valid fields: backend") {
		t.Fatalf("factory source error = %v, want rejection before building provider effects", err)
	}
}

func TestRuntimeFactoryRejectsContractProfileMismatch(t *testing.T) {
	_, err := RequireProviderContractForProfile(llmselection.Profile{
		ID:          "bad",
		RuntimeMode: "api",
		Provider:    "openai",
		Transport:   llmselection.TransportAPI,
	}, NewAnthropicAPIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil))
	if err == nil || !strings.Contains(err.Error(), "resolves provider") {
		t.Fatalf("RequireProviderContractForProfile error = %v, want provider mismatch", err)
	}
}

func TestProviderContractRejectsRuntimeWithoutContract(t *testing.T) {
	_, err := RequireProviderContract("api", runtimeWithoutProviderContract{})
	if err == nil || !strings.Contains(err.Error(), "does not expose provider contract") {
		t.Fatalf("RequireProviderContract error = %v, want missing contract", err)
	}
}

func TestNoopRuntimeRequiresExplicitProviderContract(t *testing.T) {
	if _, err := RequireProviderContract("api", NoopRuntime{}); err == nil || !strings.Contains(err.Error(), "runtime mode is required") {
		t.Fatalf("zero-value NoopRuntime error = %v, want explicit provider contract requirement", err)
	}
	if _, err := RequireProviderContract("api", NewNoopRuntime(AnthropicAPIProviderContract())); err != nil {
		t.Fatalf("explicit NoopRuntime provider contract: %v", err)
	}
}

type runtimeWithoutProviderContract struct{}

func (runtimeWithoutProviderContract) StartSession(context.Context, string, string, []ToolDefinition) (*Session, error) {
	return &Session{}, nil
}

func TestProviderContractRejectsIncompleteContract(t *testing.T) {
	contract := ProviderContract{
		RuntimeMode: "api",
		Provider:    "anthropic",
		Transport:   ProviderTransportAPI,
	}
	if err := contract.Validate(); err == nil || !strings.Contains(err.Error(), "must validate provider input schemas") {
		t.Fatalf("Validate error = %v, want provider schema error", err)
	}
}

func TestProviderContractHelpersUseCanonicalContract(t *testing.T) {
	runtime := nativeContractRuntimeStub{
		contract: ProviderContract{
			RuntimeMode: "stub",
			Provider:    "stub",
			Transport:   ProviderTransportAPI,
			ToolSchema: ProviderToolSchemaContract{
				ValidatesInputSchemas: true,
				TranslatesTools:       true,
				ReturnsToolResults:    true,
			},
			SessionLifecycle: ProviderSessionLifecycleContract{
				StartsSessions:            true,
				ContinuesSessions:         true,
				SupportsMemoryPlans:       true,
				ProviderSessionIDStrategy: "stub",
				RotatesSessions:           true,
			},
			Response: ProviderResponseContract{
				NormalizesMessages:   true,
				NormalizesToolCalls:  true,
				PreservesRawResponse: true,
			},
			NativeTools: ProviderNativeToolContract{
				Capabilities: NativeToolCapabilities{
					WebSearch: true,
				},
				StrictProviderNativeSupport: true,
			},
			Persistence: ProviderPersistenceContract{
				PersistsTurns:          true,
				PersistsStatelessAudit: true,
			},
			Budget: ProviderBudgetContract{
				UsageAccounting: BudgetUsageEstimated,
			},
		},
	}
	if !RuntimeEnforcesProviderNativeTools(runtime) {
		t.Fatal("RuntimeEnforcesProviderNativeTools = false, want true")
	}
	if !NativeToolCapabilitiesForRuntime(runtime).WebSearch {
		t.Fatal("NativeToolCapabilitiesForRuntime().WebSearch = false, want true")
	}
}

type nativeContractRuntimeStub struct {
	NoopRuntime
	contract ProviderContract
}

func (s nativeContractRuntimeStub) ProviderContract() ProviderContract {
	return s.contract
}
