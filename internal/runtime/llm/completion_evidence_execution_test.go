package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/config"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

func requireImmutableCompletion2270Continuation(t testing.TB, attempt runtimeeffects.Attempt, want runtimeeffects.CompletionUsage) {
	t.Helper()
	first, ok := attempt.CompletionContinuation()
	if !ok {
		t.Fatal("missing admitted continuation")
	}
	decoded, err := completionContinuationForPayload(first.Payload, attempt.Adapter)
	if err != nil || !reflect.DeepEqual(decoded.Usage, want) {
		t.Fatalf("initial continuation evidence: %+v, %v", decoded, err)
	}
	decoded.Usage.Evidence.Request.RequestedModel = "current-config-not-admission"
	decoded.Usage.Evidence.Models[0].Model = "mutated-readback"
	*decoded.Usage.InputTokens = 999
	first.Request[0], first.Payload[0] = 'X', 'X'
	second, ok := attempt.CompletionContinuation()
	if !ok || runtimeeffects.Fingerprint(second.Request) != runtimeeffects.Fingerprint([]byte("exact-original-request")) {
		t.Fatal("continuation readback mutated frozen request bytes")
	}
	repeated, err := completionContinuationForPayload(second.Payload, attempt.Adapter)
	if err != nil || !reflect.DeepEqual(repeated.Usage, want) {
		t.Fatalf("continuation readback aliases mutable evidence: %+v, %v", repeated, err)
	}
}

type completion2270APIRuntime interface {
	Runtime
	continueSession(context.Context, *Session, Message, *managedProviderCall) (*Response, error)
}

func TestCompletion2270APIExecutionEvidence(t *testing.T) {
	t.Run("haiku settled input price boundary", func(t *testing.T) {
		const model = "claude-haiku-5-5"
		profile, err := llmselection.ResolveLiveBackend(llmselection.BackendAnthropic)
		if err != nil {
			t.Fatal(err)
		}
		const upper = `{"model":"claude-haiku-5-5","usage":{"input_tokens":80000,"output_tokens":10,"cache_read_input_tokens":9,"cache_creation_input_tokens":19992}}`
		for _, cell := range []struct {
			name, response string
			compaction     bool
			input          int64
			cost           float64
		}{
			{"100000_with_cache", `{"model":"claude-haiku-5-5","usage":{"input_tokens":80000,"output_tokens":10,"cache_read_input_tokens":9,"cache_creation_input_tokens":19991}}`, false, 100000, 0.010005},
			{"100001_with_cache", upper, false, 100001, 0.0500255},
			{"compaction_sum", `{"model":"claude-haiku-5-5","usage":{"input_tokens":0,"output_tokens":0,"iterations":[{"input_tokens":40000,"output_tokens":4,"cache_read_input_tokens":10001},{"input_tokens":40000,"output_tokens":6,"cache_creation_input_tokens":10000}]}}`, true, 100001, 0.0500255},
		} {
			t.Run(cell.name, func(t *testing.T) {
				var usage runtimeeffects.CompletionUsage
				if cell.compaction {
					usage = contextCompactionUsage(profile.ID, "anthropic_native", []byte(cell.response))
				} else {
					usage = anthropicMessagesUsageFromRaw([]byte(cell.response))
				}
				if err := usage.Validate(); err != nil || usage.InputTokens == nil || *usage.InputTokens != cell.input {
					t.Fatalf("settled usage = %+v, %v; want %d input", usage, err, cell.input)
				}
				if cost := priceCompletionUsage(t.Context(), profile, model, &usage); cost != cell.cost || usage.CostProvenance() != runtimeeffects.CompletionCostEstimated {
					t.Fatalf("settled cost = %g (%s), want %g", cost, usage.CostProvenance(), cell.cost)
				}
			})
		}
		input, output := 1.0, 10.0
		cfg := &config.Config{Extensions: map[string]any{"budget": config.BudgetConfig{ModelPrices: map[string]map[string]config.ModelPrice{
			"anthropic": {model: {Input: &input, Output: &output}},
		}}}}
		ctx := context.WithValue(t.Context(), completionPriceConfigKey{}, cfg)
		usage := anthropicMessagesUsageFromRaw([]byte(upper))
		if cost := priceCompletionUsage(ctx, profile, model, &usage); cost != 0.100101 {
			t.Fatalf("configured flat cost = %g, want 0.100101", cost)
		}
	})
	t.Run("native compaction iteration usage", func(t *testing.T) {
		request := runtimeeffects.CompletionRequest{Purpose: runtimeeffects.ContextCompactionPurpose, ModelAlias: "regular", RequestedModel: "requested", BackendProfile: "anthropic", Provider: "anthropic", Transport: "api"}
		for _, cell := range []struct {
			iterations string
			exact      bool
		}{
			{`[{"type":"compaction","input_tokens":10,"output_tokens":7,"cache_read_input_tokens":3,"cache_creation_input_tokens":4},{"type":"compaction","input_tokens":5,"output_tokens":3}]`, true},
			{`[]`, false},
			{`[{"input_tokens":1,"input_tokens":2,"output_tokens":3}]`, false},
			{`[{"input_tokens":1,"output_tokens":-1}]`, false},
		} {
			raw := []byte(`{"model":"reported","usage":{"input_tokens":0,"output_tokens":0,"iterations":` + cell.iterations + `}}`)
			usage, err := bindCompletionUsageEvidence(request, contextCompactionUsage("anthropic", "anthropic_native", raw))
			if err != nil || usage.ValidateEvidence() != nil {
				t.Fatalf("usage is not valid typed evidence: %+v %v", usage, err)
			}
			if cell.exact {
				if usage.Exactness != runtimeeffects.CompletionUsageExact || *usage.InputTokens != 22 || *usage.OutputTokens != 10 || *usage.CacheReadInputTokens != 3 || *usage.CacheCreationInputTokens != 4 {
					t.Fatalf("iteration usage lost charge: %+v", usage)
				}
				input, output, reported := 1_000_000.0, 2_000_000.0, 9_000_000.0
				cfg := &config.Config{Extensions: map[string]any{"budget": config.BudgetConfig{ModelPrices: map[string]map[string]config.ModelPrice{
					"anthropic": {"requested": {Input: &input, Output: &output}, "reported": {Input: &reported, Output: &reported}},
				}}}}
				priceCtx := context.WithValue(context.Background(), completionPriceConfigKey{}, cfg)
				profile := llmselection.Profile{ID: "anthropic", Provider: "anthropic", Transport: "api"}
				if cost := priceCompletionUsage(priceCtx, profile, request.RequestedModel, &usage); cost != 42 || usage.CostProvenance() != runtimeeffects.CompletionCostEstimated {
					t.Fatalf("flat price must use the requested model and count cache input once: cost=%g usage=%+v", cost, usage)
				}
			} else if usage.Exactness != runtimeeffects.CompletionUsageUnavailable || len(usage.Evidence.Problems) == 0 {
				t.Fatalf("malformed iterations became zero-cost evidence: %+v", usage)
			}
		}
	})
	for _, protocol := range []struct{ profile, adapter, input, output, content string }{
		{llmselection.BackendAnthropic, "anthropic_api", "input_tokens", "output_tokens", `"content":[{"type":"text","text":"done"}]`},
		{llmselection.BackendOpenAICompatible, "openai_compatible", "prompt_tokens", "completion_tokens", `"choices":[{"message":{"role":"assistant","content":"done"}}]`},
		{llmselection.BackendOpenAIResponses, "openai_responses", "input_tokens", "output_tokens", `"id":"response-2270","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]`},
	} {
		for _, tc := range []struct {
			name, model, tokens, wantModel string
			wantError, exact               bool
		}{
			{"reported", `"model":"reported-B",`, "12", "reported-B", false, true},
			{"absent-model", "", "12", "", false, true},
			{"invalid-model", `"model":17,`, "12", "", true, true},
			{"duplicate-model", `"model":"first","model":"second",`, "12", "", false, true},
			{"missing-usage", `"model":"reported-B",`, "", "reported-B", true, false},
			{"invalid-usage", `"model":"reported-B",`, `"invalid"`, "reported-B", true, false},
		} {
			t.Run(protocol.profile+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				body := "{" + tc.model + protocol.content
				if tc.tokens != "" {
					body += fmt.Sprintf(`,"usage":{"%s":%s,"%s":3}`, protocol.input, tc.tokens, protocol.output)
				}
				body += "}"
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					var request map[string]any
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["model"] != "effect-test-model" {
						t.Errorf("primitive request: %+v, %v", request, err)
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(body))
				}))
				defer server.Close()
				harness := effecttest.New()
				setEffectHarnessAgent(t, harness, "agent-1", "test/stateless")
				rt := completion2270RuntimeForExecution(t, protocol.profile, server.URL, harness)
				ctx := runtimeactors.WithActor(harness.CompletionContext(t.Name()), runtimeactors.AgentConfig{ExecutionMode: "live", ID: "agent-1", Model: "regular", FlowPath: "test/stateless"})
				ctx = withTestStatelessMemory(t, ctx, "agent-1", "test/stateless")
				session, err := rt.StartSession(ctx, "agent-1", "system", nil)
				if err != nil {
					t.Fatal(err)
				}
				ctx = managedProviderTestContext(t, ctx, rt, session, nil)
				_, err = rt.continueSession(ctx, session, Message{Role: "user", Content: "hello"}, managedProviderCallForEffectTest(t, ctx))
				if (err != nil) != tc.wantError || calls.Load() != 1 {
					t.Fatalf("execution verdict changed or provider repeated: calls=%d, error=%v", calls.Load(), err)
				}
				requireCompletion2270APISettlement(t, harness, protocol.adapter, tc.wantModel, tc.exact)
			})
		}
	}
}

func requireCompletion2270APISettlement(t testing.TB, harness *effecttest.Harness, adapter, wantModel string, exact bool) {
	t.Helper()
	settled := harness.CompletionSettlementsForAdapter(adapter)
	if len(settled) != 1 {
		t.Fatalf("completion settlements: %+v", settled)
	}
	usage := settled[0].Usage
	if usage.ResolvedModel != wantModel || usage.Evidence.Request.RequestedModel != "effect-test-model" || (usage.Exactness == runtimeeffects.CompletionUsageExact) != exact {
		t.Fatalf("execution erased independent evidence: %+v", usage)
	}
	if err := usage.ValidateEvidence(); err != nil {
		t.Fatal(err)
	}
	if exact && (*usage.InputTokens != 12 || *usage.OutputTokens != 3) {
		t.Fatalf("token evidence: %+v", usage)
	}
	if wantModel != "" && (len(usage.Evidence.Models) != 1 || usage.Evidence.Models[0].Source != runtimeeffects.CompletionModelResponse) {
		t.Fatalf("unqualified model observation: %+v", usage.Evidence)
	}
	if usage.ProviderReportedCostUSD != nil {
		t.Fatal("execution invented reported price")
	}
	if usage.Evidence.CostProvenance != runtimeeffects.CompletionCostUnavailable {
		t.Fatalf("unpriced request acquired a cost from its token counts or reported model: %+v", usage.Evidence)
	}
}

func completion2270RuntimeForExecution(t *testing.T, profile, endpoint string, harness *effecttest.Harness) completion2270APIRuntime {
	t.Helper()
	cfg := &config.Config{LLM: config.LLMConfig{Backend: profile, Models: llmselection.ModelAliases{"regular": {profile: "effect-test-model"}}}}
	cfg.LLM.OpenAICompatible.BaseURL, cfg.LLM.OpenAIResponses.BaseURL = endpoint, endpoint
	registry := sessions.NewInMemoryRegistry(time.Second)
	controller := liveTestCompletionController(harness, harness, harness, harness)
	switch profile {
	case llmselection.BackendAnthropic:
		rt := NewAnthropicAPIRuntime(cfg, registry, "worker-2270", nil, nil)
		rt.apiURL, rt.credentialCache, rt.completionController = endpoint, providerCredentialCache{value: "test-key"}, controller
		return rt
	case llmselection.BackendOpenAICompatible:
		rt := NewOpenAICompatibleRuntime(cfg, registry, "worker-2270", nil, nil)
		rt.credentials, rt.completionController = testProviderCredentialResolver(t, llmselection.OpenAICompatibleCredentialEnv, "test-key"), controller
		return rt
	default:
		rt := NewOpenAIResponsesRuntime(cfg, registry, "worker-2270", nil, nil)
		rt.credentials, rt.completionController = testProviderCredentialResolver(t, llmselection.OpenAIResponsesCredentialEnv, "test-key"), controller
		return rt
	}
}
