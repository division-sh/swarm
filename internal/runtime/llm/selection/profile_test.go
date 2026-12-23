package selection

import (
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/executionmode"
)

func TestResolveActiveBackendProfiles(t *testing.T) {
	tests := []struct {
		raw       string
		wantID    string
		provider  string
		transport string
	}{
		{raw: "", wantID: BackendAnthropic, provider: ProviderAnthropic, transport: TransportAPI},
		{raw: BackendAnthropic, wantID: BackendAnthropic, provider: ProviderAnthropic, transport: TransportAPI},
		{raw: BackendClaudeCLI, wantID: BackendClaudeCLI, provider: ProviderClaude, transport: TransportCLI},
		{raw: BackendOpenAICompatible, wantID: BackendOpenAICompatible, provider: ProviderOpenAICompatible, transport: TransportAPI},
		{raw: BackendOpenAIResponses, wantID: BackendOpenAIResponses, provider: ProviderOpenAI, transport: TransportAPI},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			profile, err := ResolveActiveBackend(tt.raw)
			if err != nil {
				t.Fatalf("ResolveActiveBackend: %v", err)
			}
			if profile.ID != tt.wantID || profile.Provider != tt.provider || profile.Transport != tt.transport {
				t.Fatalf("profile = %#v, want id=%s provider=%s transport=%s", profile, tt.wantID, tt.provider, tt.transport)
			}
		})
	}
}

func TestResolveActiveBackendRejectsReservedAndUnknown(t *testing.T) {
	for _, raw := range []string{BackendLocal, LegacyBackendAPI, LegacyBackendCLITest, "openai"} {
		t.Run(raw, func(t *testing.T) {
			if _, err := ResolveActiveBackend(raw); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestResolveActiveMockBackendAndBuiltInAliases(t *testing.T) {
	profile, err := ResolveActiveBackend(BackendMock)
	if err != nil {
		t.Fatalf("ResolveActiveBackend(mock): %v", err)
	}
	if profile.Provider != ProviderMock || profile.Transport != TransportMock || profile.Credential.Required {
		t.Fatalf("mock profile = %#v", profile)
	}
	for _, alias := range BuiltInModelAliasNames() {
		resolved, err := ResolveModel(profile, ModelResolution{Model: alias})
		if err != nil {
			t.Fatalf("ResolveModel(%s): %v", alias, err)
		}
		if resolved.ConcreteModel != "mock-"+alias {
			t.Fatalf("ResolveModel(%s) = %q", alias, resolved.ConcreteModel)
		}
	}
}

func TestExecutionModeForProfileUsesSelectedBackendOnly(t *testing.T) {
	tests := []struct {
		backend string
		want    executionmode.Mode
	}{
		{backend: BackendAnthropic, want: executionmode.Live},
		{backend: BackendClaudeCLI, want: executionmode.Live},
		{backend: BackendOpenAICompatible, want: executionmode.Live},
		{backend: BackendOpenAIResponses, want: executionmode.Live},
		{backend: BackendMock, want: executionmode.Mock},
	}
	for _, tc := range tests {
		t.Run(tc.backend, func(t *testing.T) {
			profile, err := ResolveActiveBackend(tc.backend)
			if err != nil {
				t.Fatalf("ResolveActiveBackend: %v", err)
			}
			got, err := ExecutionModeForProfile(profile)
			if err != nil {
				t.Fatalf("ExecutionModeForProfile: %v", err)
			}
			if got != tc.want {
				t.Fatalf("ExecutionModeForProfile(%s) = %q, want %q", tc.backend, got, tc.want)
			}
		})
	}

	if _, err := ExecutionModeForProfile(Profile{ID: BackendLocal}); err == nil {
		t.Fatal("ExecutionModeForProfile(local) error = nil, want inactive-backend rejection")
	}
}

func TestResolvePersistedBackendAllowsReservedProfiles(t *testing.T) {
	for _, raw := range []string{BackendAnthropic, BackendClaudeCLI, BackendOpenAICompatible, BackendOpenAIResponses, BackendMock, BackendLocal} {
		t.Run(raw, func(t *testing.T) {
			profile, err := ResolvePersistedBackend(raw)
			if err != nil {
				t.Fatalf("ResolvePersistedBackend: %v", err)
			}
			if profile.ID != raw {
				t.Fatalf("profile id = %q, want %q", profile.ID, raw)
			}
		})
	}
}

func TestResolvePersistedBackendAcceptsActivatedOpenAIResponsesProfile(t *testing.T) {
	profile, err := ResolvePersistedBackend(BackendOpenAIResponses)
	if err != nil {
		t.Fatalf("ResolvePersistedBackend(openai_responses): %v", err)
	}
	if profile.Provider != ProviderOpenAI || profile.RuntimeMode != ProviderContractRuntimeModeOpenAIResponses {
		t.Fatalf("openai_responses profile = %#v", profile)
	}
}

func TestLiveBackendSelectionRejectsUnsupportedSelectors(t *testing.T) {
	for _, backend := range []string{"mock", "local", "unknown"} {
		if _, err := ResolveLiveBackend(backend); err == nil {
			t.Fatalf("ResolveLiveBackend(%q) must reject unsupported live selection", backend)
		}
	}
}

func TestResolveModelNameUsesModel(t *testing.T) {
	profile, err := ResolveActiveBackend(BackendAnthropic)
	if err != nil {
		t.Fatalf("ResolveActiveBackend: %v", err)
	}
	for _, cell := range []struct{ alias, model string }{
		{ModelAliasCheap, "claude-haiku-5-5"},
		{ModelAliasRegular, "claude-sonnet-5-6"},
		{ModelAliasFrontier, "claude-opus-5-6"},
	} {
		if got, err := ResolveModelName(profile, ModelResolution{Model: cell.alias}); err != nil || got != cell.model {
			t.Errorf("ResolveModelName(%s) = %q, %v; want %q", cell.alias, got, err, cell.model)
		}
	}
	req := ModelResolution{
		Model: ModelAliasCheap,
		Models: ModelAliases{
			ModelAliasCheap:   {BackendAnthropic: "claude-haiku"},
			ModelAliasRegular: {BackendAnthropic: "claude-sonnet"},
		},
	}
	if got, err := ResolveModelName(profile, req); err != nil || got != "claude-haiku" {
		t.Fatalf("ResolveModelName = %q, %v; want claude-haiku", got, err)
	}
	req.Model = ModelAliasRegular
	if got, err := ResolveModelName(profile, req); err != nil || got != "claude-sonnet" {
		t.Fatalf("ResolveModelName = %q, %v; want claude-sonnet", got, err)
	}
}

func TestResolveOpenAICompatibleProfileAuthority(t *testing.T) {
	profile, err := ResolveActiveBackend(BackendOpenAICompatible)
	if err != nil {
		t.Fatalf("ResolveActiveBackend: %v", err)
	}
	if profile.Credential.EnvVar != OpenAICompatibleCredentialEnv {
		t.Fatalf("credential env = %q, want %q", profile.Credential.EnvVar, OpenAICompatibleCredentialEnv)
	}
	if _, err := ResolveBaseURL(profile, ""); err == nil || !strings.Contains(err.Error(), OpenAICompatibleBaseURLConfigField) {
		t.Fatalf("ResolveBaseURL missing error = %v, want %s", err, OpenAICompatibleBaseURLConfigField)
	}
	if _, err := ResolveBaseURL(profile, "localhost:11434/v1"); err == nil || !strings.Contains(err.Error(), "http(s)") {
		t.Fatalf("ResolveBaseURL invalid error = %v, want http(s)", err)
	}
	if got, err := ResolveBaseURL(profile, " https://example.test/v1/ "); err != nil || got != "https://example.test/v1" {
		t.Fatalf("ResolveBaseURL = %q, %v; want normalized base url", got, err)
	}
	req := ModelResolution{
		Model: ModelAliasCheap,
		Models: ModelAliases{
			ModelAliasCheap:   {BackendOpenAICompatible: "gpt-mini"},
			ModelAliasRegular: {BackendOpenAICompatible: "gpt-main"},
		},
	}
	if got, err := ResolveModelName(profile, req); err != nil || got != "gpt-mini" {
		t.Fatalf("ResolveModelName low cost = %q, %v; want gpt-mini", got, err)
	}
	req.Model = ModelAliasRegular
	if got, err := ResolveModelName(profile, req); err != nil || got != "gpt-main" {
		t.Fatalf("ResolveModelName default = %q, %v; want gpt-main", got, err)
	}
	if _, err := ResolveModelName(profile, ModelResolution{}); err == nil || !strings.Contains(err.Error(), "model is required") {
		t.Fatalf("ResolveModelName missing error = %v, want model required", err)
	}
}

func TestResolveOpenAIResponsesProfileAuthority(t *testing.T) {
	profile, err := ResolveActiveBackend(BackendOpenAIResponses)
	if err != nil {
		t.Fatalf("ResolveActiveBackend: %v", err)
	}
	if profile.Provider != ProviderOpenAI || profile.RuntimeMode != ProviderContractRuntimeModeOpenAIResponses {
		t.Fatalf("profile = %#v, want provider openai runtime openai_responses", profile)
	}
	if profile.Credential.EnvVar != OpenAIResponsesCredentialEnv {
		t.Fatalf("credential env = %q, want %q", profile.Credential.EnvVar, OpenAIResponsesCredentialEnv)
	}
	if got, err := ResolveBaseURL(profile, ""); err != nil || got != OpenAIResponsesDefaultBaseURL {
		t.Fatalf("ResolveBaseURL default = %q, %v; want %s", got, err, OpenAIResponsesDefaultBaseURL)
	}
	if got, err := ResolveBaseURL(profile, " https://proxy.test/v1/ "); err != nil || got != "https://proxy.test/v1" {
		t.Fatalf("ResolveBaseURL override = %q, %v; want normalized base url", got, err)
	}
	for alias, want := range map[string]string{
		ModelAliasCheap:    "gpt-5.4-nano",
		ModelAliasRegular:  "gpt-5.4",
		ModelAliasFrontier: "gpt-5.5",
	} {
		got, err := ResolveModelName(profile, ModelResolution{Model: alias})
		if err != nil || got != want {
			t.Fatalf("ResolveModelName(%s) = %q, %v; want %s", alias, got, err, want)
		}
	}
	got, err := ResolveModelName(profile, ModelResolution{
		Model: ModelAliasRegular,
		Models: ModelAliases{
			ModelAliasRegular: {BackendOpenAIResponses: "gpt-test"},
		},
	})
	if err != nil || got != "gpt-test" {
		t.Fatalf("ResolveModelName override = %q, %v; want gpt-test", got, err)
	}
}

func TestResolveCLIModelNameUsesModel(t *testing.T) {
	profile, err := ResolveActiveBackend(BackendClaudeCLI)
	if err != nil {
		t.Fatalf("ResolveActiveBackend: %v", err)
	}
	if got, err := ResolveModelName(profile, ModelResolution{Model: ModelAliasRegular}); err != nil || got != "sonnet" {
		t.Fatalf("ResolveModelName = %q, %v; want sonnet", got, err)
	}
	if _, err := ResolveModelName(profile, ModelResolution{}); err == nil || !strings.Contains(err.Error(), "model is required") {
		t.Fatalf("ResolveModelName empty error = %v, want required model", err)
	}
}
