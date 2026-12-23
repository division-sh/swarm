package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/division-sh/swarm/internal/config"
	runtimeagentintent "github.com/division-sh/swarm/internal/runtime/agentintent"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/toolcapabilities"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llm "github.com/division-sh/swarm/internal/runtime/llm"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimemcp "github.com/division-sh/swarm/internal/runtime/mcp"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/semanticviewtest"
	"github.com/division-sh/swarm/internal/runtime/toolgateway"
	workspace "github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/google/uuid"
)

func testToolGatewayBinding(hostURL, workspaceURL, token string) toolgateway.Binding {
	binding, err := toolgateway.NewRuntimeOwnedBinding(
		toolgateway.TransportHTTP,
		hostURL,
		workspaceURL,
		token,
		toolgateway.LifecycleOwnerServeBoot,
		toolgateway.SourceBoundMCPListener,
	)
	if err == nil {
		return binding
	}
	return toolgateway.Binding{
		Transport:         toolgateway.TransportHTTP,
		HostEndpoint:      hostURL,
		WorkspaceEndpoint: workspaceURL,
		Token:             token,
		LifecycleOwner:    toolgateway.LifecycleOwnerServeBoot,
		Source:            toolgateway.SourceBoundMCPListener,
	}
}

func testProviderCredentialStore(t *testing.T, key, value string) runtimecredentials.Store {
	t.Helper()
	store, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if strings.TrimSpace(value) != "" {
		if err := store.Set(testAuthorActivityContext(context.Background()), key, value); err != nil {
			t.Fatalf("Set provider credential: %v", err)
		}
	}
	return store
}

type claudeStartupWorkspaceStub struct {
	target *workspace.Target
	err    error
}

type claudeStartupStateStub struct{}

func (claudeStartupStateStub) Directory() string                       { return workspace.ClaudeStateDirectory }
func (claudeStartupStateStub) CheckHead(context.Context, string) error { return nil }
func (claudeStartupStateStub) Release(context.Context) error           { return nil }

func (s claudeStartupWorkspaceStub) ResolveClaudeWorkspace(ctx context.Context, actor runtimeactors.AgentConfig, _ workspace.ClaudeStateRequest, _ string) (*workspace.Target, error) {
	target, err := s.ResolveWorkspaceForCapabilityAdmission(ctx, actor)
	if err != nil || target == nil {
		return target, err
	}
	copy := *target
	copy.ClaudeState = claudeStartupStateStub{}
	return &copy, nil
}

func (s claudeStartupWorkspaceStub) ResolveWorkspace(context.Context, runtimeactors.AgentConfig) (*workspace.Target, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.target, nil
}

func (s claudeStartupWorkspaceStub) ResolveWorkspaceForCapabilityAdmission(ctx context.Context, actor runtimeactors.AgentConfig) (*workspace.Target, error) {
	return s.ResolveWorkspace(ctx, actor)
}

func (s claudeStartupWorkspaceStub) ValidateSource(context.Context, semanticview.Source) error {
	return nil
}
func (s claudeStartupWorkspaceStub) EnsurePrereqs(context.Context) error          { return nil }
func (s claudeStartupWorkspaceStub) EnsureSystemWorkspaces(context.Context) error { return nil }
func (s claudeStartupWorkspaceStub) BindSourceProjection(*sourceartifact.RuntimeProjection) error {
	return nil
}
func (s claudeStartupWorkspaceStub) ReleaseSourceProjection(context.Context) error { return nil }

type claudeStartupCapabilityWorkspaceStub struct {
	claudeStartupWorkspaceStub
	regularCalls   *int
	admissionCalls *int
}

func (s claudeStartupCapabilityWorkspaceStub) ResolveClaudeWorkspace(ctx context.Context, actor runtimeactors.AgentConfig, _ workspace.ClaudeStateRequest, _ string) (*workspace.Target, error) {
	target, err := s.ResolveWorkspaceForCapabilityAdmission(ctx, actor)
	if err == nil {
		target.ClaudeState = claudeStartupStateStub{}
	}
	return target, err
}

func (s claudeStartupCapabilityWorkspaceStub) ResolveWorkspace(context.Context, runtimeactors.AgentConfig) (*workspace.Target, error) {
	(*s.regularCalls)++
	return nil, errors.New("execution resolver must not be used during capability admission")
}

func (s claudeStartupCapabilityWorkspaceStub) ResolveWorkspaceForCapabilityAdmission(context.Context, runtimeactors.AgentConfig) (*workspace.Target, error) {
	(*s.admissionCalls)++
	return &workspace.Target{Backend: workspace.BackendDocker, Container: "admission-container", Workdir: "/workspace"}, nil
}

func claudeStartupAgentFreeSource() semanticview.Source {
	return semanticview.Wrap(&runtimecontracts.WorkflowContractBundle{})
}

func claudeStartupAgentSource(ids ...string) semanticview.Source {
	if len(ids) == 0 {
		ids = []string{"campaign-coordinator"}
	}
	agents := make(map[string]runtimecontracts.AgentRegistryEntry, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		intent, err := runtimeagentintent.Resolve(
			runtimeagentintent.SourceInline,
			"inline",
			"agents.yaml#agents."+id+".intent",
			"Exercise managed provider startup validation.",
		)
		if err != nil {
			panic(err)
		}
		agents[id] = runtimecontracts.AgentRegistryEntry{ID: id, Role: id, ResolvedIntent: intent}
	}
	return semanticviewtest.WrapRootAgents(&runtimecontracts.WorkflowContractBundle{Agents: agents})
}

func TestValidateClaudeStartupConfig_RequiresWorkspaceAndGateway(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	t.Setenv("SWARM_CLAUDE_USE_MCP", "1")
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "oauth-token")

	err := validateClaudeStartupConfig(testAuthorActivityContext(context.Background()), cfg, RuntimeOptions{
		ToolGatewayBinding:  testToolGatewayBinding("http://127.0.0.1:8081", "http://host.docker.internal:8081", "gateway-token"),
		ProviderCredentials: testProviderCredentialStore(t, "CLAUDE_CODE_OAUTH_TOKEN", "oauth-token"),
	}, claudeStartupAgentSource())
	if err == nil || !strings.Contains(err.Error(), "workspace lifecycle") {
		t.Fatalf("expected workspace lifecycle error, got %v", err)
	}
}

func TestValidateClaudeStartupConfig_SkipsClaudeEnvForAgentFreeSource(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	t.Setenv("SWARM_CLAUDE_USE_MCP", "")
	t.Setenv("SWARM_TOOL_GATEWAY_URL", "")
	t.Setenv("SWARM_TOOL_GATEWAY_CONTAINER_URL", "")
	t.Setenv("SWARM_TOOL_GATEWAY_TOKEN", "")
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "")

	if err := validateClaudeStartupConfig(testAuthorActivityContext(context.Background()), cfg, RuntimeOptions{}, claudeStartupAgentFreeSource()); err != nil {
		t.Fatalf("validateClaudeStartupConfig: %v", err)
	}
}

func TestValidateClaudeStartupConfigForActiveAgents_RequiresFullCLIBindingForRecoveredManagerAgent(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "recovered-agent", Role: "recovered"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	opts := RuntimeOptions{
		WorkspaceLifecycle: claudeStartupWorkspaceStub{
			target: &workspace.Target{Container: "swarm-agent-recovered-agent", Workdir: "/workspace"},
		},
		EnableToolGateway: true,
	}
	t.Setenv("SWARM_CLAUDE_USE_MCP", "1")
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "")

	opts.ToolGatewayBinding = testToolGatewayBinding("http://127.0.0.1:8081", "", "gateway-token")
	err := validateClaudeStartupConfigForActiveAgents(testAuthorActivityContext(context.Background()), cfg, opts, claudeStartupAgentFreeSource(), manager)
	if err == nil || !strings.Contains(err.Error(), "tool gateway binding workspace endpoint") {
		t.Fatalf("expected workspace gateway binding error, got %v", err)
	}

	opts.ToolGatewayBinding = testToolGatewayBinding("http://127.0.0.1:8081", "http://host.docker.internal:8081", "gateway-token")
	opts.ProviderCredentials = testProviderCredentialStore(t, "", "")
	err = validateClaudeStartupConfigForActiveAgents(testAuthorActivityContext(context.Background()), cfg, opts, claudeStartupAgentFreeSource(), manager)
	failure, ok := runtimefailures.As(err)
	if !ok || failure.Failure.Class != runtimefailures.ClassAuthenticationNeeded || failure.Failure.Detail.Code != "provider_credential_missing" {
		t.Fatalf("expected oauth token error, got %v", err)
	}

	t.Run("active_provider_source_boundary", func(t *testing.T) {
		// This proves the manager-only validation boundary, not a recovered boot.
		ctx := testAuthorActivityContext(context.Background())
		source := claudeStartupAgentFreeSource()
		if semanticview.SourceDeclaresAgents(source) || len(manager.ListAgentConfigs()) != 1 {
			t.Fatal("boundary fixture must have one manager agent and no source declarations")
		}
		path := filepath.Join(t.TempDir(), "credentials.json")
		store, err := runtimecredentials.NewFileStore(path)
		if err != nil {
			t.Fatal(err)
		}
		activeOpts := RuntimeOptions{ExecutionPosture: executionposture.Live, ProviderCredentials: store}
		t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "environment-must-not-satisfy-provider")
		fact, err := validateSelectedBackendCredentialForActiveAgents(ctx, cfg, activeOpts, source, manager)
		failure, ok := runtimefailures.As(err)
		if !ok || failure.Failure.Detail.Code != "provider_credential_missing" || fact != (runtimecredentials.SourceFact{}) {
			t.Fatalf("missing file provider = %+v, %v; want missing-provider refusal without a fact", fact, err)
		}
		if _, err := store.AdmitWithReceipt(ctx, "CLAUDE_CODE_OAUTH_TOKEN", "provider-value-must-not-be-presented", "provider-receipt-must-not-be-presented"); err != nil {
			t.Fatal(err)
		}
		fact, err = validateSelectedBackendCredentialForActiveAgents(ctx, cfg, activeOpts, source, manager)
		want := runtimecredentials.SourceFact{Key: "CLAUDE_CODE_OAUTH_TOKEN", Reference: "file:" + path}
		if err != nil || fact != want {
			t.Fatalf("active provider source = %+v, %v; want %+v", fact, err, want)
		}
		declaredFact, err := validateSelectedBackendCredentialForDeclaredAgents(ctx, cfg, activeOpts, claudeStartupAgentSource("recovered-agent"))
		if err != nil || declaredFact != fact {
			t.Fatalf("declared and active observations must supply the identical presenter fact: %+v, %v", declaredFact, err)
		}
		encoded, err := json.Marshal(fact)
		if err != nil {
			t.Fatal(err)
		}
		for _, private := range []string{"provider-value-must-not-be-presented", "provider-receipt-must-not-be-presented", "seal"} {
			if strings.Contains(string(encoded), private) {
				t.Fatalf("source fact disclosed private credential evidence: %s", encoded)
			}
		}
		for _, posture := range []executionposture.Posture{executionposture.Live, executionposture.MockOnly} {
			fact, err := validateSelectedBackendCredentialForActiveAgents(ctx, cfg, RuntimeOptions{ExecutionPosture: posture}, source, nil)
			if err != nil || fact != (runtimecredentials.SourceFact{}) {
				t.Fatalf("agent-free %v validation = %+v, %v; want no observation", posture, fact, err)
			}
		}
	})
}

func TestValidateClaudeManagedAgentWorkspaces_RequiresResolvedContainerTargets(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}

	err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource("campaign-coordinator"), claudeStartupWorkspaceStub{}, manager)
	if err == nil || !strings.Contains(err.Error(), "does not support Claude CLI execution") {
		t.Fatalf("expected workspace target error, got %v", err)
	}
}

func TestValidateClaudeManagedAgentWorkspaces_PropagatesResolverErrors(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}

	err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource("campaign-coordinator"), claudeStartupWorkspaceStub{err: errors.New("docker unavailable")}, manager)
	if err == nil || !strings.Contains(err.Error(), "docker unavailable") {
		t.Fatalf("expected resolver error, got %v", err)
	}
}

func TestValidateClaudeManagedAgentWorkspaces_AcceptsContainerTargets(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}

	err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource("campaign-coordinator"), claudeStartupWorkspaceStub{
		target: &workspace.Target{Container: "swarm-agent-campaign-coordinator", Workdir: "/workspace"},
	}, manager)
	if err != nil {
		t.Fatalf("validateClaudeManagedAgentWorkspaces: %v", err)
	}
}

func TestValidateClaudeManagedAgentWorkspacesUsesNonExecutingCapabilityAdmission(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	regularCalls := 0
	admissionCalls := 0
	workspaces := claudeStartupCapabilityWorkspaceStub{
		regularCalls: &regularCalls, admissionCalls: &admissionCalls,
	}

	if err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource("campaign-coordinator"), workspaces, manager); err != nil {
		t.Fatalf("validateClaudeManagedAgentWorkspaces: %v", err)
	}
	if regularCalls != 0 || admissionCalls != 1 {
		t.Fatalf("workspace resolutions = regular:%d admission:%d, want 0/1", regularCalls, admissionCalls)
	}
}

func TestValidateClaudeManagedAgentWorkspaces_SkipsWorkspaceForAgentFreeSource(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"

	if err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), nil, nil); err != nil {
		t.Fatalf("validateClaudeManagedAgentWorkspaces: %v", err)
	}
}

func TestValidateClaudeManagedAgentWorkspaces_RequiresWorkspaceForRecoveredManagerAgent(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "recovered-agent", Role: "recovered"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}

	err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), nil, manager)
	if err == nil || !strings.Contains(err.Error(), "workspace lifecycle") {
		t.Fatalf("expected workspace lifecycle error, got %v", err)
	}
}

type startupProbeToolExecutor struct {
	defs             []llm.ToolDefinition
	contextDefs      []llm.ToolDefinition
	caps             map[string]toolcapabilities.Capability
	contextCaps      map[string]toolcapabilities.Capability
	contextDefCalls  int
	contextCapsCalls int
	contextCapNames  [][]string
	executed         []string
	execErrs         map[string]error
}

func (s *startupProbeToolExecutor) Execute(_ context.Context, name string, _ any) (any, error) {
	name = strings.TrimSpace(name)
	s.executed = append(s.executed, name)
	if err, ok := s.execErrs[name]; ok {
		return nil, err
	}
	return map[string]any{"ok": true, "tool": name}, nil
}

func (s *startupProbeToolExecutor) ToolDefinitionsForActor(runtimeactors.AgentConfig) []llm.ToolDefinition {
	return append([]llm.ToolDefinition(nil), s.defs...)
}

func (s *startupProbeToolExecutor) ToolCapabilitiesForActor(_ runtimeactors.AgentConfig, names []string, _ map[string]struct{}) toolcapabilities.Set {
	return startupProbeCapabilitySet(names, s.caps)
}

func (s *startupProbeToolExecutor) ToolDefinitionsForActorInContext(context.Context, runtimeactors.AgentConfig) []llm.ToolDefinition {
	s.contextDefCalls++
	if s.contextDefs != nil {
		return append([]llm.ToolDefinition(nil), s.contextDefs...)
	}
	return append([]llm.ToolDefinition(nil), s.defs...)
}

func (s *startupProbeToolExecutor) ToolCapabilitiesForActorInContext(_ context.Context, _ runtimeactors.AgentConfig, names []string, _ map[string]struct{}) toolcapabilities.Set {
	s.contextCapsCalls++
	s.contextCapNames = append(s.contextCapNames, append([]string(nil), names...))
	if s.contextCaps != nil {
		return startupProbeCapabilitySet(names, s.contextCaps)
	}
	return startupProbeCapabilitySet(names, s.caps)
}

func startupProbeCapabilitySet(names []string, source map[string]toolcapabilities.Capability) toolcapabilities.Set {
	caps := make([]toolcapabilities.Capability, 0, len(names))
	for _, name := range names {
		capability, ok := source[strings.TrimSpace(name)]
		if !ok {
			capability = toolcapabilities.Capability{
				Name:               strings.TrimSpace(name),
				Visible:            true,
				Callable:           true,
				ContextRequirement: toolcapabilities.ContextRequirementActorContext,
			}
		}
		caps = append(caps, capability)
	}
	return toolcapabilities.NewSet(caps)
}

type startupVisibleSurfaceProbeStub struct {
	resp     *llm.Response
	err      error
	calls    []string
	prompts  []string
	surfaces []managedcapabilities.Surface
}

func (s *startupVisibleSurfaceProbeStub) ProbeStartupVisibleToolSurface(ctx context.Context, actor runtimeactors.AgentConfig, systemPrompt string, _ []llm.ToolDefinition) (*llm.Response, error) {
	s.calls = append(s.calls, strings.TrimSpace(actor.ID))
	s.prompts = append(s.prompts, systemPrompt)
	if s.err != nil {
		return nil, s.err
	}
	surface, ok := managedcapabilities.FromContext(ctx)
	if !ok {
		return nil, errors.New("startup probe capability surface missing")
	}
	s.surfaces = append(s.surfaces, surface.Clone())
	resp := s.resp
	if resp == nil {
		resp = &llm.Response{
			CLIInventory:         llm.CLIInventoryValid,
			ProviderVisibleTools: surface.PlannedBindingNames(managedcapabilities.BindingProviderBuiltin),
			MCPVisibleTools:      surface.PlannedBindingNames(managedcapabilities.BindingMCPProvider),
		}
	}
	if len(resp.MCPVisibleTools) == 0 {
		resp.MCPVisibleTools = surface.PlannedBindingNames(managedcapabilities.BindingMCPProvider)
	}
	if len(resp.MCPVisibleTools) > 0 && resp.MCPServers == nil {
		resp.MCPServers = map[string]string{"runtime-tools": "connected"}
	}
	observed, err := llm.ObserveCLIResponseCapabilitySurface(surface, resp)
	if err != nil {
		return nil, err
	}
	if err := llm.ValidateCLIProviderCapabilitySurface(observed, resp); err != nil {
		return nil, errors.New("unexpected visible tool surface: " + err.Error())
	}
	resp.CapabilitySurface = &observed
	return resp, nil
}

func startupProbeDefs() []llm.ToolDefinition {
	return []llm.ToolDefinition{
		{
			Name:        "hidden_tool",
			Description: "Hidden from filtered MCP catalog",
			Schema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"query": map[string]any{"type": "string"}},
				"required":   []any{"query"},
			},
		},
		{
			Name:        "query_entities",
			Description: "Query entities",
			Schema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"query": map[string]any{"type": "string"}},
				"required":   []any{"query"},
			},
		},
		{
			Name:        "health_check",
			Description: "No-input reachability smoke",
			Schema: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}

func startupProbeCaps() map[string]toolcapabilities.Capability {
	return map[string]toolcapabilities.Capability{
		"hidden_tool": {
			Name:               "hidden_tool",
			Visible:            false,
			Callable:           true,
			ContextRequirement: toolcapabilities.ContextRequirementActorContext,
		},
		"query_entities": {
			Name:               "query_entities",
			Visible:            true,
			Callable:           true,
			ContextRequirement: toolcapabilities.ContextRequirementActorContext,
		},
		"health_check": {
			Name:               "health_check",
			Visible:            true,
			Callable:           true,
			ContextRequirement: toolcapabilities.ContextRequirementActorContext,
			StartupProbeMode:   toolcapabilities.StartupProbeModeCallEmptyObject,
		},
	}
}

func setupStartupProbeTransport(t *testing.T, manager *runtimemanager.AgentManager, exec *startupProbeToolExecutor, gatewayToken string) (*runtimemcp.TurnContextRegistry, toolgateway.Binding) {
	t.Helper()
	turns := runtimemcp.NewTurnContextRegistry(runtimeactors.ActorFromContext)
	gateway := runtimemcp.NewGateway(exec, gatewayToken, RuntimeMCPGatewayHooks(nil, nil, func(identity runtimeagentidentity.Identity) (runtimeactors.AgentConfig, bool) {
		cfg, err := manager.ResolveAgentConfig(identity.RunID, identity.AgentID(), identity.FlowInstance())
		return cfg, err == nil
	}, nil, turns))
	server := httptest.NewServer(gateway.Handler())
	t.Cleanup(server.Close)
	t.Setenv("SWARM_CLAUDE_USE_MCP", "1")
	return turns, testToolGatewayBinding(server.URL, "http://host.docker.internal:8081", gatewayToken)
}

func TestValidateClaudeMCPToolsForManagedAgents_SkipsGatewayBindingForAgentFreeSource(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	t.Setenv("SWARM_TOOL_GATEWAY_URL", "")
	t.Setenv("SWARM_TOOL_GATEWAY_TOKEN", "")

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), toolgateway.Binding{}, nil, nil, nil, nil); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_RequiresGatewayBindingForAgentSource(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns := runtimemcp.NewTurnContextRegistry(runtimeactors.ActorFromContext)
	t.Setenv("SWARM_TOOL_GATEWAY_URL", "")
	t.Setenv("SWARM_TOOL_GATEWAY_TOKEN", "")

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource("campaign-coordinator"), toolgateway.Binding{}, nil, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "tool gateway binding is invalid") {
		t.Fatalf("expected gateway binding error, got %v", err)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_RequiresGatewayBindingForRecoveredManagerAgent(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "recovered-agent",
		Role:          "recovered",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns := runtimemcp.NewTurnContextRegistry(runtimeactors.ActorFromContext)
	t.Setenv("SWARM_TOOL_GATEWAY_URL", "")
	t.Setenv("SWARM_TOOL_GATEWAY_TOKEN", "")

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), toolgateway.Binding{}, nil, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "tool gateway binding is invalid") {
		t.Fatalf("expected gateway binding error, got %v", err)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_StartupPromptMatchesCanonicalNormalAgentAssembly(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	agentCfg := runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		Model:         llmselection.ModelAliasRegular,
		ResolvedModel: "sonnet",
		Config:        json.RawMessage(`{}`),
	})
	if err := registerRuntimeTestAgent(manager, agentCfg); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before MCP runtime proof", probe.calls)
	}
	expectedPrompt, err := agentCfg.ProviderPrompt(runtimeagentintent.RuntimeEnvironmentContext())
	if err != nil {
		t.Fatalf("assemble expected startup prompt: %v", err)
	}
	expectedText, err := expectedPrompt.Text()
	if err != nil {
		t.Fatalf("render expected startup prompt: %v", err)
	}
	if !slices.Equal(probe.prompts, []string{expectedText}) {
		t.Fatalf("startup provider prompts = %#v, want exact canonical prompt %q", probe.prompts, expectedText)
	}
	if !slices.Equal(exec.executed, []string{"health_check"}) {
		t.Fatalf("executed = %#v, want health_check tools/call smoke", exec.executed)
	}
	t.Run("checked_start_keeps_native_binding_and_callable_tail", func(t *testing.T) {
		ctx := testAuthorActivityContext(t.Context())
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "schema.yaml"), []byte("stages: []\n"), 0600); err != nil {
			t.Fatal(err)
		}
		artifact, err := sourceartifact.AdmitDirectory(root)
		if err != nil {
			t.Fatal(err)
		}
		source := claudeStartupAgentSource()
		bundle, _ := semanticview.Bundle(source)
		bundle.SourceArtifact = artifact
		credentialStore := testProviderCredentialStore(t, "CLAUDE_CODE_OAUTH_TOKEN", "checked-provider")
		resolver := llm.NewProviderCredentialResolver(credentialStore)
		profile, err := cfg.LLMBackendProfile()
		if err != nil {
			t.Fatal(err)
		}
		credential, err := resolver.Resolve(ctx, profile)
		if err != nil {
			t.Fatal(err)
		}
		contract, err := llm.ProviderContractForProfile(profile)
		if err != nil {
			t.Fatal(err)
		}
		candidates, err := managedProviderPreflightAgentConfigs(manager)
		if err != nil || len(candidates) != 1 {
			t.Fatalf("native candidate census: %v", err)
		}
		target := ManagedProviderCheckTarget{Actor: candidates[0].config, Plan: candidates[0].plan}
		planned, err := llm.CompileManagedCapabilityAdmission(target.Actor, contract, exec.defs, startupProbeCapabilitySet([]string{"hidden_tool", "query_entities", "health_check"}, exec.caps))
		if err != nil {
			t.Fatal(err)
		}
		key, err := providerStartupCheckKey(cfg, credential, artifact.BundleHash(), target, expectedText, planned)
		if err != nil {
			t.Fatal(err)
		}
		configHash, _ := providerCheckHash(cfg)
		targetKey, _ := providerCheckHash(target)
		group, _ := providerStartupCredentialSeal(profile, credential)
		response := &llm.Response{CLIInventory: llm.CLIInventoryValid, MCPServers: map[string]string{"runtime-tools": "connected"}}
		for _, tool := range planned {
			if !tool.Capability.Visible || !tool.Capability.Callable {
				continue
			}
			for _, binding := range tool.Bindings {
				if binding.Kind == managedcapabilities.BindingMCPProvider {
					response.MCPVisibleTools = append(response.MCPVisibleTools, binding.ExactName)
				}
			}
		}
		raw, err := json.Marshal(response)
		if err != nil {
			t.Fatal(err)
		}
		input := providerCheckTestInput{checks: &ManagedProviderBootChecks{
			config: configHash, source: artifact.BundleHash(), starts: map[string]json.RawMessage{key: raw},
			credentialSeals: map[string]llmselection.Profile{group: profile},
			answers:         map[providerStartupAnswerKey]struct{}{{group, target.Actor.ResolvedModel}: {}},
			targets:         map[string]struct{}{targetKey: {}},
		}, credentials: resolver}
		beforeStarts, beforeCalls := len(probe.calls), len(exec.executed)
		if err := validateClaudeMCPToolsForManagedAgents(ctx, cfg, source, binding, probe, turns, exec, manager, input); err != nil {
			t.Fatal(err)
		}
		if len(probe.calls) != beforeStarts || len(exec.executed) != beforeCalls+1 || exec.executed[beforeCalls] != "health_check" {
			t.Fatal("checked start repeated provider work or bypassed the native callable proof")
		}
		if string(input.checks.starts[key]) != string(raw) || response.CapabilitySurface != nil {
			t.Fatal("native consumption mutated raw check evidence or adopted it as authority")
		}
		delete(input.checks.starts, key)
		if err := validateClaudeMCPToolsForManagedAgents(ctx, cfg, source, binding, probe, turns, exec, manager, input); err == nil || len(probe.calls) != beforeStarts || len(exec.executed) != beforeCalls+1 {
			t.Fatalf("missing exact observation permitted a second start or callable dispatch: %v", err)
		}
	})
}

func TestValidateManagedProviderPreflightConsumesRunlessBlueprintBeforeLiveAdmission(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = llmselection.BackendClaudeCLI
	source := claudeStartupAgentSource()
	manager := runtimemanager.NewAgentManagerWithOptions(nil, nil, runtimemanager.AgentManagerOptions{
		ExecutionPosture:  executionposture.Live,
		LLMBackend:        llmselection.BackendClaudeCLI,
		SemanticSource:    source,
		ReceiverExecution: eventreceiver.NormalExecution(),
	})
	if configs := manager.ListAgentConfigs(); len(configs) != 0 {
		t.Fatalf("live agent configs before admission = %#v, want none", configs)
	}
	exec := &startupProbeToolExecutor{defs: startupProbeDefs(), caps: startupProbeCaps()}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, source, binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validate runless managed provider preflight blueprint: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("runless preflight probe calls = %#v, want campaign-coordinator", probe.calls)
	}
	if len(probe.surfaces) != 1 || !probe.surfaces[0].ActorIdentity.IsZero() || probe.surfaces[0].ActorPlan.IsZero() {
		t.Fatalf("normal preflight actor owner = %#v, want one runless plan", probe.surfaces)
	}
}

func TestManagedProviderPreflightKeepsSamePlanLiveRunsDistinct(t *testing.T) {
	manager := newClaudeStartupManager(t)
	const wantCandidateCount = 2
	name, err := runtimeagentidentity.DeclaredName("campaign-coordinator", "workflow:campaign")
	if err != nil {
		t.Fatalf("DeclaredName: %v", err)
	}
	route, err := runtimeagentidentity.PresentRoute("campaign", "campaign-instance", "campaign/main")
	if err != nil {
		t.Fatalf("PresentRoute: %v", err)
	}
	wantRuns := map[string]string{}
	for _, tc := range []struct {
		runID    string
		entityID string
	}{
		{runID: uuid.NewString(), entityID: "campaign-a"},
		{runID: uuid.NewString(), entityID: "campaign-b"},
	} {
		identity, identityErr := runtimeagentidentity.New(tc.runID, name, route)
		if identityErr != nil {
			t.Fatalf("agentidentity.New: %v", identityErr)
		}
		cfg := runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
			ID:            "campaign-coordinator",
			Identity:      identity,
			Role:          "campaign_coordinator",
			FlowPath:      "campaign/main",
			EntityID:      tc.entityID,
			LLMBackend:    llmselection.BackendClaudeCLI,
			Config:        json.RawMessage(`{}`),
			ExecutionMode: runtimeeffects.ExecutionModeLive,
		})
		if registerErr := registerRuntimeTestAgent(manager, cfg); registerErr != nil {
			t.Fatalf("register live run %s: %v", tc.runID, registerErr)
		}
		wantRuns[tc.runID] = tc.entityID
	}

	candidates, err := managedProviderPreflightAgentConfigs(manager)
	if err != nil {
		t.Fatalf("managedProviderPreflightAgentConfigs: %v", err)
	}
	if len(candidates) != wantCandidateCount {
		t.Fatalf("preflight candidates = %#v, want one per live run", candidates)
	}
	checks, err := CompileManagedProviderCheckTargets(manager.ListAgentConfigs(), nil)
	if err != nil || len(checks) != len(candidates) {
		t.Fatalf("read-only target census = %+v, %v", checks, err)
	}
	for i, check := range checks {
		if check.Actor.Identity != candidates[i].config.Identity || check.Plan != candidates[i].plan {
			t.Fatalf("check/runtime owner census differs at %d", i)
		}
		if _, err := check.Actor.Prompt.Text(check.Actor.Intent); err != nil {
			t.Fatalf("check snapshot lost its immutable derived prompt: %v", err)
		}
	}
	checks[0].Actor.Config[0] = '['
	if candidates[0].config.Config[0] != '{' {
		t.Fatal("check target mutation changed the runtime input snapshot")
	}
	conflicting := append([]runtimeactors.AgentConfig(nil), manager.ListAgentConfigs()...)
	other := conflicting[0]
	other.Config = json.RawMessage(`{"different":true}`)
	conflicting = append(conflicting, other)
	if _, err := CompileManagedProviderCheckTargets(conflicting, nil); err == nil {
		t.Fatal("read-only target census accepted conflicting revisions for the same owner")
	}
	for _, candidate := range candidates {
		identity, identityErr := candidate.config.ConcreteIdentity()
		if identityErr != nil {
			t.Fatalf("candidate concrete identity: %v", identityErr)
		}
		wantEntity, ok := wantRuns[identity.RunID]
		if !ok {
			t.Fatalf("candidate run = %q, want one of %#v", identity.RunID, wantRuns)
		}
		if candidate.config.EntityID != wantEntity {
			t.Fatalf("candidate %s entity = %q, want %q", identity.Description(), candidate.config.EntityID, wantEntity)
		}
		if gotPlan, planErr := identity.Plan(); planErr != nil || gotPlan.Normalize() != candidate.plan.Normalize() {
			t.Fatalf("candidate %s plan = %#v err=%v, want %#v", identity.Description(), candidate.plan, planErr, gotPlan)
		}
		delete(wantRuns, identity.RunID)
	}
	if len(wantRuns) != 0 {
		t.Fatalf("unexamined live runs = %#v", wantRuns)
	}
	t.Run("one_answer_per_model_and_credential_and_stale_inputs", func(t *testing.T) {
		var calls atomic.Int32
		var refused atomic.Bool
		var modelRefusal atomic.Int32
		var retainedCalls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer check-credential" {
				t.Errorf("wrong provider request identity: path=%s", r.URL.Path)
			}
			w.Header().Set("Content-Type", "application/json")
			if refused.Load() {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":{"message":"rejected check-credential"}}`))
				return
			}
			var body struct{ Model string }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			switch body.Model {
			case "check-model":
			case "retained-model":
				retainedCalls.Add(1)
				if status := modelRefusal.Load(); status != 0 {
					w.WriteHeader(int(status))
					_, _ = w.Write([]byte(`{"error":{"message":"model not served for this credential"}}`))
					return
				}
			default:
				t.Errorf("unexpected startup model %q", body.Model)
			}
			_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
		}))
		defer server.Close()
		cfg := &config.Config{LLM: config.LLMConfig{Backend: llmselection.BackendOpenAICompatible,
			Models: llmselection.ModelAliases{
				llmselection.ModelAliasRegular: {llmselection.BackendOpenAICompatible: "check-model"},
				llmselection.ModelAliasCheap:   {llmselection.BackendOpenAICompatible: "check-model"},
			},
			OpenAICompatible: config.OpenAICompatibleConfig{BaseURL: server.URL + "/v1"},
		}}
		profile, err := cfg.LLMBackendProfile()
		if err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "schema.yaml"), []byte("stages: []\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		artifact, err := sourceartifact.AdmitDirectory(root)
		if err != nil {
			t.Fatal(err)
		}
		source := semanticview.Wrap(&runtimecontracts.WorkflowContractBundle{SourceArtifact: artifact})
		var targets []ManagedProviderCheckTarget
		for i, candidate := range candidates {
			actor := candidate.config
			actor.LLMBackend, actor.Model = profile.ID, llmselection.ModelAliasRegular
			if i != 0 {
				actor.Model = llmselection.ModelAliasCheap
			}
			resolved, err := llm.ResolveAgentExecution(executionposture.Live, profile, cfg.LLM.Models, actor)
			if err != nil {
				t.Fatal(err)
			}
			targets = append(targets, ManagedProviderCheckTarget{Actor: resolved.Actor, Plan: candidate.plan})
		}
		credentialKey := llm.ProviderCredentialKey(profile)
		t.Setenv(credentialKey, "")
		credentials := testProviderCredentialStore(t, credentialKey, "check-credential")
		options := WorkflowContractValidationOptions{LLMProfile: profile, ProviderCredentials: credentials}
		checks, err := ObserveManagedProviderBootChecks(context.Background(), cfg, source, options, targets, nil, nil, nil, "")
		if err != nil || calls.Load() != 1 {
			t.Fatalf("two aliases for one concrete model made %d calls: %v", calls.Load(), err)
		}
		resolver := llm.NewProviderCredentialResolver(credentials)
		if err := checks.ValidateConfiguration(context.Background(), cfg, resolver); err != nil {
			t.Fatal(err)
		}
		t.Run("injected_observer_has_no_real_dispatch", func(t *testing.T) {
			var observed atomic.Int32
			base := startupAnswerRuntimeWithoutObserver{}
			fake := startupAnswerRuntimeObserver{startupAnswerRuntimeWithoutObserver: base, calls: &observed}
			if _, err := ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, targets, nil, nil, nil, "", fake); err != nil || observed.Load() != 1 || calls.Load() != 1 {
				t.Fatalf("injected group used a hidden real transport: observed=%d requests=%d err=%v", observed.Load(), calls.Load(), err)
			}
			fault := errors.New("startup observer refused")
			fake.err = fault
			if _, err := ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, targets, nil, nil, nil, "", fake); !errors.Is(err, fault) || calls.Load() != 1 {
				t.Fatalf("observer failure escaped or fell through to HTTP: %v", err)
			}
			if _, err := ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, targets, nil, nil, nil, "", base); err == nil || !strings.Contains(err.Error(), "startup answer observer") || calls.Load() != 1 {
				t.Fatalf("unsupported injection used real transport: %v", err)
			}
		})
		var required []managedProviderPreflightAgent
		for _, target := range targets {
			required = append(required, managedProviderPreflightAgent{config: target.Actor, plan: target.Plan})
		}
		if err := checks.validateTargets(context.Background(), cfg, resolver, required); err != nil {
			t.Fatal(err)
		}
		for _, missing := range []string{"target", "credential seal", "answer"} {
			copy := *checks
			switch missing {
			case "target":
				copy.targets = nil
			case "credential seal":
				copy.credentialSeals = nil
			case "answer":
				copy.answers = nil
			}
			if err := copy.validateTargets(context.Background(), cfg, resolver, required); err == nil {
				t.Fatalf("missing %s coverage accepted an unchecked API target", missing)
			}
		}
		copy := *cfg
		copy.LLM.OpenAICompatible.BaseURL += "/changed"
		if err := checks.ValidateConfiguration(context.Background(), &copy, resolver); err == nil {
			t.Fatal("changed check inputs reused a paid observation")
		}
		if err := credentials.Set(context.Background(), credentialKey, "changed-credential"); err != nil {
			t.Fatal(err)
		}
		if err := checks.ValidateConfiguration(context.Background(), cfg, resolver); err == nil || calls.Load() != 1 {
			t.Fatalf("changed credential did not refuse without a hidden second call: calls=%d err=%v", calls.Load(), err)
		}
		if err := credentials.Set(t.Context(), credentialKey, "check-credential"); err != nil {
			t.Fatal(err)
		}
		refused.Store(true)
		_, err = ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, targets, nil, nil, nil, "")
		failure, ok := runtimefailures.As(err)
		if !ok || failure.Failure.Class != runtimefailures.ClassAuthenticationNeeded || strings.Contains(err.Error(), "check-credential") || calls.Load() != 2 {
			t.Fatalf("startup provider refusal lost its class, leaked its credential or repeated: calls=%d", calls.Load())
		}
		refused.Store(false)
		// Both retained actors admitted the old concrete model before their aliases
		// moved. A newly admitted run uses the current concrete model instead.
		live := targets[0]
		live.Actor.Identity, err = runtimeagentidentity.New(uuid.NewString(), name, route)
		if err != nil {
			t.Fatal(err)
		}
		distinct := []ManagedProviderCheckTarget{live}
		for _, retained := range targets {
			retained.Actor.ResolvedModel = "retained-model"
			distinct = append(distinct, retained)
		}
		checks, err = ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, distinct, nil, nil, nil, "")
		if err != nil || len(checks.answers) != 2 || calls.Load() != 4 || retainedCalls.Load() != 1 {
			t.Fatalf("model census calls=%d retained=%d err=%v", calls.Load(), retainedCalls.Load(), err)
		}
		required = nil
		for _, target := range distinct {
			required = append(required, managedProviderPreflightAgent{config: target.Actor, plan: target.Plan})
		}
		if err := checks.validateTargets(t.Context(), cfg, resolver, required); err != nil {
			t.Fatal(err)
		}
		for key := range checks.answers {
			if key.concreteModel == "retained-model" {
				delete(checks.answers, key)
			}
		}
		if err := checks.validateTargets(t.Context(), cfg, resolver, required); err == nil || calls.Load() != 4 {
			t.Fatalf("missing concrete receipt reused the other model's answer: %v", err)
		}
		for _, status := range []int{http.StatusForbidden, http.StatusNotFound} {
			modelRefusal.Store(int32(status))
			before, beforeRetained := calls.Load(), retainedCalls.Load()
			admitted, err := ObserveManagedProviderBootChecks(t.Context(), cfg, source, options, distinct, nil, nil, nil, "")
			failure, ok := runtimefailures.As(err)
			if admitted != nil || !ok || failure.Failure.Detail.Attributes["status"] != status || calls.Load() != before+2 || retainedCalls.Load() != beforeRetained+1 {
				t.Fatalf("startup did not refuse the retained model's HTTP %d without retry: %v", status, err)
			}
		}
	})

	cfg := &config.Config{LLM: config.LLMConfig{Backend: llmselection.BackendClaudeCLI}}
	regularWorkspaceCalls := 0
	admissionWorkspaceCalls := 0
	workspaces := claudeStartupCapabilityWorkspaceStub{
		regularCalls: &regularWorkspaceCalls, admissionCalls: &admissionWorkspaceCalls,
	}
	if err := validateClaudeManagedAgentWorkspaces(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), workspaces, manager); err != nil {
		t.Fatalf("validate live-run workspaces: %v", err)
	}
	if regularWorkspaceCalls != 0 || admissionWorkspaceCalls != wantCandidateCount {
		t.Fatalf("workspace resolutions = regular:%d admission:%d, want 0/%d", regularWorkspaceCalls, admissionWorkspaceCalls, wantCandidateCount)
	}

	exec := &startupProbeToolExecutor{defs: startupProbeDefs(), caps: startupProbeCaps()}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}
	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validate live-run managed provider preflight: %v", err)
	}
	if len(probe.calls) != wantCandidateCount || len(probe.surfaces) != wantCandidateCount {
		t.Fatalf("provider preflight calls/surfaces = %d/%d, want %d/%d", len(probe.calls), len(probe.surfaces), wantCandidateCount, wantCandidateCount)
	}
	for _, surface := range probe.surfaces {
		if !surface.ActorIdentity.IsZero() || surface.ActorPlan.IsZero() {
			t.Fatalf("normal startup surface actor owner = %#v, want runless plan projection after run-scoped candidate census", surface)
		}
	}
}

type startupAnswerRuntimeWithoutObserver struct{ llm.NoopRuntime }

func (startupAnswerRuntimeWithoutObserver) ProviderContract() llm.ProviderContract {
	return llm.OpenAICompatibleProviderContract()
}

type startupAnswerRuntimeObserver struct {
	startupAnswerRuntimeWithoutObserver
	calls *atomic.Int32
	err   error
}

func (r startupAnswerRuntimeObserver) ObserveStartupAnswer(context.Context, llmselection.Profile, llmselection.ResolvedModel) ([]byte, error) {
	r.calls.Add(1)
	return []byte(`{"choices":[{"message":{"role":"assistant","content":"ready"},"finish_reason":"stop"}]}`), r.err
}

func TestValidateClaudeMCPToolsForManagedAgents_RequiresCLIStartupProbeForMCPOnlySurface(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, nil, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "claude cli startup probe is required") {
		t.Fatalf("expected required CLI startup probe error, got %v", err)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no MCP tools/call before CLI startup proof", exec.executed)
	}
}

func TestManagedProviderPreflightRejectsExecutableForkBeforeProviderResolution(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = llmselection.BackendClaudeCLI
	manager := newClaudeStartupManager(t)
	agent := runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ID: "campaign-coordinator", Role: "campaign_coordinator"})
	if err := registerRuntimeTestAgent(manager, agent); err != nil {
		t.Fatal(err)
	}
	profile, err := cfg.LLMBackendProfile()
	if err != nil {
		t.Fatal(err)
	}
	// This runtime cannot probe startup. Executable authority rejection must precede that error.
	runtimes, err := llm.NewAgentRuntimeSet(profile, llm.RuntimeFactory{}, llm.NewNoopRuntime(llm.ClaudeCLIProviderContract()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = ValidateManagedProviderPreflight(
		testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentFreeSource(), toolgateway.Binding{},
		runtimes, nil, nil, manager, ManagedProviderPreflightAuthority{
			ExecutionKind: managedcapabilities.ExecutionSelectedContractFork, RunID: uuid.NewString(),
		},
	)
	if err == nil || !strings.Contains(err.Error(), "requires non-executable preparation") {
		t.Fatalf("executable preflight error = %v, want rejection before provider resolution", err)
	}
}

func TestValidateManagedProviderPreflightFailsClosedWhenLiveClaudeRuntimeLacksStartupProbe(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = llmselection.BackendClaudeCLI
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	profile, err := cfg.LLMBackendProfile()
	if err != nil {
		t.Fatalf("LLMBackendProfile: %v", err)
	}
	runtimes, err := llm.NewAgentRuntimeSet(profile, llm.RuntimeFactory{}, llm.NewNoopRuntime(llm.ClaudeCLIProviderContract()))
	if err != nil {
		t.Fatalf("NewAgentRuntimeSet: %v", err)
	}
	_, err = ValidateManagedProviderPreflight(
		testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), toolgateway.Binding{},
		runtimes, nil, nil, manager, ManagedProviderPreflightAuthority{},
	)
	if err == nil || !strings.Contains(err.Error(), "declares startup visible tool probe but does not implement it") {
		t.Fatalf("ValidateManagedProviderPreflight error = %v, want typed provider-contract rejection", err)
	}
}

func TestClaudeStartupCensusesScopedAgentsHiddenByAmbiguousAlias(t *testing.T) {
	source := ambiguousScopedClaudeStartupSource(t)
	cfg := &config.Config{LLM: config.LLMConfig{Backend: llmselection.BackendClaudeCLI}}
	err := ValidateDeclaredAgentModelAdmission(executionposture.Live, cfg, source)
	if err == nil || !strings.Contains(err.Error(), "flow packages/project-a agent shared-worker") || !strings.Contains(err.Error(), "missing-live-alias") {
		t.Fatalf("model alias validation error = %v, want hidden scoped declaration", err)
	}
}

func ambiguousScopedClaudeStartupSource(t *testing.T) semanticview.Source {
	t.Helper()
	root := t.TempDir()

	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "packages", "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "state.yaml"), "item_id: string\n")
	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "agents.yaml"), `
root-mock:
  model: regular
  intent:
    inline: Exercise the mocked Claude startup census.
  mock:
    kind: python
    module: mocks/root-mock.py
`)
	writeAgentFreeRuntimeFixtureFile(t, filepath.Join(root, "mocks", "root-mock.py"), "def handle(input):\n    return {'text': 'mock'}\n")
	for _, project := range []struct {
		name  string
		model string
	}{
		{name: "project-a", model: "missing-live-alias"},
		{name: "project-b", model: "regular"},
	} {
		dir := filepath.Join(root, "packages", project.name)
		writeAgentFreeRuntimeFixtureFile(t, filepath.Join(dir, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")

		writeAgentFreeRuntimeFixtureFile(t, filepath.Join(dir, "agents.yaml"), "shared-worker:\n  model: "+project.model+"\n  intent:\n    inline: Exercise the scoped Claude startup census.\n")
	}
	repoRoot := runtimepipeline.WorkflowRepoRoot()
	bundle, err := runtimecontracts.LoadWorkflowContractBundleWithOverrides(repoRoot, root, runtimecontracts.DefaultPlatformSpecFile(repoRoot))
	if err != nil {
		t.Fatalf("LoadWorkflowContractBundleWithOverrides: %v", err)
	}
	return semanticview.Wrap(bundle)
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedWhenMCPOnlyCLIStartupProbeFails(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{err: errors.New("claude: command not found")}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "claude cli startup probe failed") || !strings.Contains(err.Error(), "claude: command not found") {
		t.Fatalf("expected CLI startup probe failure, got %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup probe for MCP-only surface", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no MCP tools/call after CLI startup proof failure", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_SeparatesStaticInventoryFromNoCurrentTurnSurface(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "analysis-agent",
		Role:          "analysis",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "emit_vertical_derived", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
			{Name: "read_vertical", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
			{Name: "save_vertical_scores", Schema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "object"}}}},
			{Name: "update_vertical_scores_signal_strength", Schema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "number"}}}},
		},
		contextDefs: []llm.ToolDefinition{
			{Name: "emit_vertical_derived", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
		},
		caps: map[string]toolcapabilities.Capability{
			"emit_vertical_derived":                  {Name: "emit_vertical_derived", Kind: toolcapabilities.KindEmit, Visible: true, Callable: true},
			"read_vertical":                          {Name: "read_vertical", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
			"save_vertical_scores":                   {Name: "save_vertical_scores", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
			"update_vertical_scores_signal_strength": {Name: "update_vertical_scores_signal_strength", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
		},
		contextCaps: map[string]toolcapabilities.Capability{
			"emit_vertical_derived": {Name: "emit_vertical_derived", Kind: toolcapabilities.KindEmit, Visible: true, Callable: true},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"analysis-agent"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before MCP visibility proof", probe.calls)
	}
	if exec.contextDefCalls == 0 || exec.contextCapsCalls == 0 {
		t.Fatalf("expected startup MCP proof to consume context-aware surface, defCalls=%d capCalls=%d", exec.contextDefCalls, exec.contextCapsCalls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want visibility-only proof for no-current generated entity tools", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_AllowsEmptyConcreteSurfaceWhenStaticInventoryIsGeneratedCurrentEntityOnly(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "validation-agent",
		Role:          "validation",
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "read_validation_case", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
			{Name: "save_validation_case_mvp_spec", Schema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "object"}}}},
			{Name: "update_validation_case_mvp_spec_summary", Schema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "string"}}}},
		},
		contextDefs: []llm.ToolDefinition{},
		caps: map[string]toolcapabilities.Capability{
			"read_validation_case":                    {Name: "read_validation_case", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
			"save_validation_case_mvp_spec":           {Name: "save_validation_case_mvp_spec", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
			"update_validation_case_mvp_spec_summary": {Name: "update_validation_case_mvp_spec_summary", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementTurnContext},
		},
		contextCaps: map[string]toolcapabilities.Capability{},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"validation-agent"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof for empty concrete MCP surface", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no callable startup probe for empty concrete surface", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_AcceptsExplicitValidationOnlyProbeOutcome(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		Config:        json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
		execErrs: map[string]error{
			"health_check": runtimefailures.New(runtimefailures.ClassSchemaInvalid, "invalid_tool_input", "tool-executor", "exec_health_check_input", nil),
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before validation-only MCP call", probe.calls)
	}
	if !slices.Equal(exec.executed, []string{"health_check"}) {
		t.Fatalf("executed = %#v, want health_check tools/call smoke", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedOnConfiguredGatewayTokenMismatch(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "market-research-agent",
		Role:          "market_research",
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	binding.Token = "wrong-token"
	probe := &startupVisibleSurfaceProbeStub{}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "not runtime-owned") {
		t.Fatalf("expected construction provenance error, got %v", err)
	}
	if len(probe.calls) != 0 {
		t.Fatalf("probe calls = %#v, want rejection before provider startup proof", probe.calls)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_AcceptsFullyDeniedToolPlan(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{{
			Name:   "query_entities",
			Schema: map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}, "required": []any{"query"}},
		}},
		caps: map[string]toolcapabilities.Capability{
			"query_entities": {
				Name:               "query_entities",
				Visible:            false,
				Callable:           true,
				ContextRequirement: toolcapabilities.ContextRequirementActorContext,
			},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err != nil {
		t.Fatalf("fully denied tool plan: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before empty visible-surface failure", probe.calls)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_SeparatesProviderNativeSurfaceFromFallbackDenial(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		NativeTools: runtimeactors.NativeToolConfig{
			FileIO:    true,
			Bash:      true,
			WebSearch: true,
		},
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "read_file", Schema: map[string]any{"type": "object"}},
			{Name: "write_file", Schema: map[string]any{"type": "object"}},
			{Name: "bash", Schema: map[string]any{"type": "object"}},
			{Name: "web_search", Schema: map[string]any{"type": "object"}},
		},
		caps: map[string]toolcapabilities.Capability{
			"read_file":  {Name: "read_file", DenialReason: "provider-native fallback is not admitted"},
			"write_file": {Name: "write_file", DenialReason: "provider-native fallback is not admitted"},
			"bash":       {Name: "bash", DenialReason: "provider-native fallback is not admitted"},
			"web_search": {Name: "web_search", DenialReason: "provider-native fallback is not admitted"},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{
		resp: &llm.Response{
			VisibleTools:         []string{"Bash", "Read", "Write", "Edit", "WebFetch", "WebSearch"},
			CLIInventory:         llm.CLIInventoryValid,
			ProviderVisibleTools: []string{"Bash", "Read", "Write", "Edit", "WebFetch", "WebSearch"},
		},
	}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want startup visible-surface probe", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no MCP startup probe for native-only surface", exec.executed)
	}
	if len(exec.contextCapNames) != 1 || len(exec.contextCapNames[0]) != 0 {
		t.Fatalf("concrete executor capability queries = %#v, want provider-native names excluded", exec.contextCapNames)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_ComparesProviderNativeSurfaceOnly(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "trend-research-agent",
		Role:          "trend_research",
		NativeTools: runtimeactors.NativeToolConfig{
			WebSearch: true,
		},
		Config: json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "query_entities", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
			{Name: "emit_trend_identified", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
		},
		caps: map[string]toolcapabilities.Capability{
			"query_entities":        {Name: "query_entities", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementActorContext},
			"emit_trend_identified": {Name: "emit_trend_identified", Kind: toolcapabilities.KindEmit, Visible: true, Callable: true},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{
		resp: &llm.Response{
			VisibleTools:         []string{"WebFetch", "WebSearch"},
			CLIInventory:         llm.CLIInventoryValid,
			ProviderVisibleTools: []string{"WebFetch", "WebSearch"},
		},
	}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"trend-research-agent"}) {
		t.Fatalf("probe calls = %#v, want startup visible-surface probe", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want MCP visibility-only proof when no explicit safe startup call exists", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedOnUnexpectedProviderNativeTool(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "trend-research-agent",
		Role:          "trend_research",
		NativeTools: runtimeactors.NativeToolConfig{
			WebSearch: true,
		},
		Config: json.RawMessage(`{}`),
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "query_entities", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
			{Name: "emit_trend_identified", Schema: map[string]any{"type": "object", "properties": map[string]any{}}},
		},
		caps: map[string]toolcapabilities.Capability{
			"query_entities":        {Name: "query_entities", Visible: true, Callable: true, ContextRequirement: toolcapabilities.ContextRequirementActorContext},
			"emit_trend_identified": {Name: "emit_trend_identified", Kind: toolcapabilities.KindEmit, Visible: true, Callable: true},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{
		resp: &llm.Response{
			VisibleTools:         []string{"WebSearch", "Bash"},
			CLIInventory:         llm.CLIInventoryValid,
			ProviderVisibleTools: []string{"WebSearch", "Bash"},
		},
	}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "unexpected visible tool surface") {
		t.Fatalf("expected provider-native visible-surface mismatch, got %v", err)
	}
	if !slices.Equal(probe.calls, []string{"trend-research-agent"}) {
		t.Fatalf("probe calls = %#v, want startup visible-surface probe", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no MCP startup probe after provider-native mismatch", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedWhenNativeBuiltinVisibleSurfaceMismatches(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
		Role:          "campaign_coordinator",
		NativeTools: runtimeactors.NativeToolConfig{
			FileIO: true,
		},
	})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{
			{Name: "read_file", Schema: map[string]any{"type": "object"}},
			{Name: "write_file", Schema: map[string]any{"type": "object"}},
		},
		caps: map[string]toolcapabilities.Capability{
			"read_file":  {Name: "read_file", Visible: true, Callable: true},
			"write_file": {Name: "write_file", Visible: true, Callable: true},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{
		resp: &llm.Response{
			VisibleTools:         []string{"Read"},
			CLIInventory:         llm.CLIInventoryValid,
			ProviderVisibleTools: []string{"Read"},
		},
	}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "unexpected visible tool surface") {
		t.Fatalf("expected visible tool surface mismatch, got %v", err)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no MCP startup probe for mismatched native-only surface", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_UsesVisibilityOnlyWhenNoExplicitSafeStartupCallExists(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	for _, tc := range []struct {
		name string
	}{
		{
			name: "structured_invalid_tool_input",
		},
		{
			name: "plain_required_field_message",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := newClaudeStartupManager(t)
			if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
				t.Fatalf("SpawnAgent: %v", err)
			}
			exec := &startupProbeToolExecutor{
				defs: []llm.ToolDefinition{{
					Name:   "query_entities",
					Schema: map[string]any{"type": "object", "properties": map[string]any{"query": map[string]any{"type": "string"}}, "required": []any{"query"}},
				}},
				caps: map[string]toolcapabilities.Capability{
					"query_entities": {
						Name:               "query_entities",
						Visible:            true,
						Callable:           true,
						ContextRequirement: toolcapabilities.ContextRequirementActorContext,
					},
				},
			}
			turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
			probe := &startupVisibleSurfaceProbeStub{}

			if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
				t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
			}
			if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
				t.Fatalf("probe calls = %#v, want CLI startup proof before MCP visibility-only proof", probe.calls)
			}
			if len(exec.executed) != 0 {
				t.Fatalf("executed = %#v, want visibility-only startup proof for required-input-only surface", exec.executed)
			}
		})
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_DoesNotCallSchemaOnlyEmptyObjectTool(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "lifecycle-coordinator", Role: "lifecycle_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{{
			Name:   "query_entities",
			Schema: map[string]any{"type": "object", "properties": map[string]any{}},
		}},
		caps: map[string]toolcapabilities.Capability{
			"query_entities": {
				Name:               "query_entities",
				Visible:            true,
				Callable:           true,
				ContextRequirement: toolcapabilities.ContextRequirementActorContext,
			},
		},
		execErrs: map[string]error{
			"query_entities": errors.New("flow-owned entity contract is not available for actor lifecycle-coordinator"),
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"lifecycle-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before schema-only MCP proof", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want query_entities visibility-only despite empty-object schema", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_UsesVisibilityOnlyWhenVisibleToolsAreEmitOnly(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{{
			Name:   "emit_category_assessed",
			Schema: map[string]any{"type": "object", "properties": map[string]any{}},
		}},
		caps: map[string]toolcapabilities.Capability{
			"emit_category_assessed": {
				Name:               "emit_category_assessed",
				Kind:               toolcapabilities.KindEmit,
				Visible:            true,
				Callable:           true,
				ContextRequirement: toolcapabilities.ContextRequirementActorContext,
			},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	if err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager); err != nil {
		t.Fatalf("validateClaudeMCPToolsForManagedAgents: %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before emit-only MCP proof", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want visibility-only startup proof for emit-only surface", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedWhenExplicitProbeSafeToolRequiresInput(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: []llm.ToolDefinition{{
			Name:   "health_check",
			Schema: map[string]any{"type": "object", "properties": map[string]any{"probe": map[string]any{"type": "string"}}, "required": []any{"probe"}},
		}},
		caps: map[string]toolcapabilities.Capability{
			"health_check": {
				Name:             "health_check",
				Visible:          true,
				Callable:         true,
				StartupProbeMode: toolcapabilities.StartupProbeModeCallEmptyObject,
			},
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	if err == nil || !strings.Contains(err.Error(), "call_empty_object") {
		t.Fatalf("expected explicit probe-safe schema mismatch error, got %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before explicit startup probe policy failure", probe.calls)
	}
	if len(exec.executed) != 0 {
		t.Fatalf("executed = %#v, want no tools/call smoke for invalid explicit startup probe policy", exec.executed)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedOnUnexpectedCallableProbeError(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
		execErrs: map[string]error{
			"health_check": errors.New("unexpected tool failure"),
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	failure, ok := runtimefailures.As(err)
	if !ok || failure.Failure.Class != runtimefailures.ClassInternalFailure || failure.Failure.Detail.Code != "unclassified_runtime_error" {
		t.Fatalf("expected unexpected callable probe error, got %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before callable probe failure", probe.calls)
	}
}

func TestValidateClaudeMCPToolsForManagedAgents_FailsClosedOnGenericPhraseNonValidationProbeError(t *testing.T) {
	cfg := &config.Config{}
	cfg.LLM.Backend = "claude_cli"
	manager := newClaudeStartupManager(t)
	if err := registerRuntimeTestAgent(manager, runtimeTestAgentConfig(t, runtimeactors.AgentConfig{ExecutionMode: "live", ID: "campaign-coordinator", Role: "campaign_coordinator"})); err != nil {
		t.Fatalf("SpawnAgent: %v", err)
	}
	exec := &startupProbeToolExecutor{
		defs: startupProbeDefs(),
		caps: startupProbeCaps(),
		execErrs: map[string]error{
			"health_check": errors.New("schema validation failed: execution path must be enabled before use"),
		},
	}
	turns, binding := setupStartupProbeTransport(t, manager, exec, "gateway-token")
	probe := &startupVisibleSurfaceProbeStub{}

	err := validateClaudeMCPToolsForManagedAgents(testAuthorActivityContext(context.Background()), cfg, claudeStartupAgentSource(), binding, probe, turns, exec, manager)
	failure, ok := runtimefailures.As(err)
	if !ok || failure.Failure.Class != runtimefailures.ClassInternalFailure || failure.Failure.Detail.Code != "unclassified_runtime_error" {
		t.Fatalf("expected generic phrase non-validation probe error, got %v", err)
	}
	if !slices.Equal(probe.calls, []string{"campaign-coordinator"}) {
		t.Fatalf("probe calls = %#v, want CLI startup proof before generic callable probe failure", probe.calls)
	}
}
