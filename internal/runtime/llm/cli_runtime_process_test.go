package llm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/config"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	workspace "github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
)

type workspaceResolverStub struct {
	target          *workspace.Target
	err             error
	admissionTarget *workspace.Target
	admissionErr    error
}

func beginClaudeTestCompletion(t *testing.T, parent context.Context, request string) (*effecttest.Harness, context.Context, *completionDispatch) {
	t.Helper()
	harness := effecttest.New()
	ctx := llmTestWorkContext(t, managedEffectHarnessContext(t, harness, t.Name()))
	if actor, ok := runtimeactors.ActorFromContext(parent); ok {
		ctx = runtimeactors.WithActor(ctx, actor)
	}
	profile, model := testClaudeProviderSelection(t)
	ctx = withEffectTestRequest(t, ctx, profile, model)
	attempt, err := beginManagedTestCompletion(t, ctx, "claude_cli", []byte(request))
	if err != nil {
		t.Fatalf("authorize claude completion: %v", err)
	}
	dispatch := newCompletionDispatch(attempt, "")
	dispatch.providerModel = model
	return harness, ctx, dispatch
}

func settleClaudeTestCompletionFailure(t *testing.T, harness *effecttest.Harness, ctx context.Context, dispatch *completionDispatch, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("claude completion unexpectedly succeeded")
	}
	state, ok := harness.StateForAdapter("claude_cli")
	if !ok || state == runtimeeffects.StateSettled || state == runtimeeffects.StateTerminalFailure || state == runtimeeffects.StateOutcomeUncertain {
		t.Fatalf("low-level completion primitive settled independently: state=%q present=%t", state, ok)
	}
	profile, _ := testClaudeProviderSelection(t)
	failure := runtimefailures.FromError(err, "claude-cli-test", "settle_completion")
	target := dispatch.handle.Attempt().Authority.Target
	surface, ok := managedcapabilities.FromContext(ctx)
	if !ok {
		t.Fatal("managed capability surface is missing from Claude completion context")
	}
	turn := AgentTurnRecord{
		AgentID: target.AgentID, Identity: target.AgentIdentity,
		Memory: target.Memory, SessionID: target.SessionID, RunID: target.RunID, EntityID: target.EntityID,
		FlowInstance: target.FlowInstance, CapabilitySurface: &surface, Failure: &failure.Failure,
	}
	settlementCtx := harness.CompletionContext("claude-shared-settlement")
	if _, settleErr := settleCompletionTurn(
		settlementCtx, dispatch, target.ID, turn, nil, profile, claudeFailureUsage(err),
		claudeCompletionFailureState(err), &failure.Failure, nil,
	); settleErr != nil {
		settlementFailure, _ := runtimefailures.As(settleErr)
		t.Fatalf("settle Claude completion: %#v", settlementFailure)
	}
	if dispatch.invocation == completionProviderInvocationNotStarted {
		if got := harness.CompletionCount(); got != 0 {
			t.Fatalf("turn-bearing settlements = %d, want 0", got)
		}
		if got := harness.ProjectedSpendCount(); got != 0 {
			t.Fatalf("projected spend settlements = %d, want 0", got)
		}
	}
}

func (s workspaceResolverStub) ResolveWorkspace(context.Context, runtimeactors.AgentConfig) (*workspace.Target, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.target, nil
}

func (s workspaceResolverStub) ResolveWorkspaceForCapabilityAdmission(context.Context, runtimeactors.AgentConfig) (*workspace.Target, error) {
	if s.admissionErr != nil {
		return nil, s.admissionErr
	}
	if s.admissionTarget != nil {
		return s.admissionTarget, nil
	}
	return s.ResolveWorkspace(context.Background(), runtimeactors.AgentConfig{})
}

func TestClaudeCLIRuntimeResolveWorkspace_RequiresResolver(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
	})

	_, err := runtime.resolveWorkspace(ctx)
	if !errors.Is(err, ErrClaudeWorkspaceRequired) {
		t.Fatalf("expected ErrClaudeWorkspaceRequired, got %v", err)
	}
}

func TestClaudeCLIRuntimeResolveWorkspace_RequiresContainerTarget(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", workspaceResolverStub{}, nil, nil)
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
	})

	_, err := runtime.resolveWorkspace(ctx)
	if !errors.Is(err, ErrClaudeWorkspaceRequired) {
		t.Fatalf("expected ErrClaudeWorkspaceRequired, got %v", err)
	}
}

func TestClaudeCLIRuntimeResolveWorkspaceForCapabilityAdmissionUsesNonExecutingResolver(t *testing.T) {
	resolver := workspaceResolverStub{
		err: errors.New("execution resolver was called"),
		admissionTarget: &workspace.Target{
			Backend: workspace.BackendDocker, Container: "admission-container", Workdir: "/workspace",
		},
	}
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", resolver, nil, nil)
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{
		ExecutionMode: "live",
		ID:            "campaign-coordinator",
	})

	request, err := workspace.ClaudeProbeState("33333333-3333-4333-8333-333333333333")
	if err != nil {
		t.Fatal(err)
	}
	actor, _ := runtimeactors.ActorFromContext(ctx)
	target, err := runtime.resolveClaudeState(ctx, actor, request, "")
	if err != nil {
		t.Fatalf("resolveWorkspaceForCapabilityAdmission: %v", err)
	}
	if target.Container != "admission-container" {
		t.Fatalf("capability admission target = %#v", target)
	}
	if _, err := runtime.resolveWorkspace(ctx); err == nil || !strings.Contains(err.Error(), "execution resolver was called") {
		t.Fatalf("execution resolveWorkspace error = %v", err)
	}
}

func TestClaudeCLIRuntimeContinueSession_RejectsHostFallbackWhenTargetMissing(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	session := &Session{
		ID:      "sess-1",
		AgentID: "campaign-coordinator",
	}

	harness, ctx, dispatch := beginClaudeTestCompletion(t, unmanagedLLMTestContext(), "hello")
	profile, model := testClaudeProviderSelection(t)
	_, err := runtime.runWithPreparedInput(ctx, nil, nil, "hello", MonitorTurnMeta{}, dispatch, profile, model)
	settleClaudeTestCompletionFailure(t, harness, ctx, dispatch, err)
	if !errors.Is(err, ErrClaudeWorkspaceRequired) {
		t.Fatalf("expected ErrClaudeWorkspaceRequired, got %v", err)
	}

	_ = session
}

func TestClaudeCLIRuntimeRejectsHostWorkspaceBackend(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	target := &workspace.Target{
		Workdir: t.TempDir(),
		Backend: workspace.BackendHost,
	}

	harness, ctx, dispatch := beginClaudeTestCompletion(t, unmanagedLLMTestContext(), "hello")
	profile, model := testClaudeProviderSelection(t)
	_, err := runtime.runWithPreparedInput(ctx, nil, target, "hello", MonitorTurnMeta{}, dispatch, profile, model)
	settleClaudeTestCompletionFailure(t, harness, ctx, dispatch, err)
	if !errors.Is(err, ErrClaudeWorkspaceRequired) {
		t.Fatalf("runWithInput error = %v, want ErrClaudeWorkspaceRequired", err)
	}
	if !strings.Contains(err.Error(), "host workspace backend does not support Claude CLI execution yet") {
		t.Fatalf("runWithInput error = %v, want host backend fail-closed diagnostic", err)
	}
}

func TestClaudeCLIRuntimeWorkspaceCommandRejectsHostWorkspaceBackend(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	target := &workspace.Target{
		Workdir: t.TempDir(),
		Backend: workspace.BackendHost,
	}

	_, _, exitCode, err := runtime.runWorkspaceCommand(unmanagedLLMTestContext(), target, "", "sh", "-lc", "true")
	if !errors.Is(err, ErrClaudeWorkspaceRequired) {
		t.Fatalf("runWorkspaceCommand error = %v, want ErrClaudeWorkspaceRequired", err)
	}
	if !strings.Contains(err.Error(), "host workspace backend does not support Claude CLI execution yet") {
		t.Fatalf("runWorkspaceCommand error = %v, want host backend fail-closed diagnostic", err)
	}
	if exitCode != 0 {
		t.Fatalf("runWorkspaceCommand exit code = %d, want zero for pre-exec fail-closed path", exitCode)
	}
}

func TestClaudeCLIRuntimeBuildCommand_UsesContainerReachableMCPGatewayURL(t *testing.T) {
	t.Setenv("SWARM_TOOL_GATEWAY_CONTAINER_URL", "http://stale.example.invalid:8081")
	t.Setenv("SWARM_TOOL_GATEWAY_TOKEN", "stale-token")
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "stale-oauth-token")

	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	runtime.cfg.LLM.ClaudeCLI.Command = "claude"
	runtime.toolGateway = testToolGatewayBinding("http://127.0.0.1:8082", "http://host.docker.internal:8082", "gateway-token")
	runtime.providerCredentials = testProviderCredentialResolver(t, "CLAUDE_CODE_OAUTH_TOKEN", "stored-oauth-token")

	cmd, err := runtime.buildCommand(unmanagedLLMTestContext(), []string{"--print", "hello"}, &workspace.Target{
		ClaudeState: claudeStateStub{},
		Backend:     workspace.BackendDocker,
		Container:   "swarm-agent-market-research",
		Workdir:     "/workspace",
	})
	if err != nil {
		t.Fatalf("buildCommand: %v", err)
	}
	got := strings.Join(cmd.Args, " ")
	if !strings.Contains(got, "SWARM_TOOL_GATEWAY_URL=http://host.docker.internal:8082/mcp") {
		t.Fatalf("docker args = %q, want explicit container MCP gateway URL", got)
	}
	if strings.Contains(got, "SWARM_TOOL_GATEWAY_TOKEN=") {
		t.Fatalf("docker args = %q, want no gateway token env propagated into cli_test container exec", got)
	}
	if !strings.Contains(got, "CLAUDE_CODE_OAUTH_TOKEN=stored-oauth-token") {
		t.Fatalf("docker args = %q, want provider credential from swarm secrets", got)
	}
	if strings.Contains(got, "stale.example.invalid") || strings.Contains(got, "stale-token") {
		t.Fatalf("docker args = %q, stale operator gateway env leaked into launch", got)
	}
	if strings.Contains(got, "stale-oauth-token") {
		t.Fatalf("docker args = %q, stale provider env leaked into launch", got)
	}
}

func TestClaudeCLIRuntimeRunWithInput_UnstructuredMissingBinaryOutputStaysGeneric(t *testing.T) {
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "stale-oauth-token")

	tempDir := t.TempDir()
	scriptPath := filepath.Join(tempDir, "fake-docker.sh")
	script := `#!/bin/sh
set -eu
cat >/dev/null
printf '%s\n' 'OCI runtime exec failed: exec failed: unable to start container process: exec: "claude": executable file not found in $PATH: unknown' >&2
exit 127
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake docker script: %v", err)
	}

	cfg := &config.Config{}
	cfg.Workspace.DockerBin = scriptPath
	cfg.Workspace.Image = "swarm-workspace:test"
	cfg.LLM.ClaudeCLI.Command = "claude"
	cfg.LLM.ClaudeCLI.OutputFormat = "json"
	runtime := NewClaudeCLIRuntime(cfg, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
	runtime.providerCredentials = testProviderCredentialResolver(t, "CLAUDE_CODE_OAUTH_TOKEN", "oauth-token")

	harness, ctx, dispatch := beginClaudeTestCompletion(t, unmanagedLLMTestContext(), "hello")
	profile, model := testClaudeProviderSelection(t)
	_, err := runtime.runWithPreparedInput(ctx, nil, &workspace.Target{Container: "swarm-agent-market-research", Workdir: "/workspace", ClaudeState: claudeStateStub{}}, "hello", MonitorTurnMeta{}, dispatch, profile, model)
	settleClaudeTestCompletionFailure(t, harness, ctx, dispatch, err)
	failure, ok := runtimefailures.As(err)
	if !ok || failure.Failure.Class != runtimefailures.ClassOutcomeUncertain || failure.Failure.Retryable {
		t.Fatalf("runWithInput failure = %#v, want nonretryable uncertainty after process start", failure)
	}
	cause, ok := runtimefailures.As(failure.Unwrap())
	if !ok || cause.Failure.Class != runtimefailures.ClassConnectorFailure || cause.Failure.Detail.Code != "claude_cli_process_failed" {
		t.Fatalf("runWithInput cause = %#v, want original generic connector failure", cause)
	}
}

func TestClaudeCLIRuntimeRunWithInput_AuthenticationFailureIsCanonical(t *testing.T) {
	t.Setenv("CLAUDE_CODE_OAUTH_TOKEN", "stale-oauth-token")

	tests := []struct {
		name         string
		outputFormat string
		script       string
	}{
		{
			name:         "buffered stderr",
			outputFormat: "json",
			script: `#!/bin/sh
set -eu
cat >/dev/null
printf '%s\n' 'Not logged in. Please run /login.' >&2
exit 1
`,
		},
		{
			name:         "streaming stdout",
			outputFormat: "stream-json",
			script: `#!/bin/sh
set -eu
cat >/dev/null
printf '%s\n' 'OAuth token expired'
exit 1
`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tempDir := t.TempDir()
			scriptPath := filepath.Join(tempDir, "fake-docker.sh")
			if err := os.WriteFile(scriptPath, []byte(tt.script), 0o755); err != nil {
				t.Fatalf("write fake docker script: %v", err)
			}

			cfg := &config.Config{}
			cfg.Workspace.DockerBin = scriptPath
			cfg.LLM.ClaudeCLI.Command = "claude"
			cfg.LLM.ClaudeCLI.OutputFormat = tt.outputFormat
			runtime := NewClaudeCLIRuntime(cfg, sessions.NewInMemoryRegistry(0), "worker-1", nil, nil, nil)
			runtime.providerCredentials = testProviderCredentialResolver(t, "CLAUDE_CODE_OAUTH_TOKEN", "oauth-token")

			harness, ctx, dispatch := beginClaudeTestCompletion(t, unmanagedLLMTestContext(), "hello")
			profile, model := testClaudeProviderSelection(t)
			_, err := runtime.runWithPreparedInput(ctx, nil, &workspace.Target{Container: "swarm-agent-market-research", Workdir: "/workspace", ClaudeState: claudeStateStub{}}, "hello", MonitorTurnMeta{}, dispatch, profile, model)
			settleClaudeTestCompletionFailure(t, harness, ctx, dispatch, err)
			assertClaudeAuthenticationFailure(t, err)
		})
	}
}

func testClaudeProviderSelection(t *testing.T) (llmselection.Profile, llmselection.ResolvedModel) {
	t.Helper()
	profile := mustAdmissionProfile(t, llmselection.BackendClaudeCLI)
	return profile, mustAdmissionModel(t, profile, llmselection.ModelAliasRegular)
}

func assertClaudeAuthenticationFailure(t *testing.T, err error) {
	t.Helper()
	failure, ok := runtimefailures.As(err)
	if !ok {
		t.Fatalf("failure = %v, want canonical failure envelope", err)
	}
	if failure.Failure.Class == runtimefailures.ClassOutcomeUncertain {
		if failure.Failure.Retryable {
			t.Fatal("started authentication failure must not retry")
		}
		failure, ok = runtimefailures.As(failure.Unwrap())
		if !ok {
			t.Fatal("uncertain failure lost authentication cause")
		}
	}
	if failure.Failure.Class != runtimefailures.ClassAuthenticationNeeded || failure.Failure.Detail.Code != "provider_unauthorized" {
		t.Fatalf("failure = %#v, want authentication_required/provider_unauthorized", failure.Failure)
	}
	if got := failure.Failure.Detail.Attributes["auth_kind"]; got != "provider_credential" {
		t.Fatalf("auth_kind = %#v, want provider_credential", got)
	}
	if got := failure.Failure.Detail.Attributes["provider"]; got != "claude" {
		t.Fatalf("provider = %#v, want claude", got)
	}
	if strings.Contains(strings.ToLower(err.Error()), "not logged in") || strings.Contains(strings.ToLower(err.Error()), "oauth token") {
		t.Fatalf("failure presentation leaks raw provider output: %v", err)
	}
}

func TestClaudeCLIRuntimePersistOversizedToolResultRelay_WritesWorkspaceVisibleFile(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", workspaceResolverStub{
		target: &workspace.Target{Container: "swarm-agent-market-research", Workdir: "/workspace"},
	}, nil, nil)

	var gotTarget *workspace.Target
	var gotStdin string
	var gotArgs []string
	runtime.execWorkspaceFn = func(_ context.Context, target *workspace.Target, stdin string, args ...string) ([]byte, []byte, int, error) {
		gotTarget = target
		gotStdin = stdin
		gotArgs = append([]string(nil), args...)
		return nil, nil, 0, nil
	}
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{ExecutionMode: "live", ID: "market-research-agent"})

	relay, err := runtime.PersistOversizedToolResultRelay(ctx, &Session{ID: "sess-1"}, "sql_execute", []byte(`{"blob":"hello"}`))
	if err != nil {
		t.Fatalf("PersistOversizedToolResultRelay err = %v", err)
	}
	if gotTarget == nil || gotTarget.Container != "swarm-agent-market-research" {
		t.Fatalf("got target = %#v", gotTarget)
	}
	if relay.ReadTool != "read_file" || relay.Format != "json" {
		t.Fatalf("relay = %#v", relay)
	}
	if !strings.HasPrefix(relay.Path, "/workspace/.swarm/tool-results/sess-1/sql_execute-") || !strings.HasSuffix(relay.Path, ".json") {
		t.Fatalf("relay path = %q", relay.Path)
	}
	if gotStdin != `{"blob":"hello"}` {
		t.Fatalf("relay stdin = %q", gotStdin)
	}
	if len(gotArgs) == 0 || gotArgs[len(gotArgs)-1] != relay.Path {
		t.Fatalf("workspace args = %#v, want relay path suffix", gotArgs)
	}
}

func TestClaudeCLIRuntimePersistOversizedToolResultRelay_PropagatesWorkspaceWriteFailure(t *testing.T) {
	runtime := NewClaudeCLIRuntime(&config.Config{}, sessions.NewInMemoryRegistry(0), "worker-1", workspaceResolverStub{
		target: &workspace.Target{Container: "swarm-agent-market-research", Workdir: "/workspace"},
	}, nil, nil)

	runtime.execWorkspaceFn = func(context.Context, *workspace.Target, string, ...string) ([]byte, []byte, int, error) {
		return nil, []byte("permission denied"), 1, errors.New("exit 1")
	}
	ctx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{ExecutionMode: "live", ID: "market-research-agent"})

	_, err := runtime.PersistOversizedToolResultRelay(ctx, &Session{ID: "sess-1"}, "sql_execute", []byte(`{"blob":"hello"}`))
	failure, ok := runtimefailures.As(err)
	if !ok || failure.Failure.Class != runtimefailures.ClassConnectorFailure || failure.Failure.Detail.Code != "workspace_tool_result_relay_write_failed" {
		t.Fatalf("PersistOversizedToolResultRelay failure = %#v, want typed connector failure", failure)
	}
}

func TestEffectiveCLITimeoutForConfigIgnoresRetiredEnvAndPreservesActorFloor(t *testing.T) {
	t.Setenv("SWARM_CLAUDE_TIMEOUT_SECONDS", "1")
	cfg := &config.Config{}
	cfg.LLM.ClaudeCLI.Timeout = 45 * time.Second

	if got := effectiveCLITimeoutForConfig(unmanagedLLMTestContext(), cfg); got != 45*time.Second {
		t.Fatalf("timeout without actor = %v, want config timeout", got)
	}

	globalActorCtx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{ExecutionMode: "live", ID: "global-agent"})
	if got := effectiveCLITimeoutForConfig(globalActorCtx, cfg); got != 300*time.Second {
		t.Fatalf("timeout for global/no-entity actor = %v, want floor", got)
	}
	agentCall := runtimeeffects.Attempt{Authority: runtimeeffects.Authority{Kind: runtimeeffects.AuthorityNormalAgent}}
	if got := claudeCallTimeout(globalActorCtx, cfg, agentCall); got != 45*time.Second {
		t.Fatalf("model call of a global/no-entity agent = %v, want config timeout", got)
	}
	if got := claudeCallTimeout(globalActorCtx, &config.Config{}, agentCall); got != 0 {
		t.Fatalf("model call of a global/no-entity agent without a set timeout = %v, want none", got)
	}

	entityActorCtx := runtimeactors.WithActor(unmanagedLLMTestContext(), runtimeactors.AgentConfig{ExecutionMode: "live", ID: "entity-agent", EntityID: "customer-1"})
	if got := effectiveCLITimeoutForConfig(entityActorCtx, cfg); got != 45*time.Second {
		t.Fatalf("timeout for entity actor = %v, want config timeout", got)
	}
}

func TestOnlyAgentModelCallsHaveNoBuiltInBound(t *testing.T) {
	configured := &config.Config{}
	configured.LLM.ClaudeCLI.Timeout = 45 * time.Second
	for name, tc := range map[string]struct {
		authority runtimeeffects.Authority
		bounded   bool
	}{
		"agent":              {runtimeeffects.Authority{Kind: runtimeeffects.AuthorityNormalAgent}, false},
		"selected fork":      {runtimeeffects.Authority{Kind: runtimeeffects.AuthoritySelectedContractFork}, false},
		"fork chat":          {runtimeeffects.Authority{Kind: runtimeeffects.AuthorityConversationForkChat}, true},
		"context compaction": {runtimeeffects.Authority{Kind: runtimeeffects.AuthorityNormalAgent, CompletionRequest: runtimeeffects.CompletionRequest{Purpose: runtimeeffects.ContextCompactionPurpose}}, true},
	} {
		attempt := runtimeeffects.Attempt{Authority: tc.authority}
		ctx, stop := completionHTTPContext(context.Background(), context.Background(), attempt)
		_, bounded := ctx.Deadline()
		stop()
		if bounded != tc.bounded {
			t.Errorf("%s HTTP call bounded = %t, want %t", name, bounded, tc.bounded)
		}
		if got := claudeCallTimeout(context.Background(), &config.Config{}, attempt); (got > 0) != tc.bounded {
			t.Errorf("%s Claude call without llm.claude_cli.timeout = %s", name, got)
		}
		if got := claudeCallTimeout(context.Background(), configured, attempt); got != 45*time.Second {
			t.Errorf("%s Claude call = %s, want the configured 45s", name, got)
		}
	}
	runtime := &ClaudeCLIRuntime{cfg: &config.Config{}}
	if got := runtime.effectiveCLITimeout(context.Background()); got != time.Hour {
		t.Errorf("startup probe bound = %s, want the unchanged 1h", got)
	}
	if long, silent := conversationWatchdogThresholds(runtime.effectiveCLITimeout(context.Background())); long != 2*time.Minute || silent != 4*time.Minute {
		t.Errorf("watchdog notes after %s and %s, want the unchanged 2m and 4m", long, silent)
	}
}
