package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/division-sh/swarm/internal/config"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/managedcredentials"
	workspace "github.com/division-sh/swarm/internal/runtime/workspace"
)

const claudeCLICompletionAdapter = "claude_cli"

func errClaudeHostWorkspaceUnsupported() error {
	return fmt.Errorf("%w: host workspace backend does not support Claude CLI execution yet", ErrClaudeWorkspaceRequired)
}

func requireClaudeExecutionTarget(target *workspace.Target) (workspace.ExecutionTarget, error) {
	execTarget := target.ExecutionTarget()
	if execTarget.Supports(workspace.ExecutionCapabilityClaudeCLI) {
		return execTarget, nil
	}
	if strings.EqualFold(strings.TrimSpace(execTarget.Backend), workspace.BackendHost) {
		return execTarget, errClaudeHostWorkspaceUnsupported()
	}
	return execTarget, fmt.Errorf("%w: %s", ErrClaudeWorkspaceRequired, execTarget.UnsupportedMessage(workspace.ExecutionCapabilityClaudeCLI))
}

func (r *ClaudeCLIRuntime) runWithPreparedInput(ctx context.Context, args []string, target *workspace.Target, input string, meta MonitorTurnMeta, dispatch *completionDispatch, profile llmselection.Profile, model llmselection.ResolvedModel) (resp *Response, retErr error) {
	if dispatch == nil || dispatch.handle == nil {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "completion_effect_handle_missing", "claude-cli-adapter", "run", nil)
	}
	attempt := dispatch.handle
	dispatch.callerCtx = ctx
	timeout := claudeCallTimeout(ctx, r.cfg, attempt.Attempt())
	if _, err := requireClaudeExecutionTarget(target); err != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "resolve_execution_target", map[string]any{"prelaunch": true})
	}
	release, err := r.admitProviderDispatch(ctx, profile, model)
	if err != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "provider_admission", map[string]any{"prelaunch": true})
	}
	defer release()
	heartbeatCtx, heartbeat, err := startCompletionAttemptHeartbeat(ctx, attempt)
	if err != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "heartbeat_attempt", map[string]any{"prelaunch": true})
	}
	defer func() {
		retErr = finishCompletionDispatchHeartbeat(dispatch, heartbeat, retErr)
		if retErr != nil && dispatch.invocation == completionProviderInvocationStarted && claudeAttemptFailure(retErr) == nil {
			retErr = &claudeCompletionAttemptFailure{state: runtimeeffects.StateOutcomeUncertain, err: retErr, operation: "provider_execution"}
		}
		if retErr != nil {
			if resp != nil {
				retErr = retainClaudeFailureObservations(retErr, resp.Raw)
			}
			resp = nil
		}
	}()

	providerCtx, stopProvider := completionProviderContext(ctx, heartbeatCtx)
	defer stopProvider()
	runCtx, cancel := providerCtx, func() {}
	if timeout > 0 {
		runCtx, cancel = context.WithTimeout(providerCtx, timeout)
	}
	defer cancel()

	cmd, err := r.buildCommand(runCtx, args, target)
	if err != nil {
		if IsMissingProviderCredential(err) {
			err = runtimefailures.Wrap(runtimefailures.ClassAuthenticationNeeded, "provider_credential_missing", "claude-cli-adapter", "build_command", map[string]any{"auth_kind": "provider_credential"}, err)
		}
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "build_command", map[string]any{"prelaunch": true})
	}
	if configuredCLIOutputFormat(r.cfg) == "stream-json" {
		return r.runStreamingPrepared(heartbeatCtx, runCtx, cmd, target, timeout, input, meta, dispatch)
	}

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if strings.TrimSpace(input) != "" {
		cmd.Stdin = strings.NewReader(input)
	}
	if err := requireCompletionAttemptHeartbeat(runCtx); err != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "heartbeat_attempt", map[string]any{"prelaunch": true})
	}
	if err := attempt.MarkLaunched(heartbeatCtx); !dispatch.retainCommittedMutation(err, runtimeeffects.MutationLaunch) {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "mark_launched", map[string]any{"prelaunch": true})
	}
	if gateErr := completionInvocationGate(ctx, runCtx); gateErr != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, dispatch.noDispatchError(gateErr), "pre_invocation_gate", map[string]any{"prelaunch": true})
	}
	if err := cmd.Start(); err != nil {
		failureErr := runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "claude_cli_process_start_failed", "claude-cli-adapter", "start", map[string]any{"launch_rejected": true}, err)
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, failureErr, "start", map[string]any{"launch_rejected": true})
	}
	dispatch.markProviderInvocationStarted()
	if err := cmd.Wait(); err != nil {
		secrets := claudeCommandSecrets(cmd)
		stderrText := summarizeCLIErrorOutput(stderr.String(), secrets...)
		stdoutText := summarizeCLIErrorOutput(stdout.String(), secrets...)
		cause := claudeCLIProcessFailure(stderrText, stdoutText, "claude_cli_process_failed", "run", err)
		if errors.Is(context.Cause(runCtx), context.DeadlineExceeded) {
			cause = runtimefailures.Wrap(runtimefailures.ClassTimeout, "claude_cli_timeout", "claude-cli-adapter", "run", map[string]any{"timeout": timeout.String()}, err)
		}
		return nil, retainClaudeFailureObservations(returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateOutcomeUncertain, cause, "wait", map[string]any{"timeout": timeout.String(), "stderr": stderrText, "stdout": stdoutText}), stdout.Bytes())
	}

	raw := bytes.TrimSpace(stdout.Bytes())
	if err := attempt.MarkResponseObserved(heartbeatCtx, map[string]any{"response_fingerprint": runtimeeffects.Fingerprint(raw)}); !dispatch.retainCommittedMutation(err, runtimeeffects.MutationObservation) {
		return nil, retainClaudeFailureObservations(returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateOutcomeUncertain, err, "mark_response_observed", map[string]any{"response_fingerprint": runtimeeffects.Fingerprint(raw)}), raw)
	}
	resp = parseCLIResponse(raw)
	resp.Raw = raw
	return resp, nil
}

func (r *ClaudeCLIRuntime) runStreamingPrepared(settlementCtx, ctx context.Context, cmd *exec.Cmd, target *workspace.Target, timeout time.Duration, input string, meta MonitorTurnMeta, dispatch *completionDispatch) (*Response, error) {
	if dispatch == nil || dispatch.handle == nil {
		return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "completion_effect_handle_missing", "claude-cli-adapter", "run_streaming", nil)
	}
	attempt := dispatch.handle
	if err := requireCompletionAttemptHeartbeat(ctx); err != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "heartbeat_attempt", map[string]any{"prelaunch": true})
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		failureErr := fmt.Errorf("create claude stdout pipe: %w", err)
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, failureErr, "create_stdout_pipe", map[string]any{"prelaunch": true})
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		failureErr := fmt.Errorf("create claude stderr pipe: %w", err)
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, failureErr, "create_stderr_pipe", map[string]any{"prelaunch": true})
	}
	if strings.TrimSpace(input) != "" {
		cmd.Stdin = strings.NewReader(input)
	}
	monitor, monitorErr := r.openMonitorTurn(ctx, meta)
	if monitorErr != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, monitorErr, "open_monitor", map[string]any{"prelaunch": true})
	}
	if monitor != nil {
		defer func() { _ = monitor.Close() }()
	}

	if err := attempt.MarkLaunched(settlementCtx); !dispatch.retainCommittedMutation(err, runtimeeffects.MutationLaunch) {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, err, "mark_launched", map[string]any{"prelaunch": true})
	}
	if gateErr := completionInvocationGate(dispatch.callerCtx, ctx); gateErr != nil {
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, dispatch.noDispatchError(gateErr), "pre_invocation_gate", map[string]any{"prelaunch": true})
	}
	if err := cmd.Start(); err != nil {
		failureErr := runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "claude_cli_process_start_failed", "claude-cli-adapter", "start", map[string]any{"launch_rejected": true}, err)
		return nil, returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateTerminalFailure, failureErr, "start", map[string]any{"launch_rejected": true})
	}
	dispatch.markProviderInvocationStarted()

	stdoutCh := make(chan [][]byte, 1)
	stderrCh := make(chan [][]byte, 1)
	go func() { stdoutCh <- readStreamLines(stdout, monitor, false) }()
	go func() { stderrCh <- readStreamLines(stderr, monitor, true) }()

	stdoutLines := <-stdoutCh
	stderrLines := <-stderrCh
	waitErr := cmd.Wait()
	if waitErr != nil {
		secrets := claudeCommandSecrets(cmd)
		stderrText := summarizeCLIErrorOutput(string(joinRawLines(stderrLines)), secrets...)
		stdoutText := summarizeCLIErrorOutput(string(joinRawLines(stdoutLines)), secrets...)
		if monitor != nil {
			monitor.WriteNotice("turn.end ok=false")
		}
		cause := claudeCLIProcessFailure(stderrText, stdoutText, "claude_cli_process_failed", "run_streaming", waitErr)
		if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
			cause = runtimefailures.Wrap(runtimefailures.ClassTimeout, "claude_cli_timeout", "claude-cli-adapter", "run_streaming", map[string]any{"timeout": timeout.String()}, waitErr)
		}
		return nil, retainClaudeFailureObservations(returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateOutcomeUncertain, cause, "wait_streaming", map[string]any{"timeout": timeout.String(), "stderr": stderrText, "stdout": stdoutText}), joinRawLines(stdoutLines))
	}

	acc := newCLIStreamAccumulator()
	for _, line := range stdoutLines {
		acc.AddLine(line)
	}
	resp := acc.Response()
	if err := attempt.MarkResponseObserved(settlementCtx, map[string]any{"response_fingerprint": runtimeeffects.Fingerprint(resp.Raw)}); !dispatch.retainCommittedMutation(err, runtimeeffects.MutationObservation) {
		return nil, retainClaudeFailureObservations(returnClaudeAttemptFailure(ctx, attempt, runtimeeffects.StateOutcomeUncertain, err, "mark_response_observed", map[string]any{"response_fingerprint": runtimeeffects.Fingerprint(resp.Raw)}), resp.Raw)
	}
	if monitor != nil {
		monitor.WriteNotice("turn.end ok=true session=%s", strings.TrimSpace(coalesce(resp.SessionID, meta.SessionID)))
	}
	return resp, nil
}

func settleClaudeAttemptFailure(ctx context.Context, attempt *runtimeeffects.Handle, state runtimeeffects.State, original error, operation string, evidence map[string]any) error {
	if original == nil || attempt == nil {
		return original
	}
	settlementCause := claudeFailureForState(state, original, operation, evidence)
	failure := runtimefailures.FromError(settlementCause, "claude-cli-adapter", operation)
	if settleErr := attempt.Settle(ctx, state, &failure.Failure, evidence); settleErr != nil {
		return claudeFailureForState(state, errors.Join(settlementCause, fmt.Errorf("settle claude attempt after %s: %w", operation, settleErr)), operation, evidence)
	}
	return settlementCause
}

type claudeCompletionAttemptFailure struct {
	state     runtimeeffects.State
	err       error
	operation string
	evidence  map[string]any
	usage     *runtimeeffects.CompletionUsage
	// promptTooLong is set only by Claude Code's own result.
	promptTooLong bool
}

func retainClaudeFailureObservations(err error, raw []byte) error {
	if failure := claudeAttemptFailure(err); failure != nil {
		usage, _ := claudeCompletionUsageFromRaw(raw)
		owned := usage.Clone()
		failure.usage = &owned
		failure.promptTooLong = claudeSaidPromptTooLong(raw)
	}
	return err
}

func claudeFailureUsage(err error) runtimeeffects.CompletionUsage {
	if failure := claudeAttemptFailure(err); failure != nil && failure.usage != nil {
		return failure.usage.Clone()
	}
	return unavailableCompletionUsage()
}

func (e *claudeCompletionAttemptFailure) Error() string { return e.Unwrap().Error() }
func (e *claudeCompletionAttemptFailure) Unwrap() error {
	return claudeFailureForState(e.state, e.err, e.operation, e.evidence)
}

// The durable outcome and the public retry decision must describe the same attempt.
func claudeFailureForState(state runtimeeffects.State, original error, operation string, evidence map[string]any) error {
	if original == nil || state != runtimeeffects.StateOutcomeUncertain {
		return original
	}
	if failure, ok := runtimefailures.As(original); ok && failure.Failure.Class == runtimefailures.ClassOutcomeUncertain {
		return original
	}
	attributes := make(map[string]any, len(evidence)+1)
	for key, value := range evidence {
		attributes[key] = value
	}
	if failure, ok := runtimefailures.As(original); ok {
		attributes["cause_failure"] = failure.Failure
	}
	return runtimefailures.Wrap(runtimefailures.ClassOutcomeUncertain, "claude_cli_attempt_outcome_unconfirmed", "claude-cli-adapter", operation, attributes, original)
}

func claudeCompletionFailureState(err error) runtimeeffects.State {
	if attemptFailure := claudeAttemptFailure(err); attemptFailure != nil {
		return attemptFailure.state
	}
	return runtimeeffects.StateTerminalFailure
}

func claudeAttemptFailure(err error) *claudeCompletionAttemptFailure {
	var attemptFailure *claudeCompletionAttemptFailure
	if !errors.As(err, &attemptFailure) {
		return nil
	}
	return attemptFailure
}

func returnClaudeAttemptFailure(ctx context.Context, attempt *runtimeeffects.Handle, state runtimeeffects.State, original error, operation string, evidence map[string]any) error {
	if attempt != nil && attempt.Attempt().Authority.Target.Valid() {
		return &claudeCompletionAttemptFailure{
			state: state, err: original, operation: operation, evidence: evidence,
		}
	}
	return settleClaudeAttemptFailure(ctx, attempt, state, original, operation, evidence)
}

func (r *ClaudeCLIRuntime) openMonitorTurn(ctx context.Context, meta MonitorTurnMeta) (MonitorTurnWriter, error) {
	if r == nil {
		return nil, nil
	}
	var (
		base MonitorTurnWriter
		err  error
	)
	if r.monitor != nil && strings.TrimSpace(meta.AgentID) != "" {
		base, err = r.monitor.OpenTurn(ctx, meta)
		if err != nil {
			return nil, err
		}
	}
	writer, err := newSessionWatchdogMonitorWriter(ctx, base, r.conversations, r.events, meta)
	if err != nil {
		if base != nil {
			err = errors.Join(err, base.Close())
		}
		return nil, err
	}
	return writer, nil
}

func readStreamLines(rc io.ReadCloser, monitor MonitorTurnWriter, stderr bool) [][]byte {
	defer rc.Close()
	scanner := bufio.NewScanner(rc)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	lines := make([][]byte, 0, 16)
	for scanner.Scan() {
		line := append([]byte(nil), scanner.Bytes()...)
		lines = append(lines, line)
		if monitor != nil {
			if stderr {
				monitor.WriteStderr(line)
			} else {
				monitor.WriteStdout(line)
			}
		}
	}
	return lines
}

// claudeCallTimeout is llm.claude_cli.timeout as set for an agent's call, and
// zero, meaning no bound, if it isn't set. Other calls stay bounded.
func claudeCallTimeout(ctx context.Context, cfg *config.Config, attempt runtimeeffects.Attempt) time.Duration {
	if isAgentModelCall(attempt) {
		if cfg == nil {
			return 0
		}
		return max(cfg.LLM.ClaudeCLI.Timeout, 0)
	}
	return effectiveCLITimeoutForConfig(ctx, cfg)
}

func (r *ClaudeCLIRuntime) effectiveCLITimeout(ctx context.Context) time.Duration {
	return effectiveCLITimeoutForConfig(ctx, r.cfg)
}

func effectiveCLITimeoutForConfig(ctx context.Context, cfg *config.Config) time.Duration {
	timeout := time.Duration(0)
	if cfg != nil {
		timeout = cfg.LLM.ClaudeCLI.Timeout
	}
	if timeout <= 0 {
		timeout = time.Hour
	}
	// Global/no-entity agents routinely run deeper research loops; apply a floor
	// to prevent repeated hard-kill timeouts at the process layer.
	if actor, ok := runtimeactors.ActorFromContext(ctx); ok {
		if strings.TrimSpace(actor.EffectiveEntityID()) == "" && timeout < 300*time.Second {
			timeout = 300 * time.Second
		}
	}
	return timeout
}

func summarizeCLIErrorOutput(raw string, secrets ...string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	msg := raw
	if strings.HasPrefix(raw, "{") || strings.HasPrefix(raw, "[") {
		msg = "provider returned structured output without a recognized error explanation"
		decoder := json.NewDecoder(io.LimitReader(strings.NewReader(raw), 1024*1024))
		for {
			var result struct {
				Type    string   `json:"type"`
				IsError bool     `json:"is_error"`
				Errors  []string `json:"errors"`
			}
			if err := decoder.Decode(&result); err != nil {
				break
			}
			if result.Type != "result" || !result.IsError {
				continue
			}
			for _, explanation := range result.Errors {
				if strings.TrimSpace(explanation) != "" {
					msg = explanation
					break
				}
			}
			break
		}
	}
	msg = managedcredentials.RedactString(msg, secrets...)
	msg = strings.Join(strings.Fields(msg), " ")
	const maxLen = 240
	if len(msg) > maxLen {
		msg = msg[:maxLen]
		for !utf8.ValidString(msg) && len(msg) > 0 {
			msg = msg[:len(msg)-1]
		}
		msg += "..."
	}
	return strings.ToValidUTF8(msg, "?")
}

func claudeCommandSecrets(cmd *exec.Cmd) []string {
	var secrets []string
	for index := 0; index+1 < len(cmd.Args); index++ {
		switch cmd.Args[index] {
		case "-e":
			key, value, _ := strings.Cut(cmd.Args[index+1], "=")
			if key == "CLAUDE_CODE_OAUTH_TOKEN" {
				secrets = append(secrets, value)
			}
		case "--mcp-config":
			var config struct {
				Servers map[string]struct {
					Headers map[string]string `json:"headers"`
				} `json:"mcpServers"`
			}
			if json.Unmarshal([]byte(cmd.Args[index+1]), &config) == nil {
				for _, server := range config.Servers {
					for key, value := range server.Headers {
						if strings.EqualFold(key, "Authorization") {
							secrets = append(secrets, value, strings.TrimPrefix(value, "Bearer "))
						}
					}
				}
			}
		}
	}
	return secrets
}

func isClaudeAuthOutput(raw string) bool {
	msg := strings.ToLower(strings.TrimSpace(raw))
	if msg == "" {
		return false
	}
	return strings.Contains(msg, "not logged in") ||
		strings.Contains(msg, "please run /login") ||
		strings.Contains(msg, "authentication required") ||
		strings.Contains(msg, "oauth token")
}

func (r *ClaudeCLIRuntime) buildCommand(ctx context.Context, args []string, target *workspace.Target) (*exec.Cmd, error) {
	execTarget, err := requireClaudeExecutionTarget(target)
	if err != nil {
		return nil, err
	}
	if execTarget.Mode == workspace.ExecutionModeDockerContainer {
		if target.ClaudeState == nil || target.ClaudeState.Directory() != workspace.ClaudeStateDirectory {
			return nil, runtimefailures.New(runtimefailures.ClassLifecycleConflict, "claude_provider_state_binding_missing", "claude-cli-adapter", "build_command", nil)
		}
		dockerBin := configuredWorkspaceDockerBin(r.cfg)
		dockerArgs := []string{"exec", "-i"}
		dockerArgs = append(dockerArgs, "-e", "CLAUDE_CONFIG_DIR="+target.ClaudeState.Directory())
		gatewayURL := r.toolGateway.WorkspaceMCPURL()
		if gatewayURL != "" {
			dockerArgs = append(dockerArgs, "-e", "SWARM_TOOL_GATEWAY_URL="+gatewayURL)
		}
		profile, _ := llmselection.ResolveActiveBackend(llmselection.BackendClaudeCLI)
		credential, err := r.providerCredentials.Resolve(ctx, profile)
		if err != nil {
			return nil, err
		}
		if oauthToken := strings.TrimSpace(credential.Value); oauthToken != "" {
			dockerArgs = append(dockerArgs, "-e", ProviderCredentialKey(profile)+"="+oauthToken)
		}
		if strings.TrimSpace(execTarget.Workdir) != "" {
			dockerArgs = append(dockerArgs, "-w", execTarget.Workdir)
		}
		dockerArgs = append(dockerArgs, execTarget.Container, r.cfg.LLM.ClaudeCLI.Command)
		dockerArgs = append(dockerArgs, args...)
		return exec.CommandContext(ctx, dockerBin, dockerArgs...), nil
	}
	return nil, fmt.Errorf("%w: %s", ErrClaudeWorkspaceRequired, execTarget.UnsupportedMessage(workspace.ExecutionCapabilityClaudeCLI))
}

func (r *ClaudeCLIRuntime) resolveWorkspace(ctx context.Context) (*workspace.Target, error) {
	if r.workspaces == nil {
		return nil, fmt.Errorf("%w: workspace resolver is not configured", ErrClaudeWorkspaceRequired)
	}
	actor, ok := runtimeactors.ActorFromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: actor context is missing", ErrClaudeWorkspaceRequired)
	}
	target, err := r.workspaces.ResolveWorkspace(ctx, actor)
	if err != nil {
		return nil, err
	}
	if _, err := requireClaudeExecutionTarget(target); err != nil {
		return nil, fmt.Errorf("%w for agent %s", err, strings.TrimSpace(actor.ID))
	}
	return target, nil
}
