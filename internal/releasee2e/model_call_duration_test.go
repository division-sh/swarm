package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"gopkg.in/yaml.v3"
)

// Every built-in bound that used to cut a call was 120 seconds. The held calls
// of all cells run side by side, so the whole proof costs one hold.
const (
	modelCallHold           = 125 * time.Second
	modelCallProofTimeout   = 4 * time.Minute
	modelCallShutdownGrace  = 5 * time.Second
	fakeClaudeHeldCallEnv   = "RELEASE_E2E_CLAUDE_HOLD"
	modelCallCredential     = "model-call-key"
	modelCallExpirationName = "call.expired"
)

// heldModelProvider answers a call only after its hold. It drops the "dropped"
// call's connection and never answers the "endless" one.
type heldModelProvider struct {
	protocol llmapi.Protocol
	stop     chan struct{}
	mu       sync.Mutex
	calls    map[string]int
	cut      map[string]time.Duration
	asker    []string
}

func (p *heldModelProvider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	_, marker, _ := strings.Cut(string(body), "held-call-")
	marker, _, _ = strings.Cut(marker, ".")
	if marker == "asker" {
		p.replyToAsker(w, r, string(body))
		return
	}
	p.mu.Lock()
	p.calls[marker]++
	p.mu.Unlock()
	hold := modelCallHold
	switch marker {
	case "dropped":
		if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
			connection.Close()
		}
		return
	case "short", "endless":
		hold = modelCallProofTimeout
	}
	started := time.Now()
	select {
	case <-time.After(hold):
	case <-r.Context().Done():
		p.mu.Lock()
		p.cut[marker] = time.Since(started)
		p.mu.Unlock()
		return
	case <-p.stop:
		return
	}
	_ = llmapi.WriteReply(w, p.protocol, llmapi.Reply{ID: "held-" + marker, Model: "held-model", Text: "completed", TextID: "text",
		InputTokens: 1, OutputTokens: 1, TotalTokens: 2})
}

func (p *heldModelProvider) seen(marker string) (int, time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls[marker], p.cut[marker]
}

// replyToAsker asks the operator, answers after the question and leaves the
// first call on the operator's decision open for the kill.
func (p *heldModelProvider) replyToAsker(w http.ResponseWriter, r *http.Request, body string) {
	p.mu.Lock()
	p.asker = append(p.asker, body)
	call := len(p.asker)
	p.mu.Unlock()
	reply := llmapi.Reply{ID: fmt.Sprintf("asker-%d", call), Model: "held-model", Text: "completed", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
	switch call {
	case 1:
		reply.Text = ""
		reply.Tools = []llmapi.ToolCall{{ID: "ask-operator", Name: "ask_human", Arguments: json.RawMessage(`{"scope":"flow","category":"review","description":"Answer in the chat"}`)}}
	case 3:
		select {
		case <-r.Context().Done():
		case <-p.stop:
		}
		return
	}
	_ = llmapi.WriteReply(w, p.protocol, reply)
}

func (p *heldModelProvider) askerCalls() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.asker...)
}

func TestCompiledProcessFullLifecycleModelCallDuration(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, cell := range []struct {
		protocol llmapi.Protocol
		backend  string
		key      string
	}{
		{llmapi.OpenAICompatible, "sqlite", "OPENAI_COMPATIBLE_API_KEY"},
		{llmapi.OpenAICompatible, "postgres", "OPENAI_COMPATIBLE_API_KEY"},
		{llmapi.OpenAIResponses, "sqlite", "OPENAI_API_KEY"},
		{llmapi.Anthropic, "sqlite", "ANTHROPIC_API_KEY"},
	} {
		t.Run(string(cell.protocol)+"/"+cell.backend, func(t *testing.T) {
			t.Parallel()
			proveHTTPModelCallDuration(t, binary, filepath.Join(root, string(cell.protocol)+"-"+cell.backend), cell.protocol, cell.backend, cell.key)
		})
	}
	t.Run("claude_cli/sqlite", func(t *testing.T) {
		t.Parallel()
		proveClaudeModelCallDuration(t, binary, filepath.Join(root, "claude"))
	})
}

func proveHTTPModelCallDuration(t *testing.T, binary, base string, protocol llmapi.Protocol, backend, key string) {
	provider := &heldModelProvider{protocol: protocol, stop: make(chan struct{}), calls: map[string]int{}, cut: map[string]time.Duration{}}
	config, env := clockReleaseConfig(t, base, backend)
	raw, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	llm := map[string]any{"backend": string(protocol), "models": map[string]any{"held-model": map[string]any{string(protocol): "held-model"}}}
	if protocol == llmapi.Anthropic {
		env = append(env, syntheticTLSTransport(t, base, "api.anthropic.com", provider)...)
	} else {
		server := httptest.NewServer(provider)
		t.Cleanup(server.Close)
		llm[string(protocol)] = map[string]any{"base_url": server.URL + "/v1"}
	}
	t.Cleanup(func() { close(provider.stop) })
	document["workspace"] = map[string]any{"backend": "host", "allow_exec_on_host": true}
	document["llm"] = llm
	var webhooks *renewedWebhooks
	if protocol == llmapi.OpenAICompatible {
		webhooks = newRenewedWebhooks(t, base)
		env = append(env, webhooks.env...)
		document["channels"] = map[string]any{"hitl": map[string]any{"provider": "telegram", "account": "420079"}}
	}
	if raw, err = yaml.Marshal(document); err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, config, string(raw))
	env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
	if set := runReleaseCommand(t, goldenStartupTimeout, base, env, modelCallCredential+"\n", binary, "--config", config, "secrets", "set", key, "--stdin"); set.err != nil {
		t.Fatalf("configure provider: %v\n%s", set.err, set.output)
	}
	source := filepath.Join(base, "contracts")
	var agents, inputs, events strings.Builder
	bounds := map[string]string{"bounded": "10m", "short": "5s"}
	markers := []string{"plain", "bounded", "short", "dropped", "endless"}
	for _, marker := range markers {
		fmt.Fprintf(&agents, "%s-worker:\n  role: %s_worker\n  intent: prompts/%s.md\n  model: held-model\n  tools: []\n  subscriptions: [%s.requested]\n", marker, marker, marker, marker)
		if bound := bounds[marker]; bound != "" {
			fmt.Fprintf(&agents, "  turn_timeout: {after: %s, emit: %s}\n", bound, modelCallExpirationName)
		}
		fmt.Fprintf(&events, "%s.requested:\n  note: text\n", marker)
		fmt.Fprintf(&inputs, "%s.requested, ", marker)
		writeReleaseFile(t, filepath.Join(source, "prompts", marker+".md"), "Finish held-call-"+marker+".\n")
	}
	writeReleaseFile(t, filepath.Join(source, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: []\ninputs: ["+strings.TrimSuffix(inputs.String(), ", ")+"]\n")
	writeReleaseFile(t, filepath.Join(source, "events.yaml"), events.String()+modelCallExpirationName+":\n")
	writeReleaseFile(t, filepath.Join(source, "nodes.yaml"), "expiration-observer:\n  "+modelCallExpirationName+":\n    guard: true\n")
	writeReleaseFile(t, filepath.Join(source, "agents.yaml"), agents.String())
	token := filepath.Join(base, "api-token")
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: source, Store: backend,
		TokenFile: token, Token: goldenAPIToken, Env: env, DefaultExecutionSelection: true, ShutdownGrace: modelCallShutdownGrace, RedactValues: []string{modelCallCredential}}
	if webhooks != nil {
		webhooks.configure(t, &spec)
	}
	process := startReleaseServe(t, spec)
	ctx, cancel := context.WithTimeout(t.Context(), modelCallProofTimeout)
	defer cancel()
	if err := process.waitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if webhooks != nil {
		webhooks.start(t, ctx, process)
	}
	hash := goldenServedBundleHash(t, process.rpc, "live")
	published, eventIDs := time.Now(), map[string]string{}
	runID := ""
	for _, marker := range markers {
		var accepted struct {
			RunID   string `json:"run_id"`
			EventID string `json:"event_id"`
		}
		if err := process.rpc.call(ctx, "event.publish", map[string]any{"event_name": marker + ".requested", "bundle_hash": hash,
			"payload": map[string]any{"note": marker}, "idempotency_key": "held-" + marker}, &accepted); err != nil {
			t.Fatalf("publish %s: %v\n%s", marker, err, process.output.String())
		}
		eventIDs[marker], runID = accepted.EventID, accepted.RunID
	}
	settled := func(marker, status, reason string) time.Duration {
		t.Helper()
		delivery := waitModelCallDelivery(t, ctx, process, eventIDs[marker])
		if delivery.Status != status || reason != "" && delivery.ReasonCode != reason {
			t.Fatalf("%s call after %s: %+v, want %s %s\n%s", marker, time.Since(published), delivery, status, reason, process.output.String())
		}
		if calls, _ := provider.seen(marker); calls != 1 {
			t.Fatalf("%s call reached the provider %d times, want 1", marker, calls)
		}
		return time.Since(published)
	}
	if after := settled("dropped", "dead_letter", ""); after > time.Minute {
		t.Fatalf("a dropped connection was noticed only after %s", after)
	}
	if after := settled("short", "canceled", "turn_timeout"); after > time.Minute {
		t.Fatalf("turn_timeout of 5s ended the call only after %s", after)
	}
	settled("plain", "delivered", "")
	settled("bounded", "delivered", "")
	requireModelCallExpirations(t, ctx, process, runID, 1)
	if calls, cut := provider.seen("endless"); calls != 1 || cut != 0 || time.Since(published) < modelCallHold {
		t.Fatalf("endless call before the stop: calls=%d cut=%s", calls, cut)
	}
	if webhooks != nil {
		webhooks.requireNoneRefused(t)
	}
	stopping := time.Now()
	stopErr := process.stopAndWait(modelCallShutdownGrace + 15*time.Second)
	select {
	case <-process.exited:
	default:
		t.Fatalf("stop during an open call: %v\n%s", stopErr, process.output.String())
	}
	if stopErr == nil {
		t.Fatalf("a stop whose grace ended with an open call reported success\n%s", process.output.String())
	}
	t.Logf("held calls answered after %s; stopped with an open call in %s", modelCallHold, time.Since(stopping))
	if webhooks != nil {
		webhooks.requireChatAnswerSurvivesKill(t, provider, runID)
	}
}

func waitModelCallDelivery(t *testing.T, ctx context.Context, process *releaseServeProcess, eventID string) goldenEventDelivery {
	t.Helper()
	var settled goldenEventDelivery
	if err := pollReleaseCondition(ctx, 100*time.Millisecond, func() (bool, error) {
		var event goldenEvent
		if err := process.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			return false, err
		}
		for _, delivery := range event.Deliveries {
			if delivery.SubscriberType == "agent" && delivery.Terminal {
				settled = delivery
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatalf("held delivery did not settle: %v\n%s", err, process.output.String())
	}
	return settled
}

func requireModelCallExpirations(t *testing.T, ctx context.Context, process *releaseServeProcess, runID string, want int) {
	t.Helper()
	events, err := listGoldenEvents(ctx, process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	expired := 0
	for _, event := range events {
		if strings.HasSuffix(event.EventName, modelCallExpirationName) {
			expired++
		}
	}
	if expired != want {
		t.Fatalf("%s events = %d, want %d", modelCallExpirationName, expired, want)
	}
}

// Three copies of the managed Claude flow share one server: the call without a
// turn_timeout, with a long one and with one that ends it.
func proveClaudeModelCallDuration(t *testing.T, binary, base string) {
	source := filepath.Join(base, "contracts")
	fixture := filepath.Join(releaseE2ERepoRoot(t), "internal", "releasee2e", "testdata", "claude_cli_managed_lifecycle")
	copyReleaseTree(t, fixture, source)
	bounds := map[string]string{"worker": "", "bounded": "10m", "short": "5s"}
	connect, inputs := "", ""
	for flow, bound := range bounds {
		connect += fmt.Sprintf("  - {event: %s.assigned, from: ., to: %s}\n", flow, flow)
		inputs += flow + ".assigned, "
		if flow != "worker" {
			copyReleaseTree(t, filepath.Join(fixture, "worker"), filepath.Join(source, flow))
		}
		for _, file := range []string{"nodes.yaml", "schema.yaml"} {
			path := filepath.Join(source, flow, file)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			writeReleaseFile(t, path, strings.ReplaceAll(string(raw), "task.assigned", flow+".assigned"))
		}
		if bound != "" {
			appendReleaseFile(t, filepath.Join(source, flow, "agents.yaml"), fmt.Sprintf("  turn_timeout: {after: %s, emit: %s}\n", bound, modelCallExpirationName))
			appendReleaseFile(t, filepath.Join(source, flow, "events.yaml"), modelCallExpirationName+":\n")
			appendReleaseFile(t, filepath.Join(source, flow, "nodes.yaml"), "\nexpiration-observer:\n  "+modelCallExpirationName+":\n    guard: true\n")
		}
	}
	inputs = strings.TrimSuffix(inputs, ", ")
	writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: []\ninputs: ["+inputs+"]\noutputs: ["+inputs+"]\nconnect:\n"+connect)
	writeReleaseFile(t, filepath.Join(source, "events.yaml"), "worker.assigned:\n  request: [text]\nbounded.assigned:\n  request: [text]\nshort.assigned:\n  request: [text]\n")
	if err := os.RemoveAll(filepath.Join(source, "tests")); err != nil {
		t.Fatal(err)
	}
	config, token := filepath.Join(base, ".swarm", "swarm.yaml"), filepath.Join(base, "api-token")
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	writeReleaseFile(t, config, "runtime:\n  recovery_on_startup: true\nworkspace:\n  backend: docker\n"+goldenSQLiteStore(base).configYAML)
	fakeRoot, fakeBin := filepath.Join(base, "docker-state"), filepath.Join(base, "bin")
	for _, dir := range []string{fakeRoot, fakeBin} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	testBinary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	writeExecutable(t, filepath.Join(fakeBin, "docker"), fmt.Sprintf("#!/bin/sh\n%s=1 exec %s -- \"$@\"\n", fakeDockerHelperEnv, shellQuote(testBinary)))
	env := append(releaseProcessEnv(fakeBin, fakeRoot, filepath.Join(base, "home")), fakeClaudeHeldCallEnv+"="+modelCallHold.String())
	if set := runReleaseCommand(t, goldenStartupTimeout, base, env, releaseE2EOAuthToken+"\n", binary, "--config", config, "secrets", "set", "CLAUDE_CODE_OAUTH_TOKEN", "--stdin"); set.err != nil {
		t.Fatalf("configure Claude: %v\n%s", set.err, set.output)
	}
	unlock := acquireReleaseMCPPortLock(t)
	defer unlock()
	requireDefaultMCPPortAvailable(t)
	process := startReleaseServe(t, releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: source, Store: "sqlite", WorkspaceBackend: "docker",
		MCPListenPort: 8082, TokenFile: token, Token: goldenAPIToken, Env: env, ShutdownGrace: goldenShutdownGrace})
	ctx, cancel := context.WithTimeout(t.Context(), modelCallProofTimeout)
	defer cancel()
	if err := process.waitReady(ctx); err != nil {
		t.Fatalf("%v\n%s", err, fakeDockerLogText(t, fakeRoot))
	}
	hash := goldenServedBundleHash(t, process.rpc, "live")
	runID := waitForFullLifecycleStandingRun(t, process.rpc, hash, "").RunID
	published := time.Now()
	for flow := range bounds {
		var accepted struct{}
		if err := process.rpc.call(ctx, "event.publish", map[string]any{"event_name": flow + ".assigned", "run_id": runID,
			"payload": map[string]any{"request": []string{"held"}}, "idempotency_key": "held-" + flow}, &accepted); err != nil {
			t.Fatalf("publish %s: %v\n%s", flow, err, process.output.String())
		}
	}
	requested := map[string]string{}
	if err := pollReleaseCondition(ctx, 100*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, process.rpc, runID)
		if err != nil {
			return false, err
		}
		for _, event := range events {
			if flow, found := strings.CutSuffix(event.EventName, "/agent.requested"); found {
				requested[flow] = event.EventID
			}
		}
		return len(requested) == len(bounds), nil
	}); err != nil {
		t.Fatalf("agent requests %v: %v\n%s", requested, err, process.output.String())
	}
	for _, flow := range []string{"short", "worker", "bounded"} {
		delivery, status := waitModelCallDelivery(t, ctx, process, requested[flow]), "delivered"
		if flow == "short" {
			status = "canceled"
		}
		if after := time.Since(published); delivery.Status != status || flow == "short" && (delivery.ReasonCode != "turn_timeout" || after > time.Minute) {
			t.Fatalf("%s call after %s: %+v, want %s\n%s\n%s", flow, after, delivery, status, process.output.String(), fakeDockerLogText(t, fakeRoot))
		}
	}
	requireModelCallExpirations(t, ctx, process, runID, 1)
	calls := map[string]int{}
	for _, record := range readFakeDockerRecords(t, fakeRoot) {
		calls[record.Class]++
	}
	if calls["claude_live"] != 3 || calls["mcp_emit"] != 2 {
		t.Fatalf("Claude calls=%d emissions=%d, want 3 and 2", calls["claude_live"], calls["mcp_emit"])
	}
	if err := process.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatalf("%v\n%s", err, process.output.String())
	}
}

func appendReleaseFile(t *testing.T, path, text string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, path, string(raw)+text)
}

// runHeldClaudeTurn uses its MCP token only after the hold.
func runHeldClaudeTurn(root string, invocation fakeClaudeInvocation, hold time.Duration) int {
	writeClaudeInit(invocation.sessionID, splitAllowedTools(dockerOptionValue(invocation.commandArgs, "--allowedTools")))
	time.Sleep(hold)
	result, err := fakeMCPCall(&http.Client{Timeout: 15 * time.Second}, invocation.hostMCPURL, invocation.headers, "tools/call", map[string]any{
		"name": "emit_agent_completed", "arguments": map[string]any{"flow_result": "held call complete"},
		"_meta": map[string]any{"claudecode/toolUseId": "toolu-held-call"}}, "held-emit", true)
	if err != nil || result["isError"] == true {
		return fakeDockerUnexpected(root, invocation.commandArgs, fmt.Sprintf("held emit %v %+v", err, result))
	}
	recordFakeDocker(root, fakeDockerRecord{Class: "mcp_emit", SessionID: invocation.sessionID, ToolName: "emit_agent_completed"})
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"type": "result", "subtype": "success", "session_id": invocation.sessionID, "result": "held call complete"})
	return 0
}
