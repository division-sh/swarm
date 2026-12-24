package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/agentcontrol"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

const directiveRestartChild = "SWARM_TEST_DIRECTIVE_RESTART_CHILD"
const directiveProofTTL = time.Millisecond

type directiveRestartStore struct {
	agentcontrol.DirectiveOperationStore
	cut       string
	shortened *atomic.Bool
}

func (s directiveRestartStore) RecordDirectiveExecuted(ctx context.Context, id, owner string, response json.RawMessage, now time.Time) (agentcontrol.DirectiveOperation, error) {
	op, err := s.DirectiveOperationStore.RecordDirectiveExecuted(ctx, id, owner, response, now)
	if s.cut == "executed" && err == nil && op.Acknowledged && op.State == agentcontrol.DirectiveOperationExecuted {
		fmt.Println("directive executed:", op.OperationID)
		<-ctx.Done()
	}
	return op, err
}

func (s directiveRestartStore) FinalizeDirectiveSuccess(ctx context.Context, id string, now time.Time, ttl time.Duration) (agentcontrol.DirectiveOperation, error) {
	if s.cut == "fork_executed" || s.cut == "startup_only" {
		return agentcontrol.DirectiveOperation{}, fmt.Errorf("test cut before directive finalization")
	}
	if s.cut == "expiry" && s.shortened.CompareAndSwap(false, true) {
		// Exercise the real retention owner without waiting a day.
		ttl = directiveProofTTL
	}
	return s.DirectiveOperationStore.FinalizeDirectiveSuccess(ctx, id, now, ttl)
}

func TestServedDirectiveRestartBothStores(t *testing.T) {
	if root := os.Getenv(directiveRestartChild); root != "" {
		configureHostWorkspaceProofLifecycle(t)
		if err := os.Chdir(root); err != nil {
			t.Fatal(err)
		}
		previous := projectRuntimePersistenceForServe
		projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
			p := previous(owner)
			p.deps.ManagerPersistenceRoles.DirectiveOperations = directiveRestartStore{p.deps.ManagerPersistenceRoles.DirectiveOperations, os.Getenv("SWARM_TEST_DIRECTIVE_CUT"), new(atomic.Bool)}
			return p
		}
		runOwnedMockLifecycleProcessEntry(t, nil)
		return
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"keyed_stop", "keyed_kill", "keyless_stop", "keyless_kill", "expiry", "executed", "fork_succeeded", "fork_executed"} {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				proveDirectiveRestart(t, backend, cell)
			})
		}
	}
}

func proveDirectiveRestart(t *testing.T, backend, cell string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	root, source := t.TempDir(), t.TempDir()
	var actions atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		actions.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"receipt":"ok"}`))
	}))
	defer tool.Close()
	for file, contents := range map[string]string{
		"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":   "stages: []\ninputs: [task.requested]\n",
		"events.yaml":   "task.requested:\n  note: text\n",
		"agents.yaml":   "worker:\n  role: worker\n  intent: {inline: 'Finish the task.'}\n  model: resume-model\n  subscriptions: [task.requested]\n  tools: [record_marker]\n",
		"tools.yaml": fmt.Sprintf(`record_marker:
  description: Store the test marker
  handler_type: http
  input_schema: {type: object, properties: {message: {type: string}}, required: [message]}
  output_schema: {type: object, properties: {receipt: {type: string}}, required: [receipt]}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {message: "{{input.message}}"}
`, tool.URL),
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, file), contents)
	}
	const profile = "openai_responses"
	provider := llmapi.New(t, llmapi.OpenAIResponses, "/v1/responses", "restart-key", func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprintf("reply-%d", request.Number), Model: "resume-model", Text: fmt.Sprintf("answer-%d", request.Number), TextID: fmt.Sprintf("text-%d", request.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if request.Number == 2 || (cell == "expiry" && request.Number == 4) {
			reply.Text = ""
			reply.Tools = []llmapi.ToolCall{{ID: fmt.Sprintf("mark-%d", request.Number), OutputID: fmt.Sprintf("out-%d", request.Number), Name: "record_marker", Arguments: json.RawMessage(`{"message":"done"}`)}}
		}
		return reply, nil
	})
	location := filepath.Join(root, "directive.sqlite")
	var config string
	if backend == "postgres" {
		location = testutil.StartEmptyPostgresDSN(t)
		config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
	} else {
		config = writeStandingMockRuntimeConfig(t, backend, location)
	}
	configureProviderResume(t, config, profile, provider.URL)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
	secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	selected, err := llmselection.ResolveActiveBackend(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := secrets.Set(t.Context(), selected.Credential.EnvVar, "restart-key"); err != nil {
		t.Fatal(err)
	}
	start := func(dir, cut string) (*channelOnboardingCrashServeProcess, string) {
		t.Helper()
		request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": dir, "Live": true,
			"Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
		if err != nil {
			t.Fatal(err)
		}
		p := startServedCrashProcess(t, "TestServedDirectiveRestartBothStores", []string{
			directiveRestartChild + "=" + root, "SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request),
			"SWARM_TEST_DIRECTIVE_CUT=" + cut,
		})
		return p, p.endpoint(t) + "/v1/rpc"
	}
	var candidate string
	if strings.HasPrefix(cell, "fork_") {
		candidate = filepath.Join(t.TempDir(), "candidate")
		copyReleaseFixtureTree(t, source, candidate)
		writeWorkflowValidationFixtureFile(t, filepath.Join(candidate, "README.md"), "A different source for the fork.\n")
		// The fork requires an already admitted rooted artifact.
		initial, _ := start(candidate, "")
		if err := initial.stop(); err != nil {
			t.Fatal(err)
		}
	}
	p, endpoint := start(source, cell)
	defer func() { t.Logf("provider calls=%d, actions=%d", len(provider.Requests()), actions.Load()) }()
	hash := servedEventPublishFixtureBundleHash(t, source)
	seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "task.requested",
		"bundle_hash": hash, "payload": map[string]any{"note": "seed"}, "idempotency_key": "seed"})
	waitDirectiveMessage(t, endpoint, seed.EventID)
	params := map[string]any{"run_id": seed.RunID, "agent_id": "worker", "directive": "first"}
	keyed := !strings.HasPrefix(cell, "keyless")
	if keyed {
		params["idempotency_key"] = "directive"
	}
	send := func() servedAgentDirectiveProofResult {
		t.Helper()
		var reply servedAgentDirectiveProofResult
		requireServedJSONRPCResult(t, endpoint, "agent.send_directive", params, &reply)
		requireServedAgentDirectiveResult(t, backend, reply)
		return reply
	}
	var answer servedAgentDirectiveProofResult
	if cell == "executed" {
		// The child holds the acknowledged row before its caller can finalize it.
		body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "executed", "method": "agent.send_directive", "params": params})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), serveRuntimeReadyTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+apiv1.DefaultLoopbackAPIToken)
		done := make(chan error, 1)
		go func() {
			response, err := http.DefaultClient.Do(req)
			if response != nil {
				response.Body.Close()
			}
			done <- err
		}()
		for !strings.Contains(p.output.String(), "directive executed:") {
			select {
			case err := <-done:
				t.Fatalf("directive returned before the executed cut: %v", err)
			case <-ctx.Done():
				t.Fatal("missing executed cut")
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}
		_, after, _ := strings.Cut(p.output.String(), "directive executed: ")
		operationID, _, _ := strings.Cut(after, "\n")
		if err := p.kill(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err == nil || ctx.Err() != nil {
			t.Fatalf("directive did not lose its response to the kill: %v", err)
		}
		answer.OperationID = operationID
	} else {
		if cell == "fork_executed" {
			rpcErr := requireServedJSONRPCError(t, endpoint, "agent.send_directive", params)
			details, _ := rpcErr.Data["details"].(map[string]any)
			answer.OperationID, _ = details["operation_id"].(string)
			if rpcErr.Data["code"] != apiv1.AgentDirectiveCompletionPendingCode || details["state"] != "executed" || answer.OperationID == "" {
				t.Fatalf("missing executed operation: %+v", rpcErr)
			}
		} else {
			answer = send()
		}
		if strings.HasPrefix(cell, "fork_") {
			proveDirectiveSourceFork(t, endpoint, candidate, seed.RunID, hash)
		}
		if cell == "expiry" {
			// The receipt follows completion. Wait a full fixture TTL from receipt,
			// without restarting or deleting the old projection.
			time.Sleep(directiveProofTTL)
			params["directive"] = "different text"
			replacement := send()
			if replacement.OperationID == answer.OperationID || replacement.Response == answer.Response {
				t.Fatal("expired key returned the old directive")
			}
			answer = replacement
		}
		if strings.HasSuffix(cell, "kill") {
			err = p.kill()
		} else {
			err = p.stop()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	wantCalls := 3
	if cell == "expiry" {
		wantCalls += 2
	} else if strings.HasPrefix(cell, "fork_") {
		wantCalls++
	}
	for i := 0; i < 2; i++ {
		cut := ""
		if cell == "executed" || cell == "fork_executed" {
			// Native batch reconciliation runs inside the store. A direct retry
			// must not be able to finish an operation that startup missed.
			cut = "startup_only"
		}
		p, endpoint = start(source, cut)
		if keyed {
			replay := send()
			if (cell == "executed" || cell == "fork_executed") && i == 0 {
				if replay.OperationID != answer.OperationID {
					t.Fatal("recovery did not finish the executed directive")
				}
				answer = replay
			}
			if replay != answer {
				t.Fatalf("replayed directive = %+v, want %+v", replay, answer)
			}
		}
		if got := len(provider.Requests()); got != wantCalls {
			t.Fatalf("restart %d: provider calls=%d, want %d", i+1, got, wantCalls)
		}
		if i == 0 {
			if err := p.stop(); err != nil {
				t.Fatal(err)
			}
		}
	}
	next := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "task.requested", "run_id": seed.RunID,
		"bundle_hash": hash, "payload": map[string]any{"note": "after"}, "idempotency_key": "after"})
	waitDirectiveMessage(t, endpoint, next.EventID)
	if got := len(provider.Requests()); got != wantCalls+1 {
		t.Fatalf("provider calls after new message=%d, want %d", got, wantCalls+1)
	}
	wantActions := 1
	if cell == "expiry" {
		wantActions++
	}
	if got := int(actions.Load()); got != wantActions {
		t.Fatalf("directive actions=%d, want %d", got, wantActions)
	}
	if err := p.stop(); err != nil {
		t.Fatal(err)
	}
	observer, err := storetest.OpenChannelObservation(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	page, err := observer.ListAuthorActivity(t.Context(), authoractivity.ListOptions{Limit: 500})
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, row := range page.Occurrences {
		if row.DedupKey == "directive:"+answer.OperationID+":succeeded" {
			count++
		}
	}
	if count != 1 || len(page.Occurrences) == 500 {
		t.Fatalf("directive success count=%d, rows=%d", count, len(page.Occurrences))
	}
}

func proveDirectiveSourceFork(t *testing.T, endpoint, candidate, original, hash string) {
	t.Helper()
	candidateHash := servedEventPublishFixtureBundleHash(t, candidate)
	if candidateHash == hash {
		t.Fatal("candidate must have a distinct source")
	}
	cli := func(args ...string) string {
		t.Helper()
		out, stderr, code := runServedCLICommand(t, endpoint, args)
		if code != 0 {
			t.Fatalf("%v: exit=%d, stdout=%s, stderr=%s", args, code, out, stderr)
		}
		return out
	}
	var fork apiv1.RunForkExecutionResult
	out := cli("run", "fork", original, "--source", candidate, "--idempotency-key", "directive-fork", "--json")
	if err := json.Unmarshal([]byte(out), &fork); err != nil || fork.ForkRunID == "" || fork.ForkRunStatus != "live" ||
		fork.SourceRunStatus != "paused" || fork.BundleHash != candidateHash {
		t.Fatalf("unexpected source fork: %s (%v)", out, err)
	}
	cli("control", "pause", fork.ForkRunID)
	cli("control", "continue", original)
	for deadline := time.Now().Add(serveRuntimeReadyTimeout); time.Now().Before(deadline); {
		var status struct {
			Run struct {
				Status     string `json:"status"`
				BundleHash string `json:"bundle_hash"`
			} `json:"run"`
			Runtime *struct {
				Ready bool `json:"ready"`
			} `json:"runtime_readiness"`
		}
		out := cli("run", "status", original, "--json")
		if err := json.Unmarshal([]byte(out), &status); err != nil || status.Run.Status != "live" || status.Run.BundleHash != hash {
			t.Fatalf("original status: %s (%v)", out, err)
		}
		if status.Runtime != nil && status.Runtime.Ready {
			next := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "task.requested", "run_id": original,
				"bundle_hash": hash, "payload": map[string]any{"note": "continued"}, "idempotency_key": "continued"})
			waitDirectiveMessage(t, endpoint, next.EventID)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("original did not become ready after continue")
}

func waitDirectiveMessage(t *testing.T, endpoint, eventID string) {
	t.Helper()
	for deadline := time.Now().Add(serveRuntimeReadyTimeout); time.Now().Before(deadline); {
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
		if len(event.Deliveries) == 1 && event.Deliveries[0].SubscriberID == "worker" && event.Deliveries[0].Terminal {
			if event.Deliveries[0].Status != "delivered" || event.Deliveries[0].RetryCount != 0 {
				t.Fatalf("unexpected agent delivery: %+v", event.Deliveries)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("agent message was not delivered")
}
