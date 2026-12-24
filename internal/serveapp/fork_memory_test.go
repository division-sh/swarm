package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type forkMemoryEntryObserver struct {
	startupownership.ProcessCapability
	before func()
}

func (o forkMemoryEntryObserver) IssueSelectedForkGenerationGrant(ctx context.Context, req startupownership.SelectedForkGrantRequest) (startupownership.GenerationGrant, error) {
	o.before()
	return o.ProcessCapability.IssueSelectedForkGenerationGrant(ctx, req)
}

func TestForkMemoryControlAtEntryBothStores(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		for _, action := range []string{"stop", "continue"} {
			t.Run(store+"/"+action, func(t *testing.T) {
				denyProviderJourneyExternalNetwork(t)
				const key = "fork-entry-proof"
				server := llmapi.New(t, llmapi.Anthropic, "/v1/messages", key, func(req llmapi.Request) (llmapi.Reply, error) {
					return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "claude-test", Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
				})
				redirectExternalHosts(t, map[string]string{"api.anthropic.com": server.URL})
				setDoctorProviderSecret(t, "ANTHROPIC_API_KEY", key)
				_, start := issue2564ServeHarnessWithPosture(t, store, writeForkMemorySource(t, "Observe.", false), false, "", executionposture.Live)
				configureHostWorkspaceProofLifecycle(t)
				var before func()
				previous := buildSelectedAPICapabilities
				buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
					caps, err := previous(owner, req)
					if executor, ok := caps.RunFork.(apiv1.SelectedContractRunForkExecutor); err == nil && ok {
						execute := executor.ExecuteSelectedContractRunFork
						executor.ExecuteSelectedContractRunFork = func(ctx context.Context, request runforkexecution.SelectedContractExecutionRequest) (runforkexecution.SelectedContractExecutionResult, error) {
							request.AgentRuntime.ProcessCapability = forkMemoryEntryObserver{request.AgentRuntime.ProcessCapability, before}
							return execute(ctx, request)
						}
						caps.RunFork = executor
					}
					return caps, err
				}
				t.Cleanup(func() { buildSelectedAPICapabilities = previous })
				process, rt := start()
				defer func() {
					if code := process.stop(); code != 0 {
						t.Errorf("stop %d", code)
					}
				}()
				parent := requireServedLiveLandingRunID(t, rt.Endpoint, rt.BundleHash, ".")
				turn := func(run, note string) {
					t.Helper()
					requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"run_id": run, "event_name": "account.asked", "payload": map[string]any{"account_id": "a", "note": note}, "idempotency_key": note})
					waitServedRunDeliveryQuiescence(t, rt.persistence.deps.DeliveryStore.SummarizeRun, run)
				}
				turn(parent, "fact-source")
				var command servedJSONRPCEnvelope
				before = func() {
					command = requestServedJSONRPCWithTimeout(t, rt.Endpoint, "run."+action, map[string]any{"run_id": parent, "idempotency_key": action}, serveRuntimeReadyTimeout)
				}
				result := requestServedJSONRPCWithTimeout(t, rt.Endpoint, "run.fork", map[string]any{"source_run_id": parent, "idempotency_key": "entry"}, serveRuntimeReadyTimeout)
				if command.Error != nil || len(command.Result) == 0 {
					t.Fatalf("source %s: %+v", action, command)
				}
				var child apiv1.RunForkExecutionResult
				if action == "continue" {
					if result.Error == nil || !strings.Contains(fmt.Sprint(result.Error.Data), "Fork it again") {
						t.Fatalf("resumed source: %+v", result)
					}
					requireServedRunStatus(t, rt.Endpoint, parent, "live")
					replay := requestServedJSONRPCWithTimeout(t, rt.Endpoint, "run.fork", map[string]any{"source_run_id": parent, "idempotency_key": "entry"}, serveRuntimeReadyTimeout)
					if replay.Error == nil || !strings.Contains(fmt.Sprint(replay.Error.Data), "Fork it again") {
						t.Fatalf("replayed refusal: %+v", replay)
					}
					turn(parent, "fact-next")
				} else {
					if err := json.Unmarshal(result.Result, &child); result.Error != nil || err != nil || child.ForkRunID == "" {
						t.Fatalf("stopped source: %+v %v", result.Error, err)
					}
					requireServedRunStatus(t, rt.Endpoint, parent, "cancelled")
					turn(child.ForkRunID, "fact-next")
				}
				requests := server.Requests()
				if len(requests) != 2 || !strings.Contains(string(requests[1].Body), "fact-source") || !strings.Contains(string(requests[1].Body), "fact-next") {
					t.Fatalf("lost source memory: calls=%d", len(requests))
				}
			})
		}
	}
}

func TestForkMemoryBothStores(t *testing.T) {
	for _, store := range servedparity.RequiredBackends {
		for _, model := range []struct {
			protocol               llmapi.Protocol
			path, credential, name string
		}{
			{llmapi.OpenAICompatible, "/v1/chat/completions", "OPENAI_COMPATIBLE_API_KEY", "fixture"},
			{llmapi.Anthropic, "/v1/messages", "ANTHROPIC_API_KEY", "claude-3-haiku-20240307"},
			{llmapi.OpenAIResponses, "/v1/responses", "OPENAI_API_KEY", "gpt-5.4-mini"},
		} {
			for _, scope := range []string{"static", "keyed"} {
				t.Run(string(store)+"/"+string(model.protocol)+"/"+scope, func(t *testing.T) {
					keyed := scope == "keyed"
					denyProviderJourneyExternalNetwork(t)
					const key = "fork-memory-fixture"
					entered, release := make(chan struct{}), make(chan struct{})
					unblock := sync.OnceFunc(func() { close(release) })
					standIn := llmapi.New(t, model.protocol, model.path, key, func(req llmapi.Request) (llmapi.Reply, error) {
						if req.Number == 2 && !keyed {
							close(entered)
							<-release
						}
						return llmapi.Reply{ID: fmt.Sprint(req.Number), TextID: fmt.Sprint("answer-", req.Number),
							Model: model.name, Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
					})
					defer unblock()
					redirectExternalHosts(t, map[string]string{"api.openai.com": standIn.URL, "api.anthropic.com": standIn.URL})
					setDoctorProviderSecret(t, model.credential, key)
					root := writeForkMemorySource(t, "Answer each customer.", keyed)
					var selected *selectedStoreOwner
					previous := projectRuntimePersistenceForServe
					projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
						selected = owner
						return previous(owner)
					}
					t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
					backend := "sqlite"
					if store == servedparity.BackendExplicitPostgres {
						backend = "postgres"
					}
					opts, start := issue2564ServeHarnessWithPosture(t, backend, root, false, "", executionposture.Live)
					configureHostWorkspaceProofLifecycle(t)
					opts.SwarmDir, opts.SwarmDirSet = t.TempDir(), true
					enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
					config, err := os.ReadFile(opts.ConfigPath)
					if err != nil {
						t.Fatal(err)
					}
					profile := string(model.protocol)
					llm := fmt.Sprintf("  backend: %s\n  models:\n    regular: {%s: %s}\n", profile, profile, model.name)
					if model.protocol == llmapi.OpenAICompatible {
						llm += fmt.Sprintf("  openai_compatible: {base_url: %q}\n", standIn.URL+"/v1")
					}
					writeWorkflowValidationFixtureFile(t, opts.ConfigPath, strings.Replace(string(config), "  backend: anthropic\n", llm, 1))
					process, rt := start()
					stop := func() {
						t.Helper()
						if code := process.stop(); code != 0 {
							t.Fatalf("stop %d: %s", code, process.outputString())
						}
						process = nil
					}
					defer func() {
						unblock()
						if process != nil {
							stop()
						}
					}()
					parent := requireServedLiveLandingRunID(t, rt.Endpoint, rt.BundleHash, ".")
					publish := func(run, customer, marker string) {
						t.Helper()
						requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"run_id": run, "bundle_hash": rt.BundleHash,
							"event_name": "account.asked", "payload": map[string]any{"account_id": customer, "note": marker}, "idempotency_key": marker})
					}
					markers := regexp.MustCompile("fact-[a-z]+")
					check := func(run, want string) {
						t.Helper()
						waitServedRunDeliveryQuiescence(t, rt.persistence.deps.DeliveryStore.SummarizeRun, run)
						requests := standIn.Requests()
						if len(requests) == 0 {
							t.Fatal("no provider request")
						}
						if got := strings.Join(markers.FindAllString(string(requests[len(requests)-1].Body), -1), " "); got != want {
							t.Fatalf("provider history: %q, want %q", got, want)
						}
					}
					turn := func(run, customer, marker, want string) {
						t.Helper()
						publish(run, customer, marker)
						check(run, want)
					}
					turn(parent, "a", "fact-one", "fact-one")
					if keyed {
						turn(parent, "b", "fact-other", "fact-other")
					}
					params := map[string]any{"source_run_id": parent, "bundle_hash": rt.BundleHash, "idempotency_key": "first-fork"}
					var childID string
					if keyed {
						turn(parent, "a", "fact-two", "fact-one fact-two")
						childID = requireSelectedForkExecutionRPCResult(t, rt.Endpoint, params).ForkRunID
					} else {
						publish(parent, "a", "fact-two")
						select {
						case <-entered:
						case <-time.After(servedProofPollDeadline):
							t.Fatal("second turn did not enter")
						}
						done := make(chan servedJSONRPCEnvelope, 1)
						go func() { done <- requestServedJSONRPCWithTimeout(t, rt.Endpoint, "run.fork", params, 80*time.Second) }()
						for {
							var status struct{ Run struct{ Status string } }
							requireServedJSONRPCResult(t, rt.Endpoint, "run.get", map[string]any{"run_id": parent}, &status)
							if status.Run.Status == "paused" {
								break
							}
							select {
							case result := <-done:
								t.Fatalf("fork returned before the turn: %+v", result.Error)
							case <-time.After(20 * time.Millisecond):
							}
						}
						unblock()
						result := <-done
						var child struct {
							ID string `json:"fork_run_id"`
						}
						if err := json.Unmarshal(result.Result, &child); result.Error != nil || err != nil || child.ID == "" {
							t.Fatalf("fork: %+v %v\n%s", result.Error, err, process.outputString())
						}
						childID = child.ID
					}
					requireServedRunStatus(t, rt.Endpoint, childID, "live")
					turn(childID, "a", "fact-three", "fact-one fact-two fact-three")
					if keyed {
						turn(childID, "b", "fact-otherchild", "fact-other fact-otherchild")
					}
					stop()
					process, rt = start()
					turn(childID, "a", "fact-four", "fact-one fact-two fact-three fact-four")
					live := childID
					if !keyed {
						live = requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": childID, "bundle_hash": rt.BundleHash, "idempotency_key": "grandchild"}).ForkRunID
						turn(live, "a", "fact-grand", "fact-one fact-two fact-three fact-four fact-grand")
					}
					requireServedOKJSONRPC(t, rt.Endpoint, "run.pause", map[string]any{"run_id": live, "idempotency_key": "pause-current"})
					requireServedOKJSONRPC(t, rt.Endpoint, "run.continue", map[string]any{"run_id": parent, "idempotency_key": "continue-parent"})
					turn(parent, "a", "fact-original", "fact-one fact-two fact-original")
					if !keyed {
						empty := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": parent, "bundle_hash": rt.BundleHash, "idempotency_key": "from-start", "at_start": true}).ForkRunID
						turn(empty, "a", "fact-empty", "fact-empty")
						target := writeForkMemorySource(t, "Use the revised instructions.", false)
						fact, err := prepareServeSourceArtifact(servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, process), rt.BundleHash), selected.SourceArtifactWriter(), loadWorkflowValidationBundleAt(t, target))
						if err != nil || fact.BundleHash() == rt.BundleHash {
							t.Fatalf("revised prompt: %v", err)
						}
						rt.BundleHash = fact.BundleHash()
						revised := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": empty, "bundle_hash": rt.BundleHash, "idempotency_key": "changed-prompt"}).ForkRunID
						turn(revised, "a", "fact-changed", "fact-empty fact-changed")
						if !strings.Contains(string(standIn.Requests()[7].Body), "Use the revised instructions.") {
							t.Fatal("fork did not use the target prompt")
						}
					}
					if len(standIn.Requests()) != map[bool]int{true: 7, false: 8}[keyed] {
						t.Fatalf("unexpected model calls: %d", len(standIn.Requests()))
					}
				})
			}
		}
	}
}

func writeForkMemorySource(t *testing.T, prompt string, keyed bool) string {
	t.Helper()
	root := t.TempDir()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	files := map[string]string{
		"manifest.yaml": manifest,
		"schema.yaml": `stages: []
inputs: [account.asked]
outputs: [account.ready]
connect:
  - {event: account.ready, from: ., to: account, resolution: select-or-create}
`,
		"events.yaml": `account.asked:
  account_id: text
  note: text
account.ready:
  _key: account_id
  account_id: text
  note: text
`,
		"nodes.yaml": `route:
  account.asked:
    emit: {event: account.ready, fields: {account_id: payload.account_id, note: payload.note}}
`,
		"account/manifest.yaml": manifest,
		"account/schema.yaml":   "instance: account_id\nstages: {open: {}}\ninputs: [account.ready]\n",
		"account/state.yaml":    "account_id: text\n",
		"account/agents.yaml":   fmt.Sprintf("clerk:\n  role: clerk\n  intent: {inline: %q}\n  model: regular\n  memory: true\n  subscriptions: [account.ready]\n", prompt),
	}
	if !keyed {
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], ", resolution: select-or-create", "", 1)
		files["events.yaml"] = strings.Replace(files["events.yaml"], "  _key: account_id\n", "", 1)
		files["account/schema.yaml"] = "stages: []\ninputs: [account.ready]\n"
		delete(files, "account/state.yaml")
	}
	for name, body := range files {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
	return root
}
