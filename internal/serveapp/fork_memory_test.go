package serveapp

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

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
			t.Run(string(store)+"/"+string(model.protocol), func(t *testing.T) {
				denyProviderJourneyExternalNetwork(t)
				const key = "fork-memory-fixture"
				entered, release := make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				standIn := llmapi.New(t, model.protocol, model.path, key, func(req llmapi.Request) (llmapi.Reply, error) {
					if req.Number == 3 && model.protocol != llmapi.OpenAICompatible {
						close(entered)
						<-release
					}
					return llmapi.Reply{ID: fmt.Sprint(req.Number), TextID: fmt.Sprint("answer-", req.Number),
						Model: model.name, Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
				})
				defer unblock()
				redirectExternalHosts(t, map[string]string{"api.openai.com": standIn.URL, "api.anthropic.com": standIn.URL})
				setDoctorProviderSecret(t, model.credential, key)
				root := writeForkMemorySource(t, "Answer each customer.")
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
				turn(parent, "b", "fact-other", "fact-other")
				params := map[string]any{"source_run_id": parent, "bundle_hash": rt.BundleHash, "idempotency_key": "first-fork"}
				var childID string
				if model.protocol == llmapi.OpenAICompatible {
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
				turn(childID, "b", "fact-otherchild", "fact-other fact-otherchild")
				stop()
				process, rt = start()
				turn(childID, "a", "fact-four", "fact-one fact-two fact-three fact-four")
				grandchild := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": childID, "bundle_hash": rt.BundleHash, "idempotency_key": "grandchild"}).ForkRunID
				turn(grandchild, "a", "fact-grand", "fact-one fact-two fact-three fact-four fact-grand")
				requireServedOKJSONRPC(t, rt.Endpoint, "run.pause", map[string]any{"run_id": grandchild, "idempotency_key": "pause-grandchild"})
				requireServedOKJSONRPC(t, rt.Endpoint, "run.continue", map[string]any{"run_id": parent, "idempotency_key": "continue-parent"})
				turn(parent, "a", "fact-original", "fact-one fact-two fact-original")
				if len(standIn.Requests()) != 8 {
					t.Fatalf("unexpected model calls: %d", len(standIn.Requests()))
				}
			})
		}
	}
}

func writeForkMemorySource(t *testing.T, prompt string) string {
	t.Helper()
	root := t.TempDir()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	for name, body := range map[string]string{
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
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
	return root
}
