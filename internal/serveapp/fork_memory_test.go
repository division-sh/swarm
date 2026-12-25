package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type forkMemoryEntryObserver struct {
	startupownership.ProcessCapability
	before func(string)
}

func (o forkMemoryEntryObserver) IssueSelectedForkGenerationGrant(ctx context.Context, req startupownership.SelectedForkGrantRequest) (startupownership.GenerationGrant, error) {
	o.before(req.Binding.ForkRunID)
	return o.ProcessCapability.IssueSelectedForkGenerationGrant(ctx, req)
}

func TestForkMemoryControlAtEntryBothStores(t *testing.T) {
	if cut := os.Getenv("SWARM_TEST_MEMORY_ENTRY"); cut != "" {
		observeForkEntry(t, nil, cut)
		TestSelectedForkPrecommitServeProcessHelper(t)
		return
	}
	for _, store := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"before", "after"} {
			t.Run(store+"/"+cut, func(t *testing.T) { proveInterruptedForkMemory(t, store, cut) })
		}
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
				observeForkEntry(t, func() { before() }, "")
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

func observeForkEntry(t *testing.T, before func(), cut string) {
	previous := buildSelectedAPICapabilities
	t.Cleanup(func() { buildSelectedAPICapabilities = previous })
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		caps, err := previous(owner, req)
		executor, ok := caps.RunFork.(apiv1.SelectedContractRunForkExecutor)
		if err != nil || !ok {
			return caps, err
		}
		execute := executor.ExecuteSelectedContractRunFork
		executor.ExecuteSelectedContractRunFork = func(ctx context.Context, request runforkexecution.SelectedContractExecutionRequest) (runforkexecution.SelectedContractExecutionResult, error) {
			hold := func(id string) {
				if cut == "" {
					before()
					return
				}
				op, found, err := caps.RunForkOperations.LoadForkOperationByID(ctx, request.ForkOperation.OperationID)
				snapshot := readWorkspaceProofApplication(t, owner.RuntimeDeps().EventStore)
				agents, aerr := workspaceProofPhysicalRows(snapshot["agents"])
				sessions, serr := workspaceProofPhysicalRows(snapshot["agent_sessions"])
				owns := func(row map[string]storetest.SelectedForkSnapshotCell) bool {
					run, _ := row["run_id"].Text()
					memory, _ := row["conversation"].Text()
					return run == id && (cut == "before" || row["conversation"].Column == "" || strings.Contains(memory, "fact-one"))
				}
				agent, session := slices.ContainsFunc(agents, owns), slices.IndexFunc(sessions, owns)
				if err != nil || !found || op.Status != runfork.ForkOperationMaterialized || op.ForkRunID != id ||
					aerr != nil || serr != nil || agent != (cut == "after") || (session >= 0) != (cut == "after") {
					t.Errorf("not at %s entry: %v %v; agent=%v session=%d", cut, op.Status, err, agent, session)
					return
				}
				fmt.Fprintf(os.Stdout, "FORK_MEMORY_ENTRY=%s\n", id)
				<-ctx.Done()
			}
			if cut == "after" {
				ctx = startupownership.WithSelectedAgentCommitObserverForTest(ctx, hold)
			} else {
				request.AgentRuntime.ProcessCapability = forkMemoryEntryObserver{request.AgentRuntime.ProcessCapability, hold}
			}
			return execute(ctx, request)
		}
		caps.RunFork = executor
		return caps, nil
	}
}

func proveInterruptedForkMemory(t *testing.T, store, cut string) {
	t.Helper()
	unsetStoreSelectorEnv(t)
	const key = "fork-interruption"
	provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(req llmapi.Request) (llmapi.Reply, error) {
		return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "resume-model", Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
	})
	setDoctorProviderSecret(t, "OPENAI_COMPATIBLE_API_KEY", key)
	source := writeForkMemorySource(t, "Observe.", false)
	config := writeProviderResumeConfig(t, store, "openai_compatible", t.TempDir(), provider.URL)
	raw, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, config, strings.Replace(string(raw), "resume-model:", "regular:", 1))
	env := []string{"SWARM_TEST_FORK_CRASH_CONFIG=" + config, "SWARM_TEST_FORK_CRASH_SOURCE=" + source, "TMPDIR=" + ownedMockLifecycleRoot(t)}
	first := startServedCrashProcess(t, "TestForkMemoryControlAtEntryBothStores", append(env, "SWARM_TEST_MEMORY_ENTRY="+cut))
	endpoint := first.endpoint(t) + "/v1/rpc"
	parent := requireServedLiveLandingRunID(t, endpoint, servedEventPublishFixtureBundleHash(t, source), ".")
	turn := func(run, note string, count int) {
		t.Helper()
		requireServedEventPublishRPCResult(t, endpoint, map[string]any{"run_id": run, "event_name": "account.asked", "payload": map[string]any{"account_id": "a", "note": note}, "idempotency_key": note})
		requireProviderMemoryTurns(t, endpoint, run, count)
	}
	turn(parent, "fact-one", 1)
	done := make(chan int, 1)
	go func() {
		_, _, code := runServedCLICommand(t, endpoint, []string{"run", "fork", parent})
		done <- code
	}()
	deadline := time.Now().Add(serveRuntimeReadyTimeout)
	var child string
	for child == "" {
		if _, suffix, ok := strings.Cut(first.output.String(), "FORK_MEMORY_ENTRY="); ok {
			child, _, _ = strings.Cut(suffix, "\n")
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(first.output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := first.kill(); err != nil || <-done == 0 {
		t.Fatalf("interrupted fork: %v", err)
	}
	second := startServedCrashProcess(t, "TestSelectedForkPrecommitServeProcessHelper", env)
	endpoint = second.endpoint(t) + "/v1/rpc"
	requireServedRunStatus(t, endpoint, child, "cancelled")
	requireServedRunStatus(t, endpoint, parent, "paused")
	requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": parent, "idempotency_key": "resume"})
	turn(parent, "fact-two", 2)
	next := requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{"source_run_id": parent, "idempotency_key": "again"}).ForkRunID
	turn(next, "fact-three", 1)
	calls := provider.Requests()
	if len(calls) != 3 || !strings.Contains(string(calls[1].Body), "fact-one") || !strings.Contains(string(calls[2].Body), "fact-one") || !strings.Contains(string(calls[2].Body), "fact-two") {
		t.Fatal("interruption lost or replayed the conversation")
	}
}

func TestForkMemoryNoticeBothStores(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			for _, scenario := range []string{"prior", "stateless", "later", "inherited", "start"} {
				t.Run(scenario, func(t *testing.T) {
					denyProviderJourneyExternalNetwork(t)
					const key = "fork-notice-fixture"
					model := llmapi.New(t, llmapi.Anthropic, "/v1/messages", key, func(req llmapi.Request) (llmapi.Reply, error) {
						return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "claude-test", Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
					})
					redirectExternalHosts(t, map[string]string{"api.anthropic.com": model.URL})
					setDoctorProviderSecret(t, "ANTHROPIC_API_KEY", key)
					keyed := scenario == "inherited" || scenario == "start"
					root := writeForkMemorySource(t, "Observe.", keyed)
					if scenario == "stateless" {
						path := filepath.Join(root, "account/agents.yaml")
						raw, err := os.ReadFile(path)
						if err != nil {
							t.Fatal(err)
						}
						writeWorkflowValidationFixtureFile(t, path, strings.Replace(string(raw), "  memory: true\n", "", 1))
					}
					for file, change := range map[string]string{
						"schema.yaml": "inputs: [account.asked, cut.marker]",
						"events.yaml": "cut.marker:",
						"nodes.yaml":  "  cut.marker: {guard: true}",
					} {
						path := filepath.Join(root, file)
						raw, err := os.ReadFile(path)
						if err != nil {
							t.Fatal(err)
						}
						content := string(raw) + change + "\n"
						if file == "schema.yaml" {
							content = strings.Replace(string(raw), "inputs: [account.asked]", change, 1)
						}
						writeWorkflowValidationFixtureFile(t, path, content)
					}
					_, start := issue2564ServeHarnessWithPosture(t, store, root, false, "", executionposture.Live)
					configureHostWorkspaceProofLifecycle(t)
					process, rt := start()
					defer func() {
						if code := process.stop(); code != 0 {
							t.Errorf("stop %d", code)
						}
					}()
					parent := requireServedLiveLandingRunID(t, rt.Endpoint, rt.BundleHash, ".")
					publish := func(run, event, marker string) string {
						t.Helper()
						payload := map[string]any{}
						if event == "account.asked" {
							payload = map[string]any{"account_id": "a", "note": marker}
							if marker == "other" {
								payload["account_id"] = "b"
							}
						}
						result := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
							"run_id": run, "event_name": event, "payload": payload, "idempotency_key": marker,
						})
						waitServedRunDeliveryQuiescence(t, rt.persistence.deps.DeliveryStore.SummarizeRun, run)
						return result.EventID
					}
					if keyed {
						publish(parent, "account.asked", "parent-memory")
						publish(parent, "account.asked", "other")
						first := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{
							"source_run_id": parent, "idempotency_key": "latest",
						})
						if first.MemoryNotice != "" || first.InheritedMemoryNotice != "" || len(model.Requests()) != 2 {
							t.Fatalf("latest fork: %+v", first)
						}
						var cut, named string
						if scenario == "inherited" {
							publish(first.ForkRunID, "account.asked", "child-first")
							cut = publish(first.ForkRunID, "account.asked", "child-later")
							var page operatorread.OperatorEventListResult
							requireServedJSONRPCResult(t, rt.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": first.ForkRunID, "event_name": "account.ready"}}, &page)
							for _, event := range page.Events {
								if event.Payload["note"] == "child-first" && len(event.Deliveries) == 1 && event.Deliveries[0].SubscriberID == "clerk" {
									named = "Agents starting without their earlier conversation: clerk (" + event.Deliveries[0].Target.FlowInstance + ")."
								}
							}
							if named == "" {
								t.Fatal("missing first customer delivery")
							}
							if calls := model.Requests(); len(calls) != 4 || !strings.Contains(string(calls[2].Body), "parent-memory") {
								t.Fatal("first customer did not continue its conversation")
							}
						}
						general := first.ForkRunID + " is a fork itself. Agents that hadn't spoken in it by that point also start without the conversation they brought along."
						checkForkNotices(t, rt.Endpoint, first.ForkRunID, cut, named, general)
						return
					}
					if scenario != "later" {
						publish(parent, "account.asked", "before-cut")
					}
					cut := publish(parent, "cut.marker", "cut")
					if scenario == "later" {
						publish(parent, "account.asked", "after-cut")
					}
					if len(model.Requests()) != 1 {
						t.Fatalf("expected one source turn, got %d", len(model.Requests()))
					}
					fork := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{
						"source_run_id": parent, "fork_event_id": cut, "idempotency_key": "notice",
					})
					out, diag, code := runServedCLICommand(t, rt.Endpoint, []string{
						"run", "fork", parent, "--at-event", cut, "--idempotency-key", "notice",
					})
					const sentence = "Agents starting without their earlier conversation: clerk (account)."
					want := ""
					wantCount := 0
					if scenario == "prior" {
						want = sentence
						wantCount = 1
					}
					if code != 0 || !strings.Contains(out, fork.ForkRunID) || fork.MemoryNotice != want || fork.InheritedMemoryNotice != "" || strings.Contains(out, "is a fork itself") ||
						strings.Count(out, "Agents starting without their earlier conversation:") != wantCount ||
						!strings.Contains(out, want) {
						t.Fatalf("notice %q, want %q; cli %d: %s %s", fork.MemoryNotice, want, code, out, diag)
					}
					publish(fork.ForkRunID, "account.asked", "child-only")
					requests := model.Requests()
					if len(requests) != 2 || !strings.Contains(string(requests[1].Body), "child-only") ||
						strings.Contains(string(requests[1].Body), "before-cut") || strings.Contains(string(requests[1].Body), "after-cut") {
						t.Fatalf("historical fork did not start empty: %d calls", len(requests))
					}
					if scenario == "prior" {
						checkForkNotices(t, rt.Endpoint, fork.ForkRunID, publish(fork.ForkRunID, "cut.marker", "second-cut"), sentence, "")
					}
				})
			}
		})
	}
}

func checkForkNotices(t *testing.T, endpoint, source, cut, named, general string) {
	t.Helper()
	params := map[string]any{"source_run_id": source, "idempotency_key": "second"}
	args := []string{"run", "fork", source, "--idempotency-key", "second"}
	if cut == "" {
		params["at_start"] = true
		args = append(args, "--at-start")
	} else {
		params["fork_event_id"] = cut
		args = append(args, "--at-event", cut)
	}
	var id string
	for range 2 {
		result := requireSelectedForkExecutionRPCResult(t, endpoint, params)
		out, diag, code := runServedCLICommand(t, endpoint, args)
		if id == "" {
			id = result.ForkRunID
		}
		if code != 0 || id == "" || result.ForkRunID != id || !strings.Contains(out, id) ||
			result.MemoryNotice != named || result.InheritedMemoryNotice != general ||
			!strings.Contains(out, named) || !strings.Contains(out, general) ||
			strings.Contains(out, "Agents starting without their earlier conversation:") != (named != "") ||
			strings.Contains(out, "is a fork itself") != (general != "") {
			t.Fatalf("fork notices: %+v; cli %d: %s %s", result, code, out, diag)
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
						child := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, params)
						if child.MemoryNotice != "" {
							t.Fatalf("unexpected latest notice: %s", child.MemoryNotice)
						}
						childID = child.ForkRunID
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
						var child apiv1.RunForkExecutionResult
						if err := json.Unmarshal(result.Result, &child); result.Error != nil || err != nil || child.ForkRunID == "" || child.MemoryNotice != "" {
							t.Fatalf("fork: %+v %v\n%s", result.Error, err, process.outputString())
						}
						childID = child.ForkRunID
					}
					requireServedRunStatus(t, rt.Endpoint, childID, "live")
					turn(childID, "a", "fact-three", "fact-one fact-two fact-three")
					if keyed {
						turn(childID, "b", "fact-otherchild", "fact-other fact-otherchild")
					}
					stop()
					process, rt = start()
					turn(childID, "a", "fact-four", "fact-one fact-two fact-three fact-four")
					grandchild := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": childID, "bundle_hash": rt.BundleHash, "idempotency_key": "grandchild"})
					if grandchild.MemoryNotice != "" || grandchild.InheritedMemoryNotice != "" {
						t.Fatalf("unexpected latest notice: %+v", grandchild)
					}
					live := grandchild.ForkRunID
					turn(live, "a", "fact-grand", "fact-one fact-two fact-three fact-four fact-grand")
					if keyed {
						turn(live, "b", "fact-grandother", "fact-other fact-otherchild fact-grandother")
					}
					requireServedOKJSONRPC(t, rt.Endpoint, "run.pause", map[string]any{"run_id": live, "idempotency_key": "pause-current"})
					requireServedOKJSONRPC(t, rt.Endpoint, "run.continue", map[string]any{"run_id": parent, "idempotency_key": "continue-parent"})
					turn(parent, "a", "fact-original", "fact-one fact-two fact-original")
					if !keyed {
						empty := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": parent, "bundle_hash": rt.BundleHash, "idempotency_key": "from-start", "at_start": true})
						if empty.MemoryNotice != "" {
							t.Fatalf("unexpected start notice: %s", empty.MemoryNotice)
						}
						turn(empty.ForkRunID, "a", "fact-empty", "fact-empty")
						target := writeForkMemorySource(t, "Use the revised instructions.", false)
						fact, err := prepareServeSourceArtifact(servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, process), rt.BundleHash), selected.SourceArtifactWriter(), loadWorkflowValidationBundleAt(t, target))
						if err != nil || fact.BundleHash() == rt.BundleHash {
							t.Fatalf("revised prompt: %v", err)
						}
						rt.BundleHash = fact.BundleHash()
						revised := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": empty.ForkRunID, "bundle_hash": rt.BundleHash, "idempotency_key": "changed-prompt"}).ForkRunID
						turn(revised, "a", "fact-changed", "fact-empty fact-changed")
						if !strings.Contains(string(standIn.Requests()[7].Body), "Use the revised instructions.") {
							t.Fatal("fork did not use the target prompt")
						}
					}
					if len(standIn.Requests()) != map[bool]int{true: 9, false: 8}[keyed] {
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
