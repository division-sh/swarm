package serveapp

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

const agentMemoryRefusal = "@ agents.yaml:5: Agent `helper` has `memory: true`, but it belongs to the main flow. An agent can remember only in a flow that has a folder of its own. With a key there, it has one memory for each customer. Move it into one"

// memoryInAServedProject comes last, in verify and in serve.
const memoryInAServedProject = "If messages are already waiting, first take out only `memory: true`, start the server and let them finish. Then make this change. " + changeOfAServedProject

func agentMemoryProject(memory string) map[string]string {
	return map[string]string{
		"manifest.yaml":     firstStartManifest,
		"schema.yaml":       "inputs: [question.asked]\noutputs: [question.answered]\n",
		"events.yaml":       "question.asked:\n  customer_id: text\n  text: text\nquestion.answered:\n  text: text\n",
		"agents.yaml":       "helper:\n  role: helper\n  intent: prompts/helper.md\n  model: regular\n" + memory + "  subscriptions: [question.asked]\n  emit_events: [question.answered]\n",
		"prompts/helper.md": "Send your answer as question.answered.\n",
	}
}

func withMainFlowKey(files map[string]string) map[string]string {
	files["schema.yaml"] = "instance: customer_id\n" + files["schema.yaml"]
	files["state.yaml"] = "customer_id: text\n"
	return files
}

// agentMemoryModel answers every message once and keeps what it was shown.
func agentMemoryModel(t *testing.T) (url string, shown chan string) {
	t.Helper()
	shown = make(chan string, 8)
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "synthetic-memory-key", func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: "answer", Model: "deepseek-flash", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		var body struct {
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(request.Body, &body); err != nil || len(body.Messages) == 0 {
			return reply, fmt.Errorf("request without messages: %v", err)
		}
		if body.Messages[len(body.Messages)-1].Role == "tool" {
			reply.Text = "Sent."
			return reply, nil
		}
		shown <- string(request.Body)
		reply.Tools = []llmapi.ToolCall{{ID: fmt.Sprintf("call-%d", time.Now().UnixNano()), Name: "emit_question_answered", Arguments: json.RawMessage(`{"text": "noted"}`)}}
		return reply, nil
	})
	return model.URL, shown
}

// startAgentMemoryProject serves the project; ask returns what the model was
// shown for the customer's message.
func startAgentMemoryProject(t *testing.T, backend, root string) (ask func(customer, text string) string) {
	t.Helper()
	url, shown := agentMemoryModel(t)
	setDoctorProviderSecret(t, "OPENAI_COMPATIBLE_API_KEY", "synthetic-memory-key")
	opts, start := clockDeploymentHarness(t, backend, root)
	configureProviderJourneyLLM(t, opts.ConfigPath, "openai_compatible", url, "deepseek-flash")
	_, served := start()
	server, answers := strings.TrimSuffix(served.Endpoint, "/v1/rpc"), 0
	return func(customer, text string) string {
		t.Helper()
		requireFirstStartCommand(t, root, 0, []string{"event", "publish", "question.asked", "--payload-json", fmt.Sprintf(`{"customer_id": %q, "text": %q}`, customer, text), "--api-server", server})
		answers++
		waitFirstStartEvents(t, served.Endpoint, "question.answered", answers)
		select {
		case request := <-shown:
			if !strings.Contains(request, text) {
				t.Fatalf("the agent did not get %q: %s", text, request)
			}
			return request
		case <-time.After(servedProofPollDeadline):
			t.Fatal("the agent was never called")
			return ""
		}
	}
}

func requireMemoryForEachCustomer(t *testing.T, ask func(customer, text string) string) {
	t.Helper()
	ask("ann", "the blue bicycle")
	if again := ask("ann", "and the bell"); !strings.Contains(again, "the blue bicycle") {
		t.Fatalf("the agent forgot ann's first message: %s", again)
	}
	if other := ask("bob", "a red lamp"); strings.Contains(other, "the blue bicycle") || strings.Contains(other, "and the bell") {
		t.Fatalf("bob's agent knows ann's messages: %s", other)
	}
}

// shownFiles reads the files that verify printed under "# <path>".
func shownFiles(t *testing.T, out string) map[string]string {
	t.Helper()
	files, path := map[string]string{}, ""
	for _, line := range strings.SplitAfter(out, "\n") {
		if name, isPath := strings.CutPrefix(line, "# "); isPath {
			path = strings.TrimSuffix(strings.TrimSpace(name), " at the top")
		} else if strings.HasPrefix(line, "  remediation:") {
			break
		} else if path != "" {
			files[path] += line
		}
	}
	if len(files) != 3 {
		t.Fatalf("verify shows %d files:\n%s", len(files), out)
	}
	return files
}

// movedAgentMemoryProject is the project after exactly what verify said.
func movedAgentMemoryProject(t *testing.T) map[string]string {
	t.Helper()
	files := agentMemoryProject("  memory: true\n")
	out := requireFirstStartCommand(t, writeFirstStartProject(t, files), 2, []string{"verify", "--portable"},
		agentMemoryRefusal+", for example `helper`:\n", "Put `agents.yaml` and the files it names into `helper`, and a copy of `manifest.yaml`. "+memoryInAServedProject)
	return moveAgentAsShown(shownFiles(t, out), files)
}

func moveAgentAsShown(moved, files map[string]string) map[string]string {
	moved["events.yaml"], moved["manifest.yaml"], moved["helper/manifest.yaml"] = files["events.yaml"], files["manifest.yaml"], files["manifest.yaml"]
	moved["helper/agents.yaml"], moved["helper/prompts/helper.md"] = files["agents.yaml"], files["prompts/helper.md"]
	return moved
}

func TestAgentMemoryInTheMainFlowIsRefusedByVerifyAndServe(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	keyed := writeFirstStartProject(t, withMainFlowKey(agentMemoryProject("  memory: true\n")))
	keyless := writeFirstStartProject(t, agentMemoryProject("  memory: true\n"))
	for name, root := range map[string]string{"without a key": keyless, "with a key": keyed} {
		t.Run(name, func(t *testing.T) {
			out := requireFirstStartCommand(t, root, 2, []string{"verify", "--portable"}, agentMemoryRefusal)
			if name == "with a key" && (strings.Contains(out, "# helper/schema.yaml") || !strings.Contains(out, "prints under main_flow_key") || !strings.Contains(out, "    to: orders\n")) {
				t.Fatalf("with a key the lines must be those of the main flow's warning, once:\n%s", out)
			}
			requireFirstStartCommand(t, root, 1, firstStartServeArgs(t), agentMemoryRefusal, memoryInAServedProject)
			if strings.Contains(out, "Instead of `customer_id`") {
				t.Fatalf("the event has the field:\n%s", out)
			}
		})
	}
	other := agentMemoryProject("  memory: true\n")
	other["events.yaml"] = strings.Replace(other["events.yaml"], "customer_id", "buyer", 1)
	requireFirstStartCommand(t, writeFirstStartProject(t, other), 2, []string{"verify", "--portable"}, agentMemoryRefusal,
		"Instead of `customer_id`, write the field of `question.asked` that says which customer it is. If it has none, add one.")
}

func TestAgentMemoryMovedAsShownIsOnePerCustomerBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for name, move := range map[string]func(*testing.T) map[string]string{
			"without a key": movedAgentMemoryProject,
			"with a key": func(t *testing.T) map[string]string {
				files := withMainFlowKey(agentMemoryProject("  memory: true\n"))
				return moveMainFlowAsShown(t, files, requireFirstStartCommand(t, writeFirstStartProject(t, files), 2, []string{"verify", "--portable"}, agentMemoryRefusal))
			},
		} {
			t.Run(backend+" "+name, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				root := writeFirstStartProject(t, move(t))
				requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok")
				requireMemoryForEachCustomer(t, startAgentMemoryProject(t, backend, root))
			})
		}
	}
}

func TestAgentMemoryWithoutAKeyIsNamedAndServedBothStores(t *testing.T) {
	const shared = "[INFO] invalid_field_detection @ helper/agents.yaml:5: Agent `helper` in `helper` has one memory for everything that reaches it, also from different customers. For a memory of its own for each customer, give the flow a key, for example `instance: customer_id`."
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			keyed := movedAgentMemoryProject(t)
			keyless := map[string]string{}
			for name, body := range keyed {
				keyless[name] = strings.NewReplacer("instance: customer_id\n", "", "    resolution: select-or-create\n", "").Replace(body)
			}
			delete(keyless, "helper/state.yaml")
			root := writeFirstStartProject(t, keyless)
			requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok", shared)
			ask := startAgentMemoryProject(t, backend, root)
			ask("ann", "the blue bicycle")
			if other := ask("bob", "a red lamp"); !strings.Contains(other, "the blue bicycle") {
				t.Fatalf("a flow without a key has more than one memory: %s", other)
			}
		})
		t.Run(backend+" with the key", func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			root := writeFirstStartProject(t, movedAgentMemoryProject(t))
			if out := requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok"); strings.Contains(out, "has one memory for everything") {
				t.Fatalf("a flow with a key is still named:\n%s", out)
			}
		})
	}
}

// Guard: without the line both projects start.
func TestAgentWithoutMemoryInTheMainFlowStartsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for name, files := range map[string]map[string]string{"without a key": agentMemoryProject(""), "with a key": withMainFlowKey(agentMemoryProject(""))} {
			t.Run(backend+" "+name, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				root := writeFirstStartProject(t, files)
				requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok")
				startAgentMemoryProject(t, backend, root)
			})
		}
	}
}

// A person has a project from before this rule: its store has messages that
// wait, or a customer that was served. Today's server takes no message for an
// agent with this line, so the store gets them before the line is written.
func TestAgentMemoryInAServedProjectBeginsAnewBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, way := range []string{"the line first", "the change first", "without a key"} {
			t.Run(backend+" "+way, func(t *testing.T) { proveServedAgentMemoryBeginsAnew(t, backend, way) })
		}
	}
}

func proveServedAgentMemoryBeginsAnew(t *testing.T, backend, way string) {
	isolateCLIAPIConfigEnv(t)
	project := agentMemoryProject
	if way != "without a key" {
		project = openedAgentMemoryProject
	}
	url, shown := agentMemoryModel(t)
	setDoctorProviderSecret(t, "OPENAI_COMPATIBLE_API_KEY", "synthetic-memory-key")
	root := writeServedAgentMemoryProject(t, "", project(""))
	opts, start := clockDeploymentHarness(t, backend, root)
	configureProviderJourneyLLM(t, opts.ConfigPath, "openai_compatible", url, "deepseek-flash")
	setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
	configureHostWorkspaceProofLifecycle(t)
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = "host", true
	serve := []string{"serve", "--config", opts.ConfigPath, "--workspace-backend", "host", "--api-listen-addr", "127.0.0.1:0", "--mcp-listen-addr", "127.0.0.1:0"}
	publish := func(server, customer, text string) {
		requireFirstStartCommand(t, root, 0, []string{"event", "publish", "task.requested", "--payload-json", fmt.Sprintf(`{"customer_id": %q, "text": %q}`, customer, text), "--api-server", server})
	}
	if way == "without a key" {
		process, served := start()
		publish(strings.TrimSuffix(served.Endpoint, "/v1/rpc"), "ann", "the blue bicycle")
		publish(strings.TrimSuffix(served.Endpoint, "/v1/rpc"), "ann", "and the bell")
		waitFirstStartEvents(t, served.Endpoint, "question.answered", 2)
		if code := process.stop(); code != 0 {
			t.Fatalf("the first server ended with %d", code)
		}
	} else {
		leaveMessagesWaiting(t, backend, opts.ConfigPath, root, "the blue bicycle", "and the bell")
		if len(shown) != 0 {
			t.Fatal("the messages didn't wait")
		}
	}
	writeServedAgentMemoryProject(t, root, project("  memory: true\n"))
	shownByVerify := requireFirstStartCommand(t, root, 2, []string{"verify", "--portable"}, agentMemoryRefusal, memoryInAServedProject)
	change := func() {
		var moved map[string]string
		if way == "without a key" {
			moved = moveAgentAsShown(shownFiles(t, shownByVerify), project("  memory: true\n"))
		} else {
			moved = moveMainFlowAsShown(t, project("  memory: true\n"), shownByVerify)
		}
		for name := range project("") {
			if err := os.Remove(filepath.Join(root, name)); err != nil {
				t.Fatal(err)
			}
		}
		writeServedAgentMemoryProject(t, root, moved)
	}
	if way == "the change first" {
		change()
		requireFirstStartCommand(t, root, 3, serve, "bundle upgrade would strand retained work")
		if err := os.RemoveAll(filepath.Join(root, "orders")); err != nil {
			t.Fatal(err)
		}
		writeServedAgentMemoryProject(t, root, project("  memory: true\n"))
	}
	requireFirstStartCommand(t, root, 1, serve, agentMemoryRefusal, memoryInAServedProject)

	writeServedAgentMemoryProject(t, root, project(""))
	process, served := start()
	server := strings.TrimSuffix(served.Endpoint, "/v1/rpc")
	waitFirstStartEvents(t, served.Endpoint, "question.answered", 2)
	old := mainFlowLiveRun(t, served.Endpoint)
	waitSettledRun(t, root, server, old)
	requireFirstStartCommand(t, root, 0, []string{"control", "pause", old, "--api-server", server})
	waitSettledRun(t, root, server, old)
	requireFirstStartCommand(t, root, 0, []string{"control", "stop", old, "--api-server", server})
	if code := process.stop(); code != 0 {
		t.Fatalf("the server ended with %d", code)
	}

	change()
	_, served = start()
	server = strings.TrimSuffix(served.Endpoint, "/v1/rpc")
	requireFirstStartCommand(t, root, 0, []string{"run", "fork", old, "--at-start", "--source", ".", "--api-server", server})
	fresh := mainFlowLiveRun(t, served.Endpoint)
	if fresh == old {
		t.Fatal("the old run is live again")
	}
	publish(server, "bob", "a red lamp")
	waitFirstStartEvents(t, served.Endpoint, "question.answered", 3)
	waitSettledRun(t, root, server, fresh)
	for run, want := range map[string]int{old: 2, fresh: 1} {
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, served.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 200}, &page)
		asked, answered := 0, 0
		for _, event := range page.Events {
			if event.EventName == "task.requested" {
				asked++
			}
			if strings.HasSuffix(event.EventName, "question.answered") {
				answered++
			}
		}
		if asked != want || answered != want {
			t.Fatalf("run %s has %d messages and %d answers, want %d of each", run, asked, answered, want)
		}
	}
	requests := ""
	for range len(shown) {
		requests += <-shown
	}
	for _, text := range []string{"the blue bicycle", "and the bell", "a red lamp"} {
		if count := strings.Count(requests, text); count != 1 {
			t.Fatalf("the model was asked %q %d times, want once", text, count)
		}
	}
}

// openedAgentMemoryProject has a key, and a node that opens a customer before
// the agent gets that customer's messages.
func openedAgentMemoryProject(memory string) map[string]string {
	files := withMainFlowKey(agentMemoryProject(memory))
	files["schema.yaml"] = strings.Replace(files["schema.yaml"], "inputs: [", "inputs: [customer.opened, ", 1)
	files["events.yaml"] += "customer.opened:\n  customer_id: text\n"
	files["nodes.yaml"] = "opener:\n  customer.opened:\n    guard: true\n"
	return files
}

// The process that is ended with its messages waiting stops at task.requested.
func servedAgentMemoryFiles(files map[string]string) map[string]string {
	out := map[string]string{}
	for name, body := range files {
		out[name] = strings.ReplaceAll(body, "question.asked", "task.requested")
	}
	return out
}

func writeServedAgentMemoryProject(t *testing.T, root string, files map[string]string) string {
	t.Helper()
	files = servedAgentMemoryFiles(files)
	if root == "" {
		return writeFirstStartProject(t, files)
	}
	for name, body := range files {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
	return root
}

// leaveMessagesWaiting ends a server between storing ann's messages and
// handing them to the agent.
func leaveMessagesWaiting(t *testing.T, backend, config, root string, texts ...string) {
	t.Helper()
	request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": root, "Live": true, "Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	server, stored := startUncalledAgentTurnChild(t, []string{"SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request), uncalledAgentTurnChildEnv + "=" + root, startupNodeCutEventEnv + "=task.requested"})
	endpoint := server.endpoint(t) + "/v1/rpc"
	opened := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "customer.opened", "payload": map[string]any{"customer_id": "ann"}, "idempotency_key": "opened"})
	waitProviderResumeSeedDelivery(t, endpoint, opened.EventID)
	for _, text := range texts {
		refused := make(chan string, 1)
		go func() {
			result := publicationCompletionHTTPMethod(t.Context(), endpoint, "event.publish", map[string]any{"event_name": "task.requested", "payload": map[string]any{"customer_id": "ann", "text": text}, "idempotency_key": text})
			if len(result.rpcError) != 0 {
				refused <- string(result.rpcError)
			}
		}()
		select {
		case <-stored:
		case reason := <-refused:
			t.Fatalf("%q was refused: %s", text, reason)
		case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
			t.Fatalf("%q was not stored: %s", text, server.output.String())
		}
	}
	if err := server.kill(); err != nil {
		t.Fatal(err)
	}
}

func mainFlowLiveRun(t *testing.T, endpoint string) string {
	t.Helper()
	var listed struct {
		Runs []operatorread.RunHeader `json:"runs"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"limit": 100}, &listed)
	for _, run := range listed.Runs {
		if run.FlowPath == "." && run.Status == "live" {
			return run.RunID
		}
	}
	t.Fatalf("the main flow has no live run: %+v", listed.Runs)
	return ""
}

var settledRun = regexp.MustCompile(`health +settled, 0 active deliveries, 0 unsettled events`)

func waitSettledRun(t *testing.T, root, server, run string) {
	t.Helper()
	deadline := time.Now().Add(servedProofPollDeadline)
	for {
		out := requireFirstStartCommand(t, root, 0, []string{"run", "status", run, "--api-server", server})
		if settledRun.MatchString(out) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s never settled:\n%s", run, out)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
