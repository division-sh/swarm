package serveapp

import (
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
)

const firstStartManifest = "version: 1.0.0\nplatform_version: '*'\n"

func writeFirstStartProject(t *testing.T, files ...map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for _, group := range files {
		for name, body := range group {
			path := filepath.Join(root, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root
}

func requireFirstStartCommand(t *testing.T, root string, wantCode int, args []string, want ...string) string {
	t.Helper()
	var out lockedBuffer
	code := executeCLIFrom(t.Context(), root, args, &out, &out, Run)
	if code != wantCode {
		t.Fatalf("swarm %s: exit %d, want %d\n%s", strings.Join(args, " "), code, wantCode, out.String())
	}
	for _, text := range want {
		if !strings.Contains(out.String(), text) {
			t.Fatalf("swarm %s does not say %q:\n%s", strings.Join(args, " "), text, out.String())
		}
	}
	return out.String()
}

func firstStartServeArgs(t *testing.T) []string {
	return []string{"serve", "--workspace-backend", "host", "--swarm-dir", t.TempDir(), "--api-listen-addr", "127.0.0.1:0", "--mcp-listen-addr", "127.0.0.1:0"}
}

func waitFirstStartEvents(t *testing.T, endpoint, suffix string, want int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var listed struct {
			Runs []operatorread.RunHeader `json:"runs"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"limit": 100}, &listed)
		got := 0
		for _, run := range listed.Runs {
			var page operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run.RunID}, "limit": 200}, &page)
			for _, event := range page.Events {
				if event.EventName == suffix || strings.HasSuffix(event.EventName, "/"+suffix) {
					got++
				}
			}
		}
		if got == want {
			return
		}
		if got > want || time.Now().After(deadline) {
			t.Fatalf("%s was sent %d times, want %d", suffix, got, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type firstStartHiveTransport func(*http.Request) (*http.Response, error)

func (f firstStartHiveTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// The project from the README, as somebody types it.
func firstStartAgentProject() map[string]string {
	return map[string]string{
		"manifest.yaml":     firstStartManifest,
		"schema.yaml":       "stages: []\ninputs: [question.asked]\noutputs: [question.answered]\n",
		"events.yaml":       "question.asked:\n  text: text\nquestion.answered:\n  text: text\n",
		"agents.yaml":       "helper:\n  role: helper\n  intent: prompts/helper.md\n  model: regular\n  subscriptions: [question.asked]\n  emit_events: [question.answered]\n",
		"prompts/helper.md": "Answer in one word.\nSend your answer as question.answered.\n",
	}
}

func TestFirstStartRefusalsSayWhatToDo(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	for _, key := range []string{"ANTHROPIC_API_KEY", "OPENAI_COMPATIBLE_API_KEY"} {
		unsetEnvForTest(t, key)
	}
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	verify := []string{"verify", "--portable"}
	memory := map[string]string{"agents.yaml": firstStartAgentProject()["agents.yaml"] + "  memory: true\n"}
	const memoryText = "has `memory: true`, which only works in a flow below the top of the project; move the agent into a flow in its own folder and connect it, or remove `memory: true`"
	for _, tc := range []struct {
		name   string
		change map[string]string
		args   []string
		code   int
		want   string
	}{
		{"unknown file", map[string]string{"notes.md": "x\n"}, verify, 2, `Swarm doesn't know the file "notes.md"; put notes in docs/, sample messages in tests/`},
		{"unknown folder", map[string]string{".vscode/settings.json": "{}\n"}, verify, 2, `Swarm doesn't know the folder ".vscode"; a folder here is a flow`},
		{"event nobody takes", map[string]string{"schema.yaml": "stages: []\ninputs: [question.asked]\n"}, verify, 2, "let a node or an agent take it, or list it under `outputs` in `schema.yaml`"},
		{"memory at the top, verify", memory, verify, 2, memoryText},
		{"memory at the top, serve", memory, firstStartServeArgs(t), 1, memoryText},
		{"no model key, serve", map[string]string{".swarm/swarm.yaml": "llm:\n  backend: anthropic\n"}, firstStartServeArgs(t), 1, "store it with `swarm secrets set ANTHROPIC_API_KEY`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireFirstStartCommand(t, writeFirstStartProject(t, firstStartAgentProject(), tc.change), tc.code, tc.args, tc.want)
		})
	}
	t.Run("starter that does not exist", func(t *testing.T) {
		previous := http.DefaultTransport
		t.Cleanup(func() { http.DefaultTransport = previous })
		http.DefaultTransport = firstStartHiveTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
		})
		requireFirstStartCommand(t, t.TempDir(), 2, []string{"new", "hello-wrold"}, `no starter named "hello-wrold" comes with this Swarm; the starters are `, "webhook-responder")
	})
}

// One server start: the payload place from the help leads to the answer, a new
// file in the folder leads with the restart, and a paused run names the command
// that continues it.
func TestFirstStartQuestionToAnswerBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			help := requireFirstStartCommand(t, t.TempDir(), 0, []string{"run", "start", "--help"})
			example := regexp.MustCompile(`swarm run start --event <event-name> --payload (\S+)`).FindStringSubmatch(help)
			if example == nil {
				t.Fatalf("help has no payload example:\n%s", help)
			}
			root := writeFirstStartProject(t, map[string]string{
				"manifest.yaml": firstStartManifest,
				"schema.yaml":   "stages: []\ninputs: [question.asked]\noutputs: [question.answered]\n",
				"events.yaml":   "question.asked:\n  text: text\nquestion.answered:\n  text: text\n",
				"nodes.yaml":    "helper:\n  question.asked:\n    emit:\n      event: question.answered\n      fields:\n        text: payload.text\n",
				example[1]:      "{\"text\": \"What is Swarm?\"}\n",
			})
			_, start := clockDeploymentHarness(t, backend, root)
			_, served := start()
			server := strings.TrimSuffix(served.Endpoint, "/v1/rpc")
			ask := []string{"run", "start", "--event", "question.asked", "--payload", example[1], "--api-port", server[strings.LastIndex(server, ":")+1:]}
			requireFirstStartCommand(t, root, 0, ask, "run started")
			waitFirstStartEvents(t, served.Endpoint, "question.answered", 1)

			added := filepath.Join(root, "tests", "another.json")
			if err := os.WriteFile(added, []byte("{}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			requireFirstStartCommand(t, root, 6, ask, "is not what the server is running, for example because a file in it was added or changed; stop `swarm serve`, start it again with this folder, and repeat this command")
			if err := os.Remove(added); err != nil {
				t.Fatal(err)
			}

			runID := requireServedLiveLandingRunID(t, served.Endpoint, served.BundleHash, ".")
			requireFirstStartCommand(t, root, 0, []string{"control", "pause", runID, "--api-server", server})
			publish := []string{"event", "publish", "question.asked", "--payload-json", `{"text": "Again?"}`, "--api-server", server}
			refused := requireFirstStartCommand(t, root, 6, publish, "all_runs_paused")
			advice := regexp.MustCompile(`remediation=swarm ([a-z]+ [a-z]+ [0-9a-f-]{36})`).FindStringSubmatch(refused)
			if advice == nil {
				t.Fatalf("the refusal names no command:\n%s", refused)
			}
			requireFirstStartCommand(t, root, 0, append(strings.Fields(advice[1]), "--api-server", server))
			requireFirstStartCommand(t, root, 0, publish)
			waitFirstStartEvents(t, served.Endpoint, "question.answered", 2)
		})
	}
}
