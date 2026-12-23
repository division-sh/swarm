package serveapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil"
)

func TestDormantIngressTelegramScaffoldJourney(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	cwd := t.TempDir()
	for _, args := range [][]string{
		{"new", "webhook-responder", "--output", "telegram-agent"},
		{"verify", "telegram-agent"},
		{"test", "telegram-agent", "tests/smoke.yaml"},
	} {
		var out, errOut bytes.Buffer
		if code := executeCLIFrom(context.Background(), cwd, args, &out, &errOut, nil); code != 0 {
			t.Fatalf("public command %v exited %d: stdout=%s stderr=%s", args, code, &out, &errOut)
		}
		if args[0] == "test" && !strings.Contains(out.String(), "swarm test ok: scenarios=1") {
			t.Fatalf("actual private scenario did not finish: %s", &out)
		}
	}
	if _, err := os.Stat(credentialPath); !os.IsNotExist(err) {
		t.Fatalf("structural/mock commands acquired credential authority: %v", err)
	}
	for _, old := range []string{"bot", "swarm.yaml", "swarm.live.yaml"} {
		if _, err := os.Stat(filepath.Join(cwd, "telegram-agent", old)); !os.IsNotExist(err) {
			t.Fatalf("scaffold restored legacy %s: %v", old, err)
		}
	}
}

func TestDormantIngressDevPublishesNoAuthority(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	root := filepath.Join(t.TempDir(), "chat")
	if err := os.MkdirAll(filepath.Join(root, "telegram"), 0o700); err != nil {
		t.Fatal(err)
	}
	trigger, err := os.ReadFile(filepath.Join(repoRootForTest(), "packs/providers/telegram/trigger.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":            "stages: []\ninputs: [inbound.telegram.raw, inbound.telegram.text_message]\n",
		"telegram/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw, callback_action, text_message], verify_secret: webhook_signing_secret, persist_dedupe_markers: true}, cannot: [execute code]}\n",
		"telegram/trigger.yaml":  string(trigger),
	} {
		writeStandingCandidateFile(t, filepath.Join(root, name), body)
	}
	opts := cliapp.ServeOptions{
		SourceRoot: root, ConfigPath: writeStoreBackendRuntimeConfigWithWorkspaceFields(t, "", "", channelOnboardingHostWorkspaceFields()),
		Dev: true, SelfCheck: true, Verbose: true, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		WorkspaceBackend: "host", WorkspaceBackendSet: true,
	}
	process := startServeRuntimeTestProcessAtRepo(t, root, opts)
	process.waitForReadyLine()
	waitForInboundAdmissionServeOutput(t, process, "DORMANT ingress")
	if !strings.Contains(process.outputString(), "DORMANT ingress") {
		t.Fatalf("dev hid the missing-credential decision: %s", process.outputString())
	}
	endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
	var inventory struct {
		Runs []struct {
			Origin struct {
				Kind string `json:"kind"`
			} `json:"origin"`
		} `json:"runs"`
		NextCursor string `json:"next_cursor"`
	}
	requireServedJSONRPCResult(t, endpoint+"/v1/rpc", "run.list", map[string]any{}, &inventory)
	if inventory.Runs == nil || inventory.NextCursor != "" {
		t.Fatalf("incomplete public run inventory: %#v", inventory)
	}
	for _, run := range inventory.Runs {
		if run.Origin.Kind == "" || run.Origin.Kind == "standing_generation" {
			t.Fatalf("fresh dev created a dormant standing generation: %#v", run)
		}
	}
	response, err := http.Post(endpoint+"/webhooks/chat/telegram", "application/json", strings.NewReader(`{"update_id":91,"message":{"message_id":91,"from":{"id":42},"chat":{"id":42,"type":"private"},"text":"not executable"}}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("dev published dormant ingress: HTTP %d", response.StatusCode)
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("dev stop=%d", code)
	}
}

func TestDormantIngressProvisionRestartSignedInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			root := filepath.Join(t.TempDir(), "chat")
			if err := os.MkdirAll(filepath.Join(root, "telegram"), 0o700); err != nil {
				t.Fatal(err)
			}
			trigger, err := os.ReadFile(filepath.Join(repoRootForTest(), "packs/providers/telegram/trigger.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			for name, body := range map[string]string{
				"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
				"schema.yaml":            "stages: []\ninputs: [inbound.telegram.raw, inbound.telegram.text_message]\n",
				"telegram/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw, callback_action, text_message], verify_secret: webhook_signing_secret, persist_dedupe_markers: true}, cannot: [execute code]}\n",
				"telegram/trigger.yaml":  string(trigger),
			} {
				writeStandingCandidateFile(t, filepath.Join(root, name), body)
			}
			opts := cliapp.ServeOptions{SourceRoot: root, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", SelfCheck: true, Verbose: true,
				WorkspaceBackend: "host", WorkspaceBackendSet: true, StoreMode: backend, StoreModeSet: true}
			var db *sql.DB
			if backend == "sqlite" {
				path := filepath.Join(t.TempDir(), "dormant-ingress.sqlite")
				var err error
				db, err = sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				opts.ConfigPath = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend, path, channelOnboardingHostWorkspaceFields())
			} else {
				dsn, opened, cleanup := testutil.StartPostgres(t)
				t.Cleanup(cleanup)
				db = opened
				opts.ConfigPath = writeChannelOnboardingPostgresRuntimeConfig(t, dsn)
			}
			enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
			start := func() (*serveRuntimeTestProcess, string) {
				t.Helper()
				process := startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				return process, "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
			}
			assertDormant := func(process *serveRuntimeTestProcess, endpoint string) {
				t.Helper()
				waitForInboundAdmissionServeOutput(t, process, "DORMANT ingress ./telegram")
				output := process.outputString()
				for _, want := range []string{"DORMANT ingress ./telegram", "telegram.webhook_signing_secret", "then restart", "NOT READY", "file tier"} {
					if !strings.Contains(output, want) {
						t.Fatalf("dormant teaching missing %q:\n%s", want, output)
					}
				}
				resp, err := http.Get(endpoint + "/readyz")
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("otherwise-admissible serve readiness = %d", resp.StatusCode)
				}
				body := `{"update_id":91,"message":{"message_id":91,"from":{"id":42},"chat":{"id":42,"type":"private"},"text":"not executable"}}`
				req, err := http.NewRequest(http.MethodPost, endpoint+"/webhooks/chat/telegram", strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Telegram-Bot-Api-Secret-Token", "telegram-secret")
				resp, err = http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusNotFound {
					t.Fatalf("dormant target remained published: %d", resp.StatusCode)
				}
			}
			secretsCLI := func(args []string, input string) {
				t.Helper()
				restore := installChannelOnboardingCLIInput(t, input)
				defer restore()
				var out, errOut bytes.Buffer
				if code := executeCLIFrom(context.Background(), repoRootForTest(), args, &out, &errOut, nil); code != 0 {
					t.Fatalf("secret command %v exit=%d stdout=%s stderr=%s", args, code, out.String(), errOut.String())
				}
			}
			assertCurrent := func(runID string) string {
				t.Helper()
				var gotRun, gotState string
				if err := db.QueryRow(`SELECT run_id, status FROM runs WHERE flow_path='.' AND landing_run=TRUE`).Scan(&gotRun, &gotState); err != nil {
					t.Fatal(err)
				}
				if gotState != "live" || runID != "" && gotRun != runID {
					t.Fatalf("landing run = %s/%s, want %s/live", gotRun, gotState, runID)
				}
				return gotRun
			}
			process, endpoint := start()
			assertDormant(process, endpoint)
			runID := assertCurrent("")
			secretsCLI([]string{"secrets", "set", "telegram.webhook_signing_secret", "--stdin"}, "telegram-secret\n")
			assertDormant(process, endpoint)
			if code := process.stop(); code != 0 {
				t.Fatalf("initial stop=%d", code)
			}
			process, endpoint = start()
			assertCurrent(runID)
			requireStandingTelegramSignatureRejection(t, endpoint)
			sendStandingTelegramUpdate(t, endpoint, 92, 42, process.outputString)
			duplicateRequest, err := http.NewRequest(http.MethodPost, endpoint+"/webhooks/chat/telegram", strings.NewReader(`{"update_id":92,"message":{"message_id":92,"from":{"id":42},"chat":{"id":42,"type":"private"},"text":"hello 92"}}`))
			if err != nil {
				t.Fatal(err)
			}
			duplicateRequest.Header.Set("Content-Type", "application/json")
			duplicateRequest.Header.Set("X-Telegram-Bot-Api-Secret-Token", "telegram-secret")
			duplicate, err := http.DefaultClient.Do(duplicateRequest)
			if err != nil {
				t.Fatal(err)
			}
			var receipt struct {
				Status string `json:"status"`
			}
			decodeErr := json.NewDecoder(duplicate.Body).Decode(&receipt)
			_ = duplicate.Body.Close()
			if decodeErr != nil || duplicate.StatusCode != http.StatusOK || receipt.Status != "duplicate" {
				t.Fatalf("exact duplicate response = %d/%#v/%v", duplicate.StatusCode, receipt, decodeErr)
			}
			var published int
			if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_name = 'inbound.telegram.raw'`).Scan(&published); err != nil || published != 1 {
				t.Fatalf("signed raw event dedupe = %d, %v", published, err)
			}
			secretsCLI([]string{"secrets", "set", "telegram.webhook_signing_secret", "--stdin"}, "unadmitted-in-process-rotation\n")
			rotated, err := http.NewRequest(http.MethodPost, endpoint+"/webhooks/chat/telegram", strings.NewReader(`{"update_id":999,"message":{"message_id":999,"from":{"id":42},"chat":{"id":42,"type":"private"},"text":"unadmitted"}}`))
			if err != nil {
				t.Fatal(err)
			}
			rotated.Header.Set("Content-Type", "application/json")
			rotated.Header.Set("X-Telegram-Bot-Api-Secret-Token", "unadmitted-in-process-rotation")
			refused, err := http.DefaultClient.Do(rotated)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, refused.Body)
			_ = refused.Body.Close()
			if refused.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("unadmitted credential rotation accepted: %d", refused.StatusCode)
			}
			assertCurrent(runID)
			if err := db.QueryRow(`SELECT COUNT(*) FROM events WHERE event_name = 'inbound.telegram.raw'`).Scan(&published); err != nil || published != 1 {
				t.Fatalf("refused credential rotation mutated history: count=%d err=%v", published, err)
			}
			if code := process.stop(); code != 0 {
				t.Fatalf("enabled stop=%d", code)
			}
			secretsCLI([]string{"secrets", "remove", "telegram.webhook_signing_secret"}, "")
			process, endpoint = start()
			assertDormant(process, endpoint)
			assertCurrent(runID)
			if code := process.stop(); code != 0 {
				t.Fatalf("dormant retained stop=%d", code)
			}
			secretsCLI([]string{"secrets", "set", "telegram.webhook_signing_secret", "--stdin"}, "telegram-secret\n")
			process, endpoint = start()
			assertCurrent(runID)
			sendStandingTelegramUpdate(t, endpoint, 93, 42, process.outputString)
			if code := process.stop(); code != 0 {
				t.Fatalf("restored stop=%d", code)
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM runs WHERE flow_path='.'`).Scan(&published); err != nil || published != 1 {
				t.Fatalf("credential restoration minted a successor: %d, %v", published, err)
			}
		})
	}
}

func TestDormantIngressDoesNotWaiveLiveModelReadiness(t *testing.T) {
	for _, dev := range []bool{false, true} {
		name := "serve"
		if dev {
			name = "dev"
		}
		t.Run(name, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			t.Setenv("ANTHROPIC_API_KEY", "")
			t.Setenv("TELEGRAM_BOT_TOKEN", "")
			root := filepath.Join(t.TempDir(), "chat")
			if err := os.MkdirAll(filepath.Join(root, "telegram"), 0o700); err != nil {
				t.Fatal(err)
			}
			trigger, err := os.ReadFile(filepath.Join(repoRootForTest(), "packs/providers/telegram/trigger.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			for name, body := range map[string]string{
				"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
				"schema.yaml":            "stages: []\ninputs: [inbound.telegram.raw, inbound.telegram.text_message]\n",
				"telegram/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw, callback_action, text_message], verify_secret: webhook_signing_secret, persist_dedupe_markers: true}, cannot: [execute code]}\n",
				"telegram/trigger.yaml":  string(trigger),
				"agents.yaml":            "phrase-bot:\n  role: phrase_bot\n  intent: {inline: Require the independently selected Live model before handling inbound text.}\n  model: regular\n  subscriptions: [inbound.telegram.text_message]\n  emit_events: []\n",
			} {
				writeStandingCandidateFile(t, filepath.Join(root, name), body)
			}
			backend, storePath := "sqlite", filepath.Join(t.TempDir(), "model-readiness.sqlite")
			if dev {
				backend, storePath = "", ""
			}
			var output bytes.Buffer
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			code := runFrom(ctx, root, cliapp.ServeOptions{SourceRoot: root, ConfigPath: writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend, storePath, channelOnboardingHostWorkspaceFields()),
				Dev: dev, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", WorkspaceBackend: "host", WorkspaceBackendSet: true, Output: &output})
			if code == 0 || ctx.Err() != nil || !strings.Contains(output.String(), "provider_credential_missing component=llm-provider") || strings.Contains(output.String(), "[22/22]") {
				t.Fatalf("dormant ingress waived an independently selected live model: exit=%d context=%v\n%s", code, ctx.Err(), output.String())
			}
		})
	}
}

func TestDormantIngressDoesNotWaiveIndependentOutboundCredential(t *testing.T) {
	testDormantIngressDoesNotWaiveIndependentOutboundCredential(t)
}

func TestServeRequiresImportedProviderCredentialsOnlyForUsedTools(t *testing.T) {
	for _, used := range []bool{false, true} {
		name := "unused"
		if used {
			name = "used"
		}
		t.Run(name, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			unsetStoreSelectorEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			t.Setenv("SWARM_MANAGED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "managed.json"))
			root := filepath.Join(t.TempDir(), "project")
			copyReleaseFixtureTree(t, filepath.Join(repoRootForTest(), "examples/routing/root-ingress"), root)
			var out, errOut bytes.Buffer
			if code := executeCLIFrom(t.Context(), root, []string{"import", "notion"}, &out, &errOut, nil); code != 0 {
				t.Fatalf("swarm import notion exit=%d\n%s\n%s", code, out.String(), errOut.String())
			}
			out.Reset()
			errOut.Reset()
			if code := executeCLIFrom(t.Context(), root, []string{"describe", "pack", "notion"}, &out, &errOut, nil); code != 0 || !strings.Contains(out.String(), "notion.notion_oauth") {
				t.Fatalf("describe pack lost the imported credential requirement: exit=%d\n%s\n%s", code, out.String(), errOut.String())
			}
			if used {
				path := filepath.Join(root, "nodes.yaml")
				nodes, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				writeStandingCandidateFile(t, path, string(nodes)+`notifier:
  platform.boot:
    activity:
      id: append_item
      tool: notion.append_block_children
      input:
        block_id: "fixture"
        children: []
`)
			}
			args := []string{"serve", "--dev", "--no-feed", "--workspace-backend", "host",
				"--swarm-dir", filepath.Join(t.TempDir(), "state"), "--api-listen-addr", "127.0.0.1:0", "--mcp-listen-addr", "127.0.0.1:0"}
			process := startRuntimeTestProcessWithRunner(t, root, cliapp.ServeOptions{}, func(ctx context.Context, root string, opts cliapp.ServeOptions) int {
				return executeCLIFrom(ctx, root, args, opts.Output, opts.ErrorOutput, Run)
			})
			if !used {
				process.waitForReadyLine()
				if code := process.stop(); code != 0 {
					t.Fatalf("unused connector serve stop=%d\n%s", code, process.outputString())
				}
				return
			}
			code, exited := process.waitForExit(15 * time.Second)
			output := process.outputString()
			if !exited || code == 0 || serveOutputIsReady(output) ||
				!strings.Contains(output, "managed_credential_state @ notion.notion_oauth") ||
				!strings.Contains(output, "tool notion.append_block_children") {
				t.Fatalf("used connector should refuse with its exact credential before ready: exit=%d exited=%t\n%s", code, exited, output)
			}
		})
	}
}

func TestDormantIngressClaimedTelegramRequiresTokenOnRestartBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			h := newChannelOnboardingE2EHarness(t, backend, true)
			h.registration = registerChannelFixtureAccount(t, h.opts.ConfigPath, "claimed-token", "420079", h.provider)
			tokenKey := ""
			for _, credential := range h.registration.CredentialAdmissions {
				if credential.Role == "telegram.telegram_bot_token" {
					if tokenKey != "" {
						t.Fatal("competing admitted tokens")
					}
					tokenKey = credential.StoreKey
				}
			}
			if tokenKey == "" {
				t.Fatal("registered account has no admitted token")
			}
			h.start(t)
			waitForInboundAdmissionServeOutput(t, h.process, "credential "+tokenKey+" ")
			h.stop(t)
			store, err := runtimecredentials.NewFileStore(h.credentialPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Delete(t.Context(), tokenKey); err != nil {
				t.Fatal(err)
			}
			if _, present, err := store.Get(t.Context(), tokenKey); err != nil || present {
				t.Fatalf("claimed credential not removed: present=%t err=%v", present, err)
			}
			registrations, deliveries := h.provider.Counts()
			process := startServeRuntimeTestProcess(t, h.opts)
			code, exited := process.waitForExit(15 * time.Second)
			output := process.outputString()
			if !exited || code == 0 ||
				!strings.Contains(output, "channel publication credential admission is no longer current") {
				t.Fatalf("claimed channel should refuse before ready for missing %s: exit=%d exited=%t\n%s", tokenKey, code, exited, output)
			}
			for _, line := range strings.Split(output, "\n") {
				fields := strings.Fields(line)
				if len(fields) >= 3 && fields[0] == "[22/22]" && fields[1] == "ready" && fields[2] == "ok" {
					t.Fatalf("claimed channel reached readiness without its token\n%s", output)
				}
			}
			if gotRegistrations, gotDeliveries := h.provider.Counts(); gotRegistrations != registrations || gotDeliveries != deliveries {
				t.Fatalf("missing token reached provider registration or delivery: counts=%d/%d before=%d/%d",
					gotRegistrations, gotDeliveries, registrations, deliveries)
			}
		})
	}
}

func testDormantIngressDoesNotWaiveIndependentOutboundCredential(t *testing.T) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	unsetEnvForTest(t, "TELEGRAM_BOT_TOKEN")
	unsetEnvForTest(t, "telegram.telegram_bot_token")
	root := writeStandingTelegramServeFixture(t, "http://127.0.0.1:1")
	for _, file := range []string{"agents.yaml", "events.yaml"} {
		if err := os.Remove(filepath.Join(root, "telegram-chat", file)); err != nil {
			t.Fatal(err)
		}
	}
	writeStandingCandidateFile(t, filepath.Join(root, "telegram-chat", "nodes.yaml"), `independent-notifier:
  platform.boot:
    activity:
      id: independent_notice
      tool: telegram.send_message
      input:
        chat_id: "1234"
        text: "independent notice"
`)
	var output bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	code := runFrom(ctx, root, cliapp.ServeOptions{SourceRoot: root, ConfigPath: writeStoreBackendRuntimeConfigWithWorkspaceFields(t, "sqlite", filepath.Join(t.TempDir(), "outbound-readiness.sqlite"), channelOnboardingHostWorkspaceFields()),
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", WorkspaceBackend: "host", WorkspaceBackendSet: true,
		TestLLMRuntime: servedNoopLLMRuntime{}, Output: &output})
	if code == 0 || ctx.Err() != nil || !strings.Contains(output.String(), "credential_key_exists @ telegram.telegram_bot_token") || !strings.Contains(output.String(), "tool telegram.send_message") || !strings.Contains(output.String(), "independent-notifier") || strings.Contains(output.String(), "[22/22]") {
		t.Fatalf("dormant ingress waived independent outbound demand: exit=%d context=%v\n%s", code, ctx.Err(), output.String())
	}
}
