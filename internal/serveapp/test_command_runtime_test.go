package serveapp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/scenarioderivation"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/internal/store/testsql"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	"github.com/gorilla/websocket"

	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
)

func TestSwarmTestPrivateSQLiteNoLiveLLMProof(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("PATH", t.TempDir())
	t.Run("github_templated_raw", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "typed-github")
		for file, body := range map[string]string{
			"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			"schema.yaml":   "stages: []\ninputs: [inbound.github.issue_opened]\noutputs: [issue.received]\n",
			"events.yaml":   "issue.received:\n  title: text\n",
			"nodes.yaml": `
receiver:
  inbound.github.issue_opened:
    emit: {event: issue.received, fields: {title: payload.title}}
`,
			"tests/github.yaml": `
name: typed GitHub webhook double
steps:
  - publish: inbound.github.issue_opened
    payload: {installation_id: 1, repository_owner: example, repository_name: demo, issue_number: 2, title: Synthetic issue}
expect:
  events:
    include: [inbound.github.issue_opened, issue.received]
  no_dead_letters: true
`,
		} {
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, file), body)
		}
		if _, err := packartifact.ImportEmbeddedPack(root, "github", packfixture.EmbeddedBase(t)); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		code := executeCLIFrom(t.Context(), repoRootForTest(), []string{
			"test", root, "--timeout", "10s", "--poll-interval", "25ms",
		}, &stdout, &stderr, nil)
		if code != 0 || !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") {
			t.Fatalf("private GitHub scenario code=%d stderr=%s stdout=%s", code, &stderr, &stdout)
		}
	})
	sourceRoot := writeScenarioRunnerFixture(t)
	var stdout, stderr bytes.Buffer
	code := executeCLIFrom(context.Background(), repoRootForTest(), []string{
		"test", sourceRoot, "--timeout", "10s", "--poll-interval", "25ms",
	}, &stdout, &stderr, nil)
	if code != 0 || !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") {
		t.Fatalf("code=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, tc := range []struct {
		name, payload, refusal string
	}{
		{"set provides pattern", "generate: true, set: {to: '+15550100123'}", ""},
		{"missing fixture", "generate: true", "no canonical generated witness"},
		{"invalid fixture", "generate: true, set: {to: invalid}", "pattern"},
		{"generation disabled", "generate: false, set: {to: '+15550100123'}", "generate must be true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := canonicalrouting.CopyKeyedRootRawIngress(t)
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [inbound.partner.raw, inbound.partner.message]\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "state.yaml"), "processed_count: 0\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), `receiver:
  inbound.partner.raw:
    data_accumulation:
      source_event: inbound.partner.raw
      writes:
        - {target_field: processed_count, value: state.processed_count + 1}
  inbound.partner.message:
    data_accumulation:
      source_event: inbound.partner.message
      writes:
        - {target_field: processed_count, value: state.processed_count + 1}
`)
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "partner/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "partner/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: message, required: true}
event_name: {literal: raw}
normalized_events:
  - event: message
    fields:
      provider_event_id: {from: delivery_id, schema: {type: string, minLength: 1}}
      to: {from: to, schema: {type: string, pattern: '^\+[1-9][0-9]{1,14}$'}}
`)
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "tests/pattern.yaml"), "name: explicit pattern fixture\nderive:\n  flow: '.'\n  input: inbound.partner.message\n  payload: {"+tc.payload+"}\n")
			for _, args := range [][]string{{"verify", root, "--portable"}, {"test", root}} {
				t.Run(args[0], func(t *testing.T) {
					var out, errOut bytes.Buffer
					code := executeCLIFrom(t.Context(), repoRootForTest(), args, &out, &errOut, nil)
					if tc.refusal == "" {
						if code != 0 {
							t.Fatalf("code=%d stdout=%s stderr=%s", code, &out, &errOut)
						}
					} else if code == 0 || !strings.Contains(out.String()+errOut.String(), tc.refusal) {
						t.Fatalf("code=%d stdout=%s stderr=%s, want refusal %q", code, &out, &errOut, tc.refusal)
					}
				})
			}
			for _, args := range [][]string{{"describe", root, "--json"}, {"describe", "routes", root, "--json"}} {
				var out, errOut bytes.Buffer
				if code := executeCLIFrom(t.Context(), repoRootForTest(), args, &out, &errOut, nil); code != 0 || out.Len() == 0 {
					t.Fatalf("diagnostic %v code=%d stdout=%s stderr=%s", args[:len(args)-1], code, &out, &errOut)
				}
			}
			if tc.refusal != "" {
				var out lockedBuffer
				code := runFrom(t.Context(), repoRootForTest(), cliapp.ServeOptions{
					SourceRoot: root, SwarmDir: t.TempDir(), SwarmDirSet: true, StoreMode: "sqlite",
					APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", Output: &out,
				})
				if code == 0 || !strings.Contains(out.String(), tc.refusal) {
					t.Fatalf("serve code=%d output=%s, want refusal %q", code, out.String(), tc.refusal)
				}
			}
		})
	}
}

func TestServedParityHarnessGeneratedInputFixtureLifecycle(t *testing.T) {
	servedparity.Run(t, servedparity.MustScenario(servedparity.ScenarioGeneratedInputFixtureLifecycle), runServedGeneratedInputFixtureBackendProof)
}

func TestServedParityHarnessDerivedScenarioLifecycle(t *testing.T) {
	servedparity.Run(t, servedparity.MustScenario(servedparity.ScenarioDerivedScenarioLifecycle), runServedDerivedScenarioBackendProof)
}

func TestServedParityHarnessAuthoredScenarioMaterializationLifecycle(t *testing.T) {
	servedparity.Run(t, servedparity.MustScenario(servedparity.ScenarioDerivedScenarioLifecycle), func(t *testing.T, backend servedparity.Backend) { runServedDerivedScenarioProof(t, backend, true) })
}

func TestInternalLifecycleScenarioConsumesAdmittedSourceAcrossSupportedBackendsAndModes(t *testing.T) {
	for _, backend := range []storebackend.Backend{storebackend.BackendSQLite, storebackend.BackendPostgres} {
		for _, dev := range []bool{false, true} {
			if dev && backend != storebackend.BackendSQLite {
				continue
			}
			name := backend.String() + "/nondev"
			if dev {
				name = backend.String() + "/dev"
			}
			t.Run(name, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				unsetStoreSelectorEnv(t)
				t.Setenv("PATH", t.TempDir())
				t.Setenv("ANTHROPIC_API_KEY", "")
				t.Setenv("TELEGRAM_BOT_TOKEN", "")
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
				sourceRoot := canonicalrouting.WriteNovelDerivedScenarioBundleWithRootInput(t)
				admitNovelDerivedExistingRunRoot(t, sourceRoot)
				testsDir := filepath.Join(sourceRoot, "tests")
				if err := os.MkdirAll(testsDir, 0o755); err != nil {
					t.Fatalf("create authored scenario directory: %v", err)
				}
				if err := os.WriteFile(filepath.Join(testsDir, "authored.yaml"), []byte(`
name: authored source posture
steps:
  - publish: fulfillment.requested
    payload: {order_id: authored}
expect:
  events:
    include: [fulfillment.requested]
  no_dead_letters: true
`), 0o644); err != nil {
					t.Fatalf("write authored scenario: %v", err)
				}

				configPath := ""
				repo := repoRootForTest()
				opts := cliapp.ServeOptions{
					SourceRoot: sourceRoot, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", Dev: dev,
					SelfCheck: true, Verbose: true,
					TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
				}
				switch backend {
				case storebackend.BackendSQLite:
					stubServeRuntimeWorkspaceLifecycle(t)
					sqlitePath := filepath.Join(t.TempDir(), "source-posture.sqlite")
					if dev {
						repo = sourceRoot
						sqlitePath = ""
					}
					configPath = writeMockAgentRuntimeConfig(t, backend.String(), sqlitePath)
				case storebackend.BackendPostgres:
					_, _, _ = installServeRuntimeEmptyPostgresTestStores(t, func() cliapp.ServeWorkspaceLifecycle { return serveRuntimeWorkspaceStub{} })
					configPath = writeMockAgentRuntimeConfig(t, backend.String(), "")
					opts.StoreMode = backend.String()
					opts.StoreModeSet = true
				default:
					t.Fatalf("unsupported backend %q", backend)
				}
				opts.ConfigPath = configPath
				process := startOwnedMockLifecycleTestProcess(t, repo, t.TempDir(), opts)
				process.waitForReadyLine()
				endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
				for _, args := range [][]string{
					{"test", sourceRoot, "--timeout", "5s", "--poll-interval", "10ms"},
					{"test", sourceRoot, "--derive", ".", "--input", "fulfillment.requested", "--timeout", "5s", "--poll-interval", "10ms"},
				} {
					var stdout, stderr bytes.Buffer
					commandArgs := append(append([]string(nil), args...), "--config", configPath)
					if code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), commandArgs, endpoint, &stdout, &stderr, servedTestProcessRuntime(t, process)); code != 0 {
						t.Fatalf("%s command %v code=%d stdout=%s stderr=%s", name, args, code, stdout.String(), stderr.String())
					}
					if !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") {
						t.Fatalf("%s command %v output missing success: %s", name, args, stdout.String())
					}
				}
			})
		}
	}
}

func TestServeDoesNotExposeRetiredProjectReloadSurface(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	stubServeRuntimeWorkspaceLifecycle(t)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	sourceRoot := canonicalrouting.WriteNovelDerivedScenarioBundleWithRootInput(t)
	schemaPath := filepath.Join(sourceRoot, "schema.yaml")
	schema, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	waiting := strings.Replace(string(schema), "stages: {done: {final: true}}", "stages: {waiting: {}}", 1)
	if waiting == string(schema) {
		t.Fatal("changed-source fixture has no birth-only terminal root stage")
	}
	writeWorkflowValidationFixtureFile(t, schemaPath, waiting)
	testsDir := filepath.Join(sourceRoot, "tests")
	if err := os.MkdirAll(testsDir, 0o755); err != nil {
		t.Fatalf("create authored scenario directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(testsDir, "authored.yaml"), []byte(`
name: replacement source posture
steps:
  - publish: fulfillment.requested
    payload: {order_id: authored-replacement}
expect:
  events:
    include: [fulfillment.requested]
  no_dead_letters: true
`), 0o644); err != nil {
		t.Fatalf("write authored scenario: %v", err)
	}
	configPath := writeMockAgentRuntimeConfig(t, storebackend.BackendSQLite.String(), "")
	managerReady := make(chan *runtimepkg.RuntimeContextManager, 1)
	process := startServeRuntimeTestProcessAtRepo(t, sourceRoot, cliapp.ServeOptions{
		ConfigPath: configPath, SourceRoot: sourceRoot,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		Dev: true, NoFeed: true, SelfCheck: true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
		TestRuntimeContextsReadyHook: func(manager *runtimepkg.RuntimeContextManager) {
			managerReady <- manager
		},
	})
	process.waitForReadyLine()
	endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())
	rpcEndpoint := endpoint + "/v1/rpc"

	var predecessorIdentity apiv1.RuntimeIdentityResult
	requireServedJSONRPCResult(t, rpcEndpoint, "runtime.identity", map[string]any{}, &predecessorIdentity)
	if len(predecessorIdentity.SourceArtifacts) != 1 {
		t.Fatalf("predecessor runtime identity = %#v, want one source", predecessorIdentity)
	}
	predecessorHash := predecessorIdentity.SourceArtifacts[0].BundleHash

	scenarioPath := filepath.Join(testsDir, "authored.yaml")
	scenarioBody, err := os.ReadFile(scenarioPath)
	if err != nil {
		t.Fatalf("read authored scenario: %v", err)
	}
	replaced := strings.Replace(string(scenarioBody), "authored-replacement", "authored-successor", 1)
	if replaced == string(scenarioBody) {
		t.Fatalf("scenario did not contain replacement payload:\n%s", scenarioBody)
	}
	if err := os.WriteFile(scenarioPath, []byte(replaced), 0o644); err != nil {
		t.Fatalf("write changed-hash scenario: %v", err)
	}
	manager := <-managerReady
	publication, err := manager.CurrentPublication()
	if err != nil {
		t.Fatalf("current replacement publication: %v", err)
	}
	successorHash := publication.PrimaryBundle.BundleHash
	if successorHash != predecessorHash {
		t.Fatalf("current primary hash = %q after disk edit, want retained source generation %q", successorHash, predecessorHash)
	}

	var successorIdentity apiv1.RuntimeIdentityResult
	requireServedJSONRPCResult(t, rpcEndpoint, "runtime.identity", map[string]any{}, &successorIdentity)
	if len(successorIdentity.SourceArtifacts) != 1 || successorIdentity.SourceArtifacts[0].BundleHash != successorHash {
		t.Fatalf("runtime identity = %#v, want retained persisted source %s", successorIdentity, successorHash)
	}
	var health struct {
		Bundle runtimecontracts.BundleIdentity `json:"bundle"`
	}
	requireServedJSONRPCResult(t, rpcEndpoint, "health.check", map[string]any{}, &health)
	if health.Bundle.BundleHash != successorHash {
		t.Fatalf("health bundle = %#v, want successor %s", health.Bundle, successorHash)
	}
	requireServedHealthSubscriptionBundle(t, endpoint, successorHash)

	for _, args := range [][]string{
		{"test", sourceRoot, "--timeout", "5s", "--poll-interval", "10ms"},
		{"test", sourceRoot, "--derive", ".", "--input", "fulfillment.requested", "--timeout", "5s", "--poll-interval", "10ms"},
	} {
		var stdout, stderr bytes.Buffer
		commandArgs := append(append([]string(nil), args...), "--config", configPath)
		if code := executeCLIFrom(context.Background(), repoRootForTest(), commandArgs, &stdout, &stderr, nil); code != 0 {
			t.Fatalf("private changed-source command %v code=%d stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
		}
		var unchanged apiv1.RuntimeIdentityResult
		requireServedJSONRPCResult(t, rpcEndpoint, "runtime.identity", map[string]any{}, &unchanged)
		if !reflect.DeepEqual(unchanged.SourceArtifacts, predecessorIdentity.SourceArtifacts) {
			t.Fatal("private test changed the retained live source authority")
		}
	}

}

func requireServedHealthSubscriptionBundle(t *testing.T, endpoint, wantHash string) {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(endpoint, "http") + "/v1/ws"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer " + apiv1.DefaultLoopbackAPIToken}})
	if err != nil {
		t.Fatalf("dial health subscription: %v", err)
	}
	defer conn.Close()
	if err := conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": "health-replacement", "method": "health.subscribe", "params": map[string]any{}}); err != nil {
		t.Fatalf("write health subscription: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var response struct {
		Result struct {
			SubscriptionID string `json:"subscription_id"`
		} `json:"result"`
		Error *servedJSONRPCError `json:"error"`
	}
	if err := conn.ReadJSON(&response); err != nil {
		t.Fatalf("read health subscription response: %v", err)
	}
	if response.Error != nil || response.Result.SubscriptionID == "" {
		t.Fatalf("health subscription response = %#v", response)
	}
	var notification struct {
		Params struct {
			Result struct {
				Bundle runtimecontracts.BundleIdentity `json:"bundle"`
			} `json:"result"`
		} `json:"params"`
	}
	if err := conn.ReadJSON(&notification); err != nil {
		t.Fatalf("read health subscription notification: %v", err)
	}
	if notification.Params.Result.Bundle.BundleHash != wantHash {
		t.Fatalf("health subscription bundle = %#v, want %s", notification.Params.Result.Bundle, wantHash)
	}
}

func TestServeRuntimeConfiguredChannelBindingProjectsOnce(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	stubServeRuntimeWorkspaceLifecycle(t)
	sourceRoot := canonicalrouting.WriteNovelDerivedScenarioBundleWithRootInput(t)
	if err := os.CopyFS(filepath.Join(sourceRoot, "telegram"), os.DirFS(filepath.Join(repoRootForTest(), "packs/providers/telegram"))); err != nil {
		t.Fatal(err)
	}
	configPath := writeMockAgentRuntimeConfig(t, storebackend.BackendSQLite.String(), filepath.Join(t.TempDir(), "channel-projection.sqlite"))
	rawConfig, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	configured := string(rawConfig) + `
channels:
  bindings:
    ops:
      pack: telegram
      destination: "42"
`
	if err := os.WriteFile(configPath, []byte(configured), 0o644); err != nil {
		t.Fatal(err)
	}
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	writeChannelOnboardingLiveToolCredentials(t, credentialPath)
	process := startServeRuntimeTestProcess(t, cliapp.ServeOptions{
		ConfigPath: configPath, SourceRoot: sourceRoot,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		SelfCheck: true,
	})
	process.waitForReadyLine()
	rt := servedTestProcessRuntime(t, process)
	if rt == nil || rt.Options.WorkflowModule == nil {
		t.Fatal("configured channel runtime is incomplete")
	}
	if _, contaminated := rt.Options.WorkflowModule.SemanticSource().ToolEntries()["channel.ops.deliver"]; contaminated {
		t.Fatal("configured channel runtime contaminated immutable source with deployment tool")
	}
	presentation, available := rt.ChannelActivations.AcquirePresentation()
	if !available {
		t.Fatal("configured channel activation publication is unavailable")
	}
	defer presentation.Release()
	if _, ok := presentation.ToolEntries()["channel.ops.deliver"]; !ok {
		t.Fatal("configured channel activation publication omitted channel.ops.deliver tool")
	}
}

func TestScaffoldAdmittedArchetypesRunUneditedZeroCredentialSQLite(t *testing.T) {
	for _, archetype := range []string{"zero-agent-automation", "webhook-responder"} {
		archetype := archetype
		t.Run(archetype, func(t *testing.T) {
			runScaffoldArchetypeSQLiteProof(t, archetype)
		})
	}
}

func TestScaffoldZeroAgentAutomationSendsThroughLinkedTelegramAccount(t *testing.T) {
	h := newChannelOnboardingE2EHarness(t, servedparity.BackendDefaultSQLite, true)
	writeChannelOnboardingLiveToolCredentials(t, h.credentialPath)
	h.opts.SourceRoot = scaffoldConformanceArchetype(t, "zero-agent-automation")
	const token = "starter-bot-token"
	h.provider.SetResourceID(token, 420079)
	writeStandingCandidateFile(t, filepath.Join(h.opts.SourceRoot, "policy.yaml"), "operator_account: \"420079\"\n")
	registerChannelFixtureAccount(t, h.opts.ConfigPath, token, "420079")
	h.start(t)
	defer h.stop(t)
	requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
		"bundle_hash": channelAnchorBundleHash(t, h.rpcEndpoint()), "event_name": "automation.requested",
		"payload": map[string]any{"chat_id": "1001", "text": "hello from Swarm"}, "idempotency_key": "starter-notification",
	})
	for deadline := time.Now().Add(10 * time.Second); h.provider.Delivery(0) == nil && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	h.stop(t)
	if got := h.provider.Delivery(0); got["chat_id"] != "1001" || got["text"] != "hello from Swarm" || h.provider.Delivery(1) != nil {
		t.Fatalf("want exactly one starter notification, got %v and %v", got, h.provider.Delivery(1))
	}
}

func TestSwarmTestImportedStarterScenariosRunOnlyWhenSelected(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	parent := filepath.Join(t.TempDir(), "parent")
	copyReleaseFixtureTree(t, filepath.Join(repoRootForTest(), "examples/routing/root-ingress"), parent)
	child := filepath.Join(parent, "child")
	copyReleaseFixtureTree(t, filepath.Join(repoRootForTest(), "internal/cliapp/archetypes/zero-agent-automation"), child)
	for _, row := range []struct {
		name    string
		args    []string
		want    string
		refusal bool
	}{
		// The child's unwired input remains independently invalid in this parent.
		{"verify_unwired_parent", []string{"verify", "--portable", "."}, "[BLOCKER] input_pin_wiring @ child", true},
		{"verify_child", []string{"verify", "--portable", "child"}, "verify ok", false},
		// An explicit file is admitted, but it does not bypass the parent's wiring checks.
		{"explicit_child_file_from_parent", []string{"test", ".", "child/tests/smoke.yaml"}, "[BLOCKER] input_pin_wiring @ child", true},
		{"run_child", []string{"test", "child"}, "swarm test ok: scenarios=1", false},
	} {
		t.Run(row.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			code := executeCLIFrom(t.Context(), parent, row.args, &out, &errOut, nil)
			if (code != 0) != row.refusal || !strings.Contains(out.String()+errOut.String(), row.want) {
				t.Fatalf("swarm %v exit=%d, want %q (refusal=%t)\n%s\n%s",
					row.args, code, row.want, row.refusal, out.String(), errOut.String())
			}
		})
	}
	t.Run("verify_parent_with_provider_owned_child_input", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		copyReleaseFixtureTree(t, filepath.Join(repoRootForTest(), "examples/routing/root-ingress"), parent)
		var out, errOut bytes.Buffer
		if code := executeCLIFrom(t.Context(), parent, []string{"new", "webhook-responder", "--output", "child"}, &out, &errOut, nil); code != 0 {
			t.Fatalf("swarm new webhook-responder exit=%d\n%s\n%s", code, out.String(), errOut.String())
		}
		out.Reset()
		errOut.Reset()
		if code := executeCLIFrom(t.Context(), parent, []string{"verify", "--portable"}, &out, &errOut, nil); code != 0 || !strings.Contains(out.String(), "verify ok") {
			t.Fatalf("parent verify exit=%d\n%s\n%s", code, out.String(), errOut.String())
		}
	})
}

func TestServedParityHarnessPublicMockApprovalLifecycle(t *testing.T) {
	servedparity.Run(t, servedparity.MustScenario(servedparity.ScenarioPublicMockApprovalLifecycle), runServedPublicMockApprovalBackendProof)
}

func TestRootConnectedTemplatePublicationRollbackIsAtomicAcrossSelectedStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		backend := backend
		t.Run(string(backend), func(t *testing.T) {
			endpoint, db, bundleHash, rt := startPublicInputRollbackRuntime(t, backend)
			landing := requireServedLiveLandingRunID(t, endpoint, bundleHash, ".")
			before, err := storetest.ReadSelectedForkSourceDomain(t.Context(), rt.Bus.Store(), landing)
			if err != nil {
				t.Fatal(err)
			}
			construction, err := storetest.ReadReceiverConstructionStorage(t.Context(), rt.Bus.Store(), landing, landing, landing, "")
			if err != nil {
				t.Fatal(err)
			}
			claim := testsql.EventCorruptionClaim{
				Invariant: "public_input.selected_store_atomicity",
				Reason:    "prove root-connected private template lifecycle and publication facts roll back on late delivery failure",
			}
			storetest.InstallEventDeliveryFailureAfterFlowMaterialization(t, context.Background(), rt.Bus.Store(), claim, "telegram-chat")

			idempotencyKey := "public-input-rollback-" + string(backend)
			response := requestServedJSONRPC(t, endpoint, "event.publish", map[string]any{
				"bundle_hash": bundleHash,
				"event_name":  publicTelegramMockApprovalInput,
				"payload": map[string]any{
					"conversation_reference": "42", "conversation_scope": "direct", "external_account": "42",
					"provider_message_reference": 1, "text": "rollback proof",
				},
				"idempotency_key": idempotencyKey,
			})
			if response.Error == nil {
				var result struct {
					EventID string `json:"event_id"`
				}
				if err := json.Unmarshal(response.Result, &result); err != nil {
					t.Fatal(err)
				}
				readback := requestServedJSONRPC(t, endpoint, "event.get", map[string]any{"event_id": result.EventID})
				t.Fatalf("expected rollback, publication=%s readback=%s error=%#v", response.Result, readback.Result, readback.Error)
			}
			rpcErr := response.Error
			if code, _ := rpcErr.Data["code"].(string); code != apiv1.EventPublishFailedCode {
				t.Fatalf("%s event.publish error = %#v, want %s", backend, rpcErr, apiv1.EventPublishFailedCode)
			}
			requirePublicInputFailureCause(t, rpcErr, "injected delivery route persistence failure")
			eventID, runID := publicInputFailureIdentity(t, rpcErr)
			if runID != landing {
				t.Fatalf("refusal selected another run: got=%s want=%s", runID, landing)
			}
			requirePublicInputRollbackNoResidue(t, db, backend, idempotencyKey, eventID, runID, rt, before, construction)
		})
	}
}

func TestRootConnectedTemplatePublicationRollsBackAfterDeliveryAndCompletionAcrossSelectedStores(t *testing.T) {
	stages := []struct {
		name    string
		install func(testing.TB, context.Context, any, testsql.EventCorruptionClaim, string)
	}{
		{name: "replay_scope", install: func(t testing.TB, ctx context.Context, selected any, claim testsql.EventCorruptionClaim, flow string) {
			storetest.InstallReplayScopeFailureAfterDelivery(t, ctx, selected, claim, flow)
		}},
		{name: "api_completion", install: func(t testing.TB, ctx context.Context, selected any, claim testsql.EventCorruptionClaim, flow string) {
			storetest.InstallAPICompletionFailureAfterPublication(t, ctx, selected, claim, flow)
		}},
	}
	for _, backend := range servedparity.RequiredBackends {
		for _, stage := range stages {
			backend, stage := backend, stage
			t.Run(string(backend)+"/"+stage.name, func(t *testing.T) {
				endpoint, db, bundleHash, rt := startPublicInputRollbackRuntime(t, backend)
				landing := requireServedLiveLandingRunID(t, endpoint, bundleHash, ".")
				before, err := storetest.ReadSelectedForkSourceDomain(t.Context(), rt.Bus.Store(), landing)
				if err != nil {
					t.Fatal(err)
				}
				construction, err := storetest.ReadReceiverConstructionStorage(t.Context(), rt.Bus.Store(), landing, landing, landing, "")
				if err != nil {
					t.Fatal(err)
				}
				claim := testsql.EventCorruptionClaim{Invariant: "public_input.selected_store_atomicity", Reason: "prove rollback at " + stage.name + " after prior publication facts exist"}
				stage.install(t, context.Background(), rt.Bus.Store(), claim, "telegram-chat")
				idempotencyKey := "public-input-" + stage.name + "-" + string(backend)
				rpcErr := requireServedJSONRPCError(t, endpoint, "event.publish", map[string]any{
					"bundle_hash": bundleHash, "event_name": publicTelegramMockApprovalInput,
					"payload":         map[string]any{"conversation_reference": "42", "conversation_scope": "direct", "external_account": "42", "provider_message_reference": 1, "text": "late rollback proof"},
					"idempotency_key": idempotencyKey,
				})
				if code, _ := rpcErr.Data["code"].(string); code != apiv1.EventPublishFailedCode {
					t.Fatalf("%s/%s event.publish error = %#v, want %s", backend, stage.name, rpcErr, apiv1.EventPublishFailedCode)
				}
				cause := "injected committed replay-scope persistence failure"
				if stage.name == "api_completion" {
					cause = "injected API idempotency completion persistence failure"
				}
				requirePublicInputFailureCause(t, rpcErr, cause)
				eventID, runID := publicInputFailureIdentity(t, rpcErr)
				if runID != landing {
					t.Fatalf("refusal selected another run: got=%s want=%s", runID, landing)
				}
				requirePublicInputRollbackNoResidue(t, db, backend, idempotencyKey, eventID, runID, rt, before, construction)
			})
		}
	}
}

func startPublicInputRollbackRuntime(t *testing.T, backend servedparity.Backend) (string, *sql.DB, string, *runtimepkg.Runtime) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	sourceRoot := writePublicTelegramMockApprovalScenarioFixture(t)
	bundleHash := servedEventPublishFixtureBundleHash(t, sourceRoot)
	var db *sql.DB
	opts := cliapp.ServeOptions{
		SourceRoot: sourceRoot, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		SelfCheck: true, Verbose: true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
	}
	switch backend {
	case servedparity.BackendDefaultSQLite:
		stubServeRuntimeWorkspaceLifecycle(t)
		oldBuildStores := buildStoresForServe
		buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
			stores, err := oldBuildStores(ctx, selection, cfg)
			if err == nil {
				db = selectedStoreDatabaseForTest(t, stores)
			}
			return stores, err
		}
		t.Cleanup(func() { buildStoresForServe = oldBuildStores })
		opts.ConfigPath = writeMockAgentRuntimeConfig(t, storebackend.BackendSQLite.String(), filepath.Join(t.TempDir(), "public-input-rollback.sqlite"))
	case servedparity.BackendExplicitPostgres:
		_, db, _ = installServeRuntimeEmptyPostgresTestStores(t, func() cliapp.ServeWorkspaceLifecycle { return serveRuntimeWorkspaceStub{} })
		opts.ConfigPath = writeMockAgentRuntimeConfig(t, storebackend.BackendPostgres.String(), "")
		opts.StoreMode = storebackend.BackendPostgres.String()
		opts.StoreModeSet = true
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	endpoint, rt := startOwnedMockLifecycleFollowUpRuntime(t, opts)
	if db == nil {
		t.Fatalf("%s selected database is required", backend)
	}
	return endpoint, db, bundleHash, rt
}

func publicInputFailureIdentity(t *testing.T, rpcErr *servedJSONRPCError) (string, string) {
	t.Helper()
	details, ok := rpcErr.Data["details"].(map[string]any)
	if !ok {
		t.Fatalf("event.publish failure has no details: %#v", rpcErr)
	}
	eventID, _ := details["event_id"].(string)
	runID, _ := details["run_id"].(string)
	if strings.TrimSpace(eventID) == "" || strings.TrimSpace(runID) == "" {
		t.Fatalf("event.publish failure identity = event:%q run:%q", eventID, runID)
	}
	return eventID, runID
}

func requirePublicInputFailureCause(t *testing.T, rpcErr *servedJSONRPCError, expected string) {
	t.Helper()
	details, ok := rpcErr.Data["details"].(map[string]any)
	if !ok {
		t.Fatalf("event.publish failure has no details: %#v", rpcErr)
	}
	reason, _ := details["reason"].(string)
	if !strings.Contains(reason, expected) {
		t.Fatalf("event.publish failed before the intended atomicity boundary: got %q, want %q", reason, expected)
	}
}

func requirePublicInputRollbackNoResidue(t *testing.T, db *sql.DB, backend servedparity.Backend, idempotencyKey, eventID, runID string, rt *runtimepkg.Runtime, before map[string]storetest.SelectedForkStorageTableSnapshot, construction storetest.ReceiverConstructionStorage) {
	t.Helper()
	afterDomain, err := storetest.ReadSelectedForkSourceDomain(t.Context(), rt.Bus.Store(), runID)
	if err != nil || !reflect.DeepEqual(before, afterDomain) {
		t.Fatalf("refused publication changed the exact pre-existing run domain: before=%v after=%v err=%v", before, afterDomain, err)
	}
	after, err := storetest.ReadReceiverConstructionStorage(t.Context(), rt.Bus.Store(), runID, runID, runID, "")
	if err != nil || !reflect.DeepEqual(construction, after) {
		t.Fatalf("refused publication changed the exact boot construction: before=%+v after=%+v err=%v", construction, after, err)
	}
	queries := []struct {
		label string
		sql   string
		args  []any
		want  int
	}{
		{label: "pre-existing live run", sql: `SELECT COUNT(*) FROM runs WHERE run_id = ?`, args: []any{runID}, want: 1},
		{label: "flow instance", sql: `SELECT COUNT(*) FROM flow_instances WHERE flow_template = 'telegram-chat'`},
		{label: "new entity", sql: `SELECT COUNT(*) FROM entity_state WHERE run_id = ? AND flow_instance <> CAST(run_id AS TEXT)`, args: []any{runID}},
		{label: "new construction receipt", sql: `SELECT COUNT(*) FROM workflow_instance_initial_materializations WHERE run_id = ? AND instance_path <> CAST(run_id AS TEXT)`, args: []any{runID}},
		{label: "new desired attachment", sql: `SELECT COUNT(*) FROM flow_instance_runtime_readiness WHERE run_id = ? AND instance_path <> CAST(run_id AS TEXT)`, args: []any{runID}},
		{label: "event", sql: `SELECT COUNT(*) FROM events WHERE event_id = ?`, args: []any{eventID}},
		{label: "delivery", sql: `SELECT COUNT(*) FROM event_deliveries WHERE event_id = ?`, args: []any{eventID}},
		{label: "replay scope", sql: `SELECT COUNT(*) FROM committed_replay_scopes WHERE event_id = ?`, args: []any{eventID}},
	}
	for _, query := range queries {
		var count int
		statement := query.sql
		if backend == servedparity.BackendExplicitPostgres && len(query.args) > 0 {
			statement = strings.Replace(statement, "?", "$1::uuid", 1)
		}
		if err := db.QueryRowContext(context.Background(), statement, query.args...).Scan(&count); err != nil {
			t.Fatalf("%s count %s rollback rows: %v", backend, query.label, err)
		}
		if count != query.want {
			t.Fatalf("%s %s rows after public-input rollback = %d, want %d", backend, query.label, count, query.want)
		}
	}
	if got := servedEventPublishAPIIdempotencyCount(t, db, servedBackendLabel(backend), "event.publish", idempotencyKey); got != 0 {
		t.Fatalf("%s API idempotency completion rows after public-input rollback = %d, want 0", backend, got)
	}
}

func runServedPublicMockApprovalBackendProof(t *testing.T, backend servedparity.Backend) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	sourceRoot := writePublicTelegramMockApprovalScenarioFixture(t)
	// Rollback proofs use other keys; keep this generated routing witness local.
	typesPath := filepath.Join(sourceRoot, "types.yaml")
	typesBody, err := os.ReadFile(typesPath)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, typesPath, string(typesBody)+"PublicConversationReference: [\"0\"]\n")
	eventsPath := filepath.Join(sourceRoot, "events.yaml")
	eventsBody, err := os.ReadFile(eventsPath)
	if err != nil {
		t.Fatal(err)
	}
	const referenceField = "  conversation_reference: text\n"
	if strings.Count(string(eventsBody), referenceField) != 1 {
		t.Fatal("generated approval fixture lost its exact conversation-reference field")
	}
	writeWorkflowValidationFixtureFile(t, eventsPath, strings.Replace(string(eventsBody), referenceField, "  conversation_reference: PublicConversationReference\n", 1))
	bundleHash := servedEventPublishFixtureBundleHash(t, sourceRoot)

	var db *sql.DB
	var configPath string
	var postgresDSN string
	if backend == servedparity.BackendExplicitPostgres {
		postgresDSN = testutil.StartEmptyPostgresDSN(t)
	}
	oldBuildStores := buildStoresForServe
	buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
		var stores *storeselected.Owner
		var err error
		if backend == servedparity.BackendExplicitPostgres {
			if selection.Backend != storebackend.BackendPostgres {
				t.Fatal("public mock approval fixture selected another backend")
			}
			stores, err = storeselected.OpenRuntime(ctx, storeselected.RuntimeRequest{
				Selection: selection, PostgresDSN: postgresDSN, SessionLockTTL: runtimeSessionLockTTL(cfg),
			})
		} else {
			stores, err = oldBuildStores(ctx, selection, cfg)
		}
		if err == nil {
			db = selectedStoreDatabaseForTest(t, stores)
		}
		return stores, err
	}
	t.Cleanup(func() { buildStoresForServe = oldBuildStores })
	opts := cliapp.ServeOptions{
		SourceRoot:              sourceRoot,
		APIListenAddr:           "127.0.0.1:0",
		MCPListenAddr:           "127.0.0.1:0",
		SelfCheck:               true,
		Verbose:                 true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
	}
	switch backend {
	case servedparity.BackendDefaultSQLite:
		sqlitePath := filepath.Join(t.TempDir(), "public-mock-approval.sqlite")
		configPath = writeMockAgentRuntimeConfig(t, storebackend.BackendSQLite.String(), sqlitePath)
	case servedparity.BackendExplicitPostgres:
		configPath = writeMockAgentRuntimeConfig(t, storebackend.BackendPostgres.String(), "")
		opts.StoreMode = storebackend.BackendPostgres.String()
		opts.StoreModeSet = true
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	opts.ConfigPath = configPath
	var verifyOut, verifyErr bytes.Buffer
	if code := executeCLIFrom(context.Background(), repoRootForTest(), []string{
		"verify", sourceRoot, "--portable", "--config", configPath,
	}, &verifyOut, &verifyErr, nil); code != 0 {
		t.Fatalf("%s verify code = %d stderr=%s stdout=%s", backend, code, verifyErr.String(), verifyOut.String())
	}
	endpoint, scenarioRuntime := startOwnedMockLifecycleFollowUpRuntime(t, opts)
	requireSchemaOnlyProviderTriggerHasNoWebhookRoute(t, strings.TrimSuffix(endpoint, "/v1/rpc"))

	var stdout, stderr bytes.Buffer
	started := time.Now()
	scenario := filepath.ToSlash(filepath.Join("tests", "public-mock-approval.yaml"))
	code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), []string{
		"test", sourceRoot,
		"--config", configPath,
		"--timeout", "45s",
		"--poll-interval", "25ms",
		scenario,
	}, endpoint, &stdout, &stderr, scenarioRuntime)
	if code != 0 {
		t.Fatalf("%s code = %d stderr=%s stdout=%s", backend, code, stderr.String(), stdout.String())
	}
	if elapsed := time.Since(started); elapsed >= 60*time.Second {
		t.Fatalf("%s public mock approval journey took %s, want under 60s", backend, elapsed)
	}
	if !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") || strings.TrimSpace(stderr.String()) != "" {
		t.Fatalf("%s stdout=%q stderr=%q", backend, stdout.String(), stderr.String())
	}
	if _, err := os.Stat(credentialPath); !os.IsNotExist(err) {
		t.Fatalf("%s zero-credential journey created credential store %s: %v", backend, credentialPath, err)
	}

	runID := requireSingleServedBundleRun(t, endpoint, bundleHash)
	requirePublicMockApprovalEvents(t, endpoint, runID)
	requireServedParitySettlementPostconditions(t, endpoint, db, servedBackendLabel(backend), runID, servedparity.MustScenario(servedparity.ScenarioPublicMockApprovalLifecycle))
}

func requireSchemaOnlyProviderTriggerHasNoWebhookRoute(t *testing.T, serverURL string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(serverURL, "/")+"/webhooks/chat/telegram", strings.NewReader(`{"update_id":1}`))
	if err != nil {
		t.Fatalf("build schema-only webhook probe: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("schema-only webhook probe: %v", err)
	}
	defer resp.Body.Close()
	var body bytes.Buffer
	if _, err := body.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read schema-only webhook response: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(body.String(), "no ingress target") || !strings.Contains(body.String(), "add ingress") {
		t.Fatalf("schema-only webhook response = %d %q, want teaching 404 with no route activation", resp.StatusCode, body.String())
	}
}

func runServedDerivedScenarioBackendProof(t *testing.T, backend servedparity.Backend) {
	runServedDerivedScenarioProof(t, backend, false)
}

func admitNovelDerivedExistingRunRoot(t *testing.T, root string) {
	t.Helper()
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), `stages: {waiting: {}, done: {final: true}}
inputs: [fulfillment.requested]
outputs: [fulfillment.requested]
connect:
  - {event: fulfillment.requested, from: ., to: fulfillment}
`)
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), "request:\n  fulfillment.requested: {advances_to: done}\n")
}

func runServedDerivedScenarioProof(t *testing.T, backend servedparity.Backend, authored bool) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	sourceRoot := canonicalrouting.WriteNovelDerivedScenarioBundleWithRootInput(t)
	if authored {
		canonicalrouting.InstallNovelAuthoredScenarioLifecycle(t, sourceRoot)
	} else {
		admitNovelDerivedExistingRunRoot(t, sourceRoot)
	}
	if authored {
		writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "authored.yaml"), `
name: authored-stage-profile
seed: recorded
vars: {marker: "${'${1 + 1}'}"}
derive:
  flow: .
  input: fulfillment.requested
  payload:
    generate: true
    set: {order_id: "${vars.marker}"}
connector_responses: {scenario.send: "${{'marker': vars.marker}}"}
expect: {events: [fulfillment.requested], no_dead_letters: true}
`)
		writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "fixture.yaml"), "order_id: &marker \"${vars.marker}\"\n")
		writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "fixture.json"), `{"order_id":"${vars.marker}"}`)
		writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "fixtures-scenario.yaml"), `
name: fixture materialization
seed: recorded
vars: {marker: "${'${1 + 1}'}"}
steps:
  - publish: fulfillment.requested
    payload: {from: fixture.yaml}
  - publish: fulfillment.requested
    payload: {from: fixture.json}
  - publish: fulfillment.requested
    payload: "${{'order_id': vars.marker}}"
expect: {events: [fulfillment.requested], no_dead_letters: true}
`)
	}

	var db *sql.DB
	var configPath string
	var postgresDSN string
	opts := cliapp.ServeOptions{
		SourceRoot: sourceRoot, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		SelfCheck: true, Verbose: true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
	}
	switch backend {
	case servedparity.BackendDefaultSQLite:
		stubServeRuntimeWorkspaceLifecycle(t)
		oldBuildStores := buildStoresForServe
		buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
			stores, err := oldBuildStores(ctx, selection, cfg)
			if err == nil {
				db = selectedStoreDatabaseForTest(t, stores)
			}
			return stores, err
		}
		t.Cleanup(func() { buildStoresForServe = oldBuildStores })
		configPath = writeMockAgentRuntimeConfig(t, storebackend.BackendSQLite.String(), filepath.Join(t.TempDir(), "derived-scenario.sqlite"))
	case servedparity.BackendExplicitPostgres:
		postgresDSN, db, _ = installServeRuntimeEmptyPostgresTestStores(t, func() cliapp.ServeWorkspaceLifecycle { return serveRuntimeWorkspaceStub{} })
		configPath = writeMockAgentRuntimeConfig(t, storebackend.BackendPostgres.String(), "")
		opts.StoreMode = storebackend.BackendPostgres.String()
		opts.StoreModeSet = true
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	opts.ConfigPath = configPath
	retainedRoot := t.TempDir()
	process := startOwnedMockLifecycleTestProcess(t, repoRootForTest(), retainedRoot, opts)
	process.waitForReadyLine()
	endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
	rt := servedTestProcessRuntime(t, process)
	if db == nil || rt == nil || rt.Options.WorkflowModule == nil {
		t.Fatalf("%s derived scenario runtime is incomplete", backend)
	}

	plans, err := scenarioderivation.Compile(rt.Options.WorkflowModule.SemanticSource(), rt.EffectiveSourceIdentity, scenarioderivation.Request{FlowID: ".", Input: "fulfillment.requested"})
	if err != nil || len(plans) != 1 {
		t.Fatalf("%s compile negative selector plan: plans=%d err=%v", backend, len(plans), err)
	}
	selector, err := scenarioexecution.NewSelector(plans[0].Profile)
	if err != nil {
		t.Fatal(err)
	}
	selector.EffectiveSourceDigest = "sha256:" + strings.Repeat("0", 64)
	bundleHash, err := runtimecontracts.BundleHash(mustBundleFromSource(t, rt.Options.WorkflowModule.SemanticSource()))
	if err != nil {
		t.Fatal(err)
	}
	beforeMismatch := loadScenarioMutationCounts(t, db, backend)
	rpcErr := requireServedJSONRPCError(t, endpoint, "event.publish", map[string]any{
		"bundle_hash": bundleHash, "event_name": "fulfillment.requested",
		"payload":         map[string]any{"order_id": "must-not-publish"},
		"idempotency_key": "derived-effective-source-mismatch-" + string(backend),
		"scenario_execution": map[string]any{
			"profile_id": selector.ProfileID, "profile_digest": selector.ProfileDigest,
			"effective_source_digest": selector.EffectiveSourceDigest,
		},
	})
	if code, _ := rpcErr.Data["code"].(string); code != apiv1.BundleMismatchCode {
		t.Fatalf("%s mismatched effective source error = %#v", backend, rpcErr)
	}
	if afterPublish := loadScenarioMutationCounts(t, db, backend); afterPublish != beforeMismatch {
		t.Fatalf("%s mismatched event.publish mutated state: before=%+v after=%+v", backend, beforeMismatch, afterPublish)
	}
	setupRunID := "00000000-0000-4000-8000-000000000201"
	setupEntityID := "00000000-0000-4000-8000-000000000202"
	rpcErr = requireServedJSONRPCError(t, endpoint, "test.setup_entities", map[string]any{
		"bundle_hash": bundleHash, "run_id": setupRunID,
		"idempotency_key": "derived-setup-effective-source-mismatch-" + string(backend),
		"entities": []any{map[string]any{
			"alias": "subject", "entity_id": setupEntityID, "flow_instance": "fulfillment",
			"entity_type": "subject", "fields": map[string]any{},
		}},
		"scenario_execution": map[string]any{
			"profile_id": selector.ProfileID, "profile_digest": selector.ProfileDigest,
			"effective_source_digest": selector.EffectiveSourceDigest,
		},
	})
	if code, _ := rpcErr.Data["code"].(string); code != apiv1.BundleMismatchCode {
		t.Fatalf("%s mismatched setup effective source error = %#v", backend, rpcErr)
	}
	if afterSetup := loadScenarioMutationCounts(t, db, backend); afterSetup != beforeMismatch {
		t.Fatalf("%s mismatched test.setup_entities mutated state: before=%+v after=%+v", backend, beforeMismatch, afterSetup)
	}

	var stdout, stderr bytes.Buffer
	started := time.Now()
	args := []string{
		"test", sourceRoot, "--derive", ".", "--input", "fulfillment.requested",
		"--config", configPath,
		"--timeout", "20s", "--poll-interval", "25ms",
	}
	if authored {
		args = []string{"test", sourceRoot, "tests/authored.yaml", "--config", configPath, "--timeout", "20s", "--poll-interval", "25ms"}
	}
	code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), args, endpoint, &stdout, &stderr, rt)
	if code != 0 {
		t.Fatalf("%s derived scenario code=%d stdout=%s stderr=%s", backend, code, stdout.String(), stderr.String())
	}
	if elapsed := time.Since(started); elapsed >= 60*time.Second {
		t.Fatalf("%s derived scenario took %s, want under 60s", backend, elapsed)
	}
	wantOutput := "scenario ok: derived:./fulfillment.requested"
	if authored {
		wantOutput = "scenario ok: tests/authored.yaml"
	}
	if !strings.Contains(stdout.String(), wantOutput) || strings.TrimSpace(stderr.String()) != "" {
		t.Fatalf("%s derived output stdout=%q stderr=%q", backend, stdout.String(), stderr.String())
	}
	requireExactScenarioExecutionProfile(t, db, backend, rt.EffectiveSourceIdentity)
	beforeRestart := loadExactScenarioExecutionProfileRecord(t, db, backend)
	if authored {
		if beforeRestart.profileID != "authored-stage-profile" {
			t.Fatalf("%s lost authored identity: %s", backend, beforeRestart.profileID)
		}
		profile, err := scenarioexecution.DecodeProfile(beforeRestart.raw, beforeRestart.profileDigest)
		if err != nil {
			t.Fatal(err)
		}
		responses := profile.ConnectorResponses()
		if len(responses) != 1 || responses[0].ToolID != "scenario.send" || string(responses[0].Response) != `{"marker":"${1 + 1}"}` {
			t.Fatalf("%s persisted witness=%#v, want exact materialized response", backend, responses)
		}
		var trace map[string]any
		requireServedJSONRPCResult(t, endpoint, "run.trace", map[string]any{"run_id": beforeRestart.runID}, &trace)
		rows, _ := trace["trace"].([]any)
		found := false
		responseFound := false
		for _, raw := range rows {
			row, _ := raw.(map[string]any)
			if row["event_name"] != "fulfillment.requested" && row["event_name"] != "fulfillment/send.succeeded" {
				continue
			}
			var public operatorread.OperatorEventFull
			requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": row["event_id"]}, &public)
			payload := public.Payload
			if row["event_name"] == "fulfillment.requested" {
				if payload["order_id"] != "${1 + 1}" {
					t.Fatalf("%s publication rescanned materialized data: %#v", backend, payload)
				}
				found = true
			} else {
				result, _ := payload["result"].(map[string]any)
				if result["marker"] != "${1 + 1}" {
					t.Fatalf("%s dispatch lost authored witness: %#v", backend, payload)
				}
				responseFound = true
			}
		}
		if !found || !responseFound {
			t.Fatalf("%s authored payload/response absent from public trace: %#v", backend, trace)
		}
		closeServedScenarioFixtureRun(t, endpoint, bundleHash, beforeRestart.runID)
		stdout.Reset()
		stderr.Reset()
		if code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), []string{
			"test", sourceRoot, "tests/fixtures-scenario.yaml", "--config", configPath, "--timeout", "20s", "--poll-interval", "25ms",
		}, endpoint, &stdout, &stderr, rt); code != 0 {
			t.Fatalf("%s fixture command code=%d stdout=%s stderr=%s", backend, code, stdout.String(), stderr.String())
		}
		var listed struct {
			Runs []operatorread.RunHeader `json:"runs"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"bundle_hash": bundleHash}, &listed)
		fixtureRuns := 0
		for _, run := range listed.Runs {
			if run.RunID == beforeRestart.runID || run.Origin.EventType() != "fulfillment.requested" {
				continue
			}
			requireServedScenarioFixtureReadback(t, endpoint, run.RunID)
			closeServedScenarioFixtureRun(t, endpoint, bundleHash, run.RunID)
			fixtureRuns++
		}
		if fixtureRuns != 1 {
			t.Fatalf("%s fixture runs=%d, want one", backend, fixtureRuns)
		}
	}
	if _, err := os.Stat(credentialPath); !os.IsNotExist(err) {
		t.Fatalf("%s zero-credential journey created credential store %s: %v", backend, credentialPath, err)
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("%s first derived runtime stop code = %d\n%s", backend, code, process.outputString())
	}
	if backend == servedparity.BackendExplicitPostgres {
		reopened, err := store.NewPostgresStore(postgresDSN)
		if err != nil {
			t.Fatalf("reopen PostgreSQL derived runtime store: %v", err)
		}
		t.Cleanup(func() { _ = storetest.DatabaseForTest(reopened).Close() })
		priorBuildStores := buildStoresForServe
		buildStoresForServe = func(ctx context.Context, _ storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
			storetest.BootstrapPostgresRuntimeStore(t, reopened)
			return openSelectedPostgresOwner(t, postgresDSN, storetest.DatabaseForTest(reopened), cfg), nil
		}
		t.Cleanup(func() { buildStoresForServe = priorBuildStores })
		db = storetest.DatabaseForTest(reopened)
	}
	restarted := startOwnedMockLifecycleTestProcess(t, repoRootForTest(), retainedRoot, opts)
	restarted.waitForReadyLine()
	restartedEndpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, restarted.outputString()) + "/v1/rpc"
	restartedRuntime := servedTestProcessRuntime(t, restarted)
	if !restartedRuntime.EffectiveSourceIdentity.Equal(rt.EffectiveSourceIdentity) {
		t.Fatalf("%s restart effective identity changed: before=%s after=%s", backend, rt.EffectiveSourceIdentity.Digest(), restartedRuntime.EffectiveSourceIdentity.Digest())
	}
	afterRestart := loadExactScenarioExecutionProfileRecord(t, db, backend)
	if beforeRestart.runID != afterRestart.runID || beforeRestart.profileID != afterRestart.profileID || beforeRestart.profileDigest != afterRestart.profileDigest || beforeRestart.effectiveDigest != afterRestart.effectiveDigest || !bytes.Equal(beforeRestart.raw, afterRestart.raw) {
		t.Fatalf("%s restart changed exact scenario execution profile", backend)
	}
	var resumed map[string]any
	requireServedJSONRPCResult(t, restartedEndpoint, "run.get", map[string]any{"run_id": beforeRestart.runID}, &resumed)
	run, _ := resumed["run"].(map[string]any)
	if run["run_id"] != beforeRestart.runID {
		t.Fatalf("%s restarted run readback = %#v, want original run", backend, resumed)
	}
	finalRecord := loadExactScenarioExecutionProfileRecord(t, db, backend)
	if !bytes.Equal(beforeRestart.raw, finalRecord.raw) || beforeRestart.profileDigest != finalRecord.profileDigest || scenarioExecutionProfileCount(t, db, backend) != 1 {
		t.Fatalf("%s restarted execution changed or duplicated durable scenario profile", backend)
	}
}

func requireServedScenarioFixtureReadback(t *testing.T, endpoint, runID string) {
	t.Helper()
	var trace map[string]any
	requireServedJSONRPCResult(t, endpoint, "run.trace", map[string]any{"run_id": runID}, &trace)
	rows, _ := trace["trace"].([]any)
	seen := map[string]bool{}
	for _, raw := range rows {
		row, _ := raw.(map[string]any)
		if row["event_name"] != "fulfillment.requested" {
			continue
		}
		eventID, _ := row["event_id"].(string)
		if seen[eventID] {
			continue
		}
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
		if event.Payload["order_id"] != "${1 + 1}" {
			t.Fatalf("fixture/compound payload rescanned or not evaluated: %#v", event.Payload)
		}
		seen[eventID] = true
	}
	if len(seen) != 3 {
		t.Fatalf("public readback has %d unique fixture/compound publications, want three: %#v", len(seen), trace)
	}
}

func runScaffoldArchetypeSQLiteProof(t *testing.T, archetype string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("PATH", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("TELEGRAM_BOT_TOKEN", "")
	credentialPath := t.TempDir()
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	t.Setenv("SWARM_MANAGED_CREDENTIALS_FILE", credentialPath)
	sourceRoot := scaffoldConformanceArchetype(t, archetype)
	defer unchangedPrivateTestDeployment(t, sourceRoot)()
	var verifyOut, verifyErr bytes.Buffer
	if code := executeCLIFrom(context.Background(), sourceRoot, []string{"verify", sourceRoot, "--portable"}, &verifyOut, &verifyErr, nil); code != 0 {
		t.Fatalf("%s verify code=%d stdout=%s stderr=%s", archetype, code, verifyOut.String(), verifyErr.String())
	}
	oldBuildStores := buildStoresForServe
	var db *sql.DB
	var privateStorePath string
	buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
		stores, err := oldBuildStores(ctx, selection, cfg)
		if err == nil {
			db = selectedStoreDatabaseForTest(t, stores)
			privateStorePath = selection.SQLitePath
		}
		return stores, err
	}
	t.Cleanup(func() { buildStoresForServe = oldBuildStores })
	runner := func(ctx context.Context, req cliapp.TestSessionRequest, execute func(context.Context, cliapp.TestSessionEndpoint) error) error {
		return RunTestSession(ctx, req, func(ctx context.Context, endpoint cliapp.TestSessionEndpoint) error {
			if err := execute(ctx, endpoint); err != nil {
				return err
			}
			metadata, err := cliapp.LoadBundlePackRuntime(ctx, cliapp.RuntimeConfigLoadResult{Config: &config.Config{}}, req.Bundle, nil, nil)
			if err != nil {
				return err
			}
			hash, err := runtimecontracts.BundleHash(req.Bundle)
			if err != nil {
				return err
			}
			fact, err := runtimecorrelation.NewSourceArtifactFact(hash)
			if err != nil {
				return err
			}
			projection, err := runtimepkg.AdmitEffectiveSourceProjection(runtimepkg.EffectiveSourceProjectionRequest{
				Source: semanticview.Wrap(req.Bundle), SourceArtifactFact: fact,
				ChannelPlans: metadata.Channels.Plans,
			})
			if err != nil {
				return err
			}
			requireExactScenarioExecutionProfile(t, db, servedparity.BackendDefaultSQLite, projection.Identity())
			return nil
		})
	}
	var stdout, stderr bytes.Buffer
	started := time.Now()
	code := executeCLIFromWithRunners(context.Background(), sourceRoot, []string{
		"test", sourceRoot, "tests/smoke.yaml", "--timeout", "30s", "--poll-interval", "25ms",
	}, &stdout, &stderr, nil, runner)
	if code != 0 {
		t.Fatalf("%s scenario code=%d stdout=%s stderr=%s", archetype, code, stdout.String(), stderr.String())
	}
	if elapsed := time.Since(started); elapsed >= 60*time.Second {
		t.Fatalf("journey took %s", elapsed)
	}
	if privateStorePath == "" || db == nil {
		t.Fatal("private store was not exercised")
	}
	if err := db.Ping(); err == nil {
		t.Fatal("test returned before store close")
	}
	for _, path := range []string{filepath.Dir(privateStorePath), filepath.Join(sourceRoot, "swarm.yaml"), filepath.Join(sourceRoot, "swarm.live.yaml")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("unexpected retained resource %s: %v", path, err)
		}
	}
}

func scaffoldConformanceArchetype(t *testing.T, archetype string) string {
	t.Helper()
	destination := filepath.Join(t.TempDir(), archetype)
	var stdout, stderr bytes.Buffer
	if code := executeCLIFrom(context.Background(), repoRootForTest(), []string{"new", archetype, "--output", destination}, &stdout, &stderr, nil); code != 0 {
		t.Fatalf("scaffold %s code=%d stdout=%s stderr=%s", archetype, code, stdout.String(), stderr.String())
	}
	return destination
}

func scenarioExecutionProfileCount(t *testing.T, db *sql.DB, backend servedparity.Backend) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM run_scenario_execution_profiles`).Scan(&count); err != nil {
		t.Fatalf("%s count scenario execution profiles: %v", backend, err)
	}
	return count
}

type scenarioMutationCounts struct {
	Runs, Events, EntityState, Profiles int
}

func loadScenarioMutationCounts(t *testing.T, db *sql.DB, backend servedparity.Backend) scenarioMutationCounts {
	t.Helper()
	var counts scenarioMutationCounts
	queries := []struct {
		name string
		out  *int
	}{
		{name: "runs", out: &counts.Runs},
		{name: "events", out: &counts.Events},
		{name: "entity_state", out: &counts.EntityState},
		{name: "run_scenario_execution_profiles", out: &counts.Profiles},
	}
	for _, query := range queries {
		if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM "+query.name).Scan(query.out); err != nil {
			t.Fatalf("%s count %s: %v", backend, query.name, err)
		}
	}
	return counts
}

func requireExactScenarioExecutionProfile(t *testing.T, db *sql.DB, backend servedparity.Backend, identity scenarioexecution.EffectiveSourceIdentity) {
	t.Helper()
	record := loadExactScenarioExecutionProfileRecord(t, db, backend)
	profile, err := scenarioexecution.DecodeProfile(record.raw, record.profileDigest)
	if err != nil {
		t.Fatalf("%s decode exact scenario profile: %v", backend, err)
	}
	if profile.ID() != record.profileID || record.effectiveDigest != identity.Digest() || !profile.EffectiveSourceIdentity().Equal(identity) {
		t.Fatalf("%s persisted profile identity mismatch: id=%s digest=%s effective=%s", backend, record.profileID, record.profileDigest, record.effectiveDigest)
	}
}

type scenarioExecutionProfileRecord struct {
	runID, profileID, profileDigest, effectiveDigest string
	raw                                              []byte
}

func loadExactScenarioExecutionProfileRecord(t *testing.T, db *sql.DB, backend servedparity.Backend) scenarioExecutionProfileRecord {
	t.Helper()
	var record scenarioExecutionProfileRecord
	if err := db.QueryRowContext(context.Background(), `SELECT run_id, profile_id, profile_digest, effective_source_digest, profile_bytes FROM run_scenario_execution_profiles`).Scan(&record.runID, &record.profileID, &record.profileDigest, &record.effectiveDigest, &record.raw); err != nil {
		t.Fatalf("%s load scenario execution profile: %v", backend, err)
	}
	return record
}

func servedTestProcessRuntime(t *testing.T, process *serveRuntimeTestProcess) *runtimepkg.Runtime {
	t.Helper()
	process.mu.Lock()
	defer process.mu.Unlock()
	if process.runtime == nil {
		t.Fatal("served test process runtime is not ready")
	}
	return process.runtime
}

func mustBundleFromSource(t *testing.T, source semanticview.Source) *runtimecontracts.WorkflowContractBundle {
	t.Helper()
	bundle, ok := semanticview.Bundle(source)
	if !ok || bundle == nil {
		t.Fatal("effective source is not bundle-backed")
	}
	return bundle
}

func runServedGeneratedInputFixtureBackendProof(t *testing.T, backend servedparity.Backend) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	configureStandingLifecycleCredentials(t)
	var providerCalls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		providerCalls.Add(1)
		http.Error(w, "generated input proof must not call provider transport", http.StatusInternalServerError)
	}))
	t.Cleanup(provider.Close)
	sourceRoot := writeGeneratedTelegramScenarioFixture(t, provider.URL)

	var db *sql.DB
	var configPath string
	var runtimeContexts *runtimepkg.RuntimeContextManager
	opts := cliapp.ServeOptions{
		SourceRoot:              sourceRoot,
		APIListenAddr:           "127.0.0.1:0",
		MCPListenAddr:           "127.0.0.1:0",
		SelfCheck:               true,
		Verbose:                 true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
		TestRuntimeContextsReadyHook: func(manager *runtimepkg.RuntimeContextManager) {
			runtimeContexts = manager
		},
	}
	switch backend {
	case servedparity.BackendDefaultSQLite:
		stubServeRuntimeWorkspaceLifecycle(t)
		sqlitePath := filepath.Join(t.TempDir(), "generated-input.sqlite")
		oldBuildStores := buildStoresForServe
		buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
			stores, err := oldBuildStores(ctx, selection, cfg)
			if err == nil {
				db = selectedStoreDatabaseForTest(t, stores)
			}
			return stores, err
		}
		t.Cleanup(func() { buildStoresForServe = oldBuildStores })
		configPath = writeStoreBackendRuntimeConfig(t, storebackend.BackendSQLite.String(), sqlitePath)
	case servedparity.BackendExplicitPostgres:
		_, db, _ = installServeRuntimeEmptyPostgresTestStores(t, func() cliapp.ServeWorkspaceLifecycle {
			return serveRuntimeWorkspaceStub{}
		})
		configPath = writeServeRuntimeTestConfig(t)
		opts.StoreMode = storebackend.BackendPostgres.String()
		opts.StoreModeSet = true
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	opts.ConfigPath = configPath
	endpoint, rt := startOwnedMockLifecycleFollowUpRuntime(t, opts)
	if db == nil {
		t.Fatalf("%s served database is required", backend)
	}
	if rt == nil || rt.Options.WorkflowModule == nil {
		t.Fatalf("%s admitted runtime workflow module is required", backend)
	}
	runtimeSource := rt.Options.WorkflowModule.SemanticSource()
	runtimeGeneration := requireProviderTriggerEventSource(t, runtimeSource, "inbound.telegram.text_message")
	authoredBundle, ok := semanticview.Bundle(runtimeSource)
	if !ok || authoredBundle == nil {
		t.Fatalf("%s effective runtime source is not bundle-backed", backend)
	}
	if _, declared := authoredBundle.EventEntry("inbound.telegram.text_message"); declared {
		t.Fatalf("%s authored bundle unexpectedly owns imported Telegram event", backend)
	}
	if runtimeContexts == nil {
		t.Fatalf("%s runtime context manager was not published", backend)
	}
	loadedContexts := runtimeContexts.LoadedContexts()
	if len(loadedContexts) != 1 {
		t.Fatalf("%s loaded runtime contexts = %d, want 1", backend, len(loadedContexts))
	}
	contextGeneration := requireProviderTriggerEventSource(t, loadedContexts[0].Source, "inbound.telegram.text_message")
	if !contextGeneration.Equal(runtimeGeneration) {
		t.Fatalf("%s runtime/context provider-trigger generations differ: runtime=%s context=%s", backend, runtimeGeneration.Diagnostic(), contextGeneration.Diagnostic())
	}

	var stdout, stderr bytes.Buffer
	scenario := filepath.ToSlash(filepath.Join("tests", "generated-input.yaml"))
	code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), []string{
		"test", sourceRoot,
		"--config", configPath,
		"--timeout", "20s",
		"--poll-interval", "25ms",
		scenario,
	}, endpoint, &stdout, &stderr, rt)
	if code != 0 {
		t.Fatalf("%s code = %d stderr=%s stdout=%s", backend, code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") || strings.TrimSpace(stderr.String()) != "" {
		t.Fatalf("%s stdout=%q stderr=%q", backend, stdout.String(), stderr.String())
	}
	if got := providerCalls.Load(); got != 0 {
		t.Fatalf("%s provider transport calls = %d, want zero", backend, got)
	}

	eventID, runID, payload := loadGeneratedTelegramEvent(t, db, backend)
	wantPayload := map[string]any{
		"conversation_reference":     "0",
		"conversation_scope":         "direct",
		"external_account":           "0",
		"provider_message_reference": float64(1),
		"text":                       "0",
	}
	if !reflect.DeepEqual(payload, wantPayload) {
		t.Fatalf("%s persisted event %s payload = %#v, want %#v", backend, eventID, payload, wantPayload)
	}
	requireServedParitySettlementPostconditions(t, endpoint, db, servedBackendLabel(backend), runID, servedparity.MustScenario(servedparity.ScenarioGeneratedInputFixtureLifecycle))
}

func writeGeneratedTelegramScenarioFixture(t *testing.T, providerURL string) string {
	t.Helper()
	_ = providerURL
	root := canonicalrouting.CopyTelegramChatWithoutIngress(t)
	for _, name := range []string{
		"telegram-chat/agents.yaml",
		"telegram-chat/events.yaml",
		"telegram-chat/tools.yaml",
	} {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			t.Fatalf("omit generated Telegram declaration file %s: %v", path, err)
		}
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "telegram-chat", "nodes.yaml"), `
telegram-input-observer:
  inbound.telegram.text_message: {}
`)
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "tests", "generated-input.yaml"), `
name: generated Telegram normalized input
steps:
  - publish: inbound.telegram.text_message
    payload: generate
`)
	return root
}

// The generated fixture uses conversation_reference="0". Keep its independent
// concrete-instance vector in the ordered scenario and public target oracle.
const publicTelegramMockApprovalInstance = "telegram-chat/ti-62b4c69a288fa3253aa5a034"
const publicTelegramMockApprovalInput = "message.received"

func writePublicTelegramMockApprovalScenarioFixture(t *testing.T) string {
	t.Helper()
	root := canonicalrouting.CopyTelegramChatWithoutIngress(t)
	for _, label := range []string{"schema.yaml", "telegram-chat/schema.yaml", "telegram-chat/agents.yaml"} {
		path := filepath.Join(root, filepath.FromSlash(label))
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		updated := strings.ReplaceAll(string(body), "inbound.telegram.text_message", publicTelegramMockApprovalInput)
		if updated == string(body) {
			t.Fatalf("public mock approval fixture lost its input declaration at %s", label)
		}
		writeWorkflowValidationFixtureFile(t, path, updated)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "types.yaml"), "PublicConversationScope: [\"direct\", \"shared\"]\n")
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "events.yaml"), `message.received:
  _key: conversation_reference
  conversation_reference: text
  conversation_scope: PublicConversationScope
  external_account: text
  provider_message_reference: integer
  text: text
`)
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "telegram-chat", "nodes.yaml"), `
telegram-responder:
  telegram.reply_requested:
    activity:
      id: telegram_send_message
      tool: telegram.send_message
      approval: {decision: send_telegram_message}
      input:
        account: policy.operator_account
        chat_id: payload.chat_id
        text: payload.text
telegram-revision:
  telegram_send_message.revision_requested: {}
`)
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "tests", "public-mock-approval.yaml"), fmt.Sprintf(`
name: public generated Telegram mock approval
steps:
  - publish: %s
    payload: generate
  - mailbox.decide:
      match:
        anchor_kind: proposed_effect
        decision: send_telegram_message
        activity_id: telegram_send_message
      verdict: approve
      fields: {}
expect:
  events:
    ordered:
      - %s
      - platform.activity_requested
      - %s/telegram_send_message.succeeded
  no_dead_letters: true
`, publicTelegramMockApprovalInput, publicTelegramMockApprovalInput, publicTelegramMockApprovalInstance))
	return root
}

func requireSingleServedBundleRun(t *testing.T, endpoint, bundleHash string) string {
	t.Helper()
	var result struct {
		Runs []operatorread.RunHeader `json:"runs"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"bundle_hash": bundleHash, "limit": 500}, &result)
	var matches []operatorread.RunHeader
	for _, run := range result.Runs {
		if run.Origin.EventType() == publicTelegramMockApprovalInput {
			matches = append(matches, run)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("run.list for bundle %s returned %d normalized-input runs, want one: %#v", bundleHash, len(matches), result.Runs)
	}
	return matches[0].RunID
}

func requirePublicMockApprovalEvents(t *testing.T, endpoint, runID string) {
	t.Helper()
	var result operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{
		"filter": map[string]any{"run_id": runID},
		"limit":  500,
	}, &result)
	wantCounts := map[string]int{
		publicTelegramMockApprovalInput:                                         1,
		"platform.activity_requested":                                           1,
		publicTelegramMockApprovalInstance + "/telegram_send_message.succeeded": 1,
	}
	counts := make(map[string]int, len(wantCounts))
	replyRequested := 0
	for _, event := range result.Events {
		if strings.HasPrefix(event.EventName, "telegram-chat/") && strings.HasSuffix(event.EventName, "/telegram.reply_requested") {
			if event.EventName != publicTelegramMockApprovalInstance+"/telegram.reply_requested" {
				t.Fatalf("reply borrowed a different template instance: %s", event.EventName)
			}
			replyRequested++
			if event.ExecutionMode != executionmode.Mock {
				t.Fatalf("event %s execution mode = %q, want mock", event.EventName, event.ExecutionMode)
			}
			if len(event.DeadLetters) != 0 {
				t.Fatalf("event %s dead letters = %#v", event.EventName, event.DeadLetters)
			}
			continue
		}
		if _, tracked := wantCounts[event.EventName]; !tracked {
			continue
		}
		counts[event.EventName]++
		if event.ExecutionMode != executionmode.Mock {
			t.Fatalf("event %s execution mode = %q, want mock", event.EventName, event.ExecutionMode)
		}
		if len(event.DeadLetters) != 0 {
			t.Fatalf("event %s dead letters = %#v", event.EventName, event.DeadLetters)
		}
	}
	if replyRequested != 1 {
		t.Fatalf("template-scoped telegram.reply_requested count = %d, want one; events=%#v", replyRequested, result.Events)
	}
	for eventName, want := range wantCounts {
		if got := counts[eventName]; got != want {
			t.Fatalf("event.list %s count = %d, want %d; events=%#v", eventName, got, want, result.Events)
		}
	}
	for _, event := range result.Events {
		if event.EventName != publicTelegramMockApprovalInput {
			continue
		}
		if event.Payload["conversation_reference"] != "0" || event.Payload["conversation_scope"] != "direct" {
			t.Fatalf("generated input disagrees with instance golden vector: %#v", event.Payload)
		}
		agentDeliveries := 0
		for _, delivery := range event.Deliveries {
			if delivery.SubscriberType != "agent" || !strings.HasPrefix(delivery.SubscriberID, "phrase-bot") {
				continue
			}
			agentDeliveries++
			if delivery.Target.FlowID != "telegram-chat" || delivery.Target.FlowInstance != publicTelegramMockApprovalInstance || delivery.Target.EntityID == "" {
				t.Fatalf("public input agent delivery target = %#v", delivery.Target)
			}
		}
		if agentDeliveries != 1 {
			t.Fatalf("public input agent deliveries = %d, want one: %#v", agentDeliveries, event.Deliveries)
		}
	}
}

func loadGeneratedTelegramEvent(t *testing.T, db *sql.DB, backend servedparity.Backend) (eventID, runID string, payload map[string]any) {
	t.Helper()
	query := `SELECT event_id, run_id, payload FROM events WHERE event_name = ? ORDER BY created_at DESC LIMIT 1`
	if backend == servedparity.BackendExplicitPostgres {
		query = `SELECT event_id::text, run_id::text, payload::text FROM events WHERE event_name = $1 ORDER BY created_at DESC LIMIT 1`
	}
	var raw string
	if err := db.QueryRowContext(context.Background(), query, "inbound.telegram.text_message").Scan(&eventID, &runID, &raw); err != nil {
		t.Fatalf("%s load generated Telegram event: %v", backend, err)
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("%s decode generated Telegram payload: %v", backend, err)
	}
	return eventID, runID, payload
}

func servedBackendLabel(backend servedparity.Backend) string {
	if backend == servedparity.BackendExplicitPostgres {
		return "postgres"
	}
	return "sqlite"
}

func TestInternalLifecycleScenariosPreserveCanonicalRoutingPathsSQLite(t *testing.T) {
	rootNode := func(localID string) string {
		return identitytest.RootNode(t, localID).Key()
	}
	flowNode := func(flowID, localID string) string {
		return identitytest.FlowNode(t, flowID, localID).Key()
	}
	tests := []struct {
		example        canonicalrouting.ArtifactID
		deliveredNodes map[string]int
	}{
		{canonicalrouting.RootIngress, map[string]int{rootNode("item-handler"): 1, rootNode("item-observer"): 1}},
		{canonicalrouting.ParentConnect, map[string]int{flowNode("producer", "producer-node"): 1, flowNode("consumer", "consumer-node"): 1}},
		{canonicalrouting.TemplateSelectExisting, map[string]int{flowNode("producer", "producer-node"): 2, flowNode("account", "account-node"): 2}},
		{canonicalrouting.TemplateSelectOrCreate, map[string]int{flowNode("producer", "producer-node"): 1, flowNode("account", "account-node"): 1}},
		{canonicalrouting.TemplateReply, map[string]int{flowNode("initiator", "initiator-node"): 2, flowNode("requester", "requester-node"): 3, flowNode("provider", "provider-node"): 1}},
		{canonicalrouting.TemplateCreateMintedKey, map[string]int{flowNode("producer", "producer-node"): 1, flowNode("validator", "validator-node"): 1}},
	}
	for _, test := range tests {
		t.Run(string(test.example), func(t *testing.T) {
			unsetStoreSelectorEnv(t)
			stubServeRuntimeWorkspaceLifecycle(t)
			sourceRoot := canonicalrouting.ExampleRoot(t, test.example)
			sqlitePath := filepath.Join(t.TempDir(), ".swarm", "dev.db")
			oldBuildStores := buildStoresForServe
			t.Cleanup(func() { buildStoresForServe = oldBuildStores })
			var servedDB *sql.DB
			replyContextObserved := make(chan string, 1)
			buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config) (*selectedStoreOwner, error) {
				stores, err := oldBuildStores(ctx, selection, cfg)
				if err == nil {
					servedDB = selectedStoreDatabaseForTest(t, stores)
				}
				return stores, err
			}
			configPath := writeStoreBackendRuntimeConfig(t, storebackend.BackendSQLite.String(), sqlitePath)
			options := cliapp.ServeOptions{
				ConfigPath:              configPath,
				SourceRoot:              sourceRoot,
				APIListenAddr:           "127.0.0.1:0",
				MCPListenAddr:           "127.0.0.1:0",
				SelfCheck:               true,
				Verbose:                 true,
				TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
			}
			if test.example == canonicalrouting.TemplateReply {
				options.TestWorkflowNodeHandlerStartHook = func(ctx context.Context, nodeID string, _ events.Event) error {
					if nodeID != flowNode("provider", "provider-node") {
						return nil
					}
					select {
					case replyContextObserved <- events.DeliveryContextFromContext(ctx).ReplyContextID():
					default:
					}
					return nil
				}
			}
			endpoint, scenarioRuntime := startOwnedMockLifecycleFollowUpRuntime(t, options)

			var stdout, stderr bytes.Buffer
			code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), []string{
				"test", sourceRoot,
				"--config", configPath,
				"--timeout", "20s",
				"--poll-interval", "25ms",
			}, endpoint, &stdout, &stderr, scenarioRuntime)
			observedReplyContext := ""
			select {
			case observedReplyContext = <-replyContextObserved:
			default:
			}
			if code != 0 {
				t.Fatalf("code = %d stderr=%s stdout=%s provider_reply_context=%q\n%s", code, stderr.String(), stdout.String(), observedReplyContext, canonicalRoutingSQLiteDebug(t, servedDB))
			}
			if servedDB == nil {
				t.Fatal("served SQLite database is required for canonical routing proof")
			}
			if !strings.Contains(stdout.String(), "swarm test ok: scenarios=1") {
				t.Fatalf("stdout missing supported scenario success:\n%s", stdout.String())
			}
			if test.example == canonicalrouting.TemplateReply && observedReplyContext == "" {
				t.Fatal("provider handler did not receive route-scoped reply context")
			}
			for nodeID, minimum := range test.deliveredNodes {
				var count int
				if err := servedDB.QueryRowContext(context.Background(), `
					SELECT COUNT(*)
					FROM event_deliveries
					WHERE subscriber_type = 'node' AND subscriber_id = ? AND status = 'delivered'
				`, nodeID).Scan(&count); err != nil {
					t.Fatalf("count delivered node/%s: %v", nodeID, err)
				}
				if count < minimum {
					t.Fatalf("delivered node/%s rows = %d, want at least %d\n%s", nodeID, count, minimum, canonicalRoutingSQLiteDebug(t, servedDB))
				}
			}
		})
	}
}

func canonicalRoutingSQLiteDebug(t *testing.T, db *sql.DB) string {
	t.Helper()
	if db == nil {
		return "served SQLite database unavailable"
	}
	rows, err := db.QueryContext(context.Background(), `
		SELECT e.event_name,
		       COALESCE(e.flow_instance, ''),
		       COALESCE((SELECT r.outcome FROM event_receipts r
		                 WHERE r.event_id = e.event_id AND r.subscriber_type = 'platform' AND r.subscriber_id = 'pipeline'), ''),
		       COALESCE((SELECT r.reason_code || ':' || r.side_effects FROM event_receipts r
		                 WHERE r.event_id = e.event_id AND r.subscriber_type = 'platform' AND r.subscriber_id = 'pipeline'), ''),
		       COALESCE((SELECT group_concat(d.subscriber_type || '/' || d.subscriber_id || '=' || d.status || '@' || d.delivery_context, ',')
		                 FROM event_deliveries d WHERE d.event_id = e.event_id), '')
		FROM events e
		WHERE e.event_name <> 'platform.runtime_log'
		ORDER BY e.created_at, e.event_id
	`)
	if err != nil {
		return "query canonical routing debug: " + err.Error()
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var eventName, flowInstance, pipelineOutcome, pipelineDetail, deliveries string
		if err := rows.Scan(&eventName, &flowInstance, &pipelineOutcome, &pipelineDetail, &deliveries); err != nil {
			return "scan canonical routing debug: " + err.Error()
		}
		lines = append(lines, fmt.Sprintf("event=%s flow=%s pipeline=%s detail=%s deliveries=%s", eventName, flowInstance, pipelineOutcome, pipelineDetail, deliveries))
	}
	if err := rows.Err(); err != nil {
		return "read canonical routing debug: " + err.Error()
	}
	deadRows, err := db.QueryContext(context.Background(), `SELECT original_event, failure FROM dead_letters ORDER BY created_at`)
	if err != nil {
		return strings.Join(lines, "\n") + "\nquery dead letters: " + err.Error()
	}
	defer deadRows.Close()
	for deadRows.Next() {
		var eventName, failure string
		if err := deadRows.Scan(&eventName, &failure); err != nil {
			return strings.Join(lines, "\n") + "\nscan dead letters: " + err.Error()
		}
		lines = append(lines, fmt.Sprintf("dead_letter event=%s failure=%s", eventName, failure))
	}
	return strings.Join(lines, "\n")
}

func writeScenarioRunnerFixture(t *testing.T) string {
	t.Helper()
	sourceRoot := writeServedEventPublishFollowUpFixture(t)
	if err := os.RemoveAll(filepath.Join(sourceRoot, "tests")); err != nil {
		t.Fatalf("remove inherited canonical scenarios: %v", err)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "fixtures", "item-received.yaml"), `
item_id: fixture
`)
	writeWorkflowValidationFixtureFile(t, filepath.Join(sourceRoot, "tests", "empire-routing.yaml"), `
name: empire-style deterministic routing
steps:
  - publish: item.received
    idempotency_key: ${scenario.sha40("empire-cost-router")}
    emitter: scenario-first-emitter
    payload:
      from: fixtures/item-received.yaml
      set:
        item_id: initial
  - publish: item.processed
    payload:
      item_id: review
invalid:
  base:
    publish: item.received
    payload:
      from: fixtures/item-received.yaml
  cases:
    - name: invalid-item-id
      set:
        payload.item_id: [not, text]
expect:
  events:
    include: [item.received, item.processed]
  no_dead_letters: true
`)
	return sourceRoot
}
