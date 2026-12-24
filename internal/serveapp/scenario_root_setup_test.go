package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/google/uuid"
)

func TestServedRootScenarioCLISetupUsesRuntimeCoordinates(t *testing.T) {
	for _, backend := range []servedparity.Backend{servedparity.BackendDefaultSQLite, servedparity.BackendExplicitPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			root := canonicalrouting.CopyScenarioRootSetup(t)
			aliasScenario := `name: reject root alias
setup:
  entities:
    - as: widget
      type: state
      current_state: waiting
      fields: {score: 5}
steps:
  - publish: widget.scored
    target: widget
    payload: {delta: 7}
`
			if err := os.WriteFile(filepath.Join(root, "tests", "root-alias.yaml"), []byte(aliasScenario), 0o644); err != nil {
				t.Fatal(err)
			}
			rt := startServedTestSetupEntitiesProofRuntimeFromSource(t, backend, root)
			configPath := writeServeRuntimeTestConfig(t)
			for _, tc := range []struct {
				label     string
				wantError string
			}{
				{label: "tests/root-setup.yaml"},
				{label: "tests/root-alias.yaml", wantError: "resolves to root entity"},
			} {
				var stdout, stderr bytes.Buffer
				code := executeScenarioInOwnedLifecycle(t, repoRootForTest(), []string{
					"test", root, tc.label, "--config", configPath,
					"--timeout", "20s", "--poll-interval", "10ms",
				}, rt.Endpoint, &stdout, &stderr, rt.Runtime)
				if tc.wantError == "" && code != 0 {
					t.Fatalf("%s: code=%d stderr=%s stdout=%s", tc.label, code, stderr.String(), stdout.String())
				}
				if tc.wantError != "" && (code == 0 || !strings.Contains(stderr.String(), tc.wantError)) {
					t.Fatalf("%s: code=%d stderr=%s, want %q", tc.label, code, stderr.String(), tc.wantError)
				}
			}
			var invalid int
			if err := rt.DB.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM entity_state WHERE flow_instance <> CAST(run_id AS TEXT)`).Scan(&invalid); err != nil {
				t.Fatal(err)
			}
			if invalid != 0 {
				t.Fatalf("seeded %d noncanonical root entity coordinates", invalid)
			}
			var published int
			if err := rt.DB.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM events WHERE event_name = 'widget.scored'`).Scan(&published); err != nil {
				t.Fatal(err)
			}
			if published != 1 {
				t.Fatalf("published %d root events; the alias rejection must precede publication", published)
			}
		})
	}
}

func TestServedScenarioSetupPriceConfigRestartBothStores(t *testing.T) {
	for _, backend := range []servedparity.Backend{servedparity.BackendDefaultSQLite, servedparity.BackendExplicitPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			unsetStoreSelectorEnv(t)
			setDoctorProviderSecret(t, "ANTHROPIC_API_KEY", "scenario-setup-fixture-key")
			root := canonicalrouting.CopyScenarioRootSetup(t)
			if err := os.WriteFile(filepath.Join(root, "agents.yaml"), []byte("observer:\n  intent: {inline: Observe scores.}\n  model: regular\n  subscriptions: [widget.scored]\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			opts := cliapp.ServeOptions{SourceRoot: root, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", SelfCheck: true, TestLLMRuntime: servedNoopLLMRuntime{}}
			if backend == servedparity.BackendExplicitPostgres {
				installServeRuntimeEmptyPostgresTestStores(t, func() cliapp.ServeWorkspaceLifecycle { return serveRuntimeWorkspaceStub{} })
				opts.ConfigPath = writeServeRuntimeTestConfig(t)
				opts.StoreMode, opts.StoreModeSet = "postgres", true
			} else {
				stubServeRuntimeWorkspaceLifecycle(t)
				opts.ConfigPath = writeStoreBackendRuntimeConfig(t, "sqlite", filepath.Join(t.TempDir(), "setup.sqlite"))
			}
			base, err := os.ReadFile(opts.ConfigPath)
			if err != nil {
				t.Fatal(err)
			}
			const model = "scenario-setup-price-fixture"
			config := string(base) + "  models:\n    regular: {anthropic: " + model + "}\n"
			start := func(budget string) (*serveRuntimeTestProcess, string) {
				t.Helper()
				if err := os.WriteFile(opts.ConfigPath, []byte(config+budget), 0o600); err != nil {
					t.Fatal(err)
				}
				process := startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				return process, "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			}
			stop := func(process *serveRuntimeTestProcess) {
				t.Helper()
				if code := process.stop(); code != 0 {
					t.Fatalf("serve stop = %d: %s", code, process.outputString())
				}
			}
			bundle := servedEventPublishFixtureBundleHash(t, root)
			// With a cap, boot would correctly refuse to create this landing.
			seed, endpoint := start("")
			landing := requireServedLiveLandingRunID(t, endpoint, bundle, ".")
			stop(seed)
			const capConfig = "budget:\n  system_monthly_cap: 10\n"
			unpriced, endpoint := start(capConfig)
			if got := requireServedLiveLandingRunID(t, endpoint, bundle, "."); got != landing {
				t.Fatalf("unpriced serve replaced the existing landing: %s != %s", got, landing)
			}
			run, key := uuid.NewString(), uuid.NewString()
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":"setup","method":"test.setup_entities","params":{"bundle_hash":%q,"run_id":%q,"idempotency_key":%q,"entities":[{"alias":"subject","entity_id":%q,"entity_type":"state","current_state":"waiting","fields":{"score":5}}]}}`, bundle, run, key, run)
			if refusal := requestServedRawJSONRPC(t, endpoint, body); refusal.Error == nil || refusal.Error.Data["code"] != apiv1.WorkflowRunModelPriceMissingCode {
				t.Fatalf("unpriced live setup = %+v, want the operator price refusal", refusal)
			}
			if read := requestServedJSONRPC(t, endpoint, "run.get", map[string]any{"run_id": run}); read.Error == nil || read.Error.Data["code"] != apiv1.RunNotFoundCode {
				t.Fatalf("refusal left a run: %+v", read)
			}
			stop(unpriced)
			priced, endpoint := start(capConfig + "  model_prices:\n    anthropic:\n      " + model + ": {input: 1, output: 2}\n")
			if got := requireServedLiveLandingRunID(t, endpoint, bundle, "."); got != landing {
				t.Fatalf("priced restart did not reopen the same store: %s != %s", got, landing)
			}
			accepted := requestServedRawJSONRPC(t, endpoint, body)
			var result struct {
				RunID string `json:"run_id"`
			}
			if err := json.Unmarshal(accepted.Result, &result); accepted.Error != nil || err != nil || result.RunID != run {
				t.Fatalf("identical setup after price config restart = %+v, decode=%v", accepted, err)
			}
			requireServedEntityReadback(t, endpoint, run, run, "waiting")
			stop(priced)
		})
	}
}
