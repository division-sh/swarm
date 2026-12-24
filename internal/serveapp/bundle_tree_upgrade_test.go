package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
)

const treeUpgradeRootSchema = "stages: {waiting: {}}\ninputs: [upgrade.input]\n"
const treeUpgradeManifest = "version: 1.0.0\nplatform_version: '*'\n"

func TestLifecycleBundleTreeUpgradeAdmissionBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			for _, name := range []string{"root_add", "agent_root_add", "pack_import", "paused_root_add", "paused_unrelated_edit", "root_remove", "keyed_descendant_remove", "keyed_parent_add", "keyed_child_add", "unrelated_edit", "unused_keyed_remove", "finished_keyed_edit", "fork_root_add"} {
				t.Run(name, func(t *testing.T) { proveBundleTreeUpgrade(t, backend, name) })
			}
		})
	}
}

func proveBundleTreeUpgrade(t *testing.T, backend servedparity.Backend, name string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	root, state := t.TempDir(), t.TempDir()
	put := func(path, contents string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, path)), 0o700); err != nil {
			t.Fatal(err)
		}
		writeStandingCandidateFile(t, filepath.Join(root, path), contents)
	}
	put("manifest.yaml", treeUpgradeManifest)
	put("schema.yaml", treeUpgradeRootSchema)
	put("events.yaml", "upgrade.input:\n  customer_id: text\n")
	put("state.yaml", "count: 0\n")
	put("nodes.yaml", "keeper:\n  upgrade.input:\n    data_accumulation:\n      writes: [{target_field: count, value: state.count + 1}]\n")

	makeRootChild := func(flow string, keyed bool) {
		put(flow+"/manifest.yaml", treeUpgradeManifest)
		schema := "stages: {waiting: {}}\ninputs: [upgrade.input]\n"
		connection := ", to: " + flow
		if keyed {
			schema = "instance: customer_id\n" + schema
			connection += ", resolution: select-or-create"
			put(flow+"/state.yaml", "customer_id: text\n")
		}
		put(flow+"/schema.yaml", schema)
		put(flow+"/nodes.yaml", "receiver:\n  upgrade.input: {}\n")
		put("schema.yaml", treeUpgradeRootSchema+"connect:\n  - {event: upgrade.input, from: ."+connection+"}\n")
	}
	makeDetail := func() {
		put("customer/detail/manifest.yaml", treeUpgradeManifest)
		put("customer/detail/schema.yaml", "stages: {waiting: {}}\n")
	}
	removed := ""
	switch name {
	case "agent_root_add":
		put("agents.yaml", "worker:\n  role: worker\n  model: regular\n  intent: prompts/worker.md\n  subscriptions: [upgrade.input]\n")
		put("prompts/worker.md", "Finish the test task.\n")
		setDoctorProviderSecret(t, "ANTHROPIC_API_KEY", "tree-fixture-key")
		provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"model":"claude-test","usage":{"input_tokens":1,"output_tokens":1},"content":[{"type":"text","text":"Observed delivery."}]}`)
		}))
		t.Cleanup(provider.Close)
		redirectExternalHosts(t, map[string]string{"api.anthropic.com": provider.URL})
	case "root_remove":
		removed = "extra"
		makeRootChild(removed, false)
	case "keyed_descendant_remove":
		removed = "customer/detail"
		makeRootChild("customer", true)
		makeDetail()
	case "keyed_parent_add":
		makeRootChild("customer", true)
	case "finished_keyed_edit":
		makeRootChild("customer", true)
		put("customer/schema.yaml", "instance: customer_id\nstages: {waiting: {}, done: {final: true}}\ninputs: [upgrade.input]\n")
		put("customer/nodes.yaml", "receiver:\n  upgrade.input: {advances_to: done}\n")
	case "unused_keyed_remove":
		removed = "unused"
		put("schema.yaml", strings.Replace(treeUpgradeRootSchema, "[upgrade.input]", "[upgrade.input, unused.opened]", 1)+
			"connect:\n  - {event: unused.opened, from: ., to: unused, resolution: select-or-create}\n")
		put("events.yaml", "upgrade.input:\n  customer_id: text\nunused.opened:\n  unused_id: text\n")
		put("unused/manifest.yaml", treeUpgradeManifest)
		put("unused/schema.yaml", "instance: unused_id\nstages: []\ninputs: [unused.opened]\n")
		put("unused/state.yaml", "unused_id: text\n")
		put("unused/nodes.yaml", "receiver:\n  unused.opened: {}\n")
	}

	var config, location, store string
	switch backend {
	case servedparity.BackendDefaultSQLite:
		store, location = "sqlite", filepath.Join(state, "selected.sqlite")
		config = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, store, location, channelOnboardingHostWorkspaceFields())
	case servedparity.BackendExplicitPostgres:
		store, location = "postgres", testutil.StartEmptyPostgresDSN(t)
		config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	// Use the ordinary serve default, not the config writers' recovery-off control.
	configBytes, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	const recoveryOverride = "runtime:\n  recovery_on_startup: false\n"
	if !strings.Contains(string(configBytes), recoveryOverride) {
		t.Fatal("fixture config is missing its expected recovery override")
	}
	writeStandingCandidateFile(t, config, strings.Replace(string(configBytes), recoveryOverride, "", 1))
	var summarize servedRunDeliveryReader
	var writer sourceArtifactDataWriter
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
		summarize, writer = p.deps.DeliveryStore.SummarizeRun, p.sourceWriter
	})
	opts := cliapp.ServeOptions{SourceRoot: root, ConfigPath: config, SwarmDir: state, SwarmDirSet: true,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig()}
	start := func() (*serveRuntimeTestProcess, string) {
		t.Helper()
		p := startServeRuntimeTestProcess(t, opts)
		p.waitForReadyLine()
		return p, "http://" + serveRuntimeAPIListenerFromOutput(t, p.outputString()) + "/v1/rpc"
	}
	send := func(endpoint, key string) string {
		t.Helper()
		customer, _, _ := strings.Cut(key, "/")
		result := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
			"event_name": "upgrade.input", "payload": map[string]any{"customer_id": customer}, "idempotency_key": key,
		})
		waitServedRunDeliveryQuiescence(t, summarize, result.RunID)
		return result.RunID
	}
	process, endpoint := start()
	runID := send(endpoint, "first")
	if name == "fork_root_add" {
		proveForkRootAdditionRefusal(t, root, store, location, runID, process, endpoint, &writer, start, send)
		return
	}
	paused := name == "paused_root_add" || name == "paused_unrelated_edit"
	if paused {
		requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": runID, "idempotency_key": "pause"})
		requireServedRunStatus(t, endpoint, runID, "paused")
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("baseline stop=%d: %s", code, process.outputString())
	}
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(store, location)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := inspection.Close(); err != nil {
			t.Error(err)
		}
	})
	before := readBundleTreeProbe(t, inspection)
	existingSchema, err := os.ReadFile(filepath.Join(root, "schema.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var added, backup string
	switch name {
	case "root_add", "agent_root_add", "paused_root_add":
		added = "extra"
		makeRootChild(added, false)
	case "pack_import":
		added = "pack-example"
		importTreeUpgradePack(t, root)
		put("schema.yaml", treeUpgradeRootSchema+"connect:\n  - {event: upgrade.input, from: ., to: "+added+"}\n")
	case "root_remove", "keyed_descendant_remove", "unused_keyed_remove":
		backup = filepath.Join(t.TempDir(), "removed")
		if err := os.Rename(filepath.Join(root, removed), backup); err != nil {
			t.Fatal(err)
		}
		if name != "keyed_descendant_remove" {
			put("schema.yaml", treeUpgradeRootSchema)
		}
		if name == "unused_keyed_remove" {
			put("events.yaml", "upgrade.input:\n  customer_id: text\n")
		}
	case "keyed_parent_add":
		makeDetail()
	case "keyed_child_add":
		makeRootChild("extra", true)
	case "unrelated_edit", "paused_unrelated_edit", "finished_keyed_edit":
		put("schema.yaml", string(existingSchema)+"\n# compatible documentation edit\n")
	}
	var out, diag lockedBuffer
	code := executeCLIFrom(t.Context(), repoRootForTest(), []string{"verify", root, "--config", config, "--swarm-dir", state}, &out, &diag, nil)
	if after := readBundleTreeProbe(t, inspection); !reflect.DeepEqual(before, after) {
		t.Fatal("verify changed the selected run or construction")
	}
	if name == "keyed_parent_add" || name == "keyed_child_add" || name == "unrelated_edit" || name == "paused_unrelated_edit" || name == "unused_keyed_remove" || name == "finished_keyed_edit" {
		if code != 0 {
			t.Fatalf("compatible verify exit=%d: %s%s", code, out.String(), diag.String())
		}
		p, ready := start()
		if paused {
			requireServedRunStatus(t, ready, runID, "paused")
			if after := readBundleTreeProbe(t, inspection); reflect.DeepEqual(before["runs"], after["runs"]) {
				t.Fatal("compatible paused landing did not move to the candidate source")
			}
			requireServedOKJSONRPC(t, ready, "run.continue", map[string]any{"run_id": runID, "idempotency_key": "continue"})
			requireServedRunStatus(t, ready, runID, "live")
		}
		if name == "finished_keyed_edit" {
			requireFinishedCustomerBeginsAgain(t, ready, runID, send)
		}
		if got := send(ready, "second"); got != runID {
			t.Fatalf("compatible startup changed the live run: %s != %s", got, runID)
		}
		if code := p.stop(); code != 0 {
			t.Fatalf("compatible stop=%d: %s", code, p.outputString())
		}
		return
	}
	path, message := added, "adding a sub-flow to a live run isn't possible yet. Start with the previous files."
	if removed != "" {
		path, message = removed, "Taking a sub-flow out of a run that still has instances of it isn't possible yet. Put it back at "
	}
	p := startServeRuntimeTestProcess(t, opts)
	exit, stopped := p.waitForExit(serveRuntimeStopTimeout)
	if code != 6 || !stopped || exit != 3 || serveOutputIsReady(p.outputString()) {
		t.Fatalf("verify exit=%d: %s%s; serve stopped=%t exit=%d: %s", code, out.String(), diag.String(), stopped, exit, p.outputString())
	}
	for _, text := range []string{out.String() + diag.String(), p.outputString()} {
		for _, want := range []string{"bundle upgrade would strand retained work", runID, path + "/schema.yaml", message} {
			if !strings.Contains(text, want) {
				t.Fatalf("refusal missing %q in %s", want, text)
			}
		}
	}
	if after := readBundleTreeProbe(t, inspection); !reflect.DeepEqual(before, after) {
		t.Fatal("refused start changed the selected run or its construction")
	}
	if removed != "" {
		// The removed files must be restored by rename, not recreated with an
		// equivalent manifest; the old rooted source has exact bytes.
		if err := os.Rename(backup, filepath.Join(root, removed)); err != nil {
			t.Fatal(err)
		}
	} else if err := os.RemoveAll(filepath.Join(root, added)); err != nil {
		t.Fatal(err)
	}
	put("schema.yaml", string(existingSchema))
	p, ready := start()
	if paused {
		requireServedRunStatus(t, ready, runID, "paused")
		requireServedOKJSONRPC(t, ready, "run.continue", map[string]any{"run_id": runID, "idempotency_key": "continue"})
		requireServedRunStatus(t, ready, runID, "live")
	}
	if got := send(ready, "restored"); got != runID {
		t.Fatalf("previous files changed the live run: %s != %s", got, runID)
	}
	if code := p.stop(); code != 0 {
		t.Fatalf("restored stop=%d: %s", code, p.outputString())
	}
}

// Every message finishes this customer, so each further one needs another life.
// The first life began under the previous files.
func requireFinishedCustomerBeginsAgain(t *testing.T, endpoint, runID string, send func(string, string) string) {
	t.Helper()
	first := func() (string, int64) {
		t.Helper()
		var result struct {
			Entities []struct {
				EntityID string `json:"entity_id"`
				Life     int64  `json:"life"`
			} `json:"entities"`
		}
		requireServedJSONRPCResult(t, endpoint, "entity.list", map[string]any{"run_id": runID, "flow": "customer"}, &result)
		if len(result.Entities) != 1 {
			t.Fatalf("one customer wrote so far: %+v", result)
		}
		return result.Entities[0].EntityID, result.Entities[0].Life
	}
	id, life := first()
	for want := life + 1; want <= 4; want++ {
		send(endpoint, fmt.Sprintf("first/%d", want))
		if again, life := first(); again != id || life != want {
			t.Fatalf("customer after changed files: entity=%s want=%s life=%d want=%d", again, id, life, want)
		}
	}
}

func importTreeUpgradePack(t *testing.T, root string) {
	t.Helper()
	const commit = "0123456789abcdef0123456789abcdef01234567"
	const raw = "https://raw.githubusercontent.com/division-sh/hive/" + commit + "/"
	ref := commit + " refs/heads/main\n"
	responses := map[string]string{
		"https://github.com/division-sh/hive.git/info/refs?service=git-upload-pack": fmt.Sprintf("001e# service=git-upload-pack\n0000%04x%s0000", len(ref)+4, ref),
		raw + "index.yaml": "entries:\n- name: pack-example\n  type: flow\n  category: automation\n  version: 1.0.0\n  description: Test flow\n  path: automation/pack-example\n  files: [manifest.yaml, nodes.yaml, schema.yaml]\n",
		raw + "automation/pack-example/manifest.yaml": treeUpgradeManifest,
		raw + "automation/pack-example/schema.yaml":   treeUpgradeRootSchema,
		raw + "automation/pack-example/nodes.yaml":    "receiver:\n  upgrade.input: {}\n",
	}
	old := http.DefaultTransport
	defer func() { http.DefaultTransport = old }()
	http.DefaultTransport = servePublicIngressRoundTripper(func(req *http.Request) (*http.Response, error) {
		if body, ok := responses[req.URL.String()]; ok && req.Method == http.MethodGet {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
		}
		return nil, fmt.Errorf("unexpected Hive fixture request: %s %s", req.Method, req.URL)
	})
	var out, diag lockedBuffer
	if code := executeCLIFrom(t.Context(), root, []string{"import", "pack-example"}, &out, &diag, nil); code != 0 ||
		!strings.Contains(out.String(), "Imported pack-example") {
		t.Fatalf("swarm import exit=%d: %s%s", code, out.String(), diag.String())
	}
}

func proveForkRootAdditionRefusal(t *testing.T, root, store, location, runID string, process *serveRuntimeTestProcess, endpoint string, writer *sourceArtifactDataWriter, start func() (*serveRuntimeTestProcess, string), send func(string, string) string) {
	t.Helper()
	candidate := filepath.Join(t.TempDir(), "candidate")
	copyReleaseFixtureTree(t, root, candidate)
	extra := filepath.Join(candidate, "extra")
	if err := os.Mkdir(extra, 0o700); err != nil {
		t.Fatal(err)
	}
	write2376SourceFile(t, extra, "manifest.yaml", treeUpgradeManifest)
	write2376SourceFile(t, extra, "schema.yaml", "stages: {waiting: {}}\n")
	inspector, err := storetest.OpenReleaseProcessReadOnlyInspection(store, location)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = inspector.Close() }()
	admit := func() string {
		t.Helper()
		ctx := servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, process), servedEventPublishFixtureBundleHash(t, root))
		fact, err := prepareServeSourceArtifact(ctx, *writer, loadWorkflowValidationBundleAt(t, candidate))
		if err != nil {
			t.Fatal(err)
		}
		return fact.BundleHash()
	}
	fork := func(key string, options ...string) (string, string, int) {
		t.Helper()
		return runServedCLICommand(t, endpoint, append([]string{"run", "fork", runID, "--idempotency-key", key, "--json"}, options...))
	}
	admit()
	before := readBundleTreeProbe(t, inspector)
	out, diagnostic, exit := fork("refuse-then-repair", "--source", candidate)
	want := "This fork can't be made with these flow files: `extra` at extra/schema.yaml:1:1 is new, and a fork can't add a sub-flow yet. Fork with files that don't add it.\nRun " + runID + " was not paused by this command."
	if out != "" || exit == 0 || strings.TrimSpace(diagnostic) != want || !reflect.DeepEqual(before["runs"], readBundleTreeProbe(t, inspector)["runs"]) {
		t.Fatalf("fork changed the run or lost its exact refusal: exit=%d, out=%q, diagnostic=%q", exit, out, diagnostic)
	}
	requireServedRunStatus(t, endpoint, runID, "live")
	if got := send(endpoint, "after-refusal"); got != runID {
		t.Fatalf("refused fork stopped the original: got %s", got)
	}
	var answer struct{ Fields map[string]any }
	requireServedJSONRPCResult(t, endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": runID}, &answer)
	if answer.Fields["count"] != float64(2) {
		t.Fatalf("original did not handle the new input: %+v", answer.Fields)
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("original stop=%d", code)
	}
	process, endpoint = start()
	requireServedRunStatus(t, endpoint, runID, "live")
	accept := func(key, hash string, options ...string) string {
		t.Helper()
		out, diagnostics, code := fork(key, options...)
		var child apiv1.RunForkExecutionResult
		if code != 0 || json.Unmarshal([]byte(out), &child) != nil || child.BundleHash != hash || child.ForkRunID == "" {
			t.Fatalf("compatible fork %s: exit=%d, out=%q, diagnostic=%q", key, code, out, diagnostics)
		}
		return child.ForkRunID
	}
	child := accept("own-files", servedEventPublishFixtureBundleHash(t, root))
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": child, "idempotency_key": "pause-control"})
	requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": runID, "idempotency_key": "continue-original"})
	requireServedRunStatus(t, endpoint, runID, "live")
	if err := os.RemoveAll(extra); err != nil {
		t.Fatal(err)
	}
	write2376SourceFile(t, candidate, "README.md", "An unrelated change without the new sub-flow.\n")
	accept("refuse-then-repair", admit(), "--source", candidate)
	if code := process.stop(); code != 0 {
		t.Fatalf("restarted stop=%d", code)
	}
}

func readBundleTreeProbe(t *testing.T, observer storetest.ReleaseProcessReadOnlyInspection) map[string]storetest.SelectedForkStorageTableSnapshot {
	t.Helper()
	tables := map[string]storetest.SelectedForkStorageTableSnapshot{}
	err := observer.InspectSnapshot(t.Context(), func(ctx context.Context) error {
		all, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, observer)
		if err != nil {
			return err
		}
		for _, table := range []string{"runs", "flow_instances", "entity_state", "event_deliveries", "workflow_instance_initial_materializations"} {
			snapshot, ok := all[table]
			if !ok {
				return fmt.Errorf("bundle tree inspection is missing %s", table)
			}
			tables[table] = snapshot
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return tables
}
