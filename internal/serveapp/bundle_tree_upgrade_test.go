package serveapp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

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
			for _, name := range []string{"root_add", "pack_layout", "paused_root_add", "paused_unrelated_edit", "root_remove", "keyed_descendant_remove", "keyed_parent_add", "keyed_child_add", "unrelated_edit", "unused_keyed_remove"} {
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
	case "root_remove":
		removed = "extra"
		makeRootChild(removed, false)
	case "keyed_descendant_remove":
		removed = "customer/detail"
		makeRootChild("customer", true)
		makeDetail()
	case "keyed_parent_add":
		makeRootChild("customer", true)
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
	var summarize servedRunDeliveryReader
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { summarize = p.deps.DeliveryStore.SummarizeRun })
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
		result := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
			"event_name": "upgrade.input", "payload": map[string]any{"customer_id": key}, "idempotency_key": key,
		})
		waitServedRunDeliveryQuiescence(t, summarize, result.RunID)
		return result.RunID
	}
	process, endpoint := start()
	runID := send(endpoint, "first")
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
	case "root_add", "paused_root_add":
		added = "extra"
		makeRootChild(added, false)
	case "pack_layout":
		added = "pack-example"
		makeRootChild(added, false)
		put(added+"/README.md", "Connect upgrade.input from the receiving root to pack-example.\n")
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
	case "unrelated_edit", "paused_unrelated_edit":
		put("schema.yaml", treeUpgradeRootSchema+"\n# compatible documentation edit\n")
	}
	var out, diag lockedBuffer
	code := executeCLIFrom(t.Context(), repoRootForTest(), []string{"verify", root, "--config", config, "--swarm-dir", state}, &out, &diag, nil)
	if after := readBundleTreeProbe(t, inspection); !reflect.DeepEqual(before, after) {
		t.Fatal("verify changed the selected run or construction")
	}
	if name == "keyed_parent_add" || name == "keyed_child_add" || name == "unrelated_edit" || name == "paused_unrelated_edit" || name == "unused_keyed_remove" {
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
