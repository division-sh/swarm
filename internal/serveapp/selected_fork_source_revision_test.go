package serveapp

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

func TestSelectedForkSourceRevisionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range []string{"explicit", "implicit"} {
			t.Run(backend+"/"+mode, func(t *testing.T) { proveSelectedForkSourceRevision(t, backend, mode) })
		}
	}
}

func proveSelectedForkSourceRevision(t *testing.T, backend, mode string) {
	configureStandingLifecycleCredentials(t)
	root, target := t.TempDir(), t.TempDir()
	for _, dir := range []string{root, target} {
		write2376SourceFile(t, dir, "manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
		write2376SourceFile(t, dir, "schema.yaml", "stages: {waiting: {}}\ninputs: [work.requested]\n")
		write2376SourceFile(t, dir, "events.yaml", "work.requested:\n  seed: boolean\n")
		write2376SourceFile(t, dir, "nodes.yaml", "receiver:\n  work.requested: {}\n")
	}
	write2376SourceFile(t, target, "README.md", "Alternate description.\n")
	var dsn string
	if backend == "postgres" {
		dsn = storetest.PostgresFixtureLocation(t)
	}
	opts, start := issue2564ServeHarnessAtLocation(t, backend, root, false, dsn)
	opts.SwarmDir, opts.SwarmDirSet = t.TempDir(), true
	forkOptions := captureServedForkRuntimeOptions(t)
	var selected *selectedStoreOwner
	buildCaps := buildSelectedAPICapabilities
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		selected = owner
		return buildCaps(owner, req)
	}
	t.Cleanup(func() { buildSelectedAPICapabilities = buildCaps })
	var writer sourceArtifactDataWriter
	var lifecycle runlifecycle.OperationOwner
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
		writer = p.sourceWriter
		lifecycle = p.deps.EventStore.(runlifecycle.OperationOwner)
	})
	serve, rt := start()
	seed := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
		"event_name": "work.requested", "payload": map[string]any{"seed": true}, "idempotency_key": "3221-seed",
	})
	waitServedRunDeliveryQuiescence(t, rt.selected.SummarizeRun, seed.RunID)
	admit := func(dir string) (correlation.SourceArtifactFact, sourceartifact.RootAdmission) {
		t.Helper()
		bundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repoRootForTest(), dir, "")
		if err != nil {
			t.Fatal(err)
		}
		rooted, err := bundle.RootedSource()
		if err != nil {
			t.Fatal(err)
		}
		fact, err := prepareServeSourceArtifact(servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, serve), rt.BundleHash), writer, bundle)
		if err != nil {
			t.Fatal(err)
		}
		return fact, rooted.Admission()
	}
	original, err := selected.SourceArtifactStore().LoadRunRootedSource(t.Context(), seed.RunID)
	if err != nil {
		t.Fatal(err)
	}
	secondRoot := original.Admission().Reference()
	firstRoot := secondRoot
	var firstSelection, secondSelection []string
	wantMode := runfork.RunForkContractSelectionModeSelectedContracts
	if mode == "explicit" {
		_, admitted := admit(target)
		firstRoot = admitted.Reference()
		if firstRoot.BundleHash == secondRoot.BundleHash {
			t.Fatal("fixture replacement did not admit a distinct source")
		}
		firstSelection, secondSelection = []string{"--source", target}, []string{"--source", root}
		wantMode = runfork.RunForkContractSelectionModeBundleHash
	}
	creationRoot, creationHash := root, secondRoot.BundleHash
	fork := func(parent, key, wantHash string, source ...string) string {
		t.Helper()
		out, stderr, code := runServedCLICommand(t, rt.Endpoint, append([]string{"run", "fork", parent, "--idempotency-key", key, "--json"}, source...))
		var result apiv1.RunForkExecutionResult
		if code != 0 || json.Unmarshal([]byte(out), &result) != nil || result.SourceRunStatus != "paused" || result.ForkRunStatus != "live" || result.BundleHash != wantHash {
			t.Fatalf("fork: exit=%d, stdout=%s, stderr=%s", code, out, stderr)
		}
		return result.ForkRunID
	}
	first := fork(seed.RunID, "3221-first", firstRoot.BundleHash, firstSelection...)
	child := fork(first, "3221-second", secondRoot.BundleHash, secondSelection...)
	requireStoredSelectedForkBinding(t, selected, first, wantMode, firstRoot)
	requireStoredSelectedForkBinding(t, selected, child, wantMode, secondRoot)
	publish := func(key string) {
		t.Helper()
		out, stderr, code := runServedCLICommand(t, rt.Endpoint, []string{"event", "publish", "work.requested", "--run-id", child, "--payload-json", `{"seed":true}`, "--idempotency-key", key})
		if code != 0 {
			t.Fatalf("publish: exit=%d, stdout=%s, stderr=%s", code, out, stderr)
		}
		fields := parseServedEventPublishOutput(t, out)
		waitServedRunDeliveryQuiescence(t, rt.selected.SummarizeRun, child)
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": fields["event_id"]}, &event)
		if event.EventID != fields["event_id"] || event.RunID != child || len(event.Deliveries) != 1 ||
			event.Deliveries[0].SubscriberType != "node" || event.Deliveries[0].SubscriberID != identitytest.RootNode(t, "receiver").Key() || event.Deliveries[0].Status != "delivered" {
			t.Fatalf("expected one delivered receiver for event %s on run %s, got %+v", fields["event_id"], child, event)
		}
	}
	verify := func(label, refusal string) {
		t.Helper()
		t.Run(label, func(t *testing.T) {
			config := opts.ConfigPath
			if dsn != "" {
				setPostgresEnvFromDSN(t, dsn)
				config = os.Getenv("SWARM_CONFIG")
			}
			var out, stderr bytes.Buffer
			code := executeCLIFrom(t.Context(), repoRootForTest(), []string{"verify", creationRoot, "--config", config, "--swarm-dir", opts.SwarmDir}, &out, &stderr, nil)
			if refusal == "" && code != 0 || refusal != "" && (code == 0 || !strings.Contains(out.String()+stderr.String(), refusal)) {
				t.Fatalf("verify: exit=%d, stdout=%s, stderr=%s", code, out.String(), stderr.String())
			}
		})
	}
	check := func(runID, wantStatus, wantHash string) {
		t.Helper()
		var result struct{ Run operatorread.RunHeader }
		requireServedJSONRPCResult(t, rt.Endpoint, "run.get", map[string]any{"run_id": runID}, &result)
		if result.Run.RunID != runID || result.Run.Status != wantStatus || result.Run.BundleHash != wantHash {
			t.Fatalf("run.get %s: %+v, want %s on %s", runID, result.Run, wantStatus, wantHash)
		}
	}
	publish("3221-before-change")
	opts.SourceRoot = creationRoot
	if code := serve.stop(); code != 0 {
		t.Fatalf("stop before store proof: exit=%d", code)
	}
	serve, rt = start()
	current, err := selected.SourceArtifactStore().LoadRunRootedSource(t.Context(), child)
	if err != nil {
		t.Fatal(err)
	}
	// Seed a root move at the native owner, not through the public upgrade planner.
	moved := t.TempDir()
	if err := os.CopyFS(moved, os.DirFS(creationRoot)); err != nil {
		t.Fatal(err)
	}
	ctx := servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, serve), rt.BundleHash)
	fact, movedRoot := admit(moved)
	if fact.BundleHash() != creationHash || movedRoot.RootDirectory() == current.Admission().RootDirectory() {
		t.Fatal("fixture relocation must retain bytes but change logical root")
	}
	revise := func(runID string, source runlifecycle.SourceRevisionRequest) {
		t.Helper()
		before, err := selected.SourceArtifactStore().LoadRunRootedSource(ctx, runID)
		if err != nil {
			t.Fatal(err)
		}
		source.RunID = runID
		if change, err := lifecycle.ReviseRunSource(correlation.WithRootAdmission(ctx, before.Admission()), source); err != nil || change != runlifecycle.MutationApplied {
			t.Fatalf("seed native source revision: %s %v", change, err)
		}
	}
	revise(child, runlifecycle.SourceRevisionRequest{Source: fact, RootAdmission: movedRoot})
	requireStoredSelectedForkRootMove(t, selected, child)
	revise(child, runlifecycle.SourceRevisionRequest{Source: fact, RootAdmission: current.Admission()})
	last := creationHash
	for _, revision := range []string{"first edit", "second edit"} {
		if code := serve.stop(); code != 0 {
			t.Fatalf("stop before %s: exit=%d", revision, code)
		}
		write2376SourceFile(t, creationRoot, "README.md", revision+"\n")
		verify(revision+" before start", "")
		serve, rt = start()
		if rt.BundleHash == last {
			t.Fatal("edit did not change admitted source")
		}
		last = rt.BundleHash
		check(child, "live", last)
		check(first, "paused", firstRoot.BundleHash)
		requireStoredSelectedForkBinding(t, selected, first, wantMode, firstRoot)
		requireStoredSelectedForkBinding(t, selected, child, wantMode, secondRoot)
		publish(revision)
		if code := serve.stop(); code != 0 {
			t.Fatalf("stop after %s: exit=%d", revision, code)
		}
		verify(revision+" after start", "")
		serve, rt = start()
		check(child, "live", last)
	}
	requireServedOKJSONRPC(t, rt.Endpoint, "run.pause", map[string]any{"run_id": child})
	requireServedOKJSONRPC(t, rt.Endpoint, "run.stop", map[string]any{"run_id": child})
	if code := serve.stop(); code != 0 {
		t.Fatalf("stop after ending child: exit=%d", code)
	}
	verify("ended revised child", "")
	serve, rt = start()
	check(child, "cancelled", last)
	if mode != "explicit" {
		serve.stop()
		return
	}
	current, err = selected.SourceArtifactStore().LoadRunRootedSource(t.Context(), child)
	if err != nil {
		t.Fatal(err)
	}
	owner, ok := selected.RunFork()
	if !ok {
		t.Fatal("selected fork owner unavailable")
	}
	ctx = servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, serve), rt.BundleHash)
	choose := runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeBundleHash, BundleHash: last}
	prepared, err := owner.Prepare(ctx, runforkexecution.SelectedContractExecutionRequest{
		SourceRunID: first, ExpectedBundleHash: last, ContractSelection: choose, AgentRuntime: *forkOptions,
		SourceLoader: runforkexecution.SourceArtifactSelectedContractSourceLoader{RepoRoot: repoRootForTest(), Store: selected.SourceArtifactStore()},
		ForkOperation: &runfork.ForkOperationRequest{OperationID: uuid.NewString(), Actor: "revision-proof", TransportHash: "revision-proof",
			SourceRunID: first, TargetBundleHash: last, TargetRootReference: current.Admission().Reference(), ContractSelection: choose},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Close() })
	request, err := prepared.MaterializationRequest()
	if err != nil {
		t.Fatal(err)
	}
	staged, err := owner.Availability().(runforkexecution.SelectedContractForkLifecycle).MaterializeRunForkForSelectedContractExecution(ctx, request)
	if err != nil || staged.ForkRunStatus != runfork.RunForkMaterializedStatus {
		t.Fatalf("stage without a handoff: %+v %v", staged, err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	write2376SourceFile(t, moved, "README.md", "An unassociated revision.\n")
	mismatch, mismatchRoot := admit(moved)
	revise(staged.ForkRunID, runlifecycle.SourceRevisionRequest{Source: mismatch, RootAdmission: mismatchRoot})
	if code := serve.stop(); code != 0 {
		t.Fatalf("stop with interrupted fork: exit=%d", code)
	}
	const refusal = "selected recovery binding changed"
	verify("interrupted with mismatched files", refusal)
	refused := startServeRuntimeTestProcess(t, *opts)
	if code, exited := refused.waitForExit(serveRuntimeReadyTimeout); !exited || code != 1 || strings.Contains(refused.outputString(), "\n  ready in ") || !strings.Contains(refused.outputString(), refusal) {
		t.Fatalf("expected incomplete fork source refusal, exit=%d joined=%t:\n%s", code, exited, refused.outputString())
	}
}
