package serveapp

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
)

func TestServedStartupHoldsDriftedRunBeforeUpgradeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			t.Run("ordinary_timer", func(t *testing.T) { proveServeHoldsDriftedRun(t, backend) })
			t.Run("selected_unissued", func(t *testing.T) { proveServeHoldsUnissuedSelectedFork(t, backend) })
			t.Run("handed_off_paused_landing", func(t *testing.T) { proveServeHoldsHandedOffStandingFork(t, backend) })
		})
	}
}

func proveServeHoldsDriftedRun(t *testing.T, backend string) {
	source, candidate := startupDriftSource(t, true), startupDriftSource(t, true)
	replaceDriftFixtureSource(t, candidate, "manifest.yaml", "version: 1.0.0", "version: 1.0.1")
	opts := startupDriftServeOptions(t, backend, source)
	var selected any
	var readback lifecycleGateRestartReadback
	var deliveries servedRunDeliveryReader
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
		selected = p.deps.EventStore
		readback = p.deps.EventStore.(lifecycleGateRestartReadback)
		deliveries = p.deps.DeliveryStore.SummarizeRun
	})
	first, endpoint := startDriftFixtureServe(t, opts)
	rt := servedTestProcessRuntime(t, first)
	oldBundle := rt.Options.SourceArtifactFact.BundleHash()
	siblingID := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "work.requested", "bundle_hash": oldBundle, "payload": map[string]any{"seed": true}, "idempotency_key": "drift-sibling"}).RunID
	waitServedRunDeliveryQuiescence(t, deliveries, siblingID)
	siblingTimer := readDriftFixtureTimer(t, readback, siblingID)
	if landing := pauseServedLandingForCreation(t, endpoint, oldBundle, "."); landing != siblingID {
		t.Fatal("publication did not target the deployment's live landing")
	}
	heldID := seedServedRunCreatingEvent(t, rt, "work.requested", []byte(`{"seed":true}`), "drift-held").RunID
	waitServedRunDeliveryQuiescence(t, deliveries, heldID)
	heldTimer := readDriftFixtureTimer(t, readback, heldID)
	requireServedRunStatus(t, endpoint, heldID, "live")
	if heldID == siblingID {
		t.Fatal("fixture did not create an independent same-source sibling")
	}
	history := storetest.ObserveEntityMutationHistory(t, t.Context(), selected, heldID)
	ctx := servedRuntimeProofAuthorActivityContext(t, rt, oldBundle)
	if err := storetest.CorruptRegistryVerdict(ctx, selected, heldID, heldTimer.EntityID, "drift-witness"); err != nil {
		t.Fatal(err)
	}
	if code := first.stop(); code != 0 {
		t.Fatalf("first serve exit: %d", code)
	}
	time.Sleep(time.Until(heldTimer.FireAt))
	opts.SourceRoot = candidate
	second, endpoint := startDriftFixtureServe(t, opts)
	defer second.stop()
	if servedTestProcessRuntime(t, second).Options.SourceArtifactFact.BundleHash() == oldBundle {
		t.Fatal("fixture did not admit a different source")
	}
	if !strings.Contains(second.outputString(), "error: run "+heldID+" held: "+mutationlog.StartupHoldReason) || strings.Contains(second.outputString(), "error: run "+siblingID+" held") {
		t.Fatal("boot did not name exactly the held run")
	}
	assertHeldRunStatus(t, endpoint, heldID, oldBundle)
	var sibling struct{ Run operatorread.RunHeader }
	requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": siblingID}, &sibling)
	if sibling.Run.BundleHash != oldBundle || sibling.Run.Status != "paused" {
		t.Fatalf("boot did not preserve the healthy paused sibling's source: %+v", sibling.Run)
	}
	params := map[string]any{"run_id": heldID, "idempotency_key": "continue-held"}
	if result := requestServedJSONRPC(t, endpoint, "run.continue", params); result.Error == nil {
		t.Fatal("held continue was admitted")
	}
	assertHeldRunStatus(t, endpoint, heldID, oldBundle)
	if got := servedClockEvents(t, endpoint, siblingID, siblingTimer.EventType); len(got) != 0 {
		t.Fatal("healthy timer published before the joined restart and continue")
	}
	requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": siblingID, "idempotency_key": "continue-healthy-sibling"})
	waitDriftFixtureTimer(t, endpoint, siblingID, siblingTimer.EventType)
	if after := storetest.ObserveEntityMutationHistory(t, t.Context(), selected, heldID); len(history) == 0 || !reflect.DeepEqual(history, after) {
		t.Fatal("restart or refused continue changed held mutation history")
	}
	if after := readDriftFixtureTimer(t, readback, heldID); !reflect.DeepEqual(heldTimer, after) || len(servedClockEvents(t, endpoint, heldID, heldTimer.EventType)) != 0 {
		t.Fatal("due held timer changed or published")
	}
	requireServedOKJSONRPC(t, endpoint, "run.stop", map[string]any{"run_id": heldID, "idempotency_key": "stop-held"})
	requireServedRunStatus(t, endpoint, heldID, "cancelled")
	timerReader := selected.(interface {
		LoadWorkflowTimerActivation(context.Context, string) (pipeline.WorkflowTimerActivation, bool, error)
	})
	stopped, found, err := timerReader.LoadWorkflowTimerActivation(t.Context(), heldTimer.Ref.ActivationID)
	if err != nil || !found || stopped.Status != "cancelled" || len(servedClockEvents(t, endpoint, heldID, heldTimer.EventType)) != 0 {
		t.Fatalf("stop did not settle the held timer without publishing: found=%t status=%s err=%v", found, stopped.Status, err)
	}
}

func proveServeHoldsUnissuedSelectedFork(t *testing.T, backend string) {
	source := startupDriftSource(t, false)
	opts := startupDriftServeOptions(t, backend, source)
	forkOptions := captureServedForkRuntimeOptions(t)
	var selected *selectedStoreOwner
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		selected = owner
		return previous(owner)
	}
	t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
	first, endpoint := startDriftFixtureServe(t, opts)
	rt := servedTestProcessRuntime(t, first)
	hash := rt.Options.SourceArtifactFact.BundleHash()
	reader := selected.RuntimeDeps().EventStore.(lifecycleGateRestartReadback)
	parent := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "work.requested", "bundle_hash": hash, "payload": map[string]any{"seed": true}, "idempotency_key": "selected-parent"})
	waitServedRunDeliveryQuiescence(t, selected.RuntimeDeps().DeliveryStore.SummarizeRun, parent.RunID)
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": parent.RunID})
	point := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "work.requested", "run_id": parent.RunID, "payload": map[string]any{"seed": false}, "idempotency_key": "selected-frontier"})
	waitServedEventPublishedLog(t, endpoint, parent.RunID, point.EventID)
	ctx := servedRuntimeProofAuthorActivityContext(t, rt, hash)
	root, found, err := correlation.RootAdmissionFromContext(ctx)
	if !found || err != nil {
		t.Fatalf("selected fixture lost its admitted source: %v", err)
	}
	owner, ok := selected.RunFork()
	if !ok {
		t.Fatal("selected fixture lost native fork owner")
	}
	selection := runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeSelectedContracts}
	operation := &runfork.ForkOperationRequest{
		OperationID: uuid.NewString(), Actor: "startup-drift-proof", IdempotencyKey: "unissued-drift-child",
		TransportHash: "startup-drift-proof", SourceRunID: parent.RunID, ForkEventID: point.EventID,
		TargetBundleHash: hash, TargetRootReference: root.Reference(), ContractSelection: selection,
	}
	prepared, err := owner.Prepare(ctx, runforkexecution.SelectedContractExecutionRequest{
		SourceRunID: parent.RunID, At: point.EventID, ExpectedBundleHash: hash, ContractSelection: selection,
		ForkOperation: operation, AgentRuntime: *forkOptions,
		SourceLoader: runforkexecution.SourceArtifactSelectedContractSourceLoader{RepoRoot: repoRootForTest(), Store: selected.SourceArtifactStore()},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	request, err := prepared.MaterializationRequest()
	if err != nil {
		t.Fatal(err)
	}
	materializer := owner.Availability().(runforkexecution.SelectedContractForkLifecycle)
	child, err := materializer.MaterializeRunForkForSelectedContractExecution(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	entity := readLifecycleGateRestartEvidence(t, reader, child.ForkRunID).Instance.EntityID
	if err := storetest.CorruptRegistryVerdict(ctx, selected.RuntimeDeps().EventStore, child.ForkRunID, entity, "drift-selected-witness"); err != nil {
		t.Fatal(err)
	}
	history := storetest.ObserveEntityMutationHistory(t, ctx, selected.RuntimeDeps().EventStore, child.ForkRunID)
	assertUnissued := func() {
		t.Helper()
		executions, err := issue642ReadFutureExecutions(t.Context(), selected.RuntimeDeps().EventStore, child.ForkRunID)
		if err != nil || len(executions) != 0 {
			t.Fatalf("unissued child gained an execution: %d err=%v", len(executions), err)
		}
	}
	assertUnissued()
	if code := first.stop(); code != 0 {
		t.Fatalf("selected setup serve exit: %d", code)
	}
	for boot := range 2 {
		p, endpoint := startDriftFixtureServe(t, opts)
		if !strings.Contains(p.outputString(), "error: run "+child.ForkRunID+" held: "+mutationlog.StartupHoldReason) {
			t.Fatal("boot did not hold the drifted selected child")
		}
		assertHeldRunStatus(t, endpoint, child.ForkRunID, hash)
		assertUnissued()
		if after := storetest.ObserveEntityMutationHistory(t, t.Context(), selected.RuntimeDeps().EventStore, child.ForkRunID); !reflect.DeepEqual(history, after) {
			t.Fatal("the selected child ran on restart")
		}
		if boot == 1 {
			requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": parent.RunID})
			waitServedRunDeliveryQuiescence(t, selected.RuntimeDeps().DeliveryStore.SummarizeRun, parent.RunID)
			requireServedRunStatus(t, endpoint, parent.RunID, "live")
			requireServedOKJSONRPC(t, endpoint, "run.stop", map[string]any{"run_id": child.ForkRunID})
			requireServedRunStatus(t, endpoint, child.ForkRunID, "cancelled")
			assertUnissued()
		}
		if code := p.stop(); code != 0 {
			t.Fatalf("selected held serve exit: %d", code)
		}
	}
}

func proveServeHoldsHandedOffStandingFork(t *testing.T, backend string) {
	root := startupDriftSource(t, true)
	replaceDriftFixtureSource(t, root, "schema.yaml", "  - work.requested\n", "  - work.requested\n  - inbound.telegram.raw\n  - account.assigned\n")
	replaceDriftFixtureSource(t, root, "state.yaml", "verdict: text\n", "verdict: text\noperator_account: text\n")
	replaceDriftFixtureSource(t, root, "events.yaml", "work.requested:\n", "account.assigned:\n  operator_account: text\nwork.requested:\n")
	replaceDriftFixtureSource(t, root, "nodes.yaml", "requester:\n", "account:\n  account.assigned:\n    data_accumulation:\n      writes: [{target_field: operator_account, value: payload.operator_account}]\nrequester:\n")
	opts := startupDriftServeOptions(t, backend, root)
	var selected any
	var readback lifecycleGateRestartReadback
	var deliveries servedRunDeliveryReader
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) {
		selected = p.deps.EventStore
		readback = p.deps.EventStore.(lifecycleGateRestartReadback)
		deliveries = p.deps.DeliveryStore.SummarizeRun
	})
	first, endpoint := startDriftFixtureServe(t, opts)
	rt := servedTestProcessRuntime(t, first)
	hash := rt.Options.SourceArtifactFact.BundleHash()
	if targets, err := rt.PlanStandingTargets(); err != nil || len(targets) != 1 || targets[0].FlowPath != "." {
		t.Fatalf("fixture did not prepare a standing root: %d targets err=%v", len(targets), err)
	}
	source := requireSingleServedStandingRun(t, endpoint, hash, ".")
	child := requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{
		"source_run_id": source.RunID, "bundle_hash": hash, "idempotency_key": "drift-handed-off-fork",
	}).ForkRunID
	if state, err := storetest.ReadSelectedExecutionStorage(t.Context(), selected, child); err != nil || state.State != "closed" || state.RunStatus != "live" {
		t.Fatalf("fixture did not finish the exact standing handoff: %+v err=%v", state, err)
	}
	publish := func(endpoint, runID string) {
		t.Helper()
		requireServedEventPublishRPCResult(t, endpoint, map[string]any{
			"event_name": "work.requested", "run_id": runID, "payload": map[string]any{"seed": true}, "idempotency_key": "seed-" + runID,
		})
		waitServedRunDeliveryQuiescence(t, deliveries, runID)
	}
	publish(endpoint, child)
	timer := readDriftFixtureTimer(t, readback, child)
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": child})
	landing, found, err := selected.(runlifecycle.LandingRunReader).LoadLandingRun(t.Context(), runlifecycle.LiveRunScope{FlowPath: "."})
	if err != nil || !found || landing.RunID != child || landing.State != runlifecycle.StatePaused || landing.Source.BundleHash() != hash {
		t.Fatalf("fixture is not the exact paused same-source landing: %+v found=%t err=%v", landing, found, err)
	}
	ctx := servedRuntimeProofAuthorActivityContext(t, rt, hash)
	if err := storetest.CorruptRegistryVerdict(ctx, selected, child, timer.EntityID, "drift-handed-off-witness"); err != nil {
		t.Fatal(err)
	}
	history := storetest.ObserveEntityMutationHistory(t, ctx, selected, child)
	if code := first.stop(); code != 0 {
		t.Fatalf("setup serve exit: %d", code)
	}
	contexts := make(chan *runtime.RuntimeContextManager, 1)
	opts.TestRuntimeContextsReadyHook = func(manager *runtime.RuntimeContextManager) { contexts <- manager }
	second, endpoint := startDriftFixtureServe(t, opts)
	defer second.stop()
	assertHeldRunStatus(t, endpoint, child, hash)
	loaded, ok := (<-contexts).LookupBundleHash(hash)
	if !ok {
		t.Fatal("restart did not publish the same source")
	}
	for _, activation := range loaded.StandingActivations {
		if activation.RunID == child {
			t.Fatalf("held fork was published for standing activation: %+v", activation)
		}
	}
	requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": source.RunID})
	publish(endpoint, source.RunID)
	requireServedRunStatus(t, endpoint, source.RunID, "live")
	requireServedRunStatus(t, endpoint, child, "paused")
	if after := readDriftFixtureTimer(t, readback, child); !reflect.DeepEqual(timer, after) ||
		len(servedClockEvents(t, endpoint, child, timer.EventType)) != 0 ||
		!reflect.DeepEqual(history, storetest.ObserveEntityMutationHistory(t, t.Context(), selected, child)) {
		t.Fatal("startup or healthy work changed the held fork's timer or history")
	}
}

func startupDriftSource(t *testing.T, timers bool) string {
	t.Helper()
	root := canonicalrouting.CopyLifecycleEmitter(t, canonicalrouting.LifecycleGateSharedEvent)
	replaceDriftFixtureSource(t, root, "state.yaml", "result: text\n", "result: text\nverdict: text\n")
	replaceDriftFixtureSource(t, root, "nodes.yaml", "    advances_to: review\n", "    data_accumulation:\n      writes:\n        - target_field: verdict\n          value: '\"pending\"'\n    advances_to: review\n")
	if timers {
		replaceDriftFixtureSource(t, root, "schema.yaml", "  review:\n", "  review:\n    timers:\n      - {after: 8s, advances_to: done}\n")
	}
	return root
}

func startupDriftServeOptions(t *testing.T, backend, source string) cliapp.ServeOptions {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	configureStandingLifecycleCredentials(t)
	configPath := writeStoreBackendRuntimeConfig(t, "sqlite", filepath.Join(t.TempDir(), "drift.sqlite"))
	if backend == "postgres" {
		setPostgresEnvFromDSN(t, testutil.StartEmptyPostgresDSN(t))
		configPath = os.Getenv("SWARM_CONFIG")
		replaceDriftFixtureSource(t, filepath.Dir(configPath), filepath.Base(configPath), "runtime: {}\n", "runtime:\n  recovery_on_startup: true\n")
	} else {
		setServeRuntimeRecovery(t, configPath, false, true)
	}
	return cliapp.ServeOptions{SourceRoot: source, ConfigPath: configPath, SwarmDir: t.TempDir(), SwarmDirSet: true,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", SelfCheck: true, Verbose: true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig()}
}

func startDriftFixtureServe(t *testing.T, opts cliapp.ServeOptions) (*serveRuntimeTestProcess, string) {
	t.Helper()
	p := startServeRuntimeTestProcess(t, opts)
	p.waitForReadyLine()
	return p, "http://" + serveRuntimeAPIListenerFromOutput(t, p.outputString()) + "/v1/rpc"
}

func readDriftFixtureTimer(t *testing.T, reader lifecycleGateRestartReadback, id string) pipeline.WorkflowTimerActivation {
	t.Helper()
	timers, err := reader.ListWorkflowTimerActivations(t.Context(), id, "", true)
	if err != nil || len(timers) != 1 {
		t.Fatalf("expected one active workflow timer for %s: got %d err=%v", id, len(timers), err)
	}
	return timers[0]
}

func waitDriftFixtureTimer(t *testing.T, endpoint, runID, event string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if got := servedClockEvents(t, endpoint, runID, event); len(got) == 1 {
			return
		} else if len(got) > 1 || time.Now().After(deadline) {
			t.Fatalf("healthy peer did not publish exactly one workflow timer event: got %d", len(got))
		}
	}
}

func replaceDriftFixtureSource(t *testing.T, root, file, old, next string) {
	t.Helper()
	path := filepath.Join(root, file)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(body), old) != 1 {
		t.Fatalf("fixture source span is not unique in %s", file)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(body), old, next, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertHeldRunStatus(t *testing.T, endpoint, runID, bundle string) {
	t.Helper()
	var read struct {
		Run            operatorread.RunHeader
		Readiness      *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
		BlockingReason string                     `json:"blocking_reason"`
	}
	params := map[string]any{"run_id": runID}
	requireServedJSONRPCResult(t, endpoint, "run.get", params, &read)
	if read.Run.RunID != runID || read.Run.BundleHash != bundle || read.Run.Status != "paused" || read.Readiness == nil || read.Readiness.Ready || read.Readiness.Reason != mutationlog.StartupHoldReason {
		t.Fatalf("held read lost exact run, source or reason: %+v", read)
	}
	requireServedJSONRPCResult(t, endpoint, "run.diagnose", params, &read)
	if read.BlockingReason != mutationlog.StartupHoldReason {
		t.Fatalf("held status did not show drift: %+v", read)
	}
}
