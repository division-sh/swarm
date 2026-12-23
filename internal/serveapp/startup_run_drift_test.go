package serveapp

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestServeHoldsDriftedRunBeforeUpgradeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) { proveServeHoldsDriftedRun(t, backend) })
	}
}

func proveServeHoldsDriftedRun(t *testing.T, backend string) {
	configureStandingLifecycleCredentials(t)
	source := canonicalrouting.CopyLifecycleEmitter(t, canonicalrouting.LifecycleGateSharedEvent)
	candidate := canonicalrouting.CopyLifecycleEmitter(t, canonicalrouting.LifecycleGateSharedEvent)
	for _, root := range []string{source, candidate} {
		replaceDriftFixtureSource(t, root, "state.yaml", "result: text\n", "result: text\nverdict: text\n")
		replaceDriftFixtureSource(t, root, "nodes.yaml", "    advances_to: review\n", "    data_accumulation:\n      writes:\n        - target_field: verdict\n          value: '\"pending\"'\n    advances_to: review\n")
	}
	replaceDriftFixtureSource(t, candidate, "manifest.yaml", "version: 1.0.0", "version: 1.0.1")
	opts, start := lifecycleRestartHarness(t, backend, source)
	var selected any
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { selected = p.deps.EventStore })
	first, rt := start()
	oldBundle := rt.BundleHash
	siblingID := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"event_name": "work.requested", "bundle_hash": oldBundle, "payload": map[string]any{"seed": true}, "idempotency_key": "drift-sibling"}).RunID
	requireServedEventPublishEntityState(t, rt.DB, backend, siblingID, "", "review")
	waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, siblingID)
	if landing := pauseServedLandingForCreation(t, rt.Endpoint, oldBundle, "."); landing != siblingID {
		t.Fatal("publication did not target the deployment's live landing")
	}
	heldID := seedServedRunCreatingEvent(t, rt.Runtime, "work.requested", []byte(`{"seed":true}`), "drift-held").RunID
	entity := requireServedEventPublishEntityState(t, rt.DB, backend, heldID, "", "review")
	waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, heldID)
	requireServedRunStatus(t, rt.Endpoint, heldID, "live")
	if heldID == siblingID {
		t.Fatal("fixture did not create an independent same-source sibling")
	}
	history := storetest.ObserveEntityMutationHistory(t, t.Context(), selected, heldID)
	ctx := servedRuntimeProofAuthorActivityContext(t, rt.Runtime, rt.BundleHash)
	if err := storetest.CorruptRegistryVerdict(ctx, selected, heldID, entity, "drift-witness"); err != nil {
		t.Fatal(err)
	}
	if code := first.stop(); code != 0 {
		t.Fatalf("first serve exit: %d", code)
	}
	opts.SourceRoot = candidate
	second, rt := start()
	defer second.stop()
	if rt.BundleHash == oldBundle {
		t.Fatal("fixture did not admit a different source")
	}
	if !strings.Contains(second.outputString(), "error: run "+heldID+" held: "+mutationlog.StartupHoldReason) || strings.Contains(second.outputString(), "error: run "+siblingID+" held") {
		t.Fatal("boot did not name exactly the held run")
	}
	assertHeldRunStatus(t, rt.Endpoint, heldID, oldBundle)
	var sibling struct {
		Run       operatorread.RunHeader
		Readiness *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
	}
	requireServedJSONRPCResult(t, rt.Endpoint, "run.get", map[string]any{"run_id": siblingID}, &sibling)
	if sibling.Run.BundleHash != oldBundle || sibling.Run.Status != "paused" {
		t.Fatalf("boot did not preserve the healthy paused sibling's source: %+v", sibling.Run)
	}
	params := map[string]any{"run_id": heldID, "idempotency_key": "continue-held"}
	if result := requestServedJSONRPC(t, rt.Endpoint, "run.continue", params); result.Error == nil {
		t.Fatal("held continue was admitted")
	}
	assertHeldRunStatus(t, rt.Endpoint, heldID, oldBundle)
	if after := storetest.ObserveEntityMutationHistory(t, t.Context(), selected, heldID); len(history) == 0 || !reflect.DeepEqual(history, after) {
		t.Fatal("restart or refused continue changed held mutation history")
	}
	requireServedOKJSONRPC(t, rt.Endpoint, "run.continue", map[string]any{"run_id": siblingID, "idempotency_key": "continue-healthy-sibling"})
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		requireServedJSONRPCResult(t, rt.Endpoint, "run.get", map[string]any{"run_id": siblingID}, &sibling)
		if sibling.Readiness != nil && sibling.Readiness.Ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("healthy sibling did not become ready after continue: %+v", sibling.Readiness)
		}
	}
	requireServedOKJSONRPC(t, rt.Endpoint, "mailbox.decide", lifecycleGateDecisionParams(t, rt, siblingID, "approve"))
	requireServedEventPublishEntityState(t, rt.DB, backend, siblingID, "", "done")
	requireServedOKJSONRPC(t, rt.Endpoint, "run.stop", map[string]any{"run_id": heldID, "idempotency_key": "stop-held"})
	requireServedRunStatus(t, rt.Endpoint, heldID, "cancelled")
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
