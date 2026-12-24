package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

func TestServedChangedFilesRecoversClaimedNodeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend+"/root_pending", func(t *testing.T) { proveChangedFilesClaimedNode(t, backend, "root_pending") })
		for _, change := range []string{"unchanged", "prompt", "paused", "removed", "before_pass", "third_version", "after_commit", "write_error", "disabled_same", "disabled_change", "disabled_interrupted"} {
			t.Run(backend+"/"+change, func(t *testing.T) { proveChangedFilesClaimedNode(t, backend, change) })
		}
	}
}

func proveChangedFilesClaimedNode(t *testing.T, backend, change string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	root, source := t.TempDir(), canonicalrouting.CopyRootIngressServedFollowUp(t)
	if change == "root_pending" {
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "schema.yaml"), "stages: {ready: {}}\ninputs: [item.received, task.requested, side.noted]\noutputs: [proof.answered]\n")
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "events.yaml"), "item.received:\n  item_id: text\ntask.requested:\n  item_id: text\nside.noted:\nproof.answered:\n  item_id: text\n")
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "nodes.yaml"), `observer:
  item.received: {guard: true}
  task.requested:
    emit:
      event: proof.answered
      fields: {item_id: payload.item_id}
`)
	}
	disabled := strings.HasPrefix(change, "disabled_")
	if change == "after_commit" || disabled {
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "state.yaml"), "count: 0\n")
	}
	prompt := filepath.Join(source, "prompts", "guide.md")
	writeWorkflowValidationFixtureFile(t, prompt, "Before the crash.\n")
	oldHash := servedEventPublishFixtureBundleHash(t, source)
	location := filepath.Join(root, "claim.sqlite")
	var config string
	if backend == "postgres" {
		location = testutil.StartEmptyPostgresDSN(t)
		config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
		setServeRuntimeRecovery(t, config, false, true)
	} else {
		config = writeStandingMockRuntimeConfig(t, backend, location)
	}
	request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": source, "Live": true,
		"Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	env := []string{"SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request)}
	if change == "root_pending" {
		proveWaitingRootNode(t, env, root, source, backend, location, oldHash)
		return
	}
	first, claims := startUncalledAgentTurnChild(t, append(env, uncalledAgentTurnChildEnv+"="+root, startupNodeCutEventEnv+"=item.processed"))
	endpoint := first.endpoint(t) + "/v1/rpc"
	hold := func(key string) uncalledAgentClaim {
		params := map[string]any{"event_name": "item.received",
			"bundle_hash": oldHash, "payload": map[string]any{"item_id": key}, "idempotency_key": "node-restart-seed-" + key}
		if key == "other" {
			run := uuid.NewString()
			var created struct {
				RunID string `json:"run_id"`
			}
			requireServedJSONRPCResult(t, endpoint, "test.setup_entities", map[string]any{
				"run_id": run, "bundle_hash": oldHash, "idempotency_key": "other-run",
				"entities": []any{map[string]any{"alias": "subject", "entity_id": run, "entity_type": "state", "current_state": "new", "fields": map[string]any{"count": 0}}},
			}, &created)
			if created.RunID != run {
				t.Fatal("scenario setup did not create its own run")
			}
			params["run_id"] = run
		}
		seed := requireServedEventPublishRPCResult(t, endpoint, params)
		waitProviderResumeSeedDelivery(t, endpoint, seed.EventID)
		message := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.processed", "run_id": seed.RunID,
			"source_event_id": seed.EventID, "payload": map[string]any{"item_id": "review"}, "idempotency_key": "node-restart-message-" + key})
		select {
		case claim := <-claims:
			if claim.Run != seed.RunID || claim.Event != message.EventID || claim.Version != 1 || claim.Delivery == "" {
				t.Fatalf("unexpected first claim: %+v", claim)
			}
			return claim
		case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
			t.Fatalf("node did not reach its first claim: %s", first.output.String())
			return uncalledAgentClaim{}
		}
	}
	claim := hold("seed")
	var other uncalledAgentClaim
	if change == "after_commit" || disabled {
		other = hold("other")
		if other.Run == claim.Run {
			t.Fatal("expected independent runs")
		}
		if other.Run < claim.Run {
			claim, other = other, claim
		}
	}
	interrupted := change == "before_pass" || change == "third_version" || change == "after_commit" || change == "disabled_interrupted"
	paused := change == "paused" || (interrupted && other.Run == "")
	if paused {
		requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": claim.Run, "idempotency_key": "pause-claimed-node"})
	}
	if err := first.kill(); err != nil {
		t.Fatal(err)
	}
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	before := readChangedSourceNodePhase(t, reader, claim)
	if before.version != 1 || before.status != "in_progress" || before.closure != "open" {
		t.Fatalf("expected just the interrupted first attempt: %+v", before)
	}
	switch change {
	case "prompt", "paused", "before_pass", "third_version", "after_commit", "write_error", "disabled_change", "disabled_interrupted":
		writeWorkflowValidationFixtureFile(t, prompt, "After the crash.\n")
	case "removed":
		path := filepath.Join(source, "nodes.yaml")
		raw, err := os.ReadFile(path)
		var nodes map[string]any
		if err != nil || yaml.Unmarshal(raw, &nodes) != nil || nodes["item-observer"] == nil {
			t.Fatalf("read node fixture: %v", err)
		}
		delete(nodes, "item-observer")
		data, err := yaml.Marshal(nodes)
		if err != nil {
			t.Fatal(err)
		}
		writeWorkflowValidationFixtureFile(t, path, string(data))
	}
	newHash := servedEventPublishFixtureBundleHash(t, source)
	if (newHash == oldHash) != (change == "unchanged" || change == "disabled_same") {
		t.Fatal("fixture did not produce the expected source change")
	}
	if change == "write_error" {
		proveAdoptionWriteFailure(t, backend, location, env, claim)
		if got := readChangedSourceNodePhase(t, reader, claim); got != before {
			t.Fatalf("failed adoption did not roll back: %+v", got)
		}
	}
	if interrupted {
		kind := lifecycleprobe.DeliveryAdoptionStarted
		if change == "after_commit" {
			kind = lifecycleprobe.DeliveryAdoptionCommitted
		}
		stopped, seen := startUncalledAgentTurnChild(t, append(env, uncalledAgentTurnChildEnv+"="+root, startupAdoptionCutEnv+"="+string(kind)))
		select {
		case at := <-seen:
			if at.Run != claim.Run {
				t.Fatalf("adoption stopped at a different run: %+v", at)
			}
		case <-time.After(serveRuntimeReadyTimeout):
			t.Fatalf("restart missed the adoption boundary: %s", stopped.output.String())
		}
		address := serveRuntimeAPIListenerFromOutput(t, stopped.output.String())
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"run.continue","params":{"run_id":%q,"idempotency_key":"too-early"}}`, claim.Run)
		response, err := http.Post("http://"+address+"/v1/rpc", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("Continue was not fenced during adoption: %s", response.Status)
		}
		if err := stopped.kill(); err != nil {
			t.Fatal(err)
		}
		if got := readChangedSourceNodePhase(t, reader, claim); got != before {
			t.Fatalf("adoption launched a node on its own: %+v", got)
		}
		if change == "after_commit" {
			for _, c := range []uncalledAgentClaim{claim, other} {
				want := oldHash
				if c == claim {
					want = newHash
				}
				if got := readChangedSourceNodePhase(t, reader, c); got != before {
					t.Fatalf("partial adoption ran a node: %+v", got)
				}
				requireAdoptionStamps(t, reader, c.Run, c.Event, newHash, want, "in_progress", 1, 1)
			}
		}
		if change == "third_version" {
			writeWorkflowValidationFixtureFile(t, prompt, "A third version.\n")
			newHash = servedEventPublishFixtureBundleHash(t, source)
		}
	}
	if disabled {
		setServeRuntimeRecovery(t, config, true, false)
		denied := startServedCrashProcessBeforeReadiness(t, "TestOwnedMockLifecycleProcessEntry", env)
		select {
		case <-denied.exited:
		case <-time.After(serveRuntimeReadyTimeout):
			t.Fatal("startup with recovery disabled did not end")
		}
		if output := denied.output.String(); denied.waitError() == nil || (!strings.Contains(output, "recovery_on_startup=false") &&
			!(interrupted && strings.Contains(output, "dynamic topology startup requires recovery"))) {
			t.Fatalf("expected the disabled recovery refusal: %v\n%s", denied.waitError(), output)
		}
		want := oldHash
		if interrupted {
			want = newHash
		}
		for _, c := range []uncalledAgentClaim{claim, other} {
			requireAdoptionStamps(t, reader, c.Run, c.Event, want, oldHash, "in_progress", 1, 1)
		}
		setServeRuntimeRecovery(t, config, false, true)
	}
	second := startServedCrashProcessBeforeReadiness(t, "TestOwnedMockLifecycleProcessEntry", env)
	if change == "removed" {
		select {
		case <-second.exited:
		case <-time.After(serveRuntimeReadyTimeout):
			t.Fatal("removed recipient did not stop startup")
		}
		if output := second.output.String(); second.waitError() == nil || !strings.Contains(output, "delivery_target_removed") {
			t.Fatalf("wrong refusal for the removed node: %v\n%s", second.waitError(), output)
		}
		if got := readChangedSourceNodePhase(t, reader, claim); got != before {
			t.Fatalf("refusal changed the old claim: %+v", got)
		}
		return
	}
	endpoint = second.endpoint(t) + "/v1/rpc"
	var header struct{ Run operatorread.RunHeader }
	requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": claim.Run}, &header)
	if header.Run.BundleHash != newHash {
		t.Fatalf("successor did not bind the same run to the served files: %+v", header.Run)
	}
	if paused {
		if got := readChangedSourceNodePhase(t, reader, claim); header.Run.Status != "paused" || got != before {
			t.Fatalf("the paused delivery ran before Continue: %+v %+v", header.Run, got)
		}
		requireServedOKJSONRPC(t, endpoint, "run.continue", map[string]any{"run_id": claim.Run, "idempotency_key": "continue-claimed-node"})
	}
	for _, c := range []uncalledAgentClaim{claim, other} {
		if c.Run == "" {
			continue
		}
		waitProviderResumeSeedDelivery(t, endpoint, c.Event)
		after := readChangedSourceNodePhase(t, reader, c)
		if after.version != 2 || after.status != "delivered" || after.closure != "settled" || after.outcome != "delivered" {
			t.Fatalf("old claim was not expired and reclaimed exactly once: %+v", after)
		}
	}
}

func proveWaitingRootNode(t *testing.T, env []string, root, source, backend, location, oldHash string) {
	t.Helper()
	first, persisted := startUncalledAgentTurnChild(t, append(env, uncalledAgentTurnChildEnv+"="+root, startupNodeCutEventEnv+"=task.requested"))
	endpoint := first.endpoint(t) + "/v1/rpc"
	seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received",
		"bundle_hash": oldHash, "payload": map[string]any{"item_id": "seed"}, "idempotency_key": "seed"})
	waitProviderResumeSeedDelivery(t, endpoint, seed.EventID)
	waiting := map[string]string{}
	done := make(chan struct{}, 2)
	for _, key := range []string{"first", "second"} {
		go func() {
			defer func() { done <- struct{}{} }()
			_ = publicationCompletionHTTPMethod(t.Context(), endpoint, "event.publish", map[string]any{
				"event_name": "task.requested", "run_id": seed.RunID, "source_event_id": seed.EventID,
				"payload": map[string]any{"item_id": key}, "idempotency_key": key})
		}()
		select {
		case cut := <-persisted:
			if cut.Event == "" {
				t.Fatal("missing persisted task")
			}
			waiting[cut.Event] = key
		case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
			t.Fatal("task did not reach the persisted boundary")
		}
	}
	if err := first.kill(); err != nil {
		t.Fatal(err)
	}
	<-done
	<-done
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for id := range waiting {
		requireAdoptionStamps(t, reader, seed.RunID, id, oldHash, oldHash, "pending", 0, 1)
	}
	path := filepath.Join(source, "nodes.yaml")
	nodes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, path, string(nodes)+"  side.noted: {guard: true}\n")
	hash := servedEventPublishFixtureBundleHash(t, source)
	next := startServedCrashProcessBeforeReadiness(t, "TestOwnedMockLifecycleProcessEntry", env)
	endpoint = next.endpoint(t) + "/v1/rpc"
	for id := range waiting {
		waitProviderResumeSeedDelivery(t, endpoint, id)
		requireAdoptionStamps(t, reader, seed.RunID, id, hash, hash, "delivered", 1, 1)
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": id}, &event)
		if len(event.Deliveries) != 1 || event.Deliveries[0].RetryCount != 0 || event.Deliveries[0].SubscriberID != identitytest.RootNode(t, "observer").Key() {
			t.Fatalf("unexpected root observer delivery: %+v", event.Deliveries)
		}
	}
	var result operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": seed.RunID, "event_name": "proof.answered"}, "limit": 100}, &result)
	if len(result.Events) != 2 {
		t.Fatalf("expected exactly two answers: %+v", result.Events)
	}
	for _, event := range result.Events {
		if waiting[event.SourceEventID] == "" || event.Payload["item_id"] != waiting[event.SourceEventID] {
			t.Fatalf("wrong or duplicated root answer: %+v", event)
		}
		delete(waiting, event.SourceEventID)
	}
	if err := next.stop(); err != nil {
		t.Fatal(err)
	}
}

func proveAdoptionWriteFailure(t *testing.T, backend, location string, env []string, claim uncalledAgentClaim) {
	t.Helper()
	if err := storetest.SetAdoptionWriteFault(t.Context(), backend, location, claim.Delivery, true); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := storetest.SetAdoptionWriteFault(t.Context(), backend, location, claim.Delivery, false); err != nil {
			t.Error(err)
		}
	}()
	child := startServedCrashProcessBeforeReadiness(t, "TestOwnedMockLifecycleProcessEntry", env)
	select {
	case <-child.exited:
	case <-time.After(serveRuntimeReadyTimeout):
		t.Fatal("adoption error did not stop the server")
	}
	if out := child.output.String(); child.waitError() == nil || !strings.Contains(out, claim.Run) || !strings.Contains(out, "adoption write fault") {
		t.Fatalf("startup did not report the failed run: %v\n%s", child.waitError(), out)
	}
}

func requireAdoptionStamps(t *testing.T, reader storetest.ReleaseProcessReadOnlyInspection, run, event, runHash, deliveryHash, status string, version, count int) {
	t.Helper()
	if err := reader.InspectSnapshot(t.Context(), func(ctx context.Context) error {
		snapshot, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, reader)
		if err != nil {
			return err
		}
		runs, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["runs"])
		if err != nil {
			return err
		}
		var bundle string
		for _, row := range runs {
			id, _ := row["run_id"].Text()
			if id == run {
				bundle, _ = row["bundle_hash"].Text()
			}
		}
		if bundle != runHash {
			return fmt.Errorf("run %s bound to %s, expected %s", run, bundle, runHash)
		}
		rows, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["event_deliveries"])
		if err != nil {
			return err
		}
		found := 0
		for _, row := range rows {
			id, _ := row["event_id"].Text()
			if id != event {
				continue
			}
			owner, _ := row["run_id"].Text()
			hash, _ := row["authority_bundle_hash"].Text()
			state, _ := row["status"].Text()
			if owner != run || hash != deliveryHash || state != status || string(row["claim_version"].Value) != fmt.Sprint(version) {
				return fmt.Errorf("wrong delivery for %s: run=%s files=%s status=%s version=%s", event, owner, hash, state, row["claim_version"].Value)
			}
			found++
		}
		if found != count {
			return fmt.Errorf("event %s has %d deliveries, expected %d", event, found, count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type changedSourceNodePhase struct {
	version                  int64
	status, closure, outcome string
}

func readChangedSourceNodePhase(t *testing.T, reader storetest.ReleaseProcessReadOnlyInspection, claim uncalledAgentClaim) changedSourceNodePhase {
	t.Helper()
	var phase changedSourceNodePhase
	if err := reader.InspectSnapshot(t.Context(), func(ctx context.Context) error {
		rows, err := storetest.ReadWorkspaceInvocationPhases(ctx, reader)
		if err != nil {
			return err
		}
		for _, row := range rows.Deliveries {
			if row.DeliveryID == claim.Delivery && row.RunID == claim.Run && row.EventID == claim.Event && row.AttemptClosureKind != nil {
				phase = changedSourceNodePhase{version: row.ClaimVersion, status: row.Status, closure: *row.AttemptClosureKind}
				if row.AttemptOutcome != nil {
					phase.outcome = *row.AttemptOutcome
				}
				return nil
			}
		}
		return fmt.Errorf("exact node claim not found: %+v", claim)
	}); err != nil {
		t.Fatal(err)
	}
	return phase
}
