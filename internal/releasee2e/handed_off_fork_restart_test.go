package releasee2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type handedOffRestartEvent struct {
	RunID      string `json:"run_id"`
	Deliveries []struct {
		DeliveryID string     `json:"delivery_id"`
		Status     string     `json:"status"`
		StartedAt  *time.Time `json:"started_at"`
		RetryCount int        `json:"retry_count"`
		Terminal   bool       `json:"terminal"`
	} `json:"deliveries"`
}

type handedOffRestartCut struct {
	name, source               string
	paused, queued, kill, peer bool
}

func TestHandedOffForkStandingRestartBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []handedOffRestartCut{
			{name: "live"},
			{name: "live_waiting_kill", queued: true, kill: true},
			{name: "paused_empty", paused: true},
			{name: "paused_waiting", paused: true, queued: true},
			{name: "paused_beside_live", paused: true, queued: true, peer: true},
			{name: "paused_open_call_kill", paused: true, queued: true, kill: true},
			{name: "nonstanding_live", source: "none"},
			{name: "nonstanding_paused", source: "none", paused: true},
		} {
			t.Run(backend+"/"+cut.name, func(t *testing.T) {
				proveHandedOffForkRestart(t, binary, filepath.Join(root, backend, cut.name), backend, cut)
			})
		}
	}
}

func proveHandedOffForkRestart(t *testing.T, binary, root, backend string, cut handedOffRestartCut) {
	t.Helper()
	const secret = "handed-off-restart-ingress"
	entered, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	modelURL, modelRequests := startHandedOffRestartModel(t, func() {
		close(entered)
		<-release
	})
	store := goldenSQLiteStore(root)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, root, backend, store, modelURL, secret, cut)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	start := func() *releaseServeProcess {
		p := startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve did not reach readiness: %v", err)
		}
		return p
	}
	p := start()
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	source := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "")
	fork := func(key string) string {
		var result struct {
			RunID string `json:"fork_run_id"`
		}
		params := map[string]any{"source_run_id": source.RunID, "bundle_hash": bundle, "idempotency_key": key}
		if err := p.rpc.call(ctx, "run.fork", params, &result); err != nil || result.RunID == "" {
			t.Fatalf("fork %s: %+v err=%v\n%s", key, result, err, p.output.String())
		}
		waitForFullLifecycleRunStatus(t, p.rpc, result.RunID, "live")
		return result.RunID
	}
	child := fork("first-fork")
	var heldEvent, heldDelivery string
	if cut.kill {
		heldEvent = publishRestartFixtureEvent(t, ctx, p, bundle, child, "task.requested", "held-call")
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("model call did not enter before the kill")
		}
		var event handedOffRestartEvent
		if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": heldEvent}, &event); err != nil ||
			event.RunID != child || len(event.Deliveries) != 1 || event.Deliveries[0].Status != "in_progress" ||
			event.Deliveries[0].DeliveryID == "" || event.Deliveries[0].RetryCount != 0 {
			t.Fatalf("model call did not hold the exact first delivery: %+v err=%v", event, err)
		}
		heldDelivery = event.Deliveries[0].DeliveryID
	}
	wantStatus, waiting, peer := "live", "", ""
	if cut.paused {
		pauseFullLifecycleRun(t, p.rpc, child)
		wantStatus = "paused"
	}
	if cut.queued {
		if cut.kill && !cut.paused {
			waiting = publishRestartFixtureEvent(t, ctx, p, bundle, child, "task.requested", "queued-live-before-restart")
		} else {
			waiting = sendHandedOffRestartMessage(t, ctx, p, secret, child, "queued-before-restart")
		}
	}
	if cut.peer {
		peer = fork("live-peer")
	}
	var deliveryID string
	if waiting != "" {
		deliveryID = requireRestartMessageParked(t, ctx, p, child, waiting)
	}
	if cut.kill {
		if err := p.killAndWait(10 * time.Second); err != nil || p.waitError() == nil {
			t.Fatalf("kill exact serve process: stop=%v process=%v", err, p.waitError())
		}
		finish()
	} else if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatalf("normal stop of first process: %v", err)
	}
	for boot := 1; boot <= 2; boot++ {
		p = start()
		waitForFullLifecycleRunStatus(t, p.rpc, child, wantStatus)
		if peer != "" {
			waitForFullLifecycleRunStatus(t, p.rpc, peer, "live")
			var result any
			if err := p.rpc.call(ctx, "run.continue", map[string]any{"run_id": child}, &result); err == nil || !strings.Contains(err.Error(), "RUN_FLOW_ALREADY_LIVE") {
				t.Fatalf("Continue did not preserve the live replacement: %+v err=%v", result, err)
			}
		}
		if waiting != "" && cut.paused && requireRestartMessageParked(t, ctx, p, child, waiting) != deliveryID {
			t.Fatal("startup replaced the exact queued delivery")
		}
		if cut.kill && cut.paused && modelRequests("") != 1 {
			t.Fatal("startup executed a paused provider turn")
		}
		if boot == 1 {
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatalf("normal stop after first restart: %v", err)
			}
		}
	}
	if peer != "" {
		pauseFullLifecycleRun(t, p.rpc, peer)
	}
	if cut.paused {
		continueFullLifecycleRun(t, p.rpc, child)
	}
	if cut.source == "" {
		if cut.kill && !cut.paused {
			requireRestartAgentAnswer(t, ctx, p, modelRequests, child, waiting, deliveryID, "queued-live-before-restart", 1)
			waiting, deliveryID = "", ""
		}
		if waiting == "" {
			waiting = sendHandedOffRestartMessage(t, ctx, p, secret, child, "accepted-after-restart")
		}
		requireHandedOffRestartAnswer(t, ctx, p, child, waiting, deliveryID)
	}
	if cut.kill && cut.paused {
		requireRestartAgentAnswer(t, ctx, p, modelRequests, child, heldEvent, heldDelivery, "held-call", 2)
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
	if cut.paused {
		p = start()
		waitForFullLifecycleRunStatus(t, p.rpc, child, "live")
		if waiting != "" {
			requireHandedOffRestartAnswer(t, ctx, p, child, waiting, deliveryID)
		}
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
	}
}

func handedOffRestartSpec(t *testing.T, binary, root, backend string, store goldenStoreSelection, modelURL, secret string, cut handedOffRestartCut) releaseProcessSpec {
	t.Helper()
	source := filepath.Join(root, "ingress")
	writeReleaseFile(t, filepath.Join(source, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	if cut.source == "" {
		writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: []\ninputs: [task.requested, inbound.simple.raw]\noutputs: [inbound.simple.raw, proof.answered]\n")
		writeReleaseFile(t, filepath.Join(source, "events.yaml"), "task.requested:\n  note: text\nproof.answered:\n")
		writeReleaseFile(t, filepath.Join(source, "nodes.yaml"), "observer:\n  inbound.simple.raw:\n    emit: {event: proof.answered}\n")
		writeReleaseFile(t, filepath.Join(source, "simple/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeReleaseFile(t, filepath.Join(source, "simple/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
	} else {
		writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages: []\ninputs: [poll.tick]\noutputs: [poll.tick]\n")
		writeReleaseFile(t, filepath.Join(source, "events.yaml"), "poll.tick:\n")
	}
	if cut.kill {
		writeReleaseFile(t, filepath.Join(source, "agents.yaml"), "worker:\n  role: worker\n  intent: prompts/worker.md\n  model: regular\n  subscriptions: [task.requested]\n")
		writeReleaseFile(t, filepath.Join(source, "prompts/worker.md"), "Finish the test task.\n")
	}
	config, token := filepath.Join(root, "swarm.yaml"), filepath.Join(root, "api-token")
	writeReleaseFile(t, config, fmt.Sprintf("runtime:\n  recovery_on_startup: true\nworkspace:\n  backend: host\nllm:\n  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", modelURL+"/v1")+store.configYAML)
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	env := append(goldenProcessEnv(t, root, store.passwordEnv, 0), "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credential.json"))
	for key, value := range map[string]string{"simple.webhook_signing_secret": secret, "OPENAI_COMPATIBLE_API_KEY": "restart-model-key"} {
		if result := runReleaseCommand(t, 30*time.Second, root, env, value+"\n", binary, "--config", config, "secrets", "set", key, "--stdin"); result.err != nil {
			t.Fatalf("set fixture secret: %v\n%s", result.err, result.output)
		}
	}
	return releaseProcessSpec{BinaryPath: binary, WorkingDir: root, ConfigPath: config, Source: source, Store: backend, Env: env, DefaultExecutionSelection: true, TokenFile: token, Token: goldenAPIToken, ShutdownGrace: goldenShutdownGrace}
}

func publishRestartFixtureEvent(t *testing.T, ctx context.Context, p *releaseServeProcess, bundle, runID, name, key string) string {
	t.Helper()
	var result struct {
		EventID string `json:"event_id"`
	}
	if err := p.rpc.call(ctx, "event.publish", map[string]any{"bundle_hash": bundle, "run_id": runID, "event_name": name, "payload": map[string]any{"note": key}, "idempotency_key": key}, &result); err != nil || result.EventID == "" {
		t.Fatalf("publish %s: %+v err=%v", name, result, err)
	}
	return result.EventID
}

func sendHandedOffRestartMessage(t *testing.T, ctx context.Context, p *releaseServeProcess, secret, runID, key string) string {
	t.Helper()
	body := fmt.Sprintf(`{"delivery_id":%q,"note":"restart fixture"}`, key)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.apiBase+"/webhooks/ingress/simple", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(body))
	req.Header.Set("X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var event struct {
		RunID string   `json:"run_id"`
		IDs   []string `json:"event_ids"`
	}
	if err := json.NewDecoder(response.Body).Decode(&event); err != nil || response.StatusCode != http.StatusAccepted || event.RunID != runID || len(event.IDs) != 1 {
		t.Fatalf("waiting message acknowledgment: status=%d receipt=%+v err=%v", response.StatusCode, event, err)
	}
	return event.IDs[0]
}

func requireRestartMessageParked(t *testing.T, ctx context.Context, p *releaseServeProcess, runID, eventID string) string {
	t.Helper()
	var event handedOffRestartEvent
	if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil || event.RunID != runID || len(event.Deliveries) != 1 ||
		event.Deliveries[0].Status != "pending" || event.Deliveries[0].StartedAt != nil || event.Deliveries[0].DeliveryID == "" {
		t.Fatalf("queued message did not stay unstarted in the exact fork: %+v err=%v", event, err)
	}
	return event.Deliveries[0].DeliveryID
}

func requireHandedOffRestartAnswer(t *testing.T, ctx context.Context, p *releaseServeProcess, runID, eventID, deliveryID string) {
	t.Helper()
	var last handedOffRestartEvent
	answers := 0
	if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		var event handedOffRestartEvent
		if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			return false, err
		}
		if event.RunID != runID || len(event.Deliveries) != 1 {
			return false, fmt.Errorf("message changed run or receiver: %+v", event)
		}
		delivery := event.Deliveries[0]
		last = event
		if (deliveryID != "" && delivery.DeliveryID != deliveryID) || delivery.RetryCount != 0 || (delivery.Terminal && delivery.Status != "delivered") {
			return false, fmt.Errorf("message did not keep its exact successful delivery: %+v", delivery)
		}
		events, err := listFullLifecycleEvents(ctx, p.rpc, runID)
		answers = 0
		for _, row := range events {
			if row.EventName == "proof.answered" {
				answers++
			}
		}
		if answers > 1 {
			return false, fmt.Errorf("message answered %d times", answers)
		}
		return delivery.Status == "delivered" && answers == 1, err
	}); err != nil {
		t.Fatalf("wait for exactly one answer in the restored fork: %v; delivery=%+v answers=%d\n%s", err, last.Deliveries, answers, p.output.String())
	}
}

func requireRestartAgentAnswer(t *testing.T, ctx context.Context, p *releaseServeProcess, modelRequests func(string) int, runID, eventID, deliveryID, marker string, wantCalls int) {
	t.Helper()
	if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		var event handedOffRestartEvent
		if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			return false, err
		}
		if event.RunID != runID || len(event.Deliveries) != 1 || (deliveryID != "" && event.Deliveries[0].DeliveryID != deliveryID) {
			return false, fmt.Errorf("restart lost exact waiting agent delivery: %+v", event)
		}
		delivery := event.Deliveries[0]
		if delivery.RetryCount > wantCalls-1 || (delivery.Terminal && (delivery.Status != "delivered" || delivery.RetryCount != wantCalls-1)) {
			return false, fmt.Errorf("waiting agent delivery did not settle once: %+v", delivery)
		}
		if delivery.Status != "delivered" {
			return false, nil
		}
		if calls := modelRequests(marker); calls != wantCalls {
			return false, fmt.Errorf("agent input %q reached the model %d times, want %d", marker, calls, wantCalls)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// A paused fork moves to changed files at a start, and its waiting messages go
// with it. A fork beside the live run of its flow keeps its files and messages.
func TestPausedForkChangedFilesBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, killed := range []bool{true, false} {
			name := map[bool]string{true: "two changes after a kill", false: "a fork of a fork"}[killed]
			t.Run(backend+"/"+name, func(t *testing.T) {
				provePausedForkChangedFiles(t, binary, filepath.Join(root, backend, fmt.Sprint(killed)), backend, killed)
			})
		}
	}
}

func provePausedForkChangedFiles(t *testing.T, binary, root, backend string, killed bool) {
	modelURL, modelRequests := startHandedOffRestartModel(t, func() {})
	store := goldenSQLiteStore(root)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, root, backend, store, modelURL, "unused", handedOffRestartCut{kill: true})
	writeReleaseFile(t, filepath.Join(spec.Source, "schema.yaml"), "stages: []\ninputs: [task.requested, note.left]\noutputs: [proof.answered]\n")
	writeReleaseFile(t, filepath.Join(spec.Source, "events.yaml"), "task.requested: {note: text}\nnote.left: {note: text}\nproof.answered:\n")
	writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "observer:\n  note.left:\n    emit: {event: proof.answered}\n")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	p := startReleaseServe(t, spec)
	ready := func() {
		t.Helper()
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve did not reach readiness: %v\n%s", err, p.output.String())
		}
	}
	stop := func() {
		t.Helper()
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatalf("stop: %v\n%s", err, p.output.String())
		}
	}
	ready()
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	fork := func(source string) string {
		t.Helper()
		var result struct {
			RunID string `json:"fork_run_id"`
		}
		// A busy machine can take longer than one call; the same key asks for the same fork.
		var last error
		if err := pollReleaseCondition(ctx, 100*time.Millisecond, func() (bool, error) {
			last = p.rpc.call(ctx, "run.fork", map[string]any{"source_run_id": source, "bundle_hash": bundle, "idempotency_key": "fork-" + source}, &result)
			return last == nil && result.RunID != "", nil
		}); err != nil {
			t.Fatalf("fork %s: %v, last %v\n%s", source, err, last, p.output.String())
		}
		waitForFullLifecycleRunStatus(t, p.rpc, result.RunID, "live")
		return result.RunID
	}
	pauses := 0
	pause := func(run string) {
		t.Helper()
		var last error
		if err := pollReleaseCondition(ctx, 100*time.Millisecond, func() (bool, error) {
			var paused struct{}
			pauses++
			last = p.rpc.call(ctx, "run.pause", map[string]any{"run_id": run, "idempotency_key": fmt.Sprint("pause-", pauses)}, &paused)
			return last == nil, nil
		}); err != nil {
			t.Fatalf("pause %s: %v, last %v", run, err, last)
		}
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
	}
	child := fork(waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID)
	var kept, first string
	if !killed {
		first = child
		child = fork(first)
		kept = publishRestartFixtureEvent(t, ctx, p, bundle, first, "task.requested", "kept-by-the-first-fork")
		requireRestartMessageParked(t, ctx, p, first, kept)
	}
	pause(child)
	agent := publishRestartFixtureEvent(t, ctx, p, bundle, child, "task.requested", "waiting-for-the-agent")
	agentDelivery := requireRestartMessageParked(t, ctx, p, child, agent)
	step := publishRestartFixtureEvent(t, ctx, p, bundle, child, "note.left", "waiting-for-the-step")
	stepDelivery := requireRestartMessageParked(t, ctx, p, child, step)
	prompts := []string{"Finish the revised task."}
	if killed {
		prompts = append(prompts, "Finish the task as revised twice.")
		if err := p.killAndWait(10 * time.Second); err != nil {
			t.Fatal(err)
		}
	} else {
		stop()
	}
	for i, prompt := range prompts {
		if i > 0 {
			stop()
		}
		writeReleaseFile(t, filepath.Join(spec.Source, "prompts/worker.md"), prompt+"\n")
		p = startReleaseServe(t, spec)
		ready()
		requireRestartMessageParked(t, ctx, p, child, agent)
		requireRestartMessageParked(t, ctx, p, child, step)
	}
	continueFullLifecycleRun(t, p.rpc, child)
	requireHandedOffRestartAnswer(t, ctx, p, child, step, stepDelivery)
	requireRestartAgentAnswer(t, ctx, p, modelRequests, child, agent, agentDelivery, "waiting-for-the-agent", 1)
	if modelRequests(prompts[len(prompts)-1]) == 0 {
		t.Error("the fork answered with a prompt from before the change")
	}
	if !killed {
		requireRestartMessageParked(t, ctx, p, first, kept)
		pause(child)
		revised := modelRequests(prompts[0])
		continueFullLifecycleRun(t, p.rpc, first)
		requireRestartAgentAnswer(t, ctx, p, modelRequests, first, kept, "", "kept-by-the-first-fork", 1)
		if original, now := modelRequests("Finish the test task."), modelRequests(prompts[0]); original != 1 || now != revised {
			t.Errorf("the first fork didn't keep its files: %d requests with its prompt, %d more with the changed one", original, now-revised)
		}
	}
	stop()
}
