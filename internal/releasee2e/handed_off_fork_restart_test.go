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
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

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
			{name: "paused_empty", paused: true},
			{name: "paused_waiting", paused: true, queued: true},
			{name: "paused_beside_live", paused: true, queued: true, peer: true},
			{name: "paused_open_call_kill", paused: true, queued: true, kill: true},
			{name: "clock_live", source: "clock"},
			{name: "clock_paused", source: "clock", paused: true},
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
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(req llmapi.Request) (llmapi.Reply, error) {
		if req.Number == 1 {
			close(entered)
			<-release
		}
		return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "restart fixture reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}, nil
	})
	store := goldenSQLiteStore(root)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, root, backend, store, model.URL, secret, cut)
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
		if err := p.rpc.call(ctx, "run.fork", map[string]any{"source_run_id": source.RunID, "bundle_hash": bundle, "idempotency_key": key}, &result); err != nil || result.RunID == "" {
			t.Fatalf("fork %s: %+v err=%v", key, result, err)
		}
		waitForFullLifecycleRunStatus(t, p.rpc, result.RunID, "live")
		return result.RunID
	}
	child := fork("first-fork")
	if cut.kill {
		var published struct {
			EventID string `json:"event_id"`
		}
		if err := p.rpc.call(ctx, "event.publish", map[string]any{"bundle_hash": bundle, "run_id": child, "event_name": "task.requested", "payload": map[string]any{"note": "interrupt this call"}, "idempotency_key": "held-call"}, &published); err != nil || published.EventID == "" {
			t.Fatalf("publish call fixture: %+v err=%v", published, err)
		}
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("model call did not enter before the kill")
		}
	}
	wantStatus, waiting, peer := "live", "", ""
	if cut.paused {
		pauseFullLifecycleRun(t, p.rpc, child)
		wantStatus = "paused"
	}
	var clocks []map[string]any
	if cut.source == "clock" {
		clocks = readPublicClockRun(t, p, child).ClockSchedules
		if len(clocks) != 1 || clocks[0]["activation_id"] == "" {
			t.Fatalf("clock-only fork lacks its standing schedule: %+v", clocks)
		}
	}
	if cut.queued {
		waiting = sendHandedOffRestartMessage(t, ctx, p, secret, child, "queued-before-restart")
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
		if clocks != nil && !reflect.DeepEqual(clocks, readPublicClockRun(t, p, child).ClockSchedules) {
			t.Fatal("restart changed the retained standing clock")
		}
		if peer != "" {
			waitForFullLifecycleRunStatus(t, p.rpc, peer, "live")
			var result any
			if err := p.rpc.call(ctx, "run.continue", map[string]any{"run_id": child}, &result); err == nil || !strings.Contains(err.Error(), "RUN_FLOW_ALREADY_LIVE") {
				t.Fatalf("Continue did not preserve the live replacement: %+v err=%v", result, err)
			}
		}
		if waiting != "" && requireRestartMessageParked(t, ctx, p, child, waiting) != deliveryID {
			t.Fatal("startup replaced the exact queued delivery")
		}
		if cut.kill && len(model.Requests()) != 1 {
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
		if waiting == "" {
			waiting = sendHandedOffRestartMessage(t, ctx, p, secret, child, "accepted-after-restart")
		}
		requireHandedOffRestartAnswer(t, ctx, p, child, waiting, deliveryID)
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
		writeReleaseFile(t, filepath.Join(source, "simple/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw], verify_secret: webhook_signing_secret}, cannot: [execute code]}\n")
		writeReleaseFile(t, filepath.Join(source, "simple/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
	} else {
		schema := "stages: []\ninputs: [poll.tick]\noutputs: [poll.tick]\n"
		if cut.source == "clock" {
			schema += "schedules:\n  poll: {every: 1h, emit: poll.tick}\n"
		}
		writeReleaseFile(t, filepath.Join(source, "schema.yaml"), schema)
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
	var event operatorread.OperatorEventFull
	if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil || event.RunID != runID || len(event.Deliveries) != 1 ||
		event.Deliveries[0].Status != "pending" || event.Deliveries[0].StartedAt != nil || event.Deliveries[0].DeliveryID == "" {
		t.Fatalf("queued message did not stay unstarted in the exact fork: %+v err=%v", event, err)
	}
	return event.Deliveries[0].DeliveryID
}

func requireHandedOffRestartAnswer(t *testing.T, ctx context.Context, p *releaseServeProcess, runID, eventID, deliveryID string) {
	t.Helper()
	if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		var event operatorread.OperatorEventFull
		if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			return false, err
		}
		if event.RunID != runID || len(event.Deliveries) != 1 {
			return false, fmt.Errorf("message changed run or receiver: %+v", event)
		}
		delivery := event.Deliveries[0]
		if (deliveryID != "" && delivery.DeliveryID != deliveryID) || delivery.RetryCount != 0 || (delivery.Terminal && delivery.Status != "delivered") {
			return false, fmt.Errorf("message did not keep its exact successful delivery: %+v", delivery)
		}
		events, err := listFullLifecycleEvents(ctx, p.rpc, runID)
		answers := 0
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
		t.Fatalf("wait for exactly one answer in the restored fork: %v", err)
	}
}
