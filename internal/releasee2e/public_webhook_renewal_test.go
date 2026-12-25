package releasee2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/telegramapi"
)

const (
	renewedHookSecret     = "renewed-hook-secret"
	renewedTelegramSecret = "renewed-telegram-secret"
	renewedTelegramToken  = "joined-bot-token"
)

// renewedWebhooks posts to a hand-set webhook and to a registered Telegram
// account while the server renews its public address every 30 seconds. The
// server checks its own route at each renewal; posts then come without a gap
// and the answer to the check is held, so that posts are under way as it ends.
type renewedWebhooks struct {
	env      []string
	listen   string
	origin   *httptest.Server
	telegram *telegramapi.Double
	scenario *joinedRetainedScenario
	client   *http.Client

	renewals atomic.Int64
	dense    atomic.Int64
	sequence atomic.Int64
	callback string // empty: the address that is registered now
	signing  string
	atStart  int64
	stop     context.CancelFunc
	senders  sync.WaitGroup
	mu       sync.Mutex
	accepted map[string]int
	refused  []string
}

func newRenewedWebhooks(t *testing.T, base string) *renewedWebhooks {
	t.Helper()
	h := &renewedWebhooks{telegram: &telegramapi.Double{}, accepted: map[string]int{},
		listen: fmt.Sprintf("127.0.0.1:%d", freeReleaseTCPPort(t))}
	h.env = joinedTelegramTransport(t, base, h.telegram)
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: h.listen})
	h.origin = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/_swarm_probe/") {
			proxy.ServeHTTP(w, r)
			return
		}
		h.dense.Store(time.Now().Add(500 * time.Millisecond).UnixNano())
		answer := httptest.NewRecorder()
		proxy.ServeHTTP(answer, r)
		time.Sleep(100 * time.Millisecond)
		h.renewals.Add(1)
		for key, values := range answer.Header() {
			w.Header()[key] = values
		}
		w.WriteHeader(answer.Code)
		_, _ = w.Write(answer.Body.Bytes())
	}))
	t.Cleanup(h.origin.Close)
	h.client = h.origin.Client()
	h.client.Timeout = time.Minute
	appendReleaseFile(t, filepath.Join(base, "synthetic-ca.pem"),
		string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: h.origin.Certificate().Raw})))
	return h
}

func (h *renewedWebhooks) configure(t *testing.T, spec *releaseProcessSpec) {
	t.Helper()
	spec.PublicWebhookBaseURL, spec.PublicWebhookListen = h.origin.URL, h.listen
	spec.RedactValues = append(spec.RedactValues, renewedHookSecret, renewedTelegramSecret, renewedTelegramToken)
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers/telegram"), filepath.Join(spec.Source, "telegram"))
	writeReleaseFile(t, filepath.Join(spec.Source, "simple/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(spec.Source, "simple/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
	schema := filepath.Join(spec.Source, "schema.yaml")
	writeReleaseFile(t, filepath.Join(spec.Source, "policy.yaml"), `operator_account: "420079"`)
	raw, err := os.ReadFile(schema)
	if err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, schema, strings.Replace(string(raw), "inputs: [", "inputs: [inbound.simple.raw, inbound.telegram.text_message, asker.requested, ", 1))
	appendReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "webhook-reader:\n  inbound.simple.raw: {}\n  inbound.telegram.text_message: {}\n")
	appendReleaseFile(t, filepath.Join(spec.Source, "events.yaml"), "asker.requested:\n  note: text\n")
	// Its memory needs a flow with instances.
	appendReleaseFile(t, schema, "outputs: [asker.requested]\nconnect:\n  - {event: asker.requested, from: ., to: asker, resolution: select-or-create}\n")
	for name, content := range map[string]string{
		"manifest.yaml":    "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":      "instance: note\nstages: []\ninputs: [asker.requested]\n",
		"state.yaml":       "note: {type: text, indexed: true}\n",
		"prompts/asker.md": "Finish held-call-asker.\n",
		"agents.yaml": `asker:
  role: asker
  intent: prompts/asker.md
  model: held-model
  memory: true
  permissions: [ask_human]
  subscriptions: [asker.requested, human_task.approved]
`} {
		writeReleaseFile(t, filepath.Join(spec.Source, "asker", name), content)
	}
	for name, value := range map[string]string{"simple.webhook_signing_secret": renewedHookSecret,
		"telegram.webhook_signing_secret": renewedTelegramSecret, "telegram.telegram_bot_token": renewedTelegramToken} {
		if set := runReleaseCommand(t, goldenStartupTimeout, spec.WorkingDir, spec.Env, value+"\n", spec.BinaryPath, "--config", spec.ConfigPath, "secrets", "set", name, "--stdin"); set.err != nil {
			t.Fatalf("configure webhook: %v\n%s", set.err, set.output)
		}
	}
	h.scenario = &joinedRetainedScenario{t: t, binary: spec.BinaryPath, telegram: h.telegram, spec: *spec}
}

func (h *renewedWebhooks) post(ctx context.Context, provider string, during func()) (int, string) {
	return h.send(ctx, provider, 73002, "post", during)
}

// send posts one new message. Between its headers and its body it runs during.
func (h *renewedWebhooks) send(ctx context.Context, provider string, chat int, text string, during func()) (int, string) {
	id := h.sequence.Add(1) + 1000
	target, body := h.origin.URL+"/webhooks/"+filepath.Base(h.scenario.spec.Source)+"/simple", fmt.Sprintf(`{"delivery_id":"post-%d"}`, id)
	mac := hmac.New(sha256.New, []byte(renewedHookSecret))
	_, _ = mac.Write([]byte(body))
	header, value := "X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil))
	if provider == "telegram" {
		if target, value = h.callback, h.signing; target == "" {
			target, value, _ = h.telegram.Registration()
		}
		header = "X-Telegram-Bot-Api-Secret-Token"
		body = fmt.Sprintf(`{"update_id":%d,"message":{"message_id":%d,"date":%d,"text":%q,"from":{"id":%d,"is_bot":false,"first_name":"Synthetic"},"chat":{"id":%d,"type":"private"}}}`, id, id, time.Now().Unix(), text, chat, chat)
	}
	reader, writer := io.Pipe()
	go func() {
		_, _ = io.WriteString(writer, body[:1])
		if during != nil {
			during()
		}
		_, _ = io.WriteString(writer, body[1:])
		_ = writer.Close()
	}()
	defer reader.Close()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, reader)
	if err != nil {
		return 0, err.Error()
	}
	request.ContentLength = int64(len(body))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(header, value)
	response, err := h.client.Do(request)
	if err != nil {
		return 0, err.Error()
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)
	return response.StatusCode, strings.TrimSpace(string(answer))
}

func (h *renewedWebhooks) start(t *testing.T, ctx context.Context, process *releaseServeProcess) {
	t.Helper()
	h.scenario.ctx, h.scenario.process = ctx, process
	h.scenario.sendCode = func(code string) error {
		if status, body := h.send(ctx, "telegram", 73001, code, nil); status != http.StatusOK && status != http.StatusAccepted {
			return fmt.Errorf("code sent to the webhook: %d %s", status, body)
		}
		return nil
	}
	joinedRegisterTelegram(t, h.scenario)
	for _, provider := range []string{"simple", "telegram"} {
		if status, body := h.post(ctx, provider, nil); status != http.StatusAccepted {
			t.Fatalf("first post to %s: %d %s\n%s", provider, status, body, process.output.String())
		}
	}
	h.requireRefusedAfterChange(t)
	h.atStart = h.renewals.Load()
	sending, stop := context.WithCancel(ctx)
	h.stop = stop
	t.Cleanup(func() { stop(); h.senders.Wait() })
	for _, provider := range []string{"simple", "telegram"} {
		for range 4 {
			h.senders.Go(func() {
				for sending.Err() == nil {
					status, body := h.post(ctx, provider, nil)
					h.mu.Lock()
					if status == http.StatusAccepted {
						h.accepted[provider]++
					} else {
						h.refused = append(h.refused, fmt.Sprintf("%s after renewal %d: %d %s", provider, h.renewals.Load()-h.atStart, status, body))
					}
					h.mu.Unlock()
					for pause := time.Now().Add(400 * time.Millisecond); sending.Err() == nil && time.Now().Before(pause) && time.Now().UnixNano() > h.dense.Load(); {
						time.Sleep(5 * time.Millisecond)
					}
				}
			})
		}
	}
}

func (h *renewedWebhooks) requireNoneRefused(t *testing.T) {
	t.Helper()
	h.stop()
	h.senders.Wait()
	renewals := h.renewals.Load() - h.atStart
	if len(h.refused) != 0 || renewals < 3 || h.accepted["simple"] == 0 || h.accepted["telegram"] == 0 {
		t.Fatalf("posts over %d renewals: %d refused, accepted %v\n%s", renewals, len(h.refused), h.accepted, strings.Join(h.refused, "\n"))
	}
	t.Logf("posts over %d renewals: none refused, accepted %v", renewals, h.accepted)
}

// requireRefusedAfterChange withdraws the Telegram registration while a post to
// it is under way. That post and later ones are refused. A new registration
// replaces the old one, whose address stays refused.
func (h *renewedWebhooks) requireRefusedAfterChange(t *testing.T) {
	t.Helper()
	started, spec, ctx := time.Now(), h.scenario.spec, h.scenario.ctx
	h.callback, h.signing, _ = h.telegram.Registration()
	var withdrawn releaseCommandResult
	status, body := h.post(ctx, "telegram", func() {
		withdrawn = runReleaseCommand(t, goldenStartupTimeout, spec.WorkingDir, spec.Env, "", spec.BinaryPath, "--config", spec.ConfigPath,
			"channel", "logout", "telegram", "420079", "--api-server", h.scenario.process.apiBase, "--api-token-file", spec.TokenFile)
	})
	if withdrawn.err != nil {
		t.Fatalf("withdraw the registration: %v\n%s", withdrawn.err, withdrawn.output)
	}
	if status != http.StatusServiceUnavailable && status != http.StatusNotFound {
		t.Fatalf("post under way across the withdrawal: %d %s", status, body)
	}
	if status, body := h.post(ctx, "telegram", nil); status != http.StatusServiceUnavailable && status != http.StatusNotFound {
		t.Fatalf("post after the withdrawal: %d %s", status, body)
	}
	old, oldSigning := h.callback, h.signing
	h.callback, h.signing = "", ""
	joinedRegisterTelegram(t, h.scenario)
	if status, body := h.post(ctx, "telegram", nil); status != http.StatusAccepted {
		t.Fatalf("post to the new registration: %d %s", status, body)
	}
	h.callback, h.signing = old, oldSigning
	if status, body := h.post(ctx, "telegram", nil); status == http.StatusAccepted || status == http.StatusOK {
		t.Fatalf("post to the replaced registration: %d %s", status, body)
	}
	h.callback, h.signing = "", ""
	t.Logf("post under way across the withdrawal: %d, proved in %s", status, time.Since(started))
}

// requireChatAnswerSurvivesKill lets the operator approve with the button in
// Telegram and kills the server during the model call on that decision.
func (h *renewedWebhooks) requireChatAnswerSurvivesKill(t *testing.T, provider *heldModelProvider, runID string) {
	t.Helper()
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	serve := func() *releaseServeProcess {
		process := startReleaseServe(t, h.scenario.spec)
		if err := process.waitReady(ctx); err != nil {
			t.Fatal(err)
		}
		return process
	}
	process := serve()
	h.callback, h.signing = "", ""
	cards := 0
	for h.telegram.Delivery(cards) != nil {
		cards++
	}
	if err := process.rpc.call(ctx, "event.publish", map[string]any{"event_name": "asker.requested", "run_id": runID,
		"payload": map[string]any{"note": "chat"}, "idempotency_key": "chat-answer"}, new(map[string]any)); err != nil {
		t.Fatalf("publish the question: %v\n%s", err, process.output.String())
	}
	var token string
	if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
		for ; h.telegram.Delivery(cards) != nil; cards++ {
			markup, _ := h.telegram.Delivery(cards)["reply_markup"].(map[string]any)
			rows, _ := markup["inline_keyboard"].([]any)
			for _, row := range rows {
				buttons, _ := row.([]any)
				for _, button := range buttons {
					if fields, _ := button.(map[string]any); fields["text"] == "Approve" {
						token, _ = fields["callback_data"].(string)
						return token != "" && len(provider.askerCalls()) == 2, nil
					}
				}
			}
		}
		return false, nil
	}); err != nil {
		t.Fatalf("no card in the chat: %v\n%s", err, process.output.String())
	}
	target, signing, _ := h.telegram.Registration()
	id := h.sequence.Add(1) + 1000
	press, _ := json.Marshal(map[string]any{"update_id": id, "callback_query": map[string]any{"id": fmt.Sprintf("press-%d", id),
		"from": map[string]any{"id": 73001, "is_bot": false, "first_name": "Synthetic"}, "data": token,
		"message": map[string]any{"message_id": cards + 1, "chat": map[string]any{"id": 73001, "type": "private"}}}})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(string(press)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Telegram-Bot-Api-Secret-Token", signing)
	response, err := h.client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	await := func(calls int) {
		t.Helper()
		if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) { return len(provider.askerCalls()) >= calls, nil }); err != nil {
			t.Fatalf("model calls on the question %d, want %d (press: %d): %v\n%s", len(provider.askerCalls()), calls, response.StatusCode, err, process.output.String())
		}
	}
	await(3)
	if err := process.killAndWait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	process = serve()
	await(4)
	var decided string
	if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, process.rpc, runID)
		for _, event := range events {
			if strings.HasSuffix(event.EventName, "human_task.approved") {
				decided = event.EventID
			}
		}
		return decided != "", err
	}); err != nil {
		t.Fatal(err)
	}
	delivery, calls := waitModelCallDelivery(t, ctx, process, decided), provider.askerCalls()
	if delivery.Status != "delivered" || len(calls) != 4 || calls[3] != calls[2] || !strings.Contains(calls[3], "human_task.approved") {
		t.Fatalf("decision given in the chat ended as %s %s after %d model calls, repeated unchanged: %t", delivery.Status, delivery.ReasonCode, len(calls), calls[len(calls)-1] == calls[2])
	}
	if err := process.killAndWait(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	t.Logf("a decision given in the chat survived the kill, proved in %s", time.Since(started))
}
