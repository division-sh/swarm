package releasee2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/division-sh/swarm/tests/support/testutil/telegramapi"
)

// A flow that has ended starts over when its customer writes again: with an
// empty agent memory, and without losing the message that begins the new life.
// Every line is judged by the answer that leaves the server, which must come
// exactly once, and by the whole request that the model got.
func TestCustomerReturnsAfterFlowEndedBothStores(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
	if dsn == "" {
		t.Fatalf("%s is required", goldenPostgresEnv)
	}
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			store := goldenSQLiteStore(filepath.Join(base, backend))
			if backend == "postgres" {
				store = goldenPostgresStore(t, dsn)
			}
			w := newReturningWorld(t, binary, filepath.Join(base, backend), store)
			ada := &returningCustomer{w: w, name: "ada", flow: "advisor", send: w.publish}
			ben := &returningCustomer{w: w, name: "ben", flow: "advisor", send: w.publish}
			wes := &returningCustomer{w: w, name: "wes", flow: "advisor", send: w.webhook}
			chat := &returningCustomer{w: w, name: "9001", flow: "chat", send: w.chat}
			dora := &returningCustomer{w: w, name: "dora", flow: "desk", send: w.publish, forgets: true}
			everybody := []*returningCustomer{ada, ben, wes, chat, dora}
			for _, customer := range everybody {
				customer.asks(t)
			}
			// ben's conversation goes on while the others come and go.
			t.Run("three_returns", func(t *testing.T) {
				for range 3 {
					ada.ends(t)
					ada.asks(t)
					ada.asks(t)
					ben.asks(t)
				}
			})
			for name, customer := range map[string]*returningCustomer{"webhook": wes, "chat": chat, "without_memory": dora} {
				t.Run(name, func(t *testing.T) {
					customer.ends(t)
					customer.asks(t)
					customer.asks(t)
				})
			}
			t.Run("two_quick_messages", func(t *testing.T) {
				ada.ends(t)
				ada.asksTwiceQuickly(t)
			})
			t.Run("restart_before_the_return", func(t *testing.T) {
				ada.ends(t)
				if err := errors.Join(w.stop(), w.start()); err != nil {
					t.Fatal(err)
				}
				ada.asks(t)
				ada.asks(t)
				ben.asks(t)
			})
			t.Run("each_answer_once", func(t *testing.T) {
				for _, customer := range everybody {
					for _, key := range customer.sent {
						if got := customer.answers(key); len(got) != 1 {
							t.Errorf("%s was answered %d times: %v", key, len(got), got)
						}
					}
				}
			})
			if t.Failed() {
				for _, server := range w.servers {
					for _, line := range strings.Split(server.output.String(), "\n") {
						if strings.Contains(line, "runtime.error") {
							t.Logf("%.1500s", line)
						}
					}
				}
			}
		})
	}
}

const (
	returningPatience = 40 * time.Second
	returningSecret   = "returning-signing-secret"
)

type returningCustomer struct {
	w          *returningWorld
	name, flow string
	send       func(name, key string) error
	forgets    bool     // the agent has no memory
	life       int      // counts from 0
	sent       []string // every message so far
	inThisLife []string
}

// asks sends one message and waits for its answer.
func (c *returningCustomer) asks(t *testing.T) {
	t.Helper()
	c.isAnswered(t, c.sends(t))
}

func (c *returningCustomer) sends(t *testing.T) string {
	t.Helper()
	key := fmt.Sprintf("%s-life%d-message%d", c.name, c.life+1, len(c.inThisLife)+1)
	c.sent, c.inThisLife = append(c.sent, key), append(c.inThisLife, key)
	if err := c.send(c.name, key); err != nil {
		t.Errorf("%s wasn't accepted: %v", key, err)
	}
	return key
}

// isAnswered also reads what the model was told: this life up to the message,
// and nothing else.
func (c *returningCustomer) isAnswered(t *testing.T, key string) {
	t.Helper()
	if err := c.w.wait(func() (bool, error) { return len(c.answers(key)) != 0, nil }); err != nil {
		t.Errorf("%s got no answer (calls of the model for it: %d): %v", key, len(c.w.requestsFor(key)), err)
		return
	}
	want := c.inThisLife[:slices.Index(c.inThisLife, key)+1]
	if c.forgets {
		want = []string{key}
	}
	requests := c.w.requestsFor(key)
	if len(requests) != 1 {
		t.Errorf("the model was called %d times for %s", len(requests), key)
		return
	}
	if told := returningMessages(requests[0]); !slices.Equal(told, want) {
		t.Errorf("for %s the model was told %v, want %v", key, told, want)
	}
}

// asksTwiceQuickly doesn't wait for the first answer. Which message is answered
// first is left open until #3290; the later request holds both.
func (c *returningCustomer) asksTwiceQuickly(t *testing.T) {
	t.Helper()
	keys, longest := []string{c.sends(t), c.sends(t)}, 0
	for _, key := range keys {
		if err := c.w.wait(func() (bool, error) { return len(c.answers(key)) != 0, nil }); err != nil {
			t.Errorf("%s got no answer (calls of the model for it: %d): %v", key, len(c.w.requestsFor(key)), err)
			continue
		}
		requests := c.w.requestsFor(key)
		if len(requests) != 1 {
			t.Errorf("the model was called %d times for %s", len(requests), key)
			continue
		}
		told := returningMessages(requests[0])
		longest = max(longest, len(told))
		for _, one := range told {
			if !slices.Contains(keys, one) {
				t.Errorf("for %s the model was told %s", key, one)
			}
		}
	}
	if longest != len(keys) {
		t.Errorf("the later request held %d of the %d messages of this life", longest, len(keys))
	}
}

// ends brings the customer's flow into its final stage.
func (c *returningCustomer) ends(t *testing.T) {
	t.Helper()
	field := "customer"
	if c.flow == "chat" {
		field = "conversation_reference"
	}
	ended := func() (int, error) {
		count := 0
		entities, err := readGoldenEntities(c.w.ctx, c.w.process.rpc, c.w.runID)
		for _, entity := range entities {
			if entity.CurrentState == "closed" && strings.HasPrefix(entity.FlowInstance, c.flow+"/") {
				count++
			}
		}
		return count, err
	}
	before, err := ended()
	if err == nil {
		err = c.w.event(c.flow+".closed", fmt.Sprintf("%s-end%d", c.name, c.life), map[string]any{field: c.name})
	}
	if err == nil {
		err = c.w.wait(func() (bool, error) { now, err := ended(); return now > before, err })
	}
	if err != nil {
		t.Fatalf("%s: the flow didn't end: %v", c.name, err)
	}
	c.life, c.inThisLife = c.life+1, nil
}

func (c *returningCustomer) answers(key string) []string {
	if c.flow != "chat" {
		c.w.mu.Lock()
		defer c.w.mu.Unlock()
		return slices.Clone(c.w.results[key])
	}
	var got []string
	_, sent := c.w.telegram.Counts()
	for i := range sent {
		if delivery := c.w.telegram.Delivery(i); delivery["text"] == "k:"+key {
			got = append(got, fmt.Sprint(delivery["chat_id"]))
		}
	}
	return got
}

type returningWorld struct {
	ctx      context.Context
	t        *testing.T
	spec     releaseProcessSpec
	process  *releaseServeProcess
	servers  []*releaseServeProcess
	runID    string
	telegram *telegramapi.Double
	public   *httptest.Server // the address by which webhooks come in

	mu       sync.Mutex
	requests []string // every request to the model that wasn't the end of a turn
	results  map[string][]string
	updates  int
}

var returningWords = regexp.MustCompile(`c:([a-z0-9]+) k:([a-z0-9-]+)`)

// returningMessages lists the customer's messages in a request, oldest first.
func returningMessages(request string) (keys []string) {
	var body struct {
		Messages []struct{ Role, Content string }
	}
	if json.Unmarshal([]byte(request), &body) != nil {
		return nil
	}
	for _, message := range body.Messages {
		for _, words := range returningWords.FindAllStringSubmatch(message.Content, -1) {
			keys = append(keys, words[2])
		}
	}
	return keys
}

func (w *returningWorld) requestsFor(key string) (requests []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, request := range w.requests {
		if told := returningMessages(request); len(told) != 0 && told[len(told)-1] == key {
			requests = append(requests, request)
		}
	}
	return requests
}

// answer is the model: one tool call for the newest message, and the end of the
// turn after the tool's reply.
func (w *returningWorld) answer(request llmapi.Request) (llmapi.Reply, error) {
	reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "fixture", Text: "Done.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
	var body struct {
		Messages []struct{ Role, Content string }
	}
	if err := json.Unmarshal(request.Body, &body); err != nil {
		return reply, err
	}
	last := body.Messages[len(body.Messages)-1]
	if last.Role == "tool" {
		return reply, nil
	}
	words := returningWords.FindStringSubmatch(last.Content)
	if words == nil {
		return reply, errors.New("no customer message at the end of the request")
	}
	w.mu.Lock()
	w.requests = append(w.requests, string(request.Body))
	w.mu.Unlock()
	call := llmapi.ToolCall{ID: "answer-" + reply.ID, Name: "emit_answer_given", Arguments: json.RawMessage(fmt.Sprintf(`{"customer":%q,"key":%q}`, words[1], words[2]))}
	if strings.HasPrefix(words[1], "9") {
		call.Name, call.Arguments = "emit_reply_wanted", json.RawMessage(fmt.Sprintf(`{"chat_id":%q,"text":%q}`, words[1], "k:"+words[2]))
	}
	reply.Tools = []llmapi.ToolCall{call}
	return reply, nil
}

func (w *returningWorld) wait(check func() (bool, error)) error {
	ctx, cancel := context.WithTimeout(w.ctx, returningPatience)
	defer cancel()
	return pollReleaseCondition(ctx, 20*time.Millisecond, check)
}

func (w *returningWorld) event(name, key string, payload map[string]any) error {
	ctx, cancel := context.WithTimeout(w.ctx, returningPatience)
	defer cancel()
	return w.process.rpc.call(ctx, "event.publish", map[string]any{"run_id": w.runID, "event_name": name, "idempotency_key": key, "payload": payload}, &struct{}{})
}

func (w *returningWorld) publish(name, key string) error {
	event := "advice.asked"
	if name == "dora" {
		event = "question.asked"
	}
	return w.event(event, key, map[string]any{"customer": name, "text": "c:" + name + " k:" + key})
}

func (w *returningWorld) webhook(name, key string) error {
	body := fmt.Sprintf(`{"delivery_id":%q,"customer":%q,"text":"c:%s k:%s"}`, key, name, name, key)
	mac := hmac.New(sha256.New, []byte(returningSecret))
	mac.Write([]byte(body))
	return w.post(w.public.URL+"/webhooks/"+filepath.Base(w.spec.Source)+"/simple", body, "X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
}

func (w *returningWorld) chat(name, key string) error {
	w.updates++
	callback, secret, _ := w.telegram.Registration()
	return w.post(callback, fmt.Sprintf(`{"update_id":%d,"message":{"message_id":%d,"from":{"id":%s},"chat":{"id":%s,"type":"private"},"text":"c:%s k:%s"}}`,
		w.updates, w.updates, name, name, name, key), "X-Telegram-Bot-Api-Secret-Token", secret)
}

func (w *returningWorld) post(address, body, header, value string) error {
	ctx, cancel := context.WithTimeout(w.ctx, returningPatience)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(header, value)
	response, err := w.public.Client().Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		raw, _ := io.ReadAll(io.LimitReader(response.Body, 400))
		return fmt.Errorf("the webhook answered %d %s", response.StatusCode, raw)
	}
	return nil
}

func (w *returningWorld) start() error {
	w.process = startReleaseServe(w.t, w.spec)
	w.process.rpc.client.Timeout = returningPatience
	w.servers = append(w.servers, w.process)
	ctx, cancel := context.WithTimeout(w.ctx, goldenStartupTimeout)
	defer cancel()
	return w.process.waitReady(ctx)
}

func (w *returningWorld) stop() error {
	return w.process.stopAndWait(goldenShutdownGrace + 5*time.Second)
}

func newReturningWorld(t *testing.T, binary, root string, store goldenStoreSelection) *returningWorld {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	t.Cleanup(cancel)
	w := &returningWorld{t: t, ctx: ctx, telegram: &telegramapi.Double{}, results: map[string][]string{}}
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "returning-model-key", w.answer)
	service := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		var told struct{ Customer, Key string }
		if err := json.NewDecoder(request.Body).Decode(&told); err != nil {
			http.Error(response, err.Error(), http.StatusBadRequest)
			return
		}
		w.mu.Lock()
		w.results[told.Key] = append(w.results[told.Key], told.Customer)
		w.mu.Unlock()
		response.Header().Set("Content-Type", "application/json")
		io.WriteString(response, `{"ok":true}`)
	}))
	t.Cleanup(service.Close)

	config, token := filepath.Join(root, ".swarm", "swarm.yaml"), "api-token"
	llm := fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", model.URL+"/v1")
	writeReleaseFile(t, config, strings.Replace(goldenRuntimeConfig(store), "  backend: claude_cli\n", llm, 1)+
		"connection:\n  api_token_file: api-token\nchannels:\n  hitl: {provider: telegram, account: '420079'}\n")
	writeReleaseFile(t, filepath.Join(root, token), goldenAPIToken+"\n")
	source := filepath.Join(root, "contracts")
	writeReturningProject(t, source, service.URL+"/confirm")
	env := append(goldenProcessEnv(t, root, store.passwordEnv, 0), joinedTelegramTransport(t, root, w.telegram)...)
	// The server checks its public address, so it has to trust that one too.
	listen := fmt.Sprintf("127.0.0.1:%d", freeReleaseTCPPort(t))
	w.public = httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: listen}))
	t.Cleanup(w.public.Close)
	trusted := ""
	for _, variable := range env {
		if path, found := strings.CutPrefix(variable, "SSL_CERT_FILE="); found {
			trusted = path
		}
	}
	telegramCA, err := os.ReadFile(trusted)
	if err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, trusted, string(telegramCA)+string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: w.public.Certificate().Raw})))
	env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
	for name, value := range map[string]string{"OPENAI_COMPATIBLE_API_KEY": "returning-model-key", "telegram.telegram_bot_token": "joined-bot-token",
		"telegram.webhook_signing_secret": returningSecret, "simple.webhook_signing_secret": returningSecret} {
		if set := runReleaseCommand(t, goldenStartupTimeout, root, env, value+"\n", binary, "--config", config, "secrets", "set", name, "--stdin"); set.err != nil {
			t.Fatalf("set the synthetic secret %s: %v\n%s", name, set.err, set.output)
		}
	}
	w.spec = releaseProcessSpec{BinaryPath: binary, WorkingDir: root, ConfigPath: config, Source: source, Store: store.name, TokenFile: token, Token: goldenAPIToken,
		Env: env, DefaultExecutionSelection: true, ShutdownGrace: goldenShutdownGrace, RedactValues: []string{"returning-model-key", "joined-bot-token", returningSecret}}
	if err := w.start(); err != nil {
		t.Fatal(err)
	}
	joinedRegisterTelegram(t, &joinedRetainedScenario{t: t, ctx: ctx, binary: binary, spec: w.spec, process: w.process, telegram: w.telegram})
	if err := w.stop(); err != nil {
		t.Fatal(err)
	}
	// The chat was connected without a public address; from here on there is one.
	w.spec.PublicWebhookBaseURL, w.spec.PublicWebhookListen = w.public.URL, listen
	if err := w.start(); err != nil {
		t.Fatal(err)
	}
	w.runID = waitForFullLifecycleStandingRun(t, w.process.rpc, "", "").RunID
	return w
}

func writeReturningProject(t *testing.T, source, serviceURL string) {
	t.Helper()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	agent := func(name, memory, asked, answer string) string {
		return fmt.Sprintf("%s:\n  role: %s\n  intent: {inline: 'Answer by calling emit_%s once.'}\n  model: regular\n%s  subscriptions: [%s]\n  emit_events: [%s]\n",
			name, name, strings.ReplaceAll(answer, ".", "_"), memory, asked, answer)
	}
	confirm := func(flow string) string {
		return fmt.Sprintf("scribe:\n  %s.closed: {advances_to: closed}\n  answer.given:\n    activity: {id: confirm_%s, tool: confirm, input: {customer: payload.customer, key: payload.key}}\n", flow, flow)
	}
	flow := func(key string, inputs string) string {
		return fmt.Sprintf("instance: %s\nstages: {open: {}, closed: {final: true}}\ninputs: [%s]\n", key, inputs)
	}
	for path, body := range map[string]string{
		"manifest.yaml": manifest,
		"policy.yaml":   "operator_account: '420079'\n",
		"schema.yaml": `stages: []
inputs: &in [inbound.simple.asked, inbound.telegram.text_message, question.asked, advice.asked, desk.closed, advisor.closed, chat.closed]
outputs: *in
connect:
  - {event: inbound.simple.asked, from: ., to: advisor, resolution: select-or-create}
  - {event: advice.asked, from: ., to: advisor, resolution: select-or-create}
  - {event: question.asked, from: ., to: desk, resolution: select-or-create}
  - {event: inbound.telegram.text_message, from: ., to: chat, resolution: select-or-create}
  - {event: desk.closed, from: ., to: desk, resolution: select}
  - {event: advisor.closed, from: ., to: advisor, resolution: select}
  - {event: chat.closed, from: ., to: chat, resolution: select}
`,
		"events.yaml": "question.asked: {customer: text, text: text}\nadvice.asked: {customer: text, text: text}\n" +
			"desk.closed: {customer: text}\nadvisor.closed: {customer: text}\nchat.closed: {conversation_reference: text}\n",
		"simple/manifest.yaml": manifest,
		"simple/trigger.yaml": `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
normalized_events:
  - event: asked
    fields:
      customer: {from: customer, schema: {type: string, minLength: 1}}
      text: {from: text, schema: {type: string, minLength: 1}}
`,
		"advisor/schema.yaml": flow("customer", "inbound.simple.asked, advice.asked, advisor.closed"),
		"advisor/agents.yaml": agent("advisor", "  memory: true\n", "inbound.simple.asked, advice.asked", "answer.given"),
		"advisor/nodes.yaml":  confirm("advisor"),
		"desk/schema.yaml":    flow("customer", "question.asked, desk.closed"),
		"desk/agents.yaml":    agent("clerk", "", "question.asked", "answer.given"),
		"desk/nodes.yaml":     confirm("desk"),
		"chat/schema.yaml":    flow("conversation_reference", "inbound.telegram.text_message, chat.closed"),
		"chat/state.yaml":     "conversation_reference: {type: text, indexed: true}\n",
		"chat/events.yaml":    "reply.wanted: {chat_id: text, text: text}\n",
		"chat/agents.yaml":    agent("host", "  memory: true\n", "inbound.telegram.text_message", "reply.wanted"),
		"chat/nodes.yaml":     "sender:\n  chat.closed: {advances_to: closed}\n  reply.wanted:\n    activity: {id: reply, tool: telegram.send_message, input: {account: policy.operator_account, chat_id: payload.chat_id, text: payload.text}}\n",
	} {
		writeReleaseFile(t, filepath.Join(source, path), body)
	}
	for _, name := range []string{"advisor", "desk", "chat"} {
		writeReleaseFile(t, filepath.Join(source, name, "manifest.yaml"), manifest)
		if name == "chat" {
			continue
		}
		writeReleaseFile(t, filepath.Join(source, name, "state.yaml"), "customer: {type: text, indexed: true}\n")
		writeReleaseFile(t, filepath.Join(source, name, "events.yaml"), "answer.given: {customer: text, key: text}\n")
		writeReleaseFile(t, filepath.Join(source, name, "tools.yaml"), fmt.Sprintf(`confirm:
  description: tells the outside service the answer for one customer
  handler_type: http
  input_schema:
    type: object
    properties: {customer: {type: string}, key: {type: string}}
    required: [customer, key]
  output_schema: {type: object, properties: {ok: {type: boolean}}}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {customer: "{{input.customer}}", key: "{{input.key}}"}
`, serviceURL))
	}
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers/telegram"), filepath.Join(source, "telegram"))
}
