package serveapp

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// A shop with a flow per customer, an order per customer, an agent that
// answers, a signed webhook and a bank call. The tests change its files while
// customers are in the middle of it, or have finished.
var changingShopFiles = map[string]string{
	"manifest.yaml": treeUpgradeManifest,
	"README.md":     "first\n",
	"schema.yaml": `stages: []
inputs: [chat.message, chat.close, chat.refund, order.placed, order.ship, reply.sent, inbound.simple.raw]
outputs: [chat.message, chat.close, chat.refund, order.placed, order.ship]
connect:
  - {event: chat.message, from: ., to: customer, resolution: select-or-create}
  - {event: chat.close, from: ., to: customer, resolution: select-or-create}
  - {event: chat.refund, from: ., to: customer, resolution: select-or-create}
  - {event: order.placed, from: ., to: customer, resolution: select-or-create}
  - {event: order.ship, from: ., to: customer, resolution: select-or-create}
  - {event: reply.sent, from: customer, to: .}
`,
	"events.yaml": `chat.message: {customer: text}
chat.close: {customer: text}
chat.refund: {customer: text}
order.placed: {customer: text, order: text}
order.ship: {customer: text, order: text}
`,
	"state.yaml": "replies: 0\n",
	"nodes.yaml": `counter:
  reply.sent:
    data_accumulation:
      writes: [{target_field: replies, value: state.replies + 1}]
hook:
  inbound.simple.raw:
    emit: {event: chat.message, fields: {customer: payload.provider_event_type}}
`,
	"simple/manifest.yaml": treeUpgradeManifest,
	"simple/trigger.yaml": `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`,
	"customer/manifest.yaml": treeUpgradeManifest,
	"customer/schema.yaml": `instance: customer
stages:
  talking: {}
  closed: {final: true}
inputs: [chat.message, chat.close, chat.refund, order.placed, order.ship]
outputs: [reply.sent, order.opened, order.sent]
connect:
  - {event: order.opened, from: ., to: order, resolution: select-or-create}
  - {event: order.sent, from: ., to: order, resolution: select-or-create}
`,
	"customer/state.yaml": "customer: {type: text, indexed: true}\nseen: 0\nanswered: 0\n",
	"customer/events.yaml": `question.asked: {customer: text}
answer.given: {answer: text}
reply.sent: {answer: text}
order.opened: {order: text}
order.sent: {order: text}
`,
	"customer/nodes.yaml": `desk:
  chat.message:
    data_accumulation:
      writes: [{target_field: seen, value: state.seen + 1}]
    emit: {event: question.asked, fields: {customer: payload.customer}}
closer:
  answer.given:
    data_accumulation:
      writes: [{target_field: answered, value: state.answered + 1}]
    emit: {event: reply.sent, fields: {answer: payload.answer}}
leaver:
  chat.close: {advances_to: closed}
opener:
  order.placed:
    emit: {event: order.opened, fields: {order: payload.order}}
sender:
  order.ship:
    emit: {event: order.sent, fields: {order: payload.order}}
cashier:
  chat.refund:
    activity: {id: refund, tool: bank.pay, input: {customer: payload.customer}}
`,
	"customer/agents.yaml": `helper:
  role: helper
  intent: prompts/helper.md
  model: resume-model
  subscriptions: [question.asked]
  emit_events: [answer.given]
`,
	"customer/prompts/helper.md":  "Answer the customer briefly.\n",
	"customer/bank/manifest.yaml": treeUpgradeManifest,
	"customer/bank/connector.yaml": `tools:
  pay:
    category: provider_connector
    description: Pay money back
    handler_type: http
    credentials: [bank_key]
    input_schema: {type: object, properties: {customer: {type: string}}, required: [customer]}
    output_schema: {type: object, properties: {id: {type: string}}, required: [id]}
    response_success: {kind: http_status_2xx}
    http:
      method: POST
      url: "@BANK@/pay"
      headers: {X-Key: '{{credentials.bank_key}}'}
      body: {customer: "{{input.customer}}"}
`,
	"customer/order/manifest.yaml": treeUpgradeManifest,
	"customer/order/schema.yaml": `instance: order
stages:
  open: {}
  shipped: {final: true}
inputs: [order.opened, order.sent]
`,
	"customer/order/state.yaml": "order: {type: text, indexed: true}\nplaced: 0\n",
	"customer/order/nodes.yaml": `taker:
  order.opened:
    data_accumulation:
      writes: [{target_field: placed, value: state.placed + 1}]
shipper:
  order.sent: {advances_to: shipped}
`,
}

// changedShop replaces exact text: file, old text, new text.
func changedShop(t *testing.T, files map[string]string, edits ...[3]string) map[string]string {
	t.Helper()
	changed := maps.Clone(files)
	for _, edit := range edits {
		if strings.Count(changed[edit[0]], edit[1]) != 1 {
			t.Fatalf("%s must hold %q once", edit[0], edit[1])
		}
		changed[edit[0]] = strings.Replace(changed[edit[0]], edit[1], edit[2], 1)
	}
	return changed
}

type changingShop struct {
	t         *testing.T
	root      string
	dsn       string // of PostgreSQL
	sqlite    string // the file of SQLite
	opts      cliapp.ServeOptions
	process   *serveRuntimeTestProcess
	endpoint  string
	summarize servedRunDeliveryReader
	model     *llmapi.Server
	modelGate atomic.Pointer[chan struct{}]
	bankGate  atomic.Pointer[chan struct{}]
	bankCalls atomic.Int32
	run       string
	keys      int
}

func newChangingShop(t *testing.T, backend servedparity.Backend) *changingShop {
	t.Helper()
	return newChangingShopWith(t, backend, changingShopFiles)
}

func newChangingShopWith(t *testing.T, backend servedparity.Backend, files map[string]string) *changingShop {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	configureHostWorkspaceProofLifecycle(t)
	s := &changingShop{t: t, root: filepath.Join(t.TempDir(), "shop")}
	wait := func(gate *atomic.Pointer[chan struct{}]) {
		if held := gate.Load(); held != nil {
			<-*held
		}
	}
	const key = "changing-shop-key"
	s.model = llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(request llmapi.Request) (llmapi.Reply, error) {
		var body struct {
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
			Tools []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		if err := json.Unmarshal(request.Body, &body); err != nil || len(body.Messages) == 0 {
			return llmapi.Reply{}, fmt.Errorf("model request: %v", err)
		}
		reply := llmapi.Reply{ID: fmt.Sprintf("reply-%d", request.Number), Model: "resume-model", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if body.Messages[len(body.Messages)-1].Role == "tool" {
			reply.Text = "done"
			return reply, nil
		}
		wait(&s.modelGate)
		for _, tool := range body.Tools {
			if strings.HasPrefix(tool.Function.Name, "emit_") {
				reply.Tools = []llmapi.ToolCall{{ID: fmt.Sprintf("call-%d", request.Number), Name: tool.Function.Name, Arguments: json.RawMessage(`{"answer":"yes"}`)}}
				return reply, nil
			}
		}
		return llmapi.Reply{}, fmt.Errorf("the agent has no event to emit")
	})
	bank := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.bankCalls.Add(1)
		wait(&s.bankGate)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"paid"}`)
	}))
	t.Cleanup(bank.Close)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	secrets, err := cliapp.CredentialFileStore()
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"OPENAI_COMPATIBLE_API_KEY": key, "simple.webhook_signing_secret": "hook-secret", "telegram.webhook_signing_secret": "hook-secret", "bank.bank_key": "bank-key"} {
		if err := secrets.Set(t.Context(), name, value); err != nil {
			t.Fatal(err)
		}
	}
	var config string
	switch backend {
	case servedparity.BackendDefaultSQLite:
		s.sqlite = filepath.Join(t.TempDir(), "shop.sqlite")
		config = writeStandingMockRuntimeConfig(t, "sqlite", s.sqlite)
	case servedparity.BackendExplicitPostgres:
		s.dsn = testutil.StartEmptyPostgresDSN(t)
		config = writeChannelOnboardingPostgresRuntimeConfig(t, s.dsn)
	default:
		t.Fatalf("unsupported backend %q", backend)
	}
	configureProviderResume(t, config, "openai_compatible", s.model.URL)
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { s.summarize = p.deps.DeliveryStore.SummarizeRun })
	s.opts = cliapp.ServeOptions{SourceRoot: s.root, ConfigPath: config, SwarmDir: t.TempDir(), SwarmDirSet: true,
		APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig()}
	t.Cleanup(func() { s.release(&s.modelGate); s.release(&s.bankGate) })
	files = changedShop(t, files, [3]string{"customer/bank/connector.yaml", "@BANK@", bank.URL})
	s.write(files)
	s.start()
	return s
}

func (s *changingShop) hold(gate *atomic.Pointer[chan struct{}]) {
	held := make(chan struct{})
	gate.Store(&held)
}

func (s *changingShop) release(gate *atomic.Pointer[chan struct{}]) {
	if held := gate.Swap(nil); held != nil {
		close(*held)
	}
}

// write lays the files down; the bank's address stays as it was served first.
func (s *changingShop) write(files map[string]string) {
	s.t.Helper()
	connector, err := os.ReadFile(filepath.Join(s.root, "customer/bank/connector.yaml"))
	if err == nil {
		files = maps.Clone(files)
		files["customer/bank/connector.yaml"] = string(connector)
	}
	for name, text := range files {
		path := filepath.Join(s.root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			s.t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			s.t.Fatal(err)
		}
	}
}

func (s *changingShop) start() {
	s.t.Helper()
	s.process = startServeRuntimeTestProcess(s.t, s.opts)
	s.process.waitForReadyLine()
	s.endpoint = "http://" + serveRuntimeAPIListenerFromOutput(s.t, s.process.outputString()) + "/v1/rpc"
}

func (s *changingShop) stop() {
	s.t.Helper()
	if code := s.process.stop(); code != 0 {
		s.t.Fatalf("stop=%d: %s", code, s.process.outputString())
	}
}

func (s *changingShop) restartWith(files map[string]string) {
	s.t.Helper()
	s.stop()
	s.write(files)
	s.start()
}

func (s *changingShop) key() string { s.keys++; return fmt.Sprintf("shop-%d", s.keys) }

func (s *changingShop) publish(run, event string, payload map[string]any) string {
	s.t.Helper()
	params := map[string]any{"event_name": event, "payload": payload, "idempotency_key": s.key()}
	if run != "" {
		params["run_id"] = run
	}
	result := requireServedEventPublishRPCResult(s.t, s.endpoint, params)
	if s.run == "" {
		s.run = result.RunID
	}
	return result.EventID
}

// say sends one message and waits until everything it caused is done.
func (s *changingShop) say(run, customer string) string {
	s.t.Helper()
	id := s.publish(run, "chat.message", map[string]any{"customer": customer})
	s.quiet(run)
	return id
}

func (s *changingShop) quiet(run string) {
	s.t.Helper()
	if run == "" {
		run = s.run
	}
	waitServedRunDeliveryQuiescence(s.t, s.summarize, run)
}

func (s *changingShop) finish(run, customer string) {
	s.t.Helper()
	s.publish(run, "chat.close", map[string]any{"customer": customer})
	s.quiet(run)
}

func (s *changingShop) order(run, event string) {
	s.t.Helper()
	s.publish(run, event, map[string]any{"customer": "olga", "order": "o1"})
	s.quiet(run)
}

func (s *changingShop) webhook(delivery string) {
	s.t.Helper()
	status, answer := a9PostSignedRawIngress(s.t, strings.TrimSuffix(s.endpoint, "/v1/rpc")+"/webhooks/shop/simple", "hook-secret", `{"delivery_id":"`+delivery+`"}`)
	if status != http.StatusAccepted {
		s.t.Fatalf("webhook %s: %d %s", delivery, status, answer)
	}
	s.quiet("")
}

type shopInstance struct {
	Path   string
	Life   int64
	Stage  string
	Fields map[string]any
}

// instances reads one run through the API, by the customer's or order's key.
func (s *changingShop) instances(run string) map[string]shopInstance {
	s.t.Helper()
	if run == "" {
		run = s.run
	}
	var list operatorread.OperatorEntityListResult
	requireServedJSONRPCResult(s.t, s.endpoint, "entity.list", map[string]any{"run_id": run, "limit": 100}, &list)
	found := make(map[string]shopInstance)
	for _, entity := range list.Entities {
		var full operatorread.OperatorEntityFull
		requireServedJSONRPCResult(s.t, s.endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": entity.EntityID}, &full)
		instance := shopInstance{Path: entity.FlowInstance, Fields: full.Fields}
		if entity.Life != nil {
			instance.Life = *entity.Life
		}
		if entity.CurrentState != nil {
			instance.Stage = *entity.CurrentState
		}
		name := "shop"
		for field, prefix := range map[string]string{"customer": "", "order": "", "ticket": "ticket:", "member": "member:", "conversation_reference": "chat:"} {
			if value, ok := full.Fields[field].(string); ok {
				name = prefix + value
			}
		}
		if _, twice := found[name]; twice {
			s.t.Fatalf("%s is there twice in run %s", name, run)
		}
		found[name] = instance
	}
	return found
}

func (s *changingShop) want(what, run, name string, life int64, stage string, fields map[string]any) {
	s.t.Helper()
	got, found := s.instances(run)[name]
	ok := found && got.Life == life && got.Stage == stage
	for field, value := range fields {
		if number, isInt := value.(int); isInt {
			value = float64(number)
		}
		ok = ok && reflect.DeepEqual(got.Fields[field], value)
	}
	if !ok {
		s.t.Fatalf("%s: %s = %+v, want life %d, stage %s, %v", what, name, got, life, stage, fields)
	}
}

func (s *changingShop) wantReplies(what, run string, want int) {
	s.t.Helper()
	if got := s.instances(run)["shop"].Fields["replies"]; got != float64(want) {
		s.t.Fatalf("%s: %v replies, want %d", what, got, want)
	}
}

func (s *changingShop) wantPrompt(text string) {
	s.t.Helper()
	requests := s.model.Requests()
	if last := requests[len(requests)-1]; !strings.Contains(string(last.Body), text) {
		s.t.Fatalf("the last model call lacks %q: %s", text, last.Body)
	}
}

func (s *changingShop) fork(run string, options ...string) string {
	s.t.Helper()
	if run == "" {
		run = s.run
	}
	out, diagnostic, code := runServedCLICommand(s.t, s.endpoint, append([]string{"run", "fork", run, "--idempotency-key", s.key(), "--json"}, options...))
	var child apiv1.RunForkExecutionResult
	if code != 0 || json.Unmarshal([]byte(out), &child) != nil || child.ForkRunID == "" {
		s.t.Fatalf("fork %v: exit=%d %s%s", options, code, out, diagnostic)
	}
	requireServedRunStatus(s.t, s.endpoint, child.ForkRunID, "live")
	return child.ForkRunID
}

func (s *changingShop) control(action, run string) {
	s.t.Helper()
	requireServedOKJSONRPC(s.t, s.endpoint, "run."+action, map[string]any{"run_id": run, "idempotency_key": s.key()})
}

// back pauses the fork and lets the original go on, as `swarm control` does.
func (s *changingShop) back(child string) {
	s.t.Helper()
	s.control("pause", child)
	s.control("continue", s.run)
	requireServedRunStatus(s.t, s.endpoint, s.run, "live")
}

func TestFinishedCustomerBeginsAgainAfterChangedFilesBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			s := newChangingShop(t, backend)
			s.say("", "anna")
			s.finish("", "anna")
			s.webhook("w1")
			s.finish("", "update")
			s.say("", "bob")
			s.order("", "order.placed")
			s.order("", "order.ship")
			for name, stage := range map[string]string{"anna": "closed", "update": "closed", "bob": "talking", "o1": "shipped"} {
				s.want("under the first files", "", name, 1, stage, nil)
			}

			// A new prompt, field, starting value, stage and agent.
			second := changedShop(t, changingShopFiles,
				[3]string{"customer/prompts/helper.md", "briefly", "at length"},
				[3]string{"customer/state.yaml", "answered: 0", "answered: 10\nnote: \"fresh\"\nmoods: 0"},
				[3]string{"customer/schema.yaml", "  closed:", "  served: {}\n  closed:"},
				[3]string{"customer/nodes.yaml", "  answer.given:\n", "  answer.given:\n    advances_to: served\n"},
				[3]string{"customer/nodes.yaml", "leaver:\n", "moody:\n  mood.seen:\n    data_accumulation:\n      writes: [{target_field: moods, value: state.moods + 1}]\nleaver:\n"},
				[3]string{"customer/events.yaml", "answer.given:", "mood.seen: {answer: text}\nanswer.given:"})
			second["customer/agents.yaml"] += "watcher:\n  role: watcher\n  intent: prompts/watcher.md\n  model: resume-model\n  subscriptions: [question.asked]\n  emit_events: [mood.seen]\n"
			second["customer/prompts/watcher.md"] = "Say how the customer feels, at length.\n"
			s.restartWith(second)
			s.say("", "anna")
			s.want("begins again", "", "anna", 2, "served", map[string]any{"seen": 1, "answered": 11, "note": "fresh", "moods": 1})
			s.wantPrompt("at length")
			s.say("", "anna")
			s.want("second message", "", "anna", 2, "served", map[string]any{"seen": 2, "answered": 12})
			s.webhook("w2")
			s.want("begins again by webhook", "", "update", 2, "served", map[string]any{"seen": 1})
			s.say("", "bob")
			s.want("goes on under the new files", "", "bob", 1, "served", map[string]any{"seen": 2})
			s.finish("", "bob")
			s.say("", "bob")
			s.want("finished under the new files, begins again", "", "bob", 2, "served", map[string]any{"seen": 1})
			s.order("", "order.placed")
			s.want("the order begins again", "", "o1", 2, "open", map[string]any{"placed": 1})
			s.stop()
			s.start()
			s.say("", "anna")
			s.want("third message after a restart", "", "anna", 2, "served", map[string]any{"seen": 3, "answered": 13})
			s.finish("", "anna")

			third := changedShop(t, second, [3]string{"customer/prompts/helper.md", "at length", "kindly"}, [3]string{"customer/prompts/watcher.md", "at length", "kindly"})
			s.restartWith(third)
			s.say("", "anna")
			s.want("begins again after a second change", "", "anna", 3, "served", map[string]any{"seen": 1, "answered": 11})
			s.wantPrompt("kindly")
			s.finish("", "anna")
			child := s.fork("", "--source", s.root)
			for message := 1; message <= 3; message++ {
				s.say(child, "anna")
				s.want("begins again in a fork", child, "anna", 4, "served", map[string]any{"seen": message})
			}
			s.finish(child, "anna")
			s.stop()

			// Without the final stage a finished customer has nowhere to be.
			s.write(changedShop(t, third,
				[3]string{"customer/schema.yaml", "closed: {final", "ended: {final"},
				[3]string{"customer/nodes.yaml", "advances_to: closed", "advances_to: ended"}))
			var out, diagnostic lockedBuffer
			if code := executeCLIFrom(t.Context(), repoRootForTest(), []string{"verify", s.root, "--config", s.opts.ConfigPath, "--swarm-dir", s.opts.SwarmDir}, &out, &diagnostic, nil); code != 6 || !strings.Contains(out.String()+diagnostic.String(), "stage_removed") {
				t.Fatalf("verify without the final stage: exit=%d %s%s", code, out.String(), diagnostic.String())
			}
			refused := startServeRuntimeTestProcess(t, s.opts)
			if exit, stopped := refused.waitForExit(serveRuntimeStopTimeout); !stopped || exit != 3 || !strings.Contains(refused.outputString(), "stage_removed") {
				t.Fatalf("start without the final stage: stopped=%t exit=%d %s", stopped, exit, refused.outputString())
			}
		})
	}
}

func TestFinishedChatBeginsAgainAfterChangedFilesBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			root := canonicalrouting.CopyExample(t, canonicalrouting.TelegramAgent)
			for _, unused := range []string{"agents.yaml", "events.yaml", "prompts", "mocks"} {
				if err := os.RemoveAll(filepath.Join(root, "telegram-chat", unused)); err != nil {
					t.Fatal(err)
				}
			}
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "telegram-chat/schema.yaml"),
				"instance: conversation_reference\nstages:\n  talking: {}\n  ended: {final: true}\ninputs: [inbound.telegram.text_message]\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "telegram-chat/nodes.yaml"), `telegram-responder:
  inbound.telegram.text_message:
    rules:
      - when: payload.text == 'bye'
        advances_to: ended
      - activity:
          id: telegram_send_message
          tool: telegram.send_message
          input:
            account: policy.operator_account
            chat_id: payload.conversation_reference
            text: payload.text
`)
			h := prepareForkTelegram(t, backend, root)
			s := &changingShop{t: t}
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { s.summarize = p.deps.DeliveryStore.SummarizeRun })
			h.start(t)
			update, answered := 835200, 0
			write := func(text string) {
				t.Helper()
				update++
				callback, signing, _ := h.provider.Registration()
				receipt := postResponsesChannelUpdate(t, callback, signing, map[string]any{"update_id": update, "message": map[string]any{
					"message_id": update, "from": map[string]any{"id": 2001}, "chat": map[string]any{"id": 2001, "type": "private"}, "text": text,
				}}, http.StatusAccepted)
				s.endpoint, s.run = h.rpcEndpoint(), receipt.RunID
				if text != "bye" {
					answered = waitUncertainCopyDelivery(t, h, answered, text)
				}
				s.quiet("")
			}
			write("first")
			write("bye")
			s.want("finished", "", "chat:2001", 1, "ended", nil)

			h.stop(t)
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "README.md"), "Changed.\n")
			listener := reserveChannelOnboardingListener(t)
			h.opts.PublicWebhookListen, h.opts.PublicWebhookListener = listener.Addr().String(), listener
			redirectExternalHosts(t, map[string]string{
				"hooks.channel-onboarding.test": "http://" + h.opts.PublicWebhookListen, "api.telegram.org": h.telegram.URL,
			})
			h.start(t)
			write("second")
			s.want("begins again", "", "chat:2001", 2, "talking", nil)
			write("third")
			s.want("goes on", "", "chat:2001", 2, "talking", nil)
			h.stop(t)
		})
	}
}

func TestForkWithCustomersFromOlderFilesBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			s := newChangingShop(t, backend)
			talking := func(what, run, name string, life int64, seen int) {
				t.Helper()
				s.want(what, run, name, life, "talking", map[string]any{"seen": seen, "answered": seen})
			}
			before := s.say("", "one")
			s.say("", "anna")
			s.finish("", "anna")
			s.order("", "order.placed")
			child := s.fork("")
			s.say(child, "one")
			talking("the same files", child, "one", 1, 2)
			s.back(child)

			second := changedShop(t, changingShopFiles, [3]string{"README.md", "first", "second"})
			s.restartWith(second)
			after := s.say("", "one")
			s.say("", "two")
			s.say("", "anna")
			s.order("", "order.placed")
			for _, point := range []struct {
				name    string
				seen    int
				options []string
			}{
				{"at the first message after the change", 2, []string{"--at-event", after}},
				{"at a message before the change", 1, []string{"--at-event", before}},
				{"at the start", 0, []string{"--at-start"}},
			} {
				child := s.fork("", point.options...)
				s.quiet(child)
				if point.seen > 0 {
					talking(point.name+", the message is handled once", child, "one", 1, point.seen)
				}
				s.say(child, "one")
				talking(point.name, child, "one", 1, point.seen+1)
				s.back(child)
			}

			third := changedShop(t, second, [3]string{"customer/prompts/helper.md", "briefly", "at length"})
			s.restartWith(third)
			s.say("", "three")
			s.say("", "two")
			// one's answer waits: it's sent after the run was paused.
			s.hold(&s.modelGate)
			calls := len(s.model.Requests())
			s.publish("", "chat.message", map[string]any{"customer": "one"})
			waitChangingShop(t, "the model is asked", func() bool { return len(s.model.Requests()) > calls })
			s.control("pause", s.run)
			s.release(&s.modelGate)
			waitChangingShop(t, "the answer waits", func() bool {
				summary, err := s.summarize(t.Context(), s.run)
				if err != nil {
					t.Fatal(err)
				}
				return summary.Pending == 1 && summary.InProgress == 0
			})
			s.want("the answer waits", "", "one", 1, "talking", map[string]any{"seen": 3, "answered": 2})
			original := s.instances("")
			child = s.fork("")
			s.quiet(child)
			talking("the waiting answer is handled once", child, "one", 1, 3)
			replies := int(original["shop"].Fields["replies"].(float64)) + 1
			s.wantReplies("the waiting answer is counted once", child, replies)
			s.say(child, "one")
			talking("a customer from the first files", child, "one", 1, 4)
			s.say(child, "two")
			talking("a customer from the second files", child, "two", 1, 3)
			s.say(child, "three")
			talking("a customer from the third files", child, "three", 1, 2)
			s.say(child, "four")
			talking("a new customer", child, "four", 1, 1)
			s.say(child, "anna")
			talking("a customer who had begun again", child, "anna", 2, 2)
			s.wantPrompt("at length")
			s.order(child, "order.placed")
			s.want("an order from the first files", child, "o1", 1, "open", map[string]any{"placed": 3})
			s.wantReplies("each message is answered once", child, replies+5)
			if now := s.instances(""); !reflect.DeepEqual(now, original) {
				t.Fatalf("the fork changed the original: %+v, want %+v", now, original)
			}
			s.stop()
			s.start()
			s.say(child, "one")
			talking("after a restart", child, "one", 1, 5)
			s.back(child)
			if now := s.instances(""); now["one"].Fields["seen"] != float64(3) {
				t.Fatalf("the way back changed the original: %+v", now["one"])
			}

			// The first files again, then the third ones by --source.
			s.restartWith(changingShopFiles)
			s.quiet("")
			talking("the original answers after the way back", "", "one", 1, 3)
			child = s.fork("")
			s.say(child, "one")
			talking("back on the first files", child, "one", 1, 4)
			s.back(child)
			s.restartWith(third)
			child = s.fork("", "--source", s.root)
			s.say(child, "two")
			talking("with --source", child, "two", 1, 3)
			s.stop()
		})
	}
}

func waitChangingShop(t *testing.T, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("waited too long: %s", what)
		}
	}
}

// Recording a bank call's result reads the source-set head and then waits for
// the run. The process owner's check goes the other way round, so the head must
// stay readable meanwhile. A signed post waits for the same run and is accepted.
func TestInboundPostWhileActivityResultWaitsForRunPostgres(t *testing.T) {
	s := newChangingShop(t, servedparity.BackendExplicitPostgres)
	s.say("", "one")
	s.hold(&s.bankGate)
	s.publish("", "chat.refund", map[string]any{"customer": "one"})
	waitChangingShop(t, "the bank is called", func() bool { return s.bankCalls.Load() == 1 })
	held, err := storetest.HoldPostgresRunRow(t.Context(), s.dsn, s.run)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	s.release(&s.bankGate)
	// Whoever waits for the run holds the head already, if it is the grant check.
	waitChangingShop(t, "the grant check waits for the run", func() bool {
		waiting, err := held.SourceSetHeadReaderWaits(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return waiting
	})
	type answer struct {
		status int
		body   []byte
		err    error
	}
	posted := make(chan answer, 1)
	go func() {
		status, body, err := a9SignedRawIngress(t.Context(), strings.TrimSuffix(s.endpoint, "/v1/rpc")+"/webhooks/shop/simple", "hook-secret", `{"delivery_id":"while-waiting"}`)
		posted <- answer{status, body, err}
	}()
	if err := held.ShareSourceSetHead(t.Context()); err != nil {
		t.Fatalf("the grant check keeps the source-set head to itself: %v", err)
	}
	if err := held.Release(); err != nil {
		t.Fatal(err)
	}
	if got := <-posted; got.err != nil || got.status != http.StatusAccepted {
		t.Fatalf("signed post: %d %s %v", got.status, got.body, got.err)
	}
	s.quiet("")
	if calls := s.bankCalls.Load(); calls != 1 {
		t.Fatalf("the bank was called %d times", calls)
	}
	s.want("the post was handled", "", "update", 1, "talking", map[string]any{"seen": 1, "answered": 1})
	s.stop()
}
