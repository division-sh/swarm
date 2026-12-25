package serveapp

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	mainFlowKeyWarning     = "The main flow has the key `customer_id`, so each run takes one customer and refuses the next."
	changeOfAServedProject = "If this project has already served customers, `swarm serve` refuses the change. To begin anew without them, end the run before you make this change, and afterwards fork it with `--at-start --source .`. Open cards, timers and running work end with the run, so answer the cards and let the work finish first."
	mainFlowKeyRefusal     = "This run already has its customer (`customer_id`), and its main flow takes only one. `swarm verify` shows how to set up a flow for many customers."
)

// A change can't begin a customer: the note reads a text that only an order
// or a message supplies.
func mainFlowKeyProject() map[string]string {
	note := "    emit:\n      event: order.noted\n      fields:\n        customer_id: state.customer_id\n        text: state.text\n"
	return map[string]string{
		"manifest.yaml":         firstStartManifest,
		"schema.yaml":           "instance: customer_id\nstages: []\ninputs: [order.received, order.changed, inbound.partner.message]\noutputs: [order.noted]\n",
		"events.yaml":           "order.received:\n  customer_id: text\n  text: text\norder.changed:\n  customer_id: text\norder.noted:\n  customer_id: text\n  text: text\n",
		"state.yaml":            "customer_id: text\ntext: text\n",
		"nodes.yaml":            "taker:\n  order.received:\n" + note + "  order.changed:\n" + note + "  inbound.partner.message:\n" + note,
		"partner/manifest.yaml": firstStartManifest,
		"partner/trigger.yaml": `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: token_equality, header: X-Partner-Token}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
normalized_events:
  - event: message
    fields:
      customer_id: {from: customer_id, schema: {type: string}}
      text: {from: text, schema: {type: string}}
`,
	}
}

type mainFlowKeyServer struct {
	t            *testing.T
	root, server string
	served       clockPublicRuntime
	calls        int
}

func startMainFlowKeyProject(t *testing.T, backend, root string) *mainFlowKeyServer {
	t.Helper()
	setDoctorProviderSecret(t, "partner.webhook_signing_secret", "partner-token")
	_, start := clockDeploymentHarness(t, backend, root)
	_, served := start()
	return &mainFlowKeyServer{t: t, root: root, server: strings.TrimSuffix(served.Endpoint, "/v1/rpc"), served: served}
}

func (s *mainFlowKeyServer) publish(event, customer string, code int, want ...string) {
	s.t.Helper()
	payload := fmt.Sprintf(`{"customer_id": %q, "text": "hi"}`, customer)
	if event == "order.changed" {
		payload = fmt.Sprintf(`{"customer_id": %q}`, customer)
	}
	requireFirstStartCommand(s.t, s.root, code, []string{"event", "publish", event, "--payload-json", payload, "--api-server", s.server}, want...)
}

func (s *mainFlowKeyServer) runStart(customer string, code int, want ...string) {
	s.t.Helper()
	payload := filepath.Join(s.t.TempDir(), "order.json")
	if err := os.WriteFile(payload, []byte(fmt.Sprintf(`{"customer_id": %q, "text": "hi"}`, customer)), 0o600); err != nil {
		s.t.Fatal(err)
	}
	requireFirstStartCommand(s.t, s.root, code, []string{"run", "start", "--event", "order.received", "--payload", payload, "--api-port", s.server[strings.LastIndex(s.server, ":")+1:]}, want...)
}

func (s *mainFlowKeyServer) webhook(customer string, status int) string {
	s.t.Helper()
	s.calls++
	request, err := http.NewRequestWithContext(s.t.Context(), http.MethodPost, s.server+"/webhooks/shop/partner", strings.NewReader(fmt.Sprintf(`{"delivery_id": "d%d", "customer_id": %q, "text": "hi"}`, s.calls, customer)))
	if err != nil {
		s.t.Fatal(err)
	}
	request.Header.Set("X-Partner-Token", "partner-token")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		s.t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != status {
		s.t.Fatalf("webhook for %s: status=%d, want %d, body=%s err=%v", customer, response.StatusCode, status, body, err)
	}
	return string(body)
}

func writeMainFlowKeyProject(t *testing.T, files map[string]string) string {
	t.Helper()
	shop := map[string]string{}
	for name, body := range files {
		shop["shop/"+name] = body
	}
	return filepath.Join(writeFirstStartProject(t, shop), "shop")
}

func TestKeyOnTheMainFlowTakesOneCustomerBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			var diagnostics lockedBuffer
			previous := log.Writer()
			log.SetOutput(io.MultiWriter(previous, &diagnostics))
			t.Cleanup(func() { log.SetOutput(previous) })
			root := writeMainFlowKeyProject(t, mainFlowKeyProject())
			requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok", mainFlowKeyWarning, "To try out this flow by itself, leave it as it is.")
			shop := startMainFlowKeyProject(t, backend, root)
			shop.publish("order.received", "ann", 0)
			shop.publish("order.changed", "ann", 0)
			waitFirstStartEvents(t, shop.served.Endpoint, "order.noted", 2)
			shop.publish("order.received", "bob", 6, mainFlowKeyRefusal)
			shop.runStart("bob", 6, mainFlowKeyRefusal)
			shop.webhook("ann", http.StatusAccepted)
			if strings.Contains(diagnostics.String(), "inbound publication failed") {
				t.Fatalf("the first customer's message failed:\n%s", diagnostics.String())
			}
			if body := shop.webhook("bob", http.StatusServiceUnavailable); body != "root input contradicts its immutable constructor key\n" {
				t.Fatalf("the sender's answer changed: %q", body)
			}
			for _, line := range strings.Split(diagnostics.String(), "\n") {
				if strings.Contains(line, "inbound publication failed") && strings.Contains(line, mainFlowKeyRefusal) {
					return
				}
			}
			t.Fatalf("the log line lacks the sentence:\n%s", diagnostics.String())
		})
	}
}

// moveMainFlowAsShown puts the flow into orders/ under the lines that verify printed.
func moveMainFlowAsShown(t *testing.T, files map[string]string, out string) map[string]string {
	t.Helper()
	_, shown, found := strings.Cut(out, "write this `schema.yaml` beside it:\n")
	lines, _, ended := strings.Cut(shown, changeOfAServedProject+"\n")
	if !found || !ended {
		t.Fatalf("verify shows no lines with the sentence after them:\n%s", out)
	}
	moved := map[string]string{"manifest.yaml": files["manifest.yaml"], "schema.yaml": lines}
	for name, body := range files {
		if !strings.HasPrefix(name, "partner/") {
			name = "orders/" + name
		}
		moved[name] = body
	}
	return moved
}

// rawWebhookKeyProject takes the webhook's message as it came, one per delivery.
func rawWebhookKeyProject() map[string]string {
	files := mainFlowKeyProject()
	files["schema.yaml"] = "instance: provider_event_id\nstages: []\ninputs: [inbound.partner.raw.update]\noutputs: [order.noted]\n"
	files["events.yaml"] = "order.noted:\n  delivery: text\n"
	files["state.yaml"] = "provider_event_id: text\n"
	files["nodes.yaml"] = "taker:\n  inbound.partner.raw.update:\n    emit:\n      event: order.noted\n      fields:\n        delivery: payload.provider_event_id\n"
	trigger, _, _ := strings.Cut(files["partner/trigger.yaml"], "event_name:")
	files["partner/trigger.yaml"] = trigger + "event_name: {template: 'raw.{event_type}'}\n"
	return files
}

// The new main flow is exactly what verify printed.
func TestKeyOnTheMainFlowMovedAsShownTakesManyBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			files := mainFlowKeyProject()
			out := requireFirstStartCommand(t, writeMainFlowKeyProject(t, files), 0, []string{"verify", "--portable"},
				"move this flow into a folder of its own, for example `orders`", "Leave the folder `partner` at the top", "Keep a copy of `manifest.yaml` at the top")
			moved := moveMainFlowAsShown(t, files, out)
			root := writeMainFlowKeyProject(t, moved)
			if out := requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok"); strings.Contains(out, "main_flow_key") || strings.Contains(out, "[WARN]") {
				t.Fatalf("the project as shown still has a warning:\n%s", out)
			}
			shop := startMainFlowKeyProject(t, backend, root)
			shop.publish("order.received", "ann", 0)
			shop.publish("order.received", "bob", 0)
			waitFirstStartEvents(t, shop.served.Endpoint, "order.noted", 2)
			shop.publish("order.changed", "bob", 0)
			shop.runStart("ann", 0)
			shop.runStart("cid", 0)
			shop.webhook("ann", http.StatusAccepted)
			shop.webhook("dan", http.StatusAccepted)
			waitFirstStartEvents(t, shop.served.Endpoint, "order.noted", 7)
		})
		t.Run(backend+" raw webhook", func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			files := rawWebhookKeyProject()
			root := writeMainFlowKeyProject(t, moveMainFlowAsShown(t, files, requireFirstStartCommand(t, writeMainFlowKeyProject(t, files), 0, []string{"verify", "--portable"}, "Leave the folder `partner` at the top")))
			requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, "verify ok")
			shop := startMainFlowKeyProject(t, backend, root)
			shop.webhook("ann", http.StatusAccepted)
			shop.webhook("bob", http.StatusAccepted)
			waitFirstStartEvents(t, shop.served.Endpoint, "order.noted", 2)
		})
	}
}

// The flow with an account's messages needs the account as its key: the folder
// goes along, and the printed lines don't name its messages. Only a webhook has
// an address that changes.
func TestKeyOnTheMainFlowWithAnAccountTakesItsFolderAlong(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	const note = "    emit:\n      event: order.noted\n      fields:\n        text: payload.text\n"
	for provider, account := range map[string]struct{ event, advice string }{
		"whatsapp": {"inbound.whatsapp.message", "Take the folder `whatsapp` along; its messages need no line here. Keep"},
		"telegram": {"inbound.telegram.text_message", "Take the folder `telegram` along; its messages need no line here, and its webhook gets a new address. Keep"},
	} {
		t.Run(provider, func(t *testing.T) {
			flow := map[string]string{
				"manifest.yaml": firstStartManifest,
				"schema.yaml":   "instance: operator_account\nstages: []\ninputs: [" + account.event + ", order.received]\noutputs: [order.noted]\n",
				"events.yaml":   "order.received:\n  operator_account: text\n  text: text\norder.noted:\n  text: text\n",
				"state.yaml":    "operator_account: text\n",
				"nodes.yaml":    "taker:\n  " + account.event + ":\n" + note + "  order.received:\n" + note,
			}
			folder := os.DirFS(filepath.Join("..", "..", "packs", "providers", provider))
			root := writeFirstStartProject(t, flow)
			if err := os.CopyFS(filepath.Join(root, provider), folder); err != nil {
				t.Fatal(err)
			}
			out := requireFirstStartCommand(t, root, 0, []string{"verify", "--portable"}, account.advice)
			if strings.Contains(out, "keeps its address") || strings.Contains(out, "  - "+account.event+"\n") {
				t.Fatalf("the folder is treated as one that stays:\n%s", out)
			}
			moved := writeFirstStartProject(t, moveMainFlowAsShown(t, flow, out))
			if err := os.CopyFS(filepath.Join(moved, "orders", provider), folder); err != nil {
				t.Fatal(err)
			}
			if out := requireFirstStartCommand(t, moved, 0, []string{"verify", "--portable"}, "verify ok"); strings.Contains(out, "main_flow_key") {
				t.Fatalf("the project as shown still has the warning:\n%s", out)
			}
		})
	}
}
