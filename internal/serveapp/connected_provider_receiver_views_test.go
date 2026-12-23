package serveapp

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestServedCompatibleProviderFanOutWithSeparateReceiverDescriptionsBothStores(t *testing.T) {
	const eventName = "inbound.telegram.text_message"
	const receiverEvent = "message.received"
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			configureStandingLifecycleCredentials(t)
			root := t.TempDir()
			write := func(name, body string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body) }
			write("manifest.yaml", manifest)
			write("policy.yaml", "operator_account: '420079'\n")
			textOnly := fmt.Sprintf("stages: []\ninputs: [inbound.telegram.raw, %s]\noutputs: [%s]\nconnect:\n  - {event: %s, from: ., to: text-sink, rename: %s}\n", eventName, eventName, eventName, receiverEvent)
			for _, name := range []string{"manifest.yaml", "trigger.yaml", "connector.yaml", "channel.yaml"} {
				body, err := os.ReadFile(filepath.Join(canonicalrouting.RepoRoot(t), "packs/providers/telegram", name))
				if err != nil {
					t.Fatal(err)
				}
				write("telegram/"+name, string(body))
			}
			writeReceiver := func(flow, field string) {
				write(flow+"/manifest.yaml", manifest)
				write(flow+"/schema.yaml", "stages: {ready: {}}\ninputs: ["+receiverEvent+"]\n")
				write(flow+"/events.yaml", receiverEvent+": {"+field+": text}\n")
				write(flow+"/state.yaml", "seen: text?\n")
				write(flow+"/nodes.yaml", "observer:\n  "+receiverEvent+":\n    data_accumulation:\n      writes: [{source_field: "+field+", target_field: seen}]\n")
			}
			config := filepath.Join(t.TempDir(), "swarm.yaml")
			writeWorkflowValidationFixtureFile(t, config, "llm: {backend: anthropic}\n")
			verify := func(want ...string) {
				var output bytes.Buffer
				code := executeCLIFrom(t.Context(), root, []string{"verify", ".", "--config", config, "--portable", "--json"}, &output, &output, nil)
				if (code != 0) != (len(want) != 0) {
					t.Fatalf("verify exit=%d, expected findings %v: %s", code, want, &output)
				}
				for _, field := range want {
					if !strings.Contains(output.String(), field) {
						t.Fatalf("verify did not name %s: %s", field, &output)
					}
				}
			}
			writeReceiver("text-sink", "text")
			write("schema.yaml", textOnly)
			verify()
			writeReceiver("chat-sink", "conversation_reference")
			write("schema.yaml", textOnly+fmt.Sprintf("  - {event: %s, from: ., to: chat-sink, rename: %s}\n", eventName, receiverEvent))
			verify()
			write("chat-sink/events.yaml", receiverEvent+": {conversation_reference: text, missing_in_provider: text}\n")
			verify("payload.missing_in_provider", "chat-sink/events.yaml")
			write("chat-sink/events.yaml", receiverEvent+": {conversation_reference: text}\n")
			var deliveries servedRunDeliveryReader
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { deliveries = p.deps.DeliveryStore.SummarizeRun })
			rt := startWorkspaceLiveGatewayProofRuntime(t, backend, root, "", nil, "127.0.0.1:0")
			callback, secret, registrations := rt.Telegram.RegistrationForCredential("fixture-token-420079")
			if callback == "" || secret == "" || registrations == 0 {
				t.Fatal("mock Telegram registration missing")
			}
			status, body := postProviderAliasUpdate(t, callback, "", secret, `{"update_id":9110,"message":{"message_id":7,"from":{"id":41},"chat":{"id":42,"type":"private"},"text":"hello"}}`)
			receipt := decodeInboundAdmissionPublicationResponse(t, string(body))
			if status != http.StatusAccepted || len(receipt.EventIDs) != 2 {
				t.Fatalf("one update did not commit its raw and normalized events: status=%d receipt=%s", status, body)
			}
			want := map[string]string{"text-sink": "hello", "chat-sink": "42"}
			for _, id := range receipt.EventIDs {
				requireProviderAliasStoredSource(t, rt, id, ".")
				var stored operatorread.OperatorEventFull
				requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": id}, &stored)
				if stored.EventName != eventName {
					continue
				}
				waitServedRunDeliveryQuiescence(t, deliveries, stored.RunID)
				requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": id}, &stored)
				if stored.Payload["text"] != "hello" || stored.Payload["conversation_reference"] != "42" || len(stored.Deliveries) != 2 {
					t.Fatalf("one normalized event must retain both fields and reach exactly two receivers: %+v", stored)
				}
				for _, delivery := range stored.Deliveries {
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": stored.RunID, "entity_id": delivery.Target.EntityID}, &entity)
					if value, found := want[delivery.Target.FlowID]; !found || delivery.Status != "delivered" || entity.Fields["seen"] != value {
						t.Fatalf("receiver readback: delivery=%+v fields=%v", delivery, entity.Fields)
					}
					delete(want, delivery.Target.FlowID)
				}
			}
			if len(want) != 0 {
				t.Fatalf("normalized update failed to reach %v", want)
			}
		})
	}
}

func TestServedEqualProducerDescriptionsFeedOneInputBothStores(t *testing.T) {
	const telegram = "inbound.telegram.text_message"
	const sales = "inbound.telegram_sales.text_message"
	const authored = "author.message"
	const receiver = "notice.received"
	for _, backend := range servedparity.RequiredBackends {
		for _, shape := range []string{"copies", "same_flow", "authored"} {
			t.Run(string(backend)+"/"+shape, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				configureStandingLifecycleCredentials(t)
				root := writeProviderAliasAuthorityFixture(t, providerAliasScenario{noLocalConsumers: true})
				write := func(p, body string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, p), body) }
				read := func(p string) string {
					body, err := os.ReadFile(filepath.Join(root, p))
					if err != nil {
						t.Fatal(err)
					}
					return string(body)
				}
				firstEvent, secondFlow, secondEvent, secondFile, inputs := telegram, "beta", telegram, "beta/telegram/trigger.yaml", ""
				switch shape {
				case "same_flow":
					secondFlow, secondEvent, secondFile = "alpha", sales, "alpha/telegram_sales/trigger.yaml"
					for _, p := range []string{"manifest.yaml", "trigger.yaml", "connector.yaml"} {
						write("alpha/telegram_sales/"+p, read("alpha/telegram/"+p))
					}
					write("alpha/schema.yaml", strings.ReplaceAll(read("alpha/schema.yaml"), telegram, telegram+", "+sales))
				case "authored":
					firstEvent = "inbound.telegram.plain_message"
					secondFlow, secondEvent, secondFile = ".", authored, "events.yaml"
					inputs = "inputs: [" + authored + "]\n"
					plain := "  - event: plain_message\n    fields:\n      operator_account: {from: operator_account, schema: {type: string}, optional: true}\n      text: {from: message.text, schema: {type: string}}\n      external_account: {from: message.from.id, schema: {type: string}, convert: number_to_text}\n      conversation_reference: {from: message.chat.id, schema: {type: string}, convert: number_to_text}\n    when: {exists: [message.sender_chat], absent: [callback_query]}\n"
					write("alpha/telegram/trigger.yaml", strings.Replace(read("alpha/telegram/trigger.yaml"), "\nack:", "\n"+plain+"ack:", 1))
					write("alpha/telegram/manifest.yaml", strings.Replace(read("alpha/telegram/manifest.yaml"), "callback_action, text_message]", "callback_action, text_message, plain_message]", 1))
					write("alpha/schema.yaml", strings.ReplaceAll(read("alpha/schema.yaml"), telegram, telegram+", "+firstEvent))
					write(secondFile, authored+": {text: text, external_account: text, conversation_reference: text, operator_account: 'text?'}\n")
				}
				edge := "  - {event: %s, from: %s, to: beta-receiver, rename: " + receiver + ", resolution: create, key_from: payload.%s}\n"
				connections := inputs + "connect:\n" + fmt.Sprintf(edge, firstEvent, "alpha", "external_account") + fmt.Sprintf(edge, secondEvent, secondFlow, "conversation_reference")
				write("schema.yaml", connections)
				write("beta-receiver/schema.yaml", "instance: id\nstages: {ready: {}}\ninputs: ["+receiver+"]\n")
				write("beta-receiver/state.yaml", "id: text\nseen: text?\n")
				write("beta-receiver/nodes.yaml", "observer:\n  "+receiver+":\n    data_accumulation:\n      writes: [{source_field: text, target_field: seen}]\n")
				config := writeTestVerifyRuntimeConfig(t)
				verify := func(want ...string) {
					var output bytes.Buffer
					if code := executeCLIFrom(t.Context(), root, []string{"verify", ".", "--config", config, "--portable", "--json"}, &output, &output, nil); (code != 0) != (len(want) != 0) {
						t.Fatalf("verify exit=%d, expected findings %v: %s", code, want, &output)
					}
					for _, field := range want {
						if !strings.Contains(output.String(), field) {
							t.Fatalf("verify did not name %s: %s", field, &output)
						}
					}
				}
				verify()
				if shape != "same_flow" {
					var deliveries servedRunDeliveryReader
					captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { deliveries = p.deps.DeliveryStore.SummarizeRun })
					rt := startWorkspaceLiveGatewayProofRuntime(t, backend, root, "", nil, "127.0.0.1:0")
					bundle, _ := semanticview.Bundle(rt.Runtime.Options.WorkflowModule.SemanticSource())
					if _, err := bundle.BindConnectedProviderInputPins(nil); err == nil || !strings.Contains(err.Error(), "their descriptions are not both bound") {
						t.Fatalf("empty provider catalog admitted a pending pair: %v", err)
					}
					check := func(ids []string, source, name, message string, update, key int) {
						matches := 0
						for _, id := range ids {
							var event operatorread.OperatorEventFull
							requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": id}, &event)
							if event.EventName != name {
								continue
							}
							matches++
							waitServedRunDeliveryQuiescence(t, deliveries, event.RunID)
							requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": id}, &event)
							origin := storetest.LoadCanonicalEventRecord(t, t.Context(), rt.Events, id).RoutingSource()
							exactOrigin := (source == "." && origin.Kind() == events.RoutingSourceRoot) || (origin.Authority() == events.RoutingSourceAuthorityProviderAdmissionPlan && origin.Route().FlowID == source)
							if !exactOrigin || event.Payload["text"] != message || event.Payload["external_account"] != fmt.Sprint(update+1) || event.Payload["conversation_reference"] != fmt.Sprint(update+2) || len(event.Deliveries) != 1 {
								t.Fatalf("original sender and one delivery required: %+v", event)
							}
							delivery := event.Deliveries[0]
							var entity operatorread.OperatorEntityFull
							requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": event.RunID, "entity_id": delivery.Target.EntityID}, &entity)
							if delivery.Target.FlowID != "beta-receiver" || delivery.Status != "delivered" || entity.Fields["seen"] != message || entity.Fields["id"] != fmt.Sprint(key) || delivery.Target.FlowInstance != entity.Entity.FlowInstance {
								t.Fatalf("receiver route/key/readback: delivery=%+v entity=%+v", delivery, entity)
							}
						}
						if matches != 1 {
							t.Fatalf("%s:%s matched %d times in %v", source, name, matches, ids)
						}
					}
					post := func(token, source, name, message string, update, key int) {
						callback, secret, registrations := rt.Telegram.RegistrationForCredential(token)
						if callback == "" || secret == "" || registrations == 0 {
							t.Fatal("mock Telegram registration missing")
						}
						updateBody := fmt.Sprintf(`{"update_id":%d,"message":{"message_id":7,"from":{"id":%d},"chat":{"id":%d,"type":"private"},"text":%q}}`, update, update+1, update+2, message)
						if name != telegram {
							updateBody = strings.Replace(updateBody, `"message_id":7`, `"message_id":7,"sender_chat":{"id":19}`, 1)
						}
						status, body := postProviderAliasUpdate(t, callback, "", secret, updateBody)
						if status != http.StatusAccepted {
							t.Fatalf("provider post status=%d receipt=%s", status, body)
						}
						check(decodeInboundAdmissionPublicationResponse(t, string(body)).EventIDs, source, name, message, update, key)
					}
					post("fixture-token-420079", "alpha", firstEvent, "from alpha", 9110, 9111)
					if shape == "copies" {
						post("fixture-token-420080", "beta", telegram, "from beta", 9120, 9122)
					} else {
						result := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"bundle_hash": rt.BundleHash, "event_name": authored, "payload": map[string]any{"text": "from author", "external_account": "9121", "conversation_reference": "9122"}, "idempotency_key": "author-message"})
						check([]string{result.EventID}, ".", authored, "from author", 9120, 9122)
					}
				}
				write("beta-receiver/events.yaml", receiver+": {text: text}\n")
				verify()
				changed := strings.Replace(read(secondFile), "maxLength: 4096", "maxLength: 4095", 1)
				if shape == "authored" {
					changed = authored + ": {text: text}\n"
					write("schema.yaml", inputs+"connect:\n"+fmt.Sprintf(edge, telegram, "alpha", "external_account")+fmt.Sprintf(edge, authored, ".", "text"))
				}
				write(secondFile, changed)
				verify("alpha/telegram/trigger.yaml", secondFile, "payload.text")
			})
		}
	}
}
