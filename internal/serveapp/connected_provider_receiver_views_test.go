package serveapp

import (
	"bytes"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/servedparity"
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
