package serveapp

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/servedparity"
)

func TestSelectedForkTelegramSendBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		for _, mode := range []string{"node", "agent_to_node", "unconnected"} {
			t.Run(string(backend)+"/"+mode, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), "send")
				example := filepath.Join(repoRootForTest(), "examples/integrations/telegram-agent")
				copyReleaseFixtureTree(t, filepath.Join(example, "telegram"), filepath.Join(root, "telegram"))
				write := func(name, text string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), text) }
				write("manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
				write("schema.yaml", "stages: []\ninputs: [work.requested]\n")
				write("policy.yaml", "operator_account: '420079'\nother: '420080'\n")
				events := "work.requested:\n  conversation_reference: text\n  text: text\n"
				node := `sender:
  work.requested:
    activity:
      id: send_reply
      tool: telegram.send_message
      input:
        account: policy.operator_account
        chat_id: payload.conversation_reference
        text: payload.text
`
				prefix, failure, count := "", "", 1
				switch mode {
				case "agent_to_node":
					events += "telegram.reply_requested:\n  chat_id: text\n  text: text\n"
					write("agents.yaml", `phrase-bot:
  role: phrase_bot
  intent: {inline: Reply to the customer through the declared reply event.}
  model: regular
  subscriptions: [work.requested]
  emit_events: [telegram.reply_requested]
`)
					node = strings.ReplaceAll(strings.ReplaceAll(node, "work.requested", "telegram.reply_requested"), "payload.conversation_reference", "payload.chat_id")
					prefix = "Swarm heard: "
				case "unconnected":
					node = strings.ReplaceAll(node, "policy.operator_account", "policy.other")
					failure, count = "channel_account_not_linked", 0
				}
				write("events.yaml", events)
				write("nodes.yaml", node)
				h := prepareForkTelegram(t, backend, root)
				h.start(t)
				defer h.stop(t)
				send := func(run, text string) servedEventPublishRPCResult {
					t.Helper()
					params := map[string]any{"event_name": "work.requested", "payload": map[string]any{
						"conversation_reference": "2001", "text": text,
					}, "idempotency_key": text}
					if run == "" {
						params["bundle_hash"] = servedEventPublishFixtureBundleHash(t, root)
					} else {
						params["run_id"] = run
					}
					return requireServedEventPublishRPCResult(t, h.rpcEndpoint(), params)
				}
				input := send("", "ordinary")
				if failure == "" {
					waitUncertainCopyDelivery(t, h, 0, prefix+"ordinary")
				}
				requireForkTelegramSend(t, h, input.RunID, failure, 1)
				child := forkFinishedProviderEvent(t, h.rpcEndpoint(), input.RunID, input.EventID, "--at-event")
				requireForkTelegramSend(t, h, child, failure, 1)
				requireForkTelegramReplies(t, h, prefix+"ordinary", 2*count)
				// Continuing the original's agents after a live fork is tracked in #3240.
				if mode != "node" {
					return
				}
				resumeForkTelegramSource(t, h, child, input.RunID)
				if next := send(input.RunID, "continued"); next.RunID != input.RunID {
					t.Fatal("continued input escaped the original")
				}
				requireForkTelegramSend(t, h, input.RunID, "", 2)
				waitUncertainCopyDelivery(t, h, 0, prefix+"continued")
				requireForkTelegramReplies(t, h, prefix+"continued", 1)
				requireForkTelegramReplies(t, h, prefix+"ordinary", 2)
			})
		}
	}
}
