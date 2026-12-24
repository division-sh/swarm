package serveapp

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/servedparity"
)

func TestInstanceLifeLimitsAndDecisionsBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			h, hash := startChannelAnchorPublicJourney(t, backend, "life-token", false, 0, func(opts *cliapp.ServeOptions) {
				for path, content := range map[string]string{
					"schema.yaml": `stages: []
inputs: [order.review, order.emit, order.join, order.arrived, work.requested, observer.requested, effect.requested]
outputs: [order.review, order.emit, order.join, order.arrived, work.requested, observer.requested, effect.requested]
connect:
  - {event: work.requested, from: ., to: chat/reviews}
  - {event: effect.requested, from: ., to: chat/reviews}
  - {event: observer.requested, from: ., to: chat/observers}
  - {event: order.review, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.emit, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.join, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.arrived, from: ., to: chat/worker, resolution: select}
`,
					"events.yaml": `order.review: {_key: key, key: text}
order.emit: {_key: key, key: text}
order.join: {_key: key, key: text, members: [text]}
order.arrived: {_key: key, key: text, member: text, value: text}
`,
					"chat/worker/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
					"chat/worker/state.yaml":    "key: text\nmembers: [text]\n",
					"chat/worker/events.yaml":   "expired:\n",
					"chat/worker/schema.yaml": `instance: key
inputs: [order.review, order.emit, order.join, order.arrived]
stages:
  waiting: {}
  review:
    timers: [{after: 8s, advances_to: timedout}]
    gate:
      decision: review
      outcomes:
        approve: {advances_to: approved}
        reject: {advances_to: refused}
  emitting:
    timers: [{after: 1s, emit: expired}]
  joining: {}
  approved: {final: true}
  refused: {final: true}
  timedout: {final: true}
`,
					"chat/worker/nodes.yaml": `owner:
  order.review:
    data_accumulation:
      writes: [{source_field: key, target_field: key}]
    advances_to: review
  order.emit: {advances_to: emitting}
  expired: {advances_to: timedout}
  order.join:
    data_accumulation:
      writes: [{source_field: members, target_field: members}]
    advances_to: joining
  order.arrived:
    join:
      stage: joining
      members: {from: state.members, by: payload.member}
      output: payload.value
      deadline: {after: 5s, from: stage_entry}
      on_complete: {advances_to: approved}
      on_deadline: {advances_to: timedout}
`,
				} {
					if path == "events.yaml" {
						raw, err := os.ReadFile(filepath.Join(opts.SourceRoot, path))
						if err != nil {
							t.Fatal(err)
						}
						content = string(raw) + "\n" + content
					}
					writeWorkflowValidationFixtureFile(t, filepath.Join(opts.SourceRoot, path), content)
				}
			})
			run := requireServedLiveLandingRunID(t, h.rpcEndpoint(), hash, ".")
			var entity string
			stage := func(life int64, want string) string {
				t.Helper()
				end := time.Now().Add(20 * time.Second)
				for time.Now().Before(end) {
					var result struct {
						Entities []struct {
							instanceLifeJourneyReadback
							Flow string `json:"flow_instance"`
						} `json:"entities"`
					}
					requireServedJSONRPCResult(t, h.rpcEndpoint(), "entity.list", map[string]any{"run_id": run, "flow": "chat/worker"}, &result)
					if len(result.Entities) == 1 {
						row := result.Entities[0]
						if row.Life != nil && *row.Life == life && row.State != nil && *row.State == want {
							if entity != "" && entity != row.EntityID {
								t.Fatal("restart replaced the entity")
							}
							entity = row.EntityID
							return row.Flow
						}
					}
					time.Sleep(30 * time.Millisecond)
				}
				t.Fatalf("life %d never reached %s", life, want)
				return ""
			}
			publish := func(life int64, name string) {
				t.Helper()
				payload := map[string]any{"key": "same"}
				if name == "order.join" {
					payload["members"] = []string{"one"}
				}
				requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
					"run_id": run, "bundle_hash": hash, "event_name": name, "payload": payload,
					"idempotency_key": fmt.Sprintf("life-%d", life),
				})
			}
			var stale string
			for life, method := range []string{"expire", "button", "text", "cli", "reject", "emit", "complete", "join"} {
				n := int64(life + 1)
				if method == "complete" {
					publish(n, "order.join")
					stage(n, "joining")
					requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
						"run_id": run, "bundle_hash": hash, "event_name": "order.arrived",
						"payload":         map[string]any{"key": "same", "member": "one", "value": "ok"},
						"idempotency_key": "arrived",
					})
					stage(n, "approved")
					continue
				}
				if method == "emit" || method == "join" {
					publish(n, "order."+method)
					stage(n, "timedout")
					continue
				}
				publish(n, "order.review")
				path := stage(n, "review")
				card := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindStageGate, path)
				if method == "expire" {
					stage(n, "timedout")
					stale = card
					continue
				}
				if method == "button" {
					h.stop(t)
					h.start(t)
					stage(n, "review")
					if output := registeredChannelMailboxCLI(t, h, false, "decide", stale, "approve"); !strings.Contains(output, "MAILBOX_CARD_SUPERSEDED") {
						t.Fatalf("old card: %s", output)
					}
					stage(n, "review")
				}
				switch method {
				case "button", "text":
					reader := openChannelAnchorObservation(t, h)
					message := waitChannelAnchorObservedReceipt(t, reader, card)
					token, found := telegramCallbackToken(h.provider.Delivery(message-1), "Approve")
					if !found {
						t.Fatal("no approval control")
					}
					from, chat := map[string]any{"id": 7000}, map[string]any{"id": 1001, "type": "private"}
					update := 3310000 + life
					payload := map[string]any{"update_id": update}
					if method == "button" {
						payload["callback_query"] = map[string]any{"id": card, "from": from, "data": token,
							"message": map[string]any{"message_id": message, "chat": chat}}
					} else {
						payload["message"] = map[string]any{"message_id": update, "from": from, "chat": chat,
							"text": "approve", "reply_to_message": map[string]any{"message_id": message}}
					}
					callback, signing, _ := h.provider.Registration()
					postChannelTelegramOperatorUpdate(t, callback, signing, payload)
					waitChannelAnchorPublicApproval(t, h, card)
				case "cli":
					decideRegisteredAnchorCLI(t, h, card, false)
				case "reject":
					registeredChannelMailboxCLI(t, h, true, "decide", card, "reject")
					stage(n, "refused")
					continue
				}
				stage(n, "approved")
			}
		})
	}
}
