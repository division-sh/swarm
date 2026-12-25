package serveapp

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/servedparity"
)

// A person decides cards of a paused fork at once, with the command and in the
// connected chat, and each decision has its effect once after Continue.
func TestPausedForkCardsBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			h, hash := startInstanceLifeJourney(t, backend, map[string]string{
				"schema.yaml": `stages: []
inputs: [order.review, work.requested, observer.requested, effect.requested]
outputs: [order.review, work.requested, observer.requested, effect.requested]
connect:
  - {event: work.requested, from: ., to: chat/reviews}
  - {event: effect.requested, from: ., to: chat/reviews}
  - {event: observer.requested, from: ., to: chat/observers}
  - {event: order.review, from: ., to: chat/worker, resolution: select-or-create}
`,
				"events.yaml": "order.review: {_key: key, key: text}\n",
				"chat/worker/agents.yaml": `adviser:
  role: adviser
  intent: prompts/adviser.md
  model: regular
  subscriptions: [advice.wanted]
`,
				"chat/worker/prompts/adviser.md": "Advise briefly.\n",
				"chat/worker/events.yaml":        "review.done:\nadvice.wanted:\n",
				"chat/worker/state.yaml":         "key: text\ndone: 0\n",
				"chat/worker/schema.yaml": `instance: key
inputs: [order.review]
stages:
  waiting: {}
  review:
    gate:
      decision: review
      outcomes:
        approve: {advances_to: approved, emit: {event: review.done}}
        reject: {advances_to: refused, emit: {event: advice.wanted}}
  approved: {}
  refused: {}
`,
				"chat/worker/nodes.yaml": `owner:
  order.review:
    data_accumulation:
      writes: [{source_field: key, target_field: key}]
    advances_to: review
  review.done:
    data_accumulation:
      writes: [{target_field: done, value: state.done + 1}]
`,
			})
			// Only a chat linked by `swarm channel connect` outlives changed files.
			if !h.registration.DeploymentRegistration {
				t.Fatal("the chat isn't linked as `swarm channel connect` links it")
			}
			s := &changingShop{t: t, endpoint: h.rpcEndpoint()}
			fork := s.fork(requireServedLiveLandingRunID(t, s.endpoint, hash, "."))
			done := func(key string) (stage string, count float64) {
				var page operatorread.OperatorEntityListResult
				requireServedJSONRPCResult(t, s.endpoint, "entity.list", map[string]any{"run_id": fork, "flow": "chat/worker"}, &page)
				for _, row := range page.Entities {
					var full operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, s.endpoint, "entity.get", map[string]any{"run_id": fork, "entity_id": row.EntityID}, &full)
					if full.Fields["key"] == key {
						return *row.CurrentState, full.Fields["done"].(float64)
					}
				}
				return "", 0
			}
			cards, updates := make(map[string]string), 3378000
			open := func(keys ...string) {
				t.Helper()
				for _, key := range keys {
					s.publish(fork, "order.review", map[string]any{"key": key})
					row := waitLifeMatrixStage(t, h, fork, key, 1, "review")
					cards[key] = waitChannelPublicCard(t, h, fork, decisioncard.AnchorKindStageGate, row.FlowInstance)
					waitChannelAnchorObservedReceipt(t, openChannelAnchorObservation(t, h), cards[key])
				}
			}
			decide := func(command, chat string) {
				t.Helper()
				registeredChannelMailboxCLI(t, h, true, "decide", cards[command], "approve")
				updates++
				postLifeReply(t, h, cards[chat], updates, false, "Approve")
				for _, key := range []string{command, chat} {
					waitChangingShop(t, "the card of "+key+" is decided", func() bool {
						card := readRegisteredChannelCard(t, h, cards[key])
						return card.Verdict == "approve" && card.DecisionEventID != ""
					})
					if stage, count := done(key); stage != "review" || count != 0 {
						t.Fatalf("%s went on in the paused fork: %s, %v", key, stage, count)
					}
				}
			}
			handled := func(keys ...string) {
				t.Helper()
				for _, key := range keys {
					waitChangingShop(t, key+" goes on", func() bool { stage, count := done(key); return stage == "approved" && count == 1 })
				}
			}

			open("command", "chat", "command before the start", "chat before the start", "command after the start", "chat after the start")
			s.control("pause", fork)
			decide("command", "chat")
			s.control("continue", fork)
			handled("command", "chat")

			s.control("pause", fork)
			decide("command before the start", "chat before the start")
			h.stop(t)
			writeWorkflowValidationFixtureFile(t, filepath.Join(h.opts.SourceRoot, "chat/worker/prompts/adviser.md"), "Advise at length.\n")
			h.start(t)
			s.endpoint = h.rpcEndpoint()
			if now := channelAnchorBundleHash(t, s.endpoint); now == hash {
				t.Fatal("the changed prompt isn't served")
			}
			requireServedRunStatus(t, s.endpoint, fork, "paused")
			decide("command after the start", "chat after the start")
			s.control("continue", fork)
			// Each once, also after everything had time to happen again.
			all := []string{"command", "chat", "command before the start", "chat before the start", "command after the start", "chat after the start"}
			handled(all...)
			time.Sleep(time.Second)
			handled(all...)
		})
	}
}
