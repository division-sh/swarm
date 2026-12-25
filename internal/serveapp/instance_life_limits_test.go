package serveapp

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/servedparity"
)

func startInstanceLifeJourney(t *testing.T, backend servedparity.Backend, overrides map[string]string) (*channelOnboardingE2EHarness, string) {
	t.Helper()
	return startChannelAnchorPublicJourney(t, backend, "life-token", false, 0, func(opts *cliapp.ServeOptions) {
		for path, content := range map[string]string{
			"schema.yaml": `stages: []
inputs: [order.review, order.emit, order.join, order.arrived, order.node, order.call, order.observer.requested, order.close, work.requested, observer.requested, effect.requested]
outputs: [order.review, order.emit, order.join, order.arrived, order.node, order.call, order.observer.requested, order.close, work.requested, observer.requested, effect.requested]
connect:
  - {event: work.requested, from: ., to: chat/reviews}
  - {event: effect.requested, from: ., to: chat/reviews}
  - {event: observer.requested, from: ., to: chat/observers}
  - {event: order.review, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.emit, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.join, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.arrived, from: ., to: chat/worker, resolution: select}
  - {event: order.node, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.call, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.observer.requested, from: ., to: chat/worker, resolution: select-or-create}
  - {event: order.close, from: ., to: chat/worker, resolution: select}
`,
			"events.yaml": `order.review: {_key: key, key: text}
order.emit: {_key: key, key: text}
order.join: {_key: key, key: text, members: [text]}
order.arrived: {_key: key, key: text, member: text, value: text}
order.node: {_key: key, key: text}
order.call: {_key: key, key: text}
order.observer.requested: {_key: key, key: text, deadline_at: 'text?'}
order.close: {_key: key, key: text}
`,
			"chat/worker/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			"chat/worker/state.yaml":    "key: text\nmembers: [text]\n",
			"chat/worker/events.yaml":   "expired:\nnode.elapsed:\nbatch.finished:\n",
			"chat/worker/agents.yaml": `observer:
  role: observer
  intent: {inline: 'Observe the completed human operation.'}
  model: regular
  permissions: [ask_human]
  subscriptions: [order.observer.requested, human_task.approved, human_task.rejected, human_task.deferred, human_task.expired]
  content: |-
    {"task": (event.type).endsWith("observer.requested") ? "request" : "outcome", "payload": payload}
`,
			"chat/worker/schema.yaml": `instance: key
inputs: [order.review, order.emit, order.join, order.arrived, order.node, order.call, order.observer.requested, order.close]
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
  finishing: {}
  sending: {}
  observing: {}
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
  order.node: {guard: true}
  node.elapsed: {advances_to: timedout}
  timers:
    - {event: node.elapsed, delay: 1s, start_on: 'event:order.node'}
  order.call:
    activity:
      id: worker_send_message
      tool: telegram.send_message
      approval: {decision: send_telegram_message}
      input: {account: "420079", chat_id: "42", text: "review"}
    advances_to: sending
  worker_send_message.succeeded: {advances_to: approved}
  worker_send_message.revision_requested: {}
  batch.finished: {advances_to: approved}
  order.observer.requested: {advances_to: observing}
  order.close: {advances_to: approved}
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
      on_complete: {advances_to: finishing, emit: {event: batch.finished}}
      on_deadline: {advances_to: timedout}
`,
		} {
			if override, ok := overrides[path]; ok {
				if override == "" {
					continue
				}
				content = override
			}
			if path == "events.yaml" {
				raw, err := os.ReadFile(filepath.Join(opts.SourceRoot, path))
				if err != nil {
					t.Fatal(err)
				}
				content = string(raw) + "\n" + content
			}
			writeWorkflowValidationFixtureFile(t, filepath.Join(opts.SourceRoot, path), content)
		}
		if prompt, ok := overrides["chat/worker/prompts/adviser.md"]; ok {
			writeWorkflowValidationFixtureFile(t, filepath.Join(opts.SourceRoot, "chat/worker/prompts/adviser.md"), prompt)
		}
	})
}

func postLifeReply(t *testing.T, h *channelOnboardingE2EHarness, card string, update int, text bool, label string) {
	t.Helper()
	message := waitChannelAnchorObservedReceipt(t, openChannelAnchorObservation(t, h), card)
	token, found := telegramCallbackToken(h.provider.Delivery(message-1), label)
	if !found {
		t.Fatalf("no %s control", label)
	}
	from, chat := map[string]any{"id": 7000}, map[string]any{"id": 1001, "type": "private"}
	payload := map[string]any{"update_id": update}
	if text {
		payload["message"] = map[string]any{"message_id": update, "from": from, "chat": chat,
			"text": strings.ToLower(label), "reply_to_message": map[string]any{"message_id": message}}
	} else {
		payload["callback_query"] = map[string]any{"id": fmt.Sprintf("%s-%d", card, update), "from": from, "data": token,
			"message": map[string]any{"message_id": message, "chat": chat}}
	}
	callback, signing, _ := h.provider.Registration()
	postChannelTelegramOperatorUpdate(t, callback, signing, payload)
}

func proveInstanceLifeLimitsAndDecisions(t *testing.T, backend servedparity.Backend, pendingProposal bool) {
	t.Helper()
	h, hash := startInstanceLifeJourney(t, backend, nil)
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
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 200}, &page)
		for _, event := range page.Events {
			t.Logf("%s: %d deliveries, %d dead letters", event.EventName, len(event.Deliveries), len(event.DeadLetters))
			for _, delivery := range event.Deliveries {
				t.Logf("delivery: %s %s %+v", delivery.Status, delivery.ReasonCode, delivery.Failure)
			}
		}
		t.Fatalf("life %d never reached %s\n%s", life, want, h.process.outputString())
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
			"idempotency_key": fmt.Sprintf("life-%d-%s", life, name),
		})
	}
	reply := func(card string, update int, text bool) {
		postLifeReply(t, h, card, update, text, "Approve")
	}
	requireRefusal := func(card string, update int, text bool) {
		t.Helper()
		_, start := h.provider.Counts()
		reply(card, update, text)
		reader := openChannelAnchorObservation(t, h)
		intent := render.IntentObservationQuery{Kind: render.IntentAction, Provider: "telegram",
			InterfaceKey: h.registration.Interface.Key(), ProviderEventID: channelFixtureProviderEventID(t, fmt.Sprint(update))}
		if text {
			intent.Kind = render.IntentText
			waitTextReplyIntent(t, reader, intent, "control")
			intent.Kind = render.IntentAction
		}
		waitTextReplyIntent(t, reader, intent, string(render.ActionStale))
		deadline := time.Now().Add(5 * time.Second)
		for {
			_, end := h.provider.Counts()
			answers := 0
			for i := start; i < end; i++ {
				if strings.Contains(fmt.Sprint(h.provider.Delivery(i)["text"]), decisioncard.SupersededMessage("")) {
					answers++
				}
			}
			if answers == 1 {
				return
			}
			if answers > 1 || time.Now().After(deadline) {
				t.Fatalf("old card %s, quoted=%t: %d explanations; card status %s\n%s",
					card, text, answers, readRegisteredChannelCard(t, h, card).Status, h.process.outputString())
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if pendingProposal {
		publish(1, "order.call")
		proposal := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindProposedEffect, stage(1, "sending"))
		waitChannelAnchorObservedReceipt(t, openChannelAnchorObservation(t, h), proposal)
		publish(1, "order.close")
		stage(1, "approved")
		publish(2, "order.review")
		current := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindStageGate, stage(2, "review"))
		for i, quoted := range []bool{false, true} {
			if card := readRegisteredChannelCard(t, h, proposal); card.Status != decisioncard.StatusPending || card.DecisionEventID != "" {
				t.Fatalf("proposal changed before old answer: %+v", card)
			}
			requireRefusal(proposal, 3310800+i, quoted)
			stage(2, "review")
			if card := readRegisteredChannelCard(t, h, current); card.Status != decisioncard.StatusPending || card.DecisionEventID != "" {
				t.Fatalf("old answer decided the new card: %+v", card)
			}
		}
		if card := readRegisteredChannelCard(t, h, proposal); card.Status != decisioncard.StatusPending || card.DecisionEventID != "" {
			t.Fatalf("old answer decided a proposal: %+v", card)
		}
		return
	}
	var stale string
	completed := 0
	for life, method := range []string{"complete", "complete", "join", "expire", "button", "text", "cli", "reject", "emit", "node", "call", "expire", "reject", "expire", "cli", "human", "defer", "human_text"} {
		n := int64(life + 1)
		if method == "human" || method == "defer" || method == "human_text" {
			payload := map[string]any{"key": "same"}
			var deadline time.Time
			if method == "defer" {
				deadline = time.Now().UTC().Add(8 * time.Second)
				payload["deadline_at"] = deadline.Format(time.RFC3339Nano)
			}
			requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
				"run_id": run, "bundle_hash": hash, "event_name": "order.observer.requested",
				"payload": payload, "idempotency_key": fmt.Sprintf("human-%d", n),
			})
			card := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindHumanTask, stage(n, "observing"))
			if method == "defer" {
				registeredChannelMailboxCLI(t, h, true, "defer", card, "--until", time.Now().UTC().Add(3*time.Second).Format(time.RFC3339Nano))
				waitLifeHumanOutcome(t, h, run, card, "deferred")
				h.stop(t)
				if remaining := time.Until(deadline); remaining > 0 {
					time.Sleep(remaining)
				}
				h.start(t)
				waitLifeHumanOutcome(t, h, run, card, "expired")
			} else {
				reply(card, 3311000+life, method == "human_text")
				waitLifeHumanOutcome(t, h, run, card, "approved")
			}
			publish(n, "order.close")
			stage(n, "approved")
			continue
		}
		if method == "complete" {
			publish(n, "order.join")
			stage(n, "joining")
			requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
				"run_id": run, "bundle_hash": hash, "event_name": "order.arrived",
				"payload":         map[string]any{"key": "same", "member": "one", "value": "ok"},
				"idempotency_key": fmt.Sprintf("arrived-%d", n),
			})
			stage(n, "approved")
			var page operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 200}, &page)
			finished := 0
			for _, event := range page.Events {
				if filepath.Base(event.EventName) == "batch.finished" {
					finished++
				}
			}
			completed++
			if finished != completed {
				t.Fatalf("batch finished %d times", finished)
			}
			if n == 2 {
				h.stop(t)
				h.start(t)
				stage(n, "approved")
			}
			continue
		}
		if method == "emit" || method == "join" || method == "node" {
			publish(n, "order."+method)
			stage(n, "timedout")
			continue
		}
		name, current, kind := "order.review", "review", decisioncard.AnchorKindStageGate
		if method == "call" {
			name, current, kind = "order.call", "sending", decisioncard.AnchorKindProposedEffect
		}
		publish(n, name)
		path := stage(n, current)
		card := waitChannelPublicCard(t, h, run, kind, path)
		if method == "expire" {
			waitChannelAnchorObservedReceipt(t, openChannelAnchorObservation(t, h), card)
			stage(n, "timedout")
			stale = card
			continue
		}
		if method == "button" {
			if output := registeredChannelMailboxCLI(t, h, false, "decide", stale, "approve"); !strings.Contains(output, "MAILBOX_CARD_SUPERSEDED") {
				t.Fatalf("old card: %s", output)
			}
			requireRefusal(stale, 3310900, false)
			requireRefusal(stale, 3310901, true)
			stage(n, "review")
		}
		switch method {
		case "button", "text", "call":
			reply(card, 3311000+life, method == "text")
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
	fork := requireSelectedForkExecutionRPCResult(t, h.rpcEndpoint(), map[string]any{
		"source_run_id": run, "at_start": true, "idempotency_key": "after-limits",
	})
	if fork.ForkRunID == "" || fork.ForkRunID == run {
		t.Fatalf("fork after later-life expiry: %+v", fork)
	}
}

func waitLifeHumanOutcome(t *testing.T, h *channelOnboardingE2EHarness, run, card, status string) {
	t.Helper()
	until := time.Now().Add(20 * time.Second)
	for {
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 200}, &page)
		count := 0
		for _, event := range page.Events {
			if filepath.Base(event.EventName) != "human_task."+status || event.Payload["card_id"] != card {
				continue
			}
			count++
			if len(event.DeadLetters) != 0 {
				t.Fatalf("human %s dead letter: %+v", status, event)
			}
			if len(event.Deliveries) == 1 && event.Deliveries[0].FinishedAt != nil && event.Deliveries[0].Failure == nil {
				return
			}
		}
		if count > 1 || time.Now().After(until) {
			t.Fatalf("human %s: %d outcomes without one successful delivery", status, count)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
