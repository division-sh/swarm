package serveapp

import (
	"encoding/json"
	"io"
	"log"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
)

// The customer's agent answers the main flow itself, every message also opens
// a ticket with a minted key, and paying back needs an approval.
func forkOfForkShop(t *testing.T) map[string]string {
	t.Helper()
	files := changedShop(t, changingShopFiles,
		[3]string{"schema.yaml", "inputs: [chat.message,", "inputs: [chat.hello, chat.message,"},
		[3]string{"schema.yaml", "outputs: [chat.message,", "outputs: [chat.hello, chat.message,"},
		[3]string{"schema.yaml", "  - {event: reply.sent,", "  - {event: chat.hello, from: ., to: customer, resolution: select-or-create}\n  - {event: chat.message, from: ., to: ticket, resolution: create, key_from: generated.uuid}\n  - {event: reply.sent,"},
		[3]string{"events.yaml", "chat.close:", "chat.hello: {customer: text}\nchat.close:"},
		[3]string{"customer/schema.yaml", "inputs: [chat.message,", "inputs: [chat.hello, chat.message,"},
		[3]string{"customer/nodes.yaml", "closer:\n  answer.given:\n    data_accumulation:\n      writes: [{target_field: answered, value: state.answered + 1}]\n    emit: {event: reply.sent, fields: {answer: payload.answer}}\n", "greeter:\n  chat.hello:\n    emit: {event: question.asked, fields: {customer: payload.customer}}\nreviser:\n  refund.revision_requested: {}\n"},
		[3]string{"customer/nodes.yaml", "tool: bank.pay, input:", "tool: bank.pay, approval: {decision: refund_ok}, input:"},
		[3]string{"customer/state.yaml", "answered: 0\n", ""},
		[3]string{"customer/events.yaml", "answer.given: {answer: text}\n", ""},
		[3]string{"customer/agents.yaml", "[answer.given]", "[reply.sent]"})
	files["ticket/manifest.yaml"] = treeUpgradeManifest
	files["ticket/schema.yaml"] = "instance: ticket\nstages: {open: {}}\ninputs: [chat.message]\n"
	files["ticket/state.yaml"] = "ticket: {type: uuid, indexed: true}\nmessages: 0\n"
	files["ticket/nodes.yaml"] = "opener:\n  chat.message:\n    data_accumulation:\n      writes: [{target_field: messages, value: state.messages + 1}]\n"
	return files
}

// withoutHello removes the input that took a customer in.
func withoutHello(t *testing.T, files map[string]string) map[string]string {
	t.Helper()
	return changedShop(t, files,
		[3]string{"schema.yaml", "chat.hello, chat.message, chat.close, chat.refund, order.placed, order.ship, reply.sent", "chat.message, chat.close, chat.refund, order.placed, order.ship, reply.sent"},
		[3]string{"schema.yaml", "outputs: [chat.hello, ", "outputs: ["},
		[3]string{"schema.yaml", "  - {event: chat.hello, from: ., to: customer, resolution: select-or-create}\n", ""},
		[3]string{"events.yaml", "chat.hello: {customer: text}\n", ""},
		[3]string{"customer/schema.yaml", "inputs: [chat.hello, ", "inputs: ["},
		[3]string{"customer/nodes.yaml", "greeter:\n  chat.hello:\n    emit: {event: question.asked, fields: {customer: payload.customer}}\n", ""})
}

func (s *changingShop) row(name string, prove func()) {
	s.t.Helper()
	outer := s.t
	if !outer.Run(name, func(t *testing.T) {
		s.t = t
		defer func() { s.t = outer }()
		prove()
	}) {
		outer.FailNow()
	}
}

// goesOn writes to the customer in the run: seen counts it, and the main flow
// gets one more answer.
func (s *changingShop) goesOn(run, customer string, seen int) {
	s.t.Helper()
	replies := int(s.instances(run)["shop"].Fields["replies"].(float64))
	s.say(run, customer)
	s.want(customer+" goes on", run, customer, 1, "talking", map[string]any{"seen": seen})
	s.wantReplies(customer+" gets one answer", run, replies+1)
}

// refusesFork wants the sentence for a record that contradicts itself, and
// whether the run that gets the messages is paused now.
func (s *changingShop) refusesFork(run string, options ...string) {
	s.t.Helper()
	out, diagnostic, code := runServedCLICommand(s.t, s.endpoint, append([]string{"run", "fork", run, "--idempotency-key", s.key()}, options...))
	if code != 3 || !strings.Contains(diagnostic, "Swarm can't confirm its own records of this run, so it made no fork.") || !strings.Contains(diagnostic, " was not paused by this command.") {
		s.t.Fatalf("fork: exit=%d %s%s", code, out, diagnostic)
	}
}

func (s *changingShop) count(run, prefix string) (found int) {
	s.t.Helper()
	for name := range s.instances(run) {
		if strings.HasPrefix(name, prefix) {
			found++
		}
	}
	return found
}

type shopCard struct {
	ID string `json:"card_id"`
}

func (s *changingShop) cards(run string) []shopCard {
	s.t.Helper()
	var mailbox struct {
		Items []struct {
			Card *shopCard `json:"decision_card"`
		} `json:"items"`
	}
	requireServedJSONRPCResult(s.t, s.endpoint, "mailbox.list", map[string]any{"run_id": run, "status": "pending"}, &mailbox)
	var cards []shopCard
	for _, item := range mailbox.Items {
		if item.Card != nil {
			cards = append(cards, *item.Card)
		}
	}
	return cards
}

func TestForkOfForkBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			files := forkOfForkShop(t)
			s := newChangingShopWith(t, backend, files)
			s.say("", "one")
			s.publish("", "chat.hello", map[string]any{"customer": "hal"})
			s.quiet("")
			s.publish("", "chat.refund", map[string]any{"customer": "one"})
			waitChangingShop(t, "the card is open", func() bool { return len(s.cards(s.run)) == 1 })
			afterCard := s.publish("", "chat.hello", map[string]any{"customer": "late"})
			s.quiet("")

			quiet := s.fork("")
			s.row("a fork without a message can be forked", func() { quiet = s.fork(quiet) })
			s.goesOn(quiet, "new", 1)
			s.row("a fork with only new customers can be forked", func() { s.goesOn(s.fork(quiet), "one", 2) })

			first := s.fork("")
			s.goesOn(first, "one", 2)
			s.goesOn(first, "hal", 1)
			var second, third string
			s.row("a fork of a fork", func() {
				second = s.fork(first)
				s.goesOn(second, "one", 3)
			})
			s.row("a third fork", func() {
				third = s.fork(second)
				s.goesOn(third, "one", 4)
			})
			s.row("minted keys in unchanged files", func() {
				if before, now := s.count(first, "ticket:"), s.count(third, "ticket:"); before != 3 || now != 5 {
					t.Fatalf("%d tickets in the first fork, %d in the third, want 3 and 5", before, now)
				}
			})
			s.row("a card approved in the first fork", func() {
				run := s.fork("", "--at-event", afterCard)
				var cards []shopCard
				waitChangingShop(t, "the card is open in the fork", func() bool { cards = s.cards(run); return len(cards) == 1 })
				var card struct {
					Card struct {
						Hash string `json:"card_content_hash"`
					} `json:"decision_card"`
				}
				requireServedJSONRPCResult(t, s.endpoint, "mailbox.get", map[string]any{"mailbox_id": cards[0].ID}, &card)
				var decided any
				requireServedJSONRPCResult(t, s.endpoint, "mailbox.decide", map[string]any{"card_id": cards[0].ID, "observed_content_hash": card.Card.Hash, "verdict": "approve", "idempotency_key": s.key()}, &decided)
				waitChangingShop(t, "the bank has paid", func() bool { return s.bankCalls.Load() == 1 })
				s.quiet(run)
				again := s.fork(run)
				s.goesOn(again, "one", 2)
				if cards, calls := s.cards(again), s.bankCalls.Load(); len(cards) != 0 || calls != 1 {
					t.Fatalf("in the second fork: cards %v, %d bank calls", cards, calls)
				}
			})
			beginsEmpty := func(run string) {
				if found := s.instances(run); len(found) != 0 {
					s.t.Fatalf("the fork from the start isn't empty: %+v", found)
				}
				s.say(run, "one")
				s.want("begins there", run, "one", 1, "talking", map[string]any{"seen": 1})
				s.wantReplies("gets one answer", run, 1)
			}
			s.row("--at-start of a fork from the start", func() {
				beginsEmpty(s.fork(s.fork("", "--at-start"), "--at-start"))
			})
			s.stop()
			s.start()
			s.row("after a restart", func() { s.goesOn(s.fork(first), "one", 3) })

			// Each change is served with customers from before it, in the
			// original and in a fork where they have finished work.
			field := changedShop(t, files, [3]string{"events.yaml", "chat.message: {customer: text}", "chat.message: {customer: text, mood: \"text?\"}"})
			listener := changedShop(t, field, [3]string{"schema.yaml", "  - {event: reply.sent,", "  - {event: chat.message, from: ., to: loyalty, resolution: select-or-create, key_from: payload.customer}\n  - {event: reply.sent,"})
			listener["loyalty/manifest.yaml"] = treeUpgradeManifest
			listener["loyalty/schema.yaml"] = "instance: member\nstages: {counting: {}}\ninputs: [chat.message]\n"
			listener["loyalty/state.yaml"] = "member: {type: text, indexed: true}\npoints: 0\n"
			listener["loyalty/nodes.yaml"] = "points:\n  chat.message:\n    data_accumulation:\n      writes: [{target_field: points, value: state.points + 1}]\n"
			renamed := changedShop(t, listener, [3]string{"customer/nodes.yaml", "desk:\n", "front:\n"})
			for _, change := range []struct {
				name  string
				files map[string]string
				also  func(run string)
			}{
				{"one more optional field in a handled message", field, func(string) {}},
				{"a new flow listens to a handled message", listener, func(run string) {
					s.want("only the new message counts", run, "member:one", 1, "counting", map[string]any{"points": 1})
				}},
				{"a renamed step", renamed, func(string) {}},
				{"a removed input that took a customer in", withoutHello(t, renamed), func(run string) {
					s.say(run, "hal")
					if seen := s.instances(run)["hal"].Fields["seen"]; seen == float64(0) {
						s.t.Fatalf("hal got no message: %v", seen)
					}
				}},
			} {
				s.restartWith(change.files)
				s.row(change.name, func() {
					for run, seen := range map[string]int{s.run: 2, first: 3} {
						child := s.fork(run, "--source", s.root)
						s.goesOn(child, "one", seen)
						change.also(child)
					}
				})
			}

			// Last, because the server's stop reports exit code 1 once a fork
			// has been stopped (#3240).
			stopped := func(source string, options ...string) string {
				run := s.fork(source, options...)
				s.control("pause", run)
				s.control("stop", run)
				requireServedRunStatus(s.t, s.endpoint, run, "cancelled")
				return run
			}
			s.row("a stopped fork", func() { s.goesOn(s.fork(stopped(first)), "one", 3) })
			s.row("--at-start of a stopped fork from the start", func() { beginsEmpty(s.fork(stopped("", "--at-start"), "--at-start")) })
			s.process.stop()
		})
	}
}

// A message that nobody has handled yet is carried over with its customer.
func TestForkOfForkWaitingMessageBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			// 20 s after they came, a customer's timer tells the main flow's agent.
			files := changedShop(t, forkOfForkShop(t),
				[3]string{"schema.yaml", "inputs: [chat.hello,", "inputs: [task.given, timer.rang, task.done, chat.hello,"},
				[3]string{"schema.yaml", "  - {event: reply.sent,", "  - {event: timer.rang, from: customer, to: .}\n  - {event: reply.sent,"},
				[3]string{"events.yaml", "chat.close:", "task.given:\ntask.done: {answer: text}\nchat.close:"},
				[3]string{"state.yaml", "replies: 0\n", "replies: 0\ndone: 0\n"},
				[3]string{"nodes.yaml", "hook:\n", "ledger:\n  task.done:\n    data_accumulation:\n      writes: [{target_field: done, value: state.done + 1}]\nhook:\n"},
				[3]string{"customer/schema.yaml", "  talking: {}\n", "  talking:\n    timers:\n      - {after: 20s, emit: timer.rang}\n"},
				[3]string{"customer/schema.yaml", "outputs: [reply.sent,", "outputs: [timer.rang, reply.sent,"},
				[3]string{"customer/events.yaml", "reply.sent:", "timer.rang:\nreply.sent:"})
			files["agents.yaml"] = "clerk:\n  role: clerk\n  intent: prompts/clerk.md\n  model: resume-model\n  subscriptions: [task.given, timer.rang]\n  emit_events: [task.done]\n"
			files["prompts/clerk.md"] = "Do the task.\n"
			s := newChangingShopWith(t, backend, files)
			// hold keeps the model busy with one message, lets another arrive, and
			// pauses the run, so that what the model answers and what arrived wait.
			hold := func(run, event string, payload map[string]any, arrived func() bool) {
				t.Helper()
				s.hold(&s.modelGate)
				calls := len(s.model.Requests())
				s.publish(run, event, payload)
				waitChangingShop(t, "the model is asked", func() bool { return len(s.model.Requests()) > calls })
				waitChangingShop(t, "the other message is there", arrived)
				s.control("pause", run)
				s.release(&s.modelGate)
				waitChangingShop(t, "the model's answer waits", func() bool {
					summary, err := s.summarize(t.Context(), run)
					if err != nil {
						t.Fatal(err)
					}
					return summary.Pending > 0 && summary.InProgress == 0
				})
			}
			nothing := func() bool { return true }
			s.say("", "one")
			s.publish("", "chat.hello", map[string]any{"customer": "hal"})
			s.quiet("")
			s.control("pause", s.run)

			var rang string // a fork of a fork, paused with the messages of two timers waiting
			s.row("timer messages of customers who got nothing in the fork", func() {
				first := s.fork("")
				s.control("pause", first)
				rang = s.fork(first)
				hold(rang, "task.given", map[string]any{}, func() bool {
					var sent struct {
						Events []json.RawMessage `json:"events"`
					}
					requireServedJSONRPCResult(t, s.endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": rang, "event_name": "customer/timer.rang"}, "limit": 10}, &sent)
					return len(sent.Events) == 2
				})
				if done := s.instances(rang)["shop"].Fields["done"]; done != float64(0) {
					t.Fatalf("a timer's message was handled before the fork: done=%v", done)
				}
				third := s.fork(rang)
				s.quiet(third)
				if done := s.instances(third)["shop"].Fields["done"]; done != float64(3) {
					t.Fatalf("done=%v, want the task and both timers' messages once each", done)
				}
				s.goesOn(third, "one", 2)
				// Let the timers pass in the original too, so that they don't
				// go off in the rows below.
				s.back(third)
				waitChangingShop(t, "the timers have passed", func() bool { return s.instances("")["shop"].Fields["done"] == float64(2) })
				s.quiet("")
				s.control("pause", s.run)
			})
			s.row("an answer that the main flow hasn't handled", func() {
				first := s.fork("")
				hold(first, "chat.message", map[string]any{"customer": "one"}, nothing)
				s.wantReplies("the answer waits", first, 2)
				second := s.fork(first)
				s.quiet(second)
				s.wantReplies("the waiting answer is handled once", second, 3)
				s.goesOn(second, "one", 3)
			})
			var live string
			s.row("a message inside the customer's own flow", func() {
				first := s.fork("")
				wrote := false
				hold(first, "chat.message", map[string]any{"customer": "one"}, func() bool {
					if !wrote {
						wrote = true
						s.publish(first, "chat.message", map[string]any{"customer": "one"})
					}
					return s.instances(first)["one"].Fields["seen"] == float64(3)
				})
				s.wantReplies("both answers wait", first, 2)
				second := s.fork(first)
				s.quiet(second)
				s.wantReplies("each message is answered once", second, 4)
				s.goesOn(second, "one", 4)
				live = second
			})

			// The timer messages of the first row still wait here, too. Of hal
			// nothing else is in this fork, and the message that took hal in
			// before it has no input any more.
			s.restartWith(withoutHello(t, files))
			s.row("a waiting message whose customer can't be found is refused", func() {
				var logs synchronizedBuffer
				usual := log.Writer()
				log.SetOutput(io.MultiWriter(usual, &logs))
				defer log.SetOutput(usual)
				s.refusesFork(rang, "--source", s.root)
				hal := s.instances(rang)["hal"].Path
				if said := logs.String(); hal == "" || !strings.Contains(said, "fork refused: these flow instances have waiting messages") || !strings.Contains(said, hal) {
					t.Fatalf("the log doesn't name %q: %s", hal, said)
				}
				s.control("pause", live)
				s.control("continue", rang)
				s.quiet(rang)
				if done := s.instances(rang)["shop"].Fields["done"]; done != float64(3) {
					t.Fatalf("done=%v after the refusal, want the task and both timers' messages once each", done)
				}
				s.goesOn(rang, "one", 2)
			})
			s.stop()
		})
	}
}

// The store is damaged by hand: the server itself doesn't write such a record.
func TestForkOfForkRefusesDamagedRecordBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			s := newChangingShopWith(t, backend, forkOfForkShop(t))
			s.say("", "one")
			first := s.fork("")
			s.goesOn(first, "one", 2)
			s.stop()
			driver, location := "sqlite", s.sqlite
			if s.dsn != "" {
				driver, location = "postgres", s.dsn
			}
			if err := storetest.DamageForkDeliveryRun(t.Context(), driver, location, first); err != nil {
				t.Fatal(err)
			}
			s.start()
			s.refusesFork(first)
			s.control("pause", first)
			s.control("continue", first)
			s.goesOn(first, "one", 3)
			s.stop()
		})
	}
}
