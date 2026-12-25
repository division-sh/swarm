package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
)

// earlierAgent holds the moment at which a new life has begun in the store and
// the server still runs the agent of the earlier one: the message that began it
// waits until that agent has got the other message and given it back.
type earlierAgent struct {
	runtimebus.DeliveryContinuationOwner
	mu       sync.Mutex
	gaveBack chan struct{} // nil while nothing is watched
}

func (e *earlierAgent) Acquire(id string) (worklifetime.DeliveryAcquisition, error) {
	result, err := e.DeliveryContinuationOwner.Acquire(id)
	if carrier, acquired := result.Acquired(); acquired && err == nil {
		return worklifetime.AcquiredDelivery(earlierAgentCarrier{carrier, e}), nil
	}
	return result, err
}

type earlierAgentCarrier struct {
	worklifetime.DeliveryContinuation
	owner *earlierAgent
}

func (c earlierAgentCarrier) Resolve(ctx context.Context, intent worklifetime.DeliveryContinuationIntent) (worklifetime.DeliveryContinuationResolution, error) {
	result, err := c.DeliveryContinuation.Resolve(ctx, intent)
	c.owner.mu.Lock()
	defer c.owner.mu.Unlock()
	// Only a receiver that didn't take a queued message up returns it like this.
	if intent == worklifetime.DeliveryContinuationReturn && c.owner.gaveBack != nil {
		close(c.owner.gaveBack)
		c.owner.gaveBack = nil
	}
	return result, err
}

// watch returns what holds the message that began the new life.
func (e *earlierAgent) watch(t *testing.T) func() {
	gaveBack := make(chan struct{})
	e.mu.Lock()
	e.gaveBack = gaveBack
	e.mu.Unlock()
	return func() {
		select {
		case <-gaveBack:
		case <-time.After(30 * time.Second):
			t.Errorf("the earlier life's agent never got the other message")
		}
	}
}

var letterWords = regexp.MustCompile(`letter-\d+-[a-z]+`)

// lettersTold names the letters in a model request, the newest last. It is
// empty for the request that only brings a tool's result.
func lettersTold(request llmapi.Request) ([]string, error) {
	var body struct {
		Messages []struct{ Role, Content string }
	}
	if err := json.Unmarshal(request.Body, &body); err != nil {
		return nil, err
	}
	if len(body.Messages) == 0 || body.Messages[len(body.Messages)-1].Role == "tool" {
		return nil, nil
	}
	var told []string
	for _, message := range body.Messages {
		if message.Role == "user" {
			told = append(told, letterWords.FindAllString(message.Content, -1)...)
		}
	}
	return told, nil
}

// A customer whose flow has ended comes back with two messages at the same
// moment. Both are held until they have planned the next life, so one of them
// must lose it. The flow starts over once and handles both in that life. A card
// of the earlier life is refused at that very moment too, and a message stored
// for the earlier life is refused once the next one has begun. If an agent
// receives the two, the new life's agent answers each of them once, although
// one was handed to the earlier life's agent first.
func TestServedReturningCustomersMessagesAtOnceBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			secret := a9SetRawIngressCredential(t)
			file, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"desk.webhook_signing_secret", "telegram.telegram_bot_token", "OPENAI_COMPATIBLE_API_KEY"} {
				if err := file.Set(t.Context(), key, secret); err != nil {
					t.Fatal(err)
				}
			}
			root := filepath.Join(t.TempDir(), "shop")
			const trigger = "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {json_path: $.sender, required: true}\nevent_name: {literal: raw}\n"
			const count = "    data_accumulation:\n      writes: [{target_field: runs, value: state.runs + 1}]\n"
			for path, source := range map[string]string{
				"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":            "note.asked:\n  customer: text\nletter.asked:\n  customer: text\n  letter: text\nvisit.asked:\n  customer: text\nvisit.ended:\n  customer: text\naccount.opened:\n  account: text\naccount.ended:\n  account: text\n",
				"schema.yaml":            "stages: []\ninputs: [note.asked, letter.asked, visit.asked, visit.ended, account.opened, account.ended, inbound.partner.raw, inbound.desk.raw]\noutputs: [note.asked, letter.asked, visit.asked, visit.ended, account.opened, account.ended]\nconnect:\n  - {event: note.asked, from: ., to: chat, resolution: select-or-create}\n  - {event: letter.asked, from: ., to: chat, resolution: select-or-create}\n  - {event: visit.asked, from: ., to: chat, resolution: select-or-create}\n  - {event: visit.ended, from: ., to: chat, resolution: select-or-create}\n  - {event: account.opened, from: ., to: accounts, resolution: create}\n  - {event: account.ended, from: ., to: accounts, resolution: select-or-create}\n  - {event: inbound.partner.raw, from: ., to: jobs, resolution: select-or-create, key_from: payload.provider_event_id}\n  - {event: inbound.desk.raw, from: ., to: chat, resolution: select-or-create, key_from: payload.provider_event_type}\n  - {event: job.done, from: jobs, to: chat, resolution: select-or-create}\n",
				"policy.yaml":            "operator_account: '4242'\n",
				"partner/manifest.yaml":  "version: 1.0.0\nplatform_version: '*'\n",
				"desk/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"partner/trigger.yaml":   trigger,
				"desk/trigger.yaml":      trigger,
				"jobs/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"jobs/schema.yaml":       "instance: job\nstages: []\ninputs: [inbound.partner.raw]\noutputs: [job.done]\n",
				"jobs/state.yaml":        "job: text\n",
				"jobs/events.yaml":       "job.done:\n  customer: text\n",
				"jobs/nodes.yaml":        "worker:\n  inbound.partner.raw:\n    emit: {event: job.done, fields: {customer: payload.provider_event_type}}\n",
				"chat/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"chat/schema.yaml":       "instance: customer\nstages:\n  open: {}\n  asking:\n    gate:\n      decision: keep\n      outcomes:\n        approve: {advances_to: closed}\n  closed: {final: true}\ninputs: [note.asked, letter.asked, visit.asked, visit.ended, job.done, inbound.desk.raw]\n",
				"chat/state.yaml":        "customer: text\nruns: 0\n",
				"chat/agents.yaml":       "reader:\n  role: reader\n  model: regular\n  subscriptions: [note.asked]\n  intent: {inline: 'Read the note.'}\nwriter:\n  role: writer\n  model: regular\n  memory: true\n  subscriptions: [letter.asked]\n  emit_events: [letter.answered]\n  intent: {inline: 'Answer the letter.'}\n",
				"chat/events.yaml":       "letter.answered:\n  answer: text\n",
				"chat/nodes.yaml":        "keeper:\n  note.asked:\n    advances_to: asking\n  visit.ended:\n    advances_to: closed\n  visit.asked:\n" + count + "  letter.answered:\n" + count + "  job.done:\n" + count + "  inbound.desk.raw:\n" + count,
				"accounts/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"accounts/schema.yaml":   "instance: account\nstages:\n  open: {}\n  closed: {final: true}\ninputs: [account.opened, account.ended]\n",
				"accounts/state.yaml":    "account: text\nruns: 0\n",
				"accounts/nodes.yaml":    "clerk:\n  account.ended:\n    advances_to: closed\n  account.opened:\n" + count,
			} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), source)
			}
			// The gate needs a chat to ask in.
			if _, err := packartifact.ImportEmbeddedPack(root, "telegram", packfixture.EmbeddedBase(t)); err != nil {
				t.Fatal(err)
			}
			denyProviderJourneyExternalNetwork(t)
			model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", secret, func(request llmapi.Request) (llmapi.Reply, error) {
				reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "fixture-model", Text: "Noted.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
				told, err := lettersTold(request)
				if len(told) != 0 {
					reply.Tools = []llmapi.ToolCall{{ID: "answer-" + reply.ID, Name: "emit_letter_answered", Arguments: json.RawMessage(fmt.Sprintf(`{"answer":%q}`, told[len(told)-1]))}}
				}
				return reply, err
			})
			opts, start := clockDeploymentHarness(t, backend, root)
			configureProviderJourneyLLM(t, opts.ConfigPath, "openai_compatible", model.URL)
			barrier := &firstEventsBarrier{}
			barrier.expect(0)
			barrier.install(t)
			earlier := &earlierAgent{}
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("server shutdown=%d", code)
				}
			})
			rt := servedTestProcessRuntime(t, process)
			earlier.DeliveryContinuationOwner = rt.Bus.DeliveryContinuationOwner()
			if err := rt.Bus.SetDeliveryContinuationOwner(earlier); err != nil {
				t.Fatal(err)
			}
			runs, err := readServedLandingRuns(t.Context(), rt)
			if err != nil || len(runs) != 1 {
				t.Fatalf("landing run=%+v err=%v", runs, err)
			}
			runID := runs[0].RunID
			publish := func(t *testing.T, name, key, value string) string {
				t.Helper()
				return requireServedEventPublishRPCResult(t, served.Endpoint, map[string]any{"run_id": runID, "bundle_hash": served.BundleHash, "event_name": name, "payload": map[string]any{key: value}}).EventID
			}
			// settled waits until every receiver of a message has finished with it.
			settled := func(t *testing.T, eventID string, receivers int) {
				t.Helper()
				var event operatorread.OperatorEventFull
				for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
					requireServedJSONRPCResult(t, served.Endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
					finished := 0
					for _, delivery := range event.Deliveries {
						if delivery.Status == "delivered" {
							finished++
						}
					}
					if finished == receivers {
						return
					}
				}
				t.Fatalf("%s isn't finished: %+v", event.EventName, event.Deliveries)
			}
			givenUpBefore := 0 // by the rounds before this one
			// receiver waits until the one instance of a key is as wanted.
			receiver := func(t *testing.T, flow, key, value, stage string, life int64, handled float64) pipeline.WorkflowInstance {
				t.Helper()
				var found []pipeline.WorkflowInstance
				var ran any
				for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
					instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
					if err != nil {
						t.Fatal(err)
					}
					found = nil
					for _, instance := range instances {
						if instance.WorkflowName != flow {
							continue
						}
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": instance.EntityID}, &entity)
						if entity.Fields[key] == value {
							found, ran = append(found, instance), entity.Fields["runs"]
						}
					}
					if len(found) == 1 && found[0].CurrentState == stage && found[0].Life == life && ran == handled {
						return found[0]
					}
					if givenUp := servedGivenUpDeliveries(t, served.Endpoint, runID); len(givenUp) > givenUpBefore {
						t.Fatalf("%s %s: given up %v", flow, value, givenUp[givenUpBefore:])
					}
				}
				t.Fatalf("%s %s: receivers=%+v handled=%v, want stage %s, life %d, handled %v", flow, value, found, ran, stage, life, handled)
				return pipeline.WorkflowInstance{}
			}
			webhook := func(ctx context.Context, trigger, customer string, message int) string {
				code, answer, err := a9SignedRawIngress(ctx, strings.TrimSuffix(served.Endpoint, "/v1/rpc")+"/webhooks/shop/"+trigger, secret, fmt.Sprintf(`{"delivery_id":"%s-%d","sender":%q}`, customer, message, customer))
				if err != nil || code != http.StatusAccepted {
					return fmt.Sprintf("%d %s %v", code, answer, err)
				}
				return ""
			}
			cliConfig := writeTestVerifyRuntimeConfig(t)
			for index, way := range []struct {
				name string
				send func(ctx context.Context, customer string, message int) string
			}{
				{"webhook through a step", func(ctx context.Context, customer string, message int) string {
					return webhook(ctx, "partner", customer, message)
				}},
				{"webhook", func(ctx context.Context, customer string, message int) string {
					return webhook(ctx, "desk", customer, message)
				}},
				{"command line", func(ctx context.Context, customer string, _ int) string {
					// runServedCLICommand would let the second wait for the first.
					var out, errOut bytes.Buffer
					if code := executeCLI(ctx, []string{"event", "publish", "visit.asked", "--payload-json", fmt.Sprintf(`{"customer":%q}`, customer),
						"--api-server", strings.TrimSuffix(served.Endpoint, "/v1/rpc"), "--config", cliConfig}, &out, &errOut, nil); code != 0 {
						return fmt.Sprintf("exit %d %s", code, errOut.String())
					}
					return ""
				}},
			} {
				t.Run(way.name, func(t *testing.T) {
					givenUpBefore = len(servedGivenUpDeliveries(t, served.Endpoint, runID))
					customer := fmt.Sprint(9001 + index)
					publish(t, "visit.asked", "customer", customer)
					first := receiver(t, "chat", "customer", customer, "open", 1, 1)
					note := publish(t, "note.asked", "customer", customer)
					receiver(t, "chat", "customer", customer, "asking", 1, 1)
					settled(t, note, 2)
					var cards cursorMailboxPage
					requireServedJSONRPCResult(t, served.Endpoint, "mailbox.list", map[string]any{"run_id": runID, "status": "pending"}, &cards)
					if len(cards.Items) != 1 {
						t.Fatalf("pending cards=%+v", cards.Items)
					}
					card := cards.Items[0].Card.CardID
					settled(t, publish(t, "visit.ended", "customer", customer), 1)
					receiver(t, "chat", "customer", customer, "closed", 1, 1)
					earlierCardIsRefused := func(when string) {
						_, errOut, code := runServedCLICommand(t, served.Endpoint, []string{"mailbox", "decide", card, "approve"})
						if code == 0 || !strings.Contains(errOut, "MAILBOX_CARD_SUPERSEDED") {
							t.Errorf("%s: the earlier life's card answered exit=%d %s", when, code, errOut)
						}
					}
					barrier.expect(2)
					var senders sync.WaitGroup
					for message := range 2 {
						senders.Go(func() {
							if refusal := way.send(t.Context(), customer, message); refusal != "" {
								t.Errorf("message %d was refused: %s", message, refusal)
							}
						})
					}
					barrier.between(t, func() { earlierCardIsRefused("while it starts over") })
					senders.Wait()
					second := receiver(t, "chat", "customer", customer, "open", 2, 2)
					if second.EntityID != first.EntityID {
						t.Fatal("the returning customer became another one")
					}
					if losers, plans := barrier.outcome(); losers != 1 || plans != 2 {
						t.Errorf("losers=%d plans of a new life=%d, want 1 and 2", losers, plans)
					}
					earlierCardIsRefused("after it started over")
					turns := len(model.Requests())
					replay := requestServedJSONRPC(t, served.Endpoint, "event.replay", map[string]any{"event_id": note, "idempotency_key": "again-" + customer})
					if replay.Error == nil || replay.Error.Data["code"] != "EVENT_REPLAY_NOT_ELIGIBLE" {
						t.Errorf("the earlier life's message was replayed: %s %+v", replay.Result, replay.Error)
					}
					receiver(t, "chat", "customer", customer, "open", 2, 2)
					if got := len(model.Requests()); got != turns {
						t.Errorf("the refused message reached the agent: %d turns, want %d", got, turns)
					}
				})
			}
			t.Run("an agent receives them", func(t *testing.T) {
				givenUpBefore = len(servedGivenUpDeliveries(t, served.Endpoint, runID))
				const customer = "9101"
				write := func(letter string) (string, error) {
					response := requestServedJSONRPCWithTimeout(t, served.Endpoint, "event.publish", map[string]any{"run_id": runID, "bundle_hash": served.BundleHash, "event_name": "letter.asked", "payload": map[string]any{"customer": customer, "letter": letter}}, time.Minute)
					if response.Error != nil {
						return "", fmt.Errorf("%s was refused: %+v", letter, response.Error)
					}
					var published struct {
						EventID string `json:"event_id"`
					}
					return published.EventID, json.Unmarshal(response.Result, &published)
				}
				first, err := write("letter-1-old")
				if err != nil {
					t.Fatal(err)
				}
				settled(t, first, 1)
				receiver(t, "chat", "customer", customer, "open", 1, 1)
				settled(t, publish(t, "visit.ended", "customer", customer), 1)
				receiver(t, "chat", "customer", customer, "closed", 1, 1)
				turns := len(model.Requests())

				barrier.expect(2)
				barrier.mu.Lock()
				barrier.begun = earlier.watch(t)
				barrier.mu.Unlock()
				defer func() {
					barrier.mu.Lock()
					defer barrier.mu.Unlock()
					barrier.begun = nil
				}()
				letters := []string{"letter-2-new", "letter-3-new"}
				ids, refusals := make([]string, 2), make([]error, 2)
				var senders sync.WaitGroup
				for index, letter := range letters {
					senders.Go(func() { ids[index], refusals[index] = write(letter) })
				}
				barrier.between(t, func() {})
				senders.Wait()
				if err := errors.Join(refusals...); err != nil {
					t.Fatal(err)
				}
				for _, id := range ids {
					settled(t, id, 1)
				}
				receiver(t, "chat", "customer", customer, "open", 2, 2)
				if losers, plans := barrier.outcome(); losers != 1 || plans != 2 {
					t.Errorf("losers=%d plans of a new life=%d, want 1 and 2", losers, plans)
				}
				asked := map[string]int{}
				for _, request := range model.Requests()[turns:] {
					told, err := lettersTold(request)
					if err != nil {
						t.Fatal(err)
					}
					if len(told) != 0 {
						asked[told[len(told)-1]]++
					}
					if slices.Contains(told, "letter-1-old") {
						t.Errorf("the new life's agent was told %v", told)
					}
				}
				if asked[letters[0]] != 1 || asked[letters[1]] != 1 || len(asked) != 2 {
					t.Errorf("the model was asked %v, want each letter once", asked)
				}
			})
			t.Run("create", func(t *testing.T) {
				givenUpBefore = len(servedGivenUpDeliveries(t, served.Endpoint, runID))
				publish(t, "account.opened", "account", "ann")
				receiver(t, "accounts", "account", "ann", "open", 1, 1)
				settled(t, publish(t, "account.ended", "account", "ann"), 1)
				receiver(t, "accounts", "account", "ann", "closed", 1, 1)
				barrier.expect(2)
				refused := make(chan string, 2)
				var senders sync.WaitGroup
				for range 2 {
					senders.Go(func() {
						if response := requestServedJSONRPCWithTimeout(t, served.Endpoint, "event.publish", map[string]any{"run_id": runID, "bundle_hash": served.BundleHash, "event_name": "account.opened", "payload": map[string]any{"account": "ann"}}, 30*time.Second); response.Error != nil {
							refused <- fmt.Sprintf("%+v", response.Error)
						}
					})
				}
				barrier.between(t, func() {})
				senders.Wait()
				close(refused)
				var refusals []string
				for refusal := range refused {
					refusals = append(refusals, refusal)
				}
				if len(refusals) != 1 || !strings.Contains(refusals[0], "instance_restarted") {
					t.Fatalf("refused creates=%v, want one", refusals)
				}
				receiver(t, "accounts", "account", "ann", "open", 2, 1)
			})
			requireServedRunStatus(t, served.Endpoint, runID, "live")
		})
	}
}

// servedGivenUpDeliveries names what the public diagnosis calls given up.
func servedGivenUpDeliveries(t *testing.T, endpoint, runID string) []string {
	t.Helper()
	var diagnosis struct {
		Failed []operatorread.RunDebugFailureDelivery `json:"failed_deliveries"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis)
	var givenUp []string
	for _, delivery := range diagnosis.Failed {
		if delivery.Status == "dead_letter" {
			givenUp = append(givenUp, fmt.Sprintf("%s to %s: %+v", delivery.EventName, delivery.SubscriberID, *delivery.Failure))
		}
	}
	return givenUp
}
