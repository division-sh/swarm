package serveapp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
)

// firstEventsBarrier holds the expected number of publications or steps that
// would construct a watched receiver until the test releases them, so the
// losers are certain.
type firstEventsBarrier struct {
	mu                sync.Mutex
	senders, attempts int
	rolledBack        int
	planned, release  chan struct{}
	begun             func() // runs when a publication has stored its receiver, before the server goes on with it
}

func (b *firstEventsBarrier) expect(senders int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.senders, b.attempts, b.rolledBack = senders, 0, 0
	b.planned, b.release = make(chan struct{}), make(chan struct{})
}

// between runs once every sender has planned and before any of them commits.
func (b *firstEventsBarrier) between(t *testing.T, run func()) {
	t.Helper()
	defer close(b.release)
	select {
	case <-b.planned:
		run()
	case <-time.After(time.Minute):
		t.Errorf("not every sender planned its receiver")
	}
}

func (b *firstEventsBarrier) hold(ctx context.Context, publications ...runtimebus.PublicationCommand) error {
	constructs := false
	for _, publication := range publications {
		for _, activation := range publication.Activations {
			switch activation.Identity.TemplateID {
			case "chat", "accounts", "customers":
				constructs = true
			}
		}
	}
	if !constructs {
		return nil
	}
	b.mu.Lock()
	b.attempts++
	if b.attempts == b.senders {
		close(b.planned)
	}
	release, held := b.release, b.attempts <= b.senders
	b.mu.Unlock()
	if !held {
		return nil
	}
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *firstEventsBarrier) lost(rolledBack bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rolledBack {
		b.rolledBack++
	}
}

func (b *firstEventsBarrier) install(t *testing.T) {
	t.Helper()
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		projection := previous(owner)
		wrapped := &firstEventsStore{projection.deps.EventStore.(firstEventsRoles), b}
		projection.deps.EventStore, projection.deps.WorkflowPersistence = wrapped, pipeline.NewWorkflowPersistence(wrapped)
		projection.deps.InboundStore = &firstEventsInbound{projection.deps.InboundStore.(firstEventsInboundRoles), b}
		return projection
	}
	t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
}

func (b *firstEventsBarrier) outcome() (losers, plans int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rolledBack, b.attempts
}

func (b *firstEventsBarrier) publish(ctx context.Context, owner runtimebus.APIEventPublicationCommitOwner, command runtimebus.APIEventPublicationCommand) (runtimebus.CommittedAPIEventPublication, error) {
	if err := b.hold(ctx, command.Publication); err != nil {
		return runtimebus.CommittedAPIEventPublication{}, err
	}
	result, err := owner.CommitAPIEventPublication(ctx, command)
	b.lost(result.Publication.RolledBackConstruction != nil)
	b.mu.Lock()
	begun := b.begun
	b.mu.Unlock()
	if begun != nil && err == nil && len(result.Publication.Activations) != 0 {
		begun()
	}
	return result, err
}

func (b *firstEventsBarrier) step(ctx context.Context, owner pipeline.WorkflowEngineMutationOwner, command pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	var publications []runtimebus.PublicationCommand
	for _, plan := range command.Publications {
		publications = append(publications, plan.(runtimebus.EnginePublicationPlan).PublicationCommand())
	}
	if err := b.hold(ctx, publications...); err != nil {
		return pipeline.CommittedWorkflowEngineMutation{}, err
	}
	result, err := owner.CommitWorkflowEngineMutation(ctx, command)
	b.lost(result.RolledBackConstruction != nil)
	return result, err
}

// firstEventsInbound holds the webhooks that go straight to a watched receiver.
type firstEventsInbound struct {
	firstEventsInboundRoles
	barrier *firstEventsBarrier
}

type firstEventsInboundRoles interface {
	inboundpublication.Runner
	HasCurrentChannelInputDraft(context.Context, operatorchannel.InboundText, time.Time) (bool, error)
}

func (s *firstEventsInbound) CommitInboundPublication(ctx context.Context, command inboundpublication.CommitCommand) (inboundpublication.CommitResult, error) {
	if err := s.barrier.hold(ctx, command.Publications...); err != nil {
		return inboundpublication.CommitResult{}, err
	}
	result, err := s.firstEventsInboundRoles.CommitInboundPublication(ctx, command)
	s.barrier.lost(result.RolledBackConstruction != nil)
	return result, err
}

type firstEventsRoles interface {
	publicationAuditStore
	runlifecycle.LandingRunReader
	ListDecisionCards(context.Context, decisioncard.ListOptions) ([]decisioncard.ListItem, string, error)
	InspectSnapshot(context.Context, func(context.Context) error) error
}

type firstEventsStore struct {
	firstEventsRoles
	barrier *firstEventsBarrier
}

func (s *firstEventsStore) CommitAPIEventPublication(ctx context.Context, command runtimebus.APIEventPublicationCommand) (runtimebus.CommittedAPIEventPublication, error) {
	return s.barrier.publish(ctx, s.firstEventsRoles, command)
}

func (s *firstEventsStore) CommitWorkflowEngineMutation(ctx context.Context, command pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	return s.barrier.step(ctx, s.firstEventsRoles, command)
}

// Five first events for one new customer all plan the same receiver: two are
// published, two emitted by a step and one by a card's decision. Each is kept
// once, every sender gets its ordinary answer and no handler reruns. Then a
// fan-out constructs twenty customers while two of them write for the first
// time, and a declared create still refuses its second instance.
func TestServedConcurrentFirstEventsElectOneReceiverBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := t.TempDir()
			for path, source := range map[string]string{
				"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":            "question.asked:\n  customer: text\njob.asked:\n  job: text\n  customer: text\nreview.asked:\n  review: text\nbatch.asked:\n  batch: text\n  customers: [text]\naccount.opened:\n  account: text\n",
				"schema.yaml":            "stages: []\ninputs: [question.asked, job.asked, review.asked, batch.asked, account.opened]\noutputs: [question.asked, job.asked, review.asked, batch.asked, account.opened]\nconnect:\n  - {event: batch.asked, from: ., to: mailer, resolution: select-or-create}\n  - {event: item.due, from: mailer, to: chat, resolution: select-or-create}\n  - {event: account.opened, from: ., to: accounts, resolution: create}\n  - {event: question.asked, from: ., to: chat, resolution: select-or-create}\n  - {event: job.asked, from: ., to: jobs, resolution: select-or-create}\n  - {event: review.asked, from: ., to: reviews, resolution: select-or-create}\n  - {event: job.done, from: jobs, to: chat, resolution: select-or-create}\n  - {event: case.opened, from: reviews, to: chat, resolution: select-or-create}\n",
				"chat/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"chat/schema.yaml":       "instance: customer\nstages: []\ninputs: [question.asked, job.done, case.opened, item.due]\n",
				"chat/state.yaml":        "customer: text\nseen: 0\n",
				"chat/nodes.yaml":        "keeper:\n  question.asked:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n  job.done:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n  case.opened:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n  item.due:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n",
				"jobs/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"jobs/schema.yaml":       "instance: job\nstages: []\ninputs: [job.asked]\noutputs: [job.done]\n",
				"jobs/state.yaml":        "job: text\nruns: 0\n",
				"jobs/events.yaml":       "job.done:\n  customer: text\n",
				"jobs/nodes.yaml":        "worker:\n  job.asked:\n    data_accumulation:\n      writes: [{target_field: runs, value: state.runs + 1}]\n    emit:\n      event: job.done\n      fields: {customer: payload.customer}\n",
				"reviews/manifest.yaml":  "version: 1.0.0\nplatform_version: '*'\n",
				"reviews/schema.yaml":    "instance: review\nstages:\n  new: {}\n  waiting:\n    gate:\n      decision: open_case\n      outcomes:\n        approve:\n          input:\n            customer: {type: text, required: true}\n          advances_to: done\n          emit:\n            event: case.opened\n            fields: {customer: decision.customer}\n  done: {final: true}\ninputs: [review.asked]\noutputs: [case.opened]\n",
				"reviews/state.yaml":     "review: text\n",
				"reviews/events.yaml":    "case.opened:\n  customer: text\n",
				"reviews/nodes.yaml":     "clerk:\n  review.asked:\n    advances_to: waiting\n",
				"mailer/manifest.yaml":   "version: 1.0.0\nplatform_version: '*'\n",
				"mailer/schema.yaml":     "instance: batch\nstages:\n  new: {}\n  sent: {final: true}\ninputs: [batch.asked]\noutputs: [item.due]\n",
				"mailer/state.yaml":      "batch: text\ncustomers: [text]\n",
				"mailer/events.yaml":     "item.due:\n  customer: text\n",
				"mailer/nodes.yaml":      "sender:\n  batch.asked:\n    data_accumulation:\n      writes: [{source_field: customers, target_field: customers}]\n    advances_to: sent\n    fan_out:\n      items_from: state.customers\n      as: person\n      emit:\n        event: item.due\n        fields: {customer: person}\n",
				"accounts/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"accounts/schema.yaml":   "instance: account\nstages: []\ninputs: [account.opened]\n",
				"accounts/state.yaml":    "account: text\nseen: 0\n",
				"accounts/nodes.yaml":    "clerk:\n  account.opened:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n",
			} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), source)
			}
			if _, err := packartifact.ImportEmbeddedPack(filepath.Join(root, "reviews"), "telegram", packfixture.EmbeddedBase(t)); err != nil {
				t.Fatal(err)
			}
			credentials := filepath.Join(t.TempDir(), "credentials.json")
			t.Setenv("SWARM_CREDENTIALS_FILE", credentials)
			writeChannelOnboardingLiveToolCredentials(t, credentials)
			_, start := clockDeploymentHarness(t, backend, root)
			barrier := &firstEventsBarrier{}
			barrier.expect(5)
			barrier.install(t)
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("server shutdown=%d", code)
				}
			})
			rt := servedTestProcessRuntime(t, process)
			publish := func(name, key string, payload map[string]any) map[string]any {
				return map[string]any{"bundle_hash": served.BundleHash, "event_name": name, "payload": payload, "idempotency_key": key}
			}
			// Two waiting cards: one is decided, the other keeps this run open.
			runID := requireServedEventPublishRPCResult(t, served.Endpoint, publish("review.asked", "review", map[string]any{"review": "one"})).RunID
			open := publish("review.asked", "open", map[string]any{"review": "open"})
			open["run_id"] = runID
			requireServedEventPublishRPCResult(t, served.Endpoint, open)
			var cards cursorMailboxPage
			for deadline := time.Now().Add(10 * time.Second); len(cards.Items) < 2 && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
				requireServedJSONRPCResult(t, served.Endpoint, "mailbox.list", map[string]any{"run_id": runID, "status": "pending"}, &cards)
			}
			if len(cards.Items) != 2 {
				t.Fatalf("pending cards=%+v", cards.Items)
			}
			cardID := cards.Items[0].Card.CardID
			var senders sync.WaitGroup
			send := func(method string, params map[string]any) {
				params["run_id"] = runID
				senders.Go(func() {
					if response := requestServedJSONRPCWithTimeout(t, served.Endpoint, method, params, 30*time.Second); response.Error != nil {
						t.Errorf("%s was refused: %+v", method, response.Error)
					}
				})
			}
			for _, key := range []string{"one", "two"} {
				send("event.publish", publish("question.asked", "question-"+key, map[string]any{"customer": "ann"}))
				send("event.publish", publish("job.asked", "job-"+key, map[string]any{"customer": "ann", "job": key}))
			}
			senders.Go(func() {
				out, errOut, code := runServedCLICommand(t, served.Endpoint, []string{"mailbox", "decide", cardID, "approve", "--input", "customer=ann"})
				if code != 0 || out != "Decided: approve (card "+cardID+")\n" {
					t.Errorf("decision answered the operator with exit=%d out=%q err=%q", code, out, errOut)
				}
			})
			barrier.between(t, func() {})
			senders.Wait()

			var chat, jobs []pipeline.WorkflowInstance
			var seen any
			deadline := time.Now().Add(15 * time.Second)
			for {
				instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
				if err != nil {
					t.Fatal(err)
				}
				chat, jobs = nil, nil
				for _, instance := range instances {
					switch instance.WorkflowName {
					case "chat":
						chat = append(chat, instance)
					case "jobs":
						jobs = append(jobs, instance)
					}
				}
				if len(chat) == 1 {
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": chat[0].EntityID}, &entity)
					seen = entity.Fields["seen"]
				}
				if seen == float64(5) || time.Now().After(deadline) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if len(chat) != 1 || seen != float64(5) {
				t.Fatalf("first events lost or split: receivers=%d seen=%v", len(chat), seen)
			}
			if len(jobs) != 2 {
				t.Fatalf("steps=%d want=2", len(jobs))
			}
			for _, job := range jobs {
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": job.EntityID}, &entity)
				if entity.Fields["runs"] != float64(1) {
					t.Fatalf("handler reran or lost its state: %+v", entity.Fields)
				}
			}
			var page operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, served.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 100}, &page)
			results := 0
			for _, event := range page.Events {
				if strings.HasSuffix(event.EventName, "job.done") || strings.HasSuffix(event.EventName, "case.opened") {
					results++
				}
			}
			if losers, plans := barrier.outcome(); results != 3 || losers != 4 || plans != 5 {
				t.Fatalf("results=%d losers=%d constructor plans=%d, want 3, 4 and 5", results, losers, plans)
			}

			// seenByCustomer waits for the wanted number of handled events.
			seenByCustomer := func(want float64) (map[any]any, int, int) {
				for deadline := time.Now().Add(time.Minute); ; time.Sleep(200 * time.Millisecond) {
					instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
					if err != nil {
						t.Fatal(err)
					}
					seen, total, chats, accounts := map[any]any{}, float64(0), 0, 0
					for _, instance := range instances {
						if instance.WorkflowName == "accounts" {
							accounts++
						}
						if instance.WorkflowName != "chat" {
							continue
						}
						chats++
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": instance.EntityID}, &entity)
						count, _ := entity.Fields["seen"].(float64)
						seen[entity.Fields["customer"]] = count
						total += count
					}
					if total == want || time.Now().After(deadline) {
						return seen, chats, accounts
					}
				}
			}
			var customers []any
			for index := range 20 {
				customers = append(customers, fmt.Sprintf("c%d", index))
			}
			barrier.expect(4)
			refused := make(chan string, 2)
			for index, customer := range []string{"c7", "c13"} {
				send("event.publish", publish("question.asked", "first-"+customer, map[string]any{"customer": customer}))
				account := publish("account.opened", fmt.Sprintf("account-%d", index), map[string]any{"account": "ann"})
				account["run_id"] = runID
				senders.Go(func() {
					if response := requestServedJSONRPCWithTimeout(t, served.Endpoint, "event.publish", account, 30*time.Second); response.Error != nil {
						refused <- fmt.Sprintf("%+v", response.Error)
					}
				})
			}
			barrier.between(t, func() {
				batch := publish("batch.asked", "batch", map[string]any{"batch": "one", "customers": customers})
				batch["run_id"] = runID
				requireServedEventPublishRPCResult(t, served.Endpoint, batch)
				for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
					instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
					chats := 0
					for _, instance := range instances {
						if instance.WorkflowName == "chat" {
							chats++
						}
					}
					if err != nil || time.Now().After(deadline) {
						t.Errorf("fan-out constructed %d customers of 21: %v", chats, err)
					} else if chats != 21 {
						continue
					}
					break
				}
			})
			senders.Wait()
			close(refused)
			handled, chats, accounts := seenByCustomer(27)
			for _, customer := range customers {
				want := float64(1)
				if customer == "c7" || customer == "c13" {
					want = 2
				}
				if handled[customer] != want {
					t.Errorf("customer %v handled %v events, want %v", customer, handled[customer], want)
				}
			}
			var refusals []string
			for refusal := range refused {
				refusals = append(refusals, refusal)
			}
			if chats != 21 || accounts != 1 || len(refusals) != 1 || !strings.Contains(refusals[0], "flow_instance_already_exists") {
				t.Fatalf("customers=%d accounts=%d refused creates=%v", chats, accounts, refusals)
			}
			if losers, plans := barrier.outcome(); losers != 3 || plans != 4 {
				t.Fatalf("losers=%d constructor plans=%d, want 3 and 4", losers, plans)
			}
		})
	}
}

// Messages of new customers that come at the same moment, each through a step
// of its own: one customer with two messages, at once and 200 ms apart, then
// eight with five each by webhook and four with three each by command line and
// chat. Each round holds one step more than it has customers until all of them
// have planned, so two of them plan the same customer. Every sender gets its
// ordinary answer, each message is handled once, none is given up and the
// server stays up.
func TestServedNewCustomersAtOnceAreHandledOnceBothStores(t *testing.T) {
	trigger, err := os.ReadFile(filepath.Join(repoRootForTest(), "packs/providers/telegram/trigger.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			secret := a9SetRawIngressCredential(t)
			root := filepath.Join(t.TempDir(), "shop")
			const count = "    data_accumulation:\n      writes: [{target_field: runs, value: state.runs + 1}]\n"
			for path, source := range map[string]string{
				"manifest.yaml":          "version: 1.0.0\nplatform_version: '*'\n",
				"events.yaml":            "job.asked:\n  job: text\n  customer: text\n",
				"schema.yaml":            "stages: []\ninputs: [job.asked, inbound.partner.raw, inbound.telegram.raw, inbound.telegram.text_message]\noutputs: [job.asked]\nconnect:\n  - {event: job.asked, from: ., to: jobs, resolution: select-or-create}\n  - {event: inbound.partner.raw, from: ., to: jobs, resolution: select-or-create, key_from: payload.provider_event_id}\n  - {event: inbound.telegram.text_message, from: ., to: jobs, resolution: select-or-create, key_from: payload.text}\n  - {event: job.done, from: jobs, to: chat, resolution: select-or-create}\n",
				"partner/manifest.yaml":  "version: 1.0.0\nplatform_version: '*'\n",
				"partner/trigger.yaml":   "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {json_path: $.sender, required: true}\nevent_name: {literal: raw}\n",
				"telegram/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
				"telegram/trigger.yaml":  string(trigger),
				"jobs/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"jobs/schema.yaml":       "instance: job\nstages: []\ninputs: [job.asked, inbound.partner.raw, inbound.telegram.text_message]\noutputs: [job.done]\n",
				"jobs/state.yaml":        "job: text\nruns: 0\n",
				"jobs/events.yaml":       "job.done:\n  customer: text\n",
				"jobs/nodes.yaml":        "worker:\n  job.asked:\n" + count + "    emit: {event: job.done, fields: {customer: payload.customer}}\n  inbound.partner.raw:\n" + count + "    emit: {event: job.done, fields: {customer: payload.provider_event_type}}\n  inbound.telegram.text_message:\n" + count + "    emit: {event: job.done, fields: {customer: payload.conversation_reference}}\n",
				"chat/manifest.yaml":     "version: 1.0.0\nplatform_version: '*'\n",
				"chat/schema.yaml":       "instance: customer\nstages: []\ninputs: [job.done]\n",
				"chat/state.yaml":        "customer: text\nruns: 0\n",
				"chat/nodes.yaml":        "keeper:\n  job.done:\n" + count,
			} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), source)
			}
			_, start := clockDeploymentHarness(t, backend, root)
			barrier := &firstEventsBarrier{}
			barrier.install(t)
			lostBefore := 0
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("server shutdown=%d", code)
				}
			})
			rt := servedTestProcessRuntime(t, process)
			runs, err := readServedLandingRuns(t.Context(), rt)
			if err != nil || len(runs) != 1 {
				t.Fatalf("landing run=%+v err=%v", runs, err)
			}
			// handled reads how often each wanted receiver of one flow ran.
			handled := func(t *testing.T, flow, key string, want map[any]any) map[any]any {
				t.Helper()
				instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runs[0].RunID)
				if err != nil {
					t.Fatal(err)
				}
				found := map[any]any{}
				for _, instance := range instances {
					if instance.WorkflowName != flow {
						continue
					}
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runs[0].RunID, "entity_id": instance.EntityID}, &entity)
					name := entity.Fields[key]
					if want[name] == nil {
						continue
					}
					if found[name] != nil {
						t.Fatalf("%s has two %s receivers", name, flow)
					}
					found[name] = entity.Fields["runs"]
				}
				return found
			}
			post := func(provider, header, signature, body string) (string, error) {
				request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, strings.TrimSuffix(served.Endpoint, "/v1/rpc")+"/webhooks/shop/"+provider, strings.NewReader(body))
				if err != nil {
					return "", err
				}
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set(header, signature)
				response, err := http.DefaultClient.Do(request)
				if err != nil {
					return "", err
				}
				defer response.Body.Close()
				answer, err := io.ReadAll(response.Body)
				return fmt.Sprintf("%d %s", response.StatusCode, answer), err
			}
			webhook := func(t *testing.T, job string, customer, step int) (string, error) {
				body := fmt.Sprintf(`{"delivery_id":%q,"sender":"%d"}`, job, customer)
				mac := hmac.New(sha256.New, []byte(secret))
				mac.Write([]byte(body))
				return post("partner", "X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)), body)
			}
			for round, way := range []struct {
				name             string
				customers, steps int
				apart            time.Duration
				answer           string
				send             func(t *testing.T, job string, customer, step int) (string, error)
			}{
				{"one customer at once", 1, 2, 0, "202 ", webhook},
				{"one customer 200 ms apart", 1, 2, 200 * time.Millisecond, "202 ", webhook},
				{"webhook", 8, 5, 0, "202 ", webhook},
				{"command line", 4, 3, 0, "exit 0 ", func(t *testing.T, job string, customer, step int) (string, error) {
					_, errOut, code := runServedCLICommand(t, served.Endpoint, []string{"event", "publish", "job.asked", "--payload-json", fmt.Sprintf(`{"job":%q,"customer":"%d"}`, job, customer)})
					return fmt.Sprintf("exit %d %s", code, errOut), nil
				}},
				{"chat", 4, 3, 0, "202 ", func(t *testing.T, job string, customer, step int) (string, error) {
					message := customer*10 + step
					return post("telegram", "X-Telegram-Bot-Api-Secret-Token", secret, fmt.Sprintf(`{"update_id":%d,"message":{"message_id":%d,"from":{"id":%d},"chat":{"id":%d,"type":"private"},"text":%q}}`, message, message, customer, customer, job))
				}},
			} {
				t.Run(way.name, func(t *testing.T) {
					wantChats, wantJobs := map[any]any{}, map[any]any{}
					together := make(chan struct{})
					var senders sync.WaitGroup
					for number := range way.customers {
						customer := 100*(round+1) + number
						wantChats[fmt.Sprint(customer)] = float64(way.steps)
						for step := range way.steps {
							job := fmt.Sprintf("%d-%d", customer, step)
							wantJobs[job] = float64(1)
							senders.Go(func() {
								<-together
								time.Sleep(time.Duration(step) * way.apart)
								answer, err := way.send(t, job, customer, step)
								// Under eight customers SQLite can store a webhook and
								// still answer 503. The provider repeats it. Goes with
								// the repair of that 503, which #3320 keeps apart.
								if way.customers == 8 && backend == "sqlite" && strings.HasPrefix(answer, "503 ") {
									t.Logf("%s was answered %s", job, answer)
									if answer, err = way.send(t, job, customer, step); strings.HasPrefix(answer, "200 ") {
										return
									}
								}
								if err != nil || !strings.HasPrefix(answer, way.answer) {
									t.Errorf("%s was refused: %s %v", job, answer, err)
								}
							})
						}
					}
					barrier.expect(way.customers + 1)
					close(together)
					barrier.between(t, func() {})
					senders.Wait()
					if t.Failed() {
						return
					}
					var chats map[any]any
					var diagnosis struct {
						GivenUp []operatorread.RunDebugFailureDelivery `json:"failed_deliveries"`
					}
					defer func() { lostBefore = len(diagnosis.GivenUp) }()
					for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(250 * time.Millisecond) {
						requireServedJSONRPCResult(t, served.Endpoint, "run.diagnose", map[string]any{"run_id": runs[0].RunID}, &diagnosis)
						diagnosis.GivenUp = slices.DeleteFunc(diagnosis.GivenUp, func(d operatorread.RunDebugFailureDelivery) bool { return d.Status != "dead_letter" })
						if chats = handled(t, "chat", "customer", wantChats); len(diagnosis.GivenUp) > lostBefore || reflect.DeepEqual(chats, wantChats) || time.Now().After(deadline) {
							break
						}
					}
					if jobs := handled(t, "jobs", "job", wantJobs); len(diagnosis.GivenUp) > lostBefore || !reflect.DeepEqual(chats, wantChats) || !reflect.DeepEqual(jobs, wantJobs) {
						t.Fatalf("customers=%v jobs=%v given up=%+v", chats, jobs, diagnosis.GivenUp)
					}
					requireServedRunStatus(t, served.Endpoint, runs[0].RunID, "live")
				})
			}
		})
	}
}
