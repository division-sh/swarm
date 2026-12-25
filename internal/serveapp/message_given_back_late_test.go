package serveapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/servedparity"
)

// lateReturns stands between the event bus and the owner of the deliveries.
// While it holds, a publication gives a message back only after a search has
// found it held and left it. Without this the two are microseconds apart.
type lateReturns struct {
	runtimebus.DeliveryContinuationOwner
	mu      sync.Mutex
	holding bool
	refuses bool // nobody gets a delivery any more
	late    int  // given back after a search had left them
	away    map[string]chan struct{}
}

func (o *lateReturns) set(holding, refuses bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.holding, o.refuses, o.late = holding, refuses, 0
}

func (o *lateReturns) Acquire(id string) (worklifetime.DeliveryAcquisition, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.refuses {
		return worklifetime.AlreadyOwnedDelivery(id), nil
	}
	result, err := o.DeliveryContinuationOwner.Acquire(id)
	if carrier, acquired := result.Acquired(); acquired && err == nil {
		o.away[id] = make(chan struct{})
		return worklifetime.AcquiredDelivery(lateReturn{carrier, o, o.away[id]}), nil
	}
	if away := o.away[id]; away != nil && result.Disposition() == worklifetime.DeliveryAlreadyOwned {
		close(away)
		o.away[id] = nil
	}
	return result, err
}

type lateReturn struct {
	worklifetime.DeliveryContinuation
	owner *lateReturns
	away  chan struct{}
}

func (c lateReturn) Resolve(ctx context.Context, intent worklifetime.DeliveryContinuationIntent) (worklifetime.DeliveryContinuationResolution, error) {
	c.owner.mu.Lock()
	holding := c.owner.holding
	c.owner.mu.Unlock()
	if holding && intent == worklifetime.DeliveryContinuationReturnUnqueued {
		select {
		case <-c.away:
			time.Sleep(200 * time.Millisecond) // the search that was turned away ends
			c.owner.mu.Lock()
			c.owner.late++
			c.owner.mu.Unlock()
		case <-time.After(10 * time.Second):
		}
	}
	return c.DeliveryContinuation.Resolve(ctx, intent)
}

type searchedDeliveries interface {
	runtimedelivery.Store
	AdoptBundleDeliveries(context.Context, semanticview.Source, runtimedelivery.ExecutionAuthority, lifecycleprobe.Observer) ([]string, error)
}

// watchedDeliveries counts how often the server looks for waiting deliveries.
// While failing is set, an agent's next claim fails as a cut off transaction
// does, and the job that handed the message over ends only at the release.
type watchedDeliveries struct {
	searchedDeliveries
	mu       sync.Mutex
	count    int
	failing  bool
	holding  bool
	failed   chan struct{}
	handed   chan struct{}
	released chan struct{}
}

func (s *watchedDeliveries) failNextClaim() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failing, s.holding = true, true
	s.failed, s.handed, s.released = make(chan struct{}), make(chan struct{}), make(chan struct{})
}

func (s *watchedDeliveries) ClaimDelivery(ctx context.Context, authority runtimedelivery.ExecutionAuthority, event events.Event, route events.DeliveryRoute) (runtimedelivery.ClaimResult, error) {
	s.mu.Lock()
	fails := s.failing && route.Recipient.IsAgent()
	if fails {
		s.failing = false
	}
	handed, failed := s.handed, s.failed
	s.mu.Unlock()
	if fails {
		<-handed
		defer close(failed)
		return runtimedelivery.ClaimResult{}, errors.New("the claim's transaction was cut off")
	}
	return s.searchedDeliveries.ClaimDelivery(ctx, authority, event, route)
}

func (s *watchedDeliveries) NotifyLifecycle(_ context.Context, signal lifecycleprobe.Signal) {
	s.mu.Lock()
	holds := s.holding && signal.Kind == lifecycleprobe.DeliveryHandedOver && signal.SubscriberType == "agent"
	if holds {
		s.holding = false
	}
	handed, released := s.handed, s.released
	s.mu.Unlock()
	if holds {
		close(handed)
		<-released
	}
}

func (s *watchedDeliveries) ScanDeliveryContinuations(ctx context.Context, authority runtimedelivery.ExecutionAuthority, cursor runtimedelivery.ContinuationCursor, limit int) (runtimedelivery.ContinuationPage, error) {
	s.mu.Lock()
	s.count++
	s.mu.Unlock()
	return s.searchedDeliveries.ScanDeliveryContinuations(ctx, authority, cursor, limit)
}

func (s *watchedDeliveries) searches() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// The first message of a new customer is given to its agent by a search,
// because the publication gives it back. If a search comes while the
// publication still holds the message, there has to be one more. The same if
// the agent gives it back before the job that handed it over has ended.
// Nothing else may be needed, no other message and no restart (#3368).
func TestServedMessageGivenBackLateIsAnsweredBothStores(t *testing.T) {
	trigger, err := os.ReadFile(filepath.Join(repoRootForTest(), "packs/providers/telegram/trigger.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	files := changedShop(t, changingShopFiles,
		[3]string{"schema.yaml", "inbound.simple.raw]", "inbound.simple.raw, inbound.telegram.text_message]"},
		[3]string{"schema.yaml", "connect:\n", `connect:
  - {event: inbound.simple.raw, from: ., to: visitor, resolution: select-or-create, key_from: payload.provider_event_id}
  - {event: inbound.telegram.text_message, from: ., to: visitor, resolution: select-or-create, key_from: payload.conversation_reference}
`},
		[3]string{"nodes.yaml", "hook:\n  inbound.simple.raw:\n    emit: {event: chat.message, fields: {customer: payload.provider_event_type}}\n", ""})
	maps.Copy(files, map[string]string{
		"telegram/manifest.yaml": treeUpgradeManifest,
		"telegram/trigger.yaml":  string(trigger),
		"visitor/manifest.yaml":  treeUpgradeManifest,
		"visitor/schema.yaml":    "instance: customer\nstages: []\ninputs: [inbound.simple.raw, inbound.telegram.text_message]\n",
		"visitor/state.yaml":     "customer: {type: text, indexed: true}\nanswered: 0\n",
		"visitor/events.yaml":    "answer.given: {answer: text}\n",
		"visitor/nodes.yaml":     "closer:\n  answer.given:\n    data_accumulation:\n      writes: [{target_field: answered, value: state.answered + 1}]\n",
		"visitor/agents.yaml":    "greeter:\n  role: greeter\n  intent: {inline: Answer the visitor.}\n  model: resume-model\n  subscriptions: [inbound.simple.raw, inbound.telegram.text_message]\n  emit_events: [answer.given]\n",
	})
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			deliveries := &watchedDeliveries{}
			previous := projectRuntimePersistenceForServe
			projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
				persistence := previous(owner)
				deliveries.searchedDeliveries = persistence.deps.DeliveryStore.(searchedDeliveries)
				persistence.deps.DeliveryStore = deliveries
				return persistence
			}
			t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
			s := newChangingShopWith(t, backend, files)
			s.stop()
			s.opts.TestLifecycleProbe = deliveries
			s.start()
			runs, err := readServedLandingRuns(t.Context(), servedTestProcessRuntime(t, s.process))
			if err != nil || len(runs) != 1 {
				t.Fatalf("landing run=%+v err=%v", runs, err)
			}
			s.run = runs[0].RunID
			bus := servedTestProcessRuntime(t, s.process).Bus
			late := &lateReturns{DeliveryContinuationOwner: bus.DeliveryContinuationOwner(), away: map[string]chan struct{}{}}
			if err := bus.SetDeliveryContinuationOwner(late); err != nil {
				t.Fatal(err)
			}
			post := func(t *testing.T, provider, header, value, body string) {
				t.Helper()
				request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, strings.TrimSuffix(s.endpoint, "/v1/rpc")+"/webhooks/shop/"+provider, strings.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set(header, value)
				response, err := http.DefaultClient.Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if answer, _ := io.ReadAll(response.Body); response.StatusCode != http.StatusAccepted {
					t.Fatalf("the message wasn't accepted: %d %s", response.StatusCode, answer)
				}
			}
			webhook := func(t *testing.T, visitor string) {
				t.Helper()
				if status, answer := a9PostSignedRawIngress(t, strings.TrimSuffix(s.endpoint, "/v1/rpc")+"/webhooks/shop/simple", "hook-secret", `{"delivery_id":"`+visitor+`"}`); status != http.StatusAccepted {
					t.Fatalf("the message wasn't accepted: %d %s", status, answer)
				}
			}
			chat := func(t *testing.T, visitor string) {
				t.Helper()
				post(t, "telegram", "X-Telegram-Bot-Api-Secret-Token", "hook-secret", fmt.Sprintf(`{"update_id":%s,"message":{"message_id":%s,"from":{"id":%s},"chat":{"id":%s,"type":"private"},"text":"hello"}}`, visitor, visitor, visitor, visitor))
			}
			answers := func(visitor string) float64 {
				count, _ := s.instances(s.run)[visitor].Fields["answered"].(float64)
				return count
			}
			answeredOnce := func(t *testing.T, visitor string) {
				t.Helper()
				for deadline := time.Now().Add(30 * time.Second); answers(visitor) == 0; time.Sleep(50 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Errorf("%s was accepted and never answered", visitor)
						return
					}
				}
				s.quiet(s.run)
				if got := answers(visitor); got != 1 {
					t.Errorf("%s was answered %v times", visitor, got)
				}
			}
			for index, way := range []struct {
				name, visitor string
				send          func(*testing.T, string)
			}{{"webhook", "web", webhook}, {"chat", "7001", chat}} {
				t.Run(way.name, func(t *testing.T) {
					// Nobody else's work may wake the search meanwhile.
					late.set(false, false)
					webhook(t, fmt.Sprintf("earlier-%d", index))
					s.quiet(s.run)
					late.set(true, false)
					way.send(t, way.visitor)
					answeredOnce(t, way.visitor)
					if late.late != 1 {
						t.Errorf("the publication gave the message back late %d times, want 1", late.late)
					}
				})
			}
			t.Run("agent", func(t *testing.T) {
				late.set(false, false)
				webhook(t, "earlier-agent")
				s.quiet(s.run)
				deliveries.failNextClaim()
				webhook(t, "agent-web")
				select {
				case <-deliveries.failed:
				case <-time.After(30 * time.Second):
					t.Fatal("the agent never claimed the message")
				}
				// The search that the agent's return wakes comes and goes.
				before := deliveries.searches()
				for deadline := time.Now().Add(2 * time.Second); deliveries.searches() == before && time.Now().Before(deadline); {
					time.Sleep(20 * time.Millisecond)
				}
				time.Sleep(200 * time.Millisecond)
				close(deliveries.released)
				answeredOnce(t, "agent-web")
			})
			t.Run("paused", func(t *testing.T) {
				late.set(false, false)
				webhook(t, "earlier-paused")
				s.quiet(s.run)
				late.set(true, false)
				s.control("pause", s.run)
				webhook(t, "paused-web")
				chat(t, "7002")
				time.Sleep(time.Second) // what the two messages set off comes to rest
				before := deliveries.searches()
				time.Sleep(2 * time.Second)
				if now := deliveries.searches(); now != before {
					t.Errorf("the paused server searched %d times in two seconds", now-before)
				}
				if answers("paused-web")+answers("7002") != 0 {
					t.Error("a paused run answered")
				}
				late.set(false, false)
				s.control("continue", s.run)
				answeredOnce(t, "paused-web")
				answeredOnce(t, "7002")
			})
			t.Run("stopped", func(t *testing.T) {
				late.set(false, true)
				webhook(t, "stopped-web")
				time.Sleep(time.Second)
				if answers("stopped-web") != 0 {
					t.Error("the message was taken up before the stop")
				}
				s.stop()
				s.start()
				answeredOnce(t, "stopped-web")
			})
		})
	}
}
