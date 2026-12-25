package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
)

// startAttachmentHold is longer than the 5 seconds after which the loop looks for sub-flows by itself.
const startAttachmentHold = 6 * time.Second

// startAttachmentStore stands between the server and its store where sub-flows are attached.
type startAttachmentStore struct {
	pipeline.WorkflowPersistenceOwner
	reading   chan struct{} // If set, the first start is held from here on, between reading a sub-flow and comparing it.
	overtaken chan struct{} // Closed when somebody else attaches that sub-flow meanwhile.
	mu        sync.Mutex
	reads     int
	held      string        // The run and the path of the sub-flow that is being held.
	disturbed bool          // Somebody attached any sub-flow while the start was held.
	outdated  int           // Which comparison gets an outdated reading.
	refused   chan struct{} // If set, the next attachment fails, and
	attached  chan struct{} // this is closed at the next one that doesn't.
}

func (s *startAttachmentStore) ReconcileDynamicFlowRuntimeReadinessPlans(ctx context.Context, requests []pipeline.DynamicFlowRuntimeReadinessPlanReconciliation, at time.Time) ([]pipeline.DynamicFlowRuntimeReadinessPlanReconciliationResult, error) {
	s.mu.Lock()
	s.reads++
	hold := s.reading != nil && s.reads == 1
	if hold {
		s.held = requests[0].Expected.RunID + " " + requests[0].Observed.InstancePath
		close(s.reading)
	}
	if s.reads == s.outdated {
		requests[0].Observed.AttemptState = "superseded"
	}
	s.mu.Unlock()
	if hold {
		s.waitForOthers(ctx, startAttachmentHold)
		s.mu.Lock()
		disturbed := s.disturbed
		s.mu.Unlock()
		if disturbed {
			s.waitForOthers(ctx, time.Minute) // They get to the held sub-flow too.
		}
		s.mu.Lock()
		s.held = ""
		s.mu.Unlock()
	}
	return s.WorkflowPersistenceOwner.ReconcileDynamicFlowRuntimeReadinessPlans(ctx, requests, at)
}

func (s *startAttachmentStore) waitForOthers(ctx context.Context, limit time.Duration) {
	select {
	case <-s.overtaken:
	case <-time.After(limit):
	case <-ctx.Done():
	}
}

func (s *startAttachmentStore) BeginDynamicFlowRuntimeActivation(ctx context.Context, request pipeline.DynamicFlowRuntimeActivationRequest) (pipeline.DynamicFlowRuntimeActivationAdmissionResult, error) {
	if s.reading != nil {
		select {
		case <-s.reading:
		case <-ctx.Done():
			return pipeline.DynamicFlowRuntimeActivationAdmissionResult{}, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disturbed = s.disturbed || s.held != ""
	if s.refused != nil {
		close(s.refused)
		s.refused = nil
		return pipeline.DynamicFlowRuntimeActivationAdmissionResult{}, errors.New("this attachment fails once")
	}
	result, err := s.WorkflowPersistenceOwner.BeginDynamicFlowRuntimeActivation(ctx, request)
	if err != nil {
		return result, err
	}
	if s.attached != nil {
		close(s.attached)
		s.attached = nil
	}
	if s.held != "" && result.Attempt.RunID()+" "+result.Attempt.InstancePath() == s.held {
		s.held = ""
		close(s.overtaken)
	}
	return result, nil
}

// refuseNext makes the next attachment fail. The channels tell of it, and of the one after it.
func (s *startAttachmentStore) refuseNext() (refused, attached chan struct{}) {
	refused, attached = make(chan struct{}), make(chan struct{})
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refused, s.attached = refused, attached
	return refused, attached
}

// firstStartServer serves a project with the sub-flows mail and orders, and with a sub-flow chat for each
// customer.
type firstStartServer struct {
	t        *testing.T
	secret   string
	start    func() (*serveRuntimeTestProcess, clockPublicRuntime)
	launch   func() *serveRuntimeTestProcess
	endpoint string
	sent     map[string]firstStartMessage // By delivery.
}

type firstStartMessage struct{ run, event string }

func newFirstStartServer(t *testing.T, backend string, store *startAttachmentStore) *firstStartServer {
	t.Helper()
	s := &firstStartServer{t: t, secret: a9SetRawIngressCredential(t), sent: map[string]firstStartMessage{}}
	root := filepath.Join(t.TempDir(), "shop")
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	const answer = "door:\n  inbound.partner.raw:\n    emit: {event: answered, fields: {by: \"'desk'\"}}\narchive:\n  answered: {guard: true}\n"
	trigger := func(event string) string {
		return "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {" + event + ", required: true}\nevent_name: {literal: raw}\n"
	}
	files := map[string]string{
		"manifest.yaml": manifest, "partner/manifest.yaml": manifest, "partner/trigger.yaml": trigger("json_path: $.customer"),
		"schema.yaml": "stages: []\ninputs: [inbound.partner.raw]\nconnect:\n" +
			"  - {event: inbound.partner.raw, from: ., to: chat, resolution: select-or-create, key_from: payload.provider_event_type}\n",
		"chat/schema.yaml": "instance: customer\nstages: []\ninputs: [inbound.partner.raw]\n", "chat/state.yaml": "customer: text\n",
	}
	for _, flow := range []string{"mail", "orders"} {
		files[flow+"/schema.yaml"] = "stages: []\ninputs: [inbound.partner.raw]\n"
		files[flow+"/partner/manifest.yaml"], files[flow+"/partner/trigger.yaml"] = manifest, trigger("literal: update")
	}
	for _, flow := range []string{"mail", "orders", "chat"} {
		files[flow+"/manifest.yaml"], files[flow+"/events.yaml"], files[flow+"/nodes.yaml"] = manifest, "answered:\n  by: text\n", answer
	}
	for path, content := range files {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, filepath.FromSlash(path)), content)
	}
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		p := previous(owner)
		store.WorkflowPersistenceOwner = p.deps.EventStore.(pipeline.WorkflowPersistenceOwner)
		p.deps.WorkflowPersistence = pipeline.NewWorkflowPersistence(store)
		return p
	}
	t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
	opts, start := clockDeploymentHarness(t, backend, root)
	setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
	s.start, s.launch = start, func() *serveRuntimeTestProcess { return startServeRuntimeTestProcess(t, *opts) }
	return s
}

// serve starts the server and stops it after the work.
func (s *firstStartServer) serve(work func()) {
	s.t.Helper()
	process, served := s.start()
	s.endpoint = served.Endpoint
	work()
	if code := process.stop(); code != 0 {
		s.t.Fatalf("shutdown=%d\n%s", code, process.outputString())
	}
}

// post gives a flow's webhook a message.
func (s *firstStartServer) post(alias, delivery, customer string) (int, []byte) {
	s.t.Helper()
	body, err := json.Marshal(map[string]string{"delivery_id": delivery, "customer": customer})
	if err != nil {
		s.t.Fatal(err)
	}
	return a9PostSignedRawIngress(s.t, strings.TrimSuffix(s.endpoint, "/v1/rpc")+"/webhooks/"+alias+"/partner", s.secret, string(body))
}

// send gives a flow's webhook a message that it takes.
func (s *firstStartServer) send(alias, delivery, customer string) {
	s.t.Helper()
	status, receipt := s.post(alias, delivery, customer)
	var accepted struct {
		RunID    string   `json:"run_id"`
		EventIDs []string `json:"event_ids"`
	}
	if err := json.Unmarshal(receipt, &accepted); err != nil || status/100 != 2 || len(accepted.EventIDs) != 1 {
		s.t.Fatalf("message %s: status=%d %s", delivery, status, receipt)
	}
	s.sent[delivery] = firstStartMessage{accepted.RunID, accepted.EventIDs[0]}
}

// requireAnswers waits until every message sent so far has its answer, and requires that none has two.
func (s *firstStartServer) requireAnswers() {
	s.t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
		open := []string{}
		for delivery, message := range s.sent {
			var page operatorread.OperatorEventListResult
			requireServedJSONRPCResult(s.t, s.endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": message.run}, "limit": 200}, &page)
			answers := 0
			for _, event := range page.Events {
				if event.SourceEventID == message.event && strings.HasSuffix(event.EventName, "answered") {
					answers++
				}
			}
			switch answers {
			case 0:
				open = append(open, delivery)
			case 1:
			default:
				s.t.Fatalf("message %s has %d answers", delivery, answers)
			}
		}
		if len(open) == 0 {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("messages without an answer: %v", open)
		}
	}
}

// The start is held where it has read a sub-flow and not yet compared it, for longer than the loop waits
// between two looks. The loop doesn't attach the sub-flow meanwhile, and it works after the start: it attaches
// a new customer's sub-flow whose own attachment failed. A restart serves the same sub-flows.
func TestServedFirstStartAttachesItsFlowsAloneBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			store := &startAttachmentStore{reading: make(chan struct{}), overtaken: make(chan struct{})}
			s := newFirstStartServer(t, backend, store)
			s.serve(func() {
				s.send("shop.mail", "mail-1", "")
				s.send("shop.orders", "orders-1", "")
				s.requireAnswers()
				// Nobody but the loop attaches the new sub-flow before the webhook repeats the message.
				refused, attached := store.refuseNext()
				if status, receipt := s.post("shop", "chat-1", "ada"); status != http.StatusServiceUnavailable {
					t.Fatalf("message whose sub-flow could not be attached: status=%d %s", status, receipt)
				}
				for _, done := range []chan struct{}{refused, attached} {
					select {
					case <-done:
					case <-time.After(30 * time.Second):
						t.Fatal("the loop did not attach the new sub-flow")
					}
				}
				s.send("shop", "chat-1", "ada")
				s.requireAnswers()
			})
			s.serve(func() {
				s.send("shop.mail", "mail-2", "")
				s.send("shop.orders", "orders-2", "")
				s.send("shop", "chat-2", "ada")
				s.send("shop", "chat-3", "bob")
				s.requireAnswers()
			})
		})
	}
}

// A first start ends because one sub-flow was changed under it, after another one was attached. The next start
// serves both.
func TestServedStartAfterAFailedFirstStartBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			store := &startAttachmentStore{outdated: 2}
			s := newFirstStartServer(t, backend, store)
			failed := s.launch()
			if code, ended := failed.waitForExit(serveRuntimeReadyTimeout); !ended || code == 0 || !strings.Contains(failed.outputString(), "observation is stale") {
				t.Fatalf("first start ended=%t with code %d\n%s", ended, code, failed.outputString())
			}
			s.serve(func() {
				s.send("shop.mail", "mail-1", "")
				s.send("shop.orders", "orders-1", "")
				s.requireAnswers()
			})
		})
	}
}
