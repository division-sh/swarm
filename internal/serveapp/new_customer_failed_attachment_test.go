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

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

// Attaching a new customer's flow fails, and the server tries again by itself.
// The sender of the stored message is told that it was accepted, and the
// message is handled once by the flow's step and by its agent.
func TestServedNewCustomersFlowIsAttachedLaterBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			secret := a9SetRawIngressCredential(t)
			root := canonicalrouting.CopyKeyedRootRawIngress(t)
			writeNewCustomerAgentFlow(t, root, "inbound.partner.raw", "provider_event_type")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "partner/trigger.yaml"), "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {json_path: $.customer, required: true}\nevent_name: {literal: raw}\n")
			store := &failingAttachmentStore{known: map[string]bool{}}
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
			configureHostWorkspaceProofLifecycle(t)
			opts.WorkspaceBackend, opts.WorkspaceBackendSet = workspace.BackendHost, true
			opts.TestLLMRuntime = servedNoopLLMRuntime{}
			opts.TestOutboxSweeperConfig = runtimebus.OutboxSweeperConfig{Interval: time.Hour, Limit: 200} // no later round helps
			process, served := start()

			post := func(t *testing.T, id, customer string, want int) string {
				t.Helper()
				body, err := json.Marshal(map[string]string{"delivery_id": id, "customer": customer})
				if err != nil {
					t.Fatal(err)
				}
				status, receipt := a9PostSignedRawIngress(t, strings.TrimSuffix(served.Endpoint, "/v1/rpc")+"/webhooks/keyed-shop/partner", secret, string(body))
				if status != want {
					t.Fatalf("message %s = %d %s, want %d", id, status, receipt, want)
				}
				ids := a9AliasReceipt(t, receipt)["event_ids"].([]any)
				return ids[len(ids)-1].(string)
			}
			// handled wants each message at the step and at the agent once, in the order given.
			handled := func(t *testing.T, events ...string) {
				t.Helper()
				last := map[string]time.Time{}
				for _, id := range events {
					for _, delivery := range a9RequireIngressDeliveries(t, served.Endpoint, id, 2).Deliveries {
						if delivery.StartedAt == nil || delivery.RetryCount != 0 || !delivery.StartedAt.After(last[delivery.SubscriberID]) {
							t.Fatalf("message %s at %s: %+v, the one before began at %s", id, delivery.SubscriberID, delivery, last[delivery.SubscriberID])
						}
						last[delivery.SubscriberID] = *delivery.StartedAt
					}
				}
			}
			t.Run("second message in between", func(t *testing.T) {
				retry, attached, release := store.fail(1, true)
				defer release()
				first := post(t, "between-1", "ada", http.StatusAccepted)
				awaitAttachment(t, retry)
				second := post(t, "between-2", "ada", http.StatusAccepted)
				release()
				awaitAttachment(t, attached)
				handled(t, first, second)
			})
			for name, failures := range map[string]int{"once": 1, "three times": 3} {
				t.Run(name, func(t *testing.T) {
					customer := strings.ReplaceAll(name, " ", "-")
					_, attached, _ := store.fail(failures, false)
					first := post(t, customer+"-1", customer, http.StatusAccepted)
					if again := post(t, customer+"-1", customer, http.StatusOK); again != first {
						t.Fatalf("the repeated message is %s, not %s", again, first)
					}
					awaitAttachment(t, attached)
					handled(t, first)
					if again := post(t, customer+"-1", customer, http.StatusOK); again != first {
						t.Fatalf("the message repeated after its handling is %s, not %s", again, first)
					}
					handled(t, first)
				})
			}
			if code := process.stop(); code != 0 {
				t.Fatalf("stop = %d", code)
			}
		})
	}
}

func awaitAttachment(t *testing.T, reached <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not try again to attach the flow")
	}
}

// failingAttachmentStore refuses to begin the next attachments of the next new customer's flow.
type failingAttachmentStore struct {
	pipeline.WorkflowPersistenceOwner
	mu              sync.Mutex
	flow            string // Empty until the new customer's first attempt.
	known           map[string]bool
	failures        int
	retry, attached chan struct{} // Closed at the first attempt that doesn't fail, and when it is stored.
	hold            chan struct{} // That attempt waits for it.
}

func (s *failingAttachmentStore) fail(failures int, held bool) (retry, attached <-chan struct{}, release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	hold := make(chan struct{})
	s.flow, s.failures, s.retry, s.attached, s.hold = "", failures, make(chan struct{}), make(chan struct{}), hold
	release = sync.OnceFunc(func() { close(hold) })
	if !held {
		release()
	}
	return s.retry, s.attached, release
}

func (s *failingAttachmentStore) BeginDynamicFlowRuntimeActivation(ctx context.Context, request pipeline.DynamicFlowRuntimeActivationRequest) (pipeline.DynamicFlowRuntimeActivationAdmissionResult, error) {
	s.mu.Lock()
	flow := request.Plan().Identity.InstancePath
	if s.flow == "" && s.retry != nil && !s.known[flow] {
		s.flow = flow
	}
	s.known[flow] = true
	if s.flow != flow {
		s.mu.Unlock()
		return s.WorkflowPersistenceOwner.BeginDynamicFlowRuntimeActivation(ctx, request)
	}
	if s.failures > 0 {
		s.failures--
		s.mu.Unlock()
		return pipeline.DynamicFlowRuntimeActivationAdmissionResult{}, errors.New("this attachment fails")
	}
	retry, attached, hold := s.retry, s.attached, s.hold
	s.retry, s.attached, s.hold = nil, nil, nil
	s.mu.Unlock()
	if retry != nil {
		close(retry)
		select {
		case <-hold:
		case <-ctx.Done():
			return pipeline.DynamicFlowRuntimeActivationAdmissionResult{}, ctx.Err()
		}
	}
	result, err := s.WorkflowPersistenceOwner.BeginDynamicFlowRuntimeActivation(ctx, request)
	if attached != nil && err == nil {
		close(attached)
	}
	return result, err
}
