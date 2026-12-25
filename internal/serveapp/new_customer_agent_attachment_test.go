package serveapp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

// Two messages come at once for a new customer whose flow has an agent. The
// first has stored the customer and is held before it attaches the agent: the
// second is accepted, and handled as soon as the agent is there, or after the
// next start if the server dies in that moment.
func TestServedMessageBeforeItsNewCustomersAgentIsAttachedBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend+"/webhook", func(t *testing.T) {
			root := canonicalrouting.CopyKeyedRootRawIngress(t)
			writeNewCustomerAgentFlow(t, root, "inbound.partner.raw", "provider_event_type")
			proveMessageBeforeAttachment(t, backend, root, "keyed-shop/partner", func(id, _ string) string {
				return `{"delivery_id":"` + id + `"}`
			}, false)
		})
		t.Run(backend+"/chat", func(t *testing.T) {
			root := canonicalrouting.CopyKeyedRootTelegramIngress(t)
			writeNewCustomerAgentFlow(t, root, "inbound.telegram.text_message", "conversation_reference")
			proveMessageBeforeAttachment(t, backend, root, "keyed-chat/telegram", func(id, customer string) string {
				return `{"update_id":` + customer + id + `,"message":{"message_id":` + id + `,"from":{"id":41},"chat":{"id":` + customer + `,"type":"private"},"text":"hello"}}`
			}, true)
		})
	}
}

func proveMessageBeforeAttachment(t *testing.T, backend, root, path string, message func(id, customer string) string, dies bool) {
	secret := a9SetRawIngressCredential(t)
	opts, start := clockDeploymentHarness(t, backend, root)
	setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
	configureHostWorkspaceProofLifecycle(t)
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = workspace.BackendHost, true
	opts.TestLLMRuntime = servedNoopLLMRuntime{}
	opts.TestOutboxSweeperConfig = runtimebus.OutboxSweeperConfig{Interval: time.Hour, Limit: 200} // no later round helps
	hold := holdNewCustomersAttachment(t)
	process, served := start()

	type answer struct {
		status int
		body   []byte
	}
	post := func(id, customer string) answer {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		status, body, err := a9SignedRawIngress(ctx, strings.TrimSuffix(served.Endpoint, "/v1/rpc")+"/webhooks/"+path, secret, message(id, customer))
		if err != nil {
			return answer{0, []byte(err.Error())}
		}
		return answer{status, body}
	}
	// pair sends the second message while the first is held.
	pair := func(customer string, held func() error) (chan answer, answer) {
		t.Helper()
		first, reached := make(chan answer, 1), make(chan error, 1)
		go func() { first <- post("1", customer) }()
		go func() { reached <- held() }()
		select {
		case err := <-reached:
			if err != nil {
				t.Fatal(err)
			}
		case early := <-first:
			t.Fatalf("the first message was not held: %d %s", early.status, early.body)
		case <-time.After(20 * time.Second):
			t.Fatal("the first message did not store its customer")
		}
		second := post("2", customer)
		if second.status != http.StatusAccepted {
			t.Fatalf("the second message = %d %s", second.status, second.body)
		}
		return first, second
	}
	// handled wants one delivery to the customer's node and one to its agent.
	handled := func(customer string) {
		t.Helper()
		for _, id := range []string{"1", "2"} {
			again := post(id, customer)
			if again.status != http.StatusOK {
				t.Fatalf("message %s sent again = %d %s", id, again.status, again.body)
			}
			ids := a9AliasReceipt(t, again.body)["event_ids"].([]any)
			a9RequireIngressDeliveries(t, served.Endpoint, ids[len(ids)-1].(string), 2)
		}
	}

	first, _ := pair("42", func() error { <-hold.committed; return nil })
	hold.unblock()
	if answer := <-first; answer.status != http.StatusAccepted {
		t.Fatalf("the first message = %d %s", answer.status, answer.body)
	}
	handled("42")
	if code := process.stop(); code != 0 {
		t.Fatalf("stop = %d", code)
	}
	if !dies {
		return
	}

	ready, stored, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	defer stored.Close()
	child, err := json.Marshal(mailboxCompletionChild{Source: root, Config: opts.ConfigPath, Store: backend, Barrier: true, SelectionCut: "customer_stored"})
	if err != nil {
		t.Fatal(err)
	}
	doomed := startServedCrashProcess(t, "TestMailboxCompletionServeProcessHelper", []string{"SWARM_TEST_MAILBOX_COMPLETION_CHILD=" + string(child)}, stored)
	served.Endpoint = doomed.endpoint(t) + "/v1/rpc"
	pair("43", func() error { _, err := io.ReadFull(ready, make([]byte, 1)); return err })
	if err := doomed.kill(); err != nil {
		t.Fatal(err)
	}
	process, served = start()
	handled("43")
	if code := process.stop(); code != 0 {
		t.Fatalf("stop after the recovery = %d", code)
	}
}

// writeNewCustomerAgentFlow sends an event to one flow per key, which has a
// node and an agent.
func writeNewCustomerAgentFlow(t *testing.T, root, event, key string) {
	t.Helper()
	for _, name := range []string{"state.yaml", "nodes.yaml"} {
		if err := os.Remove(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	for name, body := range map[string]string{
		"schema.yaml":            "stages: []\ninputs: [" + event + "]\nconnect:\n  - {event: " + event + ", from: ., to: customer, resolution: select-or-create, key_from: payload." + key + "}\n",
		"customer/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"customer/schema.yaml":   "instance: id\nstages: []\ninputs: [" + event + "]\n",
		"customer/state.yaml":    "id: text\nseen: 0\n",
		"customer/nodes.yaml":    "receiver:\n  " + event + ":\n    data_accumulation:\n      source_event: " + event + "\n      writes: [{target_field: seen, value: state.seen + 1}]\n",
		"customer/agents.yaml":   "observer:\n  role: observer\n  intent: {inline: Observe a message.}\n  model: regular\n  subscriptions: [" + event + "]\n",
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
}

// holdNewCustomersAttachment holds the server's first message after its commit.
func holdNewCustomersAttachment(t *testing.T) *a9ConstructorElectionBarrier {
	hold := &a9ConstructorElectionBarrier{mode: "winner_not_installed", prepared: make(chan inboundpublication.CommitCommand, 1), committed: make(chan inboundpublication.CommitResult, 1), release: make(chan struct{})}
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		projection := previous(owner)
		hold.Runner, projection.deps.InboundStore = projection.deps.InboundStore, hold
		return projection
	}
	t.Cleanup(func() { hold.unblock(); projectRuntimePersistenceForServe = previous })
	return hold
}
