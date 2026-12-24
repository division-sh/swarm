//go:build linux || darwin

package serveapp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
)

const forkWhatsAppTransferGate = "TEST_FORK_WHATSAPP_TRANSFER"

func TestSelectedForkWhatsAppReplyBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range []string{"node", "finished", "kill", "changed", "agent", "feed", "same_customer", "other_customer", "prior_customer"} {
			t.Run(backend+"/"+mode, func(t *testing.T) { proveForkWhatsAppReply(t, backend, mode) })
		}
	}
}

func proveForkWhatsAppReply(t *testing.T, backend, mode string) {
	t.Helper()
	opts, peer, registration := connectForkWhatsApp(t, backend, mode)
	var extra []string
	if mode == "changed" {
		alternate := opts.SourceRoot
		first := startServedNativeSDKProcess(t, opts, peer)
		peer.awaitPostLogin()
		if err := first.stop(); err != nil {
			t.Fatal(err)
		}
		requireServedNativeDisconnect(t, peer)
		opts.SourceRoot = filepath.Join(t.TempDir(), filepath.Base(alternate))
		copyReleaseFixtureTree(t, alternate, opts.SourceRoot)
		writeStandingCandidateFile(t, filepath.Join(opts.SourceRoot, "README.md"), "A different source for the original run.\n")
		extra = []string{"--source", alternate}
	}
	gate := filepath.Join(t.TempDir(), "release")
	t.Setenv(forkWhatsAppTransferGate, gate)
	process := startServedNativeSDKProcess(t, opts, peer)
	t.Setenv(forkWhatsAppTransferGate, "")
	endpoint := process.endpoint(t) + "/v1/rpc"
	peer.awaitPostLogin()
	var identity apiv1.RuntimeIdentityResult
	requireServedJSONRPCResult(t, endpoint, "runtime.identity", map[string]any{}, &identity)
	if len(identity.SourceArtifacts) != 1 {
		t.Fatal("expected one authored source")
	}
	source := requireServedNativePairingRun(t, endpoint, identity.SourceArtifacts[0].BundleHash)
	original := requireServedNativeAuthoredCustomerReply(t, endpoint, peer, false, false)
	input := requireForkWhatsAppInput(t, endpoint, source)
	customerAddress := original.To
	if mode == "prior_customer" {
		// This sender already used the original, after the selected fork point.
		customerAddress = requireServedNativeAuthoredCustomerReply(t, endpoint, peer, false, true, "FORK_ALREADY_KNOWN").To
	}
	selector := "--at-event"
	if mode == "finished" {
		selector = "--publication"
	}
	if mode == "feed" {
		rows := filepath.Join(t.TempDir(), "rows.jsonl")
		if err := os.WriteFile(rows, []byte("{\"seed\":true}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		var out, stderr bytes.Buffer
		config := writeCLIAPIConfigFile(t, map[string]string{"api_server": strings.TrimSuffix(endpoint, "/v1/rpc")})
		code := executeCLIFrom(t.Context(), t.TempDir(), []string{"--config", config, "data", "import", "work.requested", rows, "--expected-head", "absent", "--source-invocation-id", uuid.NewString(), "--json"}, &out, &stderr, nil)
		if code != 0 {
			t.Fatalf("feed import: exit=%d %s %s", code, out.String(), stderr.String())
		}
		extra = []string{"--pin", "work.requested@v1"}
	}
	child := forkFinishedProviderEvent(t, endpoint, source, input.EventID, selector, extra...)
	if mode == "changed" {
		t.Logf("changed source original=%s fork=%s", source, child)
		var header struct {
			Run operatorread.RunHeader `json:"run"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": child}, &header)
		if header.Run.BundleHash == identity.SourceArtifacts[0].BundleHash || header.Run.BundleHash != servedEventPublishFixtureBundleHash(t, extra[1]) {
			t.Fatal("fork did not select the other source", header.Run)
		}
	}
	for deadline := time.Now().Add(servedProofPollDeadline); !strings.Contains(process.output.String(), forkWhatsAppTransferGate+" reached"); {
		if time.Now().After(deadline) {
			t.Fatal("fork did not reach transfer", process.output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	const later = "same customer during takeover"
	want := []string{original.Body.GetConversation()}
	var otherLID types.JID
	if mode == "same_customer" || mode == "other_customer" || mode == "prior_customer" {
		customer, ok := peer.receiver(customerAddress)
		if !ok {
			t.Fatal("original customer has no authenticated sender")
		}
		const id = "FORK_WAITING_CUSTOMER"
		before := forkWhatsAppUnclaimed(t, endpoint, registration)
		if mode != "other_customer" {
			peer.sendEncrypted(customer.sender.EncryptText(t, later, id), id)
		} else {
			sender, from, lid := peer.senderFrom(types.NewJID("15551234573", types.DefaultUserServer), types.NewJID("100000000005", types.HiddenUserServer))
			customerAddress, otherLID = from, lid
			peer.sendEncrypted(sender.EncryptText(t, later, id), id)
		}
		after := forkWhatsAppUnclaimed(t, endpoint, registration)
		if before != after {
			t.Fatalf("%s marked unclaimed at live fork: %d -> %d", mode, before, after)
		}
		want = append(want, later)
	}
	requirePendingForkWhatsApp(t, endpoint, child, len(want), mode)
	requireNoForkWhatsAppReply(t, peer)
	restart := func() {
		process = startServedNativeSDKProcess(t, opts, peer)
		endpoint = process.endpoint(t) + "/v1/rpc"
		peer.awaitPostLogin()
	}
	if mode == "kill" {
		if err := process.kill(); err != nil {
			t.Fatal(err)
		}
		requireServedNativeDisconnect(t, peer)
		restart()
	} else if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	sent := []string{original.ID}
	// Match each reply to its customer, not to the order in which the
	// provider sees concurrent sends. Same-sender ordering is tracked in DC-6.
	pending := make(map[string]types.JID)
	pending[want[0]] = original.To.ToNonAD()
	if len(want) > 1 {
		pending[later] = customerAddress.ToNonAD()
	}
	for range want {
		select {
		case reply := <-peer.sent:
			text := reply.Body.GetConversation()
			to, ok := pending[text]
			if !ok || (reply.To.ToNonAD() != to && (text != later || reply.To.ToNonAD() != otherLID)) || reply.ID == "" {
				t.Fatal("fork did not answer the exact customer input", reply)
			}
			delete(pending, text)
			sent = append(sent, reply.ID)
		case <-time.After(servedProofPollDeadline):
			t.Fatal("fork did not answer", pending, process.output.String())
		}
	}
	for i := range 3 {
		if i != 0 {
			restart()
		}
		requireServedRunStatus(t, endpoint, source, "paused")
		requireServedRunStatus(t, endpoint, child, "live")
		requireForkWhatsAppReplies(t, endpoint, child, sent[1:])
		if mode == "feed" {
			feed := servedClockEvents(t, endpoint, child, "work.requested")
			if len(feed) != 1 || len(feed[0].Deliveries) != 1 || feed[0].Deliveries[0].Status != "delivered" {
				t.Fatal("feed receiver did not settle once", feed)
			}
		}
		requireNoForkWhatsAppReply(t, peer)
		if i == 2 && (mode == "node" || mode == "same_customer") {
			resumeForkProviderSource(t, endpoint, child, source)
			before := forkWhatsAppUnclaimed(t, endpoint, registration)
			requireServedNativeAuthoredCustomerReply(t, endpoint, peer, false, true, "FORK_CONTINUED_CUSTOMER")
			if forkWhatsAppUnclaimed(t, endpoint, registration) != before || len(servedClockEvents(t, endpoint, source, "inbound.whatsapp.message")) != 2 || len(servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")) != len(want) {
				t.Fatal("continued original did not retain the new customer message")
			}
		}
		if err := process.stop(); err != nil {
			t.Fatal(err, process.output.String())
		}
		requireServedNativeDisconnect(t, peer)
	}
}

func forkWhatsAppUnclaimed(t *testing.T, endpoint string, registration channelonboarding.Operation) int64 {
	t.Helper()
	var status channelonboarding.AccountStatus
	requireServedJSONRPCResult(t, endpoint, "channel.list", map[string]any{"scope": "deployment", "provider": registration.Provider, "account": registration.DeploymentAccount()}, &status)
	if status.Provider != registration.Provider || status.Account != registration.AccountReference || status.Unclaimed == nil {
		t.Fatal("account status did not include a count", status)
	}
	return *status.Unclaimed
}

func requirePendingForkWhatsApp(t *testing.T, endpoint, child string, count int, mode string) {
	t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		inputs := servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")
		if mode == "agent" {
			if len(inputs) != 1 || len(inputs[0].Deliveries) != 1 || inputs[0].Deliveries[0].Status != "delivered" {
				t.Fatal("agent did not finish before transfer", inputs)
			}
			inputs = servedClockEvents(t, endpoint, child, "chat.reply")
		}
		if len(inputs) != count {
			continue
		}
		for _, input := range inputs {
			if len(input.Deliveries) != 1 || input.Deliveries[0].Status != "pending" || input.Deliveries[0].StartedAt != nil || input.Deliveries[0].RetryCount != 0 {
				t.Fatalf("receiver started before transfer: %+v", input)
			}
		}
		if len(servedClockEvents(t, endpoint, child, "platform.activity_requested")) != 0 {
			t.Fatal("session activity was requested before transfer")
		}
		return
	}
	t.Fatal("waiting customer input was not stored")
}

func requireNoForkWhatsAppReply(t *testing.T, peer *serveNativeProtocolPeer) {
	t.Helper()
	select {
	case reply := <-peer.sent:
		t.Fatal("unexpected session reply", reply)
	default:
	}
}

func requireForkWhatsAppReplies(t *testing.T, endpoint, child string, ids []string) {
	t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		inputs := servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")
		requests := servedClockEvents(t, endpoint, child, "platform.activity_requested")
		results := servedClockEvents(t, endpoint, child, "customer_reply.succeeded")
		if len(inputs) != len(ids) || len(requests) != len(ids) || len(results) != len(ids) {
			continue
		}
		seen := map[string]bool{}
		for _, result := range results {
			values, _ := result.Payload["result"].(map[string]any)
			id, _ := values["id"].(string)
			if seen[id] {
				t.Fatal("duplicate activity result", id)
			}
			seen[id] = true
		}
		for i, input := range inputs {
			if len(input.Deliveries) != 1 || input.Deliveries[0].Status != "delivered" || input.Deliveries[0].RetryCount != 0 || !seen[ids[i]] {
				t.Fatal("fork lost or repeated input", input, ids, results)
			}
		}
		return
	}
	t.Fatal("fork did not settle exactly one activity per input", child, ids)
}

func connectForkWhatsApp(t *testing.T, backend, mode string) (cliapp.ServeOptions, *serveNativeProtocolPeer, channelonboarding.Operation) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	peer := newServeNativeProtocolPeer(t)
	opts, _ := servedNativeProcessOptions(t, backend)
	if mode == "agent" || mode == "feed" {
		root := filepath.Join(t.TempDir(), "session")
		copyReleaseFixtureTree(t, opts.SourceRoot, root)
		opts.SourceRoot = root
		if mode == "agent" {
			addWhatsAppReplyAgent(t, opts)
		} else {
			writeStandingCandidateFile(t, filepath.Join(root, "events.yaml"), "work.requested:\n  seed: boolean\n")
			for file, change := range map[string]string{"schema.yaml": "  - work.requested\n", "nodes.yaml": "observer:\n  work.requested: {}\n"} {
				path := filepath.Join(root, file)
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				text := string(raw) + change
				if file == "schema.yaml" {
					text = strings.Replace(text, "outputs:", change+"outputs:", 1)
				}
				writeStandingCandidateFile(t, path, text)
			}
		}
	}
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	writeStandingCandidateFile(t, opts.ConfigPath, string(config)+fmt.Sprintf("\npaths:\n  swarm_dir: %q\n", opts.SwarmDir))
	enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
	return opts, peer, issue3011RegisterForSend(t, opts, peer)
}

func addWhatsAppReplyAgent(t *testing.T, opts cliapp.ServeOptions) {
	t.Helper()
	write := func(name, text string) { writeStandingCandidateFile(t, filepath.Join(opts.SourceRoot, name), text) }
	write("events.yaml", "chat.reply:\n  conversation_reference: text\n  text: text\n")
	write("agents.yaml", `writer:
  role: writer
  intent: {inline: Reply using the same conversation reference and text.}
  model: regular
  subscriptions: [inbound.whatsapp.message]
  emit_events: [chat.reply]
`)
	nodes, err := os.ReadFile(filepath.Join(opts.SourceRoot, "nodes.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	write("nodes.yaml", strings.Replace(string(nodes), "inbound.whatsapp.message:", "chat.reply:", 1))
	const key = "session-reply-fixture"
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(req llmapi.Request) (llmapi.Reply, error) {
		if reply, ok := llmapi.StartupAnswer(req); ok {
			return reply, nil
		}
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(req.Body, &body); err != nil {
			return llmapi.Reply{}, err
		}
		reply := llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "Done.", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}
		last := body.Messages[len(body.Messages)-1]
		if last.Role == "user" {
			var fields struct {
				Conversation string `json:"conversation_reference"`
				Text         string `json:"text"`
			}
			if err := json.Unmarshal([]byte(last.Content), &fields); err != nil || fields.Conversation == "" {
				return reply, fmt.Errorf("missing reply input: %v", err)
			}
			args, _ := json.Marshal(map[string]string{"conversation_reference": fields.Conversation, "text": fields.Text})
			reply.Tools = []llmapi.ToolCall{{ID: reply.ID, Name: "emit_chat_reply", Arguments: args}}
			reply.Text = ""
		}
		return reply, nil
	})
	store, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", key); err != nil {
		t.Fatal(err)
	}
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil || !strings.Contains(string(config), "  backend: anthropic\n") {
		t.Fatal("missing model configuration", err)
	}
	writeStandingCandidateFile(t, opts.ConfigPath, strings.Replace(string(config), "  backend: anthropic\n",
		fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", model.URL+"/v1"), 1))
}

func requireForkWhatsAppInput(t *testing.T, endpoint, runID string) operatorread.OperatorEventFull {
	t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		inputs := servedClockEvents(t, endpoint, runID, "inbound.whatsapp.message")
		if len(inputs) == 1 && len(inputs[0].Deliveries) == 1 && inputs[0].Deliveries[0].Terminal {
			if delivery := inputs[0].Deliveries[0]; delivery.Status != "delivered" || delivery.RetryCount != 0 || delivery.Failure != nil {
				t.Fatalf("WhatsApp node delivery in %s: %+v", runID, delivery)
			}
			return inputs[0]
		}
	}
	t.Fatal("WhatsApp input did not settle once", runID)
	return operatorread.OperatorEventFull{}
}

func TestSelectedForkWhatsAppInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			peer := newServeNativeProtocolPeer(t)
			opts, location := servedNativeProcessOptions(t, backend)
			root := filepath.Join(t.TempDir(), "session")
			copyReleaseFixtureTree(t, opts.SourceRoot, root)
			opts.SourceRoot = root
			writeStandingCandidateFile(t, filepath.Join(root, "state.yaml"), "seen: 0\n")
			writeStandingCandidateFile(t, filepath.Join(root, "nodes.yaml"), `observer:
  inbound.whatsapp.message:
    data_accumulation:
      writes: [{target_field: seen, value: state.seen + 1}]
`)
			process := startServedNativeSDKProcess(t, opts, peer)
			endpoint := process.endpoint(t) + "/v1/rpc"
			ready := requireServedNativeProcessPairing(t, endpoint, peer)
			source := requireServedNativePairingRun(t, endpoint, ready.Operation.Coordinate.BundleHash)
			reader, err := storetest.OpenChannelObservation(backend, location)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			waitServedNativeCardBeforeRestart(t, endpoint, peer, reader, source, ready.Operation.Coordinate.BundleHash)
			peer.customer("session input", "SERVED_FORK_CUSTOMER")
			check := func(runID string) string {
				t.Helper()
				for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					inputs := servedClockEvents(t, endpoint, runID, "inbound.whatsapp.message")
					if len(inputs) == 1 && len(inputs[0].Deliveries) == 1 && inputs[0].Deliveries[0].Status == "delivered" && inputs[0].Deliveries[0].Terminal {
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": runID}, &entity)
						if entity.Fields["seen"] != float64(1) {
							t.Fatalf("session input was not stored exactly once: %+v", entity.Fields)
						}
						return inputs[0].EventID
					}
				}
				t.Fatal("session input did not settle once")
				return ""
			}
			child := forkFinishedProviderEvent(t, endpoint, source, check(source), "--publication")
			for i := range 3 {
				if i != 0 {
					process = startServedNativeSDKProcess(t, opts, peer)
					endpoint = process.endpoint(t) + "/v1/rpc"
					peer.awaitPostLogin()
				}
				requireServedRunStatus(t, endpoint, child, "live")
				requireServedRunStatus(t, endpoint, source, "paused")
				check(source)
				check(child)
				if err := process.stop(); err != nil {
					t.Fatal(err, process.output.String())
				}
				requireServedNativeDisconnect(t, peer)
			}
		})
	}
}
