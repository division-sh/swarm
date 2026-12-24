//go:build linux || darwin

package serveapp

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/servedparity"
)

func connectPausedWhatsApp(t *testing.T, backend string) (cliapp.ServeOptions, *serveNativeProtocolPeer, channelonboarding.Operation) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	peer := newServeNativeProtocolPeer(t)
	opts, _ := servedNativeProcessOptions(t, backend)
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	writeStandingCandidateFile(t, opts.ConfigPath, string(config)+fmt.Sprintf("\npaths:\n  swarm_dir: %q\n", opts.SwarmDir))
	enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
	return opts, peer, issue3011RegisterForSend(t, opts, peer)
}

type pausedAccountChat struct {
	endpoint      string
	runID         string
	op            channelonboarding.Operation
	start, stop   func()
	send          func(int)
	replies       func() []string
	checkProvider func()
}

func readPausedChatAccount(t *testing.T, endpoint string, op channelonboarding.Operation) channelonboarding.AccountStatus {
	t.Helper()
	var status channelonboarding.AccountStatus
	requireServedJSONRPCResult(t, endpoint, "channel.list", map[string]any{
		"scope": "deployment", "provider": op.Provider, "account": op.DeploymentAccount(),
	}, &status)
	if status.Provider != op.Provider || status.Account != op.AccountReference {
		t.Fatal("account status changed identity", status)
	}
	return status
}

func newPausedWhatsApp(t *testing.T, backend servedparity.Backend) *pausedAccountChat {
	t.Helper()
	store := "sqlite"
	if backend == servedparity.BackendExplicitPostgres {
		store = "postgres"
	}
	opts, peer, op := connectPausedWhatsApp(t, store)
	chat := &pausedAccountChat{op: op}
	peer.onACKTimeout = func(id string) {
		events := servedClockEvents(t, chat.endpoint, chat.runID, "inbound.whatsapp.message")
		t.Logf("missing receipt %s, run %s, stored messages %d", id, chat.runID, len(events))
		for _, event := range events {
			for _, delivery := range event.Deliveries {
				t.Logf("provider=%v event=%s delivery=%s status=%s reason=%s retry=%d",
					event.Payload["provider_message_reference"], event.EventID, delivery.DeliveryID, delivery.Status, delivery.ReasonCode, delivery.RetryCount)
			}
		}
	}
	var process *channelOnboardingCrashServeProcess
	chat.start = func() {
		process = startServedNativeSDKProcess(t, opts, peer)
		chat.endpoint = process.endpoint(t) + "/v1/rpc"
		peer.awaitPostLogin()
	}
	chat.stop = func() {
		if err := process.stop(); err != nil {
			t.Fatal(err)
		}
		requireServedNativeDisconnect(t, peer)
	}
	sender, from, lid := peer.customerSender()
	chat.send = func(n int) {
		id := fmt.Sprintf("PAUSED_CUSTOMER_%d", n)
		peer.sendEncrypted(sender.EncryptText(t, fmt.Sprintf("hello %d", n), id), id)
	}
	var received []string
	chat.replies = func() []string {
		for {
			select {
			case sent := <-peer.sent:
				if sent.To.ToNonAD() == from || sent.To.ToNonAD() == lid {
					received = append(received, sent.Body.GetConversation())
				}
			default:
				return received
			}
		}
	}
	return chat
}

func newPausedTelegram(t *testing.T, backend servedparity.Backend) *pausedAccountChat {
	t.Helper()
	h := newChannelOnboardingE2EHarness(t, backend, true)
	h.opts.SourceRoot = writeStandingTelegramServeFixture(t, h.telegram.URL)
	writeChannelOnboardingLiveToolCredentials(t, h.credentialPath)
	op := registerChannelFixtureAccount(t, h.opts.ConfigPath, "bot-token", "420079", h.provider)
	chat := &pausedAccountChat{op: op}
	var callback string
	chat.start = func() {
		if chat.endpoint != "" {
			listener := reserveChannelOnboardingListener(t)
			h.opts.PublicWebhookListen, h.opts.PublicWebhookListener = listener.Addr().String(), listener
			redirectExternalHosts(t, map[string]string{
				"hooks.channel-onboarding.test": "http://" + h.opts.PublicWebhookListen, "api.telegram.org": h.telegram.URL,
			})
		}
		h.start(t)
		chat.endpoint = h.rpcEndpoint()
		callback, _, _ = h.provider.RegistrationForCredential("bot-token")
	}
	chat.stop = func() { h.stop(t) }
	chat.send = func(n int) { sendStandingTelegramUpdatePublication(t, h.provider, n, 2001) }
	chat.replies = func() []string {
		var result []string
		for i := 0; h.provider.Delivery(i) != nil; i++ {
			if row := h.provider.Delivery(i); fmt.Sprint(row["chat_id"]) == "2001" {
				result = append(result, fmt.Sprint(row["text"]))
			}
		}
		return result
	}
	chat.checkProvider = func() {
		current, signing, _ := h.provider.RegistrationForCredential("bot-token")
		if current == "" || current != callback || signing == "" || h.provider.ActiveRegistrationCount() != 1 {
			t.Fatal("Telegram lost its exact provider registration")
		}
	}
	return chat
}

func TestAccountPausedChatBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		for _, provider := range []string{"whatsapp", "telegram"} {
			for _, mode := range []string{"run", "restart", "all", "returning"} {
				t.Run(string(backend)+"/"+provider+"/"+mode, func(t *testing.T) {
					var chat *pausedAccountChat
					if provider == "whatsapp" {
						chat = newPausedWhatsApp(t, backend)
					} else {
						chat = newPausedTelegram(t, backend)
					}
					chat.prove(t, mode)
				})
			}
		}
	}
}

func TestAccountReturnFromPausedForkBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			chat := newPausedWhatsApp(t, backend)
			chat.start()
			defer chat.stop()
			var identity apiv1.RuntimeIdentityResult
			requireServedJSONRPCResult(t, chat.endpoint, "runtime.identity", map[string]any{}, &identity)
			source := requireServedNativePairingRun(t, chat.endpoint, identity.SourceArtifacts[0].BundleHash)
			chat.runID = source
			checkHolder := func(run string) {
				t.Helper()
				s := readPausedChatAccount(t, chat.endpoint, chat.op)
				if len(s.Holders) != 1 || s.Holders[0].RunID != run || s.Unclaimed == nil || *s.Unclaimed != 0 {
					t.Fatalf("want only holder %s and no unclaimed messages: %+v", run, s)
				}
			}
			checkHolder(source)
			chat.send(8101)
			input := chat.inputs(t, source, 1)[0]
			ids := []string{input.Deliveries[0].DeliveryID}
			chat.requireAnswers(t, source, ids)
			child := forkFinishedProviderEvent(t, chat.endpoint, source, input.EventID, "--at-event")
			requireServedRunStatus(t, chat.endpoint, child, "live")
			requireServedRunStatus(t, chat.endpoint, source, "paused")
			checkHolder(child)
			// Live is the early acknowledgment. The copied session node only
			// answers after transfer, when ordinary Pause is available again.
			for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
				inputs := servedClockEvents(t, chat.endpoint, child, "inbound.whatsapp.message")
				if len(inputs) == 1 && len(inputs[0].Deliveries) == 1 && inputs[0].Deliveries[0].Status == "delivered" &&
					len(servedClockEvents(t, chat.endpoint, child, "customer_reply.succeeded")) == 1 &&
					slices.Equal(chat.replies(), []string{"hello 8101", "hello 8101"}) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("copied WhatsApp message did not settle once", inputs, chat.replies())
				}
			}
			requireServedOKJSONRPC(t, chat.endpoint, "run.pause", map[string]any{"run_id": child, "idempotency_key": "pause-copy"})
			requireServedRunStatus(t, chat.endpoint, child, "paused")
			checkHolder(child)
			copyEvents := func() []string {
				t.Helper()
				var ids []string
				for _, name := range []string{"inbound.whatsapp.message", "platform.activity_requested", "customer_reply.succeeded"} {
					for _, event := range servedClockEvents(t, chat.endpoint, child, name) {
						ids = append(ids, event.EventID)
					}
				}
				return ids
			}
			before := copyEvents()
			requireServedOKJSONRPC(t, chat.endpoint, "run.continue", map[string]any{"run_id": source, "idempotency_key": "continue-original"})
			requireServedRunStatus(t, chat.endpoint, source, "live")
			for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
				var read struct {
					Ready *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
				}
				requireServedJSONRPCResult(t, chat.endpoint, "run.get", map[string]any{"run_id": source}, &read)
				if read.Ready != nil && read.Ready.Ready {
					break
				}
				if read.Ready != nil && read.Ready.Failure != nil || time.Now().After(deadline) {
					t.Fatalf("original did not become ready: %+v", read.Ready)
				}
			}
			checkHolder(source)
			chat.send(8102)
			checkHolder(source)
			ids = append(ids, chat.inputs(t, source, 2)[1].Deliveries[0].DeliveryID)
			chat.requireAnswers(t, source, ids, "hello 8101")
			requireServedRunStatus(t, chat.endpoint, child, "paused")
			checkHolder(source)
			if !slices.Equal(before, copyEvents()) {
				t.Fatal("paused copy received a new input or reply")
			}
		})
	}
}

func (chat *pausedAccountChat) prove(t *testing.T, mode string) {
	t.Helper()
	chat.start()
	var identity apiv1.RuntimeIdentityResult
	requireServedJSONRPCResult(t, chat.endpoint, "runtime.identity", map[string]any{}, &identity)
	run := requireServedNativePairingRun(t, chat.endpoint, identity.SourceArtifacts[0].BundleHash)
	chat.runID = run
	target, paused := run, "paused"
	if mode == "all" {
		target, paused = "--all", "live"
	}
	control := func(verb, status string) {
		if out, stderr, code := runServedCLICommand(t, chat.endpoint, []string{"control", verb, target}); code != 0 {
			t.Fatalf("control %s: %d %s %s", verb, code, out, stderr)
		}
		requireServedRunStatus(t, chat.endpoint, run, status)
	}
	status := func() {
		s := readPausedChatAccount(t, chat.endpoint, chat.op)
		if !s.Linked || len(s.Holders) != 1 || s.Holders[0].RunID != run || s.Holders[0].BundleHash != identity.SourceArtifacts[0].BundleHash {
			t.Fatalf("registration changed: %+v", s)
		}
		if chat.op.Provider == "whatsapp" {
			if s.Health != "connected" || s.Unclaimed == nil || *s.Unclaimed != 0 {
				t.Fatalf("WhatsApp connection or unclaimed count changed: %+v", s)
			}
		} else {
			chat.checkProvider()
		}
	}
	status()
	var prior []string
	if mode == "returning" {
		chat.send(8101)
		prior = []string{chat.inputs(t, run, 1)[0].Deliveries[0].DeliveryID}
		chat.requireAnswers(t, run, prior)
	}
	control("pause", paused)
	// Both messages arrive before either is answered.
	chat.send(8101 + len(prior))
	chat.send(8102 + len(prior))
	ids := chat.queued(t, run, prior)
	status()
	if mode == "restart" {
		chat.stop()
		chat.start()
		requireServedRunStatus(t, chat.endpoint, run, paused)
		if !slices.Equal(chat.queued(t, run, prior), ids) {
			t.Fatal("restart changed waiting deliveries")
		}
		status()
	}
	control("continue", "live")
	chat.requireAnswers(t, run, ids)
	status()
	chat.stop()
}

func (chat *pausedAccountChat) inputs(t *testing.T, run string, count int) []operatorread.OperatorEventFull {
	t.Helper()
	name := "inbound.whatsapp.message"
	if chat.op.Provider == "telegram" {
		name = "inbound.telegram.text_message"
	}
	events := servedClockEvents(t, chat.endpoint, run, name)
	// event.list returns newest first. Provider replies must arrive oldest first.
	slices.Reverse(events)
	if len(events) != count {
		t.Fatalf("expected %d customer inputs, got %d", count, len(events))
	}
	for i, e := range events {
		if len(e.Deliveries) != 1 || e.Deliveries[0].RetryCount != 0 || e.Deliveries[0].Failure != nil || e.Payload["text"] != fmt.Sprintf("hello %d", 8101+i) {
			t.Fatalf("input changed: %+v", e)
		}
	}
	return events
}

func (chat *pausedAccountChat) queued(t *testing.T, run string, prior []string) []string {
	t.Helper()
	if got := chat.replies(); len(got) != len(prior) {
		t.Fatalf("replied while paused: %v", got)
	}
	var ids []string
	for i, e := range chat.inputs(t, run, len(prior)+2) {
		d := e.Deliveries[0]
		if i < len(prior) {
			if d.DeliveryID != prior[i] || !d.Terminal || d.Status != "delivered" {
				t.Fatalf("earlier delivery changed: %+v", d)
			}
			ids = append(ids, d.DeliveryID)
			continue
		}
		if d.Status != "pending" || d.StartedAt != nil || d.Terminal || d.DeliveryID == "" {
			t.Fatalf("message not parked: %+v", d)
		}
		ids = append(ids, d.DeliveryID)
	}
	return ids
}

func (chat *pausedAccountChat) requireAnswers(t *testing.T, run string, ids []string, copied ...string) {
	t.Helper()
	prefix := ""
	outcome := "customer_reply.succeeded"
	if chat.op.Provider == "telegram" {
		prefix = "Swarm heard: "
		outcome = "telegram_send_message.succeeded"
	}
	want := append([]string(nil), copied...)
	for i := range ids {
		want = append(want, fmt.Sprintf("%shello %d", prefix, 8101+i))
	}
	for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
		events := chat.inputs(t, run, len(ids))
		got := chat.replies()
		if len(got) > len(want) || !slices.Equal(got, want[:len(got)]) {
			t.Fatalf("duplicate or unordered replies: %v", got)
		}
		done := len(got) == len(want)
		for i, e := range events {
			d := e.Deliveries[0]
			if d.DeliveryID != ids[i] {
				t.Fatalf("replaced delivery: %+v", d)
			}
			done = done && d.Status == "delivered" && d.Terminal
		}
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, chat.endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 100}, &page)
		results := 0
		for _, event := range page.Events {
			if filepath.Base(event.EventName) == outcome {
				results++
			}
		}
		if done && results == len(ids) {
			if len(servedClockEvents(t, chat.endpoint, run, "platform.activity_requested")) != len(ids) {
				t.Fatal("duplicate send request")
			}
			return
		}
		if results > len(ids) || time.Now().After(deadline) {
			t.Fatalf("delivery and replies: %v, %d successes", got, results)
		}
	}
}
