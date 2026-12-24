package serveapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestSelectedForkTelegramInputBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			h := prepareForkTelegram(t, backend, canonicalrouting.CopyExample(t, canonicalrouting.TelegramAgent))
			h.start(t)
			defer h.stop(t)
			callback, signing, _ := h.provider.Registration()
			const text = "finished customer input"
			receipt := postResponsesChannelUpdate(t, callback, signing, map[string]any{
				"update_id": 835101, "message": map[string]any{
					"message_id": 835101, "from": map[string]any{"id": 2001},
					"chat": map[string]any{"id": 2001, "type": "private"}, "text": text,
				},
			}, http.StatusAccepted)
			const reply = "Swarm heard: " + text
			waitUncertainCopyDelivery(t, h, 0, reply)
			for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
				events := servedClockEvents(t, h.rpcEndpoint(), receipt.RunID, "inbound.telegram.text_message")
				if len(events) == 1 && len(events[0].Deliveries) == 1 && events[0].Deliveries[0].Terminal {
					break
				}
			}
			events := servedClockEvents(t, h.rpcEndpoint(), receipt.RunID, "inbound.telegram.text_message")
			if len(events) != 1 || len(events[0].Deliveries) != 1 || events[0].Deliveries[0].Status != "delivered" {
				t.Fatalf("original Telegram input did not finish: %+v", events)
			}
			child := forkFinishedProviderEvent(t, h.rpcEndpoint(), receipt.RunID, events[0].EventID, "--at-event")
			check := func() {
				t.Helper()
				requireServedRunStatus(t, h.rpcEndpoint(), child, "live")
				requireServedRunStatus(t, h.rpcEndpoint(), receipt.RunID, "paused")
				// The early fork result does not acknowledge the copied turn.
				requireForkTelegramSend(t, h, child, "", 1)
				events := servedClockEvents(t, h.rpcEndpoint(), child, "inbound.telegram.text_message")
				if len(events) != 1 || len(events[0].Deliveries) != 1 || events[0].Deliveries[0].Status != "delivered" {
					t.Fatalf("child did not handle the chat once: %+v", events)
				}
				requireForkTelegramReplies(t, h, reply, 2)
			}
			check()
			for range 2 {
				h.stop(t)
				listener := reserveChannelOnboardingListener(t)
				h.opts.PublicWebhookListen, h.opts.PublicWebhookListener = listener.Addr().String(), listener
				redirectExternalHosts(t, map[string]string{
					"hooks.channel-onboarding.test": "http://" + h.opts.PublicWebhookListen, "api.telegram.org": h.telegram.URL,
				})
				h.start(t)
				check()
			}
		})
	}
}

func prepareForkTelegram(t *testing.T, backend servedparity.Backend, root string) *channelOnboardingE2EHarness {
	t.Helper()
	denyProviderJourneyExternalNetwork(t)
	h := newChannelOnboardingE2EHarness(t, backend, true)
	h.opts.SourceRoot = root
	h.opts.TestLLMRuntime = nil
	model := httptest.NewServer(&receptionistAnthropicDouble{t: t, history: map[string][]string{}})
	t.Cleanup(model.Close)
	redirectExternalHosts(t, map[string]string{"api.anthropic.com": model.URL})
	writeChannelOnboardingLiveToolCredentials(t, h.credentialPath)
	store, err := credentials.NewFileStore(h.credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Set(t.Context(), "ANTHROPIC_API_KEY", "anthropic-key"); err != nil {
		t.Fatal(err)
	}
	registerChannelFixtureAccount(t, h.opts.ConfigPath, "bot-token", "420079", h.provider)
	return h
}

func requireForkTelegramReplies(t *testing.T, h *channelOnboardingE2EHarness, text string, want int) {
	t.Helper()
	count := 0
	for i := 0; h.provider.Delivery(i) != nil; i++ {
		if message := h.provider.Delivery(i); message["text"] == text {
			if fmt.Sprint(message["chat_id"]) != "2001" {
				t.Fatal("reply reached another account")
			}
			count++
		}
	}
	if count != want {
		t.Fatalf("reply count %d, want %d", count, want)
	}
}

func requireForkTelegramSend(t *testing.T, h *channelOnboardingE2EHarness, run, wantFailure string, want int) {
	t.Helper()
	isOutcome := func(name string) bool {
		name = filepath.Base(name)
		return name == "telegram_send_message.succeeded" || name == "telegram_send_message.failed" ||
			name == "send_reply.succeeded" || name == "send_reply.failed"
	}
	var page operatorread.OperatorEventListResult
	settled := false
	for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 100}, &page)
		complete := 0
		settled = true
		for _, event := range page.Events {
			if event.Payload["tool"] == "telegram.send_message" && isOutcome(event.EventName) {
				complete++
			}
			for _, delivery := range event.Deliveries {
				if !delivery.Terminal {
					settled = false
					break
				}
			}
		}
		if complete >= want && settled {
			break
		}
	}
	var requests, outcomes int
	var history []string
	for _, event := range page.Events {
		history = append(history, event.EventName)
		for _, delivery := range event.Deliveries {
			history = append(history, delivery.Status+":"+delivery.ReasonCode)
		}
		if event.Payload["tool"] != "telegram.send_message" {
			continue
		}
		if event.EventName == "platform.activity_requested" {
			requests++
			continue
		}
		if !isOutcome(event.EventName) {
			continue
		}
		outcomes++
		failure, _ := event.Payload["failure"].(map[string]any)
		detail, _ := failure["detail"].(map[string]any)
		if wantFailure == "" && (!strings.HasSuffix(event.EventName, ".succeeded") || failure != nil) ||
			wantFailure != "" && (!strings.HasSuffix(event.EventName, ".failed") || detail["code"] != wantFailure) {
			t.Fatalf("unexpected Telegram send: %s %v", event.EventName, failure)
		}
	}
	if !settled || requests != want || outcomes != want {
		t.Fatalf("Telegram request/outcome count %d/%d, settled=%t; want %d/%d and settled: %v", requests, outcomes, settled, want, want, history)
	}
}

func resumeForkTelegramSource(t *testing.T, h *channelOnboardingE2EHarness, child, original string) {
	t.Helper()
	resumeForkProviderSource(t, h.rpcEndpoint(), child, original)
}

func resumeForkProviderSource(t *testing.T, endpoint, child, original string) {
	t.Helper()
	for _, args := range [][]string{{"control", "pause", child}, {"control", "continue", original}} {
		if _, stderr, code := runServedCLICommand(t, endpoint, args); code != 0 {
			t.Fatalf("%s exit=%d: %s", args[1], code, stderr)
		}
	}
	requireServedRunStatus(t, endpoint, original, "live")
	requireServedRunStatus(t, endpoint, child, "paused")
	// Continue acknowledges the transition before the process finishes loading the run.
	for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		var result struct {
			RuntimeReadiness *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": original}, &result)
		if ready := result.RuntimeReadiness; ready != nil {
			if ready.Ready {
				return
			}
			if ready.Failure != nil {
				t.Fatalf("Continue failed: %+v", ready)
			}
		}
	}
	t.Fatal("continued original did not become ready")
}

func forkFinishedProviderEvent(t *testing.T, endpoint, original, event, selector string, extra ...string) string {
	t.Helper()
	out, stderr, code := runServedCLICommand(t, endpoint, append([]string{"run", "fork", original, selector, event, "--json"}, extra...))
	var child apiv1.RunForkExecutionResult
	if code != 0 || json.Unmarshal([]byte(out), &child) != nil || child.SourceRunID != original ||
		child.ForkRunID == original || child.ForkRunStatus != "live" || child.SourceRunStatus != "paused" || child.ForkEventID != event {
		t.Fatalf("fork exit=%d stdout=%s stderr=%s", code, out, stderr)
	}
	return child.ForkRunID
}

func TestSelectedForkProviderInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root, secret := servedForkWebhook(t)
			missing := filepath.Join(t.TempDir(), "flow")
			writeWorkflowValidationFixtureFile(t, filepath.Join(missing, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(missing, "state.yaml"), "seen: 0\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(missing, "schema.yaml"), "stages: []\ninputs: [work.requested]\noutputs: [message.seen]\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(missing, "events.yaml"), "work.requested:\nmessage.seen:\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(missing, "nodes.yaml"), "observer:\n  work.requested:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n    emit: {event: message.seen}\n")
			other := filepath.Join(t.TempDir(), "flow")
			writeForkWebhookSource(t, other)
			writeWorkflowValidationFixtureFile(t, filepath.Join(other, "README.md"), "A second source.\n")
			var writer sourceArtifactDataWriter
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { writer = p.sourceWriter })
			opts, start := clockDeploymentHarness(t, backend, other)
			process, rt := start()
			alternate := rt.BundleHash
			stop := func() {
				if code := process.stop(); code != 0 {
					t.Fatalf("serve exit=%d: %s", code, process.outputString())
				}
			}
			stop()
			opts.SourceRoot = root
			process, rt = start()
			defer stop()
			if alternate == rt.BundleHash {
				t.Fatal("explicit source must differ from the original")
			}
			url := strings.TrimSuffix(rt.Endpoint, "/v1/rpc") + "/webhooks/flow/simple"
			status, body := a9PostSignedRawIngress(t, url, secret, `{"delivery_id":"finished"}`)
			var receipt responsesChannelReceipt
			if status != http.StatusAccepted || json.Unmarshal(body, &receipt) != nil || len(receipt.EventIDs) != 1 || receipt.PublicationID == "" {
				t.Fatalf("webhook: %d %s", status, body)
			}
			check := func(run string) {
				t.Helper()
				for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					inputs := servedClockEvents(t, rt.Endpoint, run, "inbound.simple.raw")
					outputs := servedClockEvents(t, rt.Endpoint, run, "message.seen")
					if len(inputs) == 1 && len(outputs) == 1 && outputs[0].SourceEventID == inputs[0].EventID &&
						len(inputs[0].Deliveries) == 1 && inputs[0].Deliveries[0].Status == "delivered" && inputs[0].Deliveries[0].Terminal {
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": run}, &entity)
						if entity.Fields["seen"] != float64(1) {
							t.Fatalf("wrong handler count: %+v", entity.Fields)
						}
						return
					}
				}
				t.Fatal("wanted one delivered input and one reply")
			}
			check(receipt.RunID)
			bundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repoRootForTest(), missing, "")
			if err != nil {
				t.Fatal(err)
			}
			ctx := servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, process), rt.BundleHash)
			if _, err := prepareServeSourceArtifact(ctx, writer, bundle); err != nil {
				t.Fatal(err)
			}
			list := func() []string {
				t.Helper()
				var runs struct {
					Runs []operatorread.RunHeader `json:"runs"`
				}
				requireServedJSONRPCResult(t, rt.Endpoint, "run.list", map[string]any{}, &runs)
				var ids []string
				for _, run := range runs.Runs {
					ids = append(ids, run.RunID+":"+run.Status)
				}
				return ids
			}
			before := list()
			_, stderr, code := runServedCLICommand(t, rt.Endpoint, []string{"run", "fork", receipt.RunID, "--source", missing, "--at-event", receipt.EventIDs[0]})
			if code != 3 || !strings.Contains(stderr, "the selected files do not have the binding of the original provider input") ||
				!strings.Contains(stderr, "Run "+receipt.RunID+" was not paused by this command.") || !slices.Equal(before, list()) {
				t.Fatalf("missing ingress: exit=%d stderr=%s before=%v after=%v", code, stderr, before, list())
			}
			requireServedRunStatus(t, rt.Endpoint, receipt.RunID, "live")
			fork := func(args ...string) string {
				t.Helper()
				out, stderr, code := runServedCLICommand(t, rt.Endpoint, append([]string{"run", "fork", receipt.RunID, "--json"}, args...))
				var child apiv1.RunForkExecutionResult
				if code != 0 || json.Unmarshal([]byte(out), &child) != nil || child.SourceRunID != receipt.RunID ||
					child.ForkRunID == receipt.RunID || child.ForkRunStatus != "live" || child.SourceRunStatus != "paused" {
					t.Fatalf("fork exit=%d stdout=%s stderr=%s\n%s", code, out, stderr, process.outputString())
				}
				return child.ForkRunID
			}
			first := fork("--at-event", receipt.EventIDs[0])
			check(first)
			// --publication accepts the event ID, not the inbound receipt ID.
			second := fork("--publication", receipt.EventIDs[0], "--source", other)
			check(second)
			if first == second {
				t.Fatal("second fork reused the first")
			}
			var header struct {
				Run operatorread.RunHeader `json:"run"`
			}
			requireServedJSONRPCResult(t, rt.Endpoint, "run.get", map[string]any{"run_id": second}, &header)
			if header.Run.BundleHash != alternate {
				t.Fatal("publication fork did not select the other files")
			}
			for range 2 {
				stop()
				process, rt = start()
				requireServedRunStatus(t, rt.Endpoint, second, "live")
				requireServedRunStatus(t, rt.Endpoint, first, "paused")
				requireServedRunStatus(t, rt.Endpoint, receipt.RunID, "paused")
				check(receipt.RunID)
				check(first)
				check(second)
			}
			startCut := fork("--at-start")
			requireServedRunStatus(t, rt.Endpoint, startCut, "live")
			if len(servedClockEvents(t, rt.Endpoint, startCut, "inbound.simple.raw")) != 0 ||
				len(servedClockEvents(t, rt.Endpoint, startCut, "message.seen")) != 0 {
				t.Fatal("start cut replayed a later customer input")
			}
		})
	}
}

func TestSelectedForkWaitingProviderInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root, secret := servedForkWebhook(t)
			write := func(name, text string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), text) }
			write("schema.yaml", "stages: []\ninputs: [task.requested, inbound.simple.raw]\noutputs: [inbound.simple.raw]\n")
			write("events.yaml", "task.requested:\n  note: text\n")
			write("agents.yaml", "worker:\n  role: worker\n  intent: {inline: Answer the request.}\n  model: regular\n  subscriptions: [task.requested, inbound.simple.raw]\n")
			if err := os.Remove(filepath.Join(root, "nodes.yaml")); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			const key = "waiting-input-model"
			model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(req llmapi.Request) (llmapi.Reply, error) {
				if req.Number == 2 {
					close(entered)
					<-release
				}
				return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}, nil
			})
			store, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", key); err != nil {
				t.Fatal(err)
			}
			opts, start := clockDeploymentHarness(t, backend, root)
			config, err := os.ReadFile(opts.ConfigPath)
			if err != nil || !strings.Contains(string(config), "  backend: anthropic\n") {
				t.Fatalf("read fixture configuration: %v", err)
			}
			writeWorkflowValidationFixtureFile(t, opts.ConfigPath, strings.Replace(string(config), "  backend: anthropic\n",
				fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", model.URL+"/v1"), 1))
			process, rt := start()
			stop := func() {
				unblock()
				if code := process.stop(); code != 0 {
					t.Fatalf("serve exit=%d: %s", code, process.outputString())
				}
			}
			defer stop()
			publish := func(note string) servedEventPublishRPCResult {
				return requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
					"bundle_hash": rt.BundleHash, "event_name": "task.requested",
					"payload": map[string]any{"note": note}, "idempotency_key": note,
				})
			}
			initial := publish("original")
			a9RequireRootIngressSettlement(t, rt.Endpoint, initial.RunID, initial.EventID)
			if slow := publish("slow"); slow.RunID != initial.RunID {
				t.Fatal("slow task escaped the original")
			}
			select {
			case <-entered:
			case <-time.After(servedProofPollDeadline):
				t.Fatal("agent did not enter the slow turn")
			}
			url := strings.TrimSuffix(rt.Endpoint, "/v1/rpc") + "/webhooks/flow/simple"
			status, raw := a9PostSignedRawIngress(t, url, secret, `{"delivery_id":"waiting"}`)
			var receipt responsesChannelReceipt
			if status != http.StatusAccepted || json.Unmarshal(raw, &receipt) != nil || len(receipt.EventIDs) != 1 || receipt.RunID != initial.RunID {
				t.Fatalf("webhook: %d %s", status, raw)
			}
			point := receipt.EventIDs[0]
			assertForkInputStatus(t, rt.Endpoint, initial.RunID, point, "pending")
			timer := time.AfterFunc(8*time.Second, unblock)
			_, stderr, code := runServedCLICommand(t, rt.Endpoint, []string{"run", "fork", initial.RunID, "--at-event", point})
			timer.Stop()
			unblock()
			if code != 3 || !strings.Contains(stderr, "a waiting delivery cannot be restored at that point") ||
				!strings.Contains(stderr, "Run "+initial.RunID+" was not paused by this command.") {
				t.Fatalf("waiting input: exit=%d stderr=%s", code, stderr)
			}
			for i := range 3 {
				if i != 0 {
					stop()
					process, rt = start()
				}
				requireServedRunStatus(t, rt.Endpoint, initial.RunID, "live")
				a9RequireRootIngressSettlement(t, rt.Endpoint, initial.RunID, point)
				if len(model.Requests()) != 3 || len(servedClockEvents(t, rt.Endpoint, initial.RunID, "inbound.simple.raw")) != 1 {
					t.Fatalf("expected one slow turn and one webhook answer, got %d calls", len(model.Requests()))
				}
			}
		})
	}
}

func TestSelectedForkKeyedProviderInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			secret := a9SetRawIngressCredential(t)
			_, start := clockDeploymentHarness(t, backend, canonicalrouting.CopyNestedKeyedRawIngress(t))
			process, rt := start()
			defer func() {
				if code := process.stop(); code != 0 {
					t.Errorf("serve exit=%d", code)
				}
			}()
			url := strings.TrimSuffix(rt.Endpoint, "/v1/rpc") + "/webhooks/nested-shop/partner"
			var source, point string
			for _, account := range []string{"first", "second"} {
				code, raw := a9PostSignedRawIngress(t, url, secret, fmt.Sprintf(`{"delivery_id":%q}`, account))
				var receipt responsesChannelReceipt
				if code != http.StatusAccepted || json.Unmarshal(raw, &receipt) != nil || len(receipt.EventIDs) != 1 ||
					(source != "" && receipt.RunID != source) {
					t.Fatalf("customer input: %d %s", code, raw)
				}
				source, point = receipt.RunID, receipt.EventIDs[0]
				a9RequireNestedIngressSettlement(t, rt.Endpoint, point)
			}
			check := func(run string) {
				t.Helper()
				inputs := servedClockEvents(t, rt.Endpoint, run, "inbound.partner.raw")
				if run == source && len(inputs) != 2 || run != source && (len(inputs) != 1 || inputs[0].Payload["provider_event_id"] != "second") {
					t.Fatalf("customer inputs: %+v", inputs)
				}
				for _, input := range inputs {
					event := a9RequireNestedIngressSettlement(t, rt.Endpoint, input.EventID)
					for _, delivery := range event.Deliveries {
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": delivery.Target.EntityID}, &entity)
						if event.RunID != run || entity.Fields["seen"] != float64(1) ||
							delivery.Target.FlowID == "parent" && entity.Fields["id"] != input.Payload["provider_event_id"] {
							t.Fatalf("customer delivery crossed a run or was repeated: %+v", entity)
						}
					}
				}
				// The earlier customer is inherited state, not a second replayed input.
				var entities operatorread.OperatorEntityListResult
				requireServedJSONRPCResult(t, rt.Endpoint, "entity.list", map[string]any{"run_id": run}, &entities)
				accounts := map[string]string{}
				for _, item := range entities.Entities {
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": item.EntityID}, &entity)
					if key, ok := entity.Fields["id"].(string); ok && (key == "first" || key == "second") {
						if entity.Fields["seen"] != float64(1) || accounts[key] != "" {
							t.Fatalf("customer state was repeated: %+v", entity)
						}
						accounts[key] = item.EntityID
					}
				}
				if accounts["first"] == "" || accounts["second"] == "" || accounts["first"] == accounts["second"] {
					t.Fatalf("customer accounts not isolated: %v", accounts)
				}
			}
			check(source)
			child := forkFinishedProviderEvent(t, rt.Endpoint, source, point, "--at-event")
			check(child)
			check(source)
		})
	}
}
