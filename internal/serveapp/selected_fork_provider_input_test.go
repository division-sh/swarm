package serveapp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestSelectedForkTelegramInputBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			denyProviderJourneyExternalNetwork(t)
			h := newChannelOnboardingE2EHarness(t, backend, true)
			h.opts.SourceRoot = canonicalrouting.CopyExample(t, canonicalrouting.TelegramAgent)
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
				events := servedClockEvents(t, h.rpcEndpoint(), child, "inbound.telegram.text_message")
				if len(events) != 1 || len(events[0].Deliveries) != 1 || events[0].Deliveries[0].Status != "delivered" {
					t.Fatalf("child did not handle the chat once: %+v", events)
				}
				count := 0
				for i := 0; h.provider.Delivery(i) != nil; i++ {
					if h.provider.Delivery(i)["text"] == reply {
						count++
					}
				}
				if count != 2 {
					t.Fatalf("want one reply per run, got %d", count)
				}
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

func forkFinishedProviderEvent(t *testing.T, endpoint, original, event, selector string) string {
	t.Helper()
	out, stderr, code := runServedCLICommand(t, endpoint, []string{"run", "fork", original, selector, event, "--json"})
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
			other := filepath.Join(t.TempDir(), "flow")
			writeForkWebhookSource(t, other)
			writeWorkflowValidationFixtureFile(t, filepath.Join(other, "README.md"), "A second source.\n")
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
			fork := func(args ...string) string {
				t.Helper()
				out, stderr, code := runServedCLICommand(t, rt.Endpoint, append([]string{"run", "fork", receipt.RunID, "--json"}, args...))
				var child apiv1.RunForkExecutionResult
				if code != 0 || json.Unmarshal([]byte(out), &child) != nil || child.SourceRunID != receipt.RunID ||
					child.ForkRunID == receipt.RunID || child.ForkRunStatus != "live" || child.SourceRunStatus != "paused" {
					t.Fatalf("fork exit=%d stdout=%s stderr=%s\n%s", code, out, stderr, process.outputString())
				}
				check(child.ForkRunID)
				return child.ForkRunID
			}
			first := fork("--at-event", receipt.EventIDs[0])
			// --publication accepts the event ID, not the inbound receipt ID.
			second := fork("--publication", receipt.EventIDs[0], "--source", other)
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
		})
	}
}
