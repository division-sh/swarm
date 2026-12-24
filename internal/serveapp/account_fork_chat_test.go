//go:build linux || darwin

package serveapp

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"go.mau.fi/whatsmeow/types"
)

const accountForkGate = "TEST_ACCOUNT_FORK_GATE"

func installAccountForkGate(t *testing.T, path string) {
	takeover := installIssue3214Takeover(t)
	takeover.afterRelease = func() {
		if strings.HasSuffix(path, "failed") {
			panic("test failure before transfer")
		}
	}
	go func() {
		<-takeover.entered
		fmt.Fprintln(os.Stdout, accountForkGate+" reached")
		for t.Context().Err() == nil {
			if _, err := os.Stat(path); err == nil {
				takeover.release()
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
}

func TestAccountForkTakeoverBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range []string{"live", "failed"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				opts, peer, op := connectPausedWhatsApp(t, backend)
				gate := filepath.Join(t.TempDir(), mode)
				t.Setenv(accountForkGate, gate)
				process := startServedNativeSDKProcess(t, opts, peer)
				endpoint := process.endpoint(t) + "/v1/rpc"
				peer.awaitPostLogin()
				var identity apiv1.RuntimeIdentityResult
				requireServedJSONRPCResult(t, endpoint, "runtime.identity", map[string]any{}, &identity)
				source := requireServedNativePairingRun(t, endpoint, identity.SourceArtifacts[0].BundleHash)
				holder := func(run string) {
					t.Helper()
					s := readPausedChatAccount(t, endpoint, op)
					if len(s.Holders) != 1 || s.Holders[0].RunID != run || s.Unclaimed == nil || *s.Unclaimed != 0 {
						t.Fatalf("want holder %s and no unclaimed messages: %+v", run, s)
					}
				}
				holder(source)
				sender, from, lid := peer.customerSender()
				send := func(text, id string) { peer.sendEncrypted(sender.EncryptText(t, text, id), id) }
				reply := func(text string, to, linked types.JID) {
					t.Helper()
					select {
					case got := <-peer.sent:
						if got.Body.GetConversation() != text || (got.To.ToNonAD() != to.ToNonAD() && got.To.ToNonAD() != linked.ToNonAD()) {
							t.Fatalf("wrong reply: %+v", got)
						}
					case <-time.After(servedProofPollDeadline):
						t.Fatalf("missing reply to %q: %s", text, process.output.String())
					}
				}
				send("first", "FORK_FIRST")
				reply("first", from, lid)
				original := servedClockEvents(t, endpoint, source, "inbound.whatsapp.message")
				if len(original) != 1 {
					t.Fatal("expected one original message", original)
				}
				child := forkFinishedProviderEvent(t, endpoint, source, original[0].EventID, "--at-event")
				for deadline := time.Now().Add(servedProofPollDeadline); !strings.Contains(process.output.String(), accountForkGate+" reached"); time.Sleep(10 * time.Millisecond) {
					if strings.Contains(process.output.String(), "runtime.error component=run_fork") {
						t.Fatal("fork failed before transfer", process.output.String())
					}
					if time.Now().After(deadline) {
						t.Fatal("fork did not reach transfer", process.output.String())
					}
				}
				holder(child)
				send("second", "FORK_SECOND")
				send("third", "FORK_THIRD")
				other, otherID, otherLID := peer.senderFrom(types.NewJID("15551234573", types.DefaultUserServer), types.NewJID("100000000005", types.HiddenUserServer))
				peer.sendEncrypted(other.EncryptText(t, "new", "FORK_NEW"), "FORK_NEW")
				holder(child)
				inputs := servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")
				slices.Reverse(inputs)
				want := []string{"first", "second", "third", "new"}
				if len(inputs) != len(want) || len(servedClockEvents(t, endpoint, source, "inbound.whatsapp.message")) != 1 {
					t.Fatal("messages not stored in the fork", inputs)
				}
				for i, event := range inputs {
					if event.Payload["text"] != want[i] || len(event.Deliveries) != 1 || event.Deliveries[0].Status != "pending" || event.Deliveries[0].StartedAt != nil {
						t.Fatal("input started before transfer", event)
					}
				}
				if len(peer.sent) != 0 {
					t.Fatal("reply during takeover")
				}
				if err := os.WriteFile(gate, nil, 0600); err != nil {
					t.Fatal(err)
				}
				var sent []string
				if mode == "live" {
					for range want {
						select {
						case got := <-peer.sent:
							text := got.Body.GetConversation()
							to, linked := from, lid
							if text == "new" {
								to, linked = otherID, otherLID
							}
							if got.ID == "" || !slices.Contains(want, text) || slices.Contains(sent, text) ||
								(got.To.ToNonAD() != to.ToNonAD() && got.To.ToNonAD() != linked.ToNonAD()) {
								t.Fatalf("unexpected or repeated reply: %+v", got)
							}
							sent = append(sent, text)
						case <-time.After(servedProofPollDeadline):
							t.Fatal("missing reply", sent)
						}
					}
					holder(child)
				}
				requireServedRunStatus(t, endpoint, child, mode)
				requireServedRunStatus(t, endpoint, source, "paused")
				for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
					after := servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")
					slices.Reverse(after)
					if len(after) != len(inputs) || len(peer.sent) != 0 {
						t.Fatal("message lost or answered twice", after)
					}
					done := true
					for i, event := range after {
						d := event.Deliveries[0]
						if d.DeliveryID != inputs[i].Deliveries[0].DeliveryID || d.RetryCount != 0 {
							t.Fatal("changed delivery", d)
						}
						done = done && d.Status == "delivered" && d.Terminal
						if mode == "failed" && (d.Status != "dead_letter" || d.ReasonCode != "run_failed") {
							t.Fatal("failed run lost its waiting message", d)
						}
					}
					if mode == "failed" || done && len(servedClockEvents(t, endpoint, child, "customer_reply.succeeded")) == len(inputs) {
						if mode == "live" && len(servedClockEvents(t, endpoint, child, "platform.activity_requested")) != len(inputs) {
							t.Fatal("expected one send request per input")
						}
						// Same-sender handling order is a separate DC-6 issue.
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("messages not settled", after)
					}
				}
				if err := process.stop(); err != nil {
					t.Fatal(err, process.output.String())
				}
			})
		}
	}
}
