//go:build linux || darwin

package serveapp

import (
	"path/filepath"
	"testing"

	"github.com/division-sh/swarm/internal/store/storetest"
)

func TestSelectedForkWhatsAppInputBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			peer := newServeNativeProtocolPeer(t)
			opts, location := servedNativeProcessOptions(t, backend)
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
			original := requireServedNativeAuthoredCustomerReply(t, endpoint, peer, false, false)
			inputs := servedClockEvents(t, endpoint, source, "inbound.whatsapp.message")
			if len(inputs) != 1 || len(inputs[0].Deliveries) != 1 || !inputs[0].Deliveries[0].Terminal {
				t.Fatalf("original session input did not finish: %+v", inputs)
			}
			child := forkFinishedProviderEvent(t, endpoint, source, inputs[0].EventID, "--publication")
			sent := awaitServedNativeProcessSend(t, peer, original.Body.GetConversation())
			if sent.ID == original.ID || sent.To.ToNonAD() != original.To.ToNonAD() ||
				sent.Body.GetConversation() != original.Body.GetConversation() {
				t.Fatal("fork did not send a distinct reply to the original customer")
			}
			for i := range 3 {
				if i != 0 {
					process = startServedNativeSDKProcess(t, opts, peer)
					endpoint = process.endpoint(t) + "/v1/rpc"
					peer.awaitPostLogin()
				}
				requireServedRunStatus(t, endpoint, child, "live")
				requireServedRunStatus(t, endpoint, source, "paused")
				inputs := servedClockEvents(t, endpoint, child, "inbound.whatsapp.message")
				if len(inputs) != 1 || len(inputs[0].Deliveries) != 1 || inputs[0].Deliveries[0].Status != "delivered" {
					t.Fatalf("child did not handle the session input once: %+v", inputs)
				}
				if err := process.stop(); err != nil {
					t.Fatal(err, process.output.String())
				}
				requireServedNativeDisconnect(t, peer)
				select {
				case sent := <-peer.sent:
					if sent.Body.GetConversation() == original.Body.GetConversation() {
						t.Fatal("unexpected second customer reply", sent.ID)
					}
				default:
				}
			}
		})
	}
}
