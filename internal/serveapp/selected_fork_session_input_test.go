//go:build linux || darwin

package serveapp

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/store/storetest"
)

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
