//go:build linux || darwin

package serveapp

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packadmission"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/destructivereset"
	"github.com/division-sh/swarm/internal/store/sessionstate"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestRunServeWhatsAppSignedPairingBothStores(t *testing.T) {
	canonicalrouting.Prove(t, canonicalrouting.ArtifactID("internal/serveapp/testdata/whatsapp-session"))
	testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{revokedPairing: true})
}

func TestRunServeWhatsAppQuotedCardDecisionBothStores(t *testing.T) {
	testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{quotedRetirement: true})
}

func TestRunServeWhatsAppAuthoredCustomerReplyBothStores(t *testing.T) {
	canonicalrouting.Prove(t, canonicalrouting.ArtifactID("internal/serveapp/testdata/whatsapp-session-reply"))
	testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{authoredReply: true})
}

func TestRunServeWhatsAppAuthoredUncertainReplyRestartBothStores(t *testing.T) {
	testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{authoredReply: true, uncertainReply: true})
}

func TestRunServeWhatsAppNoticeAcknowledgmentBothStores(t *testing.T) {
	canonicalrouting.Prove(t, canonicalrouting.ArtifactID("internal/serveapp/testdata/whatsapp-session-notice"))
	testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{noticeAcknowledgment: true})
}

func TestRunServeWhatsAppPublicResetRetainsPairingBothStores(t *testing.T) {
	for _, clearSource := range []bool{false, true} {
		name := "retained_source"
		if clearSource {
			name = "cleared_source"
		}
		t.Run(name, func(t *testing.T) {
			testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{resetSources: &clearSource})
		})
	}
}

type servedNativeJourneyProof struct {
	issue3214Takeover    bool
	recoveryOwner        func() *serveSessionBootstrap
	revokedPairing       bool
	quotedRetirement     bool
	explicitLogout       bool
	resetSources         *bool
	authoredReply        bool
	uncertainReply       bool
	noticeAcknowledgment bool
}

func testRunServeWhatsAppSignedPairing(t *testing.T, proof servedNativeJourneyProof) {
	t.Helper()
	quotedRetirement, resetSources := proof.quotedRetirement, proof.resetSources
	authoredReply, uncertainReply := proof.authoredReply, proof.uncertainReply
	if resetSources != nil {
		prior := buildSelectedAPICapabilities
		buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
			caps, err := prior(owner, req)
			if err == nil && caps.ResetCoordinator != nil {
				caps.ResetCoordinator = observedNativeReset{DestructiveResetCoordinator: caps.ResetCoordinator, t: t}
			}
			return caps, err
		}
		t.Cleanup(func() { buildSelectedAPICapabilities = prior })
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var takeover *issue3214Takeover
			if proof.issue3214Takeover {
				takeover = installIssue3214Takeover(t)
			}
			isolateCLIAPIConfigEnv(t)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
			peer := newServeNativeProtocolPeer(t)
			opts := cliapp.ServeOptions{SourceRoot: filepath.Join(repoRootForTest(), "internal/serveapp/testdata/whatsapp-session"),
				APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
				SwarmDir: t.TempDir(), SwarmDirSet: true, SelfCheck: true,
				WorkspaceBackend: "host", WorkspaceBackendSet: true, StoreMode: backend, StoreModeSet: true}
			if authoredReply {
				opts.SourceRoot = filepath.Join(repoRootForTest(), "internal/serveapp/testdata/whatsapp-session-reply")
			}
			if proof.issue3214Takeover {
				original := opts.SourceRoot
				opts.SourceRoot = filepath.Join(t.TempDir(), "source")
				copyReleaseFixtureTree(t, original, opts.SourceRoot)
				addIssue3214HandledOutcome(t, opts.SourceRoot)
			}
			if proof.noticeAcknowledgment {
				opts.SourceRoot = filepath.Join(repoRootForTest(), "internal/serveapp/testdata/whatsapp-session-notice")
			}
			if proof.recoveryOwner != nil {
				original := opts.SourceRoot
				opts.SourceRoot = filepath.Join(t.TempDir(), "source")
				copyReleaseFixtureTree(t, original, opts.SourceRoot)
				issue3011NoticeSource(t, opts.SourceRoot)
			}
			if err := os.Chmod(opts.SwarmDir, 0o700); err != nil {
				t.Fatal(err)
			}
			var activationCommitted atomic.Bool
			opts.TestChannelOnboardingBarrier = func(boundary channelonboarding.TestLifecycleBoundary, _ string) error {
				if boundary == channelonboarding.TestAfterActivationCommitBeforePublication {
					activationCommitted.Store(true)
					return errors.New("interrupt served native activation before process publication")
				}
				return nil
			}
			storeDSN := ""
			if backend == "sqlite" {
				storeDSN = filepath.Join(t.TempDir(), "paired-serve.sqlite")
				opts.ConfigPath = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend,
					storeDSN, channelOnboardingHostWorkspaceFields())
			} else {
				storeDSN = testutil.StartEmptyPostgresDSN(t)
				opts.ConfigPath = writeChannelOnboardingPostgresRuntimeConfig(t, storeDSN)
			}
			var noticeCalls *atomic.Int32
			if proof.noticeAcknowledgment {
				noticeCalls = configureNativeNoticeProvider(t, opts.ConfigPath)
			}
			process := startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			peer.onACKTimeout = func(id string) { logServedNativeWait(t, endpoint, peer, "encrypted_ack:"+id) }
			t.Cleanup(func() {
				if t.Failed() {
					logServedNativeWait(t, endpoint, peer, "failed_original_journey")
					t.Logf("original served output:\n%s", process.outputString())
				}
			})
			var result channelonboarding.Result
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{
				"provider": "whatsapp", "verb": "connect", "save_proof": false, "idempotency_key": "native-pairing"}, &result)
			id := result.Operation.OperationID
			originalID := id
			deadline := time.Now().Add(5 * time.Second)
			result = requireServedNativePairingProgress(t, endpoint, result, deadline)
			if proof.revokedPairing {
				result = requireServedRevokedPairingRecovery(t, endpoint, peer, opts.SwarmDir, backend, storeDSN, result)
				id = result.Operation.OperationID
			}
			peer.pair(result.Pairing.Code)
			_, initialPrekeyUploads := peer.awaitPostLogin()
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id, "checkpoint_only": true}, &result)
			preview := result.Operation
			if preview.Phase != channelonboarding.PhaseAwaitingExternalIdentity || preview.ActivationRevision != 0 ||
				result.IdentityOperation != nil || result.Binding != nil || result.Readiness != nil && result.Readiness.Ready {
				t.Fatal("operator account preview advanced before approval", result)
			}
			for _, key := range []string{"native-pairing", ""} {
				result = channelonboarding.Result{}
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{
					"provider": "whatsapp", "verb": "connect", "save_proof": false, "idempotency_key": key}, &result)
				if proof.revokedPairing && key != "" {
					if result.Operation.OperationID != originalID || result.Operation.Phase != channelonboarding.PhaseFailed ||
						result.Operation.FailureCode != "session_pairing_revoked" || result.IdentityOperation != nil || result.Binding != nil ||
						result.Readiness != nil && result.Readiness.Ready {
						t.Fatal("keyed replay replaced or activated the terminal original pairing")
					}
					continue
				}
				if !reflect.DeepEqual(result.Operation, preview) || result.IdentityOperation != nil || result.Binding != nil ||
					result.Readiness != nil && result.Readiness.Ready {
					t.Fatal("connecting again began operator enrollment before account approval", result)
				}
			}
			result = channelonboarding.Result{}
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id}, &result)
			if result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity || result.IdentityOperation == nil ||
				result.Pairing != nil || result.Operation.Coordinate.ValidateContext() != nil {
				t.Fatal("signed pairing did not reach the original runless operator claim", result)
			}
			identityID := result.IdentityOperation.OperationID
			from := peer.claim(result.IdentityOperation.Challenge)
			previous := result.Operation.Coordinate
			if code := process.stop(); code != 0 {
				t.Fatal("paired RunServe did not join before recovery", code, process.outputString())
			}
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			postLogins, uploads := peer.awaitPostLogin()
			if postLogins < 2 || uploads != initialPrekeyUploads {
				t.Fatal("normal restart lost provider prekey state or skipped post-login", postLogins, uploads, initialPrekeyUploads)
			}
			result = channelonboarding.Result{}
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id}, &result)
			if result.Operation.Phase != channelonboarding.PhaseAwaitingOperatorConfirmation || result.IdentityOperation == nil ||
				result.IdentityOperation.OperationID != identityID ||
				result.IdentityOperation.State != operatorchannel.StateAwaitingConfirmation ||
				result.IdentityOperation.ExternalAccountRef != from.String() || result.IdentityOperation.ConversationRef != from.String() || result.Operation.Coordinate.ValidateContext() != nil ||
				result.Operation.Coordinate.RuntimeInstanceID == previous.RuntimeInstanceID || result.Operation.Coordinate.BundleHash != previous.BundleHash {
				t.Fatal("encrypted claim did not reach authenticated confirmation without a business target", result.Operation, result.IdentityOperation, "want sender", from.String())
			}
			peer.mu.Lock()
			connections := peer.connections
			peer.mu.Unlock()
			if connections < 2 {
				t.Fatal("ordinary restart did not restore a genuine SDK connection", connections)
			}
			var confirmed struct {
				Operation operatorchannel.Operation `json:"operation"`
				Binding   operatorchannel.Binding   `json:"binding"`
			}
			requireServedJSONRPCResult(t, endpoint, "channel.confirm", map[string]any{
				"operation_id": result.IdentityOperation.OperationID, "expected_revision": result.IdentityOperation.Revision, "approve": true}, &confirmed)
			if confirmed.Operation.State != operatorchannel.StateBound || confirmed.Binding.Status != operatorchannel.BindingCurrent {
				t.Fatal("public confirmation did not commit the exact encrypted claimant", confirmed)
			}
			if confirmed.Binding.ExternalAccountRef != from.String() || confirmed.Binding.ConversationRef != from.String() {
				t.Fatal("confirmed binding differs from the genuine encrypted claimant", confirmed.Binding)
			}
			interrupted := requestServedJSONRPC(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id})
			if interrupted.Error == nil || !activationCommitted.Load() {
				t.Fatal("native target/activation did not reach the deliberate publication interruption", interrupted)
			}
			result = channelonboarding.Result{}
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
			if result.Operation.Phase != channelonboarding.PhasePublishingProcessActivation || result.Operation.Coordinate.ContextPublicationGeneration < 1 ||
				result.Operation.BindingRevision != confirmed.Binding.Revision || result.Operation.ActivationRevision < 1 {
				t.Fatal("served native target and activation were not committed through their canonical owners", result.Operation)
			}
			if code := process.stop(); code != 0 {
				t.Fatal("paired RunServe shutdown failed", code, process.outputString())
			}
			opts.TestChannelOnboardingBarrier = nil
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			result = channelonboarding.Result{}
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
			if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Readiness == nil || !result.Readiness.Ready {
				t.Fatal("interrupted native activation did not recover to executable readiness", result)
			}
			reader, err := storetest.OpenChannelObservation(backend, storeDSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := reader.Close(); err != nil {
					t.Error(err)
				}
			})
			select {
			case sent := <-peer.sent:
				if sent.ID != strings.ReplaceAll(result.Operation.ConfirmationOperationID, "-", "") || sent.Body.GetConversation() != "Swarm channel connected." {
					t.Fatal("served confirmation journal differs from decrypted provider output", sent)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("ready native channel had no genuine decrypted confirmation send")
			}
			var cards []servedNativeMessage
			// Every source fixture declares the initial retirement gate. Join
			// its exact send before the ordinary-restart no-redispatch cut.
			pairingRunID := requireServedNativePairingRun(t, endpoint, result.Operation.Coordinate.BundleHash)
			cards = append(cards, waitServedNativeCardBeforeRestart(t, endpoint, peer, reader, pairingRunID, result.Operation.Coordinate.BundleHash)...)
			if takeover != nil {
				observeIssue3214Takeover(t, takeover, endpoint, pairingRunID, reader, func(card issue3214Card) string {
					selected := awaitServedNativeInputMessage(t, peer, "\nReference: "+card.CardID+"\n")
					awaitIssue3214NativeReceipt(t, reader, card.CardID, selected.ID)
					const message = "ISSUE3214_TAKEOVER_REPLY"
					peer.mu.Lock()
					before := peer.acceptedSends
					peer.mu.Unlock()
					peer.reply("Retire", message, selected)
					text := render.IntentObservationQuery{Kind: render.IntentText, Provider: "whatsapp",
						MessageReference: message, ConversationReference: from.String(), InterfaceKey: result.Operation.Interface.Key()}
					waitTextReplyIntent(t, reader, text, "control")
					action := servedNativeInputActionObservation(t, endpoint, result.Operation.Coordinate.BundleHash, text)
					state := observeIssue3214Action(t, reader, action.ProviderEventID)
					peer.mu.Lock()
					after := peer.acceptedSends
					peer.mu.Unlock()
					t.Logf("WhatsApp encrypted message acknowledged at transport, action=%s new sends=%d", state, after-before)
					return state
				})
				if code := process.stop(); code != 0 {
					t.Fatalf("takeover observation serve did not join: exit=%d", code)
				}
				return
			}
			peer.mu.Lock()
			settledSends := peer.acceptedSends
			peer.mu.Unlock()
			if proof.recoveryOwner != nil {
				exerciseServedSessionRecovery(t, opts, process, peer, result.Operation.OperationID, false, proof.recoveryOwner, storeDSN)
				return
			}
			if code := process.stop(); code != 0 {
				t.Fatal("enabled RunServe shutdown failed", code, process.outputString())
			}
			completed := result.Operation
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			result = channelonboarding.Result{}
			requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
			if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Readiness == nil || !result.Readiness.Ready ||
				result.Operation.IdentityOperationID != identityID || result.Operation.BindingRevision != completed.BindingRevision ||
				result.Operation.Coordinate.RuntimeInstanceID == completed.Coordinate.RuntimeInstanceID {
				t.Fatal("completed native restart lost its original responsibility", result.Operation, result.Readiness)
			}
			peer.mu.Lock()
			restartedSends := peer.acceptedSends
			peer.mu.Unlock()
			if restartedSends != settledSends {
				t.Fatalf("ordinary restart accepted another outbound message: before=%d after=%d", settledSends, restartedSends)
			}
			select {
			case sent := <-peer.sent:
				t.Fatalf("unexpected queued send during ordinary restart: original_confirmation_operation_id=%s expected_confirmation_message_id=%s expected_confirmation_body=%q actual_message_id=%s actual_body=%s",
					completed.ConfirmationOperationID, strings.ReplaceAll(completed.ConfirmationOperationID, "-", ""), "Swarm channel connected.", sent.ID, sent.Body.String())
			default:
			}
			if proof.noticeAcknowledgment {
				notice := requireServedNativeNoticeAcknowledgment(t, endpoint, peer, reader, result.Operation)
				if code := process.stop(); code != 0 {
					t.Fatal("native notice RunServe did not join before restart", code, process.outputString())
				}
				requireServedNativeDisconnect(t, peer)
				process = startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
				peer.awaitPostLogin()
				requireNativeNoticeReadback(t, endpoint, 0)
				if noticeCalls.Load() != 2 {
					t.Fatal("notice producer did not use its authenticated provider exactly once per turn", noticeCalls.Load())
				}
				if code := process.stop(); code != 0 {
					t.Fatal("acknowledged native notice failed its restart join", code, process.outputString())
				}
				requireServedNativeDisconnect(t, peer)
				for {
					select {
					case resent := <-peer.sent:
						if resent.ID == notice.ID || strings.Contains(resent.Body.GetConversation(), "Notice: Observed native notice") {
							t.Fatal("restart resent the acknowledged native notice", resent)
						}
					default:
						return
					}
				}
			}
			if authoredReply {
				message := requireServedNativeAuthoredCustomerReply(t, endpoint, peer, uncertainReply, false)
				if code := process.stop(); code != 0 {
					t.Fatal("authored activity RunServe did not join before restart", code, process.outputString())
				}
				enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
				process = startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
				peer.awaitPostLogin()
				requireServedNativeActivityResult(t, endpoint, message.ID, "15551234571@s.whatsapp.net", message.Body.GetConversation(), uncertainReply)
				if !uncertainReply {
					requireServedUnusedWhatsAppRaw(t, endpoint)
				}
				select {
				case resent := <-peer.sent:
					t.Fatal("restart resent a terminal or uncertain authored activity", resent.ID)
				default:
				}
			}
			if quotedRetirement {
				peer.text("Please review the service", "SERVED_RETIRE_TRIGGER")
				waitServedNativePendingCard(t, endpoint)
			}
			peer.text("/inbox", "SERVED_INBOX")
			observation := render.IntentObservationQuery{Kind: render.IntentText, Provider: "whatsapp",
				MessageReference: "SERVED_INBOX", ConversationReference: from.String(), InterfaceKey: result.Operation.Interface.Key()}
			waitTextReplyIntent(t, reader, observation, "entry")
			requireNativeIntentObservationScope(t, reader, observation)
			cards = append(cards, requireServedNativeInboxReply(t, endpoint, peer, reader, opts.SourceRoot)...)
			if proof.explicitLogout {
				requireServedNativeExplicitLogout(t, endpoint, peer, result.Operation)
				if code := process.stop(); code != 0 {
					t.Fatal("explicit logout RunServe failed to join", code, process.outputString())
				}
				requireServedNativeDisconnect(t, peer)
				peer.mu.Lock()
				connections := peer.connections
				peer.mu.Unlock()
				process = startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
				var historical channelonboarding.Result
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &historical)
				if historical.Operation.Phase != channelonboarding.PhaseRetired || historical.Logout == nil ||
					historical.Logout.Teardown.Phase != channelonboarding.TeardownSucceeded || historical.Readiness != nil && historical.Readiness.Ready {
					t.Fatal("logout restart restored executable authority or lost history", historical)
				}
				if code := process.stop(); code != 0 {
					t.Fatal("historical logout RunServe failed to join", code, process.outputString())
				}
				peer.mu.Lock()
				resumed := peer.connections
				peer.mu.Unlock()
				if resumed != connections {
					t.Fatal("logout restart implicitly reconnected the retired account", connections, resumed)
				}
				return
			}
			if quotedRetirement {
				requireServedNativeQuotedRetirement(t, endpoint, peer, reader, observation, cards)
				if code := process.stop(); code != 0 {
					t.Fatal("quoted retirement RunServe did not join", code, process.outputString())
				}
				return
			}
			pairingFiles, err := filepath.Glob(filepath.Join(opts.SwarmDir, readServedNativeConnectionID(t, backend, storeDSN, id), "session.json"))
			if err != nil || len(pairingFiles) != 1 {
				t.Fatal("single actual pairing owner has no exact retained header", pairingFiles, err)
			}
			pairingPath := pairingFiles[0]
			pairingHeader, err := os.ReadFile(pairingPath)
			if err != nil {
				t.Fatal(err)
			}
			if resetSources != nil {
				requireServedJSONRPCResult(t, endpoint, "runtime.nuke", map[string]any{
					"include_source_artifacts": *resetSources, "idempotency_key": "served-native-reset"}, &struct{}{})
				requireServedNativeOperationWithdrawn(t, endpoint, id)
			} else {
				var unbound struct {
					Binding operatorchannel.Binding `json:"binding"`
				}
				for range 2 {
					requireServedJSONRPCResult(t, endpoint, "channel.unbind", map[string]any{
						"interface": result.Operation.Interface.Selector, "expected_revision": confirmed.Binding.Revision,
						"idempotency_key": "served-native-unbind"}, &unbound)
					if unbound.Binding.Status == operatorchannel.BindingCurrent || unbound.Binding.Revision <= confirmed.Binding.Revision {
						t.Fatal("public unbind retained executable principal authority", unbound.Binding)
					}
				}
				result = channelonboarding.Result{}
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
				if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Operation.ConfirmationOperationID != completed.ConfirmationOperationID ||
					result.Readiness == nil || result.Readiness.Ready || result.Pairing != nil {
					t.Fatal("public native unbind lost historical success or retained execution/pairing disclosure", result)
				}
			}
			connected := requireServedNativeDisconnect(t, peer)
			if code := process.stop(); code != 0 {
				t.Fatal("retained enabled RunServe shutdown failed", code, process.outputString())
			}
			process = startServeRuntimeTestProcess(t, opts)
			process.waitForReadyLine()
			endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
			if resetSources != nil {
				requireServedNativeOperationWithdrawn(t, endpoint, id)
			} else {
				result = channelonboarding.Result{}
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
				if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Operation.ConfirmationOperationID != completed.ConfirmationOperationID ||
					result.Readiness == nil || result.Readiness.Ready {
					t.Fatal("ordinary restart lost history or adopted the unbound native responsibility", result)
				}
			}
			peer.mu.Lock()
			unchanged := peer.connections == connected
			peer.mu.Unlock()
			if !unchanged {
				t.Fatal("ordinary restart reconnected an explicitly retired parent")
			}
			if code := process.stop(); code != 0 {
				t.Fatal("post-unbind dormant RunServe shutdown failed", code, process.outputString())
			}
			after, err := os.ReadFile(pairingPath)
			if err != nil || !bytes.Equal(pairingHeader, after) {
				t.Fatal("unbind/restart deleted or rewrote retained v1 pairing identity", err)
			}
			fixture, providerState, err := sessionstate.OpenSDKFixture(context.Background(), filepath.Join(filepath.Dir(pairingPath), "provider.db"))
			if err != nil {
				t.Fatal(err)
			}
			accountRef := peer.account.ToNonAD().String()
			device, err := providerState.CurrentDevice(context.Background(), accountRef)
			closeErr := fixture.Close()
			if err != nil || closeErr != nil || device == nil || device.ID == nil || device.ID.ToNonAD().String() != accountRef {
				t.Fatal("public unbind deleted or adopted the SDK-owned paired account", err, closeErr)
			}
			select {
			case sent := <-peer.sent:
				t.Fatal("served Inbox or confirmation was resent without another request", sent.ID)
			default:
			}
		})
	}
}

func requireServedRevokedPairingRecovery(t *testing.T, endpoint string, peer *serveNativeProtocolPeer, directory, backend, location string, result channelonboarding.Result) channelonboarding.Result {
	t.Helper()
	old := result.Operation
	connectionID := readServedNativeConnectionID(t, backend, location, old.OperationID)
	peer.mu.Lock()
	handoff := peer.loginHandoff
	peer.loginHandoff = false
	peer.mu.Unlock()
	peer.pair(result.Pairing.Code)
	peer.awaitPostLogin()
	path := filepath.Join(directory, connectionID, "session.json")
	header, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	peer.mu.Lock()
	wire := peer.wire
	peer.mu.Unlock()
	if err := wire.Send(peer.ctx, waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "401"},
		Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}}}); err != nil {
		t.Fatal(err)
	}
	joined := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		peer.mu.Lock()
		joined = peer.disconnected == peer.connections
		peer.mu.Unlock()
		if joined {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !joined {
		t.Fatal("native revocation did not finish its original peer")
	}
	var revoked channelonboarding.Result
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": old.OperationID}, &revoked)
	if revoked.Operation.OperationID != old.OperationID || revoked.Operation.Phase != channelonboarding.PhaseActivatingProvider ||
		revoked.Pairing == nil || *revoked.Pairing != (channelonboarding.PairingReadback{Status: "failed"}) ||
		revoked.Connection == nil || revoked.Connection.State != "error" || revoked.Connection.Cause != "logged out" || revoked.Connection.Reason != "logged out" ||
		revoked.IdentityOperation != nil || revoked.Binding != nil || revoked.Operation.ActivationRevision != 0 ||
		revoked.Readiness != nil && revoked.Readiness.Ready {
		t.Fatal("exact native revocation did not remain observable without QR or executable authority")
	}
	result = channelonboarding.Result{}
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{"provider": "whatsapp", "verb": "connect", "save_proof": false}, &result)
	if result.Operation.OperationID == old.OperationID || readServedNativeConnectionID(t, backend, location, result.Operation.OperationID) == connectionID ||
		result.Operation.SessionAccount != (operatorchannel.SessionAccountAdmission{}) || result.IdentityOperation != nil || result.Binding != nil ||
		result.Operation.ActivationRevision != 0 || result.Readiness != nil && result.Readiness.Ready {
		t.Fatal("revoked pairing reused the old reservation or granted authority")
	}
	var retained channelonboarding.Result
	requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": old.OperationID}, &retained)
	if retained.Operation.Phase != channelonboarding.PhaseFailed || retained.Operation.FailureCode != "session_pairing_revoked" ||
		readServedNativeConnectionID(t, backend, location, old.OperationID) != connectionID || retained.Operation.SessionAccount != (operatorchannel.SessionAccountAdmission{}) {
		t.Fatal("replacement did not retain the exact terminalized parent")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(header, after) {
		t.Fatal("replacement changed retained pairing evidence", err)
	}
	fixture, owner, err := sessionstate.OpenSDKFixture(peer.ctx, filepath.Join(filepath.Dir(path), "provider.db"))
	if err != nil {
		t.Fatal(err)
	}
	device, readErr := owner.CurrentDevice(peer.ctx, peer.account.ToNonAD().String())
	closeErr := fixture.Close()
	if readErr != nil || closeErr != nil || device == nil || device.ID == nil || device.Deleted {
		t.Fatal("revocation deleted or reopened the old private device", readErr, closeErr)
	}
	peer.mu.Lock()
	joined = peer.disconnected == peer.connections-1
	peer.loginHandoff = handoff
	peer.mu.Unlock()
	if !joined {
		t.Fatal("fresh reservation opened before the revoked peer joined")
	}
	return requireServedNativePairingProgress(t, endpoint, result, time.Now().Add(5*time.Second))
}

type observedNativeReset struct {
	apiv1.DestructiveResetCoordinator
	t *testing.T
}

func (p observedNativeReset) Execute(ctx context.Context, request destructivereset.Request) (destructivereset.ExecutionResult, error) {
	result, err := p.DestructiveResetCoordinator.Execute(ctx, request)
	if err != nil {
		p.t.Logf("selected native reset cause: %v", err)
	}
	return result, err
}

func requireServedNativeOperationWithdrawn(t *testing.T, endpoint, operationID string) {
	t.Helper()
	response := requestServedJSONRPC(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": operationID})
	if response.Error == nil || response.Error.Data["code"] != apiv1.ChannelOperationNotFoundCode {
		t.Fatal("reset did not withdraw the exact old channel operation", response.Error)
	}
}

func requireNativeIntentObservationScope(t *testing.T, reader storetest.ChannelObservation, exact render.IntentObservationQuery) {
	t.Helper()
	for name, mutate := range map[string]func(*render.IntentObservationQuery){
		"provider":     func(q *render.IntentObservationQuery) { q.Provider = "telegram" },
		"message":      func(q *render.IntentObservationQuery) { q.MessageReference = "FOREIGN_MESSAGE" },
		"conversation": func(q *render.IntentObservationQuery) { q.ConversationReference = "foreign@s.whatsapp.net" },
		"interface":    func(q *render.IntentObservationQuery) { q.InterfaceKey = "foreign" },
	} {
		changed := exact
		mutate(&changed)
		if _, found, err := reader.ObserveChannelIntent(context.Background(), changed); err != nil || found {
			t.Fatal("read-only native intent lookup crossed its exact scope", name, found, err)
		}
	}
	for name, mutate := range map[string]func(*render.IntentObservationQuery){
		"dual selector":        func(q *render.IntentObservationQuery) { q.ProviderEventID = "invented-publication-identity" },
		"missing conversation": func(q *render.IntentObservationQuery) { q.ConversationReference = "" },
		"wrong kind":           func(q *render.IntentObservationQuery) { q.Kind = render.IntentAction },
	} {
		changed := exact
		mutate(&changed)
		if _, found, err := reader.ObserveChannelIntent(context.Background(), changed); err == nil || found {
			t.Fatal("read-only native intent lookup accepted an ambiguous selector", name, found, err)
		}
	}
}

func requireServedNativeDisconnect(t *testing.T, peer *serveNativeProtocolPeer) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		peer.mu.Lock()
		connected, disconnected := peer.connections, peer.disconnected
		peer.mu.Unlock()
		if connected == disconnected {
			return connected
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("public unbind did not close its original SDK wire")
	return 0
}

func requireServedNativeInboxReply(t *testing.T, endpoint string, peer *serveNativeProtocolPeer, reader storetest.ChannelObservation, sourceRoot string) []servedNativeMessage {
	t.Helper()
	projection, err := packadmission.FromBundle(loadWorkflowValidationBundleAt(t, sourceRoot))
	if err != nil {
		t.Fatal(err)
	}
	bounds, err := packfixture.ChannelPlanByID(t, projection.ChannelPlans, "whatsapp").PresentationBounds()
	if err != nil {
		t.Fatal(err)
	}
	var sent servedNativeMessage
	var cards []servedNativeMessage
	deadline := time.After(5 * time.Second)
waiting:
	for {
		select {
		case sent = <-peer.sent:
			if strings.HasPrefix(sent.Body.GetConversation(), "Inbox\n") {
				break waiting
			}
			cards = append(cards, sent)
		case <-deadline:
			t.Fatal("served encrypted Inbox request did not produce a decrypted reply", cards)
		}
	}
	var page struct {
		Items []struct {
			Kind string `json:"kind"`
			Card struct {
				ID    string `json:"card_id"`
				Title string `json:"title"`
			} `json:"decision_card"`
			Notice struct {
				ID   string `json:"mailbox_id"`
				Type string `json:"type"`
			} `json:"notice"`
		} `json:"items"`
		Unread     int    `json:"unread_informational_notices"`
		NextCursor string `json:"next_cursor"`
	}
	requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"status": "pending", "limit": 200}, &page)
	if page.NextCursor != "" || page.Unread != 0 {
		t.Fatal("served baseline Inbox has unexpected notices or pages", page)
	}
	var entries []render.InboxEntry
	for _, item := range page.Items {
		entry := render.InboxEntry{Kind: "card", ID: item.Card.ID, Label: item.Card.Title, Status: "pending"}
		if item.Kind == "notice" {
			entry = render.InboxEntry{Kind: "notice", ID: item.Notice.ID, Label: item.Notice.Type, Status: "pending"}
		}
		entries = append(entries, entry)
	}
	baseText, err := render.InboxText(page.Unread, entries, page.NextCursor != "")
	if err != nil {
		t.Fatal(err)
	}
	for _, card := range cards {
		matched := false
		for _, item := range page.Items {
			if item.Kind == "decision_card" && strings.HasPrefix(card.Body.GetConversation(), item.Card.Title+"\n") &&
				strings.Contains(card.Body.GetConversation(), "\nReference: "+item.Card.ID) {
				matched = true
			}
		}
		if !matched {
			t.Fatal("served peer emitted output outside the public pending cards/Inbox", card.Body.GetConversation())
		}
	}
	settlementDeadline := time.Now().Add(5 * time.Second)
	var last []render.Candidate
	for time.Now().Before(settlementDeadline) {
		plans, err := reader.ListCurrentChannelDeliveryPlans(context.Background(), "", 200)
		last = plans
		if err != nil {
			t.Fatal(err)
		}
		for _, plan := range plans {
			if plan.SourceKind != "response" || plan.State != "sent" {
				continue
			}
			receipt, found, err := reader.GetCurrentChannelSentReceipt(context.Background(), plan.DeliveryID, plan.CurrentReceiptID)
			if err != nil {
				t.Fatal(err)
			}
			if !found || receipt.DeliveryReference != sent.ID {
				continue
			}
			if sent.ID != strings.ReplaceAll(receipt.OperationID, "-", "") || receipt.RenderID != plan.CurrentRenderID {
				t.Fatal("decrypted native Inbox differs from its exact journal identity", sent.ID, receipt)
			}
			var uncertain []render.Candidate
			for _, candidate := range plans {
				if candidate.Audience == plan.Audience && candidate.State == "uncertain" &&
					(candidate.SourceKind == "card" || candidate.SourceKind == "notice") {
					uncertain = append(uncertain, candidate)
				}
			}
			sort.Slice(uncertain, func(i, j int) bool {
				return uncertain[i].SourceKind+uncertain[i].SourceID < uncertain[j].SourceKind+uncertain[j].SourceID
			})
			text := baseText
			var recovery []render.RecoveryChoice
			for i, candidate := range uncertain {
				var detail struct {
					Card struct {
						ID            string    `json:"card_id"`
						Status        string    `json:"status"`
						DeferredUntil time.Time `json:"deferred_until"`
					} `json:"decision_card"`
				}
				requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": candidate.SourceID}, &detail)
				if candidate.SourceKind != "card" || detail.Card.ID != candidate.SourceID || detail.Card.Status != "pending" {
					t.Fatal("baseline Inbox uncertainty no longer names its pending canonical card", candidate, detail)
				}
				if i == 0 {
					text += "\nOlder copies may be outdated. Current state:"
				}
				text += "\ncard [" + candidate.SourceID[:8] + "] Decision: pending"
				if !detail.Card.DeferredUntil.IsZero() {
					text += "; Deferred until: " + detail.Card.DeferredUntil.UTC().Format(time.RFC3339Nano)
				}
				recovery = append(recovery, render.RecoveryChoice{DeliveryID: candidate.DeliveryID,
					Label: "Resend card [" + candidate.SourceID[:8] + "]"})
			}
			frozen, err := render.FreezeResponse(plan.SourceID, text, plan.Audience)
			if len(recovery) != 0 {
				frozen, err = render.FreezeRecoveryInbox(plan.SourceID, text, recovery, plan.Audience)
			}
			if err != nil {
				t.Fatal(err)
			}
			frozen, err = render.WithPresentation(frozen, bounds, 0)
			if err != nil {
				t.Fatal(err)
			}
			actions, err := render.ControlsForRender(frozen)
			if err != nil {
				t.Fatal(err)
			}
			for i := range actions {
				// The text formatter requires an opaque token but never displays it.
				actions[i].Token = "presentation-only"
			}
			want, err := render.TextReplyPresentation(frozen, actions)
			if err != nil {
				t.Fatal(err)
			}
			if sent.Body.GetConversation() != want {
				t.Fatal("decrypted native Inbox differs from canonical public state and recovery presentation", sent.Body.GetConversation(), want)
			}
			return cards
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("decrypted native Inbox had no exact settled delivery receipt", sent.ID, sent.Body.GetConversation(), last)
	return nil
}

func waitServedNativeCardBeforeRestart(t *testing.T, endpoint string, peer *serveNativeProtocolPeer, reader storetest.ChannelObservation, runID, bundleHash string) []servedNativeMessage {
	t.Helper()
	cardID := waitServedNativePendingCard(t, endpoint, runID)
	var runs struct {
		Runs       []operatorread.RunHeader `json:"runs"`
		NextCursor string                   `json:"next_cursor"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"bundle_hash": bundleHash, "limit": 500}, &runs)
	if runs.NextCursor != "" {
		t.Fatal("native pre-restart card set has unobserved runs")
	}
	expected := make(map[string]string)
	for _, run := range runs.Runs {
		if run.BundleHash == bundleHash && run.Status == "live" {
			id := waitServedNativePendingCard(t, endpoint, run.RunID)
			if expected[id] != "" {
				t.Fatal("native pre-restart card set repeats an obligation", id)
			}
			expected[id] = run.RunID
		}
	}
	if expected[cardID] != runID {
		t.Fatal("native pre-restart card set omits its selected root", expected)
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	var cards []servedNativeMessage
	for {
		var sent servedNativeMessage
		select {
		case sent = <-peer.sent:
		case <-deadline.C:
			t.Fatal("native card was not delivered before ordinary restart", cardID)
		}
		var page struct {
			Items []struct {
				Kind string `json:"kind"`
				Card struct {
					ID    string `json:"card_id"`
					RunID string `json:"run_id"`
				} `json:"decision_card"`
			} `json:"items"`
		}
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"status": "pending", "limit": 200}, &page)
		sourceID := ""
		for _, item := range page.Items {
			if item.Kind != "decision_card" || !strings.Contains(sent.Body.GetConversation(), "\nReference: "+item.Card.ID) {
				continue
			}
			if !strings.HasPrefix(sent.Body.GetConversation(), "Retire service\n") || sourceID != "" || expected[item.Card.ID] == "" || expected[item.Card.ID] != item.Card.RunID {
				t.Fatal("native card does not match one exact public retirement gate", sent.Body.String(), page)
			}
			sourceID = item.Card.ID
		}
		if sourceID == "" {
			t.Fatal("native card has no exact public retirement gate", sent.Body.String(), page)
		}
		for {
			plans, err := reader.ListCurrentChannelDeliveryPlans(context.Background(), "", 200)
			if err != nil {
				t.Fatal(err)
			}
			settled := false
			for _, plan := range plans {
				if plan.SourceKind != "card" || plan.SourceID != sourceID || plan.State != "sent" {
					continue
				}
				receipt, found, err := reader.GetCurrentChannelSentReceipt(context.Background(), plan.DeliveryID, plan.CurrentReceiptID)
				if err != nil {
					t.Fatal(err)
				}
				settled = found && receipt.DeliveryReference == sent.ID && receipt.RenderID == plan.CurrentRenderID
				if settled {
					break
				}
			}
			if settled {
				break
			}
			select {
			case <-deadline.C:
				t.Fatal("native card has no exact settled receipt before ordinary restart", sourceID, sent.ID)
			case <-time.After(10 * time.Millisecond):
			}
		}
		cards = append(cards, sent)
		delete(expected, sourceID)
		if len(expected) == 0 {
			return cards
		}
	}
}

func requireServedNativeQuotedRetirement(t *testing.T, endpoint string, peer *serveNativeProtocolPeer,
	reader storetest.ChannelObservation, observation render.IntentObservationQuery, cards []servedNativeMessage,
) {
	t.Helper()
	cardID := waitServedNativePendingCard(t, endpoint)
	var selected servedNativeMessage
	for _, card := range cards {
		if strings.Contains(card.Body.GetConversation(), "\nReference: "+cardID+"\n") {
			if selected.ID != "" {
				t.Fatal("served baseline has multiple retirement cards")
			}
			selected = card
		}
	}
	if selected.ID == "" {
		select {
		case selected = <-peer.sent:
		case <-time.After(5 * time.Second):
			plans, err := reader.ListCurrentChannelDeliveryPlans(context.Background(), "", 200)
			t.Fatal("served native retirement card was not delivered", plans, err)
		}
	}
	retirementChoice := false
	for _, line := range strings.Split(selected.Body.GetConversation(), "\n") {
		if label, action := strings.CutPrefix(line, "Action: "); action && render.MatchesTextControl(label, "Retire") {
			retirementChoice = true
		}
	}
	if !strings.Contains(selected.Body.GetConversation(), "\nReference: "+cardID+"\n") || !retirementChoice {
		t.Fatal("served peer did not receive the actual retirement choice", selected.Body.GetConversation())
	}
	var detail struct {
		Card struct {
			ID      string `json:"card_id"`
			Status  string `json:"status"`
			Verdict string `json:"verdict"`
		} `json:"decision_card"`
	}
	requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": cardID}, &detail)
	if detail.Card.ID != cardID || detail.Card.Status == "decided" {
		t.Fatal("delivered retirement card was not publicly pending", detail)
	}
	peer.reply("Retire", "SERVED_QUOTED_RETIRE", selected)
	observation.MessageReference = "SERVED_QUOTED_RETIRE"
	waitTextReplyIntent(t, reader, observation, "control")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": cardID}, &detail)
		if detail.Card.ID == cardID && detail.Card.Status == "decided" && detail.Card.Verdict == "retire" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("durable encrypted reply did not decide the exact public retirement card", detail)
}

func waitServedNativePendingCard(t *testing.T, endpoint string, runID ...string) string {
	t.Helper()
	params := map[string]any{"status": "pending", "limit": 200}
	if len(runID) != 0 {
		params["run_id"], params["entity_id"], params["anchor_kind"] = runID[0], runID[0], "stage_gate"
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var page struct {
			Items []struct {
				Kind string `json:"kind"`
				Card struct {
					ID    string `json:"card_id"`
					RunID string `json:"run_id"`
				} `json:"decision_card"`
			} `json:"items"`
		}
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", params, &page)
		if len(page.Items) == 1 && page.Items[0].Kind == "decision_card" && page.Items[0].Card.ID != "" {
			if len(runID) != 0 && page.Items[0].Card.RunID != runID[0] {
				t.Fatal("native stage gate belongs to another run", page)
			}
			return page.Items[0].Card.ID
		}
		if len(page.Items) > 1 {
			t.Fatal("native quoted-action proof has ambiguous pending cards", page)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("genuine encrypted business input did not reach its authored stage gate")
	return ""
}
