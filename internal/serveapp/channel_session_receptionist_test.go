//go:build linux || darwin

package serveapp

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/sessionprovider"
	"github.com/division-sh/swarm/internal/sessionprovider/authority"
	"github.com/division-sh/swarm/internal/store/sessionstate"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"go.mau.fi/whatsmeow/types"
)

// linkedChatElection lets another publication construct the customer's receiver
// after the linked message planned it and before the message commits.
type linkedChatElection struct {
	mu      sync.Mutex
	compete func(customer string)
	lost    int
}

func (e *linkedChatElection) arm(compete func(customer string)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.compete = compete
}

func (e *linkedChatElection) losses() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.lost
}

func (e *linkedChatElection) commit(ctx context.Context, owner inboundpublication.Runner, command inboundpublication.CommitCommand) (inboundpublication.CommitResult, error) {
	for _, publication := range command.Publications {
		for _, activation := range publication.Activations {
			if activation.Identity.TemplateID != "customers" {
				continue
			}
			e.mu.Lock()
			compete := e.compete
			e.compete = nil
			e.mu.Unlock()
			if compete != nil {
				compete(activation.Instance.InstanceKey)
			}
		}
	}
	result, err := owner.CommitInboundPublication(ctx, command)
	if result.RolledBackConstruction != nil {
		e.mu.Lock()
		e.lost++
		e.mu.Unlock()
	}
	return result, err
}

// linkedChatRoles are the selected-store roles that a linked connection uses.
type linkedChatRoles interface {
	channelonboarding.Store
	inboundpublication.Runner
	runlifecycle.LandingRunReader
	effects.OutcomeStore
	sessionstate.ClaimReceiptReader
	HasCurrentChannelInputDraft(context.Context, operatorchannel.InboundText, time.Time) (bool, error)
	ListOperatorChannelBindings(context.Context, string) ([]operatorchannel.Binding, error)
	ListOperatorChannelOperations(context.Context, string) ([]operatorchannel.Operation, error)
	SettleSessionChannelClaim(context.Context, authority.Claim) (operatorchannel.ClaimSettlement, error)
	DeploymentChannelOperations() channelonboarding.OperationStore
	IsExternalEffectAuthorityCurrent(context.Context, effects.Authority) (bool, error)
}

type linkedChatStore struct {
	linkedChatRoles
	election *linkedChatElection
}

func (s *linkedChatStore) CommitInboundPublication(ctx context.Context, command inboundpublication.CommitCommand) (inboundpublication.CommitResult, error) {
	return s.election.commit(ctx, s.linkedChatRoles, command)
}

// A comms-only connection carries customer traffic, not operator authority.
func TestRunServeWhatsAppReceptionistWithoutOperatorBothStores(t *testing.T) {
	canonicalrouting.Prove(t, canonicalrouting.ArtifactID("internal/cliapp/archetypes/whatsapp-receptionist"))
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, rollover := range []bool{false, true} {
			name := backend
			if rollover {
				name += "/source_rollover"
			}
			t.Run(name, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				peer := newServeNativeProtocolPeer(t)
				peer.mu.Lock()
				peer.loginHandoff = true
				peer.mu.Unlock()
				source := t.TempDir()
				copyReleaseFixtureTree(t, filepath.Join(repoRootForTest(), "internal/cliapp/archetypes/whatsapp-receptionist"), source)
				if err := os.WriteFile(filepath.Join(source, "policy.yaml"), []byte("operator_account: '+15551234567'\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				election := &linkedChatElection{}
				if rollover {
					for path, body := range map[string]string{
						"schema.yaml":             "stages: []\ninputs: [inbound.whatsapp.message, visit.booked, visit.ended]\noutputs: [inbound.whatsapp.message, visit.booked, visit.ended]\nconnect:\n  - {event: inbound.whatsapp.message, from: ., to: customers, resolution: select-or-create}\n  - {event: visit.booked, from: ., to: customers, resolution: select-or-create}\n  - {event: visit.ended, from: ., to: customers, resolution: select-or-create}\n",
						"events.yaml":             "visit.booked:\n  conversation_reference: text\nvisit.ended:\n  conversation_reference: text\n",
						"customers/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
						"customers/schema.yaml":   "instance: conversation_reference\nstages:\n  open: {}\n  closed: {final: true}\ninputs: [inbound.whatsapp.message, visit.booked, visit.ended]\n",
						"customers/state.yaml":    "conversation_reference: text\nmessages: 0\n",
						"customers/nodes.yaml":    "desk:\n  inbound.whatsapp.message:\n    data_accumulation:\n      writes: [{target_field: messages, value: state.messages + 1}]\n  visit.booked:\n    data_accumulation:\n      writes: [{target_field: messages, value: state.messages + 1}]\n  visit.ended:\n    advances_to: closed\n",
					} {
						writeWorkflowValidationFixtureFile(t, filepath.Join(source, path), body)
					}
					prior := newServeSessionBootstrap
					newServeSessionBootstrap = func(selectRuntime serveSessionBootstrapRuntime, chat channelonboarding.Store,
						credentials operatorchannel.CredentialCurrentness, directory string, invocation *sessionprovider.InvocationState,
						enabled channelonboarding.TargetEnablementReader,
					) (serveSessionBootstrapOwner, error) {
						return prior(selectRuntime, &linkedChatStore{chat.(linkedChatRoles), election}, credentials, directory, invocation, enabled)
					}
					t.Cleanup(func() { newServeSessionBootstrap = prior })
				}
				opts := cliapp.ServeOptions{
					SourceRoot:    source,
					APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
					SwarmDir: t.TempDir(), SwarmDirSet: true, SelfCheck: true,
					WorkspaceBackend: "host", WorkspaceBackendSet: true, StoreMode: backend, StoreModeSet: true,
				}
				if err := os.Chmod(opts.SwarmDir, 0o700); err != nil {
					t.Fatal(err)
				}
				var location string
				if backend == "sqlite" {
					location = filepath.Join(t.TempDir(), "receptionist.sqlite")
					opts.ConfigPath = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend,
						location, channelOnboardingHostWorkspaceFields())
				} else {
					location = testutil.StartEmptyPostgresDSN(t)
					opts.ConfigPath = writeChannelOnboardingPostgresRuntimeConfig(t, location)
				}
				const pendingText = "Message during account activation"
				const pendingID = "PENDING_ACCOUNT_ACTIVATION"
				pendingCustomer := types.NewJID("15551234579", types.DefaultUserServer)
				if !rollover {
					var injected atomic.Bool
					opts.TestChannelOnboardingBarrier = func(boundary channelonboarding.TestLifecycleBoundary, _ string) error {
						if boundary != channelonboarding.TestAfterActivationCommitBeforePublication || !injected.CompareAndSwap(false, true) {
							return nil
						}
						peer.mu.Lock()
						before := peer.disconnected
						peer.mu.Unlock()
						sender, _, _ := peer.senderFrom(pendingCustomer, types.NewJID("100000000007", types.HiddenUserServer))
						peer.sendEncryptedFrame(sender.EncryptText(t, pendingText, pendingID))
						for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
							peer.mu.Lock()
							disconnected := peer.disconnected > before
							peer.mu.Unlock()
							if disconnected {
								t.Error("pending account activation fenced the native peer")
								return nil
							}
							time.Sleep(10 * time.Millisecond)
						}
						select {
						case <-peer.receipts:
							t.Error("pending account activation acknowledged unadmitted input")
						default:
						}
						select {
						case <-peer.sent:
							t.Error("pending account activation published customer input")
						default:
						}
						return nil
					}
				}
				process := startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
				var result channelonboarding.Result
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{"provider": "whatsapp", "verb": "connect", "save_proof": false}, &result)
				if result.Operation.Ceremony != channelonboarding.CeremonyAccountLink {
					t.Fatal("receptionist required operator authority", result.Operation.Ceremony)
				}
				result = requireServedNativePairingProgress(t, endpoint, result, time.Now().Add(5*time.Second))
				result = requireServedRevokedPairingRecovery(t, endpoint, peer, opts.SwarmDir, backend, location, result)
				peer.pair(result.Pairing.Code)
				id := result.Operation.OperationID
				for deadline := time.Now().Add(5 * time.Second); result.Operation.Phase == channelonboarding.PhaseActivatingProvider && time.Now().Before(deadline); {
					requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id, "checkpoint_only": true}, &result)
					if result.Operation.Phase == channelonboarding.PhaseActivatingProvider {
						time.Sleep(10 * time.Millisecond)
					}
				}
				peer.awaitPostLogin()
				if result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity || result.Operation.ActivationRevision != 0 ||
					result.IdentityOperation != nil || result.Connection == nil || !result.Connection.Linked || result.Readiness != nil && result.Readiness.Ready {
					t.Fatal("account-preview checkpoint published customer traffic or operator authority", result)
				}
				preview := result.Operation
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{"provider": "whatsapp", "verb": "connect", "save_proof": false}, &result)
				if !reflect.DeepEqual(result.Operation, preview) || result.IdentityOperation != nil || result.Binding != nil ||
					result.Readiness != nil && result.Readiness.Ready {
					t.Fatal("connecting again approved the retained account preview", result)
				}
				rejected := requireServedNativeCLILogout(t, endpoint, id, "reject-preview")
				if rejected.Teardown.Phase != channelonboarding.TeardownSucceeded {
					t.Fatal("rejected account was not unlinked before replacement", rejected)
				}
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{"provider": "whatsapp", "verb": "connect", "save_proof": false}, &result)
				if result.Operation.OperationID == id || result.Operation.ActivationRevision != 0 || result.IdentityOperation != nil {
					t.Fatal("account rejection did not start fresh non-executable pairing", result)
				}
				result = requireServedNativePairingProgress(t, endpoint, result, time.Now().Add(5*time.Second))
				peer.pair(result.Pairing.Code)
				id = result.Operation.OperationID
				for deadline := time.Now().Add(5 * time.Second); result.Operation.Phase == channelonboarding.PhaseActivatingProvider && time.Now().Before(deadline); {
					requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id, "checkpoint_only": true}, &result)
					if result.Operation.Phase == channelonboarding.PhaseActivatingProvider {
						time.Sleep(10 * time.Millisecond)
					}
				}
				if result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity || result.Operation.ActivationRevision != 0 || result.IdentityOperation != nil {
					t.Fatal("login handoff did not retain the non-executable account preview", result.Operation.Phase)
				}
				response := requestServedJSONRPC(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id})
				peer.awaitPostLogin()
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
				if response.Error != nil {
					t.Fatal("receptionist continuation refused", response.Error, "phase", result.Operation.Phase, "target", result.Operation.Coordinate.ContextPublicationGeneration)
				}
				if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Operation.Ceremony != channelonboarding.CeremonyAccountLink ||
					result.IdentityOperation != nil || result.Operation.BindingRevision != 0 || result.Readiness == nil || !result.Readiness.Ready {
					t.Fatalf("customer channel was not independently READY: %+v", result)
				}
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{"provider": "whatsapp", "verb": "connect", "save_proof": false}, &result)
				if result.Operation.OperationID != id || result.Readiness == nil || !result.Readiness.Ready {
					t.Fatal("second connect did not attach to the current connection", result)
				}
				var runID, bundleHash, visitor string
				publishVisit := func(name string) {
					if response := requestServedJSONRPC(t, endpoint, "event.publish", map[string]any{"run_id": runID, "bundle_hash": bundleHash, "event_name": name,
						"payload": map[string]any{"conversation_reference": visitor}}); response.Error != nil {
						t.Errorf("%s was refused: %+v", name, response.Error)
					}
				}
				if rollover {
					statuses, err := readServedLandingRuns(t.Context(), servedTestProcessRuntime(t, process))
					if err != nil || len(statuses) != 1 {
						t.Fatalf("landing run=%+v err=%v", statuses, err)
					}
					runID = statuses[0].RunID
					bundleHash = servedEventPublishFixtureBundleHash(t, source)
					election.arm(func(customer string) {
						visitor = customer
						publishVisit("visit.booked")
					})
				}
				originalReply := requireServedNativeAuthoredCustomerReply(t, endpoint, peer, false, false)
				if rollover {
					customerIs := func(stage string, life int64, lost int) {
						t.Helper()
						var customers []pipeline.WorkflowInstance
						var messages any
						for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
							instances, err := servedTestProcessRuntime(t, process).Pipeline.ListWorkflowInstances(t.Context(), runID)
							if err != nil {
								t.Fatal(err)
							}
							customers = nil
							for _, instance := range instances {
								if instance.WorkflowName == "customers" {
									customers = append(customers, instance)
								}
							}
							if len(customers) != 1 {
								continue
							}
							var entity operatorread.OperatorEntityFull
							requireServedJSONRPCResult(t, endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": customers[0].EntityID}, &entity)
							messages = entity.Fields["messages"]
							if customers[0].CurrentState == stage && customers[0].Life == life && messages == float64(2) && election.losses() == lost {
								return
							}
						}
						t.Fatalf("customers=%+v messages=%v lost=%d, want one in stage %s of life %d with 2 messages and %d lost elections", customers, messages, election.losses(), stage, life, lost)
					}
					customerIs("open", 1, 1)
					// The customer's visit is over. Their next message and another
					// one begin the flow again at the same moment.
					publishVisit("visit.ended")
					customerIs("closed", 1, 1)
					election.arm(func(string) { publishVisit("visit.booked") })
					sender, found := peer.receiver(originalReply.To)
					if !found {
						t.Fatal("original customer sender was not retained")
					}
					const returningText, returningID = "The returning customer's message", "RETURNING_CUSTOMER"
					peer.sendEncrypted(sender.sender.EncryptText(t, returningText, returningID), returningID)
					if reply := awaitServedNativeProcessSend(t, peer, returningText); reply.To.ToNonAD() != originalReply.To.ToNonAD() {
						t.Fatal("the returning customer's answer went to somebody else")
					}
					customerIs("open", 2, 2)
				}
				customer, retained := peer.receiver(originalReply.To)
				if !retained {
					t.Fatal("original customer sender was not retained")
				}
				if !rollover {
					sender, found := peer.receiver(pendingCustomer)
					if !found {
						t.Fatal("pending input lost its original encrypted sender")
					}
					peer.sendEncrypted(sender.sender.EncryptText(t, pendingText, pendingID), pendingID)
					if reply := awaitServedNativeProcessSend(t, peer, pendingText); reply.To.ToNonAD() != pendingCustomer && reply.To.ToNonAD() != sender.lid {
						t.Fatal("admitted redelivery changed the exact customer recipient")
					}
				}
				if code := process.stop(); code != 0 {
					t.Fatal("receptionist shutdown failed", code, process.outputString())
				}
				process = startServeRuntimeTestProcess(t, opts)
				process.waitForReadyLine()
				peer.awaitPostLogin()
				endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
				if result.Readiness == nil || !result.Readiness.Ready || result.IdentityOperation != nil ||
					result.Connection == nil || result.Connection.State != "connected" {
					t.Fatal("ordinary restart did not reconnect the receptionist", result)
				}
				deadline := time.Now().Add(5 * time.Second)
				for !strings.Contains(process.outputString(), "WhatsApp: reconnected (+") && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if !strings.Contains(process.outputString(), "WhatsApp: reconnected (+") {
					t.Fatal("restart did not show the linked account")
				}
				if rollover {
					previous := result.Operation
					previousAccount := result.Connection.AccountPresentation
					previousConnection := readServedNativeConnectionID(t, backend, location, id)
					if code := process.stop(); code != 0 {
						t.Fatal("shutdown before source rollover failed", code)
					}
					schemaPath := filepath.Join(source, "schema.yaml")
					schema, err := os.ReadFile(schemaPath)
					if err != nil {
						t.Fatal(err)
					}
					withOperator := strings.Replace(string(schema), "stages: []", "stages:\n  pending:\n    gate:\n      decision: retire_service\n      outcomes:\n        retire:\n          advances_to: done\n  done:\n    final: true", 1)
					if withOperator == string(schema) {
						t.Fatal("receptionist control did not add the admitted human-authority construct")
					}
					if err := os.WriteFile(schemaPath, []byte(withOperator), 0o600); err != nil {
						t.Fatal(err)
					}
					process = startServeRuntimeTestProcess(t, opts)
					process.waitForReadyLine()
					peer.awaitPostLogin()
					endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
					requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
					if result.Operation.OperationID != id || readServedNativeConnectionID(t, backend, location, id) != previousConnection ||
						result.Operation.Coordinate.BundleHash == previous.Coordinate.BundleHash ||
						result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity || result.IdentityOperation == nil ||
						result.Operation.BindingRevision != 0 || result.Readiness == nil || !result.Readiness.Ready ||
						result.Connection == nil || result.Connection.State != "connected" || result.Connection.AccountPresentation != previousAccount {
						t.Fatal("source rollover did not retain customer service with separate operator enrollment", result)
					}
					if previous.Coordinate.MatchesDurableIdentity(result.Operation.Coordinate) {
						t.Fatal("source rollover treated the previous source as current authority")
					}
					number := "15000"
					if result.IdentityOperation.Challenge == number {
						number = "15001"
					}
					for i, text := range []string{"Customer service continues during operator enrollment", "SWARM-AAAAAAAAAAAAAAAA", number, "A quoted customer reply is not operator input"} {
						messageID := []string{"ROLLOVER_CUSTOMER", "ROLLOVER_NOT_OPERATOR", "ROLLOVER_NUMBER", "ROLLOVER_CUSTOMER_QUOTE"}[i]
						message := customer.sender.EncryptText(t, text, messageID)
						if i == 3 {
							message = customer.sender.EncryptReply(t, text, messageID, originalReply.ID, originalReply.Body.GetConversation())
						}
						deliver := func() {
							peer.sendEncrypted(message, messageID)
							sent := awaitServedNativeProcessSend(t, peer, text)
							if sent.Body.GetConversation() != text || sent.To.ToNonAD() != originalReply.To.ToNonAD() && sent.To.ToNonAD() != customer.lid {
								t.Fatal("pending operator enrollment changed the exact customer reply", sent)
							}
						}
						if i == 2 {
							requireServedClaimCodeNoticeTerminal(t, endpoint, id, deliver)
						} else {
							deliver()
						}
						requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": id}, &result)
						if result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity || result.IdentityOperation == nil || result.IdentityOperation.State != operatorchannel.StateAwaitingClaim {
							t.Fatal("ordinary customer traffic was consumed as an operator claim", result)
						}
						if i >= 2 && (result.Connection == nil || result.Connection.ClaimCodeNotice == nil || result.Connection.ClaimCodeNotice.IdentityOperationID != result.IdentityOperation.OperationID) {
							t.Fatal("numeric customer miss lacked the scoped public notice", result.Connection)
						}
					}
					peer.claimMessage(result.IdentityOperation.Challenge, "ROLLOVER_OPERATOR")
					deadline = time.Now().Add(5 * time.Second)
					for result.Operation.Phase != channelonboarding.PhaseAwaitingOperatorConfirmation && time.Now().Before(deadline) {
						time.Sleep(10 * time.Millisecond)
						result = channelonboarding.Result{}
						requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id}, &result)
					}
					if result.Operation.Phase != channelonboarding.PhaseAwaitingOperatorConfirmation || result.IdentityOperation == nil || result.IdentityOperation.State != operatorchannel.StateAwaitingConfirmation {
						t.Fatal("exact operator claim did not reach separate confirmation", result)
					}
					if result.Connection != nil && result.Connection.ClaimCodeNotice != nil {
						t.Fatal("accepted claim retained a bad-code notice")
					}
					const awaitingConfirmation = "Customer service continues before the operator is confirmed"
					peer.sendEncrypted(customer.sender.EncryptText(t, awaitingConfirmation, "ROLLOVER_BEFORE_CONFIRM"), "ROLLOVER_BEFORE_CONFIRM")
					pendingReply := awaitServedNativeProcessSend(t, peer, awaitingConfirmation)
					if pendingReply.To.ToNonAD() != originalReply.To.ToNonAD() && pendingReply.To.ToNonAD() != customer.lid {
						t.Fatal("unconfirmed operator replaced the exact customer recipient", pendingReply)
					}
					var confirmed struct {
						Binding operatorchannel.Binding `json:"binding"`
					}
					requireServedJSONRPCResult(t, endpoint, "channel.confirm", map[string]any{
						"operation_id": result.IdentityOperation.OperationID, "expected_revision": result.IdentityOperation.Revision, "approve": true}, &confirmed)
					if confirmed.Binding.Status != operatorchannel.BindingCurrent || confirmed.Binding.Revision == 0 {
						t.Fatal("operator confirmation did not produce its exact current binding", confirmed)
					}
					requireServedJSONRPCResult(t, endpoint, "channel.onboarding_retry", map[string]any{"operation_id": id}, &result)
					if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Operation.BindingRevision == 0 || result.Readiness == nil || !result.Readiness.Ready {
						t.Fatal("confirmed operator did not gain its separately admitted authority", result)
					}
				}
				logout := requireServedNativeCLILogout(t, endpoint, "whatsapp", "receptionist-logout")
				if logout.OperationID != id || logout.Teardown.Phase != channelonboarding.TeardownSucceeded {
					t.Fatal("provider logout did not unlink the current receptionist", logout)
				}
				if code := process.stop(); code != 0 {
					t.Fatal("logged-out receptionist shutdown failed", code)
				}
			})
		}
	}
}
