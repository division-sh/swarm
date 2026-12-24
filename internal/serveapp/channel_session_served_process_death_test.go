//go:build linux || darwin

package serveapp

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/operatorread"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types"
)

func TestServedWhatsAppLaunchedProcessDeathBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, kind := range []string{"inbox_delivery", "authored_activity", "authored_activity_with_reply"} {
			t.Run(backend+"/"+kind, func(t *testing.T) {
				activity, withReply := kind != "inbox_delivery", kind == "authored_activity_with_reply"
				isolateCLIAPIConfigEnv(t)
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
				peer := newServeNativeProtocolPeer(t)
				opts, location := servedNativeProcessOptions(t, backend)
				if withReply {
					opts.SourceRoot = nativeActivityReplySource(t, opts.SourceRoot)
				}
				process := startServedNativeSDKProcess(t, opts, peer)
				endpoint := process.endpoint(t) + "/v1/rpc"
				t.Cleanup(func() {
					if t.Failed() {
						t.Logf("original SDK process output:\n%s", process.output.String())
					}
				})
				ready := requireServedNativeProcessPairing(t, endpoint, peer)
				reader, err := storetest.OpenChannelObservation(backend, location)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := reader.Close(); err != nil {
						t.Error(err)
					}
				})
				text := "Inbox\n"
				if activity {
					text = "Native reply interrupted after genuine provider acceptance"
				}
				peer.mu.Lock()
				peer.withholdAck = text
				peer.mu.Unlock()
				if withReply {
					peer.customerSender()
					ctx, cancel := context.WithCancel(t.Context())
					joined := make(chan struct{})
					go func(endpoint, bundleHash string) {
						defer close(joined)
						_ = interruptedPublicationHTTP(ctx, endpoint, "event.publish", map[string]any{
							"event_name": "request.started", "bundle_hash": bundleHash,
							"payload": map[string]any{"account_id": "15551234571@s.whatsapp.net", "request_id": text}, "idempotency_key": "native-activity-reply-cut",
						})
					}(endpoint, servedEventPublishFixtureBundleHash(t, opts.SourceRoot))
					defer func() { cancel(); <-joined }()
				} else if activity {
					message, _, _ := peer.customerMessage(text, "PROCESS_DEATH_CUSTOMER")
					peer.sendEncryptedFrame(message)
				} else {
					peer.text("/inbox", "PROCESS_DEATH_INBOX")
				}
				message := awaitServedNativeProcessSend(t, peer, text)
				var original pipeline.ActivityAttemptRecord
				var recovered pipeline.ActivityAttemptRecord
				var frozenRequest map[string]any
				if activity {
					original = readServedNativeActivityAttempt(t, backend, location, message.ID)
					if original.Status != pipeline.ActivityAttemptStatusStarted || original.Tool != "whatsapp.send_text" || original.Attempt != 1 ||
						original.StartedAt.IsZero() || original.CompletedAt != nil || original.ResultEventID != "" || original.Failure != nil ||
						(original.ReplyContextID != "") != withReply {
						t.Fatal("unconfirmed provider acceptance lost its sole started activity journal", original)
					}
					frozenRequest = readServedNativeFrozenActivityRequest(t, endpoint, message, original)
					for _, name := range []string{original.SuccessEvent, original.FailureEvent} {
						var results operatorread.OperatorEventListResult
						requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{
							"filter": map[string]any{"run_id": original.RunID, "event_name": name}, "limit": 10}, &results)
						if len(results.Events) != 0 {
							t.Fatal("unconfirmed provider acceptance fabricated a terminal result", results)
						}
					}
				}
				if err := process.kill(); err != nil {
					t.Fatal("owned launched SDK process did not die and join", err)
				}
				requireServedNativeDisconnect(t, peer)
				enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
				process = startServedNativeSDKProcess(t, opts, peer)
				endpoint = process.endpoint(t) + "/v1/rpc"
				peer.awaitPostLogin()
				var restored channelonboarding.Result
				requireServedJSONRPCResult(t, endpoint, "channel.onboarding_get", map[string]any{"operation_id": ready.Operation.OperationID}, &restored)
				if restored.Readiness == nil || !restored.Readiness.Ready || restored.Operation.BindingRevision != ready.Operation.BindingRevision ||
					restored.Operation.Coordinate.RuntimeInstanceID == ready.Operation.Coordinate.RuntimeInstanceID {
					t.Fatal("process death replaced original enabled authority or lost readiness", restored)
				}
				if activity {
					recovered = requireServedNativeRecoveredActivity(t, endpoint, backend, location, message, original, frozenRequest)
				} else {
					requireServedNativeUncertainInbox(t, reader, message)
				}
				requireServedNativeNoResend(t, peer, message)
				if err := process.stop(); err != nil {
					t.Fatal("recovered SDK process did not join", err, process.output.String())
				}
				requireServedNativeDisconnect(t, peer)
				requireServedNativeNoResend(t, peer, message)
				process = startServedNativeSDKProcess(t, opts, peer)
				endpoint = process.endpoint(t) + "/v1/rpc"
				peer.awaitPostLogin()
				if activity {
					if current := requireServedNativeRecoveredActivity(t, endpoint, backend, location, message, original, frozenRequest); !reflect.DeepEqual(current, recovered) {
						t.Fatal("second restart changed the original terminal activity evidence", recovered, current)
					}
				} else {
					requireServedNativeUncertainInbox(t, reader, message)
				}
				requireServedNativeNoResend(t, peer, message)
				if err := process.stop(); err != nil {
					t.Fatal("ordinary restarted SDK process did not join", err, process.output.String())
				}
				requireServedNativeDisconnect(t, peer)
				requireServedNativeNoResend(t, peer, message)
			})
		}
	}
}

func nativeActivityReplySource(t *testing.T, nativeRoot string) string {
	t.Helper()
	root := canonicalrouting.CopyRootReplyBoundary(t, false, true)
	copyReleaseFixtureTree(t, filepath.Join(nativeRoot, "whatsapp"), filepath.Join(root, "whatsapp"))
	policy, err := os.ReadFile(filepath.Join(nativeRoot, "policy.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "policy.yaml"), string(policy))
	path := filepath.Join(root, "schema.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, path, strings.NewReplacer(
		"  waiting: {}", "  waiting: {gate: {decision: retire_service, outcomes: {retire: {advances_to: done}}}}",
		"inputs: [request.started, request.stop]", "inputs: [request.started, request.stop, inbound.whatsapp.raw, inbound.whatsapp.message]",
		"outputs: [request.finished]", "outputs: [request.finished, inbound.whatsapp.message, provider.replied]",
	).Replace(string(raw)))
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), `provider-node:
  provider.requested:
    activity:
      id: customer_reply
      tool: whatsapp.send_text
      input: {account: policy.operator_account, destination: payload.account_id, text: payload.request_id}
  customer_reply.failed: {}
`)
	return root
}

func readServedNativeActivityAttempt(t *testing.T, backend, location, messageID string) pipeline.ActivityAttemptRecord {
	t.Helper()
	id, err := uuid.Parse(messageID)
	if err != nil {
		t.Fatal(err)
	}
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := inspection.Close(); err != nil {
			t.Error(err)
		}
	}()
	var record pipeline.ActivityAttemptRecord
	var found bool
	if err := inspection.InspectSnapshot(context.Background(), func(ctx context.Context) error {
		var err error
		record, found, err = storetest.ReadServedActivityAttempt(ctx, inspection, id.String())
		return err
	}); err != nil || !found {
		t.Fatal("original activity attempt is absent or unreadable", found, err)
	}
	return record
}

func readServedNativeFrozenActivityRequest(t *testing.T, endpoint string, message servedNativeMessage, original pipeline.ActivityAttemptRecord) map[string]any {
	t.Helper()
	var requests operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{
		"filter": map[string]any{"run_id": original.RunID, "event_name": "platform.activity_requested"}, "limit": 10}, &requests)
	if len(requests.Events) != 1 || requests.Events[0].EventID != original.RequestEventID {
		t.Fatal("restart duplicated or replaced the frozen activity request", requests)
	}
	request := requests.Events[0]
	input, _ := request.Payload["input"].(map[string]any)
	target, _ := request.Payload["native_session_target"].(string)
	bundleHash, _ := request.Payload["bundle_hash"].(string)
	workflowVersion, _ := request.Payload["workflow_version"].(string)
	if request.Payload["tool"] != original.Tool || request.Payload["source_event_id"] != original.SourceEventID ||
		input["destination"] != "15551234571@s.whatsapp.net" || input["text"] != message.Body.GetConversation() ||
		!strings.HasPrefix(target, contracts.PrivateChannelActivityPrefix) || request.Payload["plan_generation"] == nil ||
		request.Payload["channel_activation_generation"] == nil || bundleHash == "" || workflowVersion == "" {
		t.Fatal("surviving request lost its original customer input/lineage", request)
	}
	return request.Payload
}

func requireServedNativeRecoveredActivity(t *testing.T, endpoint, backend, location string, message servedNativeMessage, original pipeline.ActivityAttemptRecord, frozenRequest map[string]any) pipeline.ActivityAttemptRecord {
	t.Helper()
	current := readServedNativeActivityAttempt(t, backend, location, message.ID)
	if err := pipeline.ValidateActivityAttemptTerminal(current); err != nil || current.CompletedAt == nil ||
		current.CompletedAt.Before(original.StartedAt) || current.UpdatedAt.Before(*current.CompletedAt) {
		t.Fatal("restart lost terminal activity evidence", current, err)
	}
	failure := runtimefailures.Normalize(runtimefailures.New(runtimefailures.ClassOutcomeUncertain,
		"activity_provider_outcome_uncertain", "activity-runtime", "recover_displaced_http_activity",
		map[string]any{"activity_id": original.ActivityID, "tool": original.Tool}), "activity-runtime", "recover_displaced_http_activity")
	failureValue, err := runtimefailures.EnvelopeValue(failure)
	if err != nil {
		t.Fatal(err)
	}
	expected := original
	expected.Status, expected.Failure = pipeline.ActivityAttemptStatusUncertain, &failure
	expected.ResultEventID, expected.ResultEventType = current.ResultEventID, original.FailureEvent
	expected.ResultPayload = map[string]any{"activity_id": original.ActivityID, "tool": original.Tool, "failure": failureValue}
	expected.CompletedAt, expected.UpdatedAt = current.CompletedAt, current.UpdatedAt
	if !reflect.DeepEqual(current, expected) {
		t.Fatal("restart changed original attempt lineage or its exact uncertainty result", expected, current)
	}
	if request := readServedNativeFrozenActivityRequest(t, endpoint, message, original); !reflect.DeepEqual(request, frozenRequest) {
		t.Fatal("restart changed the original frozen request payload", frozenRequest, request)
	}
	for _, name := range []string{original.SuccessEvent, original.FailureEvent} {
		var results operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{
			"filter": map[string]any{"run_id": original.RunID, "event_name": name}, "limit": 10}, &results)
		want := 0
		if name == original.FailureEvent {
			want = 1
		}
		if len(results.Events) != want {
			t.Fatal("restart changed the sole uncertain activity result", name, results)
		}
		if want == 1 {
			result := results.Events[0]
			if result.EventID != current.ResultEventID || result.RunID != original.RunID || result.SourceEventID != original.SourceEventID ||
				!result.CreatedAt.Equal(*current.CompletedAt) || !reflect.DeepEqual(result.Payload, current.ResultPayload) {
				t.Fatal("public uncertainty result differs from the original activity journal", current, result)
			}
		}
	}
	return current
}

func requireServedNativeNoResend(t *testing.T, peer *serveNativeProtocolPeer, original servedNativeMessage) {
	t.Helper()
	for {
		select {
		case sent := <-peer.sent:
			if sent.ID == original.ID || sent.Body.GetConversation() == original.Body.GetConversation() {
				t.Fatal("restart replayed the original unconfirmed native effect", sent.ID, original.ID)
			}
		default:
			return
		}
	}
}

func servedNativeProcessOptions(t *testing.T, backend string) (cliapp.ServeOptions, string) {
	t.Helper()
	opts := cliapp.ServeOptions{SourceRoot: filepath.Join(repoRootForTest(), "internal/serveapp/testdata/whatsapp-session-reply"),
		SwarmDir: t.TempDir(), StoreMode: backend}
	if err := os.Chmod(opts.SwarmDir, 0o700); err != nil {
		t.Fatal(err)
	}
	location := filepath.Join(t.TempDir(), "native-process.sqlite")
	if backend == "sqlite" {
		opts.ConfigPath = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend, location, channelOnboardingHostWorkspaceFields())
	} else {
		location = testutil.StartEmptyPostgresDSN(t)
		opts.ConfigPath = writeChannelOnboardingPostgresRuntimeConfig(t, location)
	}
	return opts, location
}

func requireServedNativeProcessPairing(t *testing.T, endpoint string, peer *serveNativeProtocolPeer) channelonboarding.Result {
	t.Helper()
	return requireServedNativeProcessPairingRequest(t, endpoint, peer, channelonboarding.VerbConnect, "native-process-pairing", "SERVED_CLAIM", false)
}

func requireServedNativeProcessPairingRequest(t *testing.T, endpoint string, peer *serveNativeProtocolPeer, verb channelonboarding.Verb, key, claimMessageID string, saveProof bool) channelonboarding.Result {
	t.Helper()
	return requireServedNativeProcessPairingClaim(t, endpoint, peer, verb, key, saveProof, func(challenge string) types.JID {
		return peer.claimMessage(challenge, claimMessageID)
	})
}

func requireServedNativeProcessPairingClaim(t *testing.T, endpoint string, peer *serveNativeProtocolPeer, verb channelonboarding.Verb, key string, saveProof bool, claim func(string) types.JID) channelonboarding.Result {
	t.Helper()
	var result channelonboarding.Result
	func() {
		began := time.Now()
		t.Logf("native %s request began=%s", verb, began.UTC().Format(time.RFC3339Nano))
		defer func() {
			t.Logf("native %s request interval=%s", verb, time.Since(began))
		}()
		requireServedJSONRPCResult(t, endpoint, "channel.onboarding_start", map[string]any{
			"provider": "whatsapp", "verb": string(verb), "save_proof": saveProof, "idempotency_key": key}, &result)
	}()
	id := result.Operation.OperationID
	deadline := time.Now().Add(5 * time.Second)
	result = requireServedNativePairingProgress(t, endpoint, result, deadline)
	peer.pair(result.Pairing.Code)
	peer.awaitPostLogin()
	requireTimedServedNativeOnboardingRetry(t, endpoint, id, "pairing_checkpoint", &result)
	if result.IdentityOperation == nil || result.Operation.Phase != channelonboarding.PhaseAwaitingExternalIdentity {
		t.Fatal("pairing was substituted for principal claim", result)
	}
	from := claim(result.IdentityOperation.Challenge)
	deadline = time.Now().Add(5 * time.Second)
	for result.Operation.Phase != channelonboarding.PhaseAwaitingOperatorConfirmation {
		if time.Now().After(deadline) {
			t.Fatal("genuine SDK claim did not reach public confirmation", result)
		}
		time.Sleep(10 * time.Millisecond)
		requireTimedServedNativeOnboardingRetry(t, endpoint, id, "claim_checkpoint", &result)
	}
	var confirmed struct {
		Binding operatorchannel.Binding `json:"binding"`
	}
	requireServedJSONRPCResult(t, endpoint, "channel.confirm", map[string]any{
		"operation_id": result.IdentityOperation.OperationID, "expected_revision": result.IdentityOperation.Revision, "approve": true}, &confirmed)
	if confirmed.Binding.ExternalAccountRef != from.String() || confirmed.Binding.Status != operatorchannel.BindingCurrent {
		t.Fatal("confirmation did not bind the exact genuine claimant", confirmed)
	}
	requireTimedServedNativeOnboardingRetry(t, endpoint, id, "activation_confirmation", &result)
	if result.Operation.Phase != channelonboarding.PhaseSucceeded || result.Readiness == nil || !result.Readiness.Ready {
		t.Fatal("SDK process did not establish enabled authority", result)
	}
	message := awaitServedNativeProcessSend(t, peer, "Swarm channel connected.")
	if message.ID != strings.ReplaceAll(result.Operation.ConfirmationOperationID, "-", "") {
		t.Fatal("confirmation send lost its original journal identity", message.ID, result.Operation)
	}
	return result
}

func awaitServedNativeProcessSend(t *testing.T, peer *serveNativeProtocolPeer, prefix string) servedNativeMessage {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case sent := <-peer.sent:
			if strings.HasPrefix(sent.Body.GetConversation(), prefix) {
				return sent
			}
		case <-deadline:
			t.Fatal("real SDK process did not send the selected encrypted output", prefix)
		}
	}
}

func requireServedNativeUncertainInbox(t *testing.T, reader storetest.ChannelObservation, message servedNativeMessage) {
	t.Helper()
	_, sourceID, found := strings.Cut(message.Body.GetConversation(), "\nReference: ")
	operationID, parseErr := uuid.Parse(message.ID)
	if !found || uuid.Validate(sourceID) != nil || parseErr != nil {
		t.Fatal("original encrypted Inbox has no exact source/effect identity", message)
	}
	plans, err := reader.ListCurrentChannelDeliveryPlans(context.Background(), "", 200)
	if err != nil {
		t.Fatal(err)
	}
	for _, plan := range plans {
		if plan.SourceKind == "response" && plan.SourceID == sourceID {
			if plan.State != "uncertain" || plan.CurrentReceiptID != "" {
				t.Fatal("startup lost unconfirmed Inbox evidence or fabricated success", plan)
			}
			receipt, found, err := reader.GetCurrentChannelSentReceipt(context.Background(), plan.DeliveryID, operationID.String())
			if err != nil || found || receipt != (render.SentReceipt{}) {
				t.Fatal("unacknowledged Inbox acquired a sent receipt", receipt, found, err)
			}
			return
		}
	}
	t.Fatal("startup lost the original launched Inbox responsibility", message.ID, sourceID, plans)
}
