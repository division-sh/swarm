package serveapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/packadmission"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/bootverify"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/google/uuid"
	"gopkg.in/yaml.v3"
)

type channelAnchorLLMRuntime struct{ telegramPhraseBotLLMRuntime }

func (r channelAnchorLLMRuntime) ContinueManagedSession(ctx context.Context, session *runtimellm.Session, call runtimellm.ManagedCall) (*runtimellm.Response, error) {
	message, err := call.ProviderMessage(ctx, session)
	if err != nil {
		return nil, err
	}
	surface, ok := managedcapabilities.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("anchor proof lacks admitted managed capabilities")
	}
	observed, err := runtimellm.ObserveAPIRequestCapabilitySurface(surface, session.Tools)
	if err != nil {
		return nil, err
	}
	response := &runtimellm.Response{
		Message: runtimellm.Message{Role: "assistant", Content: "Observed."}, SessionID: session.ID, CapabilitySurface: &observed,
	}
	event := call.Frame().Turn.Event.Type
	if message.Role != "tool" && (strings.HasSuffix(event, "observer.requested") || strings.HasSuffix(event, "notice.requested")) {
		tool := runtimellm.ToolCall{ID: "human-" + session.ID, Name: "ask_human", Arguments: map[string]any{
			"scope": "flow", "category": "review", "description": "Review the observed work.",
		}}
		if strings.HasSuffix(event, "notice.requested") {
			tool.Name = "notify_human"
			tool.Arguments = map[string]any{"summary": "Observed notice", "context": map[string]any{"proof": "mailbox-completion"}}
		}
		var payload struct {
			DeadlineAt string `json:"deadline_at"`
		}
		if err := json.Unmarshal(call.Frame().Turn.Event.Payload, &payload); err != nil {
			return nil, err
		}
		if payload.DeadlineAt != "" {
			tool.Arguments.(map[string]any)["deadline_at"] = payload.DeadlineAt
		}
		response.ToolCalls = []runtimellm.ToolCall{tool}
		response.Message.ToolCalls = response.ToolCalls
		response.ToolOutputAuthority = &runtimellm.ToolOutputAuthority{
			ProviderOperationID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("channel-anchor:"+call.Frame().FrameID)).String(),
			SettledAt:           time.Now().UTC(),
		}
	}
	return response, nil
}

func TestChannelDeliveryRealAnchorProducersPublicJourney(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		for _, presentation := range []string{"cli", "channel"} {
			t.Run(string(backend)+"/"+presentation, func(t *testing.T) {
				observation := &channelReconcileObservation{}
				h, bundleHash := startChannelAnchorPublicJourney(t, backend, "anchor-token", false, 0, func(opts *cliapp.ServeOptions) {
					observation.configure(opts)
					opts.TestChannelReconcileCadence = render.ReconcileCadence{Ordinary: time.Hour, Native: time.Hour}
				})
				reader := openChannelAnchorObservation(t, h)
				var channels struct {
					Channels []channelonboarding.ConnectedChannelReadback `json:"channels"`
				}
				requireServedJSONRPCResult(t, h.rpcEndpoint(), "channel.list", map[string]any{}, &channels)
				var interfaceKey string
				telegramIdentities := 0
				for _, channel := range channels.Channels {
					if channel.Identity.Interface.ChannelPackID == "telegram" && (channel.Operation == nil || !channel.Operation.DeploymentRegistration) {
						telegramIdentities++
						interfaceKey = channel.Identity.Interface.Key()
					}
				}
				if !h.registration.DeploymentRegistration && telegramIdentities != 1 {
					t.Fatalf("anchor journey requires one exact Telegram channel identity, got %d", telegramIdentities)
				}
				if h.registration.DeploymentRegistration {
					interfaceKey = h.registration.Interface.Key()
				}
				for _, kind := range []decisioncard.AnchorKind{decisioncard.AnchorKindStageGate, decisioncard.AnchorKindHumanTask, decisioncard.AnchorKindProposedEffect} {
					t.Run(string(kind), func(t *testing.T) {
						flowInstance := "chat/reviews"
						if kind == decisioncard.AnchorKindHumanTask {
							flowInstance = "chat/observers"
						}
						seed := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
							"event_name": "work.requested", "bundle_hash": bundleHash, "run_id": seedServedPublicationRun(t, h.runtime),
							"payload": map[string]any{"seed": true}, "idempotency_key": "channel-anchor-" + string(kind),
						})
						gateID := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindStageGate, "chat/reviews")
						if presentation == "cli" {
							if kind != decisioncard.AnchorKindStageGate {
								event := "observer.requested"
								if kind == decisioncard.AnchorKindProposedEffect {
									event = "effect.requested"
								}
								requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
									"event_name": event, "run_id": seed.RunID, "source_event_id": seed.EventID,
									"payload": map[string]any{"seed": true}, "idempotency_key": "producer-" + string(kind),
								})
							}
							card := waitChannelPublicCard(t, h, seed.RunID, kind, flowInstance)
							decideRegisteredAnchorCLI(t, h, card, kind == decisioncard.AnchorKindProposedEffect)
							requireServedOKJSONRPC(t, h.rpcEndpoint(), "run.pause", map[string]any{"run_id": seed.RunID, "idempotency_key": "cli-anchor-pause-" + string(kind)})
							requireServedOKJSONRPC(t, h.rpcEndpoint(), "run.stop", map[string]any{"run_id": seed.RunID, "idempotency_key": "cli-anchor-stop-" + string(kind)})
							return
						}
						waitChannelAnchorObservedReceipt(t, reader, gateID)
						if kind != decisioncard.AnchorKindStageGate {
							event := "observer.requested"
							if kind == decisioncard.AnchorKindProposedEffect {
								event = "effect.requested"
							}
							requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
								"event_name": event, "run_id": seed.RunID, "source_event_id": seed.EventID,
								"payload": map[string]any{"seed": true}, "idempotency_key": "producer-" + string(kind),
							})
						}
						cardID := waitChannelPublicCard(t, h, seed.RunID, kind, flowInstance)
						messageID := waitChannelAnchorObservedReceipt(t, reader, cardID)
						message := h.provider.Delivery(messageID - 1)
						label := "Approve"
						token, found := telegramCallbackToken(message, label)
						if !found {
							t.Fatalf("real %s card lacks approve action: %v", kind, message)
						}
						var arrived <-chan struct{}
						var release func()
						var dispatchCut render.ReconcileMark
						if kind == decisioncard.AnchorKindProposedEffect {
							arrived, release = h.provider.PauseNextDeliveryResponse()
							t.Cleanup(release)
						}
						post := func(update int, occurrence string) {
							t.Helper()
							callback, signing, _ := h.provider.Registration()
							if names := postChannelTelegramOperatorUpdate(t, callback, signing, map[string]any{
								"update_id": update,
								"callback_query": map[string]any{
									"id": occurrence, "from": map[string]any{"id": 7000},
									"message": map[string]any{"message_id": messageID, "chat": map[string]any{"id": 1001, "type": "private"}},
									"data":    token,
								},
							}); len(names) != 0 {
								t.Fatalf("operator anchor action leaked business events: %v", names)
							}
						}
						post(837000+messageID, "anchor-"+cardID)
						waitChannelAnchorPublicApproval(t, h, cardID)
						if arrived != nil {
							select {
							case <-arrived:
							case <-time.After(15 * time.Second):
								t.Fatal("approved effect did not reach the real provider request")
							}
							var readback struct {
								Card struct {
									Verdict string `json:"verdict"`
								} `json:"decision_card"`
								Effect decisioncard.ProposedEffectReadback `json:"effect"`
							}
							requireServedJSONRPCResult(t, h.rpcEndpoint(), "mailbox.get", map[string]any{"mailbox_id": cardID}, &readback)
							if readback.Card.Verdict != "approve" || readback.Effect.DispatchState == "" || readback.Effect.DispatchState == "succeeded" {
								t.Fatalf("approval inferred completed dispatch while provider response is blocked: %+v", readback)
							}
							// This action is running inside the worker's current pass;
							// post-commit demand must survive until that pass returns.
							observation.mu.Lock()
							mark := observation.mark
							observation.mu.Unlock()
							var active bool
							dispatchCut, active = mark()
							if !active {
								t.Fatal("activity cut lost its exact channel Process")
							}
							release()
							deadline := time.Now().Add(15 * time.Second)
							for {
								requireServedJSONRPCResult(t, h.rpcEndpoint(), "mailbox.get", map[string]any{"mailbox_id": cardID}, &readback)
								if readback.Effect.DispatchState == "succeeded" {
									break
								}
								if time.Now().After(deadline) {
									t.Fatalf("real approved effect did not settle: %+v", readback)
								}
								time.Sleep(20 * time.Millisecond)
							}
							count := 0
							for index := 0; ; index++ {
								delivery := h.provider.Delivery(index)
								if delivery == nil {
									break
								}
								if delivery["text"] == "review" && fmt.Sprint(delivery["chat_id"]) == "42" {
									count++
								}
							}
							if count != 1 {
								t.Fatalf("actual approved provider effect count=%d, want one", count)
							}
						}
						waitChannelAnchorTerminalEdit(t, h, messageID)
						if kind == decisioncard.AnchorKindProposedEffect {
							waitChannelAnchorDispatchEdit(t, h, messageID, "succeeded")
							observation.oneAfter(t, dispatchCut, render.ReconcileOrdinary)
						}
						post(838000+messageID, "double-tap-"+cardID)
						waitChannelAnchorRejectedIntent(t, reader, interfaceKey, fmt.Sprint(838000+messageID))
						requireServedOKJSONRPC(t, h.rpcEndpoint(), "run.pause", map[string]any{
							"run_id": seed.RunID, "idempotency_key": "channel-anchor-pause-" + string(kind),
						})
						var events struct {
							Events []struct {
								RunID     string `json:"run_id"`
								EventName string `json:"event_name"`
							} `json:"events"`
							NextCursor string `json:"next_cursor"`
						}
						requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{
							"filter": map[string]any{"run_id": seed.RunID, "event_name": "mailbox.card_decided"}, "limit": 2,
						}, &events)
						if len(events.Events) != 1 || events.NextCursor != "" || events.Events[0].RunID != seed.RunID || events.Events[0].EventName != "mailbox.card_decided" {
							t.Fatalf("double tap changed exact completion cardinality: %+v", events)
						}
						requireServedOKJSONRPC(t, h.rpcEndpoint(), "run.stop", map[string]any{
							"run_id": seed.RunID, "idempotency_key": "channel-anchor-stop-" + string(kind),
						})
					})
				}
			})
		}
	}
}

func TestChannelDeliveryReconciliationActivityDispatchPublicJourney(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		for _, presentation := range []string{"cli", "channel"} {
			t.Run(string(backend)+"/"+presentation, func(t *testing.T) {
				observation := &channelReconcileObservation{}
				h, hash := startChannelAnchorPublicJourney(t, backend, "activity-wake-token", false, 0, func(opts *cliapp.ServeOptions) {
					observation.configure(opts)
					opts.TestChannelReconcileCadence = render.ReconcileCadence{Ordinary: time.Hour, Native: time.Hour}
				})
				reader := openChannelAnchorObservation(t, h)
				seed := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
					"event_name": "work.requested", "bundle_hash": hash, "run_id": seedServedPublicationRun(t, h.runtime),
					"payload": map[string]any{"seed": true}, "idempotency_key": "isolated-activity-wake",
				})
				requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
					"event_name": "effect.requested", "run_id": seed.RunID, "source_event_id": seed.EventID,
					"payload": map[string]any{"seed": true}, "idempotency_key": "isolated-proposal-wake",
				})
				cardID := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindProposedEffect, "chat/reviews")
				if presentation == "cli" {
					decideRegisteredAnchorCLI(t, h, cardID, true)
					return
				}
				messageID := waitChannelAnchorObservedReceipt(t, reader, cardID)
				var item struct {
					Card struct {
						CardContentHash string `json:"card_content_hash"`
					} `json:"decision_card"`
				}
				requireServedJSONRPCResult(t, h.rpcEndpoint(), "mailbox.get", map[string]any{"mailbox_id": cardID}, &item)
				arrived, release := h.provider.PauseDeliveryResponseMatching(func(message map[string]any) bool {
					return message["text"] == "review" && fmt.Sprint(message["chat_id"]) == "42"
				})
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan error, 1)
				go func() {
					response, status, err := mailboxTransportRequest(ctx, h.rpcEndpoint(), "http", apiv1.DefaultLoopbackAPIToken, "mailbox.decide", map[string]any{
						"card_id": cardID, "verdict": "approve", "observed_content_hash": item.Card.CardContentHash,
						"idempotency_key": "isolated-activity-decision",
					})
					if err == nil && (status != 200 || response.Error != nil) {
						err = fmt.Errorf("public decision status=%d error=%+v", status, response.Error)
					}
					done <- err
				}()
				defer cancel()
				defer func() {
					release()
					if err := <-done; err != nil {
						t.Error(err)
					}
				}()
				select {
				case <-arrived:
				case <-time.After(15 * time.Second):
					var state struct {
						Effect decisioncard.ProposedEffectReadback `json:"effect"`
					}
					requireServedJSONRPCResult(t, h.rpcEndpoint(), "mailbox.get", map[string]any{"mailbox_id": cardID}, &state)
					t.Fatalf("approved activity did not reach the exact held provider call: continuation=%s dispatch=%s", state.Effect.ContinuationState, state.Effect.DispatchState)
				}
				waitChannelAnchorDispatchEdit(t, h, messageID, "started")
				// Earlier decision/start hints have all been consumed. With no repair
				// tick, only the subsequent completion can release this card edit.
				_, cut := observation.completedCurrentOrdinary(t)
				release()
				waitChannelAnchorDispatchEdit(t, h, messageID, "succeeded")
				observation.oneAfter(t, cut, render.ReconcileOrdinary)
			})
		}
	}
}

// The card in the chat says in one line why the approved message didn't go out.
func TestApprovedCallFailureOnChatCardBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			h, hash := startChannelAnchorPublicJourney(t, backend, "failed-call-token", false, 0, nil)
			reader := openChannelAnchorObservation(t, h)
			run := seedServedPublicationRun(t, h.runtime)
			for status, line := range map[int]string{
				http.StatusInternalServerError: "Failed: the provider answered with an error (HTTP 500).",
				0:                              "Not known whether it was sent: the connection broke off after the message had gone out. Check with the recipient before sending it again.",
			} {
				h.provider.AnswerDeliveriesMatching(func(message map[string]any) bool {
					return message["text"] == "review" && fmt.Sprint(message["chat_id"]) == "42"
				}, status)
				key := fmt.Sprintf("failed-call-%d", status)
				seed := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
					"event_name": "work.requested", "bundle_hash": hash, "run_id": run, "payload": map[string]any{"seed": true}, "idempotency_key": key,
				})
				requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
					"event_name": "effect.requested", "run_id": run, "source_event_id": seed.EventID, "payload": map[string]any{"seed": true}, "idempotency_key": key + "-effect",
				})
				cardID := waitChannelPublicCard(t, h, run, decisioncard.AnchorKindProposedEffect, "chat/reviews")
				messageID := waitChannelAnchorObservedReceipt(t, reader, cardID)
				registeredChannelMailboxCLI(t, h, true, "decide", cardID, "approve")
				waitChannelAnchorEdit(t, h, messageID, "\n"+line+"\n")
				for _, edit := range h.provider.Edits() {
					if strings.Contains(fmt.Sprint(edit["text"]), "private provider text") {
						t.Fatal("the card shows the provider's own text")
					}
				}
			}
		})
	}
}

func waitChannelAnchorDispatchEdit(t *testing.T, h *channelOnboardingE2EHarness, messageID int, dispatch string) {
	t.Helper()
	waitChannelAnchorEdit(t, h, messageID, "Dispatch: "+dispatch)
}

func waitChannelAnchorEdit(t *testing.T, h *channelOnboardingE2EHarness, messageID int, text string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		for _, edit := range h.provider.Edits() {
			if fmt.Sprint(edit["message_id"]) == fmt.Sprint(messageID) && strings.Contains(fmt.Sprint(edit["text"]), text) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("actual receipt did not say %q: %v", text, h.provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func startChannelAnchorJourney(t *testing.T, backend servedparity.Backend, token string, withSummary bool, prepareOnly ...bool) (*channelOnboardingE2EHarness, *sql.DB, string) {
	t.Helper()
	return startChannelAnchorJourneyWithDraftTTL(t, backend, token, withSummary, 0, prepareOnly...)
}

func startChannelAnchorJourneyWithDraftTTL(t *testing.T, backend servedparity.Backend, token string, withSummary bool, draftTTL time.Duration, prepareOnly ...bool) (*channelOnboardingE2EHarness, *sql.DB, string) {
	t.Helper()
	var h *channelOnboardingE2EHarness
	var hash string
	if len(prepareOnly) > 0 && prepareOnly[0] {
		h = prepareChannelAnchorPublicJourney(t, backend, token, withSummary, draftTTL, nil)
	} else {
		h, hash = startChannelAnchorPublicJourney(t, backend, token, withSummary, draftTTL, nil)
	}
	driver := "sqlite"
	if backend == servedparity.BackendExplicitPostgres {
		driver = "postgres"
	}
	db, err := sql.Open(driver, h.storeDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return h, db, hash
}

func prepareChannelAnchorPublicJourney(t *testing.T, backend servedparity.Backend, token string, withSummary bool, draftTTL time.Duration, configure func(*cliapp.ServeOptions)) *channelOnboardingE2EHarness {
	t.Helper()
	h := newChannelOnboardingE2EHarness(t, backend, true)
	writeChannelAnchorJourneySource(t, h.opts.SourceRoot, withSummary)
	h.opts.SourceRoot = nestChannelAnchorJourneyHolder(t, h.opts.SourceRoot, withSummary)
	h.opts.TestLLMRuntime = channelAnchorLLMRuntime{}
	if configure != nil {
		configure(&h.opts)
	}
	if draftTTL > 0 {
		body, err := os.ReadFile(h.opts.ConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		var config map[string]any
		if err := yaml.Unmarshal(body, &config); err != nil {
			t.Fatal(err)
		}
		runtimeConfig, ok := config["runtime"].(map[string]any)
		if !ok {
			t.Fatal("channel journey config lacks its runtime section")
		}
		runtimeConfig["decision_card_input_draft_ttl"] = draftTTL.String()
		body, err = yaml.Marshal(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(h.opts.ConfigPath, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	credentials, err := runtimecredentials.NewFileStore(h.credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := credentials.Set(context.Background(), "telegram.telegram_bot_token", token); err != nil {
		t.Fatal(err)
	}
	if err := credentials.Set(context.Background(), "telegram.webhook_signing_secret", "telegram-secret"); err != nil {
		t.Fatal(err)
	}
	if withSummary {
		h.registration = registerChannelFixtureAccount(t, h.opts.ConfigPath, token, "420079")
		configureChannelFixtureHITL(t, h.opts.ConfigPath, "420079")
	} else {
		h.registration = registerChannelFixtureAccount(t, h.opts.ConfigPath, token, "420079", h.provider)
	}
	return h
}

func channelAnchorBundleHash(t *testing.T, endpoint string) string {
	t.Helper()
	var identity apiv1.RuntimeIdentityResult
	requireServedJSONRPCResult(t, endpoint, "runtime.identity", map[string]any{}, &identity)
	if len(identity.SourceArtifacts) != 1 {
		t.Fatalf("anchor journey requires one admitted source: %+v", identity)
	}
	return identity.SourceArtifacts[0].BundleHash
}

func startChannelAnchorPublicJourney(t *testing.T, backend servedparity.Backend, token string, withSummary bool, draftTTL time.Duration, configure func(*cliapp.ServeOptions)) (*channelOnboardingE2EHarness, string) {
	t.Helper()
	h := prepareChannelAnchorPublicJourney(t, backend, token, withSummary, draftTTL, configure)
	h.start(t)
	t.Cleanup(func() { h.stop(t) })
	hash := channelAnchorBundleHash(t, h.rpcEndpoint())
	if withSummary {
		notice := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
			"event_name": "notice.requested", "bundle_hash": hash, "run_id": seedServedPublicationRun(t, h.runtime),
			"payload": map[string]any{"seed": true}, "idempotency_key": "uncertainty-summary-notice",
		})
		onlyPublicChannelNoticeID(t, h.rpcEndpoint(), "")
		requireServedOKJSONRPC(t, h.rpcEndpoint(), "run.pause", map[string]any{
			"run_id": notice.RunID, "idempotency_key": "uncertainty-summary-pause",
		})
		h.registration = connectDeploymentChannelFixtureOperator(t, h, token, 901109, 1001, 7000, "private")
	}
	if !h.registration.DeploymentRegistration {
		runChannelOnboardingCLIJourney(t, h.opts.ConfigPath, h.endpoint, h.provider, "connect", token, 1001, "private", 0)
	}
	return h, hash
}

func nestChannelAnchorJourneyHolder(t *testing.T, sourceRoot string, withNotice bool) string {
	t.Helper()
	// The standing holder keeps its own scope; root business inputs connect
	// directly to their receivers rather than relaying through that holder.
	events := []string{"work.requested", "observer.requested", "effect.requested"}
	if withNotice {
		events = append(events, "notice.requested")
	}
	publicEvents := make(map[string]bool, len(events))
	for _, event := range events {
		publicEvents[event] = true
	}
	eventBody, err := os.ReadFile(filepath.Join(sourceRoot, "events.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var eventDocument map[string]any
	if err := yaml.Unmarshal(eventBody, &eventDocument); err != nil {
		t.Fatal(err)
	}
	if len(eventDocument) != len(events) {
		t.Fatal("channel journey must declare only its exact public business inputs")
	}
	for _, event := range events {
		if _, found := eventDocument[event]; !found {
			t.Fatalf("channel journey lacks public input %s", event)
		}
	}
	schemaBody, err := os.ReadFile(filepath.Join(sourceRoot, "schema.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := yaml.Unmarshal(schemaBody, &schema); err != nil {
		t.Fatal(err)
	}
	for _, direction := range []string{"inputs", "outputs"} {
		values := schema[direction].([]any)
		retained := make([]any, 0, len(values))
		for _, value := range values {
			if !publicEvents[value.(string)] {
				retained = append(retained, value)
			}
		}
		schema[direction] = retained
	}
	connections := schema["connect"].([]any)
	if len(connections) != len(events) {
		t.Fatal("channel journey has unexpected business connections")
	}
	for _, value := range connections {
		connection := value.(map[string]any)
		event, _ := connection["event"].(string)
		target := "reviews"
		if event == "observer.requested" || event == "notice.requested" {
			target = "observers"
		}
		if !publicEvents[event] || len(connection) != 3 || connection["from"] != "." || connection["to"] != target {
			t.Fatalf("channel journey changed its exact business connection: %#v", connection)
		}
	}
	delete(schema, "connect")
	schemaBody, err = yaml.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "journey")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(sourceRoot, filepath.Join(root, "chat")); err != nil {
		t.Fatal(err)
	}
	writeStandingCandidateFile(t, filepath.Join(root, "chat", "schema.yaml"), string(schemaBody))
	if err := os.Remove(filepath.Join(root, "chat", "events.yaml")); err != nil {
		t.Fatal(err)
	}
	var parent strings.Builder
	parent.WriteString("stages: []\ninputs:\n")
	for _, event := range events {
		fmt.Fprintf(&parent, "  - %s\n", event)
	}
	parent.WriteString("outputs:\n")
	for _, event := range events {
		fmt.Fprintf(&parent, "  - %s\n", event)
	}
	parent.WriteString("connect:\n")
	for _, event := range events {
		target := "chat/reviews"
		if event == "observer.requested" || event == "notice.requested" {
			target = "chat/observers"
		}
		fmt.Fprintf(&parent, "  - {event: %s, from: ., to: %s}\n", event, target)
	}
	writeStandingCandidateFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeStandingCandidateFile(t, filepath.Join(root, "schema.yaml"), parent.String())
	writeStandingCandidateFile(t, filepath.Join(root, "events.yaml"), string(eventBody))
	return root
}

func openChannelAnchorObservation(t *testing.T, h *channelOnboardingE2EHarness) storetest.ChannelObservation {
	t.Helper()
	driver := "sqlite"
	if h.backend == servedparity.BackendExplicitPostgres {
		driver = "postgres"
	}
	reader, err := storetest.OpenChannelObservation(driver, h.storeDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	})
	return reader
}

func waitChannelAnchorObservedReceipt(t *testing.T, reader render.Observer, cardID string) int {
	t.Helper()
	plans := waitTextReplyCardCopies(t, reader, cardID, 1)
	receipt, found, err := reader.GetCurrentChannelSentReceipt(context.Background(), plans[0].DeliveryID, plans[0].CurrentReceiptID)
	if err != nil || !found || receipt.DeliveryID != plans[0].DeliveryID || receipt.OperationID != plans[0].CurrentReceiptID || receipt.RenderID != plans[0].CurrentRenderID {
		t.Fatalf("card %s has no exact current sent receipt: %+v found=%t err=%v", cardID, receipt, found, err)
	}
	raw, err := json.Marshal(receipt.DeliveryReference)
	if err != nil {
		t.Fatal(err)
	}
	var reference struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal(raw, &reference); err != nil || reference.ID < 1 {
		t.Fatalf("receipt has no real provider message: %s %v", raw, err)
	}
	return reference.ID
}

func waitChannelAnchorPublicApproval(t *testing.T, h *channelOnboardingE2EHarness, cardID string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var result struct {
			Card struct {
				CardID  string `json:"card_id"`
				Status  string `json:"status"`
				Verdict string `json:"verdict"`
			} `json:"decision_card"`
		}
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "mailbox.get", map[string]any{"mailbox_id": cardID}, &result)
		if result.Card.CardID != cardID {
			t.Fatal("public card readback changed identity")
		}
		if result.Card.Status == decisioncard.StatusDecided && result.Card.Verdict == "approve" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("authenticated channel action did not decide actual card: %+v", result)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelAnchorRejectedIntent(t *testing.T, reader render.Observer, interfaceKey, providerEventID string) {
	t.Helper()
	providerEventID = channelFixtureProviderEventID(t, providerEventID)
	deadline := time.Now().Add(15 * time.Second)
	for {
		result, found, err := reader.ObserveChannelIntent(context.Background(), render.IntentObservationQuery{
			Kind: render.IntentAction, Provider: "telegram", ProviderEventID: providerEventID, InterfaceKey: interfaceKey,
		})
		if err != nil {
			t.Fatal(err)
		}
		if found && result.State == "settled" && (result.Disposition == "stale" || result.Disposition == "rejected") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("exact stale callback has no durable non-mutation disposition: %+v found=%t", result, found)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func writeChannelAnchorJourneySource(t *testing.T, root string, withNotice bool) {
	t.Helper()
	writeStandingCandidateFile(t, filepath.Join(root, "policy.yaml"), "operator_account: '420079'\n")
	fixture := canonicalrouting.CopyMailboxCompletionMatrix(t)
	if withNotice {
		fixture = canonicalrouting.CopyMailboxNoticeCompletion(t)
	}
	if err := filepath.WalkDir(fixture, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(fixture, path)
		if err != nil {
			return err
		}
		target := filepath.Join(root, "reviews", relative)
		if relative == "observers" || strings.HasPrefix(relative, "observers/") {
			target = filepath.Join(root, relative)
		}
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if relative == "events.yaml" {
			var events map[string]any
			if err := yaml.Unmarshal(body, &events); err != nil {
				return err
			}
			for _, event := range []string{"work.requested", "observer.requested", "effect.requested", "notice.requested"} {
				delete(events, event)
			}
			body, err = yaml.Marshal(events)
			if err != nil {
				return err
			}
		}
		if relative == "schema.yaml" {
			pins := "inputs:\n  - work.requested\n  - effect.requested\n  - observer.requested\n"
			outputs := "outputs: [observer.requested]\nconnect:\n  - {event: observer.requested, from: ., to: observers}\n"
			if withNotice {
				pins += "  - notice.requested\n"
				outputs = "outputs: [observer.requested, notice.requested]\nconnect:\n  - {event: observer.requested, from: ., to: observers}\n  - {event: notice.requested, from: ., to: observers}\n"
			}
			// Keep the executable gate's scalar styles intact while relocating its pins.
			old := pins + outputs
			if strings.Count(string(body), old) != 1 {
				return fmt.Errorf("channel anchor fixture changed its exact pins/connect declaration")
			}
			body = []byte(strings.Replace(string(body), old, "inputs:\n  - work.requested\n  - effect.requested\n", 1))
		}
		return os.WriteFile(target, body, 0o600)
	}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "schema.yaml")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var rootSchema map[string]any
	if err := yaml.Unmarshal(body, &rootSchema); err != nil {
		t.Fatal(err)
	}
	var pins, connects strings.Builder
	pins.WriteString("inputs:\n")
	events := []string{"work.requested", "observer.requested", "effect.requested"}
	if withNotice {
		events = append(events, "notice.requested")
	}
	for _, event := range events {
		fmt.Fprintf(&pins, "  - %s\n", event)
	}
	pins.WriteString("outputs:\n")
	connects.WriteString("connect:\n")
	for _, event := range events {
		fmt.Fprintf(&pins, "  - %s\n", event)
		target := "reviews"
		if event == "observer.requested" || event == "notice.requested" {
			target = "observers"
		}
		fmt.Fprintf(&connects, "  - {event: %s, from: ., to: %s}\n", event, target)
	}
	var routes map[string]any
	if err := yaml.Unmarshal([]byte(pins.String()+connects.String()), &routes); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"inputs", "outputs"} {
		original, _ := rootSchema[key].([]any)
		rootSchema[key] = append(original, routes[key].([]any)...)
	}
	originalConnections, _ := rootSchema["connect"].([]any)
	rootSchema["connect"] = append(originalConnections, routes["connect"].([]any)...)
	body, err = yaml.Marshal(rootSchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	eventDocument := "work.requested:\n  seed: boolean\nobserver.requested:\n  seed: boolean\n  deadline_at: text?\neffect.requested:\n  seed: boolean\n"
	if withNotice {
		eventDocument += "notice.requested:\n  seed: boolean\n"
	}
	if err := os.WriteFile(filepath.Join(root, "events.yaml"), []byte(eventDocument), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestScalar2556ChannelAnchorSourcePreservesGateText(t *testing.T) {
	for _, withNotice := range []bool{false, true} {
		t.Run(fmt.Sprintf("notice_%t", withNotice), func(t *testing.T) {
			root := canonicalrouting.CopyExample(t, canonicalrouting.TelegramAgent)
			disableChannelOnboardingBusinessConsumers(t, root)
			writeChannelAnchorJourneySource(t, root, withNotice)
			raw, err := os.ReadFile(filepath.Join(root, "reviews", "schema.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			for _, text := range []string{`fields: {result: "approved"}`, `fields: {result: "rejected"}`} {
				if strings.Count(string(raw), text) != 1 {
					t.Fatalf("relocation lost exact quoted gate text %s:\n%s", text, raw)
				}
			}
			repo := canonicalrouting.RepoRoot(t)
			bundle, err := contracts.LoadWorkflowContractBundleWithOptions(repo, root, contracts.DefaultPlatformSpecFile(repo), contracts.WorkflowContractLoadOptions{AdmitPackInventory: packadmission.AdmitInventory})
			if err != nil {
				t.Fatal(err)
			}
			hash, err := contracts.BundleHash(bundle)
			if err != nil {
				t.Fatal(err)
			}
			fact, err := correlation.NewSourceArtifactFact(hash)
			if err != nil {
				t.Fatal(err)
			}
			projection, err := runtimepkg.AdmitEffectiveSourceProjection(runtimepkg.EffectiveSourceProjectionRequest{Source: semanticview.Wrap(bundle), SourceArtifactFact: fact})
			if err != nil {
				t.Fatal(err)
			}
			if findings := bootverify.Run(context.Background(), projection.Source(), bootverify.Options{Purpose: bootverify.StructuralValidation}).HardInvalidities(); len(findings) != 0 {
				t.Fatalf("composed channel anchor source is invalid: %#v", findings)
			}
		})
	}
}

func waitChannelAnchorCard(t *testing.T, db *sql.DB, runID string, kind decisioncard.AnchorKind, flowInstance string) string {
	t.Helper()
	return waitChannelAnchorCardInState(t, db, runID, kind, flowInstance, "")
}

func waitChannelAnchorCardInState(t *testing.T, db *sql.DB, runID string, kind decisioncard.AnchorKind, flowInstance, status string) string {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		rows, err := db.Query(`SELECT card_id,CAST(anchor AS TEXT) FROM decision_cards WHERE run_id=$1 AND anchor_kind=$2 AND ($3='' OR status=$3)`, runID, string(kind), status)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		id := ""
		for rows.Next() {
			var candidate, raw string
			if err := rows.Scan(&candidate, &raw); err != nil {
				t.Fatal(err)
			}
			anchor, err := decisioncard.DecodeAnchor(string(kind), []byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			scope, err := anchor.Scope()
			if err != nil {
				t.Fatal(err)
			}
			if scope.FlowInstance == flowInstance {
				if id != "" {
					t.Fatalf("multiple %s cards for exact %s/%s", kind, runID, flowInstance)
				}
				id = candidate
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		if id != "" {
			return id
		}
		if time.Now().After(deadline) {
			t.Fatalf("real %s producer did not commit its exact %s/%s card", kind, runID, flowInstance)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelAnchorReceipt(t *testing.T, db *sql.DB, cardID string) int {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var raw string
		err := db.QueryRow(`SELECT CAST(r.provider_reference AS TEXT) FROM channel_delivery_receipts r
			JOIN channel_delivery_plans p ON p.delivery_id=r.delivery_id
			WHERE p.source_id=$1 AND r.state='sent' ORDER BY r.settled_at LIMIT 1`, cardID).Scan(&raw)
		if err == nil {
			var reference struct {
				Delivery struct {
					ID int `json:"id"`
				} `json:"delivery_reference"`
			}
			if err := json.Unmarshal([]byte(raw), &reference); err != nil || reference.Delivery.ID < 1 {
				t.Fatalf("receipt has no real provider message: %s %v", raw, err)
			}
			return reference.Delivery.ID
		}
		if err != sql.ErrNoRows || time.Now().After(deadline) {
			t.Fatalf("real card was not delivered: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelAnchorDecision(t *testing.T, db *sql.DB, cardID string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var status, verdict string
		if err := db.QueryRow(`SELECT status,COALESCE(verdict,'') FROM decision_cards WHERE card_id=$1`, cardID).Scan(&status, &verdict); err != nil {
			t.Fatal(err)
		}
		if status == "decided" && verdict == "approve" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("authenticated channel action did not decide actual card: %s/%s", status, verdict)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelRejectedCallback(t *testing.T, db *sql.DB, token string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var count int
		query := `SELECT COUNT(*) FROM operator_channel_action_intents
			WHERE state='settled' AND disposition IN ('stale','rejected') AND CAST(fact AS TEXT) LIKE $1`
		if err := db.QueryRow(query, "%"+token+"%").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("stale callback has no durable non-mutation disposition")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitChannelAnchorTerminalEdit(t *testing.T, h *channelOnboardingE2EHarness, messageID int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		for _, edit := range h.provider.Edits() {
			if fmt.Sprint(edit["message_id"]) != fmt.Sprint(messageID) || !strings.Contains(fmt.Sprint(edit["text"]), "Decision: approve") {
				continue
			}
			markup, _ := edit["reply_markup"].(map[string]any)
			rows, _ := markup["inline_keyboard"].([]any)
			if len(rows) != 0 {
				t.Fatalf("terminal card retains mutation controls: %v", edit)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("actual card receipt was not terminally edited: %v", h.provider.Edits())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
