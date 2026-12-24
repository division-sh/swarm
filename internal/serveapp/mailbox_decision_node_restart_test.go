package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
)

func decisionNodeProcess(t *testing.T, backend, root, cut string, configure func(string)) (func(bool) (*channelOnboardingCrashServeProcess, string), string, *os.File, *os.File) {
	t.Helper()
	unsetStoreSelectorEnv(t)
	location := filepath.Join(t.TempDir(), "decision.sqlite")
	var config string
	if backend == "postgres" {
		location = testutil.StartEmptyPostgresDSN(t)
		config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
	} else {
		config = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend, location, channelOnboardingHostWorkspaceFields())
	}
	setServeRuntimeRecovery(t, config, false, true)
	if configure != nil {
		configure(config)
	}
	readyR, readyW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	releaseR, releaseW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = readyR.Close()
		_ = readyW.Close()
		_ = releaseR.Close()
		_ = releaseW.Close()
	})
	return func(hold bool) (*channelOnboardingCrashServeProcess, string) {
		request, err := json.Marshal(mailboxCompletionChild{Source: root, Config: config, Store: backend, Barrier: hold, SelectionCut: cut})
		if err != nil {
			t.Fatal(err)
		}
		child := startServedCrashProcess(t, "TestMailboxCompletionServeProcessHelper", []string{"SWARM_TEST_MAILBOX_COMPLETION_CHILD=" + string(request)}, readyW, releaseR)
		return child, child.endpoint(t) + "/v1/rpc"
	}, location, readyR, releaseW
}

func decisionNodeEvent(t *testing.T, endpoint, runID, eventName string) operatorread.OperatorEventFull {
	t.Helper()
	var result operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{
		"filter": map[string]any{"run_id": runID, "event_name": eventName}, "limit": 2,
	}, &result)
	if len(result.Events) != 1 {
		t.Fatalf("%s cardinality = %d, want one", eventName, len(result.Events))
	}
	return result.Events[0]
}

func TestServedDecisionNodeRestartBothStores(t *testing.T) {
	const comment = "not this proposed change"
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"before_followup", "after_followup", "normal_stop", "activity_request", "agent_unbegun", "agent_begun"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				var calls, modelCalls atomic.Int32
				provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if r.URL.Path == "/v1/chat/completions" {
						modelCalls.Add(1)
						_, _ = w.Write([]byte(`{"model":"resume-model","choices":[{"message":{"role":"assistant","content":"received"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
						return
					}
					calls.Add(1)
					_, _ = w.Write([]byte(`{"account_id":"ordinary-account","request_id":"ordinary-request","result":"complete"}`))
				}))
				defer provider.Close()
				receiver, guard := "mailbox.card_decided", "payload.verdict == 'reject'"
				verdict, product, field, wantCalls := "reject", "t/compute.rejected", comment, int32(0)
				if cut == "activity_request" {
					receiver, guard = "platform.activity_requested", "payload.activity_id == 'compute'"
					verdict, product, field, wantCalls = "approve", "t/compute.succeeded", "complete", 1
				}
				root := canonicalrouting.CopyNestedPendingActivityReply(t, provider.URL)
				path := filepath.Join(root, "t/nodes.yaml")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				source := strings.Replace(string(raw), "  compute.failed:\n", "  "+receiver+":\n    guard: "+guard+"\n  compute.failed:\n", 1)
				if source == string(raw) {
					t.Fatal("fixture did not install its decision receiver")
				}
				if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
					t.Fatal(err)
				}
				barrier := "mailbox.card_decided"
				if cut == "after_followup" {
					barrier = "t/compute.rejected"
				}
				var configure func(string)
				if strings.HasPrefix(cut, "agent_") {
					writeWorkflowValidationFixtureFile(t, filepath.Join(root, "t/agents.yaml"), "observer:\n  model: resume-model\n  intent: prompts/decision.md\n  subscriptions: [mailbox.card_decided]\n")
					writeWorkflowValidationFixtureFile(t, filepath.Join(root, "t/prompts/decision.md"), "Acknowledge this decision.\n")
					configure = func(config string) {
						path := filepath.Join(t.TempDir(), "credentials.json")
						t.Setenv("SWARM_CREDENTIALS_FILE", path)
						configureProviderResume(t, config, "openai_compatible", provider.URL)
						secrets, err := credentials.NewFileStore(path)
						if err != nil {
							t.Fatal(err)
						}
						if err := secrets.Set(t.Context(), llmselection.OpenAICompatibleCredentialEnv, "restart-key"); err != nil {
							t.Fatal(err)
						}
					}
				}
				if cut == "agent_begun" {
					barrier = cut
				}
				start, location, reached, release := decisionNodeProcess(t, backend, root, barrier, configure)
				first, endpoint := start(true)
				reader, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reader.Close() })
				readDeliveries := servedInspectionDeliveryReader(t, reader)
				seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
					"event_name": "request.started", "bundle_hash": servedEventPublishFixtureBundleHash(t, root), "idempotency_key": "decision-node",
					"payload": map[string]any{"account_id": "ordinary-account", "request_id": "ordinary-request"},
				})
				waitServedRunDeliveryQuiescence(t, readDeliveries, seed.RunID)
				var mailbox cursorMailboxPage
				requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{}, &mailbox)
				var id string
				for _, item := range mailbox.Items {
					if item.Card.RunID == seed.RunID && item.Card.Status == "pending" {
						if id != "" {
							t.Fatal("duplicate pending fixture card")
						}
						id = item.Card.CardID
					}
				}
				var detail struct {
					Card struct {
						Hash string `json:"card_content_hash"`
					} `json:"decision_card"`
				}
				requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": id}, &detail)
				response := make(chan gateCompletionHTTPResult, 1)
				fields := map[string]any{}
				if verdict == "reject" {
					fields["reason"] = comment
				}
				go func() {
					response <- gateCompletionHTTP(t.Context(), endpoint, map[string]any{
						"card_id": id, "observed_content_hash": detail.Card.Hash, "verdict": verdict,
						"idempotency_key": "decision-node", "fields": fields,
					})
				}()
				wait := make(chan error, 1)
				go func() { var b [1]byte; _, err := io.ReadFull(reached, b[:]); wait <- err }()
				select {
				case err := <-wait:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(20 * time.Second):
					t.Fatalf("decision never reached the persisted cut\n%s", first.output.String())
				}
				if cut == "normal_stop" {
					if _, err := release.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					if result := <-response; result.Err != nil || result.Envelope.Error != nil {
						t.Fatalf("Reject before normal stop: %+v", result)
					}
					if err := first.stop(); err != nil {
						t.Fatal(err)
					}
				} else {
					if modelCalls.Load() != 0 {
						t.Fatal("provider call began before interruption")
					}
					if err := first.kill(); err != nil {
						t.Fatal(err)
					}
					_ = first.waitError()
					if lost := <-response; lost.Err == nil && (cut != "agent_begun" || lost.Envelope.Error != nil) {
						t.Fatalf("expected transport loss at held cut: %+v", lost)
					}
				}
				for restart := 0; restart < 2; restart++ {
					p, endpoint := start(false)
					waitServedRunDeliveryQuiescence(t, readDeliveries, seed.RunID)
					decision := decisionNodeEvent(t, endpoint, seed.RunID, "mailbox.card_decided")
					outcome := decisionNodeEvent(t, endpoint, seed.RunID, product)
					message := outcome.Payload["reason"]
					if result, ok := outcome.Payload["result"].(map[string]any); ok {
						message = result["result"]
					}
					if outcome.SourceEventID != decision.EventID || message != field || calls.Load() != wantCalls {
						t.Fatalf("restart %d: outcome=%+v provider calls=%d want %d", restart+1, outcome, calls.Load(), wantCalls)
					}
					var agentStatus, agentReason string
					for _, delivery := range decision.Deliveries {
						if delivery.SubscriberType == "agent" {
							agentStatus, agentReason = delivery.Status, delivery.ReasonCode
						}
					}
					input := decision
					if receiver != "mailbox.card_decided" {
						input = decisionNodeEvent(t, endpoint, seed.RunID, receiver)
					}
					if err := readDecisionNodeSettlement(t.Context(), reader, input, outcome); err != nil {
						t.Fatalf("restart %d: %v", restart+1, err)
					}
					if cut == "agent_begun" && (agentStatus != "dead_letter" || agentReason != "effect_recovery_prelaunch_abandoned" || modelCalls.Load() != 0) {
						t.Fatalf("begun turn: %s/%s model calls=%d", agentStatus, agentReason, modelCalls.Load())
					}
					if cut == "agent_unbegun" && (agentStatus != "delivered" || modelCalls.Load() != 1) {
						t.Fatalf("unbegun turn: %s/%s model calls=%d", agentStatus, agentReason, modelCalls.Load())
					}
					if err := p.stop(); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func readDecisionNodeSettlement(ctx context.Context, reader storetest.ReleaseProcessReadOnlyInspection, input, outcome operatorread.OperatorEventFull) error {
	return reader.InspectSnapshot(ctx, func(ctx context.Context) error {
		count, err := storetest.CountPipelineEventReceiptStorage(ctx, reader, outcome.EventID)
		if err != nil || count != 1 {
			return fmt.Errorf("outcome receipts = %d, want one: %v", count, err)
		}
		receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, reader, outcome.EventID)
		if err != nil || receipt.Outcome != "success" {
			return fmt.Errorf("outcome receipt = %+v: %v", receipt, err)
		}
		for _, delivery := range input.Deliveries {
			if delivery.SubscriberType != "node" {
				continue
			}
			attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, reader, delivery.DeliveryID)
			if err != nil || delivery.Status != "delivered" || len(attempts) != 1 || attempts[0].Outcome != "delivered" || attempts[0].Closure != "settled" {
				return fmt.Errorf("node receiver %s with attempts %+v: %v", delivery.Status, attempts, err)
			}
			return nil
		}
		return fmt.Errorf("no node receiver for %s", input.EventID)
	})
}
