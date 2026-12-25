package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
)

type missingDecisionNodePin struct {
	*pipeline.PipelineCoordinator
	unavailable *pipeline.PipelineCoordinator
	event       events.EventType
}

func (p missingDecisionNodePin) InterceptDeliveryRoute(ctx context.Context, delivery events.DeliveryEvent, route events.DeliveryRoute) (bool, []events.Event, pipelineobligation.ExecutionOutcome, error) {
	if delivery.Event().Type() == p.event && route.Recipient.IsNode() {
		return p.unavailable.InterceptDeliveryRoute(ctx, delivery, route)
	}
	return p.PipelineCoordinator.InterceptDeliveryRoute(ctx, delivery, route)
}

func installDecisionNodeMissingPin(t *testing.T, opts *cliapp.ServeOptions, cut string) {
	t.Helper()
	var deps runtimepkg.RuntimeDeps
	build := buildSelectedAPICapabilities
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		deps = owner.RuntimeDeps()
		return build(owner, req)
	}
	t.Cleanup(func() { buildSelectedAPICapabilities = build })
	opts.TestRuntimeReadyHook = func(rt *runtimepkg.Runtime) {
		fact, err := correlation.NewSourceArtifactFact("bundle-v2:sha256:" + strings.Repeat("a", 64))
		if err != nil || deps.DeliveryStore == nil || fact.Matches(rt.Options.SourceArtifactFact) {
			t.Fatalf("no distinct admitted-source fixture: %v", err)
		}
		pc := pipeline.NewPipelineCoordinatorWithOptions(rt.Bus, pipeline.PipelineCoordinatorOptions{
			ExecutionPosture: rt.ExecutionPosture, ReceiverExecution: eventreceiver.NormalExecution(), Module: rt.Options.WorkflowModule,
			Persistence: deps.WorkflowPersistence, DeliveryStore: deps.DeliveryStore, DecisionCards: deps.DecisionCards,
			ProposedEffects: deps.ProposedEffects, WorkOwner: rt.WorkOccurrence(), DeliveryRuntime: rt.Bus, SourceArtifactFact: fact,
			DeadLetters: deps.EventBusDurable.TargetFailureRecorder, PipelineObligations: deps.PipelineObligations, RunLifecycle: deps.EventBusDurable.RunLifecycle,
			HumanTasks: deps.DecisionCardHumanTasks, HumanTaskExpiry: deps.HumanTaskExpiry, DecisionCardDraftExpiry: deps.DecisionCardDraftExpiry,
		})
		if pc == nil {
			t.Fatal("could not build the affected node route with an unavailable pin")
		}
		event := events.EventType("mailbox.card_decided")
		if cut == "retry_activity" {
			event = "platform.activity_requested"
		}
		rt.Bus.SetInterceptors(missingDecisionNodePin{rt.Pipeline, pc, event})
	}
}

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
		for _, cut := range []string{"before_followup", "after_followup", "normal_stop", "activity_request", "agent_unbegun", "agent_begun", "agent_stopped", "retry_decision", "retry_activity"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				retrying := strings.HasPrefix(cut, "retry_")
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
				if cut == "activity_request" || cut == "retry_activity" {
					receiver, guard = "platform.activity_requested", "payload.activity_id == 'compute'"
					verdict, product, field, wantCalls = "approve", "t/compute.succeeded", "complete", 1
				}
				root := canonicalrouting.CopyNestedPendingActivityReply(t, provider.URL)
				if retrying {
					writeWorkflowValidationFixtureFile(t, filepath.Join(root, "policy.yaml"), "handler_retry_base_seconds: 10\n")
				}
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
				if cut == "agent_begun" || retrying {
					barrier = cut
				}
				if cut == "agent_stopped" {
					barrier = "agent_begun"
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
				if retrying {
					result := <-response
					summary, err := readDeliveries(t.Context(), seed.RunID)
					if summary.InProgress != 0 || summary.RetryScheduled != 1 || !summary.NextEligibleAt.After(time.Now()) || err != nil {
						t.Fatalf("missing dependency did not leave exactly one scheduled retry: summary=%+v err=%v response=%+v\n%s", summary, err, result, first.output.String())
					}
					input := decisionNodeEvent(t, endpoint, seed.RunID, receiver)
					if len(input.Deliveries) != 1 {
						t.Fatalf("expected the exact node receiver, found %+v", input.Deliveries)
					}
					delivery := input.Deliveries[0]
					reason := "decision_card_bundle_unavailable"
					if cut == "retry_activity" {
						reason = "activity_contract_pin_unavailable"
					}
					attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(t.Context(), reader, delivery.DeliveryID)
					if result.Err != nil || result.Envelope.Error != nil || delivery.Status != "failed" || !delivery.RetryScheduled || delivery.RetryCount != 1 || calls.Load() != 0 ||
						len(attempts) != 1 || attempts[0].Version != 1 || attempts[0].Closure != "settled" || attempts[0].Outcome != "retry_scheduled" || attempts[0].Reason != reason || err != nil {
						t.Fatalf("unavailable node was not acknowledged as a retry: delivery=%+v attempts=%+v response=%+v err=%v", delivery, attempts, result, err)
					}
					if err := first.kill(); err != nil || first.waitError() == nil {
						t.Fatalf("kill with durable retry waiting: %v", err)
					}
					second, endpoint := start(false)
					deadline := time.Now().Add(20 * time.Second)
					for time.Now().Before(deadline) {
						restored := decisionNodeEvent(t, endpoint, seed.RunID, receiver)
						if len(restored.Deliveries) == 1 && restored.Deliveries[0].Status == "delivered" {
							outcome := decisionNodeEvent(t, endpoint, seed.RunID, product)
							if restored.EventID != input.EventID || restored.Deliveries[0].DeliveryID != delivery.DeliveryID || calls.Load() != wantCalls {
								t.Fatalf("retry changed identity or call count: input=%+v calls=%d", restored, calls.Load())
							}
							var received bool
							err = reader.InspectSnapshot(t.Context(), func(ctx context.Context) error {
								attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, reader, delivery.DeliveryID)
								count, receiptErr := storetest.CountPipelineEventReceiptStorage(ctx, reader, outcome.EventID)
								if err == nil && receiptErr == nil && count == 0 {
									return nil
								}
								if len(attempts) != 2 || attempts[1].Version != 2 || attempts[1].Closure != "settled" || attempts[1].Outcome != "delivered" ||
									count != 1 || errors.Join(err, receiptErr) != nil {
									return fmt.Errorf("retry after process death: attempts=%+v receipts=%d err=%v", attempts, count, errors.Join(err, receiptErr))
								}
								receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, reader, outcome.EventID)
								received = receipt.Outcome == "success"
								return err
							})
							if err != nil {
								t.Fatal(err)
							}
							if received {
								if err := second.stop(); err != nil {
									t.Fatal(err)
								}
								return
							}
						}
						time.Sleep(50 * time.Millisecond)
					}
					t.Fatal("the same node and its outcome did not settle after restart")
				}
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
				} else if cut == "agent_stopped" {
					// The agent has just claimed the decision. The stop begins, and
					// the turn may still end within the grace.
					if err := first.cmd.Process.Signal(syscall.SIGINT); err != nil {
						t.Fatal(err)
					}
					for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(20 * time.Millisecond) {
						ready, err := http.Get(strings.TrimSuffix(endpoint, "/v1/rpc") + "/readyz")
						if err != nil {
							break
						}
						_ = ready.Body.Close()
						if ready.StatusCode != http.StatusOK {
							break
						}
						if time.Now().After(deadline) {
							t.Fatalf("the stop did not begin: %s", first.output.String())
						}
					}
					time.Sleep(300 * time.Millisecond)
					if _, err := release.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					if result := <-response; result.Err == nil && result.Envelope.Error != nil {
						t.Fatalf("decision before the stop: %+v", result)
					}
					<-first.exited
					if err := first.waitError(); err != nil || !strings.Contains(first.output.String(), "shutdown · complete") {
						t.Fatalf("orderly stop: %v\n%s", err, first.output.String())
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
					if (cut == "agent_unbegun" || cut == "agent_stopped") && (agentStatus != "delivered" || modelCalls.Load() != 1) {
						t.Fatalf("answered turn: %s/%s model calls=%d", agentStatus, agentReason, modelCalls.Load())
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
