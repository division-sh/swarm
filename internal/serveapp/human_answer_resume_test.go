package serveapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	credentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// The server is killed during the agent's call on a person's answer.
func TestInterruptedCallOnAHumanAnswerIsRepeatedOnceBothStores(t *testing.T) {
	steps := []struct {
		name, event         string
		afterTool, exhausts bool
	}{
		{name: "approved", event: "human_task.approved"},
		{name: "rejected", event: "human_task.rejected"},
		{name: "deferred", event: "human_task.deferred"},
		{name: "expired", event: "human_task.expired"},
		{name: "after_tool", event: "human_task.approved", afterTool: true},
		{name: "second_kill", event: "human_task.approved", exhausts: true},
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, memory := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/memory_%t", backend, memory), func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				unsetStoreSelectorEnv(t)
				var toolCalls atomic.Int32
				tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					toolCalls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]string{"receipt": "settled-marker-1"})
				}))
				t.Cleanup(tool.Close)
				source := writeProviderResumeSource(t, tool.URL+"/marker", memory)
				agents := filepath.Join(source, "hold", "agents.yaml")
				raw, err := os.ReadFile(agents)
				if err != nil {
					t.Fatal(err)
				}
				const subscriptions = "  subscriptions: [item.agent_hold]\n"
				if strings.Count(string(raw), subscriptions) != 1 {
					t.Fatal("resume agent subscriptions missing")
				}
				writeWorkflowValidationFixtureFile(t, agents, strings.Replace(string(raw), subscriptions,
					"  permissions: [ask_human]\n  subscriptions: [item.agent_hold, human_task.approved, human_task.rejected, human_task.deferred, human_task.expired]\n", 1))

				// Long enough that a turn that waits for its next try waits until the end.
				writeWorkflowValidationFixtureFile(t, filepath.Join(source, "policy.yaml"), "handler_retry_base_seconds: 600\n")

				// The test fills the script before each message; a held call never answers.
				type scripted struct {
					reply llmapi.Reply
					hold  bool
				}
				script := make(chan scripted, 8)
				held := make(chan llmapi.Request, 8)
				done := make(chan struct{})
				provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "resume-key", func(request llmapi.Request) (llmapi.Reply, error) {
					select {
					case next := <-script:
						if next.hold {
							held <- request
							<-done
							return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
						}
						reply := next.reply
						reply.ID, reply.Model = fmt.Sprintf("answer-%d", request.Number), "resume-model"
						reply.InputTokens, reply.OutputTokens, reply.TotalTokens = 8, 2, 10
						return reply, nil
					default:
						return llmapi.Reply{}, fmt.Errorf("unexpected provider call %d", request.Number)
					}
				})
				t.Cleanup(func() { close(done) })
				root := t.TempDir()
				config := writeProviderResumeConfig(t, backend, "openai_compatible", root, provider.URL)
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
				secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
				if err != nil {
					t.Fatal(err)
				}
				if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", "resume-key"); err != nil {
					t.Fatal(err)
				}
				request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": source, "Live": true,
					"Store": backend, "APIPort": 0, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
				if err != nil {
					t.Fatal(err)
				}
				const helper = "TestInterruptedReadOnlyProviderTurnResumesOnlyInterruptedCallBothStores"
				environment := []string{providerResumeProcessEnv + "=" + provider.URL, "SWARM_TEST_PROVIDER_RESUME_ROOT=" + root,
					"SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request)}
				server := startServedCrashProcess(t, helper, environment)
				t.Cleanup(func() {
					if t.Failed() {
						t.Logf("last server:\n%s", server.output.String())
					}
				})
				endpoint := server.endpoint(t) + "/v1/rpc"
				seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received",
					"bundle_hash": servedEventPublishFixtureBundleHash(t, source),
					"payload":     map[string]any{"item_id": "human-answer"}, "idempotency_key": "seed"})
				awaitHeld := func() llmapi.Request {
					t.Helper()
					select {
					case call := <-held:
						return call
					case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
						t.Fatalf("call on the answer not reached: provider_calls=%d", len(provider.Requests()))
						return llmapi.Request{}
					}
				}
				restart := func() {
					t.Helper()
					if err := server.kill(); err != nil {
						t.Fatal(err)
					}
					server = startServedCrashProcessBeforeReadiness(t, helper, environment)
				}
				answered := map[string]bool{}
				for _, step := range steps {
					toolCalls.Store(0)
					ask := map[string]any{"scope": "flow", "category": "review", "description": step.name}
					deadline := time.Now().Add(4 * time.Second)
					if step.name == "expired" {
						ask["deadline_at"] = deadline.UTC().Format(time.RFC3339Nano)
					}
					arguments, err := json.Marshal(ask)
					if err != nil {
						t.Fatal(err)
					}
					script <- scripted{reply: llmapi.Reply{Tools: []llmapi.ToolCall{{ID: "ask-" + step.name, OutputID: "ask-output", Name: "ask_human", Arguments: arguments}}}}
					script <- scripted{reply: llmapi.Reply{Text: "waiting for a person", TextID: "waiting"}}
					calls := len(provider.Requests())
					question := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.agent_hold",
						"run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"note": step.name}, "idempotency_key": "ask-" + step.name})
					card, hash := awaitHumanAnswerCard(t, endpoint, seed.RunID, step.name)
					requireProviderResumeDelivery(t, endpoint, question.EventID, provider, llmapi.Request{}, &toolCalls, false, calls+2, 0)
					calls += 2
					wantTools := int32(0)
					if step.afterTool {
						script <- scripted{reply: llmapi.Reply{Tools: []llmapi.ToolCall{{ID: "marker-call", OutputID: "marker-output", Name: "record_marker", Arguments: json.RawMessage(`{"message":"only once"}`)}}}}
						calls, wantTools = calls+1, 1
					}
					script <- scripted{hold: true}
					switch step.event {
					case "human_task.approved", "human_task.rejected":
						params := map[string]any{"card_id": card, "verdict": "approve", "observed_content_hash": hash, "idempotency_key": "decide-" + step.name}
						if step.name == "rejected" {
							params["verdict"], params["fields"] = "reject", map[string]any{"reason": "über 1.50 €, \"zu viel\" <b>"}
						}
						requireServedOKJSONRPC(t, endpoint, "mailbox.decide", params)
					case "human_task.deferred":
						requireServedOKJSONRPC(t, endpoint, "mailbox.defer", map[string]any{"card_id": card,
							"until": time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano), "idempotency_key": "defer"})
					case "human_task.expired":
						// Expired questions are looked for at the start, then once a minute.
						time.Sleep(time.Until(deadline))
						restart()
						endpoint = server.endpoint(t) + "/v1/rpc"
					}
					original := awaitHeld()
					requireOneHumanAnswerEntry(t, original, card)
					outcome := awaitHumanAnswerEvent(t, endpoint, seed.RunID, step.event, answered)
					if step.exhausts {
						script <- scripted{hold: true}
						restart()
						if repeated := awaitHeld(); string(repeated.Body) != string(original.Body) {
							t.Fatal("the repeated call differs from the interrupted one")
						}
						restart()
					} else {
						script <- scripted{reply: llmapi.Reply{Text: "answered " + step.name, TextID: "answered"}}
						restart()
					}
					endpoint = server.endpoint(t) + "/v1/rpc"
					requireProviderResumeDelivery(t, endpoint, outcome, provider, original, &toolCalls, step.exhausts, calls+2, wantTools)
				}

				// From here on several senders write to the one agent. Its cut-off call goes first.
				hold, text := scripted{hold: true}, scripted{reply: llmapi.Reply{Text: "answered", TextID: "answered"}}
				publish := func(sender string) string {
					t.Helper()
					return requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.agent_hold", "emitter": sender,
						"run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"note": sender}, "idempotency_key": sender}).EventID
				}
				killAndStart := func(next ...scripted) {
					t.Helper()
					if err := server.kill(); err != nil {
						t.Fatal(err)
					}
					for len(script) > 0 {
						<-script
					}
					for len(held) > 0 {
						<-held
					}
					for _, entry := range next {
						script <- entry
					}
					server = startServedCrashProcessBeforeReadiness(t, helper, environment)
					endpoint = server.endpoint(t) + "/v1/rpc"
				}
				requireCalls := func(before, want int, original llmapi.Request) []llmapi.Request {
					t.Helper()
					calls := provider.Requests()[before:]
					if memory && (len(calls) != want || string(calls[original.Number-before].Body) != string(original.Body)) {
						t.Fatalf("model calls=%d, want %d with the cut-off call repeated first", len(calls), want)
					}
					return calls
				}

				before := len(provider.Requests())
				for range 3 {
					script <- hold
				}
				senders := []string{publish("sender-a")}
				original := awaitHeld()
				senders = append(senders, publish("sender-b"), publish("sender-c"))
				killAndStart(text, text, text)
				for _, event := range senders {
					awaitAgentDelivery(t, endpoint, event, "delivered", "")
				}
				requireCalls(before, 4, original)

				// The person answers while the asking turn is still at work.
				before = len(provider.Requests())
				arguments := json.RawMessage(`{"scope":"flow","category":"review","description":"early"}`)
				script <- scripted{reply: llmapi.Reply{Tools: []llmapi.ToolCall{{ID: "ask-early", OutputID: "ask-output", Name: "ask_human", Arguments: arguments}}}}
				script <- hold
				script <- hold
				asking := publish("early")
				card, hash := awaitHumanAnswerCard(t, endpoint, seed.RunID, "early")
				original = awaitHeld()
				requireServedOKJSONRPC(t, endpoint, "mailbox.decide", map[string]any{"card_id": card, "verdict": "approve", "observed_content_hash": hash, "idempotency_key": "decide-early"})
				outcome := awaitHumanAnswerEvent(t, endpoint, seed.RunID, "human_task.approved", answered)
				killAndStart(text, text)
				awaitAgentDelivery(t, endpoint, asking, "delivered", "")
				awaitAgentDelivery(t, endpoint, outcome, "delivered", "")
				if calls := requireCalls(before, 4, original); memory {
					requireOneHumanAnswerEntry(t, calls[3], card)
				}

				if memory {
					// The repeated call is cut off as well and given up; the one who waits is answered.
					before = len(provider.Requests())
					script <- hold
					lost := publish("given-up")
					original = awaitHeld()
					waiting := publish("still-answered")
					killAndStart(hold)
					if repeated := awaitHeld(); string(repeated.Body) != string(original.Body) {
						t.Fatal("another message was taken up before the cut-off call")
					}
					killAndStart(text)
					awaitAgentDelivery(t, endpoint, lost, "dead_letter", "retry_exhausted")
					awaitAgentDelivery(t, endpoint, waiting, "delivered", "")
					requireCalls(before, 3, original)
				}

				// A turn that waits for its next try holds nobody back.
				script <- scripted{reply: llmapi.Reply{StatusCode: http.StatusTooManyRequests, ErrorBody: `{"error":{"message":"rate limited"}}`}}
				limited := publish("rate-limited")
				awaitAgentDelivery(t, endpoint, limited, "failed", "")
				script <- text
				awaitAgentDelivery(t, endpoint, publish("beside-rate-limited"), "delivered", "")
				awaitAgentDelivery(t, endpoint, limited, "failed", "")
				if err := server.stop(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func awaitAgentDelivery(t *testing.T, endpoint, eventID, status, reason string) {
	t.Helper()
	last := "none"
	for deadline := time.Now().Add(servedEventPublishLifecycleProbeWaitTimeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
		for _, delivery := range event.Deliveries {
			if delivery.SubscriberType != "agent" {
				continue
			}
			if delivery.Status == status && (reason == "" || delivery.ReasonCode == reason) {
				return
			}
			if last = fmt.Sprintf("%s %s %+v", delivery.Status, delivery.ReasonCode, delivery.Failure); delivery.Terminal {
				t.Fatalf("message ended as %s, want %s %s", last, status, reason)
			}
		}
	}
	t.Fatalf("message stayed %s, want %s %s", last, status, reason)
}

func awaitHumanAnswerCard(t *testing.T, endpoint, runID, description string) (string, string) {
	t.Helper()
	for deadline := time.Now().Add(servedEventPublishLifecycleProbeWaitTimeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var page struct {
			Items []struct {
				Card struct {
					CardID string `json:"card_id"`
				} `json:"decision_card"`
			} `json:"items"`
		}
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"run_id": runID, "status": "pending", "limit": 200}, &page)
		for _, item := range page.Items {
			var full json.RawMessage
			requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": item.Card.CardID}, &full)
			if !strings.Contains(string(full), `"`+description+`"`) {
				continue
			}
			var detail struct {
				Card struct {
					ContentHash string `json:"card_content_hash"`
				} `json:"decision_card"`
			}
			if err := json.Unmarshal(full, &detail); err != nil || detail.Card.ContentHash == "" {
				t.Fatalf("card without its content hash: %v %s", err, full)
			}
			return item.Card.CardID, detail.Card.ContentHash
		}
	}
	t.Fatalf("question %q did not reach the mailbox", description)
	return "", ""
}

func awaitHumanAnswerEvent(t *testing.T, endpoint, runID, name string, seen map[string]bool) string {
	t.Helper()
	for deadline := time.Now().Add(servedEventPublishLifecycleProbeWaitTimeout); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var list operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID, "event_name": name}, "limit": 50}, &list)
		for _, event := range list.Events {
			if !seen[event.EventID] {
				seen[event.EventID] = true
				return event.EventID
			}
		}
	}
	t.Fatalf("%s did not happen", name)
	return ""
}

func requireOneHumanAnswerEntry(t *testing.T, request llmapi.Request, card string) {
	t.Helper()
	var wire struct {
		Messages []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(request.Body, &wire); err != nil {
		t.Fatal(err)
	}
	entries := 0
	for _, message := range wire.Messages {
		var text string
		if json.Unmarshal(message.Content, &text) == nil && strings.HasPrefix(text, "Tool result:\n") && strings.Contains(text, card) {
			entries++
		}
	}
	if entries != 1 {
		t.Fatalf("the call carries the person's answer %d times, want 1: %s", entries, request.Body)
	}
}
