package serveapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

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
				var configure []func(string, string)
				if strings.HasPrefix(cut, "agent_") {
					writeWorkflowValidationFixtureFile(t, filepath.Join(root, "t/agents.yaml"), "observer:\n  model: resume-model\n  intent: prompts/decision.md\n  subscriptions: [mailbox.card_decided]\n")
					writeWorkflowValidationFixtureFile(t, filepath.Join(root, "t/prompts/decision.md"), "Acknowledge this decision.\n")
					configure = append(configure, func(config, path string) {
						configureProviderResume(t, config, "openai_compatible", provider.URL)
						secrets, err := credentials.NewFileStore(path)
						if err != nil {
							t.Fatal(err)
						}
						if err := secrets.Set(t.Context(), llmselection.OpenAICompatibleCredentialEnv, "restart-key"); err != nil {
							t.Fatal(err)
						}
					})
				}
				if cut == "agent_begun" {
					barrier = cut
				}
				start, reached, release := mailboxCompletionProcessHarnessWithSelectionCut(t, backend, root, barrier, configure...)
				first, rt := start(true)
				seed := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
					"event_name": "request.started", "bundle_hash": rt.BundleHash, "idempotency_key": "decision-node",
					"payload": map[string]any{"account_id": "ordinary-account", "request_id": "ordinary-request"},
				})
				waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, seed.RunID)
				var id, hash string
				if err := rt.DB.QueryRow(`SELECT card_id,card_content_hash FROM decision_cards WHERE run_id=$1 AND status='pending'`, seed.RunID).Scan(&id, &hash); err != nil {
					t.Fatal(err)
				}
				response := make(chan gateCompletionHTTPResult, 1)
				fields := map[string]any{}
				if verdict == "reject" {
					fields["reason"] = comment
				}
				go func() {
					response <- gateCompletionHTTP(t.Context(), rt.Endpoint, map[string]any{
						"card_id": id, "observed_content_hash": hash, "verdict": verdict,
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
					p, rt := start(false)
					waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, seed.RunID)
					var outcome, receipt, delivered int
					var agentStatus, agentReason string
					if err := rt.DB.QueryRowContext(t.Context(), `SELECT
						(SELECT COUNT(*) FROM events o JOIN events d ON d.event_id=o.source_event_id
						 WHERE o.run_id=$1 AND o.event_name=$2 AND d.event_name='mailbox.card_decided' AND CAST(o.payload AS TEXT) LIKE $3),
						(SELECT COUNT(*) FROM event_receipts r JOIN events o ON o.event_id=r.event_id
						 WHERE o.run_id=$1 AND o.event_name=$2 AND r.subscriber_type='platform' AND r.outcome='success'),
						(SELECT COUNT(*) FROM event_deliveries d JOIN events e ON e.event_id=d.event_id
						 JOIN event_receipts r ON r.event_id=d.event_id AND r.subscriber_type=d.subscriber_type
						   AND r.subscriber_id=d.subscriber_id AND r.outcome='success'
						 WHERE e.run_id=$1 AND e.event_name=$4 AND d.subscriber_type='node' AND d.status='delivered'),
						 COALESCE(MAX(a.status),''), COALESCE(MAX(a.reason_code),'')
						 FROM events e LEFT JOIN event_deliveries a ON a.event_id=e.event_id AND a.subscriber_type='agent'
						 WHERE e.run_id=$1 AND e.event_name='mailbox.card_decided'`,
						seed.RunID, product, "%"+field+"%", receiver).Scan(&outcome, &receipt, &delivered, &agentStatus, &agentReason); err != nil || outcome != 1 || receipt != 1 || delivered != 1 || calls.Load() != wantCalls {
						t.Fatalf("restart %d: outcome=%d receipt=%d delivered=%d provider calls=%d want %d: %v", restart+1, outcome, receipt, delivered, calls.Load(), wantCalls, err)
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
