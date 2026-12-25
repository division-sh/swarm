package serveapp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// Every order is a chain of three calls, and a stop arrives while the first is
// open, or once its result is stored and before that is handed on. What was
// begun finishes within the grace; the next start makes the other two calls. A
// call that takes longer than the grace isn't made again: its flow gets the
// failure. In the end "swarm run status" calls every run settled.
func TestStopDuringStepLeavesNoOrderBehindBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []struct {
			name   string
			signal syscall.Signal
			orders int
			cut    string
			grace  string
		}{{"interrupt-burst", syscall.SIGINT, 6, "", ""}, {"terminate-one", syscall.SIGTERM, 1, "", ""}, {"result-stored", 0, 1, "stop", ""}, {"cut-off", syscall.SIGINT, 1, "", "1s"}} {
			t.Run(backend+"/"+cell.name, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				unsetStoreSelectorEnv(t)
				var ship, pack, bill atomic.Int32
				calls := map[string]*atomic.Int32{"ship": &ship, "pack": &pack, "bill": &bill}
				release := make(chan struct{})
				shop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var input struct{ Step string }
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil || calls[input.Step] == nil {
						http.Error(w, "unknown step", http.StatusBadRequest)
						return
					}
					calls[input.Step].Add(1)
					<-release
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"ok":true}`)
				}))
				defer shop.Close()
				released := false
				defer func() {
					if !released {
						close(release)
					}
				}()
				cutOff, last, later := cell.grace != "", "bill_it.succeeded", cell.orders
				if cutOff {
					last, later = "ship_it.failed", 0
				}
				root := canonicalrouting.CopyKeyedRootRawIngress(t)
				// One instance takes every order; a keyed root would take one key only.
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [inbound.partner.raw]\n")
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "state.yaml"), "processed_count: 0\n")
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), `receiver:
  inbound.partner.raw:
    activity: {id: ship_it, tool: carrier, input: {step: "ship"}}
  ship_it.succeeded:
    activity: {id: pack_it, tool: carrier, input: {step: "pack"}}
  ship_it.failed:
    data_accumulation:
      writes: [{target_field: processed_count, value: state.processed_count + 1}]
  pack_it.succeeded:
    activity: {id: bill_it, tool: carrier, input: {step: "bill"}}
  bill_it.succeeded:
    data_accumulation:
      writes: [{target_field: processed_count, value: state.processed_count + 1}]
`)
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "tools.yaml"), fmt.Sprintf(`carrier:
  description: Do one step of an order
  handler_type: http
  input_schema:
    type: object
    properties: {step: {type: string}}
    required: [step]
  output_schema:
    type: object
    properties: {ok: {type: boolean}}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {step: "{{input.step}}"}
`, shop.URL))
				config := writeProviderResumeConfig(t, backend, "openai_compatible", t.TempDir(), shop.URL)
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
				secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
				if err != nil {
					t.Fatal(err)
				}
				for key, value := range map[string]string{"OPENAI_COMPATIBLE_API_KEY": "starter-key", "partner.webhook_signing_secret": "fixture-secret"} {
					if err := secrets.Set(t.Context(), key, value); err != nil {
						t.Fatal(err)
					}
				}
				start := func(cut string) (*channelOnboardingCrashServeProcess, string) {
					p := startServedCrashProcess(t, "TestNodeFailureServeProcessHelper", []string{
						"SWARM_TEST_NODE_FAILURE_CONFIG=" + config, "SWARM_TEST_NODE_FAILURE_SOURCE=" + root,
						"SWARM_TEST_NODE_FAILURE_STORE=" + backend, "SWARM_TEST_NODE_FAILURE_CUT=" + cut,
						"SWARM_TEST_NODE_FAILURE_GRACE=" + cell.grace,
					})
					return p, p.endpoint(t)
				}
				p, base := start(cell.cut)
				type answer struct {
					code int
					body []byte
					err  error
				}
				answers := make(chan answer, cell.orders)
				wait := func(what string, done func() bool) {
					t.Helper()
					for deadline := time.Now().Add(servedProofPollDeadline); !done(); time.Sleep(20 * time.Millisecond) {
						if time.Now().After(deadline) {
							t.Fatalf("timed out waiting for %s: ship=%d answers=%d\n%s", what, ship.Load(), len(answers), p.output.String())
						}
					}
				}

				for n := range cell.orders {
					go func() {
						code, body, err := a9SignedRawIngress(t.Context(), base+"/webhooks/keyed-shop/partner", "fixture-secret", fmt.Sprintf(`{"delivery_id":"order-%d"}`, n))
						answers <- answer{code, body, err}
					}()
				}
				wait("every shipping call", func() bool { return ship.Load() == int32(cell.orders) })
				if cell.signal != 0 {
					if err := p.cmd.Process.Signal(cell.signal); err != nil {
						t.Fatal(err)
					}
					wait("the stop to close admission", func() bool {
						response, err := http.Get(base + "/readyz")
						if err != nil {
							return true
						}
						_ = response.Body.Close()
						return response.StatusCode != http.StatusOK
					})
					time.Sleep(300 * time.Millisecond)
				}
				if cutOff {
					<-p.exited
				}
				close(release)
				released = true
				runs := map[string]bool{}
				for range cell.orders {
					got := <-answers
					if got.err != nil || got.code != http.StatusAccepted {
						t.Fatalf("order was not accepted: %d %s %v", got.code, got.body, got.err)
					}
					runs[a9AliasReceipt(t, got.body)["run_id"].(string)] = true
				}
				<-p.exited
				if complete := p.waitError() == nil && strings.Contains(p.output.String(), "shutdown · complete"); complete == cutOff {
					t.Fatalf("stop: %v\n%s", p.waitError(), p.output.String())
				}
				if pack.Load() != 0 || bill.Load() != 0 {
					t.Fatalf("the stop began new calls: pack=%d bill=%d", pack.Load(), bill.Load())
				}

				p, base = start("")
				var open string
				settled := func() bool {
					ended := 0
					for run := range runs {
						var list operatorread.OperatorEventListResult
						requireServedJSONRPCResult(t, base+"/v1/rpc", "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 100}, &list)
						for _, row := range list.Events {
							var event operatorread.OperatorEventFull
							requireServedJSONRPCResult(t, base+"/v1/rpc", "event.get", map[string]any{"event_id": row.EventID}, &event)
							for _, d := range event.Deliveries {
								if d.Status != "delivered" {
									open = fmt.Sprintf("%s: %s %s", row.EventName, d.Status, d.ReasonCode)
									return false
								}
								if strings.HasSuffix(row.EventName, last) {
									ended++
								}
							}
						}
						var status struct {
							Quiescence struct {
								Ready bool `json:"ready"`
							} `json:"test_quiescence"`
						}
						requireServedJSONRPCResult(t, base+"/v1/rpc", "run.diagnose", map[string]any{"run_id": run}, &status)
						if !status.Quiescence.Ready {
							open = "the run's status is not settled"
							return false
						}
					}
					open = fmt.Sprintf("%d of %d orders reached their last step", ended, cell.orders)
					return ended == cell.orders
				}
				for deadline := time.Now().Add(servedProofPollDeadline); !settled(); time.Sleep(100 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("after the next start: %s", open)
					}
				}
				for step, made := range calls {
					want := later
					if step == "ship" {
						want = cell.orders
					}
					if int(made.Load()) != want {
						t.Fatalf("%s calls = %d, want %d", step, made.Load(), want)
					}
				}
				if err := p.stop(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// A stop comes just after a customer's flow has claimed the step that sends the
// answer: with nothing else open, and with another customer's model call open for
// longer than the grace. The step may still send its answer within the grace. Or
// the stop comes when the step that takes the customer's message has left the
// queue and isn't claimed yet: then it waits for the next start. After that every
// answer has gone out once and nothing is open.
func TestStopCutsBegunSendingStepBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"grace_expired=false", "grace_expired=true", "before_claim"} {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				expired, unclaimed := cell == "grace_expired=true", cell == "before_claim"
				isolateCLIAPIConfigEnv(t)
				unsetStoreSelectorEnv(t)
				var mu sync.Mutex
				sent := map[string]int{}
				answers := func(customer string) int {
					mu.Lock()
					defer mu.Unlock()
					return sent[customer]
				}
				chat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var input struct{ To string }
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					mu.Lock()
					sent[input.To]++
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, `{"ok":true}`)
				}))
				t.Cleanup(chat.Close)
				entered, release := make(chan struct{}, 8), make(chan struct{})
				answer := sync.OnceFunc(func() { close(release) })
				provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "starter-key", func(req llmapi.Request) (llmapi.Reply, error) {
					entered <- struct{}{}
					<-release
					return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "resume-model", Text: "received", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
				})
				t.Cleanup(answer) // before the provider closes
				if !expired {
					answer()
				}
				root := nodeFailureSource(t, "item")
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "account/nodes.yaml"), `account-node:
  account.recorded:
    data_accumulation:
      writes: [{target_field: outcome, value: payload.outcome}]
  account.report:
    activity: {id: send_reply, tool: send_reply, input: {to: payload.account_id}}
`)
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "account/tools.yaml"), fmt.Sprintf(`send_reply:
  description: Send a chat message
  handler_type: http
  input_schema:
    type: object
    properties: {to: {type: string}}
    required: [to]
  output_schema:
    type: object
    properties: {ok: {type: boolean}}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {to: "{{input.to}}"}
`, chat.URL))
				config := writeProviderResumeConfig(t, backend, "openai_compatible", t.TempDir(), provider.URL)
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
				secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
				if err != nil {
					t.Fatal(err)
				}
				if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", "starter-key"); err != nil {
					t.Fatal(err)
				}
				grace, armed := "20s", filepath.Join(t.TempDir(), "armed")
				if expired {
					grace = "1s"
				}
				start := func(cut string) (*channelOnboardingCrashServeProcess, string) {
					p := startServedCrashProcess(t, "TestNodeFailureServeProcessHelper", []string{
						"SWARM_TEST_NODE_FAILURE_CONFIG=" + config, "SWARM_TEST_NODE_FAILURE_SOURCE=" + root,
						"SWARM_TEST_NODE_FAILURE_STORE=" + backend, "SWARM_TEST_NODE_FAILURE_CUT=" + cut,
						"SWARM_TEST_NODE_FAILURE_CUT_FILE=" + armed, "SWARM_TEST_NODE_FAILURE_GRACE=" + grace,
					})
					return p, p.endpoint(t) + "/v1/rpc"
				}
				cut, moment := "begun", "stop after the claim of"
				if unclaimed {
					cut, moment = "acquired", "stop before the claim in run"
				}
				p, endpoint := start(cut)
				ask := func(customer string) servedEventPublishRPCResult {
					t.Helper()
					return requireServedEventPublishRPCResult(t, endpoint, map[string]any{"bundle_hash": channelAnchorBundleHash(t, endpoint),
						"event_name": "account.asked", "payload": map[string]any{"account_id": customer}, "idempotency_key": customer})
				}
				asked := []servedEventPublishRPCResult{ask("first")}
				for deadline := time.Now().Add(servedProofPollDeadline); answers("first") == 0 || len(entered) == 0; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("the first customer got no answer: %s", p.output.String())
					}
				}
				if err := os.WriteFile(armed, nil, 0o600); err != nil {
					t.Fatal(err)
				}
				asked = append(asked, ask("second"))
				select {
				case <-p.exited:
				case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
					t.Fatalf("server did not stop: %s", p.output.String())
				}
				if complete := p.waitError() == nil && strings.Contains(p.output.String(), "shutdown · complete"); complete == expired {
					t.Fatalf("stop: %v\n%s", p.waitError(), p.output.String())
				}
				if !strings.Contains(p.output.String(), moment) {
					t.Fatalf("the stop missed its moment: %s", p.output.String())
				}
				if unclaimed && answers("second") != 0 {
					t.Fatalf("the stop began a step: %s", p.output.String())
				}
				answer()

				p, endpoint = start("")
				open := ""
				settled := func() bool {
					steps := 0
					for _, message := range asked {
						var list operatorread.OperatorEventListResult
						requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": message.RunID}, "limit": 100}, &list)
						for _, row := range list.Events {
							var event operatorread.OperatorEventFull
							requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": row.EventID}, &event)
							for _, d := range event.Deliveries {
								if d.Status != "delivered" {
									open = fmt.Sprintf("%s to %s: %s %s", row.EventName, d.SubscriberID, d.Status, d.ReasonCode)
									return false
								}
								steps++
							}
						}
					}
					open = fmt.Sprintf("%d deliveries, answers sent: first=%d second=%d", steps, answers("first"), answers("second"))
					return steps != 0 && answers("first") == 1 && answers("second") == 1
				}
				for deadline := time.Now().Add(servedProofPollDeadline); !settled(); time.Sleep(100 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("after the next start: %s\n%s", open, p.output.String())
					}
				}
				if err := p.stop(); err != nil {
					t.Fatal(err)
				}
				if answers("first") != 1 || answers("second") != 1 {
					t.Fatalf("answers sent: first=%d second=%d, want 1 each", answers("first"), answers("second"))
				}
			})
		}
	}
}
