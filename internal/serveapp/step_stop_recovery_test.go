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
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

// Every order is a chain of three calls, and a stop arrives while the first is
// open, or once its result is stored and before that is handed on. What was
// begun finishes within the grace; the next start makes the other two calls.
func TestStopDuringStepLeavesNoOrderBehindBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []struct {
			name   string
			signal syscall.Signal
			orders int
			cut    string
		}{{"interrupt-burst", syscall.SIGINT, 6, ""}, {"terminate-one", syscall.SIGTERM, 1, ""}, {"result-stored", 0, 1, "stop"}} {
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
				root := canonicalrouting.CopyKeyedRootRawIngress(t)
				// One instance takes every order; a keyed root would take one key only.
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [inbound.partner.raw]\n")
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "state.yaml"), "processed_count: 0\n")
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), `receiver:
  inbound.partner.raw:
    activity: {id: ship_it, tool: carrier, input: {step: "ship"}}
  ship_it.succeeded:
    activity: {id: pack_it, tool: carrier, input: {step: "pack"}}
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
				if err := p.waitError(); err != nil || !strings.Contains(p.output.String(), "shutdown · complete") {
					t.Fatalf("stop: %v\n%s", err, p.output.String())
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
								if strings.HasSuffix(row.EventName, "bill_it.succeeded") {
									ended++
								}
							}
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
					if int(made.Load()) != cell.orders {
						t.Fatalf("%s calls = %d, want %d", step, made.Load(), cell.orders)
					}
				}
				if err := p.stop(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
