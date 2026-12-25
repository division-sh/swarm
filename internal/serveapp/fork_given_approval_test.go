package serveapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

// The server dies after the approval is stored, after its call is requested, or
// while the call is out. The fork asks again only for a call that never started.
func TestForkAsksAgainForApprovalWithoutItsCallBothStores(t *testing.T) {
	const callStarted = "activity_start:"
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"mailbox.card_decided", "platform.activity_requested", callStarted} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				var calls atomic.Int32
				provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if cut == callStarted {
						_, _ = io.Copy(io.Discard, r.Body)
						<-r.Context().Done()
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"account_id":"ordinary-account","request_id":"ordinary-request","result":"complete"}`))
				}))
				defer provider.Close()
				root := canonicalrouting.CopyNestedPendingActivityReply(t, provider.URL)
				start, location, reached, _ := decisionNodeProcess(t, backend, root, cut, nil)
				first, endpoint := start(true)
				reader, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = reader.Close() })
				seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
					"event_name": "request.started", "bundle_hash": servedEventPublishFixtureBundleHash(t, root), "idempotency_key": "given-approval",
					"payload": map[string]any{"account_id": "ordinary-account", "request_id": "ordinary-request"},
				})
				waitServedRunDeliveryQuiescence(t, servedInspectionDeliveryReader(t, reader), seed.RunID)

				card := func(run, status string) string {
					t.Helper()
					var page cursorMailboxPage
					requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"run_id": run, "status": status}, &page)
					if len(page.Items) != 1 {
						t.Fatalf("run %s has %d %s cards, want one", run, len(page.Items), status)
					}
					return page.Items[0].Card.CardID
				}
				approve := func(id string) <-chan gateCompletionHTTPResult {
					t.Helper()
					var detail struct {
						Card struct {
							Hash string `json:"card_content_hash"`
						} `json:"decision_card"`
					}
					requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": id}, &detail)
					response, target := make(chan gateCompletionHTTPResult, 1), endpoint
					go func() {
						response <- gateCompletionHTTP(t.Context(), target, map[string]any{
							"card_id": id, "observed_content_hash": detail.Card.Hash, "verdict": "approve", "idempotency_key": "approve-" + id, "fields": map[string]any{},
						})
					}()
					return response
				}
				control := func(action, run, key string) {
					t.Helper()
					requireServedOKJSONRPC(t, endpoint, "run."+action, map[string]any{"run_id": run, "idempotency_key": key})
				}
				waitCalls := func(want int32) {
					t.Helper()
					for deadline := time.Now().Add(20 * time.Second); calls.Load() < want && time.Now().Before(deadline); {
						time.Sleep(25 * time.Millisecond)
					}
					if got := calls.Load(); got != want {
						t.Fatalf("provider calls = %d, want %d", got, want)
					}
				}

				original := card(seed.RunID, "pending")
				lost := approve(original)
				held := make(chan error, 1)
				go func() { _, err := io.ReadFull(reached, make([]byte, 1)); held <- err }()
				select {
				case err := <-held:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(20 * time.Second):
					t.Fatalf("the approval never reached its cut\n%s", first.output.String())
				}
				if cut == callStarted {
					waitCalls(1)
				}
				control("pause", seed.RunID, "pause-original")
				if err := first.kill(); err != nil {
					t.Fatal(err)
				}
				_ = first.waitError()
				<-lost

				second, restarted := start(false)
				endpoint = restarted
				stdout, stderr, code := runServedCLICommand(t, endpoint, []string{"run", "fork", seed.RunID, "--json"})
				if cut == callStarted {
					// The call may be with the provider already. No fork, no question.
					if code == 0 {
						t.Fatalf("a fork was made while the call is out: %s", stdout)
					}
					var page cursorMailboxPage
					requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"status": "pending"}, &page)
					if len(page.Items) != 0 {
						t.Fatalf("a call that had started is asked again: %+v", page.Items)
					}
					waitCalls(1)
					if err := second.stop(); err != nil {
						t.Fatal(err)
					}
					return
				}
				var fork struct {
					RunID string `json:"fork_run_id"`
				}
				if err := json.Unmarshal([]byte(stdout), &fork); code != 0 || err != nil || fork.RunID == "" {
					t.Fatalf("fork: code=%d err=%v\n%s\n%s", code, err, stdout, stderr)
				}
				forked := card(fork.RunID, "pending")
				if forked == original || card(seed.RunID, "decided") != original {
					t.Fatal("the fork shares or changed the original's approval")
				}
				waitCalls(0)
				if result := <-approve(forked); result.Err != nil || result.Envelope.Error != nil {
					t.Fatalf("approve in the fork: %+v", result)
				}
				waitCalls(1)
				control("pause", fork.RunID, "pause-fork")
				control("continue", seed.RunID, "continue-original")
				waitCalls(2)
				if err := second.stop(); err != nil {
					t.Fatal(err)
				}

				// By now the original's call has its record. The fork stays as it was.
				third, restarted := start(false)
				endpoint = restarted
				control("pause", seed.RunID, "pause-original-again")
				control("continue", fork.RunID, "continue-fork")
				requireServedRunStatus(t, endpoint, fork.RunID, "live")
				if card(fork.RunID, "decided") != forked {
					t.Fatal("restart replaced the fork's approval")
				}
				waitCalls(2)
				if err := third.stop(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
