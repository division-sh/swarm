package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// A fork is the live run, and its agent already works again when the server's
// start looks at that fork. The model's answer comes during the look, or the turn
// is just being settled: the server starts, and the message is answered once.
func TestStartLooksAtLiveForkBesideItsAgentBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			unsetStoreSelectorEnv(t)
			var mu sync.Mutex
			calls, gate := 0, make(chan struct{})
			release := func() {
				mu.Lock()
				defer mu.Unlock()
				close(gate)
				gate = make(chan struct{})
			}
			t.Cleanup(release)
			provider := llmapi.New(t, llmapi.Protocol("openai_compatible"), "/v1/chat/completions", "live-key", func(llmapi.Request) (llmapi.Reply, error) {
				mu.Lock()
				calls++
				held := gate
				mu.Unlock()
				<-held
				return llmapi.Reply{ID: "one", Model: "resume-model", Text: "answered", TextID: "one", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
			})
			called := func(n int) func() bool {
				return func() bool {
					mu.Lock()
					defer mu.Unlock()
					return calls == n
				}
			}
			tool := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(tool.Close)
			source := writeProviderResumeSource(t, tool.URL, false)
			root := t.TempDir()
			location := filepath.Join(root, "live.sqlite")
			var config string
			if backend == "postgres" {
				location = testutil.StartEmptyPostgresDSN(t)
				config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
			} else {
				config = writeStandingMockRuntimeConfig(t, backend, location)
			}
			configureProviderResume(t, config, "openai_compatible", provider.URL)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
			secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
			if err != nil {
				t.Fatal(err)
			}
			if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", "live-key"); err != nil {
				t.Fatal(err)
			}
			request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": source, "Live": true,
				"Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second), "Verbose": true})
			if err != nil {
				t.Fatal(err)
			}
			start := func() *channelOnboardingCrashServeProcess {
				return startServedCrashProcessBeforeReadiness(t, "TestOpenCallNeverLocksNextStartBothStores", []string{
					stoppedRunServeEnv + "=1", "SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request)})
			}
			p := start()
			await := func(what string, done func() bool) {
				t.Helper()
				for deadline := time.Now().Add(servedEventPublishLifecycleProbeWaitTimeout); !done(); time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for %s\n%s", what, p.output.String())
					}
				}
			}
			endpoint := p.endpoint(t) + "/v1/rpc"
			begin := func(name string) servedEventPublishRPCResult {
				t.Helper()
				run := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received",
					"bundle_hash": servedEventPublishFixtureBundleHash(t, source), "payload": map[string]any{"item_id": name}, "idempotency_key": name})
				waitProviderResumeSeedDelivery(t, endpoint, run.EventID)
				return run
			}
			original := begin("original")
			// The start looks at the forks by their numbers. The live one must not be
			// the first, so that the look can be held at another one before it.
			earlier, live := "", servedEventPublishRPCResult{}
			for n := 0; earlier == ""; n++ {
				previous := live.RunID
				requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{"source_run_id": original.RunID, "at_start": true, "idempotency_key": fmt.Sprintf("fork-%d", n)})
				if live = begin(fmt.Sprintf("customer-%d", n)); previous != "" && previous < live.RunID {
					earlier = previous
				}
			}
			hold := func(held *storetest.PostgresRunRowHold, err error) *storetest.PostgresRunRowHold {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = held.Release() })
				return held
			}
			let := func(held *storetest.PostgresRunRowHold) {
				t.Helper()
				if err := held.Release(); err != nil {
					t.Fatal(err)
				}
			}
			waits := func(waited func(context.Context) (bool, error)) func() bool {
				return func() bool {
					yes, err := waited(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					return yes
				}
			}
			answered := func(message servedEventPublishRPCResult) {
				t.Helper()
				await("the answer", func() bool {
					var event operatorread.OperatorEventFull
					requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": message.EventID}, &event)
					done := 0
					for _, delivery := range event.Deliveries {
						if delivery.Terminal && delivery.Status != "delivered" {
							t.Fatalf("the message ended as %s %s\n%s", delivery.Status, delivery.ReasonCode, p.output.String())
						}
						if delivery.Status == "delivered" {
							done++
						}
					}
					return done != 0 && done == len(event.Deliveries)
				})
			}
			scenes := []string{"answer", "settling"}
			if backend == "sqlite" {
				scenes = scenes[:1]
			}
			for n, scene := range scenes {
				message := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.agent_hold", "run_id": live.RunID,
					"source_event_id": live.EventID, "payload": map[string]any{"note": "a customer"}, "idempotency_key": scene})
				await("the open call", called(2*n+1))
				if err := p.kill(); err != nil {
					t.Fatal(err)
				}
				release()
				ready := func() bool { return serveOutputIsReady(p.output.String()) }
				if backend == "sqlite" {
					p = start()
					await("the call after the start", called(2*n+2))
					release()
				} else {
					first := hold(storetest.SharePostgresRunRow(t.Context(), location, earlier))
					p = start()
					await("the call after the start", called(2*n+2))
					if scene == "answer" {
						// Another transaction shares the run, as a turn's write does.
						second := hold(storetest.SharePostgresRunRow(t.Context(), location, live.RunID))
						let(first)
						await("the look at the live fork", func() bool { return ready() || waits(second.Waited)() })
						release()
						await("the turn's write", func() bool { return ready() || waits(second.WaiterWaited)() })
						let(second)
					} else {
						second := hold(storetest.HoldPostgresSpend(t.Context(), location))
						release()
						await("the settling of the call", waits(second.Waited))
						let(first)
						await("the look at the live fork", func() bool { return ready() || waits(second.AgentWaited)() })
						let(second)
					}
				}
				endpoint = p.endpoint(t) + "/v1/rpc"
				answered(message)
				if !called(2*n + 2)() {
					t.Fatalf("%s: the model was called again", scene)
				}
			}
			if err := p.stop(); err != nil {
				t.Fatalf("orderly stop: %v\n%s", err, p.output.String())
			}
		})
	}
}
