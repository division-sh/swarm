package serveapp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

const claimedAgentMessageCutEnv = "SWARM_TEST_CLAIMED_AGENT_MESSAGE_CUT"

// The stop comes right after an agent claimed a message and before its model is
// called. The message is work in flight: its turn finishes within the grace, and
// the model is called for it once.
func TestStopAfterAgentClaimLeavesMessageAnsweredBothStores(t *testing.T) {
	if cut := os.Getenv(claimedAgentMessageCutEnv); cut != "" {
		configureHostWorkspaceProofLifecycle(t)
		var held sync.Once
		runOwnedMockLifecycleProcessEntry(t, issue2564H2CompletionObserver(func(ctx context.Context, s lifecycleprobe.Signal) {
			if cut == "stop" && s.Kind == lifecycleprobe.DeliveryStatusChanged && s.SubscriberType == "agent" &&
				s.SubscriberID == "load-agent" && s.Status == string(deliverylifecycle.StatusInProgress) {
				held.Do(func() { interruptAndAwaitClosedAdmission(t, ctx) })
			}
		}))
		return
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			unsetStoreSelectorEnv(t)
			provider := llmapi.New(t, llmapi.Protocol("openai_compatible"), "/v1/chat/completions", "stop-key", func(llmapi.Request) (llmapi.Reply, error) {
				return llmapi.Reply{ID: "handled", Model: "resume-model", Text: "handled", TextID: "handled", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
			})
			tool := httptest.NewServer(http.NotFoundHandler())
			t.Cleanup(tool.Close)
			source := writeProviderResumeSource(t, tool.URL, false)
			root := t.TempDir()
			var config string
			if backend == "postgres" {
				config = writeChannelOnboardingPostgresRuntimeConfig(t, testutil.StartEmptyPostgresDSN(t))
			} else {
				config = writeStandingMockRuntimeConfig(t, backend, filepath.Join(root, "stop.sqlite"))
			}
			configureProviderResume(t, config, "openai_compatible", provider.URL)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
			secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
			if err != nil {
				t.Fatal(err)
			}
			if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", "stop-key"); err != nil {
				t.Fatal(err)
			}
			request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": source, "Live": true,
				"Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
			if err != nil {
				t.Fatal(err)
			}
			start := func(cut string) (*channelOnboardingCrashServeProcess, string) {
				p := startServedCrashProcess(t, "TestStopAfterAgentClaimLeavesMessageAnsweredBothStores", []string{
					claimedAgentMessageCutEnv + "=" + cut, "SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request)})
				return p, p.endpoint(t) + "/v1/rpc"
			}
			p, endpoint := start("stop")
			seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received",
				"bundle_hash": servedEventPublishFixtureBundleHash(t, source), "payload": map[string]any{"item_id": "claimed"}, "idempotency_key": "claimed-seed"})
			waitProviderResumeSeedDelivery(t, endpoint, seed.EventID)
			input := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.agent_hold",
				"run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"note": "claimed"}, "idempotency_key": "claimed-input"})
			select {
			case <-p.exited:
			case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
				t.Fatalf("server did not stop: %s", p.output.String())
			}
			if err := p.waitError(); err != nil || !strings.Contains(p.output.String(), "shutdown · complete") {
				t.Fatalf("orderly stop: %v\n%s", err, p.output.String())
			}
			p, endpoint = start("none")
			var event operatorread.OperatorEventFull
			requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": input.EventID}, &event)
			handled := false
			for _, d := range event.Deliveries {
				handled = handled || d.SubscriberID == "load-agent" && d.Status == string(deliverylifecycle.StatusDelivered)
			}
			if !handled || len(event.DeadLetters) != 0 {
				t.Fatalf("message claimed before the stop: dead letters=%+v deliveries=%+v", event.DeadLetters, event.Deliveries)
			}
			if err := p.stop(); err != nil {
				t.Fatal(err)
			}
			if calls := len(provider.Requests()); calls != 1 {
				t.Fatalf("model calls for the message = %d, want 1", calls)
			}
		})
	}
}
