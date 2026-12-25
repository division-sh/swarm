package serveapp

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
)

// A timer has gone off when the stop comes, and its event is stored but not
// handled. The next start handles it, once, also if the timer has another delay
// by then. If the timer is no longer in the files, the start names it and waits
// for it to be put back.
func TestStartWithChangedTimerHandlesItsStoredEventBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, next := range []string{"unchanged", "delay", "gone"} {
			t.Run(backend+"/"+next, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), "shop")
				write := func(timers string) {
					for name, body := range map[string]string{
						"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
						"schema.yaml":   "stages: []\ninputs: [begin]\n",
						"events.yaml":   "begin:\nremind:\nreminded:\n",
						"nodes.yaml":    "keeper:\n" + timers + "  begin: {}\n  remind: {emit: reminded}\n  reminded: {}\n",
					} {
						writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
					}
				}
				const timer = "  timers: [{event: remind, delay: 1s, start_on: 'event:begin'}]\n"
				write(timer)
				opts, start := issue2564ServeHarness(t, backend, root, false)
				setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
				stored := make(chan struct{})
				var hold sync.Once
				opts.TestLifecycleProbe = issue2564H2CompletionObserver(func(ctx context.Context, s lifecycleprobe.Signal) {
					if s.Kind == lifecycleprobe.EventPersisted && s.EventType == "remind" {
						hold.Do(func() {
							close(stored)
							awaitClosedAdmission(t, ctx)
						})
					}
				})
				p, rt := start()
				run := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"bundle_hash": rt.BundleHash, "event_name": "begin", "payload": map[string]any{}, "idempotency_key": "one"}).RunID
				select {
				case <-stored:
				case <-time.After(servedProofPollDeadline):
					t.Fatal("the timer never went off")
				}
				if code := p.stop(); code != 0 {
					t.Fatalf("stop: %d\n%s", code, p.outputString())
				}

				switch next {
				case "delay":
					write(strings.Replace(timer, "1s", "2s", 1))
				case "gone":
					write("")
					refused := startServeRuntimeTestProcess(t, *opts)
					if code, exited := refused.waitForExit(serveRuntimeReadyTimeout); !exited || code != 3 || !strings.Contains(refused.outputString(), `workflow timer event "remind" is not declared by flow "."`) {
						t.Fatalf("start without the timer: exit=%d exited=%t\n%s", code, exited, refused.outputString())
					}
					write(timer)
				}
				p, rt = start()
				rt.waitDeliveries(t, run)
				for _, name := range []string{"remind", "reminded"} {
					var list operatorread.OperatorEventListResult
					requireServedJSONRPCResult(t, rt.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": name}, "limit": 100}, &list)
					if len(list.Events) != 1 {
						t.Fatalf("%s: %d events, want 1", name, len(list.Events))
					}
					var event operatorread.OperatorEventFull
					requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": list.Events[0].EventID}, &event)
					if len(event.Deliveries) != 1 || event.Deliveries[0].Status != "delivered" {
						t.Fatalf("%s: deliveries %+v, want one delivered", name, event.Deliveries)
					}
				}
				if code := p.stop(); code != 0 {
					t.Fatalf("stop: %d\n%s", code, p.outputString())
				}
			})
		}
	}
}
