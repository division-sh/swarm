package releasee2e

import (
	"context"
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

	"github.com/google/uuid"
)

func pausedControl(t *testing.T, spec releaseProcessSpec, p *releaseServeProcess, args ...string) string {
	t.Helper()
	args = append(args, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
	result := runReleaseCommand(t, 20*time.Second, spec.WorkingDir, spec.Env, "", spec.BinaryPath, args...)
	if result.err != nil {
		t.Fatalf("command %v: %v %s", args, result.err, result.output)
	}
	return result.output
}

func TestPausedStartupBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, cause := range []struct {
				name, reason string
				status       int
			}{
				{"operator", "operator_request", 0},
				{"kill", "operator_request", 0},
				{"cut", "operator_request", 0},
				{"key", "authentication_intervention_required", 401},
				{"credit", "provider_credit_intervention_required", 402},
				{"key_first", "authentication_intervention_required", 401},
				{"credit_first", "provider_credit_intervention_required", 402},
				{"key_again", "authentication_intervention_required", 401},
				{"ordinary", "operator_request", 0},
				{"repaused", "operator_request", 0},
			} {
				t.Run(cause.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
					defer cancel()
					var calls, cutCalls atomic.Int32
					entered := make(chan struct{})
					var rejected atomic.Bool
					rejected.Store(cause.status != 0)
					model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						n := calls.Add(1)
						body, err := io.ReadAll(r.Body)
						if err != nil {
							t.Error(err)
						}
						if strings.Contains(string(body), "interrupted") {
							cutCalls.Add(1)
						}
						if cause.name == "cut" && n == 1 {
							close(entered)
							<-r.Context().Done()
							return
						}
						w.Header().Set("Content-Type", "application/json")
						if rejected.Load() {
							w.WriteHeader(cause.status)
							fmt.Fprint(w, `{"error":{"message":"provider refused","type":"invalid_request_error","code":"invalid_api_key"}}`)
							return
						}
						writePausedModelReply(w, n)
					}))
					t.Cleanup(model.Close)
					dir := filepath.Join(root, backend, cause.name)
					store := goldenSQLiteStore(dir)
					if backend == "postgres" {
						store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
					}
					spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "paused-ingress", handedOffRestartCut{kill: true})
					first := strings.HasSuffix(cause.name, "_first")
					if first {
						writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "observer:\n  inbound.simple.raw:\n    emit: {event: task.requested, fields: {note: \"'waiting'\"}}\n")
					}
					start := func() *releaseServeProcess {
						t.Helper()
						p := startReleaseServe(t, spec)
						if err := p.waitReady(ctx); err != nil {
							t.Fatalf("serve: %v\n%s", err, p.output.String())
						}
						return p
					}
					p := start()
					bundle := goldenServedBundleHash(t, p.rpc, "live")
					run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
					publish := func(key string) string {
						return publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.requested", key)
					}
					checkHealth := func(reason string, restart bool) {
						t.Helper()
						var health struct {
							Alive, Ready bool
							Reason       string `json:"ingress_pause_reason"`
							Restart      bool   `json:"restart_required"`
						}
						if err := p.rpc.call(ctx, "health.check", map[string]any{}, &health); err != nil || !health.Alive || !health.Ready || health.Reason != reason || health.Restart != restart {
							t.Fatalf("health: %+v %v", health, err)
						}
						output := pausedControl(t, spec, p, "health")
						want := "Restart Swarm to continue work."
						if reason != "" {
							want = "To go on: swarm control continue --all.\n"
							if restart {
								want = "To go on: swarm control continue --all, then restart Swarm.\n"
							}
						}
						if (reason != "" || restart) && !strings.Contains(output, want) {
							t.Fatalf("health did not explain the hold: %s", output)
						}
					}
					var failed, cut string
					var priorCalls int32
					if cause.name == "cut" {
						cut = publish("interrupted")
						select {
						case <-entered:
							priorCalls++
						case <-ctx.Done():
							t.Fatal("provider call did not start")
						}
					}
					if cause.status == 0 {
						pausedControl(t, spec, p, "control", "pause", "--all")
					} else {
						failed = publish("provider-refused")
						priorCalls++
						if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
							var event handedOffRestartEvent
							err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": failed}, &event)
							return len(event.Deliveries) == 1 && event.Deliveries[0].Status == "dead_letter", err
						}); err != nil {
							t.Fatal(err)
						}
						if !strings.Contains(p.output.String(), "Swarm paused for agent worker") {
							t.Fatalf("missing provider pause notice: %s", p.output.String())
						}
						rejected.Store(cause.name == "key_again")
					}
					// A refused key or credit stops the agents until the next start; an ordinary pause doesn't.
					checkHealth(cause.reason, cause.status != 0)
					waiting := []string{}
					if first {
						waiting = append(waiting, sendHandedOffRestartMessage(t, ctx, p, "paused-ingress", run, "waiting-node"))
					} else {
						waiting = append(waiting, publish("before-restart"))
					}
					ids := []string{requireRestartMessageParked(t, ctx, p, run, waiting[0])}
					stop := func() {
						t.Helper()
						if err := p.stopAndWait(goldenShutdownGrace); err != nil {
							t.Fatal(err)
						}
					}
					ordinary := cause.name == "ordinary"
					if !first && !ordinary {
						if cause.name == "kill" || cause.name == "cut" {
							if err := p.killAndWait(goldenShutdownGrace); err != nil {
								t.Fatal(err)
							}
						} else {
							stop()
						}
						for boot := 1; boot <= 2; boot++ {
							p = start()
							checkHealth(cause.reason, true)
							if !strings.Contains(p.output.String(), "To go on: swarm control continue --all, then restart Swarm.") {
								t.Fatalf("missing paused startup notice: %s", p.output.String())
							}
							if requireRestartMessageParked(t, ctx, p, run, waiting[0]) != ids[0] {
								t.Fatal("restart replaced the waiting delivery")
							}
							event := publish(fmt.Sprintf("paused-%d", boot))
							waiting = append(waiting, event)
							ids = append(ids, requireRestartMessageParked(t, ctx, p, run, event))
							if boot == 1 {
								stop()
							}
						}
					}
					reply := pausedControl(t, spec, p, "control", "continue", "--all")
					if strings.Contains(reply, "restart of Swarm") == ordinary {
						t.Fatalf("unexpected resume answer: %s", reply)
					}
					checkHealth("", !ordinary)
					if !ordinary {
						event := publish("after-continue")
						waiting = append(waiting, event)
						ids = append(ids, requireRestartMessageParked(t, ctx, p, run, event))
						for i, event := range waiting {
							if requireRestartMessageParked(t, ctx, p, run, event) != ids[i] {
								t.Fatal("resume replaced the waiting delivery")
							}
						}
						if cause.name == "repaused" {
							pausedControl(t, spec, p, "control", "pause", "--all")
							stop()
							p = start()
							checkHealth(cause.reason, true)
							requireRestartMessageParked(t, ctx, p, run, event)
							pausedControl(t, spec, p, "control", "continue", "--all")
						}
						stop()
						if calls.Load() != priorCalls {
							t.Fatalf("provider calls while paused: %d", calls.Load())
						}
						p = start()
						if cause.name == "key_again" {
							if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
								return strings.Contains(p.output.String(), "Swarm paused for agent worker"), nil
							}); err != nil {
								t.Fatal(err)
							}
							checkHealth(cause.reason, true)
							stop()
							return
						}
						checkHealth("", false)
					}
					if failed != "" {
						var original handedOffRestartEvent
						if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": failed}, &original); err != nil || len(original.Deliveries) != 1 || original.Deliveries[0].Status != "dead_letter" {
							t.Fatalf("provider rejection was retried: %+v %v", original, err)
						}
					}
					if cut != "" {
						requireRestartAgentAnswer(t, ctx, p, func(string) int { return int(cutCalls.Load()) }, run, cut, "", "interrupted", 2)
						priorCalls++
					}
					// The startup phases are ordered, not individual delivery workers.
					for i, event := range waiting {
						var delivered handedOffRestartEvent
						if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
							err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": event}, &delivered)
							return len(delivered.Deliveries) == 1 && delivered.Deliveries[0].Status == "delivered", err
						}); err != nil {
							t.Fatal(err)
						}
						d := delivered.Deliveries[0]
						if d.DeliveryID != ids[i] || d.RetryCount != 0 || d.StartedAt == nil {
							t.Fatalf("delivery changed or repeated: %+v", d)
						}
					}
					if first {
						if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
							events, err := listFullLifecycleEvents(ctx, p.rpc, run)
							if err != nil {
								return false, err
							}
							var emitted []fullLifecycleEvent
							for _, event := range events {
								if event.SourceEventID == waiting[0] && event.EventName == "task.requested" {
									emitted = append(emitted, event)
								}
							}
							if len(emitted) > 1 {
								return false, fmt.Errorf("node repeated its emission")
							}
							return len(emitted) == 1 && len(emitted[0].Deliveries) == 1 && emitted[0].Deliveries[0].Status == "delivered", nil
						}); err != nil {
							t.Fatal(err)
						}
					}
					stop()
					if calls.Load() != int32(len(waiting))+priorCalls {
						t.Fatalf("unexpected provider count: %d", calls.Load())
					}
				})
			}
		})
	}
}

func TestPausedStartupRuntimeReplacementBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, action := range []string{"continue", "fork"} {
				t.Run(action, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
					defer cancel()
					dir := filepath.Join(root, backend, action)
					store := goldenSQLiteStore(dir)
					if backend == "postgres" {
						store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
					}
					const secret = "paused-replacement"
					spec := handedOffRestartSpec(t, binary, dir, backend, store, "http://127.0.0.1:1", secret, handedOffRestartCut{})
					const original = "observer:\n  task.requested:\n    emit: {event: proof.answered}\n"
					writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), original)
					start := func() *releaseServeProcess {
						t.Helper()
						p := startReleaseServe(t, spec)
						if err := p.waitReady(ctx); err != nil {
							t.Fatalf("serve: %v\n%s", err, p.output.String())
						}
						return p
					}
					p := start()
					stop := func() {
						t.Helper()
						if err := p.stopAndWait(goldenShutdownGrace); err != nil {
							t.Fatal(err)
						}
					}
					old := goldenServedBundleHash(t, p.rpc, "live")
					stop()
					writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "observer:\n  inbound.simple.raw: {guard: true}\n  task.requested:\n    emit: {event: proof.answered}\n")
					p = start()
					current := goldenServedBundleHash(t, p.rpc, "live")
					if current == old {
						t.Fatal("expected a distinct replacement source")
					}
					source := waitForFullLifecycleStandingRun(t, p.rpc, current, "").RunID
					// A full handoff can outlast the read client. Use the current
					// process's endpoint, including after a replacement.
					forkClient := func() *releaseRPCClient {
						client := *p.rpc
						client.client = &http.Client{Timeout: 30 * time.Second}
						return &client
					}
					fork := func() string {
						t.Helper()
						var result struct {
							RunID string `json:"fork_run_id"`
						}
						if err := forkClient().call(ctx, "run.fork", map[string]any{"source_run_id": source, "bundle_hash": old, "idempotency_key": "held-fork"}, &result); err != nil || result.RunID == "" {
							t.Fatalf("fork: %+v %v\n%s", result, err, p.output.String())
						}
						waitForFullLifecycleRunStatus(t, p.rpc, result.RunID, "live")
						return result.RunID
					}
					var run string
					if action == "continue" {
						run = fork()
						// Keep the old run out of the landing slot that startup
						// normally upgrades to the current files.
						var successor struct {
							RunID string `json:"fork_run_id"`
						}
						if err := forkClient().call(ctx, "run.fork", map[string]any{"source_run_id": run, "bundle_hash": current, "idempotency_key": "current-fork"}, &successor); err != nil || successor.RunID == "" {
							t.Fatalf("fork back: %+v %v", successor, err)
						}
						pauseFullLifecycleRun(t, p.rpc, successor.RunID)
						waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
						// Global control requires one loaded context, not both sides
						// of the completed handoff.
						stop()
						p = start()
					}
					pausedControl(t, spec, p, "control", "pause", "--all")
					stop()
					p = start()
					pausedControl(t, spec, p, "control", "continue", "--all")
					if goldenServedBundleHash(t, p.rpc, "live") != current {
						t.Fatal("old files were already loaded")
					}
					if action == "continue" {
						pausedControl(t, spec, p, "control", "continue", run)
						waitForFullLifecycleRunStatus(t, p.rpc, run, "live")
					} else {
						run = fork()
					}
					var read struct {
						Run struct {
							BundleHash string `json:"bundle_hash"`
						} `json:"run"`
						Readiness *struct {
							Ready                 bool
							Reason, Stage, Detail string
						} `json:"runtime_readiness"`
					}
					loadCtx, stopLoad := context.WithTimeout(ctx, 20*time.Second)
					defer stopLoad()
					if err := pollReleaseCondition(loadCtx, 20*time.Millisecond, func() (bool, error) {
						if err := p.rpc.call(ctx, "run.get", map[string]any{"run_id": run}, &read); err != nil {
							return false, err
						}
						if read.Readiness != nil && read.Readiness.Reason == "runtime_failed" {
							return false, fmt.Errorf("replacement: %+v", read.Readiness)
						}
						return read.Run.BundleHash == old && (action == "fork" || read.Readiness != nil && read.Readiness.Ready), nil
					}); err != nil {
						t.Fatalf("replacement not loaded: old %s got %s readiness=%+v %v\n%s", old, read.Run.BundleHash, read.Readiness, err, p.output.String())
					}
					if !strings.Contains(pausedControl(t, spec, p, "health"), "Restart Swarm") {
						t.Fatal("replacement lost the restart notice")
					}
					event := publishRestartFixtureEvent(t, ctx, p, old, run, "task.requested", "held")
					delivery := requireRestartMessageParked(t, ctx, p, run, event)
					if requireRestartMessageParked(t, ctx, p, run, event) != delivery {
						t.Fatal("replacement changed the waiting delivery")
					}
					stop()
					writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), original)
					p = start()
					requireHandedOffRestartAnswer(t, ctx, p, run, event, delivery)
					stop()
				})
			}
		})
	}
}

// Match the public event.list JSON against each run.get clock coordinate.
// The event timestamp is its due time, not the later delivery time.
func pausedDueTicks(events []fullLifecycleEvent, clock map[string]any, next, until time.Time, cadence time.Duration, delivered bool) (int, bool, error) {
	activation, _ := clock["activation_id"].(string)
	if activation == "" || next.IsZero() || next.After(until) {
		return 0, false, fmt.Errorf("invalid clock window: %q %s..%s", activation, next, until)
	}
	ticks := map[time.Time]fullLifecycleEvent{}
	for _, e := range events {
		if e.EventName != "poll.tick" {
			continue
		}
		at := e.CreatedAt.UTC()
		if _, exists := ticks[at]; exists {
			return 0, false, fmt.Errorf("duplicate poll.tick at %s", at)
		}
		ticks[at] = e
	}
	for due := next.UTC(); !due.After(until); due = due.Add(cadence) {
		e, ok := ticks[due]
		if !ok {
			return len(ticks), false, nil
		}
		name := "swarm:generic-schedule-occurrence:" + activation + "\x1f" + due.Truncate(time.Microsecond).Format(time.RFC3339Nano)
		if e.EventID != uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String() {
			return 0, false, fmt.Errorf("wrong poll.tick identity at %s: %s", due, e.EventID)
		}
		if delivered && (len(e.Deliveries) != 1 || e.Deliveries[0].Status != "delivered" || e.Deliveries[0].RetryCount != 0) {
			return len(ticks), false, nil
		}
	}
	return len(ticks), true, nil
}

func TestPausedStartupClockCatchUpBothStores(t *testing.T) {
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := filepath.Join(base, backend)
			config, env := clockReleaseConfig(t, root, backend)
			source := filepath.Join(root, "contracts")
			copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "tests/support/runtime/testfixtures/canonicalrouting/testdata/clock-deployment/finite"), source)
			writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "stages:\n  pending:\n    timers: [{after: 3s, advances_to: done}]\n  done: {final: true}\nschedules:\n  poll: {every: 250ms, emit: poll.tick}\ninputs: [start.requested]\noutputs: [poll.tick]\n")
			token := filepath.Join(root, "api-token")
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: root, Source: source, ConfigPath: config, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			start := func() *releaseServeProcess {
				t.Helper()
				p := startReleaseServe(t, spec)
				if err := p.waitReady(ctx); err != nil {
					t.Fatal(err)
				}
				return p
			}
			p := start()
			run := waitForFullLifecycleStandingRun(t, p.rpc, goldenServedBundleHash(t, p.rpc, "live"), "").RunID
			pausedControl(t, spec, p, "control", "pause", "--all")
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			clock := readPublicClockRun(t, p, run).ClockSchedules[0]
			next, err := time.Parse(time.RFC3339Nano, fmt.Sprint(clock["next_due_at"]))
			if err != nil {
				t.Fatal(err)
			}
			const cadence = 250 * time.Millisecond
			waitTick := func() {
				// Cross a real due boundary in each of the three held intervals.
				time.Sleep(time.Until(next) + cadence)
				if got := readPublicClockRun(t, p, run).ClockSchedules[0]["next_due_at"]; got != clock["next_due_at"] {
					t.Fatalf("clock advanced on the held server: %v", got)
				}
			}
			waitTick()
			assertFullLifecycleTimerCardinality(t, p.rpc, run, 0)
			pausedControl(t, spec, p, "control", "continue", "--all")
			nextHeld := time.Now()
			time.Sleep(cadence)
			waitTick()
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			time.Sleep(cadence)
			until := time.Now()
			p = start()
			if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
				events, err := listFullLifecycleEvents(ctx, p.rpc, run)
				if err != nil {
					return false, err
				}
				_, complete, err := pausedDueTicks(events, clock, next, until, cadence, false)
				return complete && countFullLifecycleEvents(events, "platform.stage_timer") == 1, err
			}); err != nil {
				t.Fatalf("missing tick between %s and %s (continued %s): %v", next, until, nextHeld, err)
			}
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			assertFullLifecycleTimerCardinality(t, p.rpc, run, 1)
			pauseFullLifecycleRun(t, p.rpc, run)
			pausedControl(t, spec, p, "control", "pause", "--all")
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			pausedControl(t, spec, p, "control", "continue", "--all")
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPausedStartupPartialFeedBothStores(t *testing.T) {
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := filepath.Join(base, backend)
			config, env := clockReleaseConfig(t, root, backend)
			source := filepath.Join(root, "contracts")
			copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/serveapp/testdata/verify-run-jobflow-registry"), source)
			var rows strings.Builder
			for i := range 100 {
				fmt.Fprintf(&rows, "{\"slug\":\"item-%d\",\"name\":\"Item %d\",\"eng_roles\":8}\n", i, i)
			}
			writeReleaseFile(t, filepath.Join(root, "rows.jsonl"), rows.String())
			token := filepath.Join(root, "api-token")
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: root, Source: source, ConfigPath: config, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env}
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			start := func() *releaseServeProcess {
				t.Helper()
				p := startReleaseServe(t, spec)
				if err := p.waitReady(ctx); err != nil {
					t.Fatal(err)
				}
				return p
			}
			p := start()
			run := waitForFullLifecycleStandingRun(t, p.rpc, goldenServedBundleHash(t, p.rpc, "live"), "").RunID
			cmd := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "run", "start", "--connect", p.apiBase, "--api-token-file", token, "--run-id", run, "--data", "company.registered=rows.jsonl", "--no-follow")
			if cmd.err != nil {
				t.Fatalf("start feed: %v %s", cmd.err, cmd.output)
			}
			if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
				feed, err := readNumericFeed(ctx, p.rpc, run)
				return feed.Cursor > 0, err
			}); err != nil {
				t.Fatal(err)
			}
			if err := p.rpc.call(ctx, "runtime.pause", map[string]any{"idempotency_key": "pause-feed"}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			if err := p.killAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			held, err := readNumericFeed(ctx, p.rpc, run)
			if err != nil || held.Cursor == 0 || held.Owed == 0 || held.Status != "open" {
				t.Fatalf("no partial feed at paused startup: %+v %v", held, err)
			}
			pausedControl(t, spec, p, "control", "continue", "--all")
			after, err := readNumericFeed(ctx, p.rpc, run)
			if err != nil || after.Key != held.Key || after.Cursor != held.Cursor || after.Owed != held.Owed {
				t.Fatalf("feed advanced before restart: %+v -> %+v %v", held, after, err)
			}
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			p = start()
			if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
				feed, err := readNumericFeed(ctx, p.rpc, run)
				return feed.Key == held.Key && feed.Cursor == 100 && feed.Owed == 0 && feed.Status == "closed", err
			}); err != nil {
				t.Fatal(err)
			}
			events, err := listFullLifecycleEvents(ctx, p.rpc, run)
			if err != nil || countFullLifecycleEvents(events, "company.registered") != 100 {
				t.Fatalf("feed did not publish exactly 100 items: %v", err)
			}
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
		})
	}
}
