package releasee2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/genericschedule"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestPausedStartupBreakerDispatchBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
			defer cancel()
			var calls atomic.Int32
			allow := make(chan struct{})
			release := sync.OnceFunc(func() { close(allow) })
			model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if n == 1 {
					select {
					case <-allow:
					case <-r.Context().Done():
						return
					}
					w.WriteHeader(401)
					fmt.Fprint(w, `{"error":{"message":"provider refused","type":"invalid_request_error","code":"invalid_api_key"}}`)
					return
				}
				_ = llmapi.WriteReply(w, llmapi.OpenAICompatible, llmapi.Reply{ID: fmt.Sprint(n), Model: "fixture", Text: "reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1})
			}))
			t.Cleanup(model.Close)
			defer release()
			dir := filepath.Join(root, backend)
			store := goldenSQLiteStore(dir)
			if backend == "postgres" {
				store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
			}
			spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "paused-ingress", handedOffRestartCut{kill: true})
			fixture := filepath.Join(releaseE2ERepoRoot(t), "internal/serveapp/testdata/verify-run-jobflow-registry")
			copyReleaseTree(t, filepath.Join(fixture, "registry"), filepath.Join(spec.Source, "registry"))
			writeReleaseFile(t, filepath.Join(spec.Source, "schema.yaml"), `stages:
  pending:
    timers: [{after: 20s, advances_to: next}]
  next: {}
inputs: [task.requested, inbound.simple.raw, company.registered]
outputs: [inbound.simple.raw, proof.answered, poll.tick]
connect:
  - event: company.registered
    from: .
    to: registry
    resolution: select-or-create
schedules:
  poll: {every: 12s, emit: poll.tick}
`)
			writeReleaseFile(t, filepath.Join(spec.Source, "events.yaml"), "task.requested:\n  note: text\nproof.answered:\npoll.tick:\ncompany.registered:\n  _key: slug\n  slug: text\n  name: text\n  eng_roles: integer\n")
			writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "observer:\n  poll.tick:\n    emit: {event: proof.answered}\n")
			var rows strings.Builder
			for i := range 100 {
				fmt.Fprintf(&rows, "{\"slug\":\"item-%d\",\"name\":\"Item %d\",\"eng_roles\":8}\n", i, i)
			}
			writeReleaseFile(t, filepath.Join(dir, "rows.jsonl"), rows.String())
			start := func() *releaseServeProcess {
				t.Helper()
				p := startReleaseServe(t, spec)
				if err := p.waitReady(ctx); err != nil {
					t.Fatalf("start: %v %s", err, p.output.String())
				}
				return p
			}
			p := start()
			bundle := goldenServedBundleHash(t, p.rpc, "live")
			run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
			publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.requested", "trigger")
			await := func(f func() (bool, error)) {
				t.Helper()
				if err := pollReleaseCondition(ctx, 20*time.Millisecond, f); err != nil {
					t.Fatal(err)
				}
			}
			await(func() (bool, error) { return calls.Load() == 1, nil })
			cmd := runReleaseCommand(t, goldenStartupTimeout, dir, goldenProcessEnv(t, dir, "", 0), "", binary, "run", "start", "--connect", p.apiBase, "--api-token-file", spec.TokenFile, "--run-id", run, "--data", "company.registered=rows.jsonl", "--no-follow")
			if cmd.err != nil {
				t.Fatalf("feed: %v %s", cmd.err, cmd.output)
			}
			await(func() (bool, error) {
				feed, err := readNumericFeed(ctx, p.rpc, run)
				return feed.Cursor > 0 && feed.Owed > 0, err
			})
			release()
			await(func() (bool, error) {
				var h struct {
					Reason string `json:"ingress_pause_reason"`
				}
				err := p.rpc.call(ctx, "health.check", map[string]any{}, &h)
				return h.Reason == "authentication_intervention_required", err
			})
			cut := time.Now()
			first, err := readNumericFeed(ctx, p.rpc, run)
			if err != nil || first.Owed == 0 {
				t.Fatalf("feed not unfinished at 401: %+v %v", first, err)
			}
			clock := readPublicClockRun(t, p, run).ClockSchedules[0]
			next, err := time.Parse(time.RFC3339Nano, fmt.Sprint(clock["next_due_at"]))
			if err != nil {
				t.Fatal(err)
			}
			waiting := publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.requested", "held")
			delivery := requireRestartMessageParked(t, ctx, p, run, waiting)
			stage := func() joinedMemoryTimer {
				t.Helper()
				var diagnosis struct {
					Instances []joinedMemoryTimer `json:"instances"`
				}
				if err := p.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": run}, &diagnosis); err != nil {
					t.Fatal(err)
				}
				for _, instance := range diagnosis.Instances {
					if instance.FlowInstance == run {
						return instance
					}
				}
				t.Fatalf("no root instance %s in %+v", run, diagnosis.Instances)
				return joinedMemoryTimer{}
			}
			check := func(phase string) {
				t.Helper()
				feed, err := readNumericFeed(ctx, p.rpc, run)
				if err != nil {
					t.Fatal(err)
				}
				events, err := listFullLifecycleEvents(ctx, p.rpc, run)
				if err != nil {
					t.Fatal(err)
				}
				started, stored := 0, 0
				for _, event := range events {
					if event.EventName != "company.registered" && event.EventName != "poll.tick" && event.EventName != "platform.stage_timer" && event.EventID != waiting {
						continue
					}
					if !event.CreatedAt.Before(cut) {
						stored++
					}
					for _, d := range event.Deliveries {
						if d.StartedAt != nil && !d.StartedAt.Before(cut) {
							started++
						}
					}
				}
				current := stage()
				t.Logf("%s: stage timer events=%d stage=%+v", phase, countFullLifecycleEvents(events, "platform.stage_timer"), current)
				if current.Stage != "pending" {
					t.Errorf("%s: stage advanced before restart: %+v", phase, current)
				}
				if phase == "401" && countFullLifecycleEvents(events, "platform.stage_timer") != 0 {
					t.Fatal("timer fired before the 401 cut")
				}
				t.Logf("%s: cursor=%d owed=%d ticks=%d stored-after-cut=%d started-after-cut=%d calls=%d", phase, feed.Cursor, feed.Owed, countFullLifecycleEvents(events, "poll.tick"), stored, started, calls.Load())
				if started != 0 || calls.Load() != 1 {
					t.Errorf("%s: work reached nodes/agents", phase)
				}
				if requireRestartMessageParked(t, ctx, p, run, waiting) != delivery {
					t.Fatal("waiting message changed identity")
				}
			}
			check("401")
			time.Sleep(time.Until(next) + 300*time.Millisecond)
			check("due while paused")
			reply := pausedControl(t, spec, p, "control", "continue", "--all")
			if !strings.Contains(reply, "restart of Swarm") {
				t.Fatal(reply)
			}
			// The stage timer falls between the first and second poll ticks.
			const cadence = 12 * time.Second
			time.Sleep(time.Until(next.Add(cadence)) + 300*time.Millisecond)
			check("after continue")
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			until := time.Now()
			p = start()
			// The initial 401 was a different message, not a retry of the held one.
			requireRestartAgentAnswer(t, ctx, p, func(string) int { return int(calls.Load()) - 1 }, run, waiting, delivery, "held", 1)
			await(func() (bool, error) {
				events, err := listFullLifecycleEvents(ctx, p.rpc, run)
				if err != nil {
					return false, err
				}
				ticks, slugs := map[string]bool{}, map[string]bool{}
				for _, e := range events {
					if e.EventName != "company.registered" && e.EventName != "poll.tick" && e.EventID != waiting {
						continue
					}
					if len(e.Deliveries) != 1 || e.Deliveries[0].Status != "delivered" {
						continue
					}
					if e.Deliveries[0].RetryCount != 0 {
						return false, fmt.Errorf("repeat %s", e.EventID)
					}
					if e.EventName == "company.registered" {
						slug := fmt.Sprint(e.Payload["slug"])
						if slugs[slug] {
							return false, fmt.Errorf("duplicate %s", slug)
						}
						slugs[slug] = true
					}
					if e.EventName == "poll.tick" {
						ticks[e.EventID] = true
					}
				}
				for due := next; !due.After(until); due = due.Add(cadence) {
					if !ticks[genericschedule.OccurrenceEventID(fmt.Sprint(clock["activation_id"]), due)] {
						return false, nil
					}
				}
				if len(slugs) == 100 && calls.Load() == 2 && countFullLifecycleEvents(events, "platform.stage_timer") == 1 {
					for _, e := range events {
						if e.EventName == "platform.stage_timer" {
							t.Logf("stage timer: %s deliveries: %+v", e.EventID, e.Deliveries)
							current := stage()
							if current.Stage != "next" || current.Work.Timers != 1 {
								return false, fmt.Errorf("stage did not advance exactly once: %+v", current)
							}
							t.Logf("stage after restart: %+v", current)
						}
					}
					t.Logf("restart: %d distinct delivered rows, %d delivered ticks, %d calls", len(slugs), len(ticks), calls.Load())
					return true, nil
				}
				return false, nil
			})
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
		})
	}
}
