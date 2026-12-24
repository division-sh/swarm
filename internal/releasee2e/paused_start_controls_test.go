package releasee2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPausedStartupForkControlsBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, caseName := range []string{"history", "fresh_fork", "fresh_stop", "waiting", "breaker"} {
				t.Run(caseName, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
					defer cancel()
					dir := filepath.Join(root, backend, caseName)
					store := goldenSQLiteStore(dir)
					if backend == "postgres" {
						store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
					}
					model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(401)
						fmt.Fprint(w, `{"error":{"message":"provider refused","type":"invalid_request_error","code":"invalid_api_key"}}`)
					}))
					t.Cleanup(model.Close)
					spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "cli-test", handedOffRestartCut{kill: caseName == "breaker"})
					start := func() *releaseServeProcess {
						t.Helper()
						p := startReleaseServe(t, spec)
						if err := p.waitReady(ctx); err != nil {
							t.Fatalf("start: %v %s", err, p.output.String())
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
					bundle := goldenServedBundleHash(t, p.rpc, "live")
					source := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
					live := source
					history := caseName == "history" || caseName == "waiting" || caseName == "breaker"
					if history {
						var fork struct {
							ID string `json:"fork_run_id"`
						}
						// The initial fork includes a full handoff, unlike a read RPC.
						client := *p.rpc
						client.client = &http.Client{Timeout: 30 * time.Second}
						if err := client.call(ctx, "run.fork", map[string]any{"source_run_id": source, "idempotency_key": "initial"}, &fork); err != nil || fork.ID == "" {
							t.Fatalf("first fork: %+v %v", fork, err)
						}
						live = fork.ID
						waitForFullLifecycleRunStatus(t, p.rpc, source, "paused")
						waitForFullLifecycleRunStatus(t, p.rpc, live, "live")
					} else if caseName == "fresh_stop" {
						pauseFullLifecycleRun(t, p.rpc, source)
					}
					stop()
					p = start()
					if caseName == "breaker" {
						publishRestartFixtureEvent(t, ctx, p, bundle, live, "task.requested", "key-rejected")
						if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
							return strings.Contains(p.output.String(), "Swarm paused for agent worker"), nil
						}); err != nil {
							t.Fatal(err)
						}
					} else {
						pausedControl(t, spec, p, "control", "pause", "--all")
						stop()
						p = start()
					}
					snapshot := func() map[string]string {
						t.Helper()
						runs, err := listFullLifecycleRuns(ctx, p.rpc, bundle)
						if err != nil {
							t.Fatal(err)
						}
						state := map[string]string{}
						for _, run := range runs {
							state[run.RunID] = run.Status
						}
						return state
					}
					cli := func(phase string, args ...string) bool {
						t.Helper()
						before := snapshot()
						params := append(args, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
						result := runReleaseCommand(t, 30*time.Second, dir, spec.Env, "", binary, params...)
						after := snapshot()
						t.Logf("%s %s: err=%v output=%q", phase, args[1], result.err, result.output)
						if result.err != nil && !reflect.DeepEqual(before, after) {
							t.Errorf("refusal changed runs: %v -> %v", before, after)
						}
						if result.err != nil && history && caseName != "breaker" {
							want := "This server can't make the fork: Swarm was started while it was paused and has to be restarted first (if it is still paused, after swarm control continue --all). `swarm run list` shows the state of your runs.\n"
							if args[1] == "stop" {
								want = fmt.Sprintf("Run %s was not stopped: Swarm was started while it was paused. If it is still paused, run swarm control continue --all. Then restart Swarm. To keep this run from going on after the restart, first run swarm control pause %s.\n", args[2], args[2])
							}
							if result.output != want {
								t.Errorf("unexpected refusal: %q", result.output)
							}
						}
						return result.err == nil
					}
					fork := []string{"run", "fork", live, "--idempotency-key", "next-fork"}
					stopRun := []string{"control", "stop", source, "--idempotency-key", "stop-source"}
					if caseName == "history" {
						if cli("paused", fork...) || cli("paused", stopRun...) {
							t.Fatal("paused server accepted control")
						}
					}
					pausedControl(t, spec, p, "control", "continue", "--all")
					if caseName == "history" || caseName == "fresh_fork" || caseName == "breaker" {
						if cli("held", fork...) != (caseName != "history") {
							t.Errorf("unexpected fork result")
						}
					}
					if caseName == "history" || caseName == "fresh_stop" || caseName == "breaker" {
						if cli("held", stopRun...) != (caseName != "history") {
							t.Errorf("unexpected stop result")
						}
					}
					var waiting, delivery string
					if caseName == "waiting" {
						waiting = sendHandedOffRestartMessage(t, ctx, p, "cli-test", live, "waiting")
						delivery = requireRestartMessageParked(t, ctx, p, live, waiting)
						pausedControl(t, spec, p, "control", "pause", live)
						stopRun[2] = live
						if cli("held", stopRun...) {
							t.Fatal("held stop succeeded")
						}
					}
					stop()
					p = start()
					if caseName == "waiting" {
						if requireRestartMessageParked(t, ctx, p, live, waiting) != delivery {
							t.Fatal("replaced waiting work")
						}
						if !cli("restart", stopRun...) {
							t.Fatal("stop after restart")
						}
						waitForFullLifecycleRunStatus(t, p.rpc, live, "cancelled")
						events, err := listFullLifecycleEvents(ctx, p.rpc, live)
						if err != nil || countFullLifecycleEvents(events, "proof.answered") != 0 {
							t.Fatal("paused work executed")
						}
					}
					if caseName == "history" {
						if !cli("restart", fork...) {
							t.Error("fork after restart")
						}
						if !cli("restart", stopRun...) {
							t.Error("stop after restart")
						}
					} else {
						t.Logf("restart state: %s", fmt.Sprint(snapshot()))
					}
					stop()
				})
			}
		})
	}
}
