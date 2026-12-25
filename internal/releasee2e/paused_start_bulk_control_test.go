package releasee2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPausedStartupBulkControlBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, phase := range []string{"fork", "original", "rejected_key"} {
				t.Run(phase, func(t *testing.T) {
					proveBulkControlAfterSourceFork(t, root, binary, backend, phase)
				})
			}
		})
	}
}

func proveBulkControlAfterSourceFork(t *testing.T, root, binary, backend, phase string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	const oldKey, newKey = "restart-model-key", "replacement-model-key"
	var calls atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		wantKey := oldKey
		if phase == "rejected_key" {
			wantKey = newKey
		}
		if r.Header.Get("Authorization") != "Bearer "+wantKey {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"error":{"message":"provider refused","type":"invalid_request_error","code":"invalid_api_key"}}`)
			return
		}
		writePausedModelReply(w, n)
	}))
	defer model.Close()
	dir := filepath.Join(root, backend, phase)
	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "bulk-control", handedOffRestartCut{kill: true})
	originalFiles := spec.Source
	forkFiles := filepath.Join(dir, "changed", filepath.Base(originalFiles))
	copyReleaseTree(t, originalFiles, forkFiles)
	writeReleaseFile(t, filepath.Join(forkFiles, "prompts", "worker.md"), "Finish the test task using the changed prompt.\n")
	start := func(files string) *releaseServeProcess {
		t.Helper()
		spec.Source = files
		p := startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve: %v\n%s", err, p.output.String())
		}
		return p
	}
	stop := func(p *releaseServeProcess) {
		t.Helper()
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
	}
	p := start(forkFiles)
	forkBundle := goldenServedBundleHash(t, p.rpc, "live")
	stop(p)
	p = start(originalFiles)
	originalBundle := goldenServedBundleHash(t, p.rpc, "live")
	if originalBundle == forkBundle {
		t.Fatal("expected distinct files")
	}
	original := waitForFullLifecycleStandingRun(t, p.rpc, originalBundle, "").RunID
	if phase == "fork" {
		// One loaded source: retain the ordinary ingress pause and resume.
		pausedControl(t, spec, p, "control", "pause", "--all")
		requireBulkControlPauseReason(t, ctx, p, "operator_request")
		pausedControl(t, spec, p, "control", "continue", "--all")
		requireBulkControlPauseReason(t, ctx, p, "")
	}
	result := runReleaseCommand(t, 30*time.Second, dir, spec.Env, "", binary, "run", "fork", original, "--source", forkFiles,
		"--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
	_, suffix, found := strings.Cut(result.output, "fork_run_id=")
	forkID, _, _ := strings.Cut(suffix, " ")
	if result.err != nil || !found || forkID == "" || forkID == original {
		t.Fatalf("expected a new live fork: %v %s", result.err, result.output)
	}
	waitForFullLifecycleRunStatus(t, p.rpc, forkID, "live")
	if goldenServedBundleHash(t, p.rpc, "live") != forkBundle {
		t.Fatal("fork did not load the changed source")
	}
	waitForFullLifecycleRunStatus(t, p.rpc, original, "paused")
	peer, live, bundle := original, forkID, forkBundle
	if phase == "original" {
		pausedControl(t, spec, p, "control", "pause", forkID)
		pausedControl(t, spec, p, "control", "continue", original)
		waitForFullLifecycleRunStatus(t, p.rpc, original, "live")
		if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
			var state struct {
				Ready  bool `json:"ready"`
				Bundle struct {
					Hash string `json:"bundle_hash"`
				}
			}
			err := p.rpc.call(ctx, "health.check", map[string]any{}, &state)
			return state.Ready && state.Bundle.Hash == originalBundle, err
		}); err != nil {
			t.Fatalf("original runtime did not become ready: %v\n%s", err, p.output.String())
		}
		peer, live, bundle = forkID, original, originalBundle
	}
	if phase == "rejected_key" {
		publishRestartFixtureEvent(t, ctx, p, bundle, live, "task.requested", "key-rejected")
		requireBulkControlPauseReason(t, ctx, p, "authentication_intervention_required")
		result := runReleaseCommand(t, 30*time.Second, dir, spec.Env, newKey+"\n", binary, "--config", spec.ConfigPath, "secrets", "set", "OPENAI_COMPATIBLE_API_KEY", "--stdin")
		if result.err != nil {
			t.Fatalf("set replacement key: %v %s", result.err, result.output)
		}
	} else {
		pausedControl(t, spec, p, "control", "pause", "--all")
		requireBulkControlPauseReason(t, ctx, p, "operator_request")
	}
	waitForFullLifecycleRunStatus(t, p.rpc, live, "live")
	waitForFullLifecycleRunStatus(t, p.rpc, peer, "paused")
	priorCalls := calls.Load()
	waiting := publishRestartFixtureEvent(t, ctx, p, bundle, live, "task.requested", "waiting")
	delivery := requireRestartMessageParked(t, ctx, p, live, waiting)
	output := pausedControl(t, spec, p, "control", "continue", "--all")
	requireBulkControlPauseReason(t, ctx, p, "")
	if phase == "rejected_key" {
		if !strings.Contains(output, "Work continues after a restart of Swarm.") {
			t.Fatalf("continue did not explain restart: %q", output)
		}
		if requireRestartMessageParked(t, ctx, p, live, waiting) != delivery || calls.Load() != priorCalls {
			t.Fatal("waiting work changed before restart")
		}
		stop(p)
		p = start(forkFiles)
	}
	requireRestartAgentAnswer(t, ctx, p, func(string) int { return int(calls.Load() - priorCalls) }, live, waiting, delivery, "waiting", 1)
	waitForFullLifecycleRunStatus(t, p.rpc, live, "live")
	waitForFullLifecycleRunStatus(t, p.rpc, peer, "paused")
	stop(p)
}

func requireBulkControlPauseReason(t *testing.T, ctx context.Context, p *releaseServeProcess, reason string) {
	t.Helper()
	var status struct {
		Reason string `json:"ingress_pause_reason"`
	}
	if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		status.Reason = ""
		err := p.rpc.call(ctx, "health.check", map[string]any{}, &status)
		return status.Reason == reason, err
	}); err != nil {
		t.Fatalf("ingress pause reason = %q, want %q: %v\n%s", status.Reason, reason, err, p.output.String())
	}
}
