package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil"
)

const forkBeforeCommitMarker = "FORK_BEFORE_COMMIT_REVISION="

func TestSelectedForkPrecommitCrashChoosesNewCutBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			unsetStoreSelectorEnv(t)
			source := writeServedEventPublishFollowUpFixture(t)
			hash := servedEventPublishFixtureBundleHash(t, source)
			var config, store string
			if backend == servedparity.BackendDefaultSQLite {
				config = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, "sqlite", filepath.Join(t.TempDir(), "fork.db"), channelOnboardingHostWorkspaceFields())
			} else {
				dsn, _, _ := testutil.StartEmptyPostgres(t)
				config, store = writeChannelOnboardingPostgresRuntimeConfig(t, dsn), "postgres"
			}
			env := []string{"SWARM_TEST_FORK_CRASH_CONFIG=" + config, "SWARM_TEST_FORK_CRASH_SOURCE=" + source,
				"SWARM_TEST_FORK_CRASH_STORE=" + store, "TMPDIR=" + ownedMockLifecycleRoot(t)}
			first := startServedCrashProcess(t, "TestSelectedForkPrecommitServeProcessHelper", append(env[:len(env):len(env)], "SWARM_TEST_FORK_CRASH_BEFORE_COMMIT=1"))
			endpoint := first.endpoint(t) + "/v1/rpc"
			publish := func(endpoint, runID, key string) servedEventPublishRPCResult {
				t.Helper()
				params := map[string]any{"event_name": "item.received", "bundle_hash": hash, "payload": map[string]any{"item_id": key}, "idempotency_key": key}
				if runID != "" {
					params["run_id"] = runID
				}
				return requireServedEventPublishRPCResult(t, endpoint, params)
			}
			seed := publish(endpoint, "", "before-crash")
			params := map[string]any{"source_run_id": seed.RunID, "bundle_hash": hash, "idempotency_key": "fork-across-crash"}
			ctx, cancel := context.WithTimeout(t.Context(), serveRuntimeReadyTimeout)
			defer cancel()
			body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "precommit-crash", "method": "run.fork", "params": params})
			if err != nil {
				t.Fatal(err)
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+apiv1.DefaultLoopbackAPIToken)
			finished := make(chan error, 1)
			go func() {
				response, err := http.DefaultClient.Do(request)
				if response != nil {
					_ = response.Body.Close()
				}
				finished <- err
			}()
			before := awaitForkBeforeCommit(t, ctx, first, finished)
			requireOnlyPausedForkSource(t, endpoint, hash, seed.RunID)
			if err := first.kill(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-finished:
				if err == nil || ctx.Err() != nil {
					t.Fatalf("fork did not lose its uncommitted request to the killed process: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			second := startServedCrashProcess(t, "TestSelectedForkPrecommitServeProcessHelper", env)
			endpoint = second.endpoint(t) + "/v1/rpc"
			requireOnlyPausedForkSource(t, endpoint, hash, seed.RunID)
			// Advance the original's revision. Which run handles this publication
			// is deliberately not part of this proof.
			publish(endpoint, seed.RunID, "after-crash")
			var retry, repeat apiv1.RunForkExecutionResult
			requireServedJSONRPCResult(t, endpoint, "run.fork", params, &retry)
			if retry.ForkRunID == "" || retry.ForkRunID == seed.RunID || retry.ForkPointKind != string(runfork.RunForkPointStateRevision) || retry.ForkRevision <= before {
				t.Fatalf("same request did not choose a new cut after the crash: before=%d retry=%+v", before, retry)
			}
			requireServedJSONRPCResult(t, endpoint, "run.fork", params, &repeat)
			if repeat.ForkRunID != retry.ForkRunID || repeat.ForkPointKind != retry.ForkPointKind || repeat.ForkRevision != retry.ForkRevision {
				t.Fatalf("postcommit repeat changed the cut: retry=%+v repeat=%+v", retry, repeat)
			}
			t.Logf("no child at precommit revision %d; same-key retry chose revision %d; postcommit repeat kept it", before, retry.ForkRevision)
		})
	}
}

func awaitForkBeforeCommit(t *testing.T, ctx context.Context, process *channelOnboardingCrashServeProcess, finished <-chan error) int64 {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		output := process.output.String()
		if _, suffix, ok := strings.Cut(output, forkBeforeCommitMarker); ok {
			var revision int64
			if _, err := fmt.Sscanf(suffix, "%d", &revision); err != nil || revision <= 0 {
				t.Fatalf("invalid precommit revision: %d, %v", revision, err)
			}
			return revision
		}
		select {
		case err := <-finished:
			t.Fatalf("fork returned before reaching the precommit read: %v\n%s", err, output)
		case <-process.exited:
			t.Fatalf("server exited before the precommit read: %v\n%s", process.waitError(), output)
		case <-ctx.Done():
			t.Fatalf("no precommit cut before deadline: %v\n%s", ctx.Err(), output)
		case <-tick.C:
		}
	}
}

func requireOnlyPausedForkSource(t *testing.T, endpoint, hash, runID string) {
	t.Helper()
	var result struct {
		Runs []struct {
			RunID  string `json:"run_id"`
			Status string `json:"status"`
		} `json:"runs"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"bundle_hash": hash}, &result)
	if len(result.Runs) != 1 || result.Runs[0].RunID != runID || result.Runs[0].Status != "paused" {
		t.Fatalf("uncommitted fork must leave only its paused source: %+v", result.Runs)
	}
}

type forkBeforeCommitReader struct {
	runlifecycle.LiveRunReader
	runlifecycle.LandingRunReader
	runcontrol.Store
	plan  func(context.Context, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
	reads int
}

func (r *forkBeforeCommitReader) LoadRunLiveScope(ctx context.Context, runID string) (runlifecycle.LiveRunScope, error) {
	scope, err := r.LiveRunReader.LoadRunLiveScope(ctx, runID)
	r.reads++
	if err != nil || r.reads != 2 {
		return scope, err
	}
	// The live execution owner reads scope again after the join and refresh,
	// before native materialization. Hold that existing read without writing.
	plan, err := r.plan(ctx, runfork.RunForkPlanRequest{SourceRunID: runID})
	if err != nil {
		return scope, err
	}
	fmt.Fprintf(os.Stdout, "%s%d\n", forkBeforeCommitMarker, plan.ForkPoint.Revision)
	<-ctx.Done()
	return scope, ctx.Err()
}

func TestSelectedForkPrecommitServeProcessHelper(t *testing.T) {
	config := os.Getenv("SWARM_TEST_FORK_CRASH_CONFIG")
	if config == "" {
		t.Skip("subprocess helper")
	}
	if os.Getenv("SWARM_TEST_FORK_CRASH_BEFORE_COMMIT") == "1" {
		previous := buildSelectedAPICapabilities
		buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
			caps, err := previous(owner, req)
			if err != nil {
				return caps, err
			}
			family, available := owner.RunFork()
			executor, executable := caps.RunFork.(apiv1.SelectedContractRunForkExecutor)
			if !available || !executable {
				return caps, fmt.Errorf("precommit crash requires the selected fork owner and executor")
			}
			landing, hasLanding := executor.LiveRuns.(runlifecycle.LandingRunReader)
			control, hasControl := executor.LiveRuns.(runcontrol.Store)
			if !hasLanding || !hasControl {
				return caps, fmt.Errorf("precommit crash requires the ordinary live-run controls")
			}
			executor.LiveRuns = &forkBeforeCommitReader{LiveRunReader: executor.LiveRuns, LandingRunReader: landing, Store: control, plan: family.Plan}
			caps.RunFork = executor
			return caps, nil
		}
		t.Cleanup(func() { buildSelectedAPICapabilities = previous })
	}
	opts := cliapp.DefaultServeOptions()
	opts.ConfigPath = config
	opts = isolateDefaultServeProofDirectory(repoRootForTest(), opts)
	opts.SourceRoot = os.Getenv("SWARM_TEST_FORK_CRASH_SOURCE")
	opts.StoreMode = os.Getenv("SWARM_TEST_FORK_CRASH_STORE")
	opts.StoreModeSet = opts.StoreMode != ""
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = "host", true
	opts.APIListenAddr, opts.MCPListenAddr = "127.0.0.1:0", "127.0.0.1:0"
	opts.Verbose, opts.SelfCheck = true, true
	opts.Output, opts.ErrorOutput = os.Stdout, os.Stderr
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if code := runFrom(ctx, repoRootForTest(), opts); code != 0 {
		t.Fatalf("fork crash process exit=%d", code)
	}
}
