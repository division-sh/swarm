package releasee2e

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/testplanning"
	"github.com/division-sh/swarm/tests/support/testpostgres"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"gopkg.in/yaml.v3"
)

const (
	goldenAPIToken        = "golden-agent-release-e2e-token"
	goldenPostgresEnv     = "SWARM_TEST_POSTGRES_DSN"
	goldenPostgresPass    = "SWARM_GOLDEN_POSTGRES_PASSWORD"
	goldenProofProfileEnv = "SWARM_TEST_PROOF_PROFILE"
	goldenRunDeadline     = 90 * time.Second
	goldenBurstDeadline   = 150 * time.Second
	goldenStartupTimeout  = 60 * time.Second
	goldenBurstCandidateN = 10
	goldenBurstIterations = 2
	goldenBurstGOMAXPROCS = 2
)

var goldenSmokeCandidateIDs = []string{"alpha", "beta"}

type goldenWorkloadOptions struct {
	lifecycleBinary     string
	candidateIDs        []string
	processGOMAXPROCS   int
	runDeadline         time.Duration
	publicBoundaryProof bool
}

func TestGoldenAgentWorkloadSQLiteSmoke(t *testing.T) {
	if profile, continuous := goldenContinuousProofProfile(t); continuous {
		t.Skipf("N=%d burst proof supersedes the N=2 smoke in %s", goldenBurstCandidateN, profile)
	}
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildReleaseBinary(t, releaseRoot)
	runGoldenAgentWorkload(t, binaryPath, releaseRoot, goldenSQLiteStore(releaseRoot), false, goldenWorkloadOptions{
		lifecycleBinary: buildOwnedMockLifecycleBinary(t, releaseRoot),
		candidateIDs:    goldenSmokeCandidateIDs,
	})
}

func TestGoldenSQLitePossessionServeJourney(t *testing.T) {
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildReleaseBinary(t, releaseRoot)
	root := filepath.Join(releaseRoot, "sqlite-possession-serve")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("create release project: %v", err)
	}
	contracts := filepath.Join(root, "contracts")
	// L: exercise public live process ownership without claiming agent execution.
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "examples", "routing", "root-ingress"), contracts)
	writeReleaseFile(t, filepath.Join(root, "go.mod"), "module golden-sqlite-possession-e2e\n\ngo 1.23.0\n")
	store := goldenSQLiteStore(root)
	configPath := filepath.Join(root, "config", "swarm.yaml")
	// Verification must use the same ephemeral listener policy as serve.
	writeReleaseFile(t, configPath, goldenRuntimeConfig(store))
	devConfigPath := filepath.Join(root, ".swarm", "swarm.yaml")
	writeReleaseFile(t, devConfigPath, goldenRuntimeConfig(goldenStoreSelection{
		name: "sqlite", configYAML: "store:\n  backend: sqlite\n",
	}))
	tokenFile := filepath.Join(root, "api-token")
	writeReleaseFile(t, tokenFile, goldenAPIToken+"\n")
	env := goldenProcessEnv(t, root, "", 0)
	assertGoldenProcessHasNoExternalExecutables(t, env)
	// No final stage: the journey sends as many messages as another program takes to look.
	writeReleaseFile(t, filepath.Join(contracts, "schema.yaml"), "stages: []\ninputs: [item.received]\n")
	writeReleaseFile(t, filepath.Join(contracts, "nodes.yaml"), "item-handler:\n  item.received:\n    emit:\n      event: item.processed\n      fields: {item_id: payload.item_id}\nitem-observer:\n  item.processed: {}\n")

	// Fresh-store creation belongs to startup, never a read-only verifier.
	absent := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binaryPath,
		"verify", contracts, "--config", configPath, "--json")
	var incomplete struct {
		OK                bool   `json:"ok"`
		ValidationScope   string `json:"validation_scope"`
		AdmissionComplete bool   `json:"admission_complete"`
		LiveReadiness     string `json:"live_readiness"`
		Observations      []struct {
			CheckID      string    `json:"check_id"`
			Owner        string    `json:"owner"`
			Subject      string    `json:"subject"`
			Class        string    `json:"class"`
			Status       string    `json:"status"`
			Reason       string    `json:"reason"`
			StartedAt    time.Time `json:"started_at"`
			FinishedAt   time.Time `json:"finished_at"`
			Dependencies []string  `json:"dependencies"`
			FailureClass string    `json:"failure_class"`
			NotRunCause  *struct {
				Kind string `json:"kind"`
				Path string `json:"path"`
			} `json:"not_run_cause"`
		} `json:"observations"`
	}
	if err := json.Unmarshal([]byte(absent.output), &incomplete); absent.err != nil || err != nil || !incomplete.OK ||
		incomplete.ValidationScope != "deployment" || incomplete.AdmissionComplete || incomplete.LiveReadiness != "not_evaluated" {
		t.Fatalf("fresh-store default admission: command=%v decode=%v\n%s", absent.err, err, absent.output)
	}
	expected := map[string]bool{
		"selected_store_access": false, "selected_store_schema": false, "startup_process_possession": false,
		"pinned_source_admission": false, "retained_source_integrity": false, "startup_recovery_admission": false,
		"startup_process_generation": false, "pending_reset_admission": false, "retained_route_admission": false,
		"retained_channel_admission": false, "selected_fork_recovery_admission": false, "retained_actor_admission": false,
		"selected_fork_source_dependencies": false, "retained_actor_provider_dependencies": false,
	}
	for _, observation := range incomplete.Observations {
		if observation.Subject != "store:"+store.inspectionSQLitePath {
			continue
		}
		seen, known := expected[observation.CheckID]
		if !known || seen || observation.Class != "deployment" || observation.Status != "not_run" || observation.Reason == "" || observation.FailureClass != "" {
			t.Fatalf("invalid fresh-store observation: %+v", observation)
		}
		expected[observation.CheckID] = true
		if observation.CheckID == "selected_store_access" {
			if observation.NotRunCause == nil || observation.NotRunCause.Kind != "absent_sqlite_store" || observation.NotRunCause.Path != store.inspectionSQLitePath {
				t.Fatalf("fresh-store absence root: %+v", observation)
			}
		} else if observation.NotRunCause != nil || !reflect.DeepEqual(observation.Dependencies, []string{"selected_store_access"}) {
			t.Fatalf("fresh-store dependent: %+v", observation)
		}
	}
	for id, seen := range expected {
		if !seen {
			t.Fatalf("missing fresh-store observation %s", id)
		}
	}
	for _, path := range []string{store.inspectionSQLitePath, store.inspectionSQLitePath + ".possession"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("default verify created fresh store state %s: %v", path, err)
		}
	}

	verify := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binaryPath,
		"verify", contracts, "--config", configPath, "--portable", "--json")
	if verify.err != nil {
		t.Fatalf("release verify failed: %v\n%s", verify.err, verify.output)
	}
	var verifyResult struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(verify.output)), &verifyResult); err != nil || !verifyResult.OK {
		t.Fatalf("release verify result: err=%v output=%s", err, verify.output)
	}

	for _, test := range []struct {
		name           string
		dev            bool
		configPath     string
		possessionPath string
	}{
		{name: "non-dev", configPath: configPath, possessionPath: filepath.Join(root, "runtime.db.possession")},
		{name: "dev", dev: true, possessionPath: filepath.Join(contracts, ".swarm", "stores", "dev-scratch.db.possession")},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec := releaseProcessSpec{
				BinaryPath: binaryPath,
				WorkingDir: root,
				ConfigPath: test.configPath,
				Source:     contracts,
				Store:      store.name,
				Dev:        test.dev,
				APIPort:    0,
				TokenFile:  tokenFile,
				Token:      goldenAPIToken,
				Env:        env,
			}
			readyCtx, cancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
			if !test.dev {
				spec.APIPort = freeReleaseTCPPort(t)
				go askHealthDuringStart(readyCtx, spec.APIPort)
			}
			process := startReleaseServe(t, spec)
			err := process.waitReady(readyCtx)
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			hash := goldenServedBundleHash(t, process.rpc, "live")
			if !test.dev {
				process = proveOutsideLooksKeepSQLiteWork(t, process, spec, hash, store.inspectionSQLitePath)
			}
			if info, err := os.Stat(test.possessionPath); err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
				t.Fatalf("serve possession coordinate %s: info=%v err=%v", test.possessionPath, info, err)
			}
			if err := process.stopAndWait(5 * time.Second); err != nil {
				t.Fatalf("clean serve teardown: %v\n%s", err, process.output.String())
			}
			if info, err := os.Stat(test.possessionPath); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("persistent possession coordinate after teardown %s: info=%v err=%v", test.possessionPath, info, err)
			}
			if !test.dev {
				assertReleaseDeploymentAdmission(t, runReleaseCommand(t, goldenStartupTimeout, root, env, "", binaryPath,
					"verify", contracts, "--config", configPath, "--json"))
			}
		})
	}
}

func TestGoldenAgentWorkloadRestartAndForcedKillOnBothBackends(t *testing.T) {
	if profile, _ := goldenContinuousProofProfile(t); profile == testplanning.ProfileCore {
		t.Skipf("forced-restart proof requires lifecycle/full, not %s", profile)
	}
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildReleaseBinary(t, releaseRoot)
	lifecycleBinary := buildOwnedMockLifecycleBinary(t, releaseRoot)
	t.Run("sqlite", func(t *testing.T) {
		root := filepath.Join(releaseRoot, "sqlite-restart")
		runGoldenAgentWorkload(t, binaryPath, root, goldenSQLiteStore(root), true, goldenWorkloadOptions{
			lifecycleBinary: lifecycleBinary,
			candidateIDs:    goldenSmokeCandidateIDs,
		})
	})
	t.Run("postgres", func(t *testing.T) {
		dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
		if dsn == "" {
			t.Skipf("%s is required for the supported host-PostgreSQL proof", goldenPostgresEnv)
		}
		root := filepath.Join(releaseRoot, "postgres-restart")
		runGoldenAgentWorkload(t, binaryPath, root, goldenPostgresStore(t, dsn), true, goldenWorkloadOptions{
			lifecycleBinary: lifecycleBinary,
			candidateIDs:    goldenSmokeCandidateIDs,
		})
	})
}

func TestGoldenAgentWorkloadBurstConcurrencyOnBothBackendsIteration1(t *testing.T) {
	runGoldenAgentWorkloadBurstIteration(t, 1)
}

func TestGoldenAgentWorkloadBurstConcurrencyOnBothBackendsIteration2(t *testing.T) {
	runGoldenAgentWorkloadBurstIteration(t, 2)
}

func runGoldenAgentWorkloadBurstIteration(t *testing.T, iteration int) {
	t.Helper()
	if iteration < 1 || iteration > goldenBurstIterations {
		t.Fatalf("invalid burst iteration %d", iteration)
	}
	profile, continuous := goldenContinuousProofProfile(t)
	if !continuous {
		t.Skipf("burst proof requires full profile, got %q", profile)
	}
	dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
	if dsn == "" {
		t.Fatalf("%s is required for the supported host-PostgreSQL proof", goldenPostgresEnv)
	}
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildRaceReleaseBinary(t, releaseRoot)
	options := goldenWorkloadOptions{
		lifecycleBinary:   buildOwnedMockLifecycleBinary(t, releaseRoot, "-race"),
		candidateIDs:      goldenBurstCandidateIDs(),
		processGOMAXPROCS: goldenBurstGOMAXPROCS,
		runDeadline:       goldenBurstDeadline,
	}
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		root := filepath.Join(releaseRoot, fmt.Sprintf("burst-%d-sqlite", iteration))
		runGoldenAgentWorkload(t, binaryPath, root, goldenSQLiteStore(root), false, options)
	})
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		root := filepath.Join(releaseRoot, fmt.Sprintf("burst-%d-postgres", iteration))
		runGoldenAgentWorkload(t, binaryPath, root, goldenPostgresStore(t, dsn), false, options)
	})
}

func goldenBurstCandidateIDs() []string {
	ids := make([]string, goldenBurstCandidateN)
	for index := range ids {
		ids[index] = fmt.Sprintf("candidate-%02d", index+1)
	}
	return ids
}

func goldenContinuousProofProfile(t *testing.T) (string, bool) {
	t.Helper()
	profile := strings.TrimSpace(os.Getenv(goldenProofProfileEnv))
	switch profile {
	case "":
		return "", false
	case testplanning.ProfileCore, testplanning.ProfileLifecycle:
		return profile, false
	case testplanning.ProfileFull:
		return profile, true
	default:
		t.Fatalf("%s has unsupported value %q", goldenProofProfileEnv, profile)
		return profile, false
	}
}

func goldenLifecycleProofProfile(t *testing.T) (string, bool) {
	profile, _ := goldenContinuousProofProfile(t)
	return profile, testplanning.TierRank(profile) >= testplanning.TierRank(testplanning.ProfileLifecycle)
}

func TestGoldenAgentWorkloadSQLiteDevScratchRestartStartsFreshEpoch(t *testing.T) {
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildReleaseBinary(t, releaseRoot)
	lifecycleBinary := buildOwnedMockLifecycleBinary(t, releaseRoot)
	root := filepath.Join(releaseRoot, "sqlite-dev-restart")
	store := goldenStoreSelection{name: "sqlite", configYAML: "store:\n  backend: sqlite\n"}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("create release project: %v", err)
	}
	contracts := filepath.Join(root, "contracts")
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal", "releasee2e", "testdata", "golden_agent_workload"), contracts)
	writeReleaseFile(t, filepath.Join(root, "go.mod"), "module golden-agent-release-e2e\n\ngo 1.23.0\n")
	configPath := filepath.Join(root, "swarm.yaml")
	writeReleaseFile(t, configPath, goldenRuntimeConfig(store))
	tokenFile := filepath.Join(root, "api-token")
	writeReleaseFile(t, tokenFile, goldenAPIToken+"\n")
	env := goldenProcessEnv(t, root, "", 0)
	assertGoldenProcessHasNoExternalExecutables(t, env)

	apiPort := 0
	start := func(dev bool, env []string) *releaseServeProcess {
		return startReleaseServe(t, releaseProcessSpec{
			BinaryPath:                  binaryPath,
			InternalMockLifecycleBinary: lifecycleBinary,
			WorkingDir:                  root,
			ConfigPath:                  configPath,
			Source:                      contracts,
			Store:                       store.name,
			Dev:                         dev,
			APIPort:                     apiPort,
			TokenFile:                   tokenFile,
			Token:                       goldenAPIToken,
			Env:                         env,
		})
	}

	replyGate := startGoldenCrashReplyGate(t)
	defer replyGate.cleanup(t)
	process := start(true, replyGate.childEnv(env))
	readyCtx, readyCancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
	if err := process.waitReady(readyCtx); err != nil {
		readyCancel()
		t.Fatal(err)
	}
	readyCancel()
	bundleHash := goldenServedBundleHash(t, process.rpc, "mock_only")
	runID := goldenPublishIngress(t, process.rpc, bundleHash, goldenSmokeCandidateIDs)
	store.inspectionSQLitePath = filepath.Join(contracts, ".swarm", "stores", "dev-scratch.db")
	waitForGoldenCrashCheckpoint(t, process, store, runID, goldenSmokeCandidateIDs, goldenRunDeadline, replyGate.ready)
	if err := replyGate.killAndJoin(process); err != nil {
		t.Fatalf("force-kill dev release serve: %v\n%s", err, process.output.String())
	}
	restarted := start(true, env)
	restartCtx, restartCancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
	err := restarted.waitReady(restartCtx)
	restartCancel()
	if err != nil {
		t.Fatalf("restart fresh dev scratch epoch: %v", err)
	}
	if restartedHash := goldenServedBundleHash(t, restarted.rpc, "mock_only"); restartedHash != bundleHash {
		t.Fatalf("restarted bundle hash = %q, want unchanged persisted source %q", restartedHash, bundleHash)
	}
	missingCtx, missingCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer missingCancel()
	var predecessor any
	if err := restarted.rpc.call(missingCtx, "run.get", map[string]any{"run_id": runID}, &predecessor); err == nil || !strings.Contains(err.Error(), "RUN_NOT_FOUND") {
		t.Fatalf("predecessor run readback error = %v, want fresh-epoch RUN_NOT_FOUND", err)
	}
}

func TestGoldenInvocationRootDevReadiness(t *testing.T) {
	releaseRoot := goldenReleaseRoot(t)
	binaryPath := buildReleaseBinary(t, releaseRoot)
	checkoutRoot := filepath.Join(releaseRoot, "go-checkout")
	writeReleaseFile(t, filepath.Join(checkoutRoot, "go.mod"), "module hostile-ancestor\n\ngo 1.23.0\n")
	writeReleaseFile(t, filepath.Join(checkoutRoot, ".swarm", "swarm.yaml"), "store:\n  backend: postgres\n")

	for _, test := range []struct {
		name string
		root string
	}{
		{name: "outside-go-checkout", root: filepath.Join(releaseRoot, "yaml-only-project")},
		{name: "inside-go-checkout", root: filepath.Join(checkoutRoot, "yaml-project")},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := os.MkdirAll(test.root, 0o755); err != nil {
				t.Fatal(err)
			}
			copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "examples", "routing", "root-ingress"), filepath.Join(test.root, "contracts"))
			writeReleaseFile(t, filepath.Join(test.root, ".swarm", "swarm.yaml"), goldenRuntimeConfig(goldenStoreSelection{name: "sqlite", configYAML: "store:\n  backend: sqlite\n"}))
			writeReleaseFile(t, filepath.Join(test.root, "api-token"), goldenAPIToken+"\n")
			env := goldenProcessEnv(t, test.root, "", 0)
			assertGoldenProcessHasNoExternalExecutables(t, env)

			contracts := filepath.Join(test.root, "contracts")
			verify := runReleaseCommand(t, goldenStartupTimeout, test.root, env, "", binaryPath, "verify", contracts, "--portable", "--json")
			if verify.err != nil {
				t.Fatalf("relative invocation-root verify failed: %v\n%s", verify.err, verify.output)
			}
			var verifyResult struct {
				OK bool `json:"ok"`
			}
			if err := json.Unmarshal([]byte(strings.TrimSpace(verify.output)), &verifyResult); err != nil || !verifyResult.OK {
				t.Fatalf("relative invocation-root verify result: err=%v output=%s", err, verify.output)
			}

			process := startReleaseServe(t, releaseProcessSpec{
				BinaryPath: binaryPath,
				WorkingDir: test.root,
				Source:     contracts,
				Dev:        true,
				APIPort:    0,
				TokenFile:  "api-token",
				Token:      goldenAPIToken,
				Env:        env,
			})
			readyCtx, cancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
			if err := process.waitReady(readyCtx); err != nil {
				cancel()
				t.Fatal(err)
			}
			cancel()
			goldenServedBundleHash(t, process.rpc, "live")
			scratchPath := filepath.Join(contracts, ".swarm", "stores", "dev-scratch.db")
			if info, err := os.Stat(scratchPath); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("canonical dev scratch store %s: info=%v err=%v", scratchPath, info, err)
			}
			if err := process.stopAndWait(5 * time.Second); err != nil {
				t.Fatalf("clean dev serve teardown: %v\n%s", err, process.output.String())
			}
		})
	}

	t.Run("borrowed-project-boundary", func(t *testing.T) {
		invocationRoot := filepath.Join(releaseRoot, "borrowed-invocation")
		projectRoot := filepath.Join(releaseRoot, "borrowed-project")
		for _, root := range []string{invocationRoot, projectRoot} {
			if err := os.MkdirAll(root, 0o755); err != nil {
				t.Fatal(err)
			}
			writeReleaseFile(t, filepath.Join(root, ".swarm", "swarm.yaml"), goldenRuntimeConfig(goldenStoreSelection{name: "sqlite", configYAML: "store:\n  backend: sqlite\n"}))
			writeReleaseFile(t, filepath.Join(root, "api-token"), goldenAPIToken+"\n")
		}
		contracts := filepath.Join(projectRoot, "contracts")
		copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "examples", "routing", "root-ingress"), contracts)
		invocationEnv := goldenProcessEnv(t, invocationRoot, "", 0)
		assertGoldenProcessHasNoExternalExecutables(t, invocationEnv)

		refused := runReleaseCommand(t, goldenStartupTimeout, invocationRoot, invocationEnv, "", binaryPath,
			"serve", contracts, "--dev",
			"--backend", "claude_cli", "--workspace-backend", "host",
			"--api-listen-addr", "127.0.0.1:0",
			"--mcp-listen-addr", "127.0.0.1:0",
			"--api-token-file", "api-token", "--shutdown-grace", "2s", "--no-color")
		if refused.err == nil || !strings.Contains(refused.output, "run from the contracts-owning project root") {
			t.Fatalf("borrowed dev refusal: err=%v output=%s", refused.err, refused.output)
		}
		for _, path := range []string{
			filepath.Join(invocationRoot, ".swarm", "stores"),
			filepath.Join(projectRoot, ".swarm", "stores"),
		} {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("borrowed dev refusal mutated %s: %v", path, err)
			}
		}

		borrowed := startReleaseServe(t, releaseProcessSpec{
			BinaryPath: binaryPath,
			WorkingDir: invocationRoot,
			Source:     contracts,
			APIPort:    0,
			TokenFile:  "api-token",
			Token:      goldenAPIToken,
			Env:        invocationEnv,
		})
		borrowedCtx, borrowedCancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
		if err := borrowed.waitReady(borrowedCtx); err != nil {
			borrowedCancel()
			t.Fatal(err)
		}
		borrowedCancel()
		goldenServedBundleHash(t, borrowed.rpc, "live")
		if err := borrowed.stopAndWait(5 * time.Second); err != nil {
			t.Fatalf("borrowed non-dev teardown: %v\n%s", err, borrowed.output.String())
		}
		if _, err := os.Stat(filepath.Join(projectRoot, ".swarm", "stores")); !os.IsNotExist(err) {
			t.Fatalf("borrowed non-dev wrote selected-project state: %v", err)
		}

		projectEnv := goldenProcessEnv(t, projectRoot, "", 0)
		local := startReleaseServe(t, releaseProcessSpec{
			BinaryPath: binaryPath,
			WorkingDir: projectRoot,
			Source:     contracts,
			Dev:        true,
			APIPort:    0,
			TokenFile:  "api-token",
			Token:      goldenAPIToken,
			Env:        projectEnv,
		})
		localCtx, localCancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
		if err := local.waitReady(localCtx); err != nil {
			localCancel()
			t.Fatal(err)
		}
		localCancel()
		goldenServedBundleHash(t, local.rpc, "live")
		if err := local.stopAndWait(5 * time.Second); err != nil {
			t.Fatalf("remediated local dev teardown: %v\n%s", err, local.output.String())
		}
		if _, err := os.Stat(filepath.Join(contracts, ".swarm", "stores", "dev-scratch.db")); err != nil {
			t.Fatalf("remediated local dev scratch store: %v", err)
		}
	})
}

type goldenStoreSelection struct {
	name                  string
	configYAML            string
	passwordEnv           string
	diagnosticDB          *sql.DB
	inspectionConnector   *pq.Connector
	inspectionSQLitePath  string
	inspectionPostgresDSN string
}

func (s goldenStoreSelection) endRetainedProcessSession(ctx context.Context) error {
	return testutil.EndRetainedProcessSession(ctx, s.inspectionConnector)
}

func goldenReleaseRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatalf("resolve release root: %v", err)
	}
	// Later process cleanups join children before this restores removal permission
	// on their intentionally sealed projections. WalkDir never follows symlinks.
	t.Cleanup(func() {
		if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return os.Chmod(path, 0o700)
			}
			return nil
		}); err != nil {
			t.Errorf("release retained proof directories: %v", err)
		}
	})
	return root
}

func TestGoldenReleaseRootJoinsBeforeUnsealingOwnedDirectories(t *testing.T) {
	external := filepath.Join(t.TempDir(), "external")
	if err := os.Mkdir(external, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(external, 0o700); err != nil {
			t.Error(err)
		}
	})
	var root string
	t.Run("owned", func(t *testing.T) {
		root = goldenReleaseRoot(t)
		projection := filepath.Join(root, ".lifecycle-data-projections", "actor")
		if err := os.MkdirAll(projection, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(projection, "access.v1.json"), []byte("{}"), 0o444); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(external, filepath.Join(projection, "outside")); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(projection, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if info, err := os.Stat(projection); err != nil || info.Mode().Perm() != 0o555 {
				t.Errorf("projection unsealed before child cleanup: info=%v err=%v", info, err)
			}
		})
	})
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("owned release root survived cleanup: %v", err)
	}
	if info, err := os.Stat(external); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("cleanup changed unrelated symlink target: info=%v err=%v", info, err)
	}
}

func goldenSQLiteStore(root string) goldenStoreSelection {
	path := filepath.Join(root, "runtime.db")
	return goldenStoreSelection{
		name:                 "sqlite",
		inspectionSQLitePath: path,
		configYAML: "store:\n" +
			"  backend: sqlite\n" +
			"  sqlite:\n" +
			"    path: " + strconv.Quote(path) + "\n",
	}
}

func goldenPostgresStore(t *testing.T, dsn string) goldenStoreSelection {
	t.Helper()
	config, err := pq.NewConfig(strings.TrimSpace(dsn))
	if err != nil {
		t.Fatalf("parse %s: %v", goldenPostgresEnv, err)
	}
	if len(config.Multi) != 0 || strings.TrimSpace(config.Host) == "" || config.Port == 0 ||
		strings.TrimSpace(config.User) == "" || config.Password == "" {
		t.Fatalf("%s must name one TCP host, port, user, and password", goldenPostgresEnv)
	}
	sslMode := strings.TrimSpace(string(config.SSLMode))
	if sslMode == "" {
		sslMode = "require"
	}
	databaseName := goldenDatabaseName(t)
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("open host PostgreSQL: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := admin.PingContext(ctx); err != nil {
		_ = admin.Close()
		t.Fatalf("connect to host PostgreSQL: %v", err)
	}
	if err := testpostgres.ValidateServerCapacity(ctx, admin); err != nil {
		_ = admin.Close()
		t.Fatalf("admit host PostgreSQL: %v", err)
	}
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+pq.QuoteIdentifier(databaseName)); err != nil {
		_ = admin.Close()
		t.Fatalf("create isolated PostgreSQL database %s: %v", databaseName, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = admin.ExecContext(cleanupCtx, "DROP DATABASE IF EXISTS "+pq.QuoteIdentifier(databaseName)+" WITH (FORCE)")
		_ = admin.Close()
	})
	config.Database = databaseName
	inspectionDSN := strings.TrimSpace(dsn)
	if strings.HasPrefix(inspectionDSN, "postgres://") || strings.HasPrefix(inspectionDSN, "postgresql://") {
		location, err := url.Parse(inspectionDSN)
		if err != nil {
			t.Fatal(err)
		}
		query := location.Query()
		query.Set("dbname", databaseName)
		location.RawQuery = query.Encode()
		inspectionDSN = location.String()
	} else {
		inspectionDSN += " dbname=" + databaseName
	}
	connector, err := pq.NewConnectorConfig(config)
	if err != nil {
		t.Fatalf("configure isolated PostgreSQL diagnostic connection: %v", err)
	}
	diagnosticDB := sql.OpenDB(connector)
	if err := diagnosticDB.PingContext(ctx); err != nil {
		_ = diagnosticDB.Close()
		t.Fatalf("connect to isolated PostgreSQL database %s: %v", databaseName, err)
	}
	t.Cleanup(func() { _ = diagnosticDB.Close() })
	configYAML := fmt.Sprintf(`store:
  backend: postgres
database:
  host: %s
  port: %d
  name: %s
  user: %s
  password_env: %s
  sslmode: %s
  pool_size: 5
`, strconv.Quote(config.Host), config.Port, strconv.Quote(databaseName), strconv.Quote(config.User), goldenPostgresPass, strconv.Quote(sslMode))
	return goldenStoreSelection{name: "postgres", configYAML: configYAML, passwordEnv: config.Password, diagnosticDB: diagnosticDB, inspectionConnector: connector, inspectionPostgresDSN: inspectionDSN}
}

func goldenDatabaseName(t *testing.T) string {
	t.Helper()
	random := make([]byte, 6)
	if _, err := rand.Read(random); err != nil {
		t.Fatalf("generate PostgreSQL database suffix: %v", err)
	}
	return fmt.Sprintf("swarm_golden_%d_%s", os.Getpid(), hex.EncodeToString(random))
}

func runGoldenAgentWorkload(t *testing.T, binaryPath, root string, store goldenStoreSelection, restart bool, options goldenWorkloadOptions) {
	t.Helper()
	if options.lifecycleBinary == "" {
		t.Fatal("retained mock workload requires its internal compiled lifecycle binary")
	}
	t.Log("proof_surface=H; exact mock workload/restart proof, not public serve/test")
	const (
		configOperand    = "swarm.yaml"
		contractsOperand = "contracts"
		tokenOperand     = "api-token"
	)
	if len(options.candidateIDs) < 2 {
		t.Fatalf("golden workload requires at least two candidates, got %v", options.candidateIDs)
	}
	runDeadline := options.runDeadline
	if runDeadline == 0 {
		runDeadline = goldenRunDeadline
	}
	if runDeadline < 0 {
		t.Fatalf("golden workload run deadline = %s, want a positive duration", runDeadline)
	}
	assertGoldenFixtureHasSingleMockOwner(t)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("create golden workload root: %v", err)
	}
	// This ancestor module is an adversarial canary: the authored child project has no Go-module authority.
	writeReleaseFile(t, filepath.Join(root, "go.mod"), "module golden-hostile-ancestor\n\ngo 1.23.0\n")
	projectRoot := filepath.Join(root, "yaml-project")
	if err := os.MkdirAll(projectRoot, 0o755); err != nil {
		t.Fatalf("create YAML-only release project: %v", err)
	}
	contracts := filepath.Join(projectRoot, contractsOperand)
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal", "releasee2e", "testdata", "golden_agent_workload"), contracts)
	configPath := filepath.Join(projectRoot, configOperand)
	writeReleaseFile(t, configPath, goldenRuntimeConfig(store))
	tokenFile := filepath.Join(projectRoot, tokenOperand)
	writeReleaseFile(t, tokenFile, goldenAPIToken+"\n")
	env := goldenProcessEnv(t, root, store.passwordEnv, options.processGOMAXPROCS)
	assertGoldenProcessHasNoExternalExecutables(t, env)
	verify := runReleaseCommand(t, goldenStartupTimeout, projectRoot, env, "", binaryPath, "verify", contractsOperand, "--config", configOperand, "--portable", "--json")
	if verify.err != nil {
		t.Fatalf("golden release verify failed: %v\n%s", verify.err, verify.output)
	}
	var verifyResult struct {
		OK bool `json:"ok"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(verify.output)), &verifyResult); err != nil || !verifyResult.OK {
		t.Fatalf("golden release verify result is not canonical success: err=%v output=%s", err, verify.output)
	}
	apiPort := 0
	start := func(env []string) *releaseServeProcess {
		process := startReleaseServe(t, releaseProcessSpec{
			BinaryPath:                  binaryPath,
			InternalMockLifecycleBinary: options.lifecycleBinary,
			WorkingDir:                  projectRoot,
			ConfigPath:                  configOperand,
			Source:                      contractsOperand,
			Store:                       store.name,
			APIPort:                     apiPort,
			TokenFile:                   tokenOperand,
			Token:                       goldenAPIToken,
			Env:                         env,
		})
		ctx, cancel := context.WithTimeout(context.Background(), goldenStartupTimeout)
		defer cancel()
		if err := process.waitReady(ctx); err != nil {
			t.Fatal(err)
		}
		return process
	}
	firstEnv := env
	var replyGate *goldenCrashReplyGate
	if restart {
		replyGate = startGoldenCrashReplyGate(t)
		defer replyGate.cleanup(t)
		firstEnv = replyGate.childEnv(env)
	}
	process := start(firstEnv)
	bundleHash := goldenServedBundleHash(t, process.rpc, "mock_only")
	if options.publicBoundaryProof {
		assertSelectedRootRejectsPrivatePublication(t, process, bundleHash, binaryPath, projectRoot, configOperand, tokenOperand, env,
			map[string]any{"candidate_id": "must-not-create"}, "candidate.requested", "candidate/candidate.requested", "scout/scout.requested")
	}
	runID := goldenPublishIngress(t, process.rpc, bundleHash, options.candidateIDs)
	var preRestartRuntimeLog *goldenRuntimeLog
	var replayed map[string]goldenEvent
	completionBudget := runDeadline
	if restart {
		log := waitForGoldenCrashCheckpoint(t, process, store, runID, options.candidateIDs, runDeadline, replyGate.ready)
		preRestartRuntimeLog = &log
		if err := replyGate.killAndJoin(process); err != nil {
			t.Fatalf("force-kill release serve: %v\n%s", err, process.output.String())
		}
		process = start(env)
		recoveryStarted := time.Now()
		replayed = replayGoldenInterruptedTurns(t, process, store, runID, runDeadline, binaryPath, projectRoot, env)
		completionBudget -= time.Since(recoveryStarted)
	}
	waitForGoldenTerminalRun(t, process, store, runID, completionBudget, len(replayed))
	assertGoldenPublicProof(t, process.rpc, runID, restart, options.candidateIDs, preRestartRuntimeLog, []string{runID}, replayed)
	assertGoldenRunHasNoDrift(t, binaryPath, projectRoot, contractsOperand, configOperand, env, runID)
	if options.publicBoundaryProof {
		assertSelectedRootConnectedReadbacks(t, process, runID, binaryPath, projectRoot, configOperand, tokenOperand, env)
	}
}

func assertGoldenRunHasNoDrift(t *testing.T, binaryPath, projectRoot, contracts, configPath string, env []string, runID string) {
	t.Helper()
	for _, jsonOutput := range []bool{false, true} {
		args := []string{"verify", contracts, "--config", configPath, "--run", runID}
		if jsonOutput {
			args = append(args, "--json")
		}
		result := runReleaseCommand(t, goldenStartupTimeout, projectRoot, env, "", binaryPath, args...)
		if result.err != nil {
			t.Fatalf("compiled verify --run failed (json=%t): %v\n%s", jsonOutput, result.err, result.output)
		}
		if !jsonOutput {
			if !strings.Contains(result.output, "entities checked, no drift") {
				t.Fatalf("compiled text verify did not prove no drift: %s", result.output)
			}
			continue
		}
		var report struct {
			OK              bool              `json:"ok"`
			Status          string            `json:"status"`
			RunID           string            `json:"run_id"`
			EntitiesChecked int               `json:"entities_checked"`
			Rows            []json.RawMessage `json:"rows"`
			Errors          []json.RawMessage `json:"errors"`
		}
		if err := json.Unmarshal([]byte(strings.TrimSpace(result.output)), &report); err != nil || !report.OK ||
			report.Status != "passed" || report.RunID != runID || report.EntitiesChecked == 0 || len(report.Rows) != 0 || len(report.Errors) != 0 {
			t.Fatalf("compiled JSON verify did not prove exact-run no drift: err=%v output=%s", err, result.output)
		}
	}
}

func assertGoldenFixtureHasSingleMockOwner(t *testing.T) {
	t.Helper()
	root := filepath.Join(releaseE2ERepoRoot(t), "internal", "releasee2e", "testdata", "golden_agent_workload")
	path := filepath.Join(root, "candidate", "agents.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden child agent declaration: %v", err)
	}
	var agents map[string]map[string]any
	if err := yaml.Unmarshal(raw, &agents); err != nil {
		t.Fatalf("decode golden child agent declaration: %v", err)
	}
	child, ok := agents["candidate-worker"]
	if len(agents) != 1 || !ok {
		t.Fatalf("golden child agents = %#v, want one canonical candidate-worker map key", agents)
	}
	if _, redundant := child["id"]; redundant {
		t.Fatal("golden child agent must not carry a redundant id; #2169 owns logical-key materialization")
	}
	for _, relativePath := range []string{
		filepath.Join("candidate", "mocks", "candidate.py"),
		filepath.Join("scout", "mocks", "scout.py"),
	} {
		info, err := os.Stat(filepath.Join(root, relativePath))
		if err != nil || !info.Mode().IsRegular() {
			t.Fatalf("golden flow-owned mock %s is not one regular file: info=%v err=%v", relativePath, info, err)
		}
	}
	packageManifest := strings.Join([]string{"package", "yaml"}, ".")
	for _, relativePath := range []string{
		filepath.Join("candidate", packageManifest),
		filepath.Join("scout", packageManifest),
		filepath.Join("mocks", "candidate.py"),
		filepath.Join("mocks", "scout.py"),
	} {
		if _, err := os.Stat(filepath.Join(root, relativePath)); err == nil {
			t.Fatalf("obsolete nested golden mock owner returned at %s", relativePath)
		} else if !os.IsNotExist(err) {
			t.Fatalf("inspect obsolete nested golden mock owner %s: %v", relativePath, err)
		}
	}
}

func goldenRuntimeConfig(store goldenStoreSelection) string {
	return "runtime:\n" +
		"  recovery_on_startup: true\n" +
		"llm:\n" +
		"  backend: claude_cli\n" +
		"workspace:\n" +
		"  backend: host\n" +
		store.configYAML + testutil.EphemeralServeListenerConfig()
}

// Clock processes need only an isolated location, not a diagnostic pool or a
// runtime admitted in the test process.
func clockReleaseConfig(t *testing.T, root, backend string) (string, []string) {
	t.Helper()
	config := "runtime:\n  recovery_on_startup: true\nllm:\n  backend: claude_cli\nworkspace:\n  backend: host\n"
	password := ""
	if backend == "sqlite" {
		config += fmt.Sprintf("store:\n  backend: sqlite\n  sqlite:\n    path: %q\n", filepath.Join(root, "runtime.db"))
	} else {
		parameters, err := testpostgres.ParseConnectionParameters(testutil.StartPostgresDSN(t))
		if err != nil {
			t.Fatal(err)
		}
		password = parameters.Password
		config += fmt.Sprintf("store:\n  backend: postgres\ndatabase:\n  host: %q\n  port: %d\n  name: %q\n  user: %q\n  password_env: %s\n  sslmode: %q\n  pool_size: 5\n",
			parameters.Host, parameters.Port, parameters.Database, parameters.User, "CLOCK_TEST_POSTGRES_PASSWORD", parameters.SSLMode)
	}
	path := filepath.Join(root, ".swarm", "swarm.yaml")
	writeReleaseFile(t, path, config)
	env := goldenProcessEnv(t, root, "", 0)
	if password != "" {
		env = append(env, "CLOCK_TEST_POSTGRES_PASSWORD="+password)
	}
	return path, env
}

func goldenProcessEnv(t *testing.T, root, postgresPassword string, processGOMAXPROCS int) []string {
	t.Helper()
	blockedPrefixes := []string{"SWARM_", "ANTHROPIC_", "CLAUDE_", "OPENAI_", "PG"}
	blockedExact := map[string]bool{"GOMAXPROCS": true, "HOME": true, "PATH": true}
	env := make([]string, 0, len(os.Environ())+8)
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if blockedExact[key] {
			continue
		}
		blocked := false
		for _, prefix := range blockedPrefixes {
			blocked = blocked || strings.HasPrefix(key, prefix)
		}
		if !blocked {
			env = append(env, entry)
		}
	}
	home := filepath.Join(root, "home")
	emptyBin := filepath.Join(root, "empty-bin")
	if err := os.MkdirAll(emptyBin, 0o755); err != nil {
		t.Fatalf("create golden empty executable path: %v", err)
	}
	env = append(env,
		"HOME="+home,
		"XDG_CONFIG_HOME="+filepath.Join(home, ".config"),
		"XDG_CACHE_HOME="+filepath.Join(home, ".cache"),
		"XDG_DATA_HOME="+filepath.Join(home, ".local", "share"),
		"PATH="+emptyBin,
		"NO_COLOR=1",
	)
	if postgresPassword != "" {
		env = append(env, goldenPostgresPass+"="+postgresPassword)
	}
	if processGOMAXPROCS > 0 {
		env = append(env, "GOMAXPROCS="+strconv.Itoa(processGOMAXPROCS))
	}
	return env
}

func assertGoldenProcessHasNoExternalExecutables(t *testing.T, env []string) {
	t.Helper()
	path := ""
	for _, entry := range env {
		if key, value, ok := strings.Cut(entry, "="); ok && key == "PATH" {
			path = value
		}
	}
	if path == "" {
		t.Fatal("golden process environment has no executable search path")
	}
	for _, dir := range filepath.SplitList(path) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read golden executable search path %s: %v", dir, err)
		}
		if len(entries) != 0 {
			t.Fatalf("golden executable search path %s is not empty: %v", dir, entries)
		}
		for _, name := range []string{"claude", "claude-code", "docker", "podman"} {
			if info, err := os.Stat(filepath.Join(dir, name)); err == nil && !info.IsDir() {
				t.Fatalf("release PATH unexpectedly exposes %s at %s", name, dir)
			}
		}
	}
}

func goldenServedBundleHash(t *testing.T, rpc *releaseRPCClient, wantPosture string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var health struct {
		Alive            bool   `json:"alive"`
		Ready            bool   `json:"ready"`
		DBOK             bool   `json:"db_ok"`
		RuntimeOK        bool   `json:"runtime_ok"`
		ExecutionPosture string `json:"execution_posture"`
		Bundle           struct {
			BundleHash      string `json:"bundle_hash"`
			WorkflowName    string `json:"workflow_name"`
			WorkflowVersion string `json:"workflow_version"`
		} `json:"bundle"`
	}
	if err := rpc.call(ctx, "health.check", map[string]any{}, &health); err != nil {
		t.Fatal(err)
	}
	if !health.Alive || !health.Ready || !health.DBOK || !health.RuntimeOK || health.ExecutionPosture != wantPosture ||
		health.Bundle.WorkflowName != "." || health.Bundle.WorkflowVersion != health.Bundle.BundleHash || strings.TrimSpace(health.Bundle.BundleHash) == "" {
		t.Fatalf("health.check = %#v, want ready root flow at the exact admitted bundle hash in %s posture", health, wantPosture)
	}
	return health.Bundle.BundleHash
}

func goldenPublishIngress(t *testing.T, rpc *releaseRPCClient, bundleHash string, candidateIDs []string) string {
	t.Helper()
	landing := waitForFullLifecycleStandingRun(t, rpc, bundleHash, "")
	var result struct {
		EventID       string `json:"event_id"`
		RunID         string `json:"run_id"`
		NewRunCreated bool   `json:"new_run_created"`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rpc.call(ctx, "event.publish", map[string]any{
		"bundle_hash":     bundleHash,
		"event_name":      "search.requested",
		"payload":         map[string]any{"query": "golden workload", "candidate_ids": candidateIDs},
		"emitter":         "releasee2e",
		"idempotency_key": "golden-search-ingress",
	}, &result); err != nil {
		t.Fatal(err)
	}
	if result.EventID == "" || result.RunID != landing.RunID || result.NewRunCreated {
		t.Fatalf("event.publish result = %#v, want existing live run %s", result, landing.RunID)
	}
	return result.RunID
}

type goldenRunHeader struct {
	RunID       string `json:"run_id"`
	Status      string `json:"status"`
	EntityCount int    `json:"entity_count"`
	EventCount  int    `json:"event_count"`
}

type goldenQuiescence struct {
	Ready                   bool `json:"ready"`
	ActiveDeliveries        int  `json:"active_deliveries"`
	UnsettledPipelineEvents int  `json:"unsettled_pipeline_events"`
	FanOutOwed              int  `json:"fan_out_owed"`
	DueTimers               int  `json:"due_timers"`
	ActiveSessionLeases     int  `json:"active_session_leases"`
}

type goldenDiagnosis struct {
	Run              goldenRunHeader   `json:"run"`
	OperationalState string            `json:"operational_state"`
	BlockingLayer    string            `json:"blocking_layer"`
	BlockingReason   string            `json:"blocking_reason"`
	Heuristics       []string          `json:"heuristics"`
	FailedDeliveries []json.RawMessage `json:"failed_deliveries"`
	FanOut           json.RawMessage   `json:"fan_out"`
	TestQuiescence   goldenQuiescence  `json:"test_quiescence"`
	Instances        []struct {
		Stage       string `json:"stage"`
		Disposition string `json:"disposition"`
	} `json:"instances"`
}

func waitForGoldenCrashCheckpoint(t *testing.T, process *releaseServeProcess, store goldenStoreSelection, runID string, candidateIDs []string, deadline time.Duration, replyHeld <-chan struct{}) goldenRuntimeLog {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	// A successful cut stays stopped until SIGKILL; failed inspection must not
	// leave the ordinary child cleanup trying to stop a suspended process.
	t.Cleanup(func() {
		if err := process.cmd.Process.Signal(syscall.SIGCONT); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("resume crash-cut child before cleanup: %v", err)
		}
	})
	select {
	case <-replyHeld:
		t.Log("golden forced-kill gate: holding a launched candidate's native reply")
	case <-ctx.Done():
		t.Fatalf("wait for golden candidate worker reply gate: %v", ctx.Err())
	}
	rpc := process.rpc
	var last goldenDiagnosis
	var lastLogs []goldenRuntimeLog
	var selected goldenRuntimeLog
	err := pollReleaseCondition(ctx, 5*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, rpc, runID)
		if err != nil {
			return false, err
		}
		if countGoldenEvents(events, "candidate.requested") != len(candidateIDs) {
			return false, nil
		}
		deliveries := goldenCrashCandidateDeliveries(events, candidateIDs)
		if len(deliveries) != len(candidateIDs) {
			return false, nil
		}
		if err := rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &last); err != nil {
			return false, err
		}
		if last.Run.Status != "live" || last.TestQuiescence.Ready || goldenActiveWork(last.TestQuiescence) == 0 {
			return false, nil
		}
		var result struct {
			Logs []goldenRuntimeLog `json:"logs"`
		}
		if err := rpc.call(ctx, "runtime.logs", map[string]any{"run_id": runID, "component": "eventbus", "limit": 100, "order": "asc"}, &result); err != nil {
			return false, err
		}
		lastLogs = result.Logs
		for _, log := range result.Logs {
			if log.stringField("action") != "published" {
				continue
			}
			if log.stringField("log_id") == "" || log.stringField("run_id") != runID || log.stringField("event_id") == "" ||
				log.stringField("parent_event_id") == "" || log.stringField("source") == "" || log.stringField("agent_id") == "" {
				continue
			}
			if ready, err := stopAtGoldenLaunchedCrashCut(t, ctx, process, store, runID, deliveries); err != nil || !ready {
				return false, err
			}
			selected = log
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("wait for public durable forced-kill checkpoint: %v; last diagnosis=%#v; last runtime logs=%#v", err, last, lastLogs)
	}
	if selected.stringField("source") != selected.stringField("agent_id") {
		t.Fatalf("pre-restart runtime log source = %q, want exact agent source %q", selected.stringField("source"), selected.stringField("agent_id"))
	}
	return selected
}

func goldenCrashCandidateDeliveries(events []goldenEvent, candidateIDs []string) map[string]string {
	deliveries := make(map[string]string, len(candidateIDs))
	for _, candidateID := range candidateIDs {
		found := false
		for _, event := range events {
			if !strings.HasSuffix(event.EventName, "/candidate.work.requested") || event.Payload["candidate_id"] != candidateID {
				continue
			}
			if found || len(event.Deliveries) != 1 {
				return nil
			}
			delivery := event.Deliveries[0]
			if delivery.SubscriberType != "agent" || delivery.SubscriberID != "candidate-worker" || delivery.DeliveryID == "" {
				return nil
			}
			deliveries[event.EventID] = delivery.DeliveryID
			found = true
		}
	}
	return deliveries
}

func stopAtGoldenLaunchedCrashCut(t *testing.T, ctx context.Context, process *releaseServeProcess, store goldenStoreSelection, runID string, deliveries map[string]string) (bool, error) {
	t.Helper()
	if err := process.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		return false, err
	}
	observed, readErr := readGoldenCrashObservation(ctx, process, store, runID)
	ready := false
	if readErr == nil && observed.Active > 0 && observed.Launched == observed.Active {
		ready, readErr = observed.candidatesLaunched(deliveries)
	}
	if readErr == nil && ready {
		evidence, _ := json.Marshal(observed)
		t.Logf("forced-kill stopped-cut observation run=%s: %s", runID, evidence)
		return true, nil
	}
	resumeErr := process.cmd.Process.Signal(syscall.SIGCONT)
	reason := "candidate_launch_or_delivery_mismatch"
	switch {
	case readErr != nil:
		reason = "inspection_error"
	case observed.Active == 0:
		reason = "no_active_provider_attempt"
	case observed.Launched != observed.Active:
		reason = "active_attempt_not_launched"
	}
	t.Logf("forced-kill refused cut run=%s reason=%s active=%d launched=%d read_err=%v resume_err=%v", runID, reason, observed.Active, observed.Launched, readErr, resumeErr)
	return false, errors.Join(readErr, resumeErr)
}

type goldenCrashObservation struct {
	Active, Launched int
	ObservedAt       time.Time
	Storage          json.RawMessage
}

func (o goldenCrashObservation) candidatesLaunched(deliveries map[string]string) (bool, error) {
	var storage struct {
		Attempts []struct {
			OriginEventID, OriginDeliveryID, AttemptState, DeliveryState string
			LaunchedAt                                                   struct{ Valid bool }
		}
	}
	if err := json.Unmarshal(o.Storage, &storage); err != nil {
		return false, err
	}
	seen := make(map[string]bool, len(deliveries))
	for _, a := range storage.Attempts {
		if a.OriginDeliveryID == "" || a.OriginDeliveryID != deliveries[a.OriginEventID] || !a.LaunchedAt.Valid {
			continue
		}
		switch a.AttemptState {
		case "launched", "response_observed":
			seen[a.OriginEventID] = a.DeliveryState == "in_progress" || seen[a.OriginEventID]
		case "settled":
			seen[a.OriginEventID] = a.DeliveryState == "delivered" || seen[a.OriginEventID]
		}
	}
	for id := range deliveries {
		if !seen[id] {
			return false, nil
		}
	}
	return true, nil
}

func readGoldenCrashObservation(ctx context.Context, process *releaseServeProcess, store goldenStoreSelection, runID string) (goldenCrashObservation, error) {
	location := store.inspectionSQLitePath
	if store.name == "postgres" {
		location = store.inspectionPostgresDSN
	}
	request, readErr := json.Marshal(struct{ Backend, Location, RunID string }{store.name, location, runID})
	var observed goldenCrashObservation
	if readErr == nil {
		command := exec.CommandContext(ctx, process.cmd.Path, "-test.run=^TestOwnedMockLifecycleProcessEntry$")
		command.Dir = process.cmd.Dir
		command.Env = append(append([]string(nil), process.cmd.Env...), "SWARM_TEST_INTERNAL_GOLDEN_CRASH_OBSERVATION="+string(request))
		var output []byte
		output, readErr = command.Output()
		if readErr == nil {
			readErr = json.Unmarshal(output, &observed)
		}
	}
	return observed, readErr
}

func goldenActiveWork(quiescence goldenQuiescence) int {
	return quiescence.ActiveDeliveries + quiescence.UnsettledPipelineEvents + quiescence.FanOutOwed + quiescence.DueTimers + quiescence.ActiveSessionLeases
}

type goldenRecoveryFailure struct {
	SchemaVersion string `json:"schema_version"`
	Class         string `json:"class"`
	Component     string `json:"component"`
	Operation     string `json:"operation"`
	Detail        struct {
		Code string `json:"code"`
	} `json:"detail"`
}

func replayGoldenInterruptedTurns(t *testing.T, process *releaseServeProcess, store goldenStoreSelection, runID string, deadline time.Duration, binary, project string, env []string) map[string]goldenEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	defer func() {
		if !t.Failed() {
			return
		}
		observed, err := readGoldenCrashObservation(ctx, process, store, runID)
		if err != nil {
			t.Logf("forced-kill post-recovery observation run=%s unavailable: %v", runID, err)
			return
		}
		evidence, _ := json.Marshal(observed)
		t.Logf("forced-kill post-recovery observation run=%s: %s", runID, evidence)
	}()
	var diagnosis goldenDiagnosis
	if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		if err := process.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis); err != nil {
			return false, err
		}
		return diagnosis.TestQuiescence.Ready && goldenActiveWork(diagnosis.TestQuiescence) == 0, nil
	}); err != nil {
		t.Fatalf("wait for recovered turn disposition: %v; diagnosis=%#v", err, diagnosis)
	}
	events, err := listGoldenEvents(ctx, process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	replayed := map[string]goldenEvent{}
	for _, event := range events {
		if len(event.DeadLetters) == 0 {
			continue
		}
		if len(event.DeadLetters) != 1 || len(event.Deliveries) != 1 {
			t.Fatalf("unexpected interrupted turn history: %#v", event)
		}
		delivery := event.Deliveries[0]
		var deadLetter struct {
			DeliveryID string                `json:"delivery_id"`
			Failure    goldenRecoveryFailure `json:"failure"`
		}
		if err := json.Unmarshal(event.DeadLetters[0], &deadLetter); err != nil {
			t.Fatal(err)
		}
		if !strings.HasSuffix(event.EventName, "/candidate.work.requested") || delivery.SubscriberType != "agent" ||
			delivery.SubscriberID != "candidate-worker" || delivery.Status != "dead_letter" || !delivery.Terminal ||
			delivery.ReasonCode != "effect_recovery_outcome_unconfirmed" || deadLetter.DeliveryID != delivery.DeliveryID ||
			deadLetter.Failure.SchemaVersion != "platform.failure/v1" || deadLetter.Failure.Class != "platform.outcome_uncertain" ||
			deadLetter.Failure.Component != "external-effects" || deadLetter.Failure.Operation != "startup_reconcile" ||
			deadLetter.Failure.Detail.Code != "effect_recovery_outcome_unconfirmed" {
			t.Fatalf("interrupted turn did not retain the ruled recovery failure: %#v / %#v", event, deadLetter)
		}
		limit, _ := ctx.Deadline()
		remaining := time.Until(limit)
		if remaining <= 0 {
			t.Fatal("operator replay exhausted the original completion deadline")
		}
		result := runReleaseCommand(t, min(goldenStartupTimeout, remaining), project, env, "", binary,
			"event", "replay", event.EventID, "--subscriber", delivery.SubscriberID,
			"--config", "swarm.yaml", "--api-server", process.apiBase, "--api-token-file", "api-token")
		if result.err != nil {
			t.Fatalf("operator replay of interrupted turn: %v\n%s", result.err, result.output)
		}
		var replayID string
		for _, field := range strings.Fields(result.output) {
			if id, ok := strings.CutPrefix(field, "replay_event_id="); ok {
				replayID = id
			}
		}
		if replayID == "" || replayID == event.EventID || replayed[replayID].EventID != "" {
			t.Fatalf("operator replay did not create a unique event: %s", result.output)
		}
		replayed[replayID] = event
	}
	if len(replayed) != len(diagnosis.FailedDeliveries) || (len(replayed) > 0 && diagnosis.Run.Status != "live") {
		t.Fatalf("recovery diagnosis differs from the replayed dead letters: %#v / %#v", diagnosis, replayed)
	}
	t.Logf("forced-kill recovery: %d interrupted turns dead-lettered and explicitly replayed", len(replayed))
	return replayed
}

func waitForGoldenTerminalRun(t *testing.T, process *releaseServeProcess, store goldenStoreSelection, runID string, deadline time.Duration, retainedFailureCount ...int) {
	t.Helper()
	expectedFailedDeliveries := 0
	if len(retainedFailureCount) != 0 {
		expectedFailedDeliveries = retainedFailureCount[0]
	}
	rpc := process.rpc
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	var last goldenRunHeader
	err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		var result struct {
			Run goldenRunHeader `json:"run"`
		}
		if err := rpc.call(ctx, "run.get", map[string]any{"run_id": runID}, &result); err != nil {
			return false, err
		}
		last = result.Run
		if last.Status == "live" {
			var diagnosis goldenDiagnosis
			if err := rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis); err != nil {
				return false, err
			}
			finals := 0
			for _, instance := range diagnosis.Instances {
				if instance.Stage == "" {
					continue
				}
				if instance.Disposition != "done" {
					return false, nil
				}
				finals++
			}
			return finals > 0 && diagnosis.TestQuiescence.Ready && goldenActiveWork(diagnosis.TestQuiescence) == 0 && len(diagnosis.FailedDeliveries) == expectedFailedDeliveries, nil
		}
		switch last.Status {
		case "completed":
			return true, nil
		case "failed", "cancelled", "stopped":
			return false, fmt.Errorf("run reached terminal status %s", last.Status)
		default:
			return false, nil
		}
	})
	if err != nil {
		diagnosticCtx, diagnosticCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer diagnosticCancel()
		collectGoldenFailureEvidence(diagnosticCtx, rpc, store.diagnosticDB, runID, func(part string, evidence any, partErr error) {
			// Flush each part immediately; later failures cannot erase earlier facts.
			encoded, encodeErr := json.Marshal(evidence)
			t.Logf("golden completion failure evidence part=%s error=%v encode_error=%v: %s", part, partErr, encodeErr, encoded)
		})
		t.Fatalf("wait for golden run completion: %v; last run=%#v\nserve output:\n%s", err, last, process.output.String())
	}
}

func collectGoldenFailureEvidence(ctx context.Context, rpc *releaseRPCClient, db *sql.DB, runID string, emit func(string, any, error)) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	collect := func(part string, read func(context.Context) (any, error)) {
		partCtx, partCancel := context.WithTimeout(ctx, time.Second)
		defer partCancel()
		value, err := read(partCtx)
		emit(part, value, err)
	}
	collect("diagnosis", func(ctx context.Context) (any, error) {
		var diagnosis goldenDiagnosis
		err := rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis)
		return diagnosis, err
	})
	collect("events", func(ctx context.Context) (any, error) { return listGoldenEvents(ctx, rpc, runID) })
	collect("entities", func(ctx context.Context) (any, error) { return readGoldenEntities(ctx, rpc, runID) })
	collect("runtime_logs", func(ctx context.Context) (any, error) {
		var logs struct {
			Logs []map[string]any `json:"logs"`
		}
		err := rpc.call(ctx, "runtime.logs", map[string]any{"run_id": runID, "limit": 100, "order": "desc"}, &logs)
		return logs.Logs, err
	})
	collect("completion", func(ctx context.Context) (any, error) { return readGoldenCompletionCandidate(ctx, db, runID) })
}

type goldenCompletionCandidate struct {
	Status     string
	Revision   int64
	DueAt      time.Time
	DueAtValid bool
}

func readGoldenCompletionCandidate(ctx context.Context, db *sql.DB, runID string) (goldenCompletionCandidate, error) {
	if db == nil {
		return goldenCompletionCandidate{}, nil
	}
	var (
		result goldenCompletionCandidate
		dueAt  sql.NullTime
	)
	if err := db.QueryRowContext(ctx, `
		SELECT LOWER(r.status), COALESCE(request.revision,0), CASE WHEN consumed.run_id IS NULL THEN request.due_at ELSE NULL END
		FROM runs r LEFT JOIN run_completion_evidence request ON request.run_id=r.run_id AND request.record_kind='request'
		AND request.revision=(SELECT MAX(revision) FROM run_completion_evidence WHERE run_id=r.run_id AND record_kind='request')
		LEFT JOIN run_completion_evidence consumed ON consumed.run_id=request.run_id AND consumed.revision=request.revision AND consumed.record_kind='clear'
		WHERE r.run_id=$1::uuid
	`, runID).Scan(&result.Status, &result.Revision, &dueAt); err != nil {
		return goldenCompletionCandidate{}, err
	}
	result.DueAt = dueAt.Time
	result.DueAtValid = dueAt.Valid
	return result, nil
}

type goldenEvent struct {
	EventID       string                `json:"event_id"`
	EventName     string                `json:"event_name"`
	EntityID      string                `json:"entity_id"`
	RunID         string                `json:"run_id"`
	SourceEventID string                `json:"source_event_id"`
	CreatedAt     time.Time             `json:"created_at"`
	Source        string                `json:"source"`
	ProducerType  string                `json:"producer_type"`
	ExecutionMode string                `json:"execution_mode"`
	Payload       map[string]any        `json:"payload"`
	Deliveries    []goldenEventDelivery `json:"deliveries"`
	NoDelivery    *goldenNoDelivery     `json:"no_delivery"`
	DeadLetters   []json.RawMessage     `json:"dead_letters"`

	ConnectPlans json.RawMessage `json:"connect_plans,omitempty"`
}

type goldenRuntimeLog map[string]json.RawMessage

func (l goldenRuntimeLog) stringField(name string) string {
	var value string
	if err := json.Unmarshal(l[name], &value); err != nil {
		return ""
	}
	return value
}

type goldenEventDelivery struct {
	DeliveryID     string               `json:"delivery_id"`
	SubscriberType string               `json:"subscriber_type"`
	SubscriberID   string               `json:"subscriber_id"`
	Target         goldenDeliveryTarget `json:"target"`
	SessionID      string               `json:"session_id"`
	Status         string               `json:"status"`
	Terminal       bool                 `json:"terminal"`
	RetryCount     int                  `json:"retry_count"`
	RetryScheduled bool                 `json:"retry_scheduled"`
	ReasonCode     string               `json:"reason_code"`
	Failure        struct {
		Detail struct {
			Code string `json:"code"`
		} `json:"detail"`
	} `json:"failure"`
}

type goldenDeliveryTarget struct {
	Kind         string `json:"kind"`
	FlowID       string `json:"flow_id"`
	FlowInstance string `json:"flow_instance"`
	EntityID     string `json:"entity_id"`
}

type goldenNoDelivery struct {
	Reason string              `json:"reason"`
	Plans  []goldenConnectPlan `json:"plans"`
}

type goldenConnectPlan struct {
	PlanSHA256 string `json:"plan_sha256"`
	Resolution string `json:"resolution"`
}

func listGoldenEvents(ctx context.Context, rpc *releaseRPCClient, runID string) ([]goldenEvent, error) {
	var all []goldenEvent
	cursor := ""
	seenCursors := map[string]bool{}
	seenEvents := map[string]bool{}
	for {
		params := map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 2}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var page struct {
			Events     []goldenEvent `json:"events"`
			NextCursor string        `json:"next_cursor"`
		}
		if err := rpc.call(ctx, "event.list", params, &page); err != nil {
			return all, err
		}
		for _, event := range page.Events {
			if strings.TrimSpace(event.EventID) == "" || event.RunID != runID || seenEvents[event.EventID] {
				return all, fmt.Errorf("event.list returned malformed or duplicate row %#v", event)
			}
			seenEvents[event.EventID] = true
			all = append(all, event)
		}
		if page.NextCursor == "" {
			return all, nil
		}
		if seenCursors[page.NextCursor] {
			return all, fmt.Errorf("event.list repeated cursor %q", page.NextCursor)
		}
		seenCursors[page.NextCursor] = true
		cursor = page.NextCursor
	}
}

func countGoldenEvents(events []goldenEvent, name string) int {
	count := 0
	for _, event := range events {
		if event.EventName == name {
			count++
		}
	}
	return count
}

type goldenEntitySummary struct {
	EntityID     string `json:"entity_id"`
	RunID        string `json:"run_id"`
	FlowInstance string `json:"flow_instance"`
	EntityType   string `json:"entity_type"`
	CurrentState string `json:"current_state"`
}

type goldenEntitySet struct {
	root       goldenEntitySummary
	scout      goldenEntitySummary
	candidates map[string]goldenEntitySummary
}

// EventCount includes later diagnostic logs, so the cross-run invariant uses terminal business evidence.
type goldenTerminalRunEvidence struct {
	RunID          string
	Status         string
	EntityCount    int
	Scout          goldenEntitySummary
	ScoutRequested goldenEvent
	ScoutCompleted goldenEvent
}

type goldenAgentSummary struct {
	AgentID       string `json:"agent_id"`
	Role          string `json:"role"`
	FlowInstance  string `json:"flow_instance"`
	ExecutionMode string `json:"execution_mode"`
	Status        string `json:"status"`
}

type goldenConversation struct {
	SessionID     string `json:"session_id"`
	AgentID       string `json:"agent_id"`
	ExecutionMode string `json:"execution_mode"`
	RunID         string `json:"run_id"`
	TurnCount     int    `json:"turn_count"`
	MessageCount  int    `json:"message_count"`
	Status        string `json:"status"`
}

func assertGoldenPublicProof(t *testing.T, rpc *releaseRPCClient, runID string, restarted bool, candidateIDs []string, preRestartRuntimeLog *goldenRuntimeLog, retainedRunIDs []string, replayed map[string]goldenEvent) goldenTerminalRunEvidence {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var diagnosis goldenDiagnosis
	if err := rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis); err != nil {
		t.Fatal(err)
	}
	if diagnosis.Run.RunID != runID || diagnosis.Run.Status != "live" || !diagnosis.TestQuiescence.Ready || goldenActiveWork(diagnosis.TestQuiescence) != 0 || len(diagnosis.FailedDeliveries) != len(replayed) {
		t.Fatalf("run.diagnose = %#v, want live, quiescent, and exactly %d retained recovery failures (restarted=%t)", diagnosis, len(replayed), restarted)
	}
	if restarted {
		assertGoldenRestartedRuntimeLog(t, ctx, rpc, runID, preRestartRuntimeLog)
	}

	entities := listGoldenEntities(t, ctx, rpc, runID)
	entitySet := assertGoldenEntities(t, ctx, rpc, runID, entities, candidateIDs)
	expectedAgents := goldenRetainedAgentExpectations(t, ctx, rpc, runID, entitySet, candidateIDs, retainedRunIDs)
	for i := range expectedAgents {
		for _, before := range replayed {
			if expectedAgents[i].runID == runID && expectedAgents[i].summary.AgentID == before.Deliveries[0].SubscriberID &&
				expectedAgents[i].summary.FlowInstance == before.Deliveries[0].Target.FlowInstance {
				expectedAgents[i].summary.Status = "failed"
			}
		}
	}
	waitForGoldenRetainedIdleAgents(t, ctx, rpc, expectedAgents)

	events, err := listGoldenEvents(ctx, rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(replayed) > 0 {
		var successful []goldenEvent
		originals, audits, replacements := 0, 0, 0
		for _, event := range events {
			original := false
			for replayID, before := range replayed {
				if event.EventID == before.EventID {
					if !reflect.DeepEqual(event, before) {
						t.Fatalf("operator replay changed original dead-letter history: before=%#v after=%#v", before, event)
					}
					originals++
					original = true
				}
				if event.EventID == replayID {
					if event.SourceEventID != before.EventID || event.RunID != before.RunID || event.EventName != before.EventName ||
						!reflect.DeepEqual(event.Payload, before.Payload) || len(event.Deliveries) != 1 ||
						event.Deliveries[0].SubscriberID != before.Deliveries[0].SubscriberID || event.Deliveries[0].Target != before.Deliveries[0].Target {
						t.Fatalf("operator replay lost the exact source event or recipient: %#v / %#v", before, event)
					}
					replacements++
				}
			}
			if original {
				continue
			}
			if event.EventName == "event.replayed" {
				replayID, _ := event.Payload["replay_event_id"].(string)
				if before, ok := replayed[replayID]; !ok || event.Payload["original_event_id"] != before.EventID || event.Payload["audit_event_id"] != event.EventID {
					t.Fatalf("unmatched operator replay audit: %#v", event)
				}
				audits++
				continue
			}
			successful = append(successful, event)
		}
		if originals != len(replayed) || audits != len(replayed) || replacements != len(replayed) {
			t.Fatalf("replay history counts originals=%d audits=%d replacements=%d, want %d each", originals, audits, replacements, len(replayed))
		}
		events = successful
	}
	assertGoldenTurns(t, ctx, rpc, runID, events, entitySet, candidateIDs, replayed)
	expectedCounts := map[string]int{
		"search.requested":           1,
		"scout.requested":            1,
		"scout/scout.work.requested": 1,
		"scout/scout.completed":      1,
		"candidate.requested":        len(candidateIDs),
		"platform.join_complete":     1,
	}
	for _, entity := range entitySet.candidates {
		expectedCounts[entity.FlowInstance+"/candidate.work.requested"] = 1
		expectedCounts[entity.FlowInstance+"/candidate.analyzed"] = 1
		expectedCounts[entity.FlowInstance+"/candidate.completed"] = 1
	}
	for eventName, want := range expectedCounts {
		if got := countGoldenEvents(events, eventName); got != want {
			t.Errorf("event %s count = %d, want %d (restarted=%t)", eventName, got, want, restarted)
		}
	}
	for _, event := range events {
		if _, known := expectedCounts[event.EventName]; !known {
			switch event.EventName {
			case "platform.agent_started", "platform.runtime_log":
			default:
				t.Errorf("event.list returned unexpected same-run event %s (%s)", event.EventName, event.EventID)
			}
		}
	}
	assertGoldenAgentStartEvents(t, events, entitySet, restarted)
	assertGoldenRoutePayloads(t, events, entitySet, candidateIDs)
	assertGoldenJoinContinuation(t, ctx, rpc, events, entitySet)
	for _, event := range events {
		if len(event.DeadLetters) != 0 {
			t.Errorf("event %s (%s) dead letters = %s", event.EventName, event.EventID, event.DeadLetters)
		}
		if len(event.Deliveries) == 0 {
			assertGoldenNoDelivery(t, event)
			continue
		}
		if event.NoDelivery != nil {
			t.Errorf("event %s (%s) has both deliveries and no_delivery: %#v", event.EventName, event.EventID, event.NoDelivery)
		}
		for _, delivery := range event.Deliveries {
			if !delivery.Terminal || delivery.Status != "delivered" {
				t.Errorf("event %s delivery = %#v, want terminal delivered", event.EventID, delivery)
			}
			assertGoldenDeliveryTarget(t, event, delivery)
		}
	}
	return goldenTerminalRunEvidence{
		RunID:          diagnosis.Run.RunID,
		Status:         diagnosis.Run.Status,
		EntityCount:    diagnosis.Run.EntityCount,
		Scout:          entitySet.scout,
		ScoutRequested: goldenSingleNamedEvent(t, events, "scout.requested"),
		ScoutCompleted: goldenSingleNamedEvent(t, events, "scout/scout.completed"),
	}
}

func assertGoldenRestartedRuntimeLog(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string, expected *goldenRuntimeLog) {
	t.Helper()
	if expected == nil {
		t.Fatal("forced-restart proof is missing its pre-restart runtime log fact")
	}
	var result struct {
		Logs []goldenRuntimeLog `json:"logs"`
	}
	component := expected.stringField("component")
	source := expected.stringField("source")
	logID := expected.stringField("log_id")
	if err := rpc.call(ctx, "runtime.logs", map[string]any{"run_id": runID, "component": component, "source": source, "limit": 100, "order": "asc"}, &result); err != nil {
		t.Fatalf("read durable runtime logs after restart: %v", err)
	}
	for _, log := range result.Logs {
		if log.stringField("log_id") != logID {
			continue
		}
		if !reflect.DeepEqual(log, *expected) {
			t.Fatalf("post-restart runtime log = %#v, want exact pre-restart fact %#v", log, *expected)
		}
		return
	}
	t.Fatalf("post-restart runtime logs = %#v, want pre-restart fact %s with source %s and parent %s", result.Logs, logID, source, expected.stringField("parent_event_id"))
}

func assertGoldenNoDelivery(t *testing.T, event goldenEvent) {
	t.Helper()
	if event.NoDelivery == nil {
		t.Errorf("event %s (%s) has neither deliveries nor typed no_delivery", event.EventName, event.EventID)
		return
	}
	switch event.NoDelivery.Reason {
	case "matched_no_recipient", "resolution_blocked", "declared_consumer_no_plan", "no_subscriber_by_design":
	default:
		t.Errorf("event %s (%s) no_delivery reason = %q", event.EventName, event.EventID, event.NoDelivery.Reason)
	}
	for _, plan := range event.NoDelivery.Plans {
		if len(plan.PlanSHA256) != 64 {
			t.Errorf("event %s (%s) no_delivery plan identity = %q", event.EventName, event.EventID, plan.PlanSHA256)
		}
		switch plan.Resolution {
		case "resolved", "runtime_resolution_required", "resolution_blocker", "no_registration":
		default:
			t.Errorf("event %s (%s) no_delivery resolution = %q", event.EventName, event.EventID, plan.Resolution)
		}
	}
}

func assertGoldenDeliveryTarget(t *testing.T, event goldenEvent, delivery goldenEventDelivery) {
	t.Helper()
	target := delivery.Target
	if delivery.SubscriberType != "node" && delivery.SubscriberType != "agent" {
		t.Errorf("event %s delivery %s subscriber_type = %q", event.EventID, delivery.DeliveryID, delivery.SubscriberType)
		return
	}
	if delivery.SubscriberType == "agent" && target == (goldenDeliveryTarget{}) {
		return
	}
	if target.FlowID == "" || target.FlowInstance == "" {
		t.Errorf("event %s node delivery %s has incomplete target %#v", event.EventID, delivery.DeliveryID, target)
	}
	switch target.Kind {
	case "existing_entity", "materializing_entity":
		if target.EntityID == "" {
			t.Errorf("event %s node delivery %s target %#v requires entity_id", event.EventID, delivery.DeliveryID, target)
		}
		if delivery.SubscriberType == "agent" && target.Kind != "existing_entity" {
			t.Errorf("event %s agent delivery %s target %#v must reference its existing entity", event.EventID, delivery.DeliveryID, target)
		}
	case "entityless_receiver":
		if target.EntityID != "" {
			t.Errorf("event %s node delivery %s entityless target carries entity_id: %#v", event.EventID, delivery.DeliveryID, target)
		}
	default:
		t.Errorf("event %s node delivery %s target kind = %q", event.EventID, delivery.DeliveryID, target.Kind)
	}
}

func listGoldenEntities(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string) []goldenEntitySummary {
	t.Helper()
	entities, err := readGoldenEntities(ctx, rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	return entities
}

func readGoldenEntities(ctx context.Context, rpc *releaseRPCClient, runID string) ([]goldenEntitySummary, error) {
	var all []goldenEntitySummary
	cursor := ""
	seenCursors := map[string]bool{}
	seenEntities := map[string]bool{}
	for {
		params := map[string]any{"run_id": runID, "limit": 2}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var page struct {
			Entities   []goldenEntitySummary `json:"entities"`
			NextCursor string                `json:"next_cursor"`
		}
		if err := rpc.call(ctx, "entity.list", params, &page); err != nil {
			return all, err
		}
		for _, entity := range page.Entities {
			if entity.EntityID == "" || entity.RunID != runID || seenEntities[entity.EntityID] {
				return all, fmt.Errorf("entity.list returned malformed or duplicate row %#v", entity)
			}
			seenEntities[entity.EntityID] = true
			all = append(all, entity)
		}
		if page.NextCursor == "" {
			return all, nil
		}
		if seenCursors[page.NextCursor] {
			return all, fmt.Errorf("entity.list repeated cursor %q", page.NextCursor)
		}
		seenCursors[page.NextCursor] = true
		cursor = page.NextCursor
	}
}

func assertGoldenEntities(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string, entities []goldenEntitySummary, candidateIDs []string) goldenEntitySet {
	t.Helper()
	if len(entities) != len(candidateIDs)+2 {
		t.Fatalf("entity.list count = %d, want root, scout, and %d candidates: %#v", len(entities), len(candidateIDs), entities)
	}
	result := goldenEntitySet{candidates: map[string]goldenEntitySummary{}}
	seenEntityIDs := map[string]bool{}
	seenFlowInstances := map[string]bool{}
	for _, entity := range entities {
		if entity.EntityID == "" || seenEntityIDs[entity.EntityID] {
			t.Errorf("entity.list returned empty or duplicate entity identity %#v", entity)
		}
		seenEntityIDs[entity.EntityID] = true
		if entity.EntityType != "state" {
			t.Errorf("entity.list returned noncanonical state identity %#v", entity)
		}
		switch {
		case entity.FlowInstance == runID:
			if result.root.EntityID != "" || entity.CurrentState != "complete" || entity.FlowInstance != runID {
				t.Errorf("root entity = %#v, want one complete run-owned root", entity)
			}
			result.root = entity
		case entity.FlowInstance == "scout":
			if result.scout.EntityID != "" || entity.CurrentState != "complete" || entity.FlowInstance != "scout" {
				t.Errorf("scout entity = %#v, want one complete singleton scout", entity)
			}
			result.scout = entity
		case strings.HasPrefix(entity.FlowInstance, "candidate/"):
			var detail struct {
				Fields map[string]any `json:"fields"`
			}
			if err := rpc.call(ctx, "entity.get", map[string]any{"entity_id": entity.EntityID, "run_id": runID}, &detail); err != nil {
				t.Fatal(err)
			}
			candidateID, _ := detail.Fields["candidate_id"].(string)
			if candidateID == "" || entity.CurrentState != "complete" {
				t.Errorf("candidate entity/detail = %#v/%#v, want terminal candidate identity", entity, detail)
			}
			if _, duplicate := result.candidates[candidateID]; duplicate {
				t.Errorf("candidate identity %q materialized more than once", candidateID)
			}
			if entity.FlowInstance == "" || seenFlowInstances[entity.FlowInstance] {
				t.Errorf("candidate %q has empty or duplicate flow instance %#v", candidateID, entity)
			}
			seenFlowInstances[entity.FlowInstance] = true
			result.candidates[candidateID] = entity
		default:
			t.Errorf("entity.list returned unexpected flow instance %#v", entity)
		}
	}
	if result.root.EntityID == "" || result.scout.EntityID == "" {
		t.Errorf("entity.list has incomplete root/scout set: %#v", entities)
	}
	for _, candidateID := range candidateIDs {
		entity, ok := result.candidates[candidateID]
		if !ok || entity.FlowInstance == result.root.FlowInstance || entity.FlowInstance == result.scout.FlowInstance {
			t.Errorf("candidate %s entity = %#v, want one distinct opaque child flow instance", candidateID, entity)
		}
	}
	return result
}

type goldenRetainedAgentExpectation struct {
	runID   string
	summary goldenAgentSummary
}

func goldenRetainedAgentExpectations(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string, current goldenEntitySet, candidateIDs, retainedRunIDs []string) []goldenRetainedAgentExpectation {
	t.Helper()
	seen := map[string]bool{}
	var expected []goldenRetainedAgentExpectation
	for _, retainedRunID := range retainedRunIDs {
		if retainedRunID == "" || seen[retainedRunID] {
			t.Fatalf("retained agent proof has empty/duplicate run identity: %v", retainedRunIDs)
		}
		seen[retainedRunID] = true
		entities := current
		if retainedRunID != runID {
			entities = assertGoldenEntities(t, ctx, rpc, retainedRunID, listGoldenEntities(t, ctx, rpc, retainedRunID), candidateIDs)
		}
		expected = append(expected, goldenRetainedAgentExpectation{runID: retainedRunID, summary: goldenAgentSummary{
			AgentID: "scout-worker", Role: "golden_scout", FlowInstance: entities.scout.FlowInstance, ExecutionMode: "mock", Status: "idle",
		}})
		for _, candidateID := range candidateIDs {
			expected = append(expected, goldenRetainedAgentExpectation{runID: retainedRunID, summary: goldenAgentSummary{
				AgentID: "candidate-worker", Role: "golden_candidate", FlowInstance: entities.candidates[candidateID].FlowInstance, ExecutionMode: "mock", Status: "idle",
			}})
		}
	}
	if !seen[runID] {
		t.Fatalf("retained agent proof omits current run %s: %v", runID, retainedRunIDs)
	}
	scout := waitForFullLifecycleStandingRun(t, rpc, goldenServedBundleHash(t, rpc, "mock_only"), "", "scout")
	if !seen[scout.RunID] {
		expected = append(expected, goldenRetainedAgentExpectation{runID: scout.RunID, summary: goldenAgentSummary{
			AgentID: "scout-worker", Role: "golden_scout", FlowInstance: "scout", ExecutionMode: "mock", Status: "idle",
		}})
	}
	return expected
}

func goldenRetainedIdleAgentSetMatches(agents []goldenAgentSummary, expected []goldenRetainedAgentExpectation) bool {
	if len(expected) == 0 || len(agents) != len(expected) {
		return false
	}
	remaining := make(map[goldenAgentSummary]int, len(expected))
	for _, agent := range expected {
		remaining[agent.summary]++
	}
	for _, agent := range agents {
		if remaining[agent] == 0 {
			return false
		}
		remaining[agent]--
	}
	return true
}

func waitForGoldenRetainedIdleAgents(t *testing.T, ctx context.Context, rpc *releaseRPCClient, expected []goldenRetainedAgentExpectation) {
	t.Helper()
	var agents []goldenAgentSummary
	err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		var result struct {
			Agents []goldenAgentSummary `json:"agents"`
		}
		if err := rpc.call(ctx, "agent.list", map[string]any{}, &result); err != nil {
			return false, err
		}
		agents = result.Agents
		if !goldenRetainedIdleAgentSetMatches(agents, expected) {
			return false, nil
		}
		// agent.list omits run identity. Resolve every retained actor through the
		// supported exact selector; equal paths in two runs are not one agent.
		for _, agent := range expected {
			var detail struct {
				Agent goldenAgentSummary `json:"agent"`
			}
			if err := rpc.call(ctx, "agent.get", map[string]any{
				"run_id": agent.runID, "agent_id": agent.summary.AgentID, "flow_instance": agent.summary.FlowInstance,
			}, &detail); err != nil {
				return false, err
			}
			if detail.Agent != agent.summary {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("wait for exact retained idle agents: %v; expected=%#v last agent.list=%#v", err, expected, agents)
	}
}

func assertGoldenTurns(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string, events []goldenEvent, entities goldenEntitySet, candidateIDs []string, replayed map[string]goldenEvent) {
	t.Helper()
	type turnExpectation struct {
		agentID     string
		eventName   string
		interrupted bool
	}
	wantByTrigger := map[string]turnExpectation{}
	addTrigger := func(event goldenEvent, agentID string) {
		goldenDeliveryFor(t, event, "agent", agentID)
		if event.EventID == "" || wantByTrigger[event.EventID] != (turnExpectation{}) {
			t.Fatalf("agent trigger event has empty or duplicate identity: %#v", event)
		}
		wantByTrigger[event.EventID] = turnExpectation{agentID: agentID, eventName: event.EventName}
	}
	addTrigger(goldenSingleNamedEvent(t, events, "scout/scout.work.requested"), "scout-worker")
	for _, candidateID := range candidateIDs {
		addTrigger(goldenSingleNamedEvent(t, events, entities.candidates[candidateID].FlowInstance+"/candidate.work.requested"), "candidate-worker")
	}
	for _, before := range replayed {
		addTrigger(before, before.Deliveries[0].SubscriberID)
		expectation := wantByTrigger[before.EventID]
		expectation.interrupted = true
		wantByTrigger[before.EventID] = expectation
	}

	conversations := listGoldenConversations(t, ctx, rpc, runID)
	successfulConversations := 0
	seenSessions := map[string]bool{}
	seenTriggers := map[string]int{}
	for _, conversation := range conversations {
		if conversation.SessionID == "" || seenSessions[conversation.SessionID] || conversation.RunID != runID || conversation.TurnCount != 1 || conversation.MessageCount != 1 || conversation.ExecutionMode != "mock" {
			t.Errorf("conversation = %#v, want unique session, exact run, and one mock turn", conversation)
		}
		seenSessions[conversation.SessionID] = true
		turns := listGoldenTurns(t, ctx, rpc, conversation.SessionID)
		if len(turns) != 1 || turns[0].ExecutionMode != "mock" || turns[0].Ordinal != 1 {
			t.Errorf("conversation %s turns = %#v, want one exact mock turn", conversation.SessionID, turns)
			continue
		}
		var exact struct {
			Session goldenConversation `json:"session"`
			Turn    goldenTurn         `json:"turn"`
		}
		if err := rpc.call(ctx, "conversation.get_turn", map[string]any{"session_id": conversation.SessionID, "turn_id": turns[0].TurnID}, &exact); err != nil {
			t.Fatal(err)
		}
		if exact.Session != conversation || !reflect.DeepEqual(exact.Turn, turns[0]) {
			t.Fatalf("conversation.get_turn differs from full-session list/page: list=%+v page=%+v exact=%+v", conversation, turns, exact)
		}
		expectation, ok := wantByTrigger[turns[0].TriggerEventID]
		if !ok || conversation.AgentID != expectation.agentID || turns[0].TriggerEventType != expectation.eventName {
			t.Errorf("conversation %s turn = %#v agent=%q, want exact routed trigger %#v", conversation.SessionID, turns[0], conversation.AgentID, expectation)
		}
		if !expectation.interrupted {
			successfulConversations++
		}
		if turns[0].ParseOK == expectation.interrupted || (turns[0].Failure != nil) != expectation.interrupted {
			t.Errorf("conversation %s turn = %#v, want interrupted=%t", conversation.SessionID, turns[0], expectation.interrupted)
		}
		if expectation.interrupted && turns[0].Failure != nil &&
			(turns[0].Failure.SchemaVersion != "platform.failure/v1" || turns[0].Failure.Class != "platform.outcome_uncertain" ||
				turns[0].Failure.Component != "external-effects" || turns[0].Failure.Operation != "startup_reconcile" ||
				turns[0].Failure.Detail.Code != "effect_recovery_outcome_unconfirmed") {
			t.Errorf("interrupted conversation lost its canonical recovery failure: %#v", turns[0])
		}
		seenTriggers[turns[0].TriggerEventID]++
	}
	if successfulConversations != len(candidateIDs)+1 {
		t.Errorf("successful conversation count = %d, want exactly one scout and %d candidate conversations", successfulConversations, len(candidateIDs))
	}
	for triggerID, expectation := range wantByTrigger {
		// The public SQLite list omits terminated stateless audits. Dead-letter
		// history is checked separately; every visible turn still has an exact owner.
		if seenTriggers[triggerID] > 1 || (!expectation.interrupted && seenTriggers[triggerID] != 1) {
			t.Errorf("concrete mock agent %s trigger %s (%s) turn count = %d, want 1", expectation.agentID, triggerID, expectation.eventName, seenTriggers[triggerID])
		}
	}
}

func listGoldenConversations(t *testing.T, ctx context.Context, rpc *releaseRPCClient, runID string) []goldenConversation {
	t.Helper()
	var all []goldenConversation
	cursor := ""
	seenCursors := map[string]bool{}
	for {
		params := map[string]any{"run_id": runID, "limit": 2}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var page struct {
			Conversations []goldenConversation `json:"conversations"`
			NextCursor    string               `json:"next_cursor"`
		}
		if err := rpc.call(ctx, "conversation.list", params, &page); err != nil {
			t.Fatal(err)
		}
		all = append(all, page.Conversations...)
		if page.NextCursor == "" {
			return all
		}
		if seenCursors[page.NextCursor] {
			t.Fatalf("conversation.list repeated cursor %q", page.NextCursor)
		}
		seenCursors[page.NextCursor] = true
		cursor = page.NextCursor
	}
}

type goldenTurn struct {
	TurnID           string                 `json:"turn_id"`
	ExecutionMode    string                 `json:"execution_mode"`
	Ordinal          int                    `json:"ordinal"`
	TriggerEventID   string                 `json:"trigger_event_id"`
	TriggerEventType string                 `json:"trigger_event_type"`
	ParseOK          bool                   `json:"parse_ok"`
	Failure          *goldenRecoveryFailure `json:"failure"`
}

func listGoldenTurns(t *testing.T, ctx context.Context, rpc *releaseRPCClient, sessionID string) []goldenTurn {
	t.Helper()
	var all []goldenTurn
	cursor := ""
	seenCursors := map[string]bool{}
	seenTurns := map[string]bool{}
	for {
		params := map[string]any{"session_id": sessionID, "limit": 1}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var page struct {
			Conversation goldenConversation `json:"conversation"`
			Turns        []goldenTurn       `json:"turns"`
			NextCursor   string             `json:"next_cursor"`
		}
		if err := rpc.call(ctx, "conversation.list_turns", params, &page); err != nil {
			t.Fatal(err)
		}
		if page.Conversation.SessionID != sessionID || page.Conversation.MessageCount != 1 {
			t.Fatalf("conversation.list_turns did not retain the full transcript count: %+v", page.Conversation)
		}
		for _, turn := range page.Turns {
			if turn.TurnID == "" || seenTurns[turn.TurnID] {
				t.Fatalf("conversation.list_turns returned malformed or duplicate row %#v", turn)
			}
			seenTurns[turn.TurnID] = true
			all = append(all, turn)
		}
		if page.NextCursor == "" {
			return all
		}
		if seenCursors[page.NextCursor] {
			t.Fatalf("conversation.list_turns repeated cursor %q", page.NextCursor)
		}
		seenCursors[page.NextCursor] = true
		cursor = page.NextCursor
	}
}

func assertGoldenAgentStartEvents(t *testing.T, events []goldenEvent, entities goldenEntitySet, restarted bool) {
	t.Helper()
	want := map[string]bool{
		"scout-worker\x00" + entities.scout.FlowInstance: true,
	}
	for _, entity := range entities.candidates {
		want["candidate-worker\x00"+entity.FlowInstance] = true
	}
	seen := map[string]int{}
	for _, event := range events {
		if event.EventName != "platform.agent_started" {
			continue
		}
		agentID, _ := event.Payload["agent_id"].(string)
		flowInstance, _ := event.Payload["flow_instance"].(string)
		key := agentID + "\x00" + flowInstance
		if !want[key] {
			t.Errorf("platform.agent_started carried unexpected concrete identity %#v", event.Payload)
			continue
		}
		if event.Payload["llm_backend"] != "mock" || event.Payload["resolved_llm_provider"] != "mock" ||
			event.Payload["resolved_llm_transport"] != "cli" {
			t.Errorf("platform.agent_started for %q = %#v, want workspace-worker mock execution", key, event.Payload)
		}
		seen[key]++
	}
	for key := range want {
		if seen[key] == 0 || (!restarted && seen[key] != 1) {
			t.Errorf("platform.agent_started count for %q = %d, want %s", key, seen[key], map[bool]string{true: "at least 1", false: "1"}[restarted])
		}
	}
}

func assertGoldenRoutePayloads(t *testing.T, events []goldenEvent, entities goldenEntitySet, candidateIDs []string) {
	t.Helper()
	payloadCandidateIDs := goldenPayloadCandidateIDs(candidateIDs)
	search := goldenSingleNamedEvent(t, events, "search.requested")
	assertGoldenExactPayload(t, search, map[string]any{"query": "golden workload", "candidate_ids": payloadCandidateIDs})
	assertGoldenSingleDelivery(t, search, "node", "search-intake", "existing_entity", ".", entities.root)

	scoutRequested := goldenSingleNamedEvent(t, events, "scout.requested")
	assertGoldenExactPayload(t, scoutRequested, map[string]any{"query": "golden workload", "candidate_ids": payloadCandidateIDs})
	assertGoldenSingleDelivery(t, scoutRequested, "node", "scout-intake", "existing_entity", "scout", entities.scout)

	scoutWork := goldenSingleNamedEvent(t, events, "scout/scout.work.requested")
	assertGoldenExactPayload(t, scoutWork, map[string]any{"query": "golden workload", "candidate_ids": payloadCandidateIDs})
	assertGoldenSingleEntitylessAgentDelivery(t, scoutWork, "scout-worker", "scout", entities.scout)

	scoutCompleted := goldenSingleNamedEvent(t, events, "scout/scout.completed")
	assertGoldenExactPayload(t, scoutCompleted, map[string]any{
		"batch_id":      "golden-batch",
		"candidate_ids": payloadCandidateIDs,
	})
	if len(scoutCompleted.Deliveries) != 2 || scoutCompleted.EntityID != "" {
		t.Errorf("mixed scout completion = %#v, want two independently targeted deliveries and no singular entity projection", scoutCompleted)
	}
	assertGoldenDeliveryToEntity(t, scoutCompleted, "node", "scout-completion", "existing_entity", "scout", entities.scout)
	assertGoldenDeliveryToEntity(t, scoutCompleted, "node", "scout-collector", "existing_entity", ".", entities.root)

	candidateRequested := goldenNamedEvents(t, events, "candidate.requested", len(candidateIDs))
	for _, candidateID := range candidateIDs {
		entity := entities.candidates[candidateID]
		requested := goldenCandidateEvent(t, candidateRequested, candidateID)
		assertGoldenCandidatePayload(t, requested, candidateID, false)
		assertGoldenSingleDelivery(t, requested, "node", "candidate-intake", "materializing_entity", "candidate", entity)

		work := goldenSingleNamedEvent(t, events, entity.FlowInstance+"/candidate.work.requested")
		assertGoldenCandidatePayload(t, work, candidateID, false)
		assertGoldenSingleDelivery(t, work, "agent", "candidate-worker", "existing_entity", "candidate", entity)

		analyzed := goldenSingleNamedEvent(t, events, entity.FlowInstance+"/candidate.analyzed")
		assertGoldenCandidatePayload(t, analyzed, candidateID, true)
		assertGoldenSingleDelivery(t, analyzed, "node", "candidate-completion", "existing_entity", "candidate", entity)

		completed := goldenSingleNamedEvent(t, events, entity.FlowInstance+"/candidate.completed")
		assertGoldenCandidatePayload(t, completed, candidateID, true)
		assertGoldenSingleDelivery(t, completed, "node", "candidate-collector", "existing_entity", ".", entities.root)
	}
}

func assertGoldenJoinContinuation(t *testing.T, ctx context.Context, rpc *releaseRPCClient, observed []goldenEvent, entities goldenEntitySet) {
	t.Helper()
	completion := goldenSingleNamedEvent(t, observed, "platform.join_complete")
	scout := goldenSingleNamedEvent(t, observed, "scout/scout.completed")
	entryDelivery := goldenNodeDeliveryForTarget(t, scout, "scout-collector", "existing_entity", ".", entities.root)
	const scoutNodeKey = "Lg.c2NvdXQtY29sbGVjdG9y"
	const collectorNodeKey = "Lg.Y2FuZGlkYXRlLWNvbGxlY3Rvcg"
	if entryDelivery.SubscriberID != scoutNodeKey {
		t.Fatalf("join entry delivery has foreign root owner: %q", entryDelivery.SubscriberID)
	}
	// Characterized identity of this fixture's scouting -> collecting transition.
	// The process test checks wire evidence; it does not compile an in-process oracle.
	const collectingTransition = "transition:1c1b19802675aed7db4fab06bcffbf688ca5ed66eeea050adffca0c8b03ede28"
	entry := map[string]any{
		"life":   float64(1),
		"run_id": completion.RunID, "flow_scope": ".", "instance_id": completion.RunID,
		"instance_path": entities.root.FlowInstance, "entity_id": entities.root.EntityID, "stage": "collecting",
		"cause": "delivery", "event_id": scout.EventID, "occurrence_id": entryDelivery.DeliveryID, "transition_id": collectingTransition,
	}
	wantHandle := map[string]any{"kind": "join_complete", "join": map[string]any{
		"mode": "arrival", "node": map[string]any{"flow_path": ".", "node_id": "candidate-collector"},
		"handler_event": "candidate.completed", "stage": "collecting", "stage_entry": entry,
	}}
	wantPayload := map[string]any{"timer_handle": wantHandle}
	assertGoldenExactPayload(t, completion, wantPayload)
	var detail struct {
		Entity      goldenEntitySummary `json:"entity"`
		Accumulated map[string]any      `json:"accumulated"`
	}
	if err := rpc.call(ctx, "entity.get", map[string]any{"run_id": completion.RunID, "entity_id": entities.root.EntityID}, &detail); err != nil {
		t.Fatal(err)
	}
	bucket, ok := detail.Accumulated["handler_joins:"+collectorNodeKey].(map[string]any)
	if !ok || detail.Entity.EntityID != entities.root.EntityID || detail.Entity.RunID != completion.RunID {
		t.Fatalf("root join readback has missing/foreign ownership: %#v", detail)
	}
	activations, ok := bucket["handler_joins"].(map[string]any)
	if !ok || len(activations) != 1 {
		t.Fatalf("root join activation count = %#v, want one retained exact entry", bucket)
	}
	for key, value := range activations {
		arm, ok := value.(map[string]any)
		if !ok || key == "" || !reflect.DeepEqual(arm["timer_handle"], wantHandle) || arm["status"] != "closed" ||
			arm["close_reason"] != "complete" || arm["outcome_fired"] != true || arm["outcome_pending"] == true {
			t.Fatalf("durable join handle/entry/closure = %#v, want exact published handle and once-fired completion", value)
		}
	}
	if completion.Source != "runtime.generic_schedule" || completion.ProducerType != "platform" ||
		completion.ExecutionMode != "mock" || completion.SourceEventID != "" {
		t.Errorf("join continuation producer/lineage = %#v, want canonical mock generic-schedule occurrence", completion)
	}
	occurrenceID, err := uuid.Parse(completion.EventID)
	if err != nil || occurrenceID.Version() != 5 || completion.EventID == scout.EventID || completion.CreatedAt.IsZero() ||
		scout.CreatedAt.IsZero() || completion.CreatedAt.Before(scout.CreatedAt) {
		t.Errorf("join continuation occurrence identity/time = %s/%s, entry event=%s/%s", completion.EventID, completion.CreatedAt, scout.EventID, scout.CreatedAt)
	}
	assertGoldenSingleDelivery(t, completion, "node", "candidate-collector", "existing_entity", ".", entities.root)
	delivery := goldenNodeDeliveryForTarget(t, completion, "candidate-collector", "existing_entity", ".", entities.root)
	if delivery.SubscriberID != collectorNodeKey {
		t.Errorf("join continuation subscriber = %q, want exact root node %q", delivery.SubscriberID, collectorNodeKey)
	}
}

func goldenPayloadCandidateIDs(candidateIDs []string) []any {
	values := make([]any, len(candidateIDs))
	for index, candidateID := range candidateIDs {
		values[index] = candidateID
	}
	return values
}

func goldenNamedEvents(t *testing.T, events []goldenEvent, name string, want int) []goldenEvent {
	t.Helper()
	var matches []goldenEvent
	for _, event := range events {
		if event.EventName == name {
			matches = append(matches, event)
		}
	}
	if len(matches) != want {
		t.Fatalf("event %s count = %d, want %d", name, len(matches), want)
	}
	return matches
}

func goldenSingleNamedEvent(t *testing.T, events []goldenEvent, name string) goldenEvent {
	t.Helper()
	return goldenNamedEvents(t, events, name, 1)[0]
}

func goldenCandidateEvent(t *testing.T, events []goldenEvent, candidateID string) goldenEvent {
	t.Helper()
	var matches []goldenEvent
	for _, event := range events {
		if event.Payload["candidate_id"] == candidateID {
			matches = append(matches, event)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("candidate %s event matches = %#v, want exactly one", candidateID, matches)
	}
	return matches[0]
}

func assertGoldenCandidatePayload(t *testing.T, event goldenEvent, candidateID string, requireSummary bool) {
	t.Helper()
	want := map[string]any{
		"batch_id":     "golden-batch",
		"candidate_id": candidateID,
	}
	if requireSummary {
		want["summary"] = "analysis-" + candidateID
	}
	assertGoldenExactPayload(t, event, want)
}

func assertGoldenExactPayload(t *testing.T, event goldenEvent, want map[string]any) {
	t.Helper()
	if !reflect.DeepEqual(event.Payload, want) {
		t.Errorf("event %s payload = %#v, want exact payload %#v", event.EventName, event.Payload, want)
	}
}

func assertGoldenSingleDelivery(t *testing.T, event goldenEvent, subscriberType, subscriberID, kind, flowID string, entity goldenEntitySummary) {
	t.Helper()
	if len(event.Deliveries) != 1 {
		t.Errorf("event %s deliveries = %#v, want one exact %s/%s delivery", event.EventName, event.Deliveries, subscriberType, subscriberID)
	}
	if event.EntityID != entity.EntityID {
		t.Errorf("event %s entity_id = %q, want singular target entity %q", event.EventName, event.EntityID, entity.EntityID)
	}
	assertGoldenDeliveryToEntity(t, event, subscriberType, subscriberID, kind, flowID, entity)
}

func assertGoldenSingleEntitylessAgentDelivery(t *testing.T, event goldenEvent, subscriberID, flowID string, entity goldenEntitySummary) {
	t.Helper()
	if len(event.Deliveries) != 1 || event.EntityID != "" {
		t.Errorf("event %s = %#v, want one exactly entityless agent delivery", event.EventName, event)
	}
	delivery := goldenDeliveryFor(t, event, "agent", subscriberID)
	want := goldenDeliveryTarget{Kind: "entityless_receiver", FlowID: flowID, FlowInstance: entity.FlowInstance}
	if delivery.Target != want {
		t.Errorf("event %s static agent delivery target = %#v, want exact entityless actor target %#v", event.EventName, delivery.Target, want)
	}
}

func assertGoldenDeliveryToEntity(t *testing.T, event goldenEvent, subscriberType, subscriberID, kind, flowID string, entity goldenEntitySummary) {
	t.Helper()
	var delivery goldenEventDelivery
	if subscriberType == "node" {
		delivery = goldenNodeDeliveryForTarget(t, event, subscriberID, kind, flowID, entity)
	} else {
		delivery = goldenDeliveryFor(t, event, subscriberType, subscriberID)
	}
	target := delivery.Target
	if target.Kind != kind || target.FlowID != flowID || target.FlowInstance != entity.FlowInstance || target.EntityID != entity.EntityID {
		t.Errorf("event %s %s/%s target = %#v, want %s %s/%s/%s", event.EventName, subscriberType, subscriberID, target, kind, flowID, entity.FlowInstance, entity.EntityID)
	}
}

func goldenDeliveryFor(t *testing.T, event goldenEvent, subscriberType, subscriberID string) goldenEventDelivery {
	t.Helper()
	var matches []goldenEventDelivery
	for _, delivery := range event.Deliveries {
		if delivery.SubscriberType == subscriberType && delivery.SubscriberID == subscriberID {
			matches = append(matches, delivery)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("event %s %s/%s delivery matches = %#v, want exactly one", event.EventName, subscriberType, subscriberID, matches)
	}
	return matches[0]
}

func goldenNodeDeliveryForTarget(t *testing.T, event goldenEvent, subscriberID, kind, flowID string, entity goldenEntitySummary) goldenEventDelivery {
	t.Helper()
	var matches []goldenEventDelivery
	for _, delivery := range event.Deliveries {
		if delivery.SubscriberType != "node" {
			continue
		}
		nodeID, err := goldenCanonicalNodeID(delivery.SubscriberID)
		if err != nil {
			t.Fatalf("event %s returned invalid canonical node subscriber %q: %v", event.EventName, delivery.SubscriberID, err)
		}
		target := delivery.Target
		if nodeID == subscriberID && target.Kind == kind && target.FlowID == flowID &&
			target.FlowInstance == entity.FlowInstance && target.EntityID == entity.EntityID {
			matches = append(matches, delivery)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("event %s node %s target %s/%s/%s delivery matches = %#v, want exactly one", event.EventName, subscriberID, flowID, entity.FlowInstance, entity.EntityID, matches)
	}
	return matches[0]
}

func goldenCanonicalNodeID(key string) (string, error) {
	parts := strings.Split(key, ".")
	if len(parts) != 2 {
		return "", fmt.Errorf("canonical node key has %d coordinates, want flow path and node", len(parts))
	}
	decoded := make([]string, len(parts))
	for index, coordinate := range parts {
		value, err := base64.RawURLEncoding.DecodeString(coordinate)
		if err != nil {
			return "", fmt.Errorf("decode coordinate %d: %w", index, err)
		}
		if base64.RawURLEncoding.EncodeToString(value) != coordinate {
			return "", fmt.Errorf("coordinate %d is not canonical base64url", index)
		}
		decoded[index] = string(value)
	}
	if decoded[0] == "" || decoded[1] == "" {
		return "", fmt.Errorf("canonical node key requires flow path and node identity")
	}
	return decoded[1], nil
}

func TestGoldenAgentWorkloadFixtureHasSingleMockOwner(t *testing.T) {
	assertGoldenFixtureHasSingleMockOwner(t)
}

func TestGoldenProcessEnvironmentDoesNotResolveExternalExecutables(t *testing.T) {
	env := goldenProcessEnv(t, t.TempDir(), "", 0)
	assertGoldenProcessHasNoExternalExecutables(t, env)
	for _, entry := range env {
		if strings.HasPrefix(entry, "CLAUDE_CODE_OAUTH_TOKEN=") || strings.HasPrefix(entry, "ANTHROPIC_API_KEY=") {
			t.Fatalf("golden process environment carries an LLM credential: %s", entry)
		}
	}
}

func TestGoldenContinuousProofProfileSelection(t *testing.T) {
	for _, test := range []struct {
		profile    string
		continuous bool
	}{
		{profile: ""},
		{profile: "core"},
		{profile: "lifecycle"},
		{profile: "full", continuous: true},
	} {
		name := test.profile
		if name == "" {
			name = "raw"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv(goldenProofProfileEnv, test.profile)
			profile, continuous := goldenContinuousProofProfile(t)
			if profile != test.profile || continuous != test.continuous {
				t.Fatalf("golden profile = %q/%t, want %q/%t", profile, continuous, test.profile, test.continuous)
			}
		})
	}
}
