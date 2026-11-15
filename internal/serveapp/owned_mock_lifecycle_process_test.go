package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	runtimepublicingress "github.com/division-sh/swarm/internal/runtime/publicingress"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
	"github.com/division-sh/swarm/internal/store/devscratch"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

// This entry exists only in a go test -c binary. The parent owns retained roots
// and credentials across children; production swarm cannot parse this input.
func TestOwnedMockLifecycleProcessEntry(t *testing.T) {
	runOwnedMockLifecycleProcessEntry(t, nil)
}

func runOwnedMockLifecycleProcessEntry(t *testing.T, observer lifecycleprobe.Observer) {
	t.Helper()
	if raw := os.Getenv("SWARM_TEST_INTERNAL_ACTIVITY_RECOVERY_CUT"); raw != "" {
		holdActivityRecoveryJournalCut(t, raw)
		return
	}
	if raw := os.Getenv("SWARM_TEST_INTERNAL_GOLDEN_CRASH_OBSERVATION"); raw != "" {
		if err := observeGoldenCrashCut(t.Context(), raw, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	raw := os.Getenv("SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST")
	if raw == "" {
		t.Skip("internal retained lifecycle child; launched by its parent proof")
	}
	var request struct {
		ConfigPath           string
		Source               string
		StoredHash           string
		Live                 bool
		Store                string
		Dev                  bool
		APIPort              int
		Token                string
		ShutdownGrace        time.Duration
		PublicWebhookBaseURL string
		PublicWebhookListen  string
		PublicWebhookFD      int
	}
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		t.Fatal(err)
	}
	if request.Token == "" || request.APIPort < 0 || request.APIPort > 65535 || request.ShutdownGrace <= 0 {
		t.Fatal("internal lifecycle child requires a valid listener port and exact parent auth facts")
	}
	if !request.Live && (request.PublicWebhookBaseURL != "" || request.PublicWebhookListen != "") {
		t.Fatal("mock-only retained lifecycle cannot own public exposure or registration")
	}
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	opts := cliapp.DefaultServeOptions()
	opts.SourceRoot, opts.ConfigPath, opts.StoreMode = request.Source, request.ConfigPath, request.Store
	opts.StoreModeSet = request.Store != ""
	opts.Dev, opts.NoFeed = request.Dev, request.Dev
	opts.APIListenAddr, opts.MCPListenAddr = fmt.Sprintf("127.0.0.1:%d", request.APIPort), "127.0.0.1:0"
	opts.Output, opts.ErrorOutput = os.Stdout, os.Stderr
	opts.NoColor, opts.SelfCheck = true, true
	opts.ShutdownGrace = request.ShutdownGrace
	opts.TestLifecycleProbe = observer
	opts.PublicWebhookBaseURL, opts.PublicWebhookListen = request.PublicWebhookBaseURL, request.PublicWebhookListen
	if request.PublicWebhookFD != 0 {
		if request.PublicWebhookFD != 3 || !request.Live || request.PublicWebhookListen == "" {
			t.Fatal("bound public listener requires the retained live child and exact descriptor")
		}
		file := os.NewFile(uintptr(request.PublicWebhookFD), "retained-public-webhook-listener")
		if file == nil {
			t.Fatal("retained public webhook descriptor is unavailable")
		}
		opts.PublicWebhookListener = channelOnboardingListenerFromFile(t, file)
		defer opts.PublicWebhookListener.Close()
		if opts.PublicWebhookListener.Addr().String() != request.PublicWebhookListen {
			t.Fatal("retained public webhook listener does not match its advertised address")
		}
	}
	posture := executionposture.MockOnly
	if request.Live {
		posture = executionposture.Live
	}
	t.Logf("proof_surface=H internal retained lifecycle posture=%s; not public serve or private test", posture)
	code, err := runOwnedLifecycle(ctx, root, root, opts,
		apiv1.AuthTokenResolution{Tokens: []string{request.Token}, Explicit: true, Source: "internal-lifecycle-parent"}, posture, request.StoredHash)
	if err != nil || code != 0 {
		t.Fatalf("internal lifecycle exit=%d: %v", code, err)
	}
}

// Exercise the real early native recovery owner without introducing a release
// binary hook. The parent kills this child after the acknowledged journal write.
func holdActivityRecoveryJournalCut(t *testing.T, raw string) {
	t.Helper()
	var request struct{ Backend, ConfigPath, SQLitePath, RequestID string }
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		t.Fatal("decode activity recovery cut request")
	}
	id := uuid.NewString()
	ctx := runtimeauthoractivity.WithScope(t.Context(), runtimeauthoractivity.RuntimeScope(id))
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := cliapp.LoadRuntimeConfigWithOptions(cliapp.RuntimeConfigLoadOptions{RepoRoot: root, ExplicitPath: request.ConfigPath})
	if err != nil {
		t.Fatal("load activity recovery cut store configuration")
	}
	selection, err := storebackend.Resolve(storebackend.Input{RepoRoot: root, FlagBackend: request.Backend, FlagBackendSet: true, ConfigSQLitePath: request.SQLitePath})
	if err != nil {
		t.Fatal(err)
	}
	owner, err := buildStoresForServe(ctx, selection, loaded.Config)
	if err != nil {
		t.Fatal("open activity recovery cut's selected store")
	}
	t.Cleanup(func() { _ = owner.CloseUnactivated() })
	if _, err := initializeServePlatformStateStores(ctx, owner.Schema()); err != nil {
		t.Fatal("accept activity recovery cut's original schema:", err)
	}
	capability, err := owner.StartupOwnership().AcquireProcessCapability(ctx, startupownership.AcquireRequest{
		OwnerID: "activity-recovery-cut:" + id, BootID: uuid.NewString(), RuntimeInstanceID: id,
	})
	if err != nil {
		t.Fatal("acquire activity recovery cut possession:", err)
	}
	t.Cleanup(func() { _ = capability.Release(context.Background()) })
	ctx, err = startupownership.WithProcessMutationAuthority(ctx, capability)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := startupownership.ReconcileDisplacedHTTPActivities(ctx, capability)
	if err != nil || len(summary.Results) != 1 || summary.Results[0].RequestEventID != request.RequestID || summary.Results[0].Status != "uncertain" {
		t.Fatalf("exact native recovery cut result count=%d: %v", len(summary.Results), err)
	}
	fmt.Println("recovery journal committed " + request.RequestID)
	<-ctx.Done()
}

// The existing compiled child keeps native inspection outside releasee2e.
// Only run-scoped identity/state/timing evidence crosses back; the child never
// admits a runtime.
func observeGoldenCrashCut(ctx context.Context, raw string, out io.Writer) (retErr error) {
	var request struct{ Kind, Backend, Location, RunID, Source string }
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		return err
	}
	if request.Kind == "terminal_drift" {
		return observeGoldenTerminalDrift(ctx, request.Backend, request.Location, request.RunID, request.Source, out)
	}
	if request.Kind != "" {
		return errors.New("unknown golden native observation kind")
	}
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(request.Backend, request.Location)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, inspection.Close()) }()
	var observed storetest.ManagedTurnEffectStorage
	var observedAt time.Time
	err = inspection.InspectSnapshot(ctx, func(scoped context.Context) (err error) {
		observed, err = storetest.ReadManagedTurnEffectStorage(scoped, inspection, request.RunID, "")
		observedAt = time.Now().UTC()
		return err
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Active, Launched int
		ObservedAt       time.Time
		Storage          storetest.ManagedTurnEffectStorage
	}{observed.ActiveProviderAttempts, observed.LaunchedCandidateWorkAttempts, observedAt, observed})
}

func observeGoldenTerminalDrift(ctx context.Context, backend, location, runID, source string, out io.Writer) (retErr error) {
	_, bundle, err := cliapp.NewSwarmWorkflowModule(repoRootForTest(), source)
	if err != nil {
		return err
	}
	plans, err := cliapp.StateStoreSchemaPlans(bundle)
	if err != nil {
		return err
	}
	schema, err := cliapp.SchemaBootstrapRequest(bundle.Platform, plans.Platform)
	if err != nil {
		return err
	}
	selection := storebackend.Selection{Backend: storebackend.BackendSQLite, SQLitePath: location}
	if backend == "postgres" {
		selection.Backend = storebackend.BackendPostgres
	} else if backend != "sqlite" {
		return errors.New("unsupported golden native inspection backend")
	}
	inspection, err := storeselected.OpenAdmissionInspection(ctx, storeselected.AuthorityRequest{Selection: selection, PostgresDSN: location})
	if err != nil {
		return err
	}
	var report mutationlog.DriftReport
	_, err = inspection.Inspect(ctx, schema, func(snapshot *storeselected.AdmissionSnapshot) error {
		var err error
		report, err = snapshot.InspectRunMutationDrift(ctx, runID)
		return err
	})
	if err := errors.Join(err, inspection.Close()); err != nil {
		return err
	}
	if report.RunID != runID || report.EntitiesChecked <= 0 || len(report.Rows) != 0 {
		return errors.New("terminal golden store has mismatched scope or native mutation drift")
	}
	return json.NewEncoder(out).Encode(struct {
		Backend, Location, RunID, Source string
		EntitiesChecked                  int
		Rows                             []mutationlog.DriftRow
	}{backend, location, report.RunID, source, report.EntitiesChecked, report.Rows})
}

// The test caller owns source selection and explicit execution posture. Retained
// live-node recovery must not relabel existing work as mock-only execution.
func runOwnedLifecycle(ctx context.Context, root, retainedRoot string, opts cliapp.ServeOptions, auth apiv1.AuthTokenResolution, posture executionposture.Posture, storedHash string, providerStore ...func(runtimecredentials.Store) runtimecredentials.Store) (int, error) {
	return runOwnedLifecycleWithStopClock(ctx, root, retainedRoot, opts, auth, posture, storedHash, nil, providerStore...)
}

func runOwnedLifecycleWithStopClock(ctx context.Context, root, retainedRoot string, opts cliapp.ServeOptions, auth apiv1.AuthTokenResolution, posture executionposture.Posture, storedHash string, clock serveStopClock, providerStore ...func(runtimecredentials.Store) runtimecredentials.Store) (int, error) {
	return runOwnedLifecycleWithFlowReconciler(ctx, root, retainedRoot, opts, auth, posture, storedHash, clock, reconcileServeFlowRuns, providerStore...)
}

func runOwnedLifecycleWithFlowReconciler(ctx context.Context, root, retainedRoot string, opts cliapp.ServeOptions, auth apiv1.AuthTokenResolution, posture executionposture.Posture, storedHash string, clock serveStopClock, reconcile func(context.Context, runtimerunlifecycle.FlowRunOwner, []serveRuntimeBundleContext) error, providerStore ...func(runtimecredentials.Store) runtimecredentials.Store) (int, error) {
	if storedHash != "" && (opts.SourceRoot != "" || opts.Dev) {
		return 1, errors.New("retained artifact proof requires one exact stored hash, no directory or dev scratch")
	}
	publicMode, publicEnabled, err := cliapp.ResolveServePublicIngressMode(opts, nil)
	if err != nil {
		return 1, err
	}
	if publicEnabled {
		if posture != executionposture.Live {
			return 1, errors.New("mock-only retained lifecycle cannot own public exposure or registration")
		}
		if err := runtimepublicingress.ValidateConfiguration(publicMode, opts.PublicWebhookBaseURL, opts.PublicWebhookListen); err != nil {
			return 1, err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	runtimeID := uuid.NewString()
	ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeID)
	ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.RuntimeScope(runtimeID))
	if posture == executionposture.MockOnly {
		scoped, err := scenarioexecution.WithPrivateHostScope(ctx, runtimeID)
		if err != nil {
			return 1, err
		}
		ctx = scoped
	}
	configResult, err := cliapp.LoadRuntimeConfigWithOptions(cliapp.RuntimeConfigLoadOptions{RepoRoot: root, ExplicitPath: opts.ConfigPath})
	if err != nil {
		return 1, err
	}
	cfg := configResult.Config
	cfg.Workspace.HostRoot = filepath.Join(retainedRoot, ".swarm", "lifecycle-workspaces")
	paths, err := cliapp.ResolveCLISourcePaths(root, cliapp.CLISourcePathOptions{SourceRoot: opts.SourceRoot, ConfigPath: opts.ConfigPath})
	if err != nil {
		return 1, err
	}
	base, err := cliapp.LoadConfiguredPlatformPackBase(root, configResult)
	if err != nil {
		return 1, err
	}
	bases, err := packartifact.NewPlatformPackBaseGenerationOwner(base)
	if err != nil {
		return 1, err
	}
	swarmDir := cliapp.CLISwarmDirResolution{Path: filepath.Join(retainedRoot, ".swarm"), Source: "internal-retained-lifecycle"}
	if len(providerStore) == 1 {
		swarmDir, err = cliapp.ResolveServeContextRegistrationSwarmDir(invocationRootForTest(root), opts)
		if err != nil {
			return 1, err
		}
	}
	local, err := cliapp.ResolveLocalRuntimeState(cliapp.LocalRuntimeStateOptions{
		RepoRoot: root, ResolvedPaths: paths, SwarmDir: swarmDir, Config: cfg,
		StoreMode: opts.StoreMode, StoreModeSet: opts.StoreModeSet, CreateDefaultDataSource: true, EnforceLegacySQLite: true,
	})
	if err != nil {
		return 1, err
	}
	opts.SourceRoot = paths.SourceRoot
	if opts.ShutdownGrace == 0 {
		opts.ShutdownGrace = 2 * time.Second
	}
	credentials, err := cliapp.BuildCredentialStore()
	if err != nil {
		return 1, err
	}
	providerCredentials, err := cliapp.BuildProviderCredentialStore()
	if err != nil {
		return 1, err
	}
	if len(providerStore) == 1 {
		providerCredentials = providerStore[0](providerCredentials)
	}
	managedCredentials, err := cliapp.BuildManagedCredentialStore()
	if err != nil {
		return 1, err
	}
	selection := local.StoreSelection
	var admitted *runtimecontracts.WorkflowContractBundle
	if storedHash != "" {
		if err := runtimecontracts.ValidateBundleHash(storedHash); err != nil {
			return 1, err
		}
		reader, err := buildStoresForServe(ctx, selection, cfg)
		if err != nil {
			return 1, err
		}
		specPath, err := cliapp.EmbeddedPlatformSpecPath()
		if err == nil {
			_, err = initializeServePlatformStateStores(ctx, reader.Schema())
		}
		if err != nil {
			return 1, errors.Join(err, reader.CloseUnactivated())
		}
		rooted, readErr := reader.SourceArtifactStore().ResolveUnboundRootedSource(ctx, storedHash)
		if err := errors.Join(readErr, reader.CloseUnactivated()); err != nil {
			return 1, err
		}
		if rooted.Admission().BundleHash() != storedHash {
			return 1, errors.New("retained artifact proof read a different source")
		}
		admitted, err = runtimecontracts.LoadWorkflowContractBundleFromRootedSource(root, rooted, specPath, runtimecontracts.WorkflowContractLoadOptions{
			PlatformPackBases: bases, AdmitPackInventory: packadmission.AdmitInventory,
		})
		if err != nil {
			return 1, err
		}
	}
	var scratch *devscratch.EpochAuthority
	if opts.Dev {
		coordinate, err := cliapp.ResolveDevScratch(local)
		if err != nil {
			return 1, err
		}
		selection = coordinate.Selection
		scratch, err = devscratch.Acquire(coordinate.Coordinate)
		if err != nil {
			return 1, err
		}
		if err := scratch.PrepareFreshStore(); err != nil {
			_ = scratch.AbortBeforeStoreOpen()
			return 1, err
		}
	}
	presenter := newServeLifecyclePresenter(opts)
	defer presenter.finish()
	if os.Getenv("SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST") != "" {
		stopEvidence := startOwnedLifecycleEvidence(presenter, opts.ErrorOutput)
		defer stopEvidence()
	}
	code := buildRuntimeHost(ctx, runtimeCompositionRequest{
		Purpose: posture, ProviderIngress: true,
		PublicIngressMode: publicMode, PublicIngressEnabled: publicEnabled,
		AdmittedBundle: admitted,
		Repo:           root, Options: opts, Config: configResult, ResolvedPaths: paths,
		LocalState: local, SwarmDir: swarmDir, StoreSelection: selection, MountSources: local.MountSources,
		PlatformPackBase: base, PlatformPackBases: bases,
		APIAuth:          auth,
		ScratchAuthority: scratch,
		Credentials:      credentials, ProviderCredentials: providerCredentials, ManagedCredentials: managedCredentials,
		Presenter: presenter, NoticePresentation: newServeNoticePresentationSink(presenter), Cancel: cancel,
		StopClock:     clock,
		BootStartedAt: time.Now().UTC(), RuntimeInstanceID: runtimeID,
		DataProjectionRoot: filepath.Join(swarmDir.Path, "lifecycle-data-projections"),
	}, reconcile)
	return code, nil
}

// The compiled proof child exposes bounded evidence only on its parent's signal.
// Snapshot the existing presentation owner before cleanup can block its rendering.
func startOwnedLifecycleEvidence(presenter *serveLifecyclePresenter, out io.Writer) func() {
	requests := make(chan os.Signal, 1)
	signal.Notify(requests, syscall.SIGUSR1)
	fmt.Fprintf(out, "lifecycle evidence available pid=%d\n", os.Getpid())
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-requests:
				writeOwnedLifecycleEvidence(presenter, out)
			}
		}
	}()
	return func() { signal.Stop(requests); close(stop); <-done }
}

func writeOwnedLifecycleEvidence(presenter *serveLifecyclePresenter, out io.Writer) {
	presenter.mu.Lock()
	var startupFailure string
	if failure := presenter.failure; failure != nil {
		startupFailure = fmt.Sprintf("step=%d name=%.256s status=%.256s detail=%.2048s", failure.Step, failure.Name, failure.Status, failure.Detail)
	}
	state := fmt.Sprintf("ready=%t failed=%t startup_failure=%s runtime_failure=%.2048s cleanup_error=%.2048s shutdown_error=%.2048s\n",
		presenter.ready, presenter.failed, startupFailure, fmt.Sprint(presenter.runtimeFailureErr), fmt.Sprint(presenter.cleanupErr), fmt.Sprint(presenter.shutdownErr))
	var phases []runtimepkg.BootProgressEvent
	for step := 1; step <= runtimepkg.BootProgressTotalSteps; step++ {
		if event, ok := presenter.bootEvents[step]; ok {
			phases = append(phases, event)
		}
	}
	presenter.mu.Unlock()
	fmt.Fprintf(out, "lifecycle evidence begin pid=%d\n%s", os.Getpid(), state)
	for _, phase := range phases {
		fmt.Fprintf(out, "phase=%d name=%s status=%s detail=%.2048s\n", phase.Step, phase.Name, phase.Status, phase.Detail)
	}
	stacks := make([]byte, 1<<20)
	n := runtime.Stack(stacks, true)
	_, _ = out.Write(stacks[:n])
	fmt.Fprintf(out, "\nlifecycle evidence end pid=%d stack_bytes=%d\n", os.Getpid(), n)
}

func TestOwnedLifecycleStartupEvidence(t *testing.T) {
	failure := runtimepkg.BootProgressEvent{Step: 1, Name: "controlled-startup", Detail: "original startup cause"}
	presenter := &serveLifecyclePresenter{
		failed: true, failure: &failure,
		bootEvents:        map[int]runtimepkg.BootProgressEvent{1: failure},
		runtimeFailureErr: errors.New("continuation cause"),
		cleanupErr:        errors.New("cleanup cause"), shutdownErr: errors.New("shutdown cause"),
	}
	var out bytes.Buffer
	writeOwnedLifecycleEvidence(presenter, &out)
	for _, want := range []string{"ready=false failed=true", "original startup cause", "continuation cause", "cleanup cause", "shutdown cause", "phase=1 name=controlled-startup", "TestOwnedLifecycleStartupEvidence", fmt.Sprintf("lifecycle evidence end pid=%d", os.Getpid())} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("evidence missing %q", want)
		}
	}
	presenter.cleanupErr = errors.New(strings.Repeat("x", 1<<20))
	out.Reset()
	writeOwnedLifecycleEvidence(presenter, &out)
	if strings.Contains(out.String(), strings.Repeat("x", 2049)) {
		t.Fatal("unbounded error in startup evidence")
	}
}

func ownedMockLifecycleRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	// The process cleanup registered below joins children before this restores
	// removal permission on its intentionally sealed data projection directories.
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

var ownedMockLifecycleProbes sync.Map // Exact subtest -> startup-only observer; never runtime authority.

func configureOwnedMockLifecycleProbe(t *testing.T, observer lifecycleprobe.Observer) {
	t.Helper()
	if observer == nil {
		t.Fatal("owned lifecycle observer is required")
	}
	if _, loaded := ownedMockLifecycleProbes.LoadOrStore(t, observer); loaded {
		t.Fatal("owned lifecycle observer already configured for this subtest")
	}
	t.Cleanup(func() { ownedMockLifecycleProbes.Delete(t) })
}

func TestOwnedMockLifecycleProbeStaysWithinExactSubtest(t *testing.T) {
	var scopes []*testing.T
	t.Run("concurrent_scopes", func(t *testing.T) {
		for _, name := range []string{"first", "second"} {
			t.Run(name, func(t *testing.T) {
				scopes = append(scopes, t)
				t.Parallel()
				probe := lifecycleprobe.New()
				configureOwnedMockLifecycleProbe(t, probe)
				if got, ok := ownedMockLifecycleProbes.Load(t); !ok || got != probe {
					t.Fatal("startup observer borrowed another subtest's configuration")
				}
				t.Run("unconfigured_child", func(t *testing.T) {
					if _, ok := ownedMockLifecycleProbes.Load(t); ok {
						t.Fatal("startup observer inferred from the parent subtest")
					}
				})
			})
		}
	})
	for _, scope := range scopes {
		if _, ok := ownedMockLifecycleProbes.Load(scope); ok {
			t.Fatal("startup observer survived its subtest cleanup")
		}
	}
}

func startOwnedMockLifecycleFollowUpRuntime(t *testing.T, opts cliapp.ServeOptions) (string, *runtimepkg.Runtime) {
	return startOwnedLifecycleFollowUpRuntime(t, opts, executionposture.MockOnly)
}

func startOwnedLifecycleFollowUpRuntime(t *testing.T, opts cliapp.ServeOptions, posture executionposture.Posture) (string, *runtimepkg.Runtime) {
	t.Helper()
	if observer, ok := ownedMockLifecycleProbes.Load(t); ok {
		if opts.TestLifecycleProbe != nil {
			t.Fatal("owned lifecycle observer conflicts with explicit startup options")
		}
		opts.TestLifecycleProbe = observer.(lifecycleprobe.Observer)
	}
	root := ownedMockLifecycleRoot(t)
	process := startOwnedLifecycleTestProcess(t, repoRootForTest(), root, opts, posture)
	process.waitForReadyLine()
	return "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc", servedTestProcessRuntime(t, process)
}

// Retained persistence proofs inject their parent-owned H session explicitly.
// This is not a public connected-test option or T command-lifetime proof.
func executeScenarioInOwnedLifecycle(t *testing.T, root string, args []string, endpoint string, out, errOut io.Writer, runtimes ...*runtimepkg.Runtime) int {
	t.Helper()
	t.Log("proof_surface=H scenario protocol on parent-owned lifecycle; not public private-test lifetime")
	if len(runtimes) != 1 || runtimes[0] == nil {
		t.Fatal("owned scenario requires its original runtime start owner")
	}
	rt := runtimes[0]
	ownedRuns := map[string]struct{}{}
	var ownedMu sync.Mutex
	source := rt.Options.WorkflowModule.SemanticSource()
	bundle, _ := semanticview.Bundle(source)
	return executeCLIFromWithRunners(context.Background(), root, args, out, errOut, nil,
		func(ctx context.Context, _ cliapp.TestSessionRequest, execute func(context.Context, cliapp.TestSessionEndpoint) error) error {
			return execute(ctx, cliapp.TestSessionEndpoint{APIServer: strings.TrimSuffix(endpoint, "/v1/rpc"), Token: apiv1.DefaultLoopbackAPIToken,
				StartScenario: func(ctx context.Context, params map[string]any) (string, error) {
					ctx, err := scenarioexecution.WithPrivateHostScope(ctx, rt.Options.RuntimeInstanceID)
					if err != nil {
						return "", err
					}
					var output *providertriggers.PublicationAdmission
					if eventName, _ := params["event_name"].(string); strings.HasPrefix(eventName, "inbound.") {
						payload, ok := params["payload"].(map[string]any)
						if !ok {
							return "", fmt.Errorf("private provider input requires an object payload")
						}
						_, admission, handled, err := rt.Options.ProviderTriggerCatalog.IssuePrivateTestPublication(ctx, rt.Options.SourceArtifactFact.BundleHash(), ".", uuid.NewString(), eventName, privateTestOperatorAccount(bundle, payload), payload, time.Now().UTC())
						if err != nil {
							return "", err
						}
						if handled {
							output = &admission
						}
					}
					runID, err := apiv1.StartPrivateScenario(ctx, apiv1.EventPublicationOptions{
						ExecutionPosture: rt.ExecutionPosture, Source: source,
						Bundle:       runtimecontracts.BundleIdentity{BundleHash: rt.Options.SourceArtifactFact.BundleHash()},
						Acknowledged: rt.Bus, SourceArtifact: rt.Bus, RecipientPlans: rt.Bus,
						EffectiveSourceIdentity: rt.EffectiveSourceIdentity, ScenarioProfileCatalog: rt.ScenarioProfileCatalog,
					}, params, time.Now().UTC(), output)
					if err == nil {
						ownedMu.Lock()
						ownedRuns[runID] = struct{}{}
						ownedMu.Unlock()
					}
					return runID, err
				},
				PublishProviderInput: func(ctx context.Context, params map[string]any) (cliapp.TestProviderPublication, bool, error) {
					var empty cliapp.TestProviderPublication
					eventName, _ := params["event_name"].(string)
					if !strings.HasPrefix(eventName, "inbound.") {
						return empty, false, nil
					}
					runID, _ := params["run_id"].(string)
					ownedMu.Lock()
					_, owned := ownedRuns[runID]
					ownedMu.Unlock()
					if !owned {
						return empty, true, fmt.Errorf("private provider input requires this test host's scenario run")
					}
					payload, ok := params["payload"].(map[string]any)
					if !ok {
						return empty, true, fmt.Errorf("private provider input requires an object payload")
					}
					ctx, err := scenarioexecution.WithPrivateHostScope(ctx, rt.Options.RuntimeInstanceID)
					if err != nil {
						return empty, true, err
					}
					if raw, ok := params["scenario_execution"].(map[string]any); ok {
						selector := scenarioexecution.Selector{
							ProfileID: fmt.Sprint(raw["profile_id"]), ProfileDigest: fmt.Sprint(raw["profile_digest"]),
							EffectiveSourceDigest: fmt.Sprint(raw["effective_source_digest"]),
						}
						profile, err := rt.ScenarioProfileCatalog.Resolve(selector)
						if err != nil {
							return empty, true, err
						}
						ctx, err = scenarioexecution.WithAdmittedProfile(ctx, profile)
						if err != nil {
							return empty, true, err
						}
					}
					key, _ := params["idempotency_key"].(string)
					eventID, handled, err := rt.InboundGateway.PublishPrivateTestProviderOutput(ctx, rt.Options.ProviderTriggerCatalog, rt.Options.SourceArtifactFact.BundleHash(), ".", runID, eventName, privateTestOperatorAccount(bundle, payload), payload, key, time.Now().UTC())
					return cliapp.TestProviderPublication{EventID: eventID, RunID: runID}, handled, err
				},
			})
		})
}
