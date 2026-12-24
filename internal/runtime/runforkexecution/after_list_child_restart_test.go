package runforkexecution

import (
	"context"
	"testing"
	"time"

	rootruntime "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
)

const (
	selectedSweepBeforeCommit = "retained_sweep_before_handoff"
	selectedSweepAfterCommit  = "retained_sweep_after_handoff"
)

func TestSelectedSweepFollowOnCrashRestartBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, cut := range []string{selectedSweepBeforeCommit, selectedSweepAfterCommit} {
				t.Run(cut, func(t *testing.T) { proveSelectedSweepRestart(t, backend, cut) })
			}
		})
	}
}

func proveSelectedSweepRestart(t *testing.T, backend, cut string) {
	t.Helper()
	var native startupownership.Store
	var reopen func() startupownership.Store
	var construct func() SelectedContractExecutionOwner
	var dsn string
	if backend == "sqlite" {
		s, again := storetest.StartSQLiteRuntimeStoreWithReopen(t, context.Background())
		native, dsn = s, s.Path()
		reopen = func() startupownership.Store { s = again(); return s }
		construct = func() SelectedContractExecutionOwner { return newSelectedContractSQLiteExecutionOwnerForTest(t, s) }
	} else {
		dsn = testutil.StartPostgresDSN(t)
		s, again := storetest.StartPostgresRuntimeStoreWithReopen(t, dsn)
		native = s
		reopen = func() startupownership.Store { s = again(); return s }
		construct = func() SelectedContractExecutionOwner { return newSelectedContractExecutionOwnerForTest(t, s) }
	}
	checkpoint := killSelectedForkAtCheckpoint(t, backend, dsn, cut)
	ctx := runForkTestContext(t)
	park := checkpoint.Parked
	if park == nil || len(park.DeliveryIDs) != 1 {
		t.Fatalf("no exact parked publication at %s: %+v", cut, checkpoint)
	}
	state, err := storetest.ReadSelectedExecutionStorage(ctx, native, checkpoint.ForkRun)
	authority, executor, disposition := deliverylifecycle.ExecutionAuthoritySelectedContractFork, "running", runfork.SelectedForkRecoveryResume
	if cut == selectedSweepAfterCommit {
		authority, executor, disposition = deliverylifecycle.ExecutionAuthorityNormalRuntime, "closed", runfork.SelectedForkRecoveryControlOnly
	}
	if err != nil || state.State != executor || state.RunStatus != "live" {
		t.Fatalf("wrong durable side of transfer: %+v err=%v", state, err)
	}
	row, err := native.(deliverylifecycle.Store).Snapshot(ctx, park.DeliveryIDs[0])
	if err != nil || row.Authority.Kind() != authority || row.EventID != park.EventID || row.ClaimVersion != 0 || !row.ContinuationHandoffAt.IsZero() {
		t.Fatalf("restart cut did not retain untouched work: %+v err=%v", row, err)
	}
	if receipt := storetest.ObservePipelineReceipt(t, ctx, native, park.EventID); receipt.Count != 0 {
		t.Fatalf("park created a receipt for work it did not do: %+v", receipt)
	}
	native = reopen()
	ctx = originalSelectedFixtureContext(t, ctx, native)
	owner := construct()
	capability := selectedContractTestProcessCapability(t, ctx, native)
	process, _ := worklifetime.ProcessFromContext(ctx)
	if err := owner.BindSelectedProcess(ctx, process, capability); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.RetireSelectedContexts(context.Background()); err != nil {
			t.Error(err)
		}
	})
	binding, err := owner.ports.fork.RequireRunForkSelectedContractBinding(ctx, checkpoint.ForkRun)
	if err != nil {
		t.Fatal(err)
	}
	loader := SourceArtifactSelectedContractSourceLoader{RepoRoot: runForkExecutionRepoRoot(t), Store: native.(SourceArtifactSelectedContractSourceStore)}
	loaded, err := loader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{Responsibility: RetainedForkSource(checkpoint.ForkRun), Selection: binding.ContractSelection})
	if err != nil {
		t.Fatal(err)
	}
	_, contexts := ordinaryForkRuntimeFixture(t, ctx, native, owner, loaded, executionposture.Live)
	recovered, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.Live), SelectedForkRecoveryEnvironment{
		SourceLoader: loader, AgentRuntime: SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.Live, ProcessCapability: capability},
		LiveContexts: contexts, LiveRuns: native.(runlifecycle.LiveRunReader),
		AcquireLiveRuntime: func(ctx context.Context, ref sourceartifact.RootAdmissionReference) (*rootruntime.RuntimeContextUse, error) {
			use, _, err := contexts.AcquireBundleHash(ctx, ref.BundleHash)
			return use, err
		},
	})
	if err != nil || len(recovered) != 1 || recovered[0].Disposition != disposition {
		t.Fatalf("recovery from %s: %+v err=%v", cut, recovered, err)
	}
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	proveSelectedSweepFollowOnOutcome(t, wait, native, checkpoint.ForkRun, park.ParentID, park.EventID, park.DeliveryIDs[0], nil)
}
