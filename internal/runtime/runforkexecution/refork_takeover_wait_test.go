package runforkexecution

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
)

type reforkSourceObservation struct {
	manager.ManagerPersistence
	native  manager.RetainedActorInspectionReader
	source  string
	waiting chan struct{}
}

func (s reforkSourceObservation) ObserveOrdinaryRunSource(ctx context.Context, source correlation.SourceArtifactFact, runID string) (bool, error) {
	ordinary, err := s.native.ObserveOrdinaryRunSource(ctx, source, runID)
	if !ordinary && err == nil && runID == s.source {
		select {
		case s.waiting <- struct{}{}:
		default:
		}
	}
	return ordinary, err
}

func TestReforkWaitsForExactSourceTakeoverBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			dsn := filepath.Join(t.TempDir(), "takeover.sqlite")
			if backend == "postgres" {
				dsn = testutil.StartPostgresDSN(t)
			}
			ctx, selected, owner, capability := bindPausedForkBoot(t, backend, dsn)
			if boot, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{}); err != nil || len(boot) != 0 {
				t.Fatalf("initial empty boot: %+v err=%v", boot, err)
			}
			ctx = originalSelectedFixtureContext(t, ctx, selected)
			request, checkpoint, release := startPausedForkFixture(t, ctx, selected, owner, capability)
			first, owed := checkpoint.ForkRun, checkpoint.Paused.OwedEvent
			reader := owner.ports.manager.(manager.RetainedActorInspectionReader)
			waiting := make(chan struct{}, 1)
			owner.ports.manager = reforkSourceObservation{owner.ports.manager, reader, first, waiting}
			loaded, err := request.SourceLoader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{
				Responsibility: RetainedForkSource(first), Selection: request.ContractSelection,
			})
			if err != nil {
				t.Fatal(err)
			}
			request.SourceRunID, request.At = first, owed
			wait, finish := context.WithTimeout(ctx, 15*time.Second)
			defer finish()
			result := make(chan error, 1)
			refork := func(caller context.Context, launched SelectedContractExecutionRequest) {
				out, err := ExecuteSelectedContractRunFork(caller, launched)
				if err == nil && (!out.Activation.Activated || out.Materialization.ForkRunID == first) {
					err = errors.New("refork did not acknowledge a distinct live fork")
				}
				result <- err
			}
			awaitWaiting := func() {
				t.Helper()
				select {
				case <-waiting:
				case err := <-result:
					t.Fatalf("refork returned before reaching the open takeover: %v", err)
				case <-wait.Done():
					t.Fatal("refork did not reach the open takeover")
				}
				state, err := storetest.ReadSelectedExecutionStorage(wait, selected, first)
				receipt := storetest.ObservePipelineReceipt(t, wait, selected, owed)
				if err != nil || state.State != "running" || state.RunStatus != "live" || receipt.Count != 0 {
					t.Fatalf("waiting refork changed its live source: %+v receipt=%+v err=%v", state, receipt, err)
				}
			}
			awaitResult := func() error {
				t.Helper()
				select {
				case err := <-result:
					return err
				case <-wait.Done():
					t.Fatal("refork did not join")
					return wait.Err()
				}
			}
			cancelled, cancel := context.WithCancel(wait)
			defer cancel()
			request.ForkOperation = selectedForkFixtureOperation(t, loaded, first, owed)
			go refork(cancelled, request)
			awaitWaiting()
			cancel()
			if err := awaitResult(); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel before Pause: %v", err)
			}
			request.ForkOperation = selectedForkFixtureOperation(t, loaded, first, owed)
			go refork(wait, request)
			awaitWaiting()
			release()
			if err := awaitResult(); err != nil {
				t.Fatalf("refork after an exact native takeover: %v", err)
			}
			state, err := storetest.ReadSelectedExecutionStorage(wait, selected, first)
			receipt := storetest.ObservePipelineReceipt(t, wait, selected, owed)
			if err != nil || state.State != "closed" || state.RunStatus != "paused" || receipt.Count != 1 || receipt.Outcome != "success" {
				t.Fatalf("refork did not wait for settlement and handover before pausing source: %+v receipt=%+v err=%v", state, receipt, err)
			}
		})
	}
}
