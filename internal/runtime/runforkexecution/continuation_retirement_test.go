package runforkexecution

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
)

func TestSelectedQuietExpiryBoundaryBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"lease_ends", "independent_error", "empty_again"} {
			t.Run(backend+"/"+cut, func(t *testing.T) { proveSelectedQuietExpiryBoundary(t, backend, cut) })
		}
	}
}

func proveSelectedQuietExpiryBoundary(t *testing.T, backend, cut string) {
	t.Helper()
	fixture := newActivityForkFixture(t, backend)
	ctx, request, _ := q1GateComponentSource(t, fixture.owner, false, true, true)
	component := q1StageBranchPointComponent(t, ctx, request)
	c := component.container
	if err := c.attachment.runtime.startExecution(c.attachment.ctx, c.attachment.pipeline, c.diagnostics, false); err != nil {
		t.Fatal(err)
	}
	coordinator, _, err := c.bindSelectedDeliveryContinuations()
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Start(c.attachment.ctx); err != nil {
		t.Fatal(err)
	}
	defer coordinator.Retire(context.WithoutCancel(ctx))
	lease, err := component.prepared.operation.selected.Begin(c.attachment.ctx)
	if err != nil {
		t.Fatal(err)
	}
	settle := sync.OnceValue(lease.Done)
	defer settle()
	original := c.attachment.runtime.bus
	independent := errors.New("independent worker deadline")
	looks, notices := 0, 0
	observer, err := runtimebus.NewEventBusWithOptions(c.ports.events, runtimebus.EventBusOptions{
		ExecutionPosture: executionposture.Live, ReceiverExecution: eventreceiver.NormalExecution(),
		ContractBundle: c.req.LoadedSource.Source, SourceArtifactFact: c.req.LoadedSource.SourceArtifactFact,
		Durable: c.ports.busDurable, PipelineObligations: c.ports.pipelineObligations,
		WorkOwner: decisionQuietProbe{component.prepared.operation.selected, func(wait context.Context) error {
			looks++
			if looks == 1 || cut == "empty_again" {
				<-wait.Done()
				if err := settle(); err != nil {
					return err
				}
				if cut == "independent_error" {
					return errors.Join(worklifetime.WaitContextError(wait), independent, context.DeadlineExceeded)
				}
			}
			return original.WaitForQuiescence(wait)
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.attachment.runtime.bus = observer
	defer func() { c.attachment.runtime.bus = original }()
	sealed, err := c.sealQuietLiveSelectedWork(c.attachment.ctx, coordinator, 100*time.Millisecond, func() { notices++ })
	if cut == "independent_error" {
		if !errors.Is(err, independent) || sealed || notices != 0 || looks != 1 {
			t.Fatalf("independent error was not retained: sealed=%t notices=%d looks=%d err=%v", sealed, notices, looks, err)
		}
	} else if cut == "empty_again" {
		if !errors.Is(err, context.DeadlineExceeded) || sealed || notices != 1 || looks != 2 {
			t.Fatalf("repeated empty expiry should fail: sealed=%t notices=%d looks=%d err=%v", sealed, notices, looks, err)
		}
	} else if err != nil || !sealed || notices != 1 || looks != 2 {
		t.Fatalf("work ended at first deadline: sealed=%t notices=%d looks=%d err=%v", sealed, notices, looks, err)
	}
}

func TestSelectedContinuationRetirementSealsQuietCutBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			fixture := newActivityForkFixture(t, backend)
			ctx, request, _ := q1GateComponentSource(t, fixture.owner, false, true, true)
			attachment := q1StageBranchPointComponent(t, ctx, request)
			p, container := attachment.prepared, attachment.container
			if err := p.retainedRuntime.startExecution(container.attachment.ctx, container.attachment.pipeline, container.diagnostics, false); err != nil {
				t.Fatal(err)
			}
			reconcile, err := container.selectedBarrierReconciler()
			if err != nil {
				t.Fatal(err)
			}
			controlCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			var afterQuiet atomic.Bool
			entered := make(chan context.Context, 1)
			coordinator, err := deliverycontinuation.NewSelected(p.owner.ports.busDurable.DeliveryLifecycle,
				container.attachment.deliveryAuthority, p.operation.selected, container.attachment.runtime.bus, nil,
				func(scanCtx context.Context) error {
					if afterQuiet.CompareAndSwap(true, false) {
						entered <- scanCtx
						select {
						case <-scanCtx.Done():
						case <-controlCtx.Done():
						}
					}
					return reconcile(scanCtx)
				})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = coordinator.Retire(context.Background()) })
			if err := container.attachment.runtime.bus.SetDeliveryContinuationOwner(coordinator); err != nil {
				t.Fatal(err)
			}
			if err := coordinator.Start(container.attachment.ctx); err != nil {
				t.Fatal(err)
			}
			if err := container.joinLiveSelectedWork(coordinator); err != nil {
				t.Fatalf("selected quiet cut: %v", err)
			}

			afterQuiet.Store(true)
			coordinator.Signal()
			synced := make(chan error, 1)
			go func() { synced <- coordinator.Synchronize(controlCtx) }()
			select {
			case scanCtx := <-entered:
				if scanCtx.Err() != nil {
					t.Fatalf("post-quiet scan already canceled before retirement: %v", scanCtx.Err())
				}
				retireErr := coordinator.Retire(controlCtx)
				<-synced
				if controlCtx.Err() != nil || scanCtx.Err() != context.Canceled {
					t.Fatalf("did not observe retirement cancel its admitted scan: scan=%v retire=%v bound=%v", scanCtx.Err(), retireErr, controlCtx.Err())
				}
				t.Fatalf("post-quiet scan entered; retirement canceled its exact context (retire=%v)", retireErr)
			case err := <-synced:
				if _, retired := deliverycontinuation.StaticRetirementCause(err); !retired {
					t.Fatalf("post-quiet synchronization was not refused by the retired coordinator: %v", err)
				}
			case <-controlCtx.Done():
				t.Fatal("post-quiet scan admission did not resolve")
			}
			if err := coordinator.Retire(controlCtx); err != nil {
				t.Fatalf("join selected continuation retirement: %v", err)
			}
			select {
			case <-entered:
				t.Fatal("selected reconciliation entered after the quiet cut")
			default:
			}
		})
	}
}
