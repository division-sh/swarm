package runtimepersistence

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimegenericschedule "github.com/division-sh/swarm/internal/runtime/genericschedule"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	runtimerunquiescence "github.com/division-sh/swarm/internal/runtime/runquiescence"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimetimercancellation "github.com/division-sh/swarm/internal/runtime/timercancellation"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

const genericScheduleConsumerTestBundleHash = sourceartifactfixture.BundleHash

type genericScheduleLifecycleConsumerStore interface {
	runtimegenericschedule.Store
	ApplyActiveRunQuiescence(context.Context, runtimerunquiescence.Request) (runtimerunquiescence.Result, error)
	StopRunControlOutcome(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.StoreTransition, error)
}

type transientGenericScheduleReleaseStore struct {
	runtimegenericschedule.Store
	mu          sync.Mutex
	failures    int
	releaseSeen chan error
}

func (s *transientGenericScheduleReleaseStore) ReleaseGenericScheduleWakeup(ctx context.Context, wakeup runtimegenericschedule.Wakeup) error {
	s.mu.Lock()
	if s.failures > 0 {
		s.failures--
		s.mu.Unlock()
		err := errors.New("transient generic schedule claim release failure")
		s.releaseSeen <- err
		return err
	}
	s.mu.Unlock()
	err := s.Store.ReleaseGenericScheduleWakeup(ctx, wakeup)
	s.releaseSeen <- err
	return err
}

func seedGenericScheduleTimerFamilies(
	t *testing.T,
	selected genericScheduleLifecycleConsumerStore,
	db *sql.DB,
	ctx context.Context,
	due runtimegenericschedule.DueBasis,
) (runtimegenericschedule.Activation, workflowTimerDDLProofRow) {
	t.Helper()
	runID := runtimecorrelation.RunIDFromContext(ctx)
	command := testAgentGenericScheduleCommand(
		t, runID, "lifecycle-agent", "lifecycle/instance", uuid.NewString(), "lifecycle-generic",
		due,
	)
	admitted, err := selected.AdmitGenericScheduleOutcome(ctx, command)
	if err != nil || !admitted.Acknowledged {
		t.Fatalf("admit generic schedule lifecycle fixture: commit=%+v err=%v", admitted, err)
	}
	workflow := newWorkflowTimerDDLProofRow(runID)
	if err := insertWorkflowTimerDDLProofRow(ctx, db, selected, workflow); err != nil {
		t.Fatalf("insert workflow timer lifecycle fixture: %v", err)
	}
	return admitted.Result.Activation, workflow
}

func authorGenericScheduleConsumerContext(runID string) context.Context {
	return runtimeeffects.WithExecutionMode(
		runtimecorrelation.WithRunID(testAuthorActivityContextForBundle(genericScheduleConsumerTestBundleHash), runID),
		runtimeeffects.ExecutionModeLive,
	)
}

func assertGenericScheduleTimerFamilyCancellation(
	t *testing.T,
	selected genericScheduleLifecycleConsumerStore,
	db *sql.DB,
	ctx context.Context,
	generic runtimegenericschedule.Activation,
	workflow workflowTimerDDLProofRow,
	refs []runtimetimercancellation.Ref,
) {
	t.Helper()
	if len(refs) != 2 {
		t.Fatalf("timer cancellation refs = %#v, want both families", refs)
	}
	byFamily := make(map[runtimetimercancellation.Family]runtimetimercancellation.Ref, len(refs))
	for _, ref := range refs {
		byFamily[ref.Family] = ref
	}
	if got := byFamily[runtimetimercancellation.FamilyGenericSchedule]; got.ActivationID != generic.ID || got.RunID != generic.Command.RunID {
		t.Fatalf("generic cancellation ref = %#v", got)
	}
	if got := byFamily[runtimetimercancellation.FamilyWorkflowTimer]; got.ActivationID != workflow.timerID || got.RunID != workflow.runID {
		t.Fatalf("workflow cancellation ref = %#v", got)
	}
	persisted, found, err := selected.LoadGenericScheduleActivation(ctx, generic.ID)
	if err != nil || !found || persisted.Status != runtimegenericschedule.StatusCancelled {
		t.Fatalf("cancelled generic activation = %#v found=%v err=%v", persisted, found, err)
	}
	query := `SELECT status FROM timers WHERE timer_id = ?`
	if _, ok := selected.(*PostgresStore); ok {
		query = `SELECT status FROM timers WHERE timer_id = $1::uuid`
	}
	var workflowStatus string
	if err := db.QueryRowContext(ctx, query, workflow.timerID).Scan(&workflowStatus); err != nil || workflowStatus != "cancelled" {
		t.Fatalf("workflow timer status = %q err=%v", workflowStatus, err)
	}
}

func TestActiveRunQuiescenceCancelsExactGenericAndWorkflowTimerFamiliesOnBothStores(t *testing.T) {
	for _, tc := range selectedScheduleStoreCases() {
		t.Run(tc.name, func(t *testing.T) {
			store, db, seedCtx := tc.open(t)
			selected := store.(genericScheduleLifecycleConsumerStore)
			runID := runtimecorrelation.RunIDFromContext(seedCtx)
			ctx := originalStoreFixtureContext(t, authorGenericScheduleConsumerContext(runID), selected)
			generic, workflow := seedGenericScheduleTimerFamilies(t, selected, db, ctx, runtimegenericschedule.AbsoluteDue(time.Now().UTC().Add(time.Hour)))
			result, err := selected.ApplyActiveRunQuiescence(ctx, runtimerunquiescence.Request{
				OperationName: "test_generic_schedule_family_quiescence",
				RequestedAt:   time.Now().UTC(),
				RunIDs:        []string{runID},
				ReasonCode:    runtimerunquiescence.ServeAbandonReasonCode,
				ControlledBy:  "test",
				DeliveryNote:  "generic schedule family proof",
			})
			if err != nil {
				t.Fatalf("apply active-run quiescence: %v", err)
			}
			if result.TimerCount != 2 {
				t.Fatalf("quiescence timer count = %d, want 2", result.TimerCount)
			}
			assertGenericScheduleTimerFamilyCancellation(t, selected, db, ctx, generic, workflow, result.TimerCancellations)
		})
	}
}

func TestRunControlStopCancelsExactGenericAndWorkflowTimerFamiliesOnBothStores(t *testing.T) {
	for _, tc := range selectedScheduleStoreCases() {
		verify := func(t *testing.T, skew bool) {
			store, db, seedCtx := tc.open(t)
			selected := store.(genericScheduleLifecycleConsumerStore)
			runID := runtimecorrelation.RunIDFromContext(seedCtx)
			ctx := originalStoreFixtureContext(t, authorGenericScheduleConsumerContext(runID), selected)
			generic, workflow := seedGenericScheduleTimerFamilies(t, selected, db, ctx, runtimegenericschedule.EveryDue(time.Hour))
			request := runtimeruncontrol.TransitionRequest{RunID: runID, Reason: "test_stop", ControlledBy: "test", Now: time.Now().UTC().Truncate(time.Microsecond).Add(-time.Second)}
			wakeup, wakeErr := generic.Wakeup()
			prepared, err := selected.PrepareGenericScheduleOccurrence(ctx, wakeup)
			occurrence := prepared.Result.Occurrence
			if skew { // Read a behind process clock only after admission has committed.
				request.Now = occurrence.AdmittedAt.Add(-time.Millisecond)
			}
			if wakeErr != nil || err != nil || !prepared.Acknowledged || prepared.Result.Outcome != runtimegenericschedule.PrepareReady || !request.Now.Before(occurrence.AdmittedAt) {
				t.Fatalf("admit recurring occurrence later than recorded stop time: %+v, wakeup=%v, prepare=%v", prepared, wakeErr, err)
			}
			state, err := selected.StopRunControlOutcome(ctx, request)
			if err != nil || !state.Acknowledged || !state.State.UpdatedAt.Equal(request.Now) {
				t.Fatalf("stop run control at %s: %+v, %v", request.Now, state, err)
			}
			assertGenericScheduleTimerFamilyCancellation(t, selected, db, ctx, generic, workflow, state.State.TimerCancellations)
			if replay, err := selected.StopRunControlOutcome(ctx, request); replay.Acknowledged || !errors.Is(err, runtimeruncontrol.ErrAlreadyTerminal) {
				t.Fatalf("terminal stop replay = %+v, %v", replay, err)
			}
			stale, err := selected.PrepareGenericScheduleOccurrence(ctx, wakeup)
			retained := stale.Result.Activation
			if err != nil || !stale.Acknowledged || stale.Result.Outcome != runtimegenericschedule.PrepareStaleCancelled ||
				retained.ID != generic.ID || retained.CurrentEventID != occurrence.EventID || !retained.CurrentEventAdmittedAt.Equal(occurrence.AdmittedAt) || !retained.CancelledAt.Equal(occurrence.AdmittedAt) {
				t.Fatalf("replayed cancelled recurring occurrence: %+v, %v", stale, err)
			}
		}
		t.Run(tc.name+"/ordered", func(t *testing.T) { verify(t, false) })
		t.Run(tc.name+"/clock_skew", func(t *testing.T) { verify(t, true) })
	}
}

type runControlTimerWorkflowModule struct {
	workflowTestModule
	source semanticview.Source
}

func (m runControlTimerWorkflowModule) SemanticSource() semanticview.Source { return m.source }

func TestRunControlControllerStopReconcilesBothTimerFamiliesOnBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			f := newReceiverConfigActivationFixtureWithDocuments(t, backend, false, map[string]string{
				"schema.yaml": "stages:\n  waiting:\n    timers:\n      - after: 1h\n        advances_to: done\n  done: {final: true}\n", "manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
			}, nil)
			selected := f.store.(genericScheduleLifecycleConsumerStore)
			db, ctx := f.db, f.ctx
			runID := runtimecorrelation.RunIDFromContext(ctx)
			entityID := uuid.NewString()

			process := worklifetime.NewProcess()
			workOwner, err := process.NewRuntime(context.Background(), worklifetime.RuntimeIdentity{
				RuntimeInstanceID: "run-stop-timer-proof", BundleHash: f.bundle.SourceArtifact.BundleHash(),
			})
			if err != nil {
				t.Fatal(err)
			}
			scheduler := runtimepipeline.NewSchedulerWithWorkOwner(workOwner)
			planner := &terminalSchedulePlannerProbe{}
			dispatcher := &terminalScheduleDispatcherProbe{}
			genericStore := &transientGenericScheduleReleaseStore{
				Store: selected, failures: 1, releaseSeen: make(chan error, 2),
			}
			genericLifecycle, err := runtimegenericschedule.NewLifecycle(genericStore, scheduler, planner, dispatcher, nil, executionposture.Live)
			if err != nil {
				t.Fatal(err)
			}

			source := semanticview.Wrap(f.bundle)
			options := completeWorkflowTestCoordinatorOptions(runtimepipeline.NewWorkflowPersistence(selected.(workflowTestSelectedStore)), selected.(workflowTestSelectedStore))
			options.Module = runControlTimerWorkflowModule{source: source}
			options.TimerScheduler = scheduler
			options.GenericSchedules = genericLifecycle
			options.WorkOwner = workOwner
			coordinator := runtimepipeline.NewPipelineCoordinatorWithOptions(workflowTestBus{}, options)
			if coordinator == nil {
				t.Fatal("construct run-stop timer coordinator")
			}
			t.Cleanup(func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = coordinator.StopWorkflowTimerLifecycle(stopCtx)
				_ = genericLifecycle.Stop(stopCtx)
				scheduler.Stop()
				_, _ = workOwner.RetireAndWait(stopCtx)
				_, _ = process.Join(stopCtx)
			})

			genericResult, err := genericLifecycle.Admit(ctx, testAgentGenericScheduleCommand(
				t, runID, "run-stop-agent", "run-stop/instance", entityID, "run-stop-generic",
				runtimegenericschedule.AbsoluteDue(time.Now().UTC().Add(time.Hour)),
			))
			if err != nil {
				t.Fatal(err)
			}
			enteredAt := time.Now().UTC()
			plan, err := f.manager.PrepareFlowInstanceActivation(ctx, runtimepipeline.FlowInstanceActivationRequest{
				ContractBundle: source,
				Instance:       runtimeflowidentity.Stored(source, ".", runID, runID, runID, ""),
				OccurredAt:     enteredAt,
			})
			if err != nil {
				t.Fatal(err)
			}
			committed, err := (agentFixtureFlowActivationCommitter{store: f.store}).CommitFlowInstanceActivation(ctx, plan)
			if err != nil || !committed.Acknowledged || !committed.Created {
				t.Fatalf("construct run-stop timer instance: commit=%+v err=%v", committed, err)
			}
			if err := coordinator.ArmInitialEntryTimers(ctx, runtimeflowidentity.RunScopedFlowInstance{RunID: runID, Route: runtimeflowidentity.RouteForInstancePath(runID)}); err != nil {
				t.Fatal(err)
			}
			activeQuery := `SELECT COUNT(*) FROM timers WHERE run_id = ? AND task_type = 'workflow_timer' AND status = 'active'`
			if _, postgres := selected.(*PostgresStore); postgres {
				activeQuery = `SELECT COUNT(*) FROM timers WHERE run_id = $1::uuid AND task_type = 'workflow_timer' AND status = 'active'`
			}
			var activeWorkflowTimers int
			if err := db.QueryRowContext(ctx, activeQuery, runID).Scan(&activeWorkflowTimers); err != nil || activeWorkflowTimers != 1 {
				t.Fatalf("armed workflow timers=%d err=%v, want one exact run timer", activeWorkflowTimers, err)
			}

			controller := runtimeruncontrol.NewController(selected.(runtimeruncontrol.Store), nil, runtimeruncontrol.Options{
				TimerCancellations: coordinator.TimerCancellationReconciler(),
			})
			result, err := controller.Stop(ctx, runtimeruncontrol.TransitionRequest{
				RunID: runID, Reason: "supported_run_stop", ControlledBy: "test", Now: time.Now().UTC(),
			})
			if err != nil || result.Recovery.Disposition != runtimeruncontrol.RecoveryPending {
				t.Fatalf("run stop result=%#v err=%v", result, err)
			}
			for attempt := 0; attempt < 2; attempt++ {
				select {
				case releaseErr := <-genericStore.releaseSeen:
					if attempt == 0 && releaseErr == nil {
						t.Fatal("initial generic schedule release unexpectedly succeeded")
					}
					if attempt == 1 && releaseErr != nil {
						t.Fatalf("queued generic schedule release did not converge: %v", releaseErr)
					}
				case <-time.After(time.Second):
					t.Fatalf("generic schedule release attempt %d was not observed", attempt+1)
				}
			}

			quiesceCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := workOwner.WaitForQuiescence(quiesceCtx); err != nil {
				t.Fatalf("timer wakeups remained live after committed stop: %v", err)
			}
			generic, found, err := selected.LoadGenericScheduleActivation(ctx, genericResult.Activation.ID)
			if err != nil || !found || generic.Status != runtimegenericschedule.StatusCancelled {
				t.Fatalf("generic stop state=%#v found=%v err=%v", generic, found, err)
			}
			query := `SELECT COUNT(*) FROM timers WHERE run_id = ? AND task_type = 'workflow_timer' AND status = 'cancelled'`
			args := []any{runID}
			if _, postgres := selected.(*PostgresStore); postgres {
				query = `SELECT COUNT(*) FROM timers WHERE run_id = $1::uuid AND task_type = 'workflow_timer' AND status = 'cancelled'`
			}
			var cancelledWorkflowTimers int
			if err := db.QueryRowContext(ctx, query, args...).Scan(&cancelledWorkflowTimers); err != nil || cancelledWorkflowTimers != 1 {
				t.Fatalf("cancelled workflow timers=%d err=%v", cancelledWorkflowTimers, err)
			}
			if planner.prepareCalls != 0 || dispatcher.calls != 0 {
				t.Fatalf("stopped long-future timers emitted events: prepare=%d dispatch=%d", planner.prepareCalls, dispatcher.calls)
			}
			if _, postgres := selected.(*PostgresStore); postgres {
				assertAdvisoryLockAvailableOnPool(t, db, "swarm:generic_schedule:"+generic.ID)
			}
		})
	}
}

func assertAdvisoryLockAvailableOnPool(t *testing.T, db *sql.DB, lockKey string) {
	t.Helper()
	var acquired bool
	if err := db.QueryRow(`SELECT pg_try_advisory_lock(hashtext($1))`, lockKey).Scan(&acquired); err != nil {
		t.Fatal(err)
	}
	if !acquired {
		t.Fatalf("PostgreSQL advisory claim %q remained live", lockKey)
	}
	var released bool
	if err := db.QueryRow(`SELECT pg_advisory_unlock(hashtext($1))`, lockKey).Scan(&released); err != nil || !released {
		t.Fatalf("release proof advisory lock=%v err=%v", released, err)
	}
}
