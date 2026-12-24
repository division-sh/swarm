package apiv1

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/bus"
	runtimeruncontrol "github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	storerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

func pauseAPITestLiveRun(t *testing.T, bus *bus.EventBus, selected any, runID string) {
	t.Helper()
	owner, ok := selected.(runtimeruncontrol.Store)
	if !ok {
		t.Fatalf("native API fixture lacks run control: %T", selected)
	}
	ctx, err := bus.AdmitSourceArtifactFact(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	result, err := runtimeruncontrol.NewController(owner, bus, runtimeruncontrol.Options{}).Pause(ctx, runtimeruncontrol.TransitionRequest{
		RunID: runID, Reason: "park independent API fixture cohort", ControlledBy: "test",
	})
	if err != nil || result.RunID != runID || result.Status != runtimeruncontrol.StatusPaused {
		t.Fatalf("pause actual API fixture run: result=%+v err=%v", result, err)
	}
}

type committedStopRecoveryProbe struct {
	stopCalls int
	recovery  runtimeruncontrol.PostCommitRecovery
}

func (p *committedStopRecoveryProbe) Stop(_ context.Context, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error) {
	p.stopCalls++
	return runtimeruncontrol.TransitionResult{
		RunID: req.RunID, Status: runtimeruncontrol.StatusCancelled,
		Recovery: p.recovery,
	}, nil
}

func (*committedStopRecoveryProbe) Pause(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error) {
	return runtimeruncontrol.TransitionResult{}, errors.New("unexpected pause")
}

func (*committedStopRecoveryProbe) Continue(context.Context, runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error) {
	return runtimeruncontrol.TransitionResult{}, errors.New("unexpected continue")
}

func TestOperatorRunStopDoesNotReplayCommittedTransitionAfterReconciliationFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		disposition runtimeruncontrol.RecoveryDisposition
		diagnostic  string
	}{{name: "pending", disposition: runtimeruncontrol.RecoveryPending, diagnostic: "post-commit timer retirement queued"}, {name: "failed", disposition: runtimeruncontrol.RecoveryFailed, diagnostic: "post-commit timer retirement failed"}} {
		t.Run(tc.name, func(t *testing.T) {
			pg, _ := storetest.StartPostgresRuntimeStoreWithReopen(t)
			controller := &committedStopRecoveryProbe{recovery: runtimeruncontrol.PostCommitRecovery{Disposition: tc.disposition, Err: errors.New(tc.diagnostic)}}
			handler := testHandlerWithOriginalContext(t, Options{AuthTokens: []string{testToken}, Handlers: OperatorRunControlHandlers(RunControlHandlerOptions{Idempotency: pg, Controller: controller})}, apiTestOriginalProcessContext(t, context.Background(), pg))
			runID := uuid.NewString()
			body := runControlBody("run.stop", runID, "committed-stop-recovery")
			for attempt := 0; attempt < 2; attempt++ {
				response := rpcCall(t, handler, body)
				if response.Error != nil {
					t.Fatalf("run.stop attempt %d error = %#v", attempt+1, response.Error)
				}
				result := asMap(t, response.Result)
				if result["ok"] != true {
					t.Fatalf("run.stop attempt %d result = %#v", attempt+1, result)
				}
				recovery := asMap(t, result["recovery"])
				if recovery["status"] != string(tc.disposition) || recovery["diagnostic"] != tc.diagnostic {
					t.Fatalf("run.stop attempt %d recovery = %#v", attempt+1, recovery)
				}
			}
			if controller.stopCalls != 1 {
				t.Fatalf("committed run.stop executions = %d, want one", controller.stopCalls)
			}
		})
	}
}

func TestOperatorRunControlHandlersUseCanonicalOwnerAndIdempotency(t *testing.T) {
	pg := storetest.StartPostgresRuntimeStore(t)
	source := semanticview.Wrap(loadAPIAuthoredBundle(t, authorActivityTestSourceArtifact))
	bus, err := newScopedAPITestEventBus(t, pg, bus.EventBusOptions{ContractBundle: source, SourceArtifactFact: authorActivityTestSourceArtifactFact})
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}
	controller := runtimeruncontrol.NewController(pg, bus, runtimeruncontrol.Options{
		Now: func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) },
	})
	bus.SetRunDispatchGate(controller)
	ctx := admittedAPITestBusContext(t, context.Background(), bus)
	handler := testHandlerWithOriginalContext(t, Options{
		AuthTokens: []string{testToken},
		Handlers: testOperatorHandlers(t, testOperatorCapabilities{
			Now:         func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) },
			Ready:       func() bool { return true },
			Database:    fakePinger{},
			Idempotency: pg,
			RunControl:  controller,
		}),
	}, ctx)
	runID := uuid.NewString()
	ctx = apiTestOriginalProcessContext(t, ctx, pg)
	storetest.RequireRun(t, ctx, pg, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(),
		RunID: runID, BundleHash: authorActivityTestSourceArtifactFact.BundleHash(),
		StartedAt: time.Date(2026, 5, 11, 11, 0, 0, 0, time.UTC),
	})

	pauseBody := runControlBody("run.pause", runID, "idem-pause")
	pause := rpcCall(t, handler, pauseBody)
	if pause.Error != nil {
		t.Fatalf("run.pause error = %#v", pause.Error)
	}
	if result := asMap(t, pause.Result); result["ok"] != true {
		t.Fatalf("run.pause result = %#v", result)
	}
	assertRunControlState(t, pg, runID, "paused", "paused")

	pauseReplay := rpcCall(t, handler, pauseBody)
	if pauseReplay.Error != nil {
		t.Fatalf("run.pause replay error = %#v", pauseReplay.Error)
	}
	if count := countAPIIdempotencyRows(t, pg); count != 1 {
		t.Fatalf("api_idempotency rows after pause replay = %d, want 1", count)
	}

	duplicatePause := rpcCall(t, handler, runControlBody("run.pause", runID, ""))
	if duplicatePause.Error == nil {
		t.Fatal("fresh duplicate run.pause error = nil")
	}
	if data := asMap(t, duplicatePause.Error.Data); data["code"] != RunAlreadyPausedCode {
		t.Fatalf("fresh duplicate run.pause data = %#v, want %s", data, RunAlreadyPausedCode)
	}

	continueBody := runControlBody("run.continue", runID, "idem-continue")
	continued := rpcCall(t, handler, continueBody)
	if continued.Error != nil {
		t.Fatalf("run.continue error = %#v", continued.Error)
	}
	assertRunControlState(t, pg, runID, "running", "running")

	continueReplay := rpcCall(t, handler, continueBody)
	if continueReplay.Error != nil {
		t.Fatalf("run.continue replay error = %#v", continueReplay.Error)
	}
	duplicateContinue := rpcCall(t, handler, runControlBody("run.continue", runID, ""))
	if duplicateContinue.Error == nil {
		t.Fatal("fresh duplicate run.continue error = nil")
	}
	if data := asMap(t, duplicateContinue.Error.Data); data["code"] != RunNotPausedCode {
		t.Fatalf("fresh duplicate run.continue data = %#v, want %s", data, RunNotPausedCode)
	}

	stopBody := runControlBody("run.stop", runID, "idem-stop")
	stopped := rpcCall(t, handler, stopBody)
	if stopped.Error != nil {
		t.Fatalf("run.stop error = %#v", stopped.Error)
	}
	if recovery := asMap(t, asMap(t, stopped.Result)["recovery"]); recovery["status"] != string(runtimeruncontrol.RecoveryComplete) {
		t.Fatalf("run.stop recovery = %#v, want complete", recovery)
	}
	assertRunControlState(t, pg, runID, "cancelled", "stopped")

	stopReplay := rpcCall(t, handler, stopBody)
	if stopReplay.Error != nil {
		t.Fatalf("run.stop replay error = %#v", stopReplay.Error)
	}
	if recovery := asMap(t, asMap(t, stopReplay.Result)["recovery"]); recovery["status"] != string(runtimeruncontrol.RecoveryComplete) {
		t.Fatalf("run.stop replay recovery = %#v, want complete", recovery)
	}
	terminalPause := rpcCall(t, handler, runControlBody("run.pause", runID, ""))
	if terminalPause.Error == nil {
		t.Fatal("terminal run.pause error = nil")
	}
	if data := asMap(t, terminalPause.Error.Data); data["code"] != RunAlreadyTerminalCode {
		t.Fatalf("terminal run.pause data = %#v, want %s", data, RunAlreadyTerminalCode)
	}
}

type heldSelectedContinue struct {
	admissions, starts int
}

func (p *heldSelectedContinue) RequireNormalControl(_ context.Context, runID string, operation runfork.SelectedControl) error {
	return &runfork.SelectedForkControlUnsupported{Operation: operation, RunID: runID}
}

func (p *heldSelectedContinue) PausedSelectedContinuation(ctx context.Context, runID string) (runfork.SelectedForkRecoveryEntry, error) {
	p.admissions++
	if p.starts != 0 {
		return runfork.SelectedForkRecoveryEntry{}, p.RequireNormalControl(ctx, runID, runfork.ControlRunContinue)
	}
	return runfork.SelectedForkRecoveryEntry{}, nil
}

func TestOperatorSelectedContinueReplaysWhileOwedWorkIsHeld(t *testing.T) {
	store := storetest.StartSQLiteRuntimeStore(t)
	owner := &heldSelectedContinue{}
	handler := testHandlerWithOriginalContext(t, Options{AuthTokens: []string{testToken}, Handlers: OperatorRunControlHandlers(RunControlHandlerOptions{
		Idempotency: store, Controller: &committedStopRecoveryProbe{}, SelectedForkControls: owner,
		ContinueRunRuntime: func(_ context.Context, req runtimeruncontrol.TransitionRequest) (runtimeruncontrol.TransitionResult, error) {
			owner.starts++
			return runtimeruncontrol.TransitionResult{RunID: req.RunID, Status: string(storerunlifecycle.StateLive)}, nil
		},
	})}, apiTestOriginalProcessContext(t, t.Context(), store))
	runID, key := uuid.NewString(), "held-selected-continue"
	body := runControlBody("run.continue", runID, key)
	first, replay := rpcCall(t, handler, body), rpcCall(t, handler, body)
	if first.Error != nil || replay.Error != nil || first.Result == nil || !reflect.DeepEqual(first.Result, replay.Result) {
		t.Fatalf("keyed Continue lost its exact acknowledgment while work was held: first=%+v (%+v) replay=%+v (%+v)", first.Result, first.Error, replay.Result, replay.Error)
	}
	conflict := rpcCall(t, handler, runControlBody("run.continue", uuid.NewString(), key))
	if conflict.Error == nil || asMap(t, conflict.Error.Data)["code"] != IdempotencyConflictCode {
		t.Fatalf("same key accepted a different request: %+v", conflict)
	}
	fresh := rpcCall(t, handler, runControlBody("run.continue", runID, "fresh-continue"))
	if fresh.Error == nil || asMap(t, fresh.Error.Data)["code"] != "SELECTED_FORK_CONTROL_UNSUPPORTED" {
		t.Fatalf("fresh Continue bypassed paused admission: %+v", fresh)
	}
	if reads := countAPIIdempotencyRows(t, store); owner.starts != 1 || owner.admissions != 2 || reads != 1 {
		t.Fatalf("unexpected Continue counts: starts=%d admissions=%d ACK rows=%d", owner.starts, owner.admissions, reads)
	}
}

func TestOperatorRunControlHandlersTypedResourceErrors(t *testing.T) {
	pg, _ := storetest.StartPostgresRuntimeStoreWithReopen(t)
	source := semanticview.Wrap(loadAPIAuthoredBundle(t, authorActivityTestSourceArtifact))
	bus, err := newScopedAPITestEventBus(t, pg, bus.EventBusOptions{ContractBundle: source, SourceArtifactFact: authorActivityTestSourceArtifactFact})
	if err != nil {
		t.Fatalf("NewEventBus: %v", err)
	}
	controller := runtimeruncontrol.NewController(pg, bus, runtimeruncontrol.Options{})
	bus.SetRunDispatchGate(controller)
	ctx := admittedAPITestBusContext(t, context.Background(), bus)
	handler := testHandlerWithOriginalContext(t, Options{AuthTokens: []string{testToken}, Handlers: testOperatorHandlers(t, testOperatorCapabilities{Idempotency: pg, RunControl: controller})}, ctx)
	missingRunID := uuid.NewString()
	for _, method := range []string{"run.stop", "run.pause", "run.continue"} {
		resp := rpcCall(t, handler, runControlBody(method, missingRunID, ""))
		if resp.Error == nil {
			t.Fatalf("%s missing run error = nil", method)
		}
		if data := asMap(t, resp.Error.Data); data["code"] != RunNotFoundCode {
			t.Fatalf("%s missing data = %#v, want %s", method, data, RunNotFoundCode)
		}
	}
	materializedLikePausedRunID := uuid.NewString()
	storetest.RequireRun(t, admittedAPITestBusContext(t, context.Background(), bus), pg, storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: materializedLikePausedRunID, State: storerunlifecycle.StatePaused, BundleHash: authorActivityTestSourceArtifactFact.BundleHash()})
	resp := rpcCall(t, handler, runControlBody("run.continue", materializedLikePausedRunID, ""))
	if resp.Error == nil {
		t.Fatal("run.continue without operator pause owner error = nil")
	}
	if data := asMap(t, resp.Error.Data); data["code"] != RunNotPausedCode {
		t.Fatalf("run.continue without owner data = %#v, want %s", data, RunNotPausedCode)
	}
}

func runControlBody(method, runID, idempotencyKey string) string {
	if idempotencyKey == "" {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":"control","method":%q,"params":{"run_id":%q}}`, method, runID)
	}
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":"control","method":%q,"params":{"run_id":%q,"idempotency_key":%q}}`, method, runID, idempotencyKey)
}

func assertRunControlState(t *testing.T, selected any, runID, wantRunStatus, wantControlStatus string) {
	t.Helper()
	observed, err := storetest.ReadRunStopStorage(context.Background(), selected, runID)
	if err != nil {
		t.Fatalf("load run control state: %v", err)
	}
	runStatus, controlStatus := observed.Status, observed.Control
	if runStatus != wantRunStatus || controlStatus != wantControlStatus {
		t.Fatalf("run/control status = %s/%s, want %s/%s", runStatus, controlStatus, wantRunStatus, wantControlStatus)
	}
}
