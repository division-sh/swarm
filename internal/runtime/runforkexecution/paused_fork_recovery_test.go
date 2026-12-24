package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	rootruntime "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/google/uuid"
)

const pausedSupersededCrashCut = "retained_paused_after_live_replacement"

type selectedPausedCrashCheckpoint struct {
	OwedEvent, OrdinaryEvent, OriginalOperation, Replacement, SourceRoot string
}

type pausedSelectedPublication struct {
	SelectedContractReplayPersistence
	claimed atomic.Bool
	entered chan string
	resume  <-chan struct{}
}

func (p *pausedSelectedPublication) CommitSelectedForkEvent(ctx context.Context, req bus.CommitSelectedForkEventRequest) (bus.CommittedSelectedForkEvent, error) {
	committed, err := p.SelectedContractReplayPersistence.CommitSelectedForkEvent(ctx, req)
	if err == nil && committed.AppendOutcome == bus.EventAppendInserted && p.claimed.CompareAndSwap(false, true) {
		p.entered <- req.Commit.Event.Event().ID()
		<-p.resume
	}
	return committed, err
}

func startPausedForkFixture(t *testing.T, ctx context.Context, selected startupownership.Store, owner SelectedContractExecutionOwner, capability startupownership.ProcessCapability) (SelectedContractExecutionRequest, selectedForkCrashCheckpoint, func()) {
	t.Helper()
	loader := admittedFixtureSelectedContractSourceLoader{RepoRoot: runForkExecutionRepoRoot(t), SourceRoot: pausedForkRecoveryFixture(t)}
	loaded, err := loader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{Selection: runfork.RunForkContractSelection{Mode: "selected_contracts"}})
	if err != nil {
		t.Fatal(err)
	}
	source, input := uuid.NewString(), uuid.NewString()
	seedSelectedOperationSource(t, ctx, selected, loaded, source, input, true)
	ordinary, contexts := liveForkRuntimeFixture(t, ctx, selected, owner, loaded, source, executionposture.MockOnly)
	release := make(chan struct{})
	resumePublication := sync.OnceFunc(func() { close(release) })
	t.Cleanup(resumePublication)
	probe := &pausedSelectedPublication{SelectedContractReplayPersistence: owner.ports.replay, entered: make(chan string, 1), resume: release}
	owner.ports.replay = probe
	operation := selectedForkFixtureOperation(t, loaded, source, input)
	request := SelectedContractExecutionRequest{SourceRunID: source, At: input, Owner: owner, SourceLoader: loader, SourceArtifactFact: loaded.SourceArtifactFact,
		AgentRuntime:      SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.MockOnly, ProcessCapability: capability},
		ContractSelection: operation.ContractSelection, ForkOperation: operation, LiveRuntime: ordinary, LiveContexts: contexts, LiveRuns: selected.(runlifecycle.LiveRunReader)}
	first, err := ExecuteSelectedContractRunFork(ctx, request)
	if err != nil || !first.Activation.Activated {
		t.Fatalf("initial live fork: %+v err=%v", first.Activation, err)
	}
	var owed string
	select {
	case owed = <-probe.entered:
	case <-time.After(15 * time.Second):
		t.Fatal("first selected publication did not commit before dispatch")
	}
	child := first.Materialization.ForkRunID
	if event := storetest.LoadCanonicalEventRecord(t, ctx, selected, owed); event.RunID() != child {
		t.Fatalf("owed event belongs to %s, not %s", event.RunID(), child)
	}
	ordinaryEvent := publishWaitingPausedForkInput(t, contexts, loaded, child)
	return request, selectedForkCrashCheckpoint{SourceRun: source, ForkRun: child, Paused: &selectedPausedCrashCheckpoint{
		OwedEvent: owed, OrdinaryEvent: ordinaryEvent, OriginalOperation: operation.OperationID, SourceRoot: loader.SourceRoot,
	}}, resumePublication
}

func ServePausedForkCrashFixture(t *testing.T, backend, dsn string, serve func(repo, root, child, replacement string)) {
	t.Helper()
	checkpoint := killSelectedForkAtCheckpoint(t, backend, dsn, pausedSupersededCrashCut)
	serve(runForkExecutionRepoRoot(t), checkpoint.Paused.SourceRoot, checkpoint.ForkRun, checkpoint.Paused.Replacement)
}

func runPausedSelectedCrashHelper(t *testing.T, ctx context.Context, selected startupownership.Store, owner SelectedContractExecutionOwner, capability startupownership.ProcessCapability) {
	t.Helper()
	request, checkpoint, resumePublication := startPausedForkFixture(t, ctx, selected, owner, capability)
	defer resumePublication()
	child, cut := checkpoint.ForkRun, checkpoint.Paused
	cut.Replacement = replacePausedForkFixture(t, ctx, selected, request, child)
	state, err := storetest.ReadSelectedExecutionStorage(ctx, selected, child)
	receipt := storetest.ObservePipelineReceipt(t, ctx, selected, cut.OwedEvent)
	if err != nil || state.RunStatus != "paused" || state.State != "running" || state.Occurrences != 1 || receipt.Count != 0 {
		t.Fatalf("replacement did not leave the original exact owed work paused: selected=%+v receipt=%+v err=%v", state, receipt, err)
	}
	pipe := os.NewFile(3, "paused-selected-checkpoint")
	if err := json.NewEncoder(pipe).Encode(checkpoint); err != nil {
		t.Fatal(err)
	}
	_ = pipe.Close()
	var b [1]byte
	_, err = os.Stdin.Read(b[:])
	t.Fatalf("paused selected checkpoint resumed without SIGKILL: %v", err)
}

func replacePausedForkFixture(t *testing.T, ctx context.Context, selected startupownership.Store, request SelectedContractExecutionRequest, child string) string {
	t.Helper()
	replacementOperation := *request.ForkOperation
	replacementOperation.OperationID = uuid.NewString()
	request.ForkOperation = &replacementOperation
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	second, err := ExecuteSelectedContractRunFork(wait, request)
	if err != nil || !second.Activation.Activated || second.Materialization.ForkRunID == child {
		t.Fatalf("normal replacement did not activate a distinct child: %+v err=%v", second.Activation, err)
	}
	replacement := second.Materialization.ForkRunID
	waitPausedCrashReplacement(t, wait, selected, replacement)
	return replacement
}

func pausedForkRecoveryFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for name, contents := range map[string]string{
		"manifest.yaml": "version: 1.0.0\nplatform_version: \">=0.7.0 <0.8.0\"\n",
		"schema.yaml":   "stages:\n  pending: {}\n  done: {}\ninputs: [item.received, customer.waiting]\noutputs: [item.processed, customer.settled]\n",
		"events.yaml":   "item.received:\nitem.processed:\ncustomer.waiting:\ncustomer.settled:\n",
		"nodes.yaml":    "test-node:\n  item.received:\n    advances_to: done\n    emit: {event: item.processed}\n  customer.waiting:\n    emit: {event: customer.settled}\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func publishWaitingPausedForkInput(t *testing.T, contexts *rootruntime.RuntimeContextManager, loaded LoadedSelectedContractSource, child string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	use, lookup, _, err := contexts.AcquireRun(ctx, child)
	if err != nil || !lookup.Loaded() || use == nil {
		t.Fatalf("ordinary ingress has no exact runtime: %v", err)
	}
	t.Cleanup(func() { _ = use.Done() })
	now := time.Now().UTC()
	envelope := events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, child), child)
	input := eventtest.ExistingRunRootIngressWithRoutingSourceAndMode(uuid.NewString(), "customer.waiting", "operator", "", []byte(`{}`), 0,
		child, envelope, eventtest.RootRoutingSource(child), now, executionmode.Mock)
	endpoint, err := bus.NewRootInputAPIEventPublicationEndpoint(loaded.Source, string(input.Type()))
	if err != nil {
		t.Fatal(err)
	}
	ack, replay, err := use.Runtime().Bus.PublishAPIEventAcknowledged(correlation.WithRunID(use.WorkContext(), child), input, &endpoint,
		apiidempotency.Request{Method: "event.publish", Actor: apiidempotency.BearerActor("customer"), IdempotencyKey: input.ID(), RequestHash: effects.Fingerprint(input.Payload()), ResourceID: input.ID(), TTL: time.Minute, Now: now},
		apiidempotency.Completion{ResourceID: input.ID(), Response: json.RawMessage(`{}`)})
	if err != nil || replay || ack.ResourceID != input.ID() {
		t.Fatalf("ordinary input did not acknowledge its exact commit: %+v replay=%t err=%v", ack, replay, err)
	}
	if err := use.Done(); err != nil {
		t.Fatal(err)
	}
	return input.ID()
}

func waitPausedCrashReplacement(t *testing.T, ctx context.Context, selected startupownership.Store, replacement string) {
	t.Helper()
	for {
		state, err := storetest.ReadSelectedExecutionStorage(ctx, selected, replacement)
		if err != nil || state.RunStatus == "failed" {
			t.Fatalf("replacement failed to transfer: %+v err=%v", state, err)
		}
		if state.RunStatus == "live" && state.State == "closed" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("replacement did not transfer before crash: %+v", state)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestSelectedPausedForkPreservesOwedWorkAcrossBothStartsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var dsn string
			if backend == "sqlite" {
				dsn = filepath.Join(t.TempDir(), "paused.sqlite")
			} else {
				dsn = testutil.StartPostgresDSN(t)
			}
			checkpoint := killSelectedForkAtCheckpoint(t, backend, dsn, pausedSupersededCrashCut)
			var refusal string
			for _, name := range []string{"first_refused_start", "second_refused_start"} {
				t.Run(name, func(t *testing.T) {
					requirePausedForkBoot(t, backend, dsn, checkpoint, &refusal, false)
				})
			}
			for _, name := range []string{"first_start", "second_start_and_continue"} {
				if !t.Run(name, func(t *testing.T) {
					requirePausedForkBoot(t, backend, dsn, checkpoint, nil, name == "second_start_and_continue")
				}) {
					return
				}
			}
			t.Run("after_handoff_start", func(t *testing.T) {
				requireContinuedForkBoot(t, backend, dsn, checkpoint)
			})
		})
	}
}

func TestSelectedPausedForkSameProcessControlsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, action := range []string{"continue", "stop"} {
			t.Run(backend+"/"+action, func(t *testing.T) {
				dsn := filepath.Join(t.TempDir(), "paused.sqlite")
				if backend == "postgres" {
					dsn = testutil.StartPostgresDSN(t)
				}
				provePausedSameProcess(t, backend, dsn, action)
			})
		}
	}
}

func provePausedSameProcess(t *testing.T, backend, dsn, action string) {
	t.Helper()
	ctx, selected, owner, capability := bindPausedForkBoot(t, backend, dsn)
	if boot, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{}); err != nil || len(boot) != 0 {
		t.Fatalf("initial empty boot: %+v err=%v", boot, err)
	}
	ctx = originalSelectedFixtureContext(t, ctx, selected)
	request, checkpoint, finishPublication := startPausedForkFixture(t, ctx, selected, owner, capability)
	child, cut := checkpoint.ForkRun, checkpoint.Paused
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(runForkTestRuntimeInstanceID, request.SourceArtifactFact.BundleHash()))
	store := selected.(runcontrol.Store)
	ack, found, err := owner.ports.fork.LoadForkOperationByID(ctx, cut.OriginalOperation)
	if err != nil || !found || ack.Status != runfork.ForkOperationActivated || ack.Result == nil {
		t.Fatalf("same-process child lacks its original acknowledgment: %+v err=%v", ack, err)
	}
	controller := runcontrol.NewController(store, nil, runcontrol.Options{})
	cut.Replacement = replacePausedForkFixture(t, ctx, selected, request, child)
	operation := owner.localSelectedOperation(child)
	if operation == nil {
		t.Fatal("paused fork lost its local selected operation")
	}
	park := operation.runPause()
	if park == nil {
		t.Fatal("pause did not park the actual selected executor")
	}
	finishPublication()
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	select {
	case <-park.drained:
	case <-wait.Done():
		t.Fatal("pause stranded accepted work")
	}
	owed, err := readPausedForkDelivery(wait, selected, cut.OwedEvent)
	if err != nil || owed.Status != deliverylifecycle.StatusPending || owed.ClaimVersion != 0 {
		t.Fatalf("paused fork started a new owed delivery: %+v err=%v", owed, err)
	}
	ordinary, err := readPausedForkDelivery(wait, selected, cut.OrdinaryEvent)
	if err != nil || ordinary.Status != deliverylifecycle.StatusPending || ordinary.ClaimVersion != 0 {
		t.Fatalf("paused fork dispatched waiting input: %+v err=%v", ordinary, err)
	}
	transition := runcontrol.TransitionRequest{RunID: child}
	if action == "stop" {
		result, selectedStop, err := owner.StopSelectedFork(ctx, transition)
		if err != nil || !selectedStop || result.Status != string(runlifecycle.StateCancelled) {
			t.Fatalf("Stop did not terminalize the paused selected child: %+v selected=%t err=%v", result, selectedStop, err)
		}
		for _, id := range []string{cut.OwedEvent, cut.OrdinaryEvent} {
			delivery, err := readPausedForkDelivery(wait, selected, id)
			if err != nil || !delivery.Status.Terminal() || delivery.Status == deliverylifecycle.StatusDelivered || !delivery.StartedAt.IsZero() || delivery.ReasonCode != "run_stopped" {
				t.Fatalf("Stop dispatched or stranded parked work: %+v err=%v", delivery, err)
			}
		}
		return
	}
	entry, err := owner.PausedSelectedContinuation(ctx, child)
	if err != nil || entry.Binding.ForkRunID != child {
		t.Fatalf("Continue did not admit its original paused child: %+v err=%v", entry, err)
	}
	if result, err := controller.Pause(ctx, runcontrol.TransitionRequest{RunID: cut.Replacement}); err != nil || result.Status != runcontrol.StatusPaused {
		t.Fatalf("pause actual replacement: %+v err=%v", result, err)
	}
	continuedAt := time.Now().UTC()
	transition.Now = continuedAt
	if result, err := controller.ContinueDeferred(ctx, transition); err != nil || result.Status != string(runlifecycle.StateLive) {
		t.Fatalf("same-process Continue: %+v err=%v", result, err)
	}
	if err := owner.ResumeContinuedSelectedFork(ctx, entry, SelectedForkRecoveryEnvironment{AgentRuntime: request.AgentRuntime}); err != nil {
		t.Fatal(err)
	}
	waitPausedForkSettlement(t, wait, selected, checkpoint, ordinary.DeliveryID, 1)
	if settled, err := readPausedForkDelivery(wait, selected, cut.OwedEvent); err != nil || settled.StartedAt.Before(continuedAt) {
		t.Fatalf("the real replacement started new owed work before Continue: %+v err=%v", settled, err)
	}
	if after, found, err := owner.ports.fork.LoadForkOperationByID(wait, cut.OriginalOperation); err != nil || !found || !reflect.DeepEqual(ack, after) {
		t.Fatalf("same-process Continue changed the original activation: %+v err=%v", after, err)
	}
}

func readPausedForkDelivery(ctx context.Context, selected startupownership.Store, eventID string) (deliverylifecycle.Snapshot, error) {
	rows, err := selected.(interface {
		DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
	}).DeliverySnapshotsForEvent(ctx, eventID)
	if err != nil {
		return deliverylifecycle.Snapshot{}, err
	}
	if len(rows) != 1 {
		return deliverylifecycle.Snapshot{}, fmt.Errorf("event %s has %d deliveries, want one", eventID, len(rows))
	}
	return rows[0], nil
}

type changedPausedRecoveryBinding struct {
	SelectedContractForkLifecycle
	runID string
}

func (s changedPausedRecoveryBinding) RecoverSelectedFork(ctx context.Context, req runcontrol.SelectedForkRecoveryRequest) (runfork.SelectedForkRecoveryResult, error) {
	if req.Entry.Binding.ForkRunID == s.runID {
		req.Entry.Binding.CreatedAt = req.Entry.Binding.CreatedAt.Add(time.Second)
	}
	return s.SelectedContractForkLifecycle.RecoverSelectedFork(ctx, req)
}

func requirePausedForkBoot(t *testing.T, backend, dsn string, checkpoint selectedForkCrashCheckpoint, refusal *string, continueChild bool) {
	t.Helper()
	cut, child := checkpoint.Paused, checkpoint.ForkRun
	if cut == nil || cut.OwedEvent == "" || cut.OrdinaryEvent == "" || cut.Replacement == "" {
		t.Fatalf("missing paused selected checkpoint: %+v", checkpoint)
	}
	ctx, selected, owner, capability := bindPausedForkBoot(t, backend, dsn)
	before, found, err := owner.ports.fork.LoadForkOperationByID(ctx, cut.OriginalOperation)
	if err != nil || !found || before.Status != runfork.ForkOperationActivated || before.Result == nil || before.Result.ForkRunStatus != "live" || before.ForkRunID != child {
		t.Fatalf("paused fork lacks original activation evidence: %+v found=%t err=%v", before, found, err)
	}
	domain, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, child)
	if err != nil {
		t.Fatal(err)
	}
	if refusal != nil {
		owner.ports.fork = changedPausedRecoveryBinding{SelectedContractForkLifecycle: owner.ports.fork, runID: child}
	}
	recovered, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{})
	if refusal != nil {
		if err == nil || !strings.Contains(err.Error(), "fork "+child+": verify paused selected recovery: selected recovery binding changed") ||
			!strings.Contains(err.Error(), "restore the fork's exact retained evidence before starting serve") {
			t.Fatalf("startup lacks the exact fork, refusal step or next action: %v", err)
		}
		if *refusal == "" {
			*refusal = err.Error()
		} else if err.Error() != *refusal {
			t.Fatalf("second refused startup changed its answer: first=%q second=%q", *refusal, err)
		}
	} else {
		if err != nil || len(recovered) != 2 {
			t.Fatalf("start refused a valid paused fork or lost the replacement: %+v err=%v", recovered, err)
		}
		for _, entry := range recovered {
			if (entry.RunID != child && entry.RunID != cut.Replacement) || entry.Continuation != nil || entry.Disposition != runfork.SelectedForkRecoveryControlOnly {
				t.Fatalf("unexpected executable startup result: %+v", entry)
			}
		}
	}
	if after, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, child); err != nil || !reflect.DeepEqual(domain, after) {
		t.Fatalf("startup left a partial step for the paused fork: %v", err)
	}
	ack, found, err := owner.ports.fork.LoadForkOperationByID(ctx, cut.OriginalOperation)
	if err != nil || !found || !reflect.DeepEqual(before, ack) {
		t.Fatalf("start changed its original acknowledgment: %+v found=%t err=%v", ack, found, err)
	}
	state, err := storetest.ReadSelectedExecutionStorage(ctx, selected, child)
	if err != nil || state.RunStatus != "paused" || state.State != "running" || state.Occurrences != 1 {
		t.Fatalf("startup changed parked execution or falsely closed it: %+v err=%v", state, err)
	}
	replacement, err := owner.ports.fork.LoadRunBundleAvailability(ctx, cut.Replacement)
	if err != nil || replacement.Status != "live" {
		t.Fatalf("startup changed the live replacement: %+v err=%v", replacement, err)
	}
	owed := storetest.LoadCanonicalEventRecord(t, ctx, selected, cut.OwedEvent)
	if receipt := storetest.ObservePipelineReceipt(t, ctx, selected, owed.ID()); owed.RunID() != child || receipt.Count != 0 {
		t.Fatalf("startup lost or settled the parked fork's owed event: run=%s receipt=%+v", owed.RunID(), receipt)
	}
	ordinary := storetest.LoadCanonicalEventRecord(t, ctx, selected, cut.OrdinaryEvent)
	deliveries, err := selected.(interface {
		DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
	}).DeliverySnapshotsForEvent(ctx, ordinary.ID())
	if err != nil || ordinary.RunID() != child || len(deliveries) != 1 || deliveries[0].RunID != child ||
		deliveries[0].Status != deliverylifecycle.StatusPending || deliveries[0].ClaimVersion != 0 ||
		deliveries[0].Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime {
		t.Fatalf("startup lost or dispatched the ordinary input: %+v err=%v", deliveries, err)
	}
	if continueChild {
		provePausedForkContinuesAfterStartup(t, ctx, selected, owner, capability, checkpoint, ack, deliveries[0].DeliveryID)
	}
}

func bindPausedForkBoot(t *testing.T, backend, dsn string) (context.Context, startupownership.Store, SelectedContractExecutionOwner, startupownership.ProcessCapability) {
	t.Helper()
	selected, owner := openDecisionControlSuccessor(t, backend, dsn)
	ctx := runForkTestContext(t)
	capability := selectedContractTestProcessCapability(t, ctx, selected)
	process, _ := worklifetime.ProcessFromContext(ctx)
	if err := owner.BindSelectedProcess(ctx, process, capability); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := owner.RetireSelectedContexts(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	return ctx, selected, owner, capability
}

func requireContinuedForkBoot(t *testing.T, backend, dsn string, checkpoint selectedForkCrashCheckpoint) {
	t.Helper()
	ctx, selected, owner, _ := bindPausedForkBoot(t, backend, dsn)
	before, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, checkpoint.ForkRun)
	if err != nil {
		t.Fatal(err)
	}
	operation, found, err := owner.ports.fork.LoadForkOperationByID(ctx, checkpoint.Paused.OriginalOperation)
	if err != nil || !found || operation.Result == nil || operation.ForkRunID != checkpoint.ForkRun {
		t.Fatalf("restart lacks the continued child's acknowledgment: %+v err=%v", operation, err)
	}
	recovered, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{})
	if err != nil || len(recovered) != 2 {
		t.Fatalf("restart after Continue: %+v err=%v", recovered, err)
	}
	for _, entry := range recovered {
		if entry.Disposition != runfork.SelectedForkRecoveryControlOnly || entry.Continuation != nil {
			t.Fatalf("restart reopened work after the handoff: %+v", entry)
		}
	}
	if after, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, checkpoint.ForkRun); err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("restart changed settled fork work: %v", err)
	}
	if ack, found, err := owner.ports.fork.LoadForkOperationByID(ctx, checkpoint.Paused.OriginalOperation); err != nil || !found || !reflect.DeepEqual(operation, ack) {
		t.Fatalf("restart changed the continued child's acknowledgment: %+v err=%v", ack, err)
	}
}

func provePausedForkContinuesAfterStartup(t *testing.T, ctx context.Context, selected startupownership.Store, owner SelectedContractExecutionOwner, capability startupownership.ProcessCapability, checkpoint selectedForkCrashCheckpoint, original runfork.ForkOperationRecord, ordinaryDelivery string) {
	t.Helper()
	child, cut := checkpoint.ForkRun, checkpoint.Paused
	loader := SourceArtifactSelectedContractSourceLoader{RepoRoot: runForkExecutionRepoRoot(t), Store: selected.(SourceArtifactSelectedContractSourceStore)}
	loaded, err := loader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{Responsibility: RetainedForkSource(child), Selection: original.Request.ContractSelection})
	if err != nil {
		t.Fatal(err)
	}
	ctx = originalSelectedFixtureContext(t, ctx, selected)
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(runForkTestRuntimeInstanceID, loaded.SourceArtifactFact.BundleHash()))
	rt, contexts := ordinaryForkRuntimeFixture(t, ctx, selected, owner, loaded, executionposture.MockOnly)
	t.Cleanup(func() {
		if err := owner.RetireSelectedContexts(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
		if err := rt.Shutdown(); err != nil {
			t.Error(err)
		}
	})
	controller := runcontrol.NewController(selected.(runcontrol.Store), nil, runcontrol.Options{})
	request := runcontrol.TransitionRequest{RunID: child}
	_, err = controller.ContinueDeferred(ctx, request)
	var occupied *runlifecycle.LiveRunConflictError
	if !errors.As(err, &occupied) || occupied.LiveRunID != cut.Replacement {
		t.Fatalf("Continue did not name the live replacement: %v", err)
	}
	if result, err := controller.Pause(ctx, runcontrol.TransitionRequest{RunID: cut.Replacement}); err != nil || result.Status != runcontrol.StatusPaused {
		t.Fatalf("pause the live replacement: %+v err=%v", result, err)
	}
	entry, err := owner.PausedSelectedContinuation(ctx, child)
	if err != nil || entry.Binding.ForkRunID != child {
		t.Fatalf("Continue did not identify exact selected ownership: %+v err=%v", entry, err)
	}
	if result, err := controller.ContinueDeferred(ctx, request); err != nil || result.Status != string(runlifecycle.StateLive) {
		t.Fatalf("Continue did not reacquire its live scope: %+v err=%v", result, err)
	}
	if err := owner.ResumeContinuedSelectedFork(ctx, entry, SelectedForkRecoveryEnvironment{
		SourceLoader: loader, LiveContexts: contexts, LiveRuns: selected.(runlifecycle.LiveRunReader),
		AgentRuntime: SelectedContractAgentRuntimeOptions{ProcessCapability: capability, ExecutionPosture: executionposture.MockOnly},
		AcquireLiveRuntime: func(ctx context.Context, root sourceartifact.RootAdmissionReference) (*rootruntime.RuntimeContextUse, error) {
			use, _, err := contexts.AcquireBundleHash(ctx, root.BundleHash)
			return use, err
		},
	}); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	waitPausedForkSettlement(t, wait, selected, checkpoint, ordinaryDelivery, 2)
	if ack, found, err := owner.ports.fork.LoadForkOperationByID(ctx, cut.OriginalOperation); err != nil || !found || !reflect.DeepEqual(original, ack) {
		t.Fatalf("Continue changed the original activation: %+v err=%v", ack, err)
	}
}

func waitPausedForkSettlement(t *testing.T, wait context.Context, selected startupownership.Store, checkpoint selectedForkCrashCheckpoint, ordinaryDelivery string, occurrences int) {
	t.Helper()
	child, cut := checkpoint.ForkRun, checkpoint.Paused
	for {
		receipt := storetest.ObservePipelineReceipt(t, wait, selected, cut.OwedEvent)
		delivery, err := selected.(deliverylifecycle.Store).Snapshot(wait, ordinaryDelivery)
		if err != nil || receipt.Count > 1 || delivery.ClaimVersion > 1 {
			t.Fatalf("Continue duplicated or lost the owed or ordinary work: receipt=%+v delivery=%+v err=%v", receipt, delivery, err)
		}
		if delivery.Status.Terminal() && delivery.Status != deliverylifecycle.StatusDelivered {
			t.Fatalf("ordinary input did not succeed after Continue: status=%s reason=%s failure=%+v", delivery.Status, delivery.ReasonCode, delivery.Failure)
		}
		if delivery.Status == deliverylifecycle.StatusDelivered {
			state, err := storetest.ReadSelectedExecutionStorage(wait, selected, child)
			if err != nil || state.State != "closed" || state.Occurrences != occurrences || receipt.Count != 1 || receipt.Outcome != "success" ||
				delivery.ClaimVersion != 1 || delivery.Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime {
				t.Fatalf("ordinary input preceded selected settlement/transfer: state=%+v receipt=%+v delivery=%+v err=%v", state, receipt, delivery, err)
			}
			owed, err := readPausedForkDelivery(wait, selected, cut.OwedEvent)
			if err != nil || owed.Status != deliverylifecycle.StatusDelivered || owed.ClaimVersion != 1 ||
				owed.Authority.Kind() != deliverylifecycle.ExecutionAuthoritySelectedContractFork || owed.SettledAt.IsZero() || delivery.StartedAt.Before(owed.SettledAt) {
				t.Fatalf("ordinary input started before exact owed delivery settlement: owed=%+v ordinary=%+v err=%v", owed, delivery, err)
			}
			break
		}
		select {
		case <-wait.Done():
			t.Fatalf("Continue did not settle owed then ordinary work: receipt=%+v delivery=%+v", receipt, delivery)
		case <-time.After(10 * time.Millisecond):
		}
	}
}
