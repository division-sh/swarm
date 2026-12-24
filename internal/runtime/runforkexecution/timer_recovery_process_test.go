package runforkexecution

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/operatorread"
	rootruntime "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/core/timeridentity"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deadletters"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/flowactivationfixture"
	"github.com/google/uuid"
)

const timerFanOutCommitCut = "retained_timer_fan_out_committed"

type recoveryWithoutExplicitInputs struct {
	SelectedContractReplayPersistence
}

func (recoveryWithoutExplicitInputs) RequireSelectedForkInputPublished(context.Context, effects.Authority, runfork.RunForkSelectedContractSourceEvent, events.PayloadSchemaBinding, ...pinrouting.ConnectRoutePlan) (bool, error) {
	return false, errors.New("fixture unexpectedly recovered explicit input")
}

type crashAfterFanOutChunk struct {
	startupownership.FanOutExecutor
	checkpoint func(string, string)
}

func (p crashAfterFanOutChunk) ServeFanOutCandidate(ctx context.Context, owner pipeline.FanOutObligationOwner, key fanoutobligation.IntentKey) (pipeline.FanOutTurnResult, error) {
	return p.FanOutExecutor.ServeFanOutCandidate(ctx, crashFanOutCommit{owner, p.checkpoint}, key)
}

type crashFanOutCommit struct {
	pipeline.FanOutObligationOwner
	checkpoint func(string, string)
}

type holdFanOutCrashTransfer struct {
	deliverylifecycle.Store
	enumerated atomic.Bool
}

func (p *holdFanOutCrashTransfer) ScanDeliveryContinuations(ctx context.Context, authority deliverylifecycle.ExecutionAuthority, cursor deliverylifecycle.ContinuationCursor, limit int) (deliverylifecycle.ContinuationPage, error) {
	if p.enumerated.Swap(true) {
		<-ctx.Done()
		return deliverylifecycle.ContinuationPage{}, ctx.Err()
	}
	return p.Store.ScanDeliveryContinuations(ctx, authority, cursor, limit)
}

func (p crashFanOutCommit) CommitFanOutChunk(ctx context.Context, command pipeline.FanOutChunkCommand) (pipeline.CommittedFanOutChunk, error) {
	result, err := p.FanOutObligationOwner.CommitFanOutChunk(ctx, command)
	if err == nil && len(result.Publications) == 1 {
		p.checkpoint(command.Claim.Key.RunID, result.Publications[0].CommittedDurablePublicationEventID())
	}
	return result, err
}

type issue642TimerCrashPersistence struct {
	pipeline.WorkflowPersistenceOwner
	checkpoint func(string)
}

func (p issue642TimerCrashPersistence) CommitWorkflowTimerOccurrence(ctx context.Context, command pipeline.WorkflowTimerOccurrenceCommand) (pipeline.CommittedWorkflowTimerOccurrence, error) {
	result, err := p.WorkflowPersistenceOwner.CommitWorkflowTimerOccurrence(ctx, command)
	if result.Outcome == pipeline.WorkflowTimerOccurrenceCommitted && command.Activation.ForkedFromRunID != "" {
		// The native timer and publication transaction has acknowledged; no
		// postcommit dispatch or graceful cleanup runs before the parent kills us.
		p.checkpoint(command.Activation.RunID)
	}
	return result, err
}

func newIssue642TimerCrashPersistence(t *testing.T, selected any, checkpoint func(string)) pipeline.WorkflowPersistence {
	t.Helper()
	owner, ok := selected.(pipeline.WorkflowPersistenceOwner)
	if !ok {
		t.Fatalf("timer crash requires canonical workflow owner, got %T", selected)
	}
	return pipeline.NewWorkflowPersistence(issue642TimerCrashPersistence{owner, checkpoint})
}

func issue642TimerCrashFixture(t *testing.T, repo string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(filepath.Join(repo, "tests/tier5-flow-lifecycle/test-timer-fire"))); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"nodes.yaml": `test-node:
  timer.check:
    advances_to: checked
`,
		"schema.yaml": "stages:\n  waiting:\n    timers:\n      - {after: 1s, emit: timer.check}\n  checked: {final: true}\ninputs: [timer.scheduled, timer.check]\noutputs: [timer.check]\n",
		"events.yaml": "timer.scheduled:\ntimer.check:\n",
	}
	if os.Getenv("SWARM_SELECTED_CRASH_CUT") == timerFanOutCommitCut {
		files["schema.yaml"] = "stages:\n  waiting:\n    timers:\n      - {after: 1s, emit: timer.check}\n  checked: {}\ninputs: [timer.scheduled, timer.check, timer.member]\noutputs: [timer.check, timer.member]\n"
		files["events.yaml"] += "timer.member:\n  value: text\n"
		files["state.yaml"] = "values: [\"one\"]\ncopied: text\n"
		files["nodes.yaml"] += `    fan_out:
      items_from: state.values
      as: entry
      identity: entry
      emit: {event: timer.member, fields: {value: entry}}
  timer.member:
    data_accumulation:
      writes: [{target_field: copied, value: payload.value}]
`
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(root, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// This prepares exact component construction through the normal lifecycle
// planner. It is a native crash proof, not a public source-creation acceptance.
func seedIssue642TimerCrashSource(t *testing.T, ctx context.Context, selected any, owner SelectedContractExecutionOwner, loaded LoadedSelectedContractSource, runID string) string {
	t.Helper()
	ctx = effects.WithExecutionMode(correlation.WithSourceArtifactFact(correlation.WithRunID(ctx, runID), loaded.SourceArtifactFact), executionmode.Mock)
	at := runlifecycle.CanonicalTimestamp(time.Now().UTC().Add(-time.Minute))
	bundle, found := semanticview.Bundle(loaded.Source)
	if !found || bundle.SourceArtifact == nil {
		t.Fatal("timer crash source requires its immutable artifact")
	}
	ctx = originalSelectedFixtureContext(t, ctx, any(selected).(startupownership.Store))
	storetest.RequireRun(t, ctx, selected.(storetest.RunFixtureStore), storetest.RunFixture{
		RunID: runID, Origin: runlifecycle.DeploymentRunOrigin(), LiveScope: runlifecycle.LiveRunScope{FlowPath: "."}, Artifact: bundle.SourceArtifact,
		BundleHash: loaded.SourceArtifactFact.BundleHash(), StartedAt: at,
	})
	event := eventtest.ExistingRunRootIngressWithRoutingSourceAndMode(uuid.NewString(), "timer.scheduled", "source-runtime", "", []byte(`{}`), 0, runID,
		events.EventEnvelope{}, events.NoRoutingSource(), at, executionmode.Mock)
	identity := flowidentity.Stored(loaded.Source, semanticview.RootExecutionFlowID(loaded.Source), runID, runID, runID, "")
	command := selectedExecutionSourceFlowCommand(t, ctx, loaded, event, identity)
	work, _ := worklifetime.OccurrenceFromContext(ctx)
	authority, err := deliverylifecycle.NewNormalExecutionAuthority(loaded.SourceArtifactFact, runForkTestRuntimeInstanceID, 1)
	if err != nil {
		t.Fatal(err)
	}
	sourceBus, err := bus.NewEventBusWithOptions(owner.ports.events, bus.EventBusOptions{
		ExecutionPosture: executionposture.MockOnly, WorkOwner: work, PipelineObligations: owner.ports.pipelineObligations,
		ContractBundle: loaded.Source, SourceArtifactFact: loaded.SourceArtifactFact,
		RuntimeInstanceID: runForkTestRuntimeInstanceID, DeliveryAuthority: authority, ReceiverExecution: eventreceiver.NormalExecution(),
		Durable: owner.ports.busDurable,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordinator := pipeline.NewPipelineCoordinatorWithOptions(sourceBus, pipeline.PipelineCoordinatorOptions{
		Module: selectedContractWorkflowModule{source: loaded.Source}, Persistence: owner.ports.workflow,
		SourceArtifactFact: loaded.SourceArtifactFact, ExecutionPosture: executionposture.MockOnly,
		ReceiverExecution: eventreceiver.NormalExecution(), WorkOwner: work,
		RunLifecycle: selected.(runlifecycle.OperationOwner), PipelineObligations: owner.ports.pipelineObligations,
		DeliveryStore: owner.ports.busDurable.DeliveryLifecycle, DeadLetters: selected.(deadletters.AcknowledgedRecorder),
		DecisionCards: owner.ports.decisionCards, ProposedEffects: owner.ports.proposedEffects, HumanTasks: owner.ports.humanTasks,
		DecisionCardDraftExpiry: owner.ports.decisionCardDraftExpiry, HumanTaskExpiry: owner.ports.humanTaskExpiry,
		DeliveryRuntime: sourceBus,
	})
	if coordinator == nil {
		t.Fatal("source timer lifecycle planner was not admitted")
	}
	instance, lifecycle, err := coordinator.PrepareInitialEntryLifecycle(ctx, flowidentity.RunScopedFlowInstance{RunID: runID, Route: identity.Route()}, command.Plan.Instance, at)
	if err != nil || len(lifecycle.Timers) != 1 {
		t.Fatalf("canonical initial timer preparation: timers=%d err=%v", len(lifecycle.Timers), err)
	}
	command, err = flowactivationfixture.Command(ctx, instance, lifecycle, at)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := selected.(bus.FlowInstanceActivationCommitOwner).CommitFlowInstanceActivation(ctx, command)
	if err != nil || !committed.Created || !committed.Acknowledged {
		t.Fatalf("source timer constructor: %+v err=%v", committed, err)
	}
	// A later real publication selects the timer-bearing construction, rather
	// than pretending the creating ingress already included later effects.
	marker := eventtest.ExistingRunRootIngressWithRoutingSourceAndMode(uuid.NewString(), "timer.scheduled", "source-runtime", "", []byte(`{}`), 0, runID,
		events.EventEnvelope{}, events.NoRoutingSource(), at.Add(time.Second), executionmode.Mock)
	storetest.CommitSemanticEventWithRoutes(t, ctx, selected, marker, nil, pipelineobligation.ScopeSubscribed)
	storetest.CaptureRunForkSnapshot(t, ctx, selected, runID)
	return marker.ID()
}

func TestIssue642TimerForkCrashRestartBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"retained_timer_after_activation", "retained_timer_occurrence_committed", timerFanOutCommitCut} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				var selected startupownership.Store
				var construct func() SelectedContractExecutionOwner
				var dsn string
				if backend == "sqlite" {
					s := storetest.StartSQLiteRuntimeStore(t)
					selected, dsn = s, s.Path()
					construct = func() SelectedContractExecutionOwner { return newSelectedContractSQLiteExecutionOwnerForTest(t, s) }
				} else {
					dsn = testutil.StartPostgresDSN(t)
					s, _ := storetest.StartPostgresRuntimeStoreWithReopen(t, dsn)
					selected = s
					construct = func() SelectedContractExecutionOwner { return newSelectedContractExecutionOwnerForTest(t, s) }
				}
				checkpoint := killSelectedForkAtCheckpoint(t, backend, dsn, cut)
				operations := selected.(interface {
					LoadForkOperation(context.Context, string, string, string) (runfork.ForkOperationRecord, bool, error)
				})
				original, found, err := operations.LoadForkOperation(t.Context(), "retained-crash", "fixed-cut", "retained-crash-transport")
				if err != nil || !found || original.Status != runfork.ForkOperationActivated || original.ForkRunID != checkpoint.ForkRun ||
					original.Result == nil || original.Result.ForkRunStatus != "live" {
					t.Fatalf("timer crash lost its exact operation phase: %+v found=%v err=%v", original, found, err)
				}
				wantPublications := 0
				if cut != "retained_timer_after_activation" {
					wantPublications = 1
				}
				if count, err := storetest.ReadLifecycleEventCardinality(t.Context(), selected, checkpoint.ForkRun, "timer.check"); err != nil || count != wantPublications {
					t.Fatalf("timer crash %s publications=%d want=%d err=%v", cut, count, wantPublications, err)
				}
				owner := construct()
				owner.ports.replay = recoveryWithoutExplicitInputs{owner.ports.replay}
				member := checkpoint.PublicationID
				if cut == timerFanOutCommitCut {
					delivery, err := readPausedForkDelivery(t.Context(), selected, member)
					if err != nil || delivery.RunID != checkpoint.ForkRun || delivery.Authority.Kind() != deliverylifecycle.ExecutionAuthoritySelectedContractFork ||
						delivery.ClaimVersion != 0 || delivery.Status != deliverylifecycle.StatusPending || !delivery.ContinuationHandoffAt.IsZero() {
						t.Fatalf("fan-out crash missed its committed, unstamped ordinal: %+v err=%v", delivery, err)
					}
				}
				plan, err := owner.ports.fork.PlanRunFork(t.Context(), runfork.RunForkPlanRequest{SourceRunID: checkpoint.SourceRun, At: original.Request.ForkEventID})
				if err != nil || len(plan.WorkflowTimers) != 1 || plan.WorkflowTimers[0].Status != "active" {
					t.Fatalf("crash source cut lost its exact arm: timers=%+v err=%v", plan.WorkflowTimers, err)
				}
				if original.Request.ResolvedPoint == nil || plan.ForkPoint != *original.Request.ResolvedPoint {
					t.Fatalf("permanent timer cut differs from read-only source replan: plan=%#v recorded=%#v", plan.ForkPoint, original.Request.ResolvedPoint)
				}
				before, err := storetest.ReadSelectedForkSourceDomain(t.Context(), selected, checkpoint.SourceRun)
				if err != nil {
					t.Fatal(err)
				}
				preservedSource, found, err := selected.(interface {
					LoadWorkflowTimerActivation(context.Context, string) (pipeline.WorkflowTimerActivation, bool, error)
				}).LoadWorkflowTimerActivation(t.Context(), plan.WorkflowTimers[0].ActivationID)
				if err != nil || !found || preservedSource.Status != "fired" {
					t.Fatalf("original source setup did not retain its settled clock: %+v found=%t err=%v", preservedSource, found, err)
				}
				ctx := runForkTestContext(t)
				capability := selectedContractTestProcessCapability(t, ctx, selected)
				process, _ := worklifetime.ProcessFromContext(ctx)
				if err := owner.BindSelectedProcess(ctx, process, capability); err != nil {
					t.Fatal(err)
				}
				baseline := process.ActiveCount()
				t.Cleanup(func() {
					if err := owner.RetireSelectedContexts(context.Background()); err != nil {
						t.Error(err)
					}
				})
				loader := SourceArtifactSelectedContractSourceLoader{RepoRoot: runForkExecutionRepoRoot(t), Store: selected.(SourceArtifactSelectedContractSourceStore)}
				loaded, err := loader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{Responsibility: RetainedForkSource(checkpoint.ForkRun), Selection: original.Request.ContractSelection})
				if err != nil {
					t.Fatal(err)
				}
				ordinary, liveContexts := ordinaryForkRuntimeFixture(t, ctx, selected, owner, loaded, executionposture.MockOnly)
				diagnostics := make(chan SelectedForkFailureDiagnostic, 1)
				recovered, err := owner.RecoverSelectedForkContexts(ctx, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{
					SourceLoader: loader, AgentRuntime: SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.MockOnly, ProcessCapability: capability, FailureDiagnostic: func(d SelectedForkFailureDiagnostic) {
						select {
						case diagnostics <- d:
						default:
						}
					}},
					LiveContexts: liveContexts, LiveRuns: selected.(runlifecycle.LiveRunReader),
					AcquireLiveRuntime: func(ctx context.Context, reference sourceartifact.RootAdmissionReference) (*rootruntime.RuntimeContextUse, error) {
						hash := reference.BundleHash
						use, _, err := liveContexts.AcquireBundleHash(ctx, hash)
						return use, err
					},
				})
				if err != nil || len(recovered) != 1 || recovered[0].RunID != checkpoint.ForkRun || recovered[0].Disposition != runfork.SelectedForkRecoveryResume {
					t.Fatalf("timer continuation recovery: %+v err=%v", recovered, err)
				}
				wait, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				root := flowidentity.RunScopedFlowInstance{RunID: checkpoint.ForkRun, Route: flowidentity.StoredRoute(".", checkpoint.ForkRun, checkpoint.ForkRun)}
				for {
					header, found, err := owner.ports.workflow.LoadWorkflowInstance(wait, root)
					if err != nil {
						t.Fatal(err)
					}
					state, err := storetest.ReadSelectedExecutionStorage(wait, selected, checkpoint.ForkRun)
					if err != nil {
						t.Fatal(err)
					}
					pending, err := storetest.ReadServedIncompletePipelineHandoffCount(wait, selected, checkpoint.ForkRun)
					if err != nil {
						t.Fatal(err)
					}
					owner.ports.contexts.mu.Lock()
					retained := len(owner.ports.contexts.entries)
					owner.ports.contexts.mu.Unlock()
					if found && header.CurrentState == "checked" && state.RunStatus == "live" && state.State == "closed" && state.Occurrences == 2 && pending == 0 && retained == 0 {
						break
					}
					select {
					case diagnostic := <-diagnostics:
						t.Fatalf("timer successor failed: run=%s event=%s cause=%v", diagnostic.RunID, diagnostic.EventID, diagnostic.Cause)
					case <-wait.Done():
						t.Fatalf("timer recovery did not complete: header=%+v state=%+v pending=%d retained=%d leases=%d baseline=%d", header, state, pending, retained, process.ActiveCount(), baseline)
					case <-time.After(10 * time.Millisecond):
					}
				}
				if err := ordinary.Shutdown(); err != nil || process.ActiveCount() != baseline {
					t.Fatalf("timer recovery did not join its ordinary resources: work=%d baseline=%d err=%v", process.ActiveCount(), baseline, err)
				}
				reader := selected.(interface {
					LoadWorkflowTimerActivation(context.Context, string) (pipeline.WorkflowTimerActivation, bool, error)
					LoadRunHeader(context.Context, string) (operatorread.RunHeader, error)
				})
				header, err := reader.LoadRunHeader(wait, checkpoint.ForkRun)
				if err != nil || header.Status != "live" || header.EndedAt != nil || header.Failure != nil {
					t.Fatalf("timer receiver completion changed live-run disposition: %+v err=%v", header, err)
				}
				source, err := pipeline.DecodeWorkflowTimerActivationPersistenceRecord(plan.WorkflowTimers[0])
				if err != nil {
					t.Fatal(err)
				}
				projection, err := runfork.ProjectWorkflowTimerRecord(source.PersistenceRecord(), source.Ref, checkpoint.ForkRun, plan.ForkPoint, nil, runlifecycle.CanonicalTimestamp(header.StartedAt))
				if err != nil {
					t.Fatal(err)
				}
				actual, found, err := reader.LoadWorkflowTimerActivation(wait, projection.ActivationID)
				if err != nil || !found || actual.Status != "fired" || actual.FiredAt.IsZero() || actual.FiredAt.Before(source.FireAt) {
					t.Fatalf("recovered timer lost its exact terminal occurrence: %+v found=%v err=%v", actual, found, err)
				}
				projection.Status, projection.FiredAt = "fired", actual.FiredAt
				expected, err := pipeline.DecodeWorkflowTimerActivationPersistenceRecord(projection)
				if err != nil || !reflect.DeepEqual(expected.Canonical(), actual.Canonical()) {
					t.Fatalf("timer recovery changed immutable arm/due/lineage: expected=%+v actual=%+v err=%v", expected, actual, err)
				}
				occurrenceID := timeridentity.WorkflowTimerOccurrenceEventID(actual.Occurrence())
				event := storetest.LoadCanonicalEventRecord(t, wait, selected, occurrenceID)
				occurrence, valid := timeridentity.ParseWorkflowTimerOccurrenceTaskID(event.TaskID())
				if !valid || occurrence != actual.Occurrence() || event.RunID() != checkpoint.ForkRun || event.Type() != "timer.check" ||
					event.SourceAgent() != "runtime.workflow_timer" || !bytes.Equal(event.Payload(), actual.Payload) || event.RoutingSource() != actual.RoutingSource {
					t.Fatalf("recovered publication lost exact timer cause: event=%+v timer=%+v", event, actual)
				}
				if count, err := storetest.ReadLifecycleEventCardinality(wait, selected, checkpoint.ForkRun, "timer.check"); err != nil || count != 1 {
					t.Fatalf("timer recovery duplicated publication: count=%d err=%v", count, err)
				}
				if receipt := storetest.ObservePipelineReceipt(t, wait, selected, event.ID()); receipt.Count != 1 || receipt.Outcome != "success" {
					t.Fatalf("timer receiver did not settle exactly once: %+v", receipt)
				}
				settlement, err := owner.ports.busDurable.DeliveryLifecycle.SummarizeRun(wait, checkpoint.ForkRun)
				wantDeliveries := 1
				if member != "" {
					wantDeliveries++
					delivery, err := readPausedForkDelivery(wait, selected, member)
					count, countErr := storetest.ReadLifecycleEventCardinality(wait, selected, checkpoint.ForkRun, "timer.member")
					if receipt := storetest.ObservePipelineReceipt(t, wait, selected, member); err != nil || countErr != nil || count != 1 || delivery.ClaimVersion != 1 || delivery.Status != deliverylifecycle.StatusDelivered || receipt.Count != 1 || receipt.Outcome != "success" {
						t.Fatalf("fan-out ordinal did not settle once: delivery=%+v receipt=%+v count=%d err=%v", delivery, receipt, count, errors.Join(err, countErr))
					}
				}
				if err != nil || settlement.Total != wantDeliveries || settlement.Delivered != wantDeliveries {
					t.Fatalf("timer recovery did not settle exactly its receiver: %+v err=%v", settlement, err)
				}
				if storage := storetest.ObserveWorkflowTimerReplayStorage(t, wait, selected, checkpoint.ForkRun, checkpoint.ForkRun); storage.Timers != 1 || storage.ActiveTimers != 0 {
					t.Fatalf("timer recovery rearmed or retained work: %+v", storage)
				}
				unchanged, found, err := reader.LoadWorkflowTimerActivation(wait, source.Ref.ActivationID)
				if err != nil || !found || !reflect.DeepEqual(preservedSource.Canonical(), unchanged.Canonical()) {
					t.Fatalf("recovery changed the source's armed obligation: %+v found=%v err=%v", unchanged, found, err)
				}
				retry, found, err := operations.LoadForkOperation(wait, original.Request.Actor, original.Request.IdempotencyKey, original.Request.TransportHash)
				if err != nil || !found || !reflect.DeepEqual(original, retry) {
					t.Fatalf("timer recovery changed acknowledgment: %+v err=%v", retry, err)
				}
				after, err := storetest.ReadSelectedForkSourceDomain(wait, selected, checkpoint.SourceRun)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("timer recovery changed source business facts: %v", err)
				}
				proveSettledOwedCrashReboot(t, wait, selected, owner, construct(), capability, original)
				t.Logf("ISSUE642_TIMER_SIGKILL_RECOVERED backend=%s cut=%s child=%s due=%s occurrence=%s completed=%s leases=%d", backend, cut, checkpoint.ForkRun, actual.FireAt.Format(time.RFC3339Nano), event.ID(), header.EndedAt, process.ActiveCount())
			})
		}
	}
}

func proveSettledOwedCrashReboot(t *testing.T, ctx context.Context, selected startupownership.Store, owner, successor SelectedContractExecutionOwner, capability startupownership.ProcessCapability, ack runfork.ForkOperationRecord) {
	t.Helper()
	child := ack.ForkRunID
	state, err := storetest.ReadSelectedExecutionStorage(ctx, selected, child)
	if err != nil || state.State != "closed" || state.RunStatus != "live" || state.Occurrences != 2 {
		t.Fatalf("expected one successor execution and one finished handoff: %+v err=%v", state, err)
	}
	before, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, child)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.RetireSelectedContexts(ctx); err != nil {
		t.Fatal(err)
	}
	if err := capability.Release(ctx); err != nil {
		t.Fatal(err)
	}
	boot, process, grant := successorRunForkProcessForTest(t, ctx, selected)
	if err := successor.BindSelectedProcess(boot, process, grant); err != nil {
		t.Fatal(err)
	}
	baseline := process.ActiveCount()
	terminal, err := successor.RecoverSelectedForkContexts(boot, effects.NewRecoveryRequest(time.Now().UTC(), executionposture.MockOnly), SelectedForkRecoveryEnvironment{})
	if err != nil || len(terminal) != 1 || terminal[0].RunID != child || terminal[0].Disposition != runfork.SelectedForkRecoveryControlOnly || terminal[0].Continuation != nil || process.ActiveCount() != baseline {
		t.Fatalf("fresh process reopened settled selected execution: %+v err=%v", terminal, err)
	}
	if after, err := storetest.ReadSelectedForkSourceDomain(boot, selected, child); err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("fresh process changed settled owed work: %v", err)
	}
	if stored, found, err := successor.ports.fork.LoadForkOperationByID(boot, ack.Request.OperationID); err != nil || !found || !reflect.DeepEqual(ack, stored) {
		t.Fatalf("fresh process changed the settled fork's acknowledgment: %+v err=%v", stored, err)
	}
}
