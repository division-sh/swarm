package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkadmission"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/google/uuid"
)

type forkReceiverExecutionObservation struct {
	ctx    context.Context
	signal lifecycleprobe.Signal
}

type forkReceiverExecutionBarrier struct {
	claimed, settled                chan forkReceiverExecutionObservation
	resumeClaim, resumeSettlement   chan struct{}
	claimOnce, settlementOnce       sync.Once
	releaseClaim, releaseSettlement sync.Once
}

func (b *forkReceiverExecutionBarrier) NotifyLifecycle(ctx context.Context, signal lifecycleprobe.Signal) {
	if signal.Kind != lifecycleprobe.DeliveryStatusChanged || signal.EventType != "producer/work.ready" || signal.SubscriberType != "node" {
		return
	}
	observe := func(out chan forkReceiverExecutionObservation, resume chan struct{}) {
		select {
		case out <- forkReceiverExecutionObservation{ctx: ctx, signal: signal}:
		case <-ctx.Done():
			return
		}
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}
	switch signal.Status {
	case "in_progress":
		b.claimOnce.Do(func() { observe(b.claimed, b.resumeClaim) })
	case "delivered", "dead_letter":
		b.settlementOnce.Do(func() { observe(b.settled, b.resumeSettlement) })
	}
}

// The original post-revision emitting success oracle is preserved explicitly in
// testdata/fork_receiver_post_revision_future_test.go.txt. Current policy is
// exercised by TestSelectedForkReceiverPostRevisionPolicyRefusalBothStores.

// This effect-only companion supplements the archived emitting-path proof; it does
// not discharge that path's post-frontier committed replay-scope refusal.
func TestSelectedForkReceiverEffectOnlyFailureSettlementBothStores(t *testing.T) {
	for _, backend := range []servedparity.Backend{servedparity.BackendDefaultSQLite, servedparity.BackendExplicitPostgres} {
		for _, name := range []string{"available_control", "declared_agent_control", "same_name_agent_control", "unavailable_after_commit", "newer_claim_store_fence"} {
			declaredAgent := name == "declared_agent_control" || name == "same_name_agent_control"
			unavailable := name == "unavailable_after_commit" || name == "newer_claim_store_fence"
			newerClaim := name == "newer_claim_store_fence"
			t.Run(string(backend)+"/"+name, func(t *testing.T) {
				publication := newExactOriginPublicationProbe(t)
				var selected *selectedStoreOwner
				var publicExecutor apiv1.SelectedContractRunForkExecutor
				previousCapabilities := buildSelectedAPICapabilities
				buildSelectedAPICapabilities = func(owner *selectedStoreOwner, request selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
					caps, err := previousCapabilities(owner, request)
					if err == nil {
						var exact bool
						publicExecutor, exact = caps.RunFork.(apiv1.SelectedContractRunForkExecutor)
						if !exact {
							return caps, fmt.Errorf("receiver fixture lost its actual public fork executor: %T", caps.RunFork)
						}
					}
					return caps, err
				}
				t.Cleanup(func() { buildSelectedAPICapabilities = previousCapabilities })
				previous := projectRuntimePersistenceForServe
				projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
					selected = owner
					return previous(owner)
				}
				t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
				// Authored state mutation reaches the supported fork surface without
				// a post-frontier publication crossing the replay-scope policy.
				root := canonicalrouting.CopyForkReceiverBusinessMutationOwnership(t, false)
				targetRoot := root
				if name == "same_name_agent_control" {
					writeSelectedForkAgentProofFixture(t, root, "loaded-decoy", "[receiver.closed]", "SOURCE CONFIGURATION MUST NOT EXECUTE IN THE FORK", "return {'text': 'Source-only delivery.', 'usage': {'input_tokens': 2, 'output_tokens': 2}}")
				}
				if declaredAgent {
					targetRoot = canonicalrouting.CopyForkReceiverBusinessMutationOwnership(t, false)
					writeSelectedForkAgentProofFixture(t, targetRoot, "observer", "[work.ready]", "Observe the explicitly delivered closure event.", "return {'text': 'Observed delivery.', 'usage': {'input_tokens': 1, 'output_tokens': 1}}")
				}
				checkBusiness := func(t *testing.T, endpoint, runID, eventID, entityID string) {
					if declaredAgent {
						requireSelectedForkMixedBusinessMutation(t, endpoint, selected.RuntimeDeps().EventStore, runID, eventID, entityID)
					} else {
						requireWorkspaceProofBusinessMutation(t, endpoint, selected.RuntimeDeps().EventStore, selected.RuntimeDeps().DeliveryStore, runID, eventID, entityID)
					}
				}
				rt := startWorkspaceLiveGatewayProofRuntime(t, backend, root, "", nil, "127.0.0.1:0")
				fieldReader := rt.WorkflowTargets
				if fieldReader == nil {
					t.Fatal("source proof requires its original receiver target reader")
				}
				if name == "same_name_agent_control" {
					declarations := semanticview.AgentDeclarations(rt.Runtime.Options.WorkflowModule.SemanticSource())
					if len(declarations) != 1 || declarations[0].OwnerFlowID != "consumer" || declarations[0].LocalID != "same-name" || declarations[0].Entry.Role != "loaded-decoy" {
						t.Fatalf("loaded source lost the distinct same-name declaration: %+v", declarations)
					}
				}
				seed := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
					"event_name": "start.seeded", "bundle_hash": rt.BundleHash,
					"payload": map[string]any{"token": "receiver-proof"}, "idempotency_key": "fork-settlement-seed",
				})
				rootEvent := storetest.LoadCanonicalEventRecord(t, t.Context(), rt.Events, seed.EventID)
				if rootEvent.RunID() != seed.RunID || rootEvent.ExecutionMode() != rt.Runtime.ExecutionPosture.RootMode() {
					t.Fatalf("live receiver source changed its root mode: run=%s mode=%s", rootEvent.RunID(), rootEvent.ExecutionMode())
				}
				waitWorkspaceProofPipelineHandoff(t, servedWorkspaceProofRuntime{Events: selected.RuntimeDeps().EventStore}, seed.RunID)
				requested := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
					"event_name": "start.requested", "run_id": seed.RunID, "source_event_id": seed.EventID,
					"payload": map[string]any{"token": "receiver-proof"}, "idempotency_key": "fork-settlement-request",
				})
				waitWorkspaceProofPipelineHandoff(t, servedWorkspaceProofRuntime{Events: selected.RuntimeDeps().EventStore}, seed.RunID)
				frontier := requireWorkspaceProofWorkReadyEvent(t, rt.Endpoint, selected.RuntimeDeps().EventStore, seed.RunID)
				sourceRows := readWorkspaceProofReceiverRows(t, selected.RuntimeDeps().EventStore, seed.RunID)
				requireWorkspaceProofBusinessMutation(t, rt.Endpoint, selected.RuntimeDeps().EventStore, selected.RuntimeDeps().DeliveryStore, seed.RunID, frontier, sourceRows["consumer"].ID)
				ctx, cancel := context.WithTimeout(servedRuntimeProofAuthorActivityContext(t, rt.Runtime, rt.BundleHash, rt.ForkRuntime.ProcessCapability), 30*time.Second)
				defer cancel()
				if err := waitExactOriginPublications(t.Context(), publication, seed.EventID, requested.EventID); err != nil {
					t.Fatal(err)
				}
				requireServedOKJSONRPC(t, rt.Endpoint, "run.pause", map[string]any{"run_id": seed.RunID, "idempotency_key": "source-fixture-pause"})
				requireServedOKJSONRPC(t, rt.Endpoint, "run.stop", map[string]any{"run_id": seed.RunID, "idempotency_key": "source-fixture-stop"})
				sourceBefore := readWorkspaceProofSourceDomain(t, selected.RuntimeDeps().EventStore, seed.RunID)
				family, ok := selected.RunFork()
				if !ok {
					t.Fatal("missing selected fork owner")
				}
				barrier := &forkReceiverExecutionBarrier{
					claimed: make(chan forkReceiverExecutionObservation, 1), settled: make(chan forkReceiverExecutionObservation, 1),
					resumeClaim: make(chan struct{}), resumeSettlement: make(chan struct{}),
				}
				resumeClaim := func() { barrier.releaseClaim.Do(func() { close(barrier.resumeClaim) }) }
				resumeSettlement := func() { barrier.releaseSettlement.Do(func() { close(barrier.resumeSettlement) }) }
				t.Cleanup(resumeClaim)
				t.Cleanup(resumeSettlement)
				forkOptions := rt.ForkRuntime
				if declaredAgent {
					manager := workspace.NewHostManager()
					cfg := workspace.DefaultHostConfig()
					cfg.WorkspaceRoot = t.TempDir()
					manager.SetConfig(cfg)
					forkOptions.Workspace = manager
				}
				forkOptions.AgentManagerOptions = runtimemanager.AgentManagerOptions{TestLifecycleProbe: barrier}
				targetBundle := loadWorkflowValidationBundleAt(t, root)
				request := runforkexecution.SelectedContractExecutionRequest{
					SourceRunID: seed.RunID, At: frontier, ExpectedBundleHash: rt.BundleHash,
					SourceLoader: runforkexecution.SourceArtifactSelectedContractSourceLoader{
						RepoRoot: repoRootForTest(), Store: selected.SourceArtifactStore(),
					},
					ContractSelection:  runforkadmission.SelectedContractSelection(semanticview.Wrap(targetBundle)),
					AgentRuntime:       forkOptions,
					LiveRuntime:        rt.Runtime,
					LiveContexts:       publicExecutor.RuntimeContexts,
					LiveRuns:           publicExecutor.LiveRuns,
					AcquireLiveRuntime: publicExecutor.AcquireLiveRuntime,
				}
				if declaredAgent {
					targetBundle = loadWorkflowValidationBundleAt(t, targetRoot)
					fact, err := prepareServeSourceArtifact(ctx, selected.SourceArtifactWriter(), targetBundle)
					if err != nil || fact.BundleHash() == rt.BundleHash {
						t.Fatalf("register distinct unloaded target: %v", err)
					}
					request.ContractSelection = runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeBundleHash, BundleHash: fact.BundleHash()}
					request.ExpectedBundleHash = fact.BundleHash()
					request.LiveRuntime = nil
				}
				rootedTarget, err := targetBundle.RootedSource()
				if err != nil {
					t.Fatal(err)
				}
				request.ForkOperation = &runfork.ForkOperationRequest{
					OperationID: uuid.NewString(), Actor: "receiver-settlement", IdempotencyKey: name, TransportHash: name,
					SourceRunID: request.SourceRunID, ForkEventID: request.At, TargetBundleHash: request.ExpectedBundleHash,
					TargetRootReference: rootedTarget.Admission().Reference(), ContractSelection: request.ContractSelection,
				}
				var execution runforkexecution.SelectedContractExecutionResult
				var executionErr error
				executed := make(chan struct{})
				go func() {
					defer close(executed)
					execution, executionErr = family.Execute(ctx, request)
				}()
				defer func() {
					resumeClaim()
					resumeSettlement()
					cancel()
					<-executed
				}()
				select {
				case <-executed:
					if executionErr != nil || !execution.Activation.Activated || execution.ExecutedEventCount != 0 || len(execution.ForkEvents) != 0 {
						t.Fatalf("expected live acknowledgment before receiver work: %+v error=%v", execution, executionErr)
					}
				case <-ctx.Done():
					t.Fatal("fork did not acknowledge before receiver settlement")
				}
				await := func(ch <-chan forkReceiverExecutionObservation) forkReceiverExecutionObservation {
					t.Helper()
					select {
					case observation := <-ch:
						return observation
					case <-ctx.Done():
						t.Fatalf("fork receiver barrier: %v", ctx.Err())
					}
					return forkReceiverExecutionObservation{}
				}
				claimed := await(barrier.claimed)
				claim, ok := runtimedelivery.ClaimFromContext(claimed.ctx)
				if !ok || claim.Validate() != nil || claim.RunID() == seed.RunID {
					t.Fatal("barrier did not receive a real child-fork claim")
				}
				admission, ok := managedexecution.FromContext(claimed.ctx)
				if !ok || admission.Kind != managedexecution.KindSelectedContractFork || admission.RunID != claim.RunID() {
					t.Fatal("receiver did not retain actual selected-fork execution context")
				}
				rawTarget, claimStorage := readWorkspaceProofClaimStorage(t, selected.RuntimeDeps().EventStore, selected.RuntimeDeps().DeliveryStore, claim)
				status, version := string(claimStorage.Status), claimStorage.ClaimVersion
				var target events.DeliveryTargetOwnership
				if err := json.Unmarshal([]byte(rawTarget), &target); err != nil {
					t.Fatal(err)
				}
				if !target.ExistingEntity() || target.Route().FlowID != "consumer" || target.Route().FlowInstance != "consumer" || status != "in_progress" || version != claim.Version() {
					t.Fatalf("claim lacks exact committed receiving target: %s status=%s version=%d", rawTarget, status, version)
				}
				forkRows := readWorkspaceProofReceiverRows(t, selected.RuntimeDeps().EventStore, claim.RunID())
				receiver := forkRows["consumer"]
				if receiver.ID != target.Route().EntityID || receiver.State != "active" || receiver.Type != "state" || receiver.Fields["marker"] != "consumer-owned" || receiver.Fields["processed_token"] != "seeded" || receiver.ID == forkRows["producer"].ID {
					t.Fatalf("fork preparation borrowed producer state: %+v", forkRows)
				}
				beforeFields, beforeRevision := readWorkspaceProofReceiverFields(t, fieldReader, claim.RunID(), receiver)
				if unavailable {
					// Invalidate the real receiver only after materialization, publication
					// and claim commit. Its target and business fields remain untouched.
					if err := storetest.InstallActiveForkReceiverHeaderDoneFault(claimed.ctx, selected.RuntimeDeps().EventStore, claim.RunID(), receiver.ID); err != nil {
						t.Fatal(err)
					}
				}
				wantStatus := "delivered"
				if unavailable {
					wantStatus = "dead_letter"
				}
				if newerClaim {
					requireForkReceiverStaleClaimStoreFence(t, selected, claimed, claim)
				}
				resumeClaim()
				if !newerClaim {
					settled := await(barrier.settled)
					settledClaim, ok := runtimedelivery.ClaimFromContext(settled.ctx)
					if !ok || !settledClaim.Same(claim) || settled.signal.EventID != claimed.signal.EventID || settled.signal.Status != wantStatus {
						t.Fatalf("receiver settled a different claim or disposition: %+v, want %s", settled.signal, wantStatus)
					}
					afterTarget, settledStorage := readWorkspaceProofClaimStorage(t, selected.RuntimeDeps().EventStore, selected.RuntimeDeps().DeliveryStore, claim)
					status, version = string(settledStorage.Status), settledStorage.ClaimVersion
					if status != wantStatus || version != claim.Version() || afterTarget != rawTarget {
						t.Fatalf("settlement changed ownership/version: status=%s version=%d target=%s", status, version, afterTarget)
					}
					physical := readWorkspaceProofSourceDomain(t, selected.RuntimeDeps().EventStore, claim.RunID())
					outcomes, openAttempts, err := workspaceProofClaimAttemptCounts(physical["event_delivery_attempts"], claim.DeliveryID(), claim.Version(), wantStatus)
					if err != nil || outcomes != 1 {
						t.Fatalf("exact claim outcomes=%d err=%v", outcomes, err)
					}
					if openAttempts != 0 {
						t.Fatalf("settled receiver retained open attempts=%d", openAttempts)
					}
					afterFields, afterRevision := readWorkspaceProofReceiverFields(t, fieldReader, claim.RunID(), receiver)
					if unavailable {
						if afterFields != beforeFields || afterRevision != beforeRevision {
							t.Fatal("unavailable receiver settlement mutated business fields or revision")
						}
						receiver.State = "done"
					} else {
						if afterRevision != beforeRevision+1 {
							t.Fatalf("available receiver mutation revision=%d want=%d", afterRevision, beforeRevision+1)
						}
						receiver.Fields["processed_token"] = "receiver-proof"
					}
					forkRows["consumer"] = receiver
					if actual := readWorkspaceProofReceiverRows(t, selected.RuntimeDeps().EventStore, claim.RunID()); !reflect.DeepEqual(forkRows, actual) {
						t.Fatalf("receiver execution changed child or producer state beyond its exact authored write or availability fault: expected=%+v actual=%+v", forkRows, actual)
					}
					if unavailable {
						requireWorkspaceProofNoBusinessEmissions(t, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID)
					}
				}
				var failedReceiver runtimedelivery.Snapshot
				if unavailable {
					var err error
					failedReceiver, err = selected.RuntimeDeps().DeliveryStore.Snapshot(ctx, claim.DeliveryID())
					if err != nil || failedReceiver.Status != runtimedelivery.StatusDeadLetter || failedReceiver.ReasonCode == "" || failedReceiver.Failure == nil || runtimefailures.ValidateEnvelope(*failedReceiver.Failure) != nil {
						t.Fatalf("failed receiver lacks canonical terminal evidence before activation: %+v error=%v", failedReceiver, err)
					}
				}
				resumeSettlement()
				var terminalReceipt storetest.SemanticEventFixtureEvidence
				if unavailable {
					waitWorkspaceProofPipelineReceipt(t, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID, "dead_letter")
					terminalReceipt = storetest.ReadSemanticEventFixtureEvidence(t, ctx, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID)
					if terminalReceipt.PipelineReceiptReason == "" || terminalReceipt.PipelineReceiptFailure == nil || runtimefailures.ValidateEnvelope(*terminalReceipt.PipelineReceiptFailure) != nil {
						t.Fatalf("terminal pipeline receipt lost its visible failure before activation acknowledgment: %+v", terminalReceipt)
					}
				}
				if execution.Materialization.ForkRunID != claim.RunID() {
					t.Fatal("returned fork differs from actual receiver claim")
				}
				waitForkReceiverExecutionCompletion(t, selected, ctx, claim, unavailable)
				if unavailable {
					requireFailedOwedReceiverFork(t, ctx, selected.RuntimeDeps().EventStore, failedReceiver)
				} else {
					a9WaitForForkHandoff(t, selected.RuntimeDeps().EventStore, claim.RunID())
					// Native close precedes ordinary reconciliation under this lock,
					// and the retained owner retires its grant after unlocking.
					release := publicExecutor.RuntimeContexts.BeginLiveRunSelection()
					release()
					if declaredAgent {
						waitReceiverGrantRetirement(t, ctx, selected.RuntimeDeps().EventStore, claim.RunID())
					}
				}
				wantReceipt := "success"
				if unavailable {
					wantReceipt = "dead_letter"
				}
				waitWorkspaceProofPipelineReceipt(t, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID, wantReceipt)
				if unavailable {
					receipt := storetest.ReadSemanticEventFixtureEvidence(t, ctx, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID)
					after, err := selected.RuntimeDeps().DeliveryStore.Snapshot(ctx, claim.DeliveryID())
					if err != nil || after.Status != failedReceiver.Status || after.ReasonCode != failedReceiver.ReasonCode || !reflect.DeepEqual(after.Failure, failedReceiver.Failure) ||
						receipt.PipelineReceiptCount != 1 || receipt.PipelineReceiptOutcome != "dead_letter" || receipt.PipelineReceiptReason != terminalReceipt.PipelineReceiptReason || !reflect.DeepEqual(receipt.PipelineReceiptFailure, terminalReceipt.PipelineReceiptFailure) {
						t.Fatalf("activation rewrote terminal receiver failure as success: before=%+v after=%+v receipt=%+v error=%v", failedReceiver, after, receipt, err)
					}
				}
				if newerClaim {
					requireWorkspaceProofNoBusinessEmissions(t, selected.RuntimeDeps().EventStore, claim.RunID(), claimed.signal.EventID)
					receiver.State = "done"
					forkRows["consumer"] = receiver
					if actual := readWorkspaceProofReceiverRows(t, selected.RuntimeDeps().EventStore, claim.RunID()); !reflect.DeepEqual(forkRows, actual) {
						t.Fatalf("stale runtime claim changed receiver or producer state: expected=%+v actual=%+v", forkRows, actual)
					}
					fields, revision := readWorkspaceProofReceiverFields(t, fieldReader, claim.RunID(), receiver)
					if fields != beforeFields || revision != beforeRevision {
						t.Fatalf("stale runtime claim changed business fields/revision: %s revision=%d", fields, revision)
					}
				}
				if !unavailable {
					checkBusiness(t, rt.Endpoint, claim.RunID(), claimed.signal.EventID, receiver.ID)
				}
				if name == "same_name_agent_control" {
					requireForkSourceSelfReleaseConservation(t, selected.RuntimeDeps().EventStore, seed.RunID, sourceBefore)
				} else if !reflect.DeepEqual(sourceBefore, readWorkspaceProofSourceDomain(t, selected.RuntimeDeps().EventStore, seed.RunID)) {
					t.Fatal("fork receiver execution or settlement mutated source domain")
				}
				if !unavailable {
					requireSelectedForkPublicControlBoundary(t, rt.Endpoint, selected.RuntimeDeps().EventStore, rt.BundleHash, claim.RunID(), claimed.signal.EventID, declaredAgent, 1)
				}
			})
		}
	}
}

func waitReceiverGrantRetirement(t *testing.T, ctx context.Context, owner runtimebus.EventStore, runID string) {
	t.Helper()
	for {
		rows, err := workspaceProofPhysicalRows(readWorkspaceProofApplication(t, owner)["runtime_generation_grants"])
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			child, _ := workspaceProofPhysicalText(row, "selected_fork_run_id")
			state, _ := workspaceProofPhysicalText(row, "state")
			if child == runID && state == "retired" {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("selected grant for %s did not retire: %v", runID, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func requireFailedOwedReceiverFork(t *testing.T, ctx context.Context, native any, failed runtimedelivery.Snapshot) {
	t.Helper()
	for {
		executor, err := storetest.ReadSelectedExecutionStorage(ctx, native, failed.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if executor.State == "closed" {
			run, err := storetest.ReadRuntimeLogRunSnapshot(ctx, native, failed.RunID)
			if err != nil || executor.RunStatus != "failed" || !reflect.DeepEqual(run.Failure, failed.Failure) {
				t.Fatalf("owed node failure did not end its fork with the same reason: executor=%+v run=%+v node=%+v err=%v", executor, run.Failure, failed.Failure, err)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("selected executor did not close: %+v: %v", executor, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func writeSelectedForkAgentProofFixture(t *testing.T, root, role, subscriptions, prompt, body string) {
	t.Helper()
	for _, dir := range []string{"prompts", "mocks"} {
		if err := os.MkdirAll(filepath.Join(root, "consumer", dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for file, contents := range map[string]string{
		"agents.yaml":         "same-name:\n  role: " + role + "\n  model: regular\n  intent: prompts/observer.md\n  subscriptions: " + subscriptions + "\n  emit_events: []\n  mock:\n    kind: python\n    module: mocks/observer.py\n",
		"prompts/observer.md": prompt + "\n",
		"mocks/observer.py":   "def handle(input):\n    " + body + "\n",
	} {
		if err := os.WriteFile(filepath.Join(root, "consumer", file), []byte(contents), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func requireSelectedForkPublicControlBoundary(t *testing.T, endpoint string, owner runtimebus.EventStore, loadedBundleHash, runID, eventID string, declaredAgent bool, completionCount int) {
	t.Helper()
	logs := owner.(interface {
		ListOperatorRuntimeLogs(context.Context, operatorread.OperatorRuntimeLogListOptions) (operatorread.OperatorRuntimeLogListResult, error)
	})
	dispatchDeadline := time.Now().Add(servedProofPollDeadline)
	for {
		page, err := logs.ListOperatorRuntimeLogs(t.Context(), operatorread.OperatorRuntimeLogListOptions{RunID: runID,
			Component: "run_fork", ActionOrEventType: "selected_contract_event_dispatched", Limit: 2})
		if err != nil || page.NextCursor != "" || len(page.Logs) > 1 {
			t.Fatalf("selected dispatch observation: %+v error=%v", page, err)
		}
		if len(page.Logs) == 1 {
			if page.Logs[0].EventID != eventID {
				t.Fatalf("selected dispatch changed its exact event: %+v", page.Logs[0])
			}
			break
		}
		if time.Now().After(dispatchDeadline) {
			t.Fatal("selected initial dispatch did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if declaredAgent {
		deadline := time.Now().Add(servedProofPollDeadline)
		for {
			page, err := logs.ListOperatorRuntimeLogs(t.Context(), operatorread.OperatorRuntimeLogListOptions{RunID: runID,
				Component: "agent-manager", ActionOrEventType: "delivery_lifecycle_transition", Limit: 100})
			if err != nil || page.NextCursor != "" {
				t.Fatalf("selected agent settlement observation: %+v error=%v", page, err)
			}
			settled := false
			for _, entry := range page.Logs {
				if entry.EventID == eventID && entry.AgentID == "same-name" && entry.DeliveryState == "delivered" && entry.Reason == "agent_processed" {
					settled = true
				}
			}
			if settled {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("selected agent did not finish its delivery lifecycle diagnostic")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if declaredAgent {
		requireSelectedForkDeclaredAgentReads(t, endpoint, owner, loadedBundleHash, runID, completionCount)
	}
	// The immutable ACK has transferred this child to ordinary live authority.
	for _, control := range []struct{ method, status string }{{"run.pause", "paused"}, {"run.continue", "live"}} {
		requireServedOKJSONRPC(t, endpoint, control.method, map[string]any{"run_id": runID, "idempotency_key": uuid.NewString()})
		var readback struct {
			Run struct{ Status string } `json:"run"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": runID}, &readback)
		if readback.Run.Status != control.status {
			t.Fatalf("acknowledged child %s: %+v", control.method, readback)
		}
	}
	var result struct {
		OK bool `json:"ok"`
	}
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": runID, "idempotency_key": uuid.NewString()})
	requireServedJSONRPCResult(t, endpoint, "run.stop", map[string]any{"run_id": runID, "idempotency_key": "selected-exact-stop"}, &result)
	if !result.OK {
		t.Fatal("selected public stop did not return its terminal result")
	}
	var terminal struct {
		Run struct {
			Status string `json:"status"`
		} `json:"run"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": runID}, &terminal)
	if terminal.Run.Status != "cancelled" {
		t.Fatalf("public selected stop readback = %+v", terminal)
	}
}

func requireSelectedForkDeclaredAgentReads(t *testing.T, endpoint string, owner runtimebus.EventStore, loadedBundleHash, runID string, completionCount int) {
	t.Helper()
	before := readWorkspaceProofApplication(t, owner)
	params := map[string]any{"run_id": runID, "agent_id": "same-name", "flow_instance": "consumer"}
	var detail operatorread.OperatorAgentDetail
	requireServedJSONRPCResult(t, endpoint, "agent.get", params, &detail)
	if detail.Agent.AgentID != "same-name" || detail.Agent.FlowInstance != "consumer" || detail.Agent.Role != "observer" || detail.Agent.ExecutionMode != "live" {
		t.Fatalf("selected agent read lost persisted target: %+v", detail)
	}
	var diagnosis operatorread.OperatorAgentDiagnosis
	requireServedJSONRPCResult(t, endpoint, "agent.diagnose", params, &diagnosis)
	if diagnosis.AgentID != "same-name" || diagnosis.Status != detail.Agent.Status || diagnosis.Queue.PendingCount != 0 {
		t.Fatalf("selected agent diagnosis disagrees with settled target: %+v", diagnosis)
	}
	var diagnostics operatorread.OperatorAgentDeliveryDiagnostics
	requireServedJSONRPCResult(t, endpoint, "agent.delivery_diagnostics", params, &diagnostics)
	if diagnostics.AgentID != "same-name" || len(diagnostics.Failures) != 0 || len(diagnostics.DeadLetters) != 0 {
		t.Fatalf("selected agent diagnostics include foreign or failed work: %+v", diagnostics)
	}
	var lifecycle operatorread.OperatorAgentDeliveryLifecycleList
	requireServedJSONRPCResult(t, endpoint, "agent.delivery_lifecycle", params, &lifecycle)
	if lifecycle.AgentID != "same-name" || len(lifecycle.Deliveries) != 1 {
		t.Fatalf("selected agent lifecycle omitted its one execution: %+v", lifecycle)
	}
	if delivery := lifecycle.Deliveries[0]; delivery.RunID != runID || delivery.Status != "delivered" || delivery.EventName != "producer/work.ready" {
		t.Fatalf("selected agent lifecycle borrowed another run: %+v", delivery)
	}
	var usage operatorread.OperatorAgentUsage
	requireServedJSONRPCResult(t, endpoint, "agent.usage", params, &usage)
	if usage.AgentID != "same-name" || usage.Usage.Exact.LedgerEntries != completionCount || usage.Usage.Estimated.LedgerEntries != 0 {
		t.Fatalf("selected agent usage lost its exact live turn: %+v", usage)
	}
	requireSelectedForkDurablePublicReads(t, endpoint, owner, loadedBundleHash, runID, completionCount)
	after := readWorkspaceProofApplication(t, owner)
	if !reflect.DeepEqual(before, after) {
		for table, rows := range before {
			if !reflect.DeepEqual(rows, after[table]) {
				t.Errorf("selected agent read changed %s: before=%v after=%v", table, rows, after[table])
			}
		}
		t.Fatal("selected agent reads changed durable state")
	}
}

func requireSelectedForkMixedBusinessMutation(t *testing.T, endpoint string, owner runtimebus.EventStore, runID, eventID, entityID string) {
	t.Helper()
	var event operatorread.OperatorEventFull
	requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
	if event.RunID != runID || len(event.Deliveries) != 2 {
		t.Fatalf("mixed frontier did not retain both recipients: %+v", event)
	}
	kinds := map[string]int{}
	for _, delivery := range event.Deliveries {
		kinds[delivery.SubscriberType]++
		if delivery.Status != "delivered" || delivery.Failure != nil || delivery.RetryCount != 0 {
			t.Fatalf("mixed frontier failed to settle: %+v", delivery)
		}
		if delivery.SubscriberType == "node" && delivery.Target != (operatorread.OperatorDeliveryTarget{Kind: "existing_entity", FlowID: "consumer", FlowInstance: "consumer", EntityID: entityID}) {
			t.Fatalf("mixed frontier borrowed another entity: %+v", delivery)
		}
		outcomes, err := storetest.ReadVersionOneDeliveredSettlementCount(context.Background(), owner, delivery.DeliveryID)
		if err != nil || outcomes != 1 {
			t.Fatalf("mixed frontier missing exact settlement: count=%d err=%v", outcomes, err)
		}
	}
	if kinds["node"] != 1 || kinds["agent"] != 1 {
		t.Fatalf("mixed frontier recipient census: %v", kinds)
	}
	raw, err := storetest.ReadSelectedForkAuthoredMutation(context.Background(), owner, runID, entityID, eventID)
	if err != nil {
		t.Fatal(err)
	}
	var value string
	if err := json.Unmarshal([]byte(raw), &value); err != nil || value != "receiver-proof" {
		t.Fatalf("mixed frontier lost authored mutation: %s %v", raw, err)
	}
}

// Failed deliveries have no successful pipeline handoff stamp. The lifecycle
// owner decides terminality; callers retain their exact outcome/receipt checks.
func waitForkReceiverExecutionCompletion(t *testing.T, selected *selectedStoreOwner, ctx context.Context, claim runtimedelivery.Claim, terminalFailure bool) {
	t.Helper()
	if !terminalFailure {
		waitWorkspaceProofPipelineHandoff(t, servedWorkspaceProofRuntime{Events: selected.RuntimeDeps().EventStore}, claim.RunID())
		return
	}
	owner := selected.RuntimeDeps().DeliveryStore
	snapshot, err := owner.Snapshot(ctx, claim.DeliveryID())
	if err != nil || snapshot.Status != runtimedelivery.StatusDeadLetter {
		t.Fatalf("failed receiver lacks terminal dead-letter settlement: status=%s err=%v", snapshot.Status, err)
	}
	continuation, err := owner.ObserveDeliveryContinuation(ctx, snapshot.Authority, claim.DeliveryID())
	if err != nil || continuation.Disposition != runtimedelivery.ClaimTerminal {
		t.Fatalf("terminal receiver retained recovery work: %+v err=%v", continuation, err)
	}
}

// This row challenges the real store with the old token while the runtime is
// held. It proves mutation fencing, not private in-memory continuation identity.
// Only canonical parent terminalization is allowed to retire the newer claim.
func requireForkReceiverStaleClaimStoreFence(t *testing.T, selected *selectedStoreOwner, observation forkReceiverExecutionObservation, old runtimedelivery.Claim) {
	t.Helper()
	deps := selected.RuntimeDeps()
	owner := deps.DeliveryStore
	snapshot, err := owner.Snapshot(observation.ctx, old.DeliveryID())
	if err != nil {
		t.Fatal(err)
	}
	prepared, found, err := deps.EventBusDurable.PreparedEvents.LoadPreparedPublishEvent(observation.ctx, observation.signal.EventID)
	if err != nil || !found || prepared.Validate() != nil {
		t.Fatalf("load actual committed fork event: found=%t err=%v", found, err)
	}
	// Age the exact obligation/attempt timestamp pairs atomically, as in the
	// lifecycle conformance fixture. ClaimDelivery alone mints the successor.
	if err := storetest.ExpireExactDeliveryClaimFault(observation.ctx, deps.EventStore, old); err != nil {
		t.Fatal(err)
	}
	claimed, err := owner.ClaimDelivery(observation.ctx, snapshot.Authority, prepared.Event.Event(), snapshot.Route)
	if err != nil {
		t.Fatal(err)
	}
	newer, ok := claimed.Acquired()
	if !ok || newer.Claim.Same(old) || newer.Claim.Version() != old.Version()+1 {
		t.Fatal("real store did not acquire a distinct successor claim")
	}
	before, err := owner.Snapshot(observation.ctx, old.DeliveryID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.RenewClaim(observation.ctx, old); !errors.Is(err, runtimedelivery.ErrConflict) {
		t.Fatalf("stale renewal was not fenced: %v", err)
	}
	failure := runtimefailures.FromError(errors.New("stale receiver attempt must not settle successor"), "fork-receiver-test", "settlement")
	if _, err := owner.SettleFailure(observation.ctx, old, runtimedelivery.Settlement{
		Disposition: runtimedelivery.FailureDeadLetter, ReasonCode: "stale_receiver_test",
		Failure: &failure.Failure, RuleSelection: runtimedelivery.NotApplicableHandlerRuleObservation(),
	}); !errors.Is(err, runtimedelivery.ErrConflict) {
		t.Fatalf("stale failure settlement was not fenced: %v", err)
	}
	after, err := owner.Snapshot(observation.ctx, old.DeliveryID())
	if err != nil || !reflect.DeepEqual(before, after) || after.Status != runtimedelivery.StatusInProgress {
		t.Fatalf("stale mutations damaged the new claim: before=%+v after=%+v err=%v", before, after, err)
	}
	if outcomes, err := owner.Outcomes(observation.ctx, old.DeliveryID()); err != nil || len(outcomes) != 0 {
		t.Fatalf("stale attempt invented terminal evidence: outcomes=%+v err=%v", outcomes, err)
	}
	if renewed, err := owner.RenewClaim(observation.ctx, newer.Claim); err != nil || !renewed.Acknowledged || renewed.Snapshot.ClaimVersion != newer.Claim.Version() {
		t.Fatalf("new claimant could not perform its own mutation: %+v err=%v", renewed, err)
	}
	continuation, err := owner.ObserveDeliveryContinuation(observation.ctx, snapshot.Authority, old.DeliveryID())
	if err != nil || continuation.Disposition != runtimedelivery.ClaimBusy {
		t.Fatalf("new claim lost durable continuation eligibility: %+v err=%v", continuation, err)
	}
	terminalized, err := owner.TerminalizeRun(observation.ctx, old.RunID(), "fork_receiver_test_cleanup")
	if err != nil || len(terminalized) != 1 || terminalized[0].Previous.ClaimVersion != newer.Claim.Version() || terminalized[0].Current.Status != runtimedelivery.StatusDeadLetter {
		t.Fatalf("canonical parent cleanup did not retire exact successor: %+v err=%v", terminalized, err)
	}
}
