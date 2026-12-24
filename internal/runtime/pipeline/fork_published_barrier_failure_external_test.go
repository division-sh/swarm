package pipeline_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/fanoutbarrier"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/store/storetest"
)

type forkProofStore interface {
	RuntimeDeps() runtime.RuntimeDeps
	Entities() apiv1.EntityReadStore
	Runs() apiv1.RunReadStore
}

type forkProofOperations interface {
	Operations() apiv1.RunForkOperationReader
	RetireSelectedContexts(context.Context) error
}

func verifyPublishedBarrierCompletionFailure(t *testing.T, ctx context.Context, selected forkProofStore, family forkProofOperations, proofRequest storetest.SelectedForkReceiverExecutionProofRequest, activation runfork.ForkOperationRecord, plan runfork.RunForkPlan, original, observed forkEngineObservation, probe *publishedBarrierClaimProbe, sourceRun string, sourceBefore operatorread.OperatorEntityFull, proof publishedBarrierCompletionProof) {
	t.Helper()
	claim, valid := deliverylifecycle.ClaimFromContext(observed.ctx)
	if !valid {
		t.Fatal("completion failure requires its actual claim")
	}
	snapshot, err := selected.RuntimeDeps().DeliveryStore.Snapshot(ctx, claim.DeliveryID())
	if err != nil || snapshot.Status != deliverylifecycle.StatusInProgress || snapshot.EventID != observed.id {
		t.Fatalf("completion failure lacks the exact pending occurrence: %+v err=%v", snapshot, err)
	}
	entityID := snapshot.Route.Target.Route().EntityID
	before, err := selected.Entities().LoadOperatorEntity(ctx, entityID, claim.RunID())
	if err != nil {
		t.Fatal(err)
	}
	projection, err := storetest.ReadTrackedEntityMutationProjectionStorage(ctx, selected.RuntimeDeps().DeliveryStore, claim.RunID(), entityID)
	if err != nil {
		t.Fatal(err)
	}
	var transactions *storetest.TransactionCollector
	if proof == publishedBarrierCompletionSQLFailure {
		if err := storetest.SetBarrierCompletionPublicationFault(ctx, selected.RuntimeDeps().DeliveryStore, claim.RunID(), entityID, forkFixtureEntityRevision(t, before.Entity.Revision), len(projection.Mutations), true); err != nil {
			t.Fatal(err)
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if err := storetest.SetBarrierCompletionPublicationFault(cleanup, selected.RuntimeDeps().DeliveryStore, claim.RunID(), entityID, forkFixtureEntityRevision(t, before.Entity.Revision), len(projection.Mutations), false); err != nil {
				t.Error(err)
			}
		}()
		transactions = storetest.CollectTransactions(t, selected.RuntimeDeps().DeliveryStore, storetest.TransactionProbeOptions{})
	}
	close(probe.resume)
	if _, err := probe.Wait(ctx, lifecycleprobe.Signal{Kind: lifecycleprobe.DeliveryStatusChanged, EventID: observed.id, SubscriberID: claim.SubscriberID(), SubscriberType: "node", Status: "dead_letter"}); err != nil {
		diagnostic, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		physical, readErr := selected.RuntimeDeps().DeliveryStore.Snapshot(diagnostic, claim.DeliveryID())
		t.Logf("completion failure exact delivery: %+v read_error=%v", physical, readErr)
		report, readErr := selected.Runs().LoadRunDebugReport(diagnostic, claim.RunID(), operatorread.RunDebugQueryOptions{})
		t.Logf("completion failure durable pipeline/runtime: deliveries=%+v failures=%+v fanout=%+v logs=%+v read_error=%v", report.Deliveries, report.FailedDeliveries, report.FanOut, report.RuntimeLogs, readErr)
		t.Fatal(err)
	}
	settled, err := selected.RuntimeDeps().DeliveryStore.Snapshot(ctx, claim.DeliveryID())
	if err != nil || !settled.MatchesSettlementClaim(claim) || settled.Status != deliverylifecycle.StatusDeadLetter || settled.ReasonCode != "handler_terminal_failure" ||
		settled.Failure == nil || failures.ValidateEnvelope(*settled.Failure) != nil || settled.Failure.Component != "workflow-runtime" || settled.Failure.Operation != "execute_handler" {
		t.Fatalf("completion failure lost exact canonical dead-letter evidence: %+v err=%v", settled, err)
	}
	if proof == publishedBarrierCompletionSQLFailure {
		counts := transactions.Snapshot().Total
		copies := counts.JSONCopies.WorkflowHeader
		t.Logf("real selected completion SQL rollback: counts=%+v", counts)
		if settled.Failure.Class != failures.ClassInternalFailure || settled.Failure.Detail.Code != "unclassified_runtime_error" ||
			copies.SucceededCalls != 1 || copies.CommittedBytes != 0 || copies.RollbackAttemptedBytes == 0 {
			t.Fatalf("completion did not fail inside its actual mutation after the header write: failure=%+v counts=%+v", settled.Failure, counts)
		}
	}
	key := plan.FanOutObligations[0].Intent.Request.Key
	key.RunID = claim.RunID()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, selected.RuntimeDeps().DeliveryStore, observed.id)
		if err == nil {
			if receipt.Outcome != "dead_letter" || receipt.Reason != settled.ReasonCode {
				t.Fatalf("completion failure was reinterpreted as successful handoff: %+v", receipt)
			}
			break
		}
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	receiptBefore, err := storetest.ReadLatestPlatformPipelineReceiptStorage(ctx, selected.RuntimeDeps().DeliveryStore, observed.id)
	if err != nil || !receiptBefore.Found || receiptBefore.Outcome != "dead_letter" {
		t.Fatalf("completion failure lost its terminal receipt before activation acknowledgment: %+v err=%v", receiptBefore, err)
	}
	failureBefore, err := failures.UnmarshalEnvelope(receiptBefore.Failure)
	if err != nil || !reflect.DeepEqual(failureBefore, *settled.Failure) {
		t.Fatalf("completion receipt changed its exact failure envelope: failure=%s err=%v", receiptBefore.Failure, err)
	}
	waitPipelineForkClosed(t, ctx, selected, claim.RunID(), "failed")
	receiptAfter, err := storetest.ReadLatestPlatformPipelineReceiptStorage(ctx, selected.RuntimeDeps().DeliveryStore, observed.id)
	if err != nil || !reflect.DeepEqual(receiptBefore, receiptAfter) {
		t.Fatalf("activation changed the terminal pipeline receipt: before=%+v after=%+v err=%v", receiptBefore, receiptAfter, err)
	}
	reasonAfter, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, selected.RuntimeDeps().DeliveryStore, observed.id)
	if err != nil || reasonAfter.Outcome != "dead_letter" || reasonAfter.Reason != settled.ReasonCode {
		t.Fatalf("activation changed the terminal pipeline outcome or reason: %+v err=%v", reasonAfter, err)
	}
	barrier, err := storetest.ReadExactFanOutBarrier(ctx, selected.RuntimeDeps().DeliveryStore, key)
	if err != nil || barrier.Status != fanoutbarrier.StatusOutcomeDeadLettered || barrier.Summary == nil || *barrier.Summary != (fanoutbarrier.Summary{Total: 1, Succeeded: 1}) ||
		barrier.TransferredOccurrence == nil || barrier.ScheduleActivationID != "" || barrier.TransferredOccurrence.Publication.EventID != observed.id || barrier.TransferredOccurrence.Publication.SourceEventID != original.id {
		t.Fatalf("completion failure lost its pre-ACK summary/lineage or rearmed a timer: %+v err=%v", barrier, err)
	}
	after, err := selected.Entities().LoadOperatorEntity(ctx, entityID, claim.RunID())
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("failed completion committed producer stage/state/revision: before=%+v after=%+v err=%v", before, after, err)
	}
	afterProjection, err := storetest.ReadTrackedEntityMutationProjectionStorage(ctx, selected.RuntimeDeps().DeliveryStore, claim.RunID(), entityID)
	if err != nil || !reflect.DeepEqual(projection, afterProjection) {
		t.Fatalf("failed completion leaked authored mutations or projection: before=%+v after=%+v err=%v", projection, afterProjection, err)
	}
	root, err := selected.Entities().LoadOperatorEntity(ctx, claim.RunID(), claim.RunID())
	if err != nil || root.Fields["completed_total"] != json.Number("0") || forkFixtureEntityRevision(t, root.Entity.Revision) != 1 {
		t.Fatalf("failed completion reached the success consumer: %+v err=%v", root, err)
	}
	if count, err := storetest.ReadLifecycleEventCardinality(ctx, selected.RuntimeDeps().DeliveryStore, claim.RunID(), "producer/batch.completed"); err != nil || count != 0 {
		t.Fatalf("failed completion published a success output: count=%d err=%v", count, err)
	}
	physical := readForkEngineExecutionProof(t, ctx, selected, proofRequest)
	requireUnchangedPipelineFork(t, ctx, family, activation)
	originalRun, err := selected.Runs().LoadRunHeader(ctx, sourceRun)
	if err != nil || originalRun.RunID != sourceRun || originalRun.Status != "paused" {
		t.Fatalf("failed child changed the paused original: %+v err=%v", originalRun, err)
	}
	if physical.ExecutionState != "closed" || physical.RunStatus != "failed" || len(physical.Failure) == 0 {
		t.Fatalf("completion failure did not end the live child: %+v", physical)
	}
	assertForkEnginePipelineSettlement(t, physical, settled)
	if physical.DeadLetterCount != 1 || physical.DeliveryHandoff || physical.PipelineOutcome != "dead_letter" || physical.PipelineReason != settled.ReasonCode {
		t.Fatalf("completion failure lost its one DL or fabricated a success handoff: %+v", physical)
	}
	afterSource, err := selected.Entities().LoadOperatorEntity(ctx, sourceRun, sourceRun)
	if err != nil || !reflect.DeepEqual(sourceBefore, afterSource) {
		t.Fatalf("failed child completion changed source state: %v", err)
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := family.RetireSelectedContexts(cleanup); err != nil {
		t.Fatal(err)
	}
	retired, err := storetest.ReadExactFanOutBarrier(cleanup, selected.RuntimeDeps().DeliveryStore, key)
	if err != nil || !reflect.DeepEqual(barrier, retired) {
		t.Fatalf("explicit retirement rewrote dead-letter business history: %+v err=%v", retired, err)
	}
	joined := readForkEngineExecutionProof(t, cleanup, selected, proofRequest)
	assertForkEnginePipelineSettlement(t, joined, settled)
	if joined.DeadLetterCount != physical.DeadLetterCount || joined.DeliveryHandoff || joined.PipelineOutcome != physical.PipelineOutcome || joined.PipelineReason != physical.PipelineReason ||
		!reflect.DeepEqual(joined.PipelineFailure, physical.PipelineFailure) || joined.ExecutionState != physical.ExecutionState || joined.RunStatus != physical.RunStatus ||
		!reflect.DeepEqual(joined.Failure, physical.Failure) {
		t.Fatalf("retirement changed the exact DL or converted delivery terminality to run failure: %+v", joined)
	}
	requireUnchangedPipelineFork(t, cleanup, family, activation)
}

func readActivatedPipelineFork(t *testing.T, ctx context.Context, family forkProofOperations, operationID, source, child string) runfork.ForkOperationRecord {
	t.Helper()
	record, found, err := family.Operations().LoadForkOperationByID(ctx, operationID)
	if err != nil || !found || record.Validate() != nil || record.Request.OperationID != operationID ||
		record.Request.SourceRunID != source || record.ForkRunID != child || record.Status != runfork.ForkOperationActivated ||
		record.Result == nil || record.Result.ForkRunStatus != "live" || record.Result.SourceRunStatus != "paused" {
		t.Fatalf("missing exact activation: %+v found=%t err=%v", record, found, err)
	}
	return record
}

func requireUnchangedPipelineFork(t *testing.T, ctx context.Context, family forkProofOperations, before runfork.ForkOperationRecord) {
	t.Helper()
	after := readActivatedPipelineFork(t, ctx, family, before.Request.OperationID, before.Request.SourceRunID, before.ForkRunID)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("settlement changed the activation: before=%+v after=%+v", before, after)
	}
}

func waitPipelineForkClosed(t *testing.T, ctx context.Context, selected forkProofStore, runID, status string) {
	t.Helper()
	for {
		state, err := storetest.ReadSelectedExecutionStorage(ctx, selected.RuntimeDeps().DeliveryStore, runID)
		if err != nil {
			t.Fatal(err)
		}
		if state.State == "closed" {
			if state.RunStatus != status || !state.LeaseAbsent {
				t.Fatalf("expected closed/%s, got %+v", status, state)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("fork did not close: %+v: %v", state, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func readPipelineForkKey(t *testing.T, ctx context.Context, family forkProofOperations, operationID, source, child string, want runfork.ForkOperationStatus) runfork.ForkOperationRecord {
	t.Helper()
	record, found, err := family.Operations().LoadForkOperationByID(ctx, operationID)
	if err != nil || !found || record.Validate() != nil || record.Request.OperationID != operationID ||
		record.Request.SourceRunID != source || record.ForkRunID != child || record.Status != want || record.Result != nil {
		t.Fatalf("fork key must be exactly %s without an activation result: %+v found=%t err=%v", want, record, found, err)
	}
	return record
}

func requireEndedPipelineFork(t *testing.T, ctx context.Context, selected forkProofStore, family forkProofOperations, operationID, source, child, wantReason string, execution storetest.SelectedForkReceiverExecutionProof) runfork.ForkOperationRecord {
	t.Helper()
	record := readPipelineForkKey(t, ctx, family, operationID, source, child, runfork.ForkOperationFailed)
	reason, _ := record.Failure.PreactivationReason()
	if execution.ExecutionState != "closed" || execution.RunStatus != "cancelled" || reason != wantReason {
		t.Fatalf("expected a closed fork for the activation refusal: reason=%q execution=%+v", reason, execution)
	}
	original, err := selected.Runs().LoadRunHeader(ctx, source)
	if err != nil || original.RunID != source || original.Status != "paused" {
		t.Fatalf("failed activation changed the paused original: %+v err=%v", original, err)
	}
	return record
}
