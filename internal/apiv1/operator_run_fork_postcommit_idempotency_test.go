package apiv1

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

func TestOperatorRunForkLateWinnerUsesOriginalActorKey(t *testing.T) {
	for _, disposition := range []string{"joined_outcome", "independent_execution_failure", "foreign_source"} {
		t.Run(disposition, func(t *testing.T) {
			operations := newRecordingRunForkOperations()
			selectedTarget, _ := sourceartifactfixture.Rooted(t, "review", runForkTestArtifact)
			availability := &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
				runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, selectedTarget.Admission()),
			}}
			failure := errors.New("independent losing preparation failure")
			var winnerID, loserID string
			executor := &recordingRunForkExecutor{selectedSource: selectedTarget, execute: func(_ context.Context, request RunForkExecutionRequest) (RunForkExecutionResult, error) {
				winner := *request.ForkOperation
				loserID, winnerID = winner.OperationID, uuid.NewString()
				winner.OperationID = winnerID
				result := runForkActivatedTestResult()
				if disposition == "foreign_source" {
					winner.SourceRunID = uuid.NewString()
					result.SourceRunID = winner.SourceRunID
				}
				if err := operations.activate(winner, result); err != nil {
					t.Fatal(err)
				}
				if disposition == "independent_execution_failure" {
					return RunForkExecutionResult{}, failure
				}
				return result, nil
			}}
			opts := RunForkHandlerOptions{Availability: availability, Operations: operations, Executor: executor}
			request := runForkOperationTestRequest("late-winner", "original-late-winner-transport")
			value, err := invokeRunForkOperation(opts, request)
			if disposition != "joined_outcome" {
				if err == nil || value != nil {
					t.Fatalf("unrelated failure or foreign source became a winner response: value=%+v err=%v", value, err)
				}
				if disposition == "independent_execution_failure" && !errors.Is(err, failure) {
					t.Fatalf("winner projection hid the independent failure: %v", err)
				}
			} else {
				result, ok := value.(RunForkExecutionResult)
				if err != nil || !ok || !result.activationAcknowledged || result.ForkRunID != runForkTestForkRunID {
					t.Fatalf("joined winner result depended on losing operation ID: value=%+v err=%v", value, err)
				}
				availability.err = runbundle.ErrRunNotFound
				replayed, err := invokeRunForkOperation(opts, request)
				if err != nil || !reflect.DeepEqual(value, replayed) || executor.calls != 1 || availability.calls != 1 {
					t.Fatalf("winner replay re-executed or re-resolved source: value=%+v replay=%+v err=%v", value, replayed, err)
				}
			}
			if winnerID == "" || winnerID == loserID || len(operations.byID) != 1 || len(operations.byKey) != 1 {
				t.Fatalf("late election did not retain one distinct durable winner: winner=%s loser=%s records=%+v", winnerID, loserID, operations.byID)
			}
			if _, found := operations.byID[loserID]; found {
				t.Fatal("losing generated operation acquired durable identity")
			}
		})
	}
}

func TestOperatorRunForkOutcomeRetainsOriginalStartSelector(t *testing.T) {
	for _, start := range []bool{false, true} {
		for _, keyed := range []bool{false, true} {
			name := "latest"
			if start {
				name = "start"
			}
			if keyed {
				name += "/keyed"
			} else {
				name += "/keyless"
			}
			t.Run(name, func(t *testing.T) {
				operations := newRecordingRunForkOperations()
				request := runfork.ForkOperationRequest{OperationID: uuid.NewString(), Actor: "start-outcome", TransportHash: "start-outcome-transport",
					SourceRunID: runForkTestSourceRunID, AtStart: start, TargetBundleHash: runForkTestBundleHash, TargetRootReference: apiArtifactRoot(t, runForkTestArtifact).Reference(),
					ContractSelection: runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeSelectedContracts}}
				if keyed {
					request.IdempotencyKey = "original-selector"
				}
				result := runForkActivatedTestResult()
				if start {
					result.ForkPointKind, result.ForkEventID = string(runfork.RunForkPointRunStart), ""
				}
				if err := operations.activate(request, result); err != nil {
					t.Fatal(err)
				}
				before := operations.byID[request.OperationID]
				if keyed {
					request.OperationID = uuid.NewString()
				}
				if _, found, err := loadRunForkOutcomeForRequest(context.Background(), operations, request, nil); err != nil || !found {
					t.Fatalf("original selector was refused: found=%t err=%v", found, err)
				}
				request.AtStart = !request.AtStart
				if _, found, err := loadRunForkOutcomeForRequest(context.Background(), operations, request, nil); err == nil || found {
					t.Fatalf("opposite original selector was projected: found=%t err=%v", found, err)
				}
				if after := operations.byID[before.Request.OperationID]; !reflect.DeepEqual(before, after) || len(operations.byID) != 1 {
					t.Fatal("selector refusal mutated the original durable operation")
				}
			})
		}
	}
}

func TestOperatorRunForkActivatedPostCommitErrorReplaysWithoutReexecution(t *testing.T) {
	cleanupErr := errors.New("selected fork postcommit cleanup failed")
	selectedCalls := 0
	selected := SelectedContractRunForkExecutor{
		ExecuteSelectedContractRunFork: func(_ context.Context, req runforkexecution.SelectedContractExecutionRequest) (runforkexecution.SelectedContractExecutionResult, error) {
			selectedCalls++
			if req.SourceRunID != runForkTestSourceRunID || req.At != runForkTestEventID || req.ExpectedBundleHash != runForkTestBundleHash {
				t.Fatalf("selected executor request = %#v", req)
			}
			return runforkexecution.SelectedContractExecutionResult{
				Owner: runfork.RunForkSelectedContractExecutionOwner,
				Materialization: runfork.RunForkMaterialization{
					SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID,
					ForkPoint: runfork.RunForkPoint{Kind: runfork.RunForkPointEvent, Input: req.At, EventID: runForkTestEventID, Revision: 1},
				},
				Activation: runfork.RunForkActivation{
					SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID,
					ForkPoint: runfork.RunForkPoint{Kind: runfork.RunForkPointEvent, Input: req.At, EventID: runForkTestEventID, Revision: 1},
					Activated: true, ForkRunStatus: runfork.RunForkActivatedStatus,
					SourceRunStatus: "paused", SourceFrozen: false,
				},
				ExecutedEventCount: 2,
			}, cleanupErr
		},
	}
	operations := newRecordingRunForkOperations()
	selectedTarget, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
	executor := &recordingRunForkExecutor{selectedSource: selectedTarget, execute: selected.ExecuteRunFork, operations: operations, persistOnError: true}
	availability := &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
		runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, apiArtifactRoot(t, runForkTestArtifact)),
	}}
	opts := RunForkHandlerOptions{Availability: availability, Operations: operations, Executor: executor}
	request := runForkOperationTestRequest("activated-fork-postcommit", "fork-postcommit-request-hash")
	first, err := invokeRunForkOperation(opts, request)
	if err != nil {
		t.Fatalf("acknowledged cleanup failure returned error: %v", err)
	}
	if len(operations.byID) != 1 || selectedCalls != 1 || availability.calls != 1 {
		t.Fatalf("durable activation was not the completion owner: records=%d execution=%d availability=%d", len(operations.byID), selectedCalls, availability.calls)
	}
	availability.err = runbundle.ErrRunNotFound
	replay, err := invokeRunForkOperation(opts, request)
	if err != nil || !reflect.DeepEqual(first, replay) || selectedCalls != 1 || availability.calls != 1 {
		t.Fatalf("durable replay: first=%#v replay=%#v err=%v execution=%d availability=%d", first, replay, err, selectedCalls, availability.calls)
	}
	result, ok := replay.(RunForkExecutionResult)
	if !ok || result.ForkRunID != runForkTestForkRunID || !result.activationAcknowledged {
		t.Fatalf("durable replay lost acknowledged activation: %#v", replay)
	}
	requireRunForkPublicCountAbsent(t, result)
}

func TestSelectedForkEventlessRevisionAcknowledgementRequiresExactPoint(t *testing.T) {
	point := runfork.RunForkPoint{Kind: runfork.RunForkPointDeploymentRevision, Revision: 4}
	executor := SelectedContractRunForkExecutor{ExecuteSelectedContractRunFork: func(_ context.Context, _ runforkexecution.SelectedContractExecutionRequest) (runforkexecution.SelectedContractExecutionResult, error) {
		return runforkexecution.SelectedContractExecutionResult{
			Owner: runfork.RunForkSelectedContractExecutionOwner,
			Materialization: runfork.RunForkMaterialization{
				SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID, ForkPoint: point,
			},
			Activation: runfork.RunForkActivation{
				SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID, ForkPoint: point,
				Activated: true, ForkRunStatus: runfork.RunForkActivatedStatus,
			},
		}, nil
	}}
	request := RunForkExecutionRequest{SourceRunID: runForkTestSourceRunID, BundleHash: runForkTestBundleHash}
	result, err := executor.ExecuteRunFork(context.Background(), request)
	if err != nil || !result.activationAcknowledged || result.ForkPointKind != string(point.Kind) || result.ForkRevision != point.Revision || result.ForkEventID != "" {
		t.Fatalf("exact eventless revision was not acknowledged: result=%+v err=%v", result, err)
	}
	executor.ExecuteSelectedContractRunFork = func(_ context.Context, _ runforkexecution.SelectedContractExecutionRequest) (runforkexecution.SelectedContractExecutionResult, error) {
		changed := point
		changed.Revision++
		return runforkexecution.SelectedContractExecutionResult{
			Owner: runfork.RunForkSelectedContractExecutionOwner,
			Materialization: runfork.RunForkMaterialization{
				SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID, ForkPoint: point,
			},
			Activation: runfork.RunForkActivation{
				SourceRunID: runForkTestSourceRunID, ForkRunID: runForkTestForkRunID, ForkPoint: changed,
				Activated: true, ForkRunStatus: runfork.RunForkActivatedStatus,
			},
		}, nil
	}
	if _, err := executor.ExecuteRunFork(context.Background(), request); err == nil {
		t.Fatal("changed deployment revision was acknowledged as the original fork point")
	}
}

func TestOperatorRunForkKeyedLookupPrecedesMutableAvailabilityAndConflictsWithoutMutation(t *testing.T) {
	operations := newRecordingRunForkOperations()
	selectedTarget, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
	executor := &recordingRunForkExecutor{selectedSource: selectedTarget, operations: operations, result: runForkActivatedTestResult()}
	availability := &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
		runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, apiArtifactRoot(t, runForkTestArtifact)),
	}}
	opts := RunForkHandlerOptions{Availability: availability, Operations: operations, Executor: executor}
	request := runForkOperationTestRequest("same-key", "original-transport-hash")
	if _, err := invokeRunForkOperation(opts, request); err != nil {
		t.Fatal(err)
	}
	availability.err = runbundle.ErrRunNotFound
	if _, err := invokeRunForkOperation(opts, request); err != nil {
		t.Fatalf("same-key replay depended on mutable availability: %v", err)
	}
	conflicting := request
	conflicting.RequestHash = "conflicting-transport-hash"
	_, err := invokeRunForkOperation(opts, conflicting)
	var appErr *ApplicationError
	if !errors.As(err, &appErr) || appErr.Code != IdempotencyConflictCode {
		t.Fatalf("conflicting durable request error = %v, want %s", err, IdempotencyConflictCode)
	}
	if availability.calls != 1 || executor.calls != 1 || len(operations.byID) != 1 || operations.keyedReads != 4 {
		t.Fatalf("conflict mutated fork or consulted availability: availability=%d execution=%d records=%d keyed_reads=%d", availability.calls, executor.calls, len(operations.byID), operations.keyedReads)
	}
}

func TestOperatorRunForkMaterializedOperationResumesBeforeAvailability(t *testing.T) {
	operations := newRecordingRunForkOperations()
	selectedTarget, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
	executor := &recordingRunForkExecutor{selectedSource: selectedTarget, operations: operations, result: runForkActivatedTestResult()}
	availability := &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
		runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, apiArtifactRoot(t, runForkTestArtifact)),
	}}
	opts := RunForkHandlerOptions{Availability: availability, Operations: operations, Executor: executor}
	request := runForkOperationTestRequest("materialized-resume", "materialized-transport-hash")
	if _, err := invokeRunForkOperation(opts, request); err != nil {
		t.Fatal(err)
	}
	operationID := executor.last.ForkOperation.OperationID
	record := operations.byID[operationID]
	record.Status = runfork.ForkOperationMaterialized
	record.Result = nil
	if err := record.Validate(); err != nil {
		t.Fatalf("materialized operation fixture: %v", err)
	}
	operations.byID[operationID] = record
	availability.err = runbundle.ErrRunNotFound
	value, err := invokeRunForkOperation(opts, request)
	result, ok := value.(RunForkExecutionResult)
	if err != nil || !ok || result.ForkRunID != runForkTestForkRunID || !result.activationAcknowledged {
		t.Fatalf("materialized operation resume: result=%#v err=%v", value, err)
	}
	if availability.calls != 1 || executor.calls != 2 || executor.last.ForkOperation.OperationID != operationID || operations.byID[operationID].Status != runfork.ForkOperationActivated {
		t.Fatalf("resume borrowed mutable state or changed operation: availability=%d execution=%d record=%#v", availability.calls, executor.calls, operations.byID[operationID])
	}
}

func TestOperatorRunForkHeldHintRequiresCleanRefusal(t *testing.T) {
	held := errors.Join(runforkexecution.ErrHeldForkRecovery, nil)
	for _, tc := range []struct {
		name                string
		execution, readback error
	}{
		{"held", held, nil},
		{"readback", held, errors.New("unavailable")},
		{"cleanup", errors.Join(held, errors.New("cleanup failed")), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
			operations := newRecordingRunForkOperations()
			operations.idReadErr = tc.readback
			opts := RunForkHandlerOptions{
				Availability: &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
					runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, target.Admission()),
				}},
				Operations: operations,
				Executor:   &recordingRunForkExecutor{selectedSource: target, err: tc.execution},
			}
			req := runForkOperationTestRequest("", tc.name)
			resp := (&Handler{handlers: OperatorRunForkHandlers(opts)}).dispatchPrepared(t.Context(), req)
			if resp.Error == nil || resp.Error.Code != codeInternalError || operations.idReads != 1 {
				t.Fatalf("fork refused without exact outcome read: %+v", resp)
			}
			details := resp.Error.Data.(standardErrorData).Details.(map[string]any)
			if _, ok := details["remediation"]; ok != (tc.name == "held") {
				t.Fatalf("wrong restart advice: %+v", details)
			}
			if tc.readback != nil {
				failure := details["failure"].(failures.Envelope)
				if failure.Class != failures.ClassOutcomeUncertain || failure.Detail.Code != "run_fork_commit_unconfirmed" {
					t.Fatalf("lost uncertain outcome: %+v", failure)
				}
			}
		})
	}
}

func TestOperatorRunForkRequiresDurableActivatedRecord(t *testing.T) {
	for _, status := range []string{"absent", "materialized"} {
		t.Run(status, func(t *testing.T) {
			operations := newRecordingRunForkOperations()
			selectedTarget, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
			executor := &recordingRunForkExecutor{selectedSource: selectedTarget, result: runForkActivatedTestResult()}
			if status == "materialized" {
				executor.execute = func(_ context.Context, req RunForkExecutionRequest) (RunForkExecutionResult, error) {
					canonical, hash, err := req.ForkOperation.Canonical()
					if err != nil {
						return RunForkExecutionResult{}, err
					}
					operations.byID[canonical.OperationID] = runfork.ForkOperationRecord{
						Request: canonical, SemanticHash: hash, ForkRunID: runForkTestForkRunID,
						BindingID: "00000000-0000-0000-0000-000000000704", Status: runfork.ForkOperationMaterialized,
					}
					return runForkActivatedTestResult(), nil
				}
			}
			opts := RunForkHandlerOptions{
				Availability: &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
					runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, apiArtifactRoot(t, runForkTestArtifact)),
				}},
				Operations: operations, Executor: executor,
			}
			value, err := invokeRunForkOperation(opts, runForkOperationTestRequest("", status))
			if err == nil || value != nil || operations.idReads != 1 {
				t.Fatalf("%s operation reported executor-only success: value=%#v err=%v id_reads=%d", status, value, err, operations.idReads)
			}
		})
	}
}

func TestOperatorRunForkKeylessReadsExactOperationIDAfterCleanup(t *testing.T) {
	for _, cleanupFailure := range []bool{false, true} {
		name := "healthy"
		if cleanupFailure {
			name = "cleanup_failure"
		}
		t.Run(name, func(t *testing.T) {
			operations := newRecordingRunForkOperations()
			selectedTarget, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
			executor := &recordingRunForkExecutor{selectedSource: selectedTarget, operations: operations, result: runForkActivatedTestResult()}
			if cleanupFailure {
				executor.err = errors.New("post-activation cleanup failed")
				executor.persistOnError = true
			}
			opts := RunForkHandlerOptions{
				Availability: &recordingRunForkAvailability{rows: map[string]runbundle.Availability{
					runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, apiArtifactRoot(t, runForkTestArtifact)),
				}},
				Operations: operations, Executor: executor,
			}
			value, err := invokeRunForkOperation(opts, runForkOperationTestRequest("", name))
			result, ok := value.(RunForkExecutionResult)
			if err != nil || !ok || result.ForkRunID != runForkTestForkRunID || !result.activationAcknowledged {
				t.Fatalf("keyless exact-operation result = %#v, err=%v", value, err)
			}
			if operations.keyedReads != 0 || operations.idReads != 1 || len(operations.byKey) != 0 || len(operations.byID) != 1 {
				t.Fatalf("keyless fork borrowed keyed authority: keyed_reads=%d id_reads=%d keys=%d records=%d", operations.keyedReads, operations.idReads, len(operations.byKey), len(operations.byID))
			}
			if _, ok := operations.byID[executor.last.ForkOperation.OperationID]; !ok {
				t.Fatal("keyless result did not use the issued operation ID")
			}
		})
	}
}

func runForkOperationTestRequest(key, hash string) Request {
	params := map[string]any{
		"source_run_id": runForkTestSourceRunID, "fork_event_id": runForkTestEventID,
	}
	if key != "" {
		params["idempotency_key"] = key
	}
	return Request{
		Method: "run.fork", ActorTokenID: "fork-operation-test", RequestHash: hash, Params: params,
	}
}

func invokeRunForkOperation(opts RunForkHandlerOptions, request Request) (any, error) {
	return OperatorRunForkHandlers(opts)["run.fork"](context.Background(), request)
}

func runForkActivatedTestResult() RunForkExecutionResult {
	return RunForkExecutionResult{
		Owner:       runfork.RunForkSelectedContractExecutionOwner,
		SourceRunID: runForkTestSourceRunID, SourceRunStatus: "paused",
		SourceFrozen: false, ForkRunID: runForkTestForkRunID,
		ForkPointKind: string(runfork.RunForkPointEvent), ForkRevision: 1, ForkEventID: runForkTestEventID,
		ForkRunStatus: runfork.RunForkActivatedStatus, BundleHash: runForkTestBundleHash,
	}
}
