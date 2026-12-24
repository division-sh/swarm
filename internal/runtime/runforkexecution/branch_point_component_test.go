package runforkexecution

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

// The handoff and its canonical-publication refusal share the native attempt.
func TestSelectedBranchPointActivationAtomicityBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend+"/live_handoff", func(t *testing.T) {
			proveSelectedLiveHandoff(t, backend, false, "")
		})
		t.Run(backend+"/live_handoff_unacknowledged_publication", func(t *testing.T) {
			proveSelectedLiveHandoff(t, backend, true, "")
		})
	}
	for _, winner := range []string{"ending", "activation"} {
		t.Run("postgres/ending_contention/"+winner, func(t *testing.T) {
			proveSelectedLiveHandoff(t, "postgres", false, winner)
		})
	}
}

func proveSelectedLiveHandoff(t *testing.T, backend string, pending bool, winner string) {
	t.Helper()
	fixture := newActivityForkFixture(t, backend)
	ctx, request, _ := q1GateComponentSource(t, fixture.owner, !pending && winner != "ending", pending, true)
	attachment := q1StageBranchPointComponent(t, ctx, request)
	p := attachment.prepared
	if err := p.retainedRuntime.startExecution(attachment.container.attachment.ctx, attachment.container.attachment.pipeline, attachment.container.diagnostics, false); err != nil {
		t.Fatal("start selected synchronous handoff runtime: ", err)
	}
	deliveries := p.owner.ports.busDurable.DeliveryLifecycle
	parked := make(map[string]deliverylifecycle.Snapshot)
	var inputs []committedSelectedInput
	defer func() {
		for _, input := range inputs {
			if err := attachment.container.attachment.runtime.bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared); err != nil {
				t.Error(err)
			}
		}
	}()
	capability := request.AgentRuntime.ProcessCapability
	process, err := capability.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	coordinate, err := agenttopology.NewSourceCoordinate(p.loadedSource.RootedSource.Admission())
	if err != nil {
		t.Fatal(err)
	}
	plan, err := agenttopology.NewSourceSetPlan([]agenttopology.SourceCoordinate{coordinate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := capability.InstallCompleteSourceSet(ctx, agenttopology.SourceSetCommitRequest{OperationID: uuid.NewString(), Plan: plan}); err != nil {
		t.Fatal(err)
	}
	ordinary, err := capability.IssueGenerationGrant(ctx, startupownership.GrantRequest{
		BundleHash: p.loadedSource.SourceArtifactFact.BundleHash(), RuntimeInstanceID: process.RuntimeInstanceID,
		RuntimeGeneration: 1, SourceSetRevision: plan.Revision,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ordinary.Retire(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	if _, err := ordinary.MarkProbesSettled(ctx, nil); err != nil {
		t.Fatal(err)
	}
	evidence, err := ordinary.AdmitExecution(ctx)
	if err != nil {
		t.Fatal(err)
	}
	selectedGrant := p.retainedRuntime.generationGrant
	selectedEvidence, err := selectedGrant.Evidence()
	if err != nil || selectedEvidence.State != startupownership.GrantAdmitted {
		t.Fatalf("selected grant was not admitted before self-release: %+v %v", selectedEvidence, err)
	}
	activationRequest := runfork.RunForkSelectedContractExecutionActivateRequest{
		OriginalRootAdmission:   p.originalSource.RootedSource.Admission(),
		Process:                 process.LeaseStamp(),
		OrdinaryGenerationGrant: ordinary,
		InheritedSchedules:      p.readiness, ForkOperation: p.forkOperation,
		DataPins: attachment.materialized.DataPins, ExecutionSource: p.loadedSource.Source,
		ForkRunID:             attachment.materialized.ForkRunID,
		AllowedSourceEventIDs: selectedContractExecutionFrontierEventIDs(p.frontier.FrontierEvents),
		FrontierAdmission:     p.frontier, RouteTopology: p.routeTopology, RecipientPlanning: *p.model.RecipientPlanning,
	}
	activationContext := effects.WithAuthority(p.operation.Context(), attachment.container.authority)
	foreign := evidence
	foreign.BundleHash = "bundle-v2:sha256:" + strings.Repeat("f", 64)
	before := q1ComponentSnapshot(t, p.owner.ports.fork)
	for _, rejected := range []context.Context{
		activationContext,
		startupownership.WithGenerationGrantEvidence(activationContext, selectedEvidence),
		startupownership.WithGenerationGrantEvidence(activationContext, foreign),
	} {
		if activation, err := p.owner.ports.fork.ActivateRunForkForSelectedContractExecution(rejected, activationRequest); err == nil || activation.Activated {
			t.Fatalf("missing, selected or foreign grant authorized live handoff: %+v %v", activation, err)
		}
		if !reflect.DeepEqual(before, q1ComponentSnapshot(t, p.owner.ports.fork)) {
			t.Fatal("refused live handoff changed source, child, executor or permanent evidence")
		}
	}
	activationContext = startupownership.WithGenerationGrantEvidence(activationContext, evidence)
	if winner != "" {
		proveSelectedEndingContention(t, attachment, activationContext, activationRequest, winner == "ending")
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		attachment.closed = true
		return
	}
	activation, err := p.owner.ports.fork.ActivateRunForkForSelectedContractExecution(activationContext, activationRequest)
	if err != nil || !activation.Activated || activation.ForkRunStatus != runfork.RunForkLiveStatus || activation.SourceRunStatus != string(runlifecycle.StatePaused) || activation.SourceFrozen {
		t.Fatalf("exact selected-to-live handoff failed: %+v err=%v", activation, err)
	}
	finish := func(prepared *PreparedSelectedFork, container selectedContractForkLocalRuntimeContainer) error {
		acknowledged, err := prepared.owner.ports.fork.FinishActivatedSelectedFork(
			startupownership.WithGenerationGrantEvidence(effects.WithAuthority(prepared.operation.Context(), container.authority), evidence),
			container.authority, ordinary, container.selectedLiveOwedCut(), prepared.loadedSource.Source)
		if err == nil && !acknowledged {
			t.Fatal("final selected handoff returned without acknowledgement or error")
		}
		return err
	}
	if pending {
		inputs, err = attachment.container.commitSelectedInputs()
		if err != nil {
			t.Fatal(err)
		}
		for _, input := range inputs {
			handoffs, err := input.prepared.CommittedDeliveryHandoffs()
			if err != nil {
				t.Fatal(err)
			}
			for _, handoff := range handoffs {
				snapshot, err := deliveries.Snapshot(ctx, handoff.DeliveryID())
				if err != nil || snapshot.Status != deliverylifecycle.StatusPending {
					t.Fatalf("selected input is not at the unacknowledged publication cut: %+v %v", snapshot, err)
				}
				receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, p.owner.ports.fork, snapshot.EventID)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					t.Fatal(err)
				}
				if receipt.Outcome == "success" {
					t.Fatal("selected input already has a pipeline ACK before dispatch")
				}
				parked[handoff.DeliveryID()] = snapshot
			}
		}
		if len(parked) == 0 {
			t.Fatal("pending handoff reach did not commit a real selected delivery")
		}
		before = q1ComponentSnapshot(t, p.owner.ports.fork)
		if err := finish(p, attachment.container); err == nil || !strings.Contains(err.Error(), "canonical pipeline acknowledgement") {
			t.Fatalf("unacknowledged publication escaped final transfer fence: %v", err)
		}
		if !reflect.DeepEqual(before, q1ComponentSnapshot(t, p.owner.ports.fork)) {
			t.Fatal("refused final transfer changed live selection, selected custody or immutable ACK")
		}
		for len(inputs) > 0 {
			input := inputs[0]
			inputs = inputs[1:]
			if err := attachment.container.dispatchCommittedInput(input); err != nil {
				t.Fatal(err)
			}
		}
		for id := range parked {
			actual, err := deliveries.Snapshot(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			parked[id] = actual
			receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, p.owner.ports.fork, actual.EventID)
			if err != nil || receipt.Outcome != "success" {
				t.Fatalf("dispatched selected input lacks its exact pipeline ACK: %+v err=%v", receipt, err)
			}
		}
	}
	if err := p.retainedRuntime.manager.Shutdown(); err != nil {
		t.Fatal(err)
	}
	p.retainedRuntime.manager = nil
	if err := finish(p, attachment.container); err != nil {
		t.Fatalf("acknowledged selected work did not finish native handoff: %v", err)
	}
	for id, prior := range parked {
		got, err := deliveries.Snapshot(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if prior.Status == deliverylifecycle.StatusPending || prior.Status == deliverylifecycle.StatusFailed {
			if got.Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime || got.Authority.ExecutionID() != evidence.GrantID || got.Authority.Generation() != evidence.RuntimeGeneration {
				t.Fatalf("parked continuation lacks its exact ordinary generation: %+v", got)
			}
			prior.Authority = got.Authority
		}
		if !reflect.DeepEqual(prior, got) {
			t.Fatalf("live handoff rewrote route, claim or terminal evidence: before=%+v after=%+v", prior, got)
		}
	}
	actual, err := ordinary.InspectRunExecutionOwnership(ctx, attachment.materialized.ForkRunID)
	if err != nil || actual != manager.RunExecutionOwned {
		t.Fatalf("fresh ordinary grant cannot adopt its committed child: %v %v", actual, err)
	}
	if actual, err := selectedGrant.InspectRunExecutionOwnership(ctx, attachment.materialized.ForkRunID); err == nil || actual == manager.RunExecutionOwned {
		t.Fatalf("closed selected authority retained executable ownership: %v %v", actual, err)
	}
	operation, found, err := p.owner.ports.fork.LoadForkOperationByID(ctx, p.forkOperation.OperationID)
	if err != nil || !found || operation.Result == nil || operation.Result.ForkRunStatus != runfork.RunForkLiveStatus || operation.Result.ForkPoint != activation.ForkPoint {
		t.Fatalf("live handoff lost its immutable exact ACK: %+v found=%t err=%v", operation, found, err)
	}
	after := q1ComponentSnapshot(t, p.owner.ports.fork)
	if repeated, err := p.owner.ports.fork.ActivateRunForkForSelectedContractExecution(activationContext, activationRequest); err == nil || repeated.Activated || !repeated.RepeatedActivationFailed {
		t.Fatalf("second live activation did not preserve the first handoff: %+v %v", repeated, err)
	}
	if !reflect.DeepEqual(after, q1ComponentSnapshot(t, p.owner.ports.fork)) {
		t.Fatal("repeated live activation changed the committed handoff")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	attachment.closed = true
	if pending {
		return
	}

	secondRequest := request
	secondOperation := *request.ForkOperation
	secondOperation.OperationID, secondOperation.IdempotencyKey = uuid.NewString(), uuid.NewString()
	secondRequest.ForkOperation = &secondOperation
	second := q1StageBranchPointComponent(t, ctx, secondRequest)
	q := second.prepared
	if err := q.retainedRuntime.manager.Shutdown(); err != nil {
		t.Fatal(err)
	}
	q.retainedRuntime.manager = nil
	secondActivation, err := q.owner.ports.fork.ActivateRunForkForSelectedContractExecution(
		startupownership.WithGenerationGrantEvidence(effects.WithAuthority(q.operation.Context(), second.container.authority), evidence),
		runfork.RunForkSelectedContractExecutionActivateRequest{
			OriginalRootAdmission:   q.originalSource.RootedSource.Admission(),
			Process:                 process.LeaseStamp(),
			OrdinaryGenerationGrant: ordinary,
			InheritedSchedules:      q.readiness, ForkOperation: q.forkOperation,
			DataPins: second.materialized.DataPins, ExecutionSource: q.loadedSource.Source,
			ForkRunID:             second.materialized.ForkRunID,
			AllowedSourceEventIDs: selectedContractExecutionFrontierEventIDs(q.frontier.FrontierEvents),
			FrontierAdmission:     q.frontier, RouteTopology: q.routeTopology, RecipientPlanning: *q.model.RecipientPlanning,
		})
	if err != nil || !secondActivation.Activated || secondActivation.ForkRunStatus != runfork.RunForkLiveStatus || secondActivation.SourceRunStatus != string(runlifecycle.StatePaused) || second.materialized.ForkRunID == attachment.materialized.ForkRunID {
		t.Fatalf("older source did not switch the actually live sibling: %+v %v", secondActivation, err)
	}
	if err := finish(q, second.container); err != nil {
		t.Fatalf("second selected sibling did not finish native handoff: %v", err)
	}
	if actual, err := ordinary.InspectRunExecutionOwnership(ctx, attachment.materialized.ForkRunID); err != nil || actual == manager.RunExecutionOwned {
		t.Fatalf("paused sibling retained executable ordinary ownership: %v %v", actual, err)
	}
	if actual, err := ordinary.InspectRunExecutionOwnership(ctx, second.materialized.ForkRunID); err != nil || actual != manager.RunExecutionOwned {
		t.Fatalf("second live child lacks ordinary ownership: %v %v", actual, err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	second.closed = true
}

func proveSelectedEndingContention(t *testing.T, attachment *q1BranchPointAttachment, activationCtx context.Context, req runfork.RunForkSelectedContractExecutionActivateRequest, endingFirst bool) {
	t.Helper()
	p := attachment.prepared
	store, child := p.owner.ports.fork, req.ForkRunID
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	cleanup, err := p.cleanupContext()
	if err != nil {
		t.Fatal(err)
	}
	cleanup, cancelCleanup := context.WithDeadline(cleanup, deadline)
	defer cancelCleanup()
	activationCtx, cancelActivation := context.WithDeadline(activationCtx, deadline)
	defer cancelActivation()
	cause := errors.New("fixture preactivation failure")
	wantExecutor := "running"
	if endingFirst {
		if err := attachment.container.attachment.runtime.stopExecutionWork(); err != nil {
			t.Fatal(err)
		}
		if ack, err := attachment.container.failJoined(cleanup, cause); err != nil || !ack {
			t.Fatalf("executor did not settle before ending: ack=%t err=%v", ack, err)
		}
		attachment.closed = true // The registered preparation cleanup still owns local resources.
		wantExecutor = "closed"
	}
	initial, err := storetest.ReadSelectedExecutionStorage(ctx, store, child)
	if err != nil || initial.State != wantExecutor || initial.LeaseAbsent != endingFirst || initial.RunStatus != "paused" {
		t.Fatalf("unexpected contention precondition: %+v, %v", initial, err)
	}
	oldSource, err := storetest.ReadRunStatusStorage(ctx, store, attachment.materialized.SourceRunID)
	if err != nil {
		t.Fatal(err)
	}
	failure := runfork.NewPreactivationFailure(cause)
	var activation runfork.RunForkActivation
	var activationErr, endingErr error
	activate := func() {
		activation, activationErr = store.ActivateRunForkForSelectedContractExecution(activationCtx, req)
	}
	end := func() { endingErr = p.settleConstructionFailure(cleanup, store, child, failure, false) }
	first, second := activate, end
	if endingFirst {
		first, second = end, activate
	}
	var committed map[string]storetest.SelectedForkStorageTableSnapshot
	if err := storetest.WithPostgresForkEndingContention(ctx, store, child, first, second, func() {
		committed = q1ComponentSnapshot(t, store)
	}); err != nil {
		t.Fatalf("contention proof: %v; ending=%v activation=%v", err, endingErr, activationErr)
	}
	if !reflect.DeepEqual(committed, q1ComponentSnapshot(t, store)) {
		t.Fatal("losing native transaction changed the winner's committed storage")
	}
	op, found, err := store.LoadForkOperationByID(ctx, req.ForkOperation.OperationID)
	if err != nil || !found || op.ForkRunID != child {
		t.Fatalf("exact fork operation disappeared: %+v, %v", op, err)
	}
	executor, err := storetest.ReadSelectedExecutionStorage(ctx, store, child)
	if err != nil || executor.ExecutionID != initial.ExecutionID || executor.State != wantExecutor || executor.LeaseAbsent != endingFirst || (executor.TerminalAt != "") != endingFirst || executor.Occurrences != 1 {
		t.Fatalf("winner did not leave exactly one executor in its expected state: %+v, %v", executor, err)
	}
	source, err := storetest.ReadRunStatusStorage(ctx, store, attachment.materialized.SourceRunID)
	if err != nil {
		t.Fatal(err)
	}
	terminal := q1ComponentRowsWithIdentity(t, committed, "author_activity_occurrences", "dedup_key", "run-terminal:"+child+":cancelled")
	if endingFirst {
		if endingErr != nil || activation.Activated || activationErr == nil || !strings.Contains(activationErr.Error(), `got "cancelled"`) ||
			op.Status != runfork.ForkOperationFailed || op.Failure == nil || *op.Failure != failure || op.Result != nil ||
			executor.RunStatus != "cancelled" || source != oldSource || len(terminal) != 1 {
			t.Fatalf("ending did not win once: activation=%+v/%v ending=%v op=%+v child=%s source=%s terminal=%d",
				activation, activationErr, endingErr, op, executor.RunStatus, source, len(terminal))
		}
	} else if !activation.Activated || activationErr != nil || endingErr == nil || !strings.Contains(endingErr.Error(), "must still be materialized") ||
		op.Status != runfork.ForkOperationActivated || op.Result == nil || op.Result.ForkRunID != child || op.Failure != nil ||
		executor.RunStatus != runfork.RunForkLiveStatus || source != "paused" || len(terminal) != 0 {
		t.Fatalf("activation did not win: activation=%+v/%v ending=%v op=%+v child=%s source=%s terminal=%d",
			activation, activationErr, endingErr, op, executor.RunStatus, source, len(terminal))
	}
}

func q1ComponentSnapshot(t *testing.T, selected any) map[string]storetest.SelectedForkStorageTableSnapshot {
	t.Helper()
	snapshot, err := storetest.ReadSelectedForkApplicationStorageSnapshot(runForkTestContext(t), selected)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func q1ComponentRowsForRun(t *testing.T, snapshot map[string]storetest.SelectedForkStorageTableSnapshot, runID string) map[string][]string {
	t.Helper()
	selected := make(map[string][]string, len(snapshot))
	for name, table := range snapshot {
		if !slices.Contains(table.Columns, "run_id") {
			continue
		}
		selected[name] = []string{}
		rows, err := storetest.DecodeSelectedForkSnapshotRows(table)
		if err != nil {
			t.Fatal(err)
		}
		for index, row := range rows {
			value, err := row["run_id"].Text()
			if err != nil {
				t.Fatal(err)
			}
			if value == runID {
				selected[name] = append(selected[name], table.Rows[index])
			}
		}
	}
	return selected
}

func q1ComponentBranchRows(t *testing.T, snapshot map[string]storetest.SelectedForkStorageTableSnapshot, child string) []map[string]storetest.SelectedForkSnapshotCell {
	t.Helper()
	table, found := snapshot["run_fork_selected_contract_branch_divergences"]
	if !found {
		t.Fatal("native branch table is absent")
	}
	rows, err := storetest.DecodeSelectedForkSnapshotRows(table)
	if err != nil {
		t.Fatal(err)
	}
	var matched []map[string]storetest.SelectedForkSnapshotCell
	for _, row := range rows {
		id, err := row["fork_run_id"].Text()
		if err != nil {
			t.Fatal(err)
		}
		if id == child {
			matched = append(matched, row)
		}
	}
	return matched
}

func q1ComponentRowsWithIdentity(t *testing.T, snapshot map[string]storetest.SelectedForkStorageTableSnapshot, table, column, identity string) []string {
	t.Helper()
	rows, err := storetest.DecodeSelectedForkSnapshotRows(snapshot[table])
	if err != nil {
		t.Fatal(err)
	}
	var matched []string
	for index, row := range rows {
		value, err := row[column].Text()
		if err != nil {
			t.Fatal(err)
		}
		if value == identity {
			matched = append(matched, snapshot[table].Rows[index])
		}
	}
	return matched
}
