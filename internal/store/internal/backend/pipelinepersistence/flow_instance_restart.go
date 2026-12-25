package pipelinepersistence

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	runtimetimer "github.com/division-sh/swarm/internal/runtime/timerobligation"
	"github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/llmpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	"github.com/division-sh/swarm/internal/store/internal/backend/timerobligation"
	"github.com/division-sh/swarm/internal/store/internal/workflowheader"
	"github.com/google/uuid"
)

func commitFlowInstanceRestart(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, store eventCommitTxStore, postgres bool, plan pipeline.FlowInstanceActivationPlan, record pipeline.FlowInstanceActivationRecord) (bool, pipeline.CommittedWorkflowLifecycleMutation, []pipeline.InstanceRestartedAgent, error) {
	var empty pipeline.CommittedWorkflowLifecycleMutation
	if err := record.Validate(); err != nil {
		return false, empty, nil, err
	}
	if postgres {
		if err := requirePostgresRunActive(ctx, tx, record.Identity.RunID); err != nil {
			return false, empty, nil, err
		}
	} else if err := requireSQLiteRunActive(ctx, tx, record.Identity.RunID); err != nil {
		return false, empty, nil, err
	}
	if err := requireFlowInstanceConstructionSelector(ctx, tx, postgres, record); err != nil {
		return false, empty, nil, err
	}
	life := events.InstanceLife{RunID: record.Identity.RunID, FlowInstance: record.Identity.Route.InstancePath, Life: plan.Restart.Life}
	actors, err := agentpersistence.ReadInstanceLifeActorsTx(ctx, tx, life, plan.Restart.ProcessBinding, !postgres)
	if err != nil {
		return false, empty, nil, err
	}
	header, found, err := workflowheader.LoadForMutation(ctx, tx, postgres, life.RunID, record.EntityID, life.FlowInstance)
	if err != nil {
		return false, empty, nil, err
	}
	if !found {
		return false, empty, nil, fmt.Errorf("instance restart requires its retained header")
	}
	if header.Life != life.Life {
		return replayCommittedInstanceLifeRestart(ctx, tx, attempt, store, postgres, plan, record, actors, header.Life)
	}
	if header.Revision != plan.Restart.Revision || header.Stage != plan.Restart.FinalStage.ID() {
		return false, empty, nil, workflowEngineStateRevisionConflict(record.State)
	}
	target, err := loadWorkflowTargetPersistence(ctx, tx, record.Identity, identity.NormalizeEntityID(record.EntityID), !postgres)
	if err != nil {
		return false, empty, nil, err
	}
	if err := requireRestartWorkflowDescriptor(target.Lifecycle, record.State); err != nil {
		return false, empty, nil, err
	}
	if !target.Lifecycle.CreatedAt.Equal(record.CreatedAt) {
		return false, empty, nil, fmt.Errorf("instance restart cannot replace physical birth")
	}
	if err := requireInstanceLifeQuiescentTx(ctx, tx, store, postgres, life, time.Now().UTC()); err != nil {
		return false, empty, nil, err
	}
	before, err := loadWorkflowEngineStateProjection(ctx, tx, postgres, record.State)
	if err != nil {
		return false, empty, nil, err
	}
	restarted, err := rotateInstanceLifeActorsTx(ctx, attempt, store.instanceLifeLifecycleOwner(), plan, actors, false)
	if err != nil {
		return false, empty, nil, err
	}
	record.State, plan.Lifecycle, err = armStageEntry(ctx, tx, postgres, record.State, plan.Lifecycle)
	if err != nil {
		return false, empty, nil, err
	}
	if err := commitWorkflowEngineState(ctx, attempt, postgres, record.State); err != nil {
		return false, empty, nil, err
	}
	lifecycle, err := commitWorkflowEngineLifecycle(ctx, attempt, store.workflowDecisionLifecycleOwner(), store.genericScheduleTxOwner(), nil, postgres, plan.Lifecycle)
	if err != nil {
		return false, empty, nil, err
	}
	if err := commitWorkflowEngineMutationLog(ctx, attempt, store, postgres, record.State, before, nil); err != nil {
		return false, empty, nil, err
	}
	return true, lifecycle, restarted, nil
}

func replayCommittedInstanceLifeRestart(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, store eventCommitTxStore, postgres bool, plan pipeline.FlowInstanceActivationPlan, record pipeline.FlowInstanceActivationRecord, actors []manager.AgentLifecycleState, currentLife int64) (bool, pipeline.CommittedWorkflowLifecycleMutation, []pipeline.InstanceRestartedAgent, error) {
	var empty pipeline.CommittedWorkflowLifecycleMutation
	if currentLife == record.State.Life {
		equal, err := committedInstanceLifeRestartEqual(ctx, tx, record, &plan.Lifecycle)
		if err != nil {
			return false, empty, nil, err
		}
		if equal {
			restarted, err := rotateInstanceLifeActorsTx(ctx, attempt, store.instanceLifeLifecycleOwner(), plan, actors, true)
			if err != nil {
				return false, empty, nil, err
			}
			lifecycle, err := recoverInstanceRestartLifecycleTx(ctx, tx, attempt, store, postgres, plan.Lifecycle)
			return err == nil, lifecycle, restarted, err
		}
	}
	// Another publication began the next life first. This one only names the
	// receiver, so it may be planned once more against that life.
	return false, empty, nil, &pipeline.FlowInstanceActivationConflict{
		Owner: record.Identity, Cause: pipeline.InstanceRestarted(record.Identity, plan.Restart.Life, currentLife),
	}
}

func committedInstanceLifeRestartEqual(ctx context.Context, tx *sql.Tx, record pipeline.FlowInstanceActivationRecord, lifecycle *pipeline.WorkflowLifecycleMutationPlan) (bool, error) {
	metadata, projection, found, err := runforkrevision.ReadEntityLife(ctx, tx, record.Identity.RunID, record.EntityID, record.State.Life, true)
	if err != nil || !found {
		return false, err
	}
	if metadata.FlowInstance != record.Identity.Route.InstancePath || metadata.EntityType != record.EntityType ||
		metadata.InstanceRevision != record.State.ExpectedRevision+1 ||
		metadata.FlowTemplate != record.WorkflowName || metadata.Mode != record.Mode ||
		metadata.ParentInstance != record.State.ParentInstance || metadata.InstanceKey != record.State.InstanceKey ||
		metadata.Slug != record.Slug || metadata.Name != record.Name || metadata.CurrentState != record.CurrentState ||
		!metadata.CreatedAt.Equal(record.CreatedAt) || !metadata.EnteredStateAt.Equal(record.EnteredStageAt) ||
		!metadata.UpdatedAt.Equal(record.State.UpdatedAt) || !workflowCommitJSONEqual(metadata.FlowConfig, record.Config) {
		return false, nil
	}
	if lifecycle.StageEntry != nil && len(lifecycle.Schedules) != 0 {
		if _, err := armEntryJoins(&record.State, lifecycle, time.Time{}, projection.Accumulator); err != nil {
			return false, err
		}
	}
	want, err := workflowEngineStateProjection(record.State)
	if err != nil {
		return false, err
	}
	actualRaw, err := json.Marshal(projection)
	if err != nil {
		return false, err
	}
	wantRaw, err := json.Marshal(want)
	return err == nil && workflowCommitJSONEqual(actualRaw, wantRaw), err
}

func requireInstanceLifeQuiescentTx(ctx context.Context, tx *sql.Tx, store eventCommitTxStore, postgres bool, life events.InstanceLife, observedAt time.Time) error {
	deliveries, err := store.ReadActiveInstanceLifeDeliveriesTx(ctx, tx, life)
	if err != nil {
		return err
	}
	pending, err := readUnsettledInstanceLifeEventsTx(ctx, tx, postgres, life)
	if err != nil {
		return err
	}
	leases, err := llmpersistence.ReadActiveInstanceLifeSessionLeasesTx(ctx, tx, life, observedAt)
	if err != nil {
		return err
	}
	fanout, err := readPendingInstanceLifeFanOutTx(ctx, tx, postgres, life)
	if err != nil {
		return err
	}
	scope, err := runtimetimer.InstanceLife(life)
	if err != nil {
		return err
	}
	var timers runtimetimer.Snapshot
	if postgres {
		timers, err = timerobligation.ReadPostgresTx(ctx, tx, scope, observedAt)
	} else {
		timers, err = timerobligation.ReadSQLiteTx(ctx, tx, scope, observedAt)
	}
	if err != nil {
		return err
	}
	run, _ := timers.Run(life.RunID)
	due := run.Totals().DueCount
	if len(deliveries)+len(pending)+leases+fanout+due == 0 {
		return nil
	}
	return failures.New(failures.ClassLifecycleConflict, "instance_not_quiescent", "flow-instance", "restart", map[string]any{
		"flow_instance": life.FlowInstance, "life": life.Life, "deliveries": len(deliveries),
		"pipeline_events": len(pending), "session_leases": leases, "fanout": fanout, "due_timers": due,
	})
}

func rotateInstanceLifeActorsTx(ctx context.Context, attempt *mutationprotocol.Attempt, owner InstanceLifeLifecycleTxOwner, plan pipeline.FlowInstanceActivationPlan, actors []manager.AgentLifecycleState, replay bool) ([]pipeline.InstanceRestartedAgent, error) {
	if owner == nil {
		return nil, fmt.Errorf("instance restart requires its full agent lifecycle owner")
	}
	identities := make([]pipeline.InstanceRestartedAgent, 0, len(actors))
	for _, actor := range actors {
		raw, err := json.Marshal(struct {
			Identity agentidentity.Identity
			State    pipeline.WorkflowInstance
			Input    pipeline.FlowConstructionInput
		}{actor.Identity, plan.Instance, plan.CreatingInput})
		if err != nil {
			return nil, err
		}
		digest := sha256.Sum256(raw)
		operationID := uuid.NewSHA1(uuid.NameSpaceOID, digest[:]).String()
		request := manager.AgentLifecycleTransition{DiagnosticOrigin: plan.Restart.DiagnosticOrigin,
			OperationID: operationID, OperationKind: "restart", RequestHash: hex.EncodeToString(digest[:]), Identity: actor.Identity}
		if replay {
			result, found, err := owner.ReadAgentLifecycleOutcomeTx(ctx, attempt, request)
			if err != nil {
				return nil, err
			}
			if found && (result.Subordinate.Action != sessions.LifecycleMutationRotateCurrentSet || !result.ProcessBinding.Equal(plan.Restart.ProcessBinding)) {
				return nil, fmt.Errorf("instance restart operation did not rotate its exact current sessions")
			}
			if found && result.TransitionID == actor.LastTransitionID {
				identities = append(identities, instanceRestartedActor(result))
			}
			continue
		}
		targetPhase, runMode := manager.AgentLifecycleRegistered, manager.AgentRunModeStopped
		if actor.Phase == manager.AgentLifecycleRunning {
			targetPhase, runMode = actor.Phase, actor.RunMode
		}
		result, err := owner.CommitAgentLifecycleTransitionTx(ctx, attempt, manager.AgentLifecycleTransition{
			DiagnosticOrigin: plan.Restart.DiagnosticOrigin, OperationID: operationID,
			OperationKind: "restart", RequestHash: hex.EncodeToString(digest[:]), Identity: actor.Identity,
			AgentID: actor.AgentID, Trigger: "instance_restart", ExpectedEpoch: actor.RuntimeEpoch,
			ExpectedGeneration: actor.Generation, ExpectedPhase: actor.Phase, TargetEpoch: actor.RuntimeEpoch + 1,
			TargetGeneration: actor.Generation + 1, TargetPhase: targetPhase,
			ConfigRevision: actor.ConfigRevision, RunMode: runMode, Topology: actor.Topology,
			ProcessBinding: plan.Restart.ProcessBinding, Now: plan.OccurredAt,
			Subordinate: sessions.LifecycleMutationPlan{Action: sessions.LifecycleMutationRotateCurrentSet,
				TerminationReason: sessions.TerminationReasonNormal, TerminationDetail: "instance_restarted"},
		})
		if err != nil {
			return nil, err
		}
		identities = append(identities, instanceRestartedActor(result))
	}
	return identities, nil
}

func instanceRestartedActor(result manager.AgentLifecycleTransitionResult) pipeline.InstanceRestartedAgent {
	return pipeline.InstanceRestartedAgent{Token: effects.LifecycleToken{Identity: result.Identity, AgentID: result.AgentID,
		RuntimeEpoch: result.RuntimeEpoch, Generation: result.Generation}, TransitionID: result.TransitionID}
}
