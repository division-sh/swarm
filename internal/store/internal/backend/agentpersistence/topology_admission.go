package agentpersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	runtimeagenttopology "github.com/division-sh/swarm/internal/runtime/agenttopology"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimemanager "github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimesessions "github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle/sourceadmission"
)

func AuthorizePostgresAgentTopologyMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition) error {
	return authorizeAgentTopologyMutation(ctx, tx, req, false)
}

func AuthorizeSQLiteAgentTopologyMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition) error {
	return authorizeAgentTopologyMutation(ctx, tx, req, true)
}

func authorizeAgentTopologyMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition, sqlite bool) error {
	if tx == nil {
		return fmt.Errorf("agent topology admission requires a transaction")
	}
	if err := req.Topology.Validate(); err != nil {
		return fmt.Errorf("agent lifecycle topology admission: %w", err)
	}
	if req.Topology.Lifetime != runtimeagenttopology.LifetimeDurableManaged {
		return topologyConflict(req, "ephemeral_execution_is_not_persistable")
	}
	switch req.Topology.Authority.Kind {
	case runtimeagenttopology.AuthoritySelectedForkDeclarationPlan:
		return authorizeSelectedDeclarationMutation(ctx, tx, req)
	case runtimeagenttopology.AuthorityStaticDeclarationPlan:
		return authorizeStaticDeclarationMutation(ctx, tx, req, sqlite)
	case runtimeagenttopology.AuthorityFlowReadinessPlan:
		return authorizeFlowReadinessMutation(ctx, tx, req, sqlite)
	case runtimeagenttopology.AuthorityEphemeralExecution:
		return topologyConflict(req, "ephemeral_execution_is_not_persistable")
	default:
		return topologyConflict(req, "unknown_topology_authority")
	}
}

func authorizeSelectedDeclarationMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition) error {
	authority := req.Topology.Authority.Selected
	var raw []byte
	var fingerprint string
	if err := tx.QueryRowContext(ctx, `SELECT execution.declaration_plan, execution.declaration_plan_fingerprint
		FROM runtime_generation_grants AS grant_fact
		JOIN run_fork_selected_contract_runtime_executions AS execution ON execution.execution_id=grant_fact.selected_execution_id
		WHERE grant_fact.grant_id=$1 ORDER BY grant_fact.state_version DESC LIMIT 1`, req.ProcessBinding.GenerationGrantID).Scan(&raw, &fingerprint); err != nil {
		return fmt.Errorf("load selected declaration owner: %w", err)
	}
	var plan runtimeagenttopology.SelectedDeclarationPlan
	if err := canonicaljson.DecodeInto(raw, &plan); err != nil {
		return err
	}
	if err := plan.Validate(); err != nil {
		return err
	}
	if authority.RunID != req.Identity.RunID || authority.BundleHash != plan.BundleHash || authority.PlanFingerprint != plan.Revision || fingerprint != plan.Revision {
		return topologyConflict(req, "selected_declaration_coordinate_mismatch")
	}
	identity, err := req.Identity.Plan()
	if err != nil {
		return err
	}
	for _, desired := range plan.Agents {
		if desired.Identity != identity {
			continue
		}
		if desired.ConfigRevision != req.ConfigRevision {
			return topologyConflict(req, "selected_declaration_config_mismatch")
		}
		return nil
	}
	return topologyConflict(req, "selected_declaration_agent_not_admitted")
}

func authorizeStaticDeclarationMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition, sqlite bool) error {
	authority := req.Topology.Authority.Static
	query := `SELECT revision, plan FROM agent_topology_source_set_head WHERE singleton_id = 1`
	if !sqlite {
		query += ` FOR SHARE`
	}
	var revision string
	var raw []byte
	if err := tx.QueryRowContext(ctx, query).Scan(&revision, &raw); err != nil {
		if err == sql.ErrNoRows {
			return topologyConflict(req, "static_source_set_missing")
		}
		return err
	}
	if strings.TrimSpace(revision) != strings.TrimSpace(authority.SourceSetRevision) {
		return topologyConflict(req, "static_source_set_changed")
	}
	var plan runtimeagenttopology.SourceSetPlan
	if err := json.Unmarshal(raw, &plan); err != nil {
		return fmt.Errorf("decode static source-set plan: %w", err)
	}
	if err := plan.Validate(); err != nil {
		return fmt.Errorf("validate static source-set plan: %w", err)
	}
	desired, found, err := desiredAgentForIdentity(plan, req.Identity)
	if err != nil {
		return err
	}
	present := req.TargetPhase != runtimemanager.AgentLifecycleTerminated
	if present != found {
		return topologyConflict(req, "static_desired_state_mismatch")
	}
	if !present {
		return nil
	}
	if desired.Source.BundleHash != authority.BundleHash {
		return topologyConflict(req, "static_source_coordinate_mismatch")
	}
	if strings.TrimSpace(desired.ConfigRevision) != strings.TrimSpace(req.ConfigRevision) {
		return topologyConflict(req, "static_config_revision_mismatch")
	}
	return nil
}

func authorizeFlowReadinessMutation(ctx context.Context, tx *sql.Tx, req runtimemanager.AgentLifecycleTransition, sqlite bool) error {
	authority := req.Topology.Authority.Readiness
	present := req.TargetPhase != runtimemanager.AgentLifecycleTerminated
	preparation := authority.Preparation
	preparationRebind := preparation && req.OperationKind == "source_set_rebind"
	retiring := readinessRetirementAcrossProcesses(req)
	takeoverPreparation := !preparation && req.OperationKind == "process_takeover" && req.Agent == nil && !retiring
	if preparation {
		switch req.OperationKind {
		case "spawn", "reconfigure", "process_takeover", "source_set_rebind":
		default:
			return topologyConflict(req, "readiness_preparation_operation_not_admitted")
		}
		if !present || req.TargetPhase != runtimemanager.AgentLifecycleRegistered || req.RunMode != runtimemanager.AgentRunModeStopped ||
			req.Subordinate.Action != runtimesessions.LifecycleMutationNone {
			return topologyConflict(req, "readiness_preparation_must_remain_non_executable")
		}
	}
	if takeoverPreparation && (req.Subordinate.Action != runtimesessions.LifecycleMutationNone ||
		req.TargetPhase != req.ExpectedPhase || req.TargetEpoch != req.ExpectedEpoch+1 ||
		req.TargetGeneration != req.ExpectedGeneration+1) {
		return topologyConflict(req, "readiness_takeover_must_only_rebind_execution")
	}
	if present || retiring {
		var err error
		if preparation && !preparationRebind {
			err = AuthorizeDynamicFlowTopologyPreparationTx(ctx, tx, req.ProcessBinding, req.Identity.RunID, sqlite)
		} else if takeoverPreparation {
			err = AuthorizeDynamicFlowTakeoverPreparationTx(ctx, tx, req.ProcessBinding, req.Identity.RunID, sqlite)
		} else if req.OperationKind == "self_release" {
			// Retained handoff permits exact lifecycle disposition, not execution.
			retained, readErr := sourceadmission.ObserveRetainedLiveHandoff(ctx, tx, req.Identity.RunID, req.ProcessBinding.BundleHash)
			if readErr != nil {
				return readErr
			}
			if retained {
				err = AuthorizeGenerationMutationTx(ctx, tx, req, sqlite)
			} else {
				err = AuthorizeDynamicFlowActivationTx(ctx, tx, req.ProcessBinding, req.Identity.RunID, sqlite)
			}
		} else {
			err = AuthorizeDynamicFlowActivationTx(ctx, tx, req.ProcessBinding, req.Identity.RunID, sqlite)
		}
		if err != nil {
			return err
		}
	}
	query := `
		SELECT readiness.plan, readiness.plan_hash, instance.status,
		       readiness.activation_attempt_id, readiness.activation_attempt_grant_id, readiness.activation_attempt_state
		FROM flow_instance_runtime_readiness AS readiness
		JOIN flow_instances AS instance ON instance.run_id = readiness.run_id AND instance.instance_path = readiness.instance_path
		WHERE readiness.run_id = ? AND readiness.instance_path = ?`
	args := []any{authority.RunID, authority.InstancePath}
	if !sqlite {
		query = `
			SELECT readiness.plan, readiness.plan_hash, instance.status,
			       readiness.activation_attempt_id::text, readiness.activation_attempt_grant_id::text, readiness.activation_attempt_state
			FROM flow_instance_runtime_readiness AS readiness
			JOIN flow_instances AS instance ON instance.run_id = readiness.run_id AND instance.instance_path = readiness.instance_path
			WHERE readiness.run_id = $1::uuid AND readiness.instance_path = $2
			FOR UPDATE OF readiness, instance`
	}
	var raw []byte
	var instanceStatus, planHash string
	var attemptID, grantID, attemptState sql.NullString
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&raw, &planHash, &instanceStatus, &attemptID, &grantID, &attemptState); err != nil {
		if err == sql.ErrNoRows {
			return topologyConflict(req, "readiness_owner_missing")
		}
		return err
	}
	plan, err := runtimepipeline.DecodeFlowReadinessPlan(raw, planHash)
	if err != nil {
		return err
	}
	if planHash != authority.PlanFingerprint {
		return topologyConflict(req, "readiness_plan_changed")
	}
	desiredRevision := ""
	for _, agent := range plan.Agents {
		if agent.Identity.Normalize() != req.Identity.Normalize() {
			continue
		}
		if desiredRevision != "" {
			return topologyConflict(req, "readiness_agent_duplicated")
		}
		desiredRevision = strings.TrimSpace(agent.ConfigRevision)
		if present && req.Agent != nil && req.Agent.Config.EntityID != agent.EntityID {
			return topologyConflict(req, "readiness_agent_entity_mismatch")
		}
	}
	if retiring {
		flow, err := plan.FlowIdentity()
		if err != nil {
			return err
		}
		if plan.BundleHash != req.ProcessBinding.BundleHash || !flow.MatchesAgentRoute(req.Identity) ||
			flow.Route.InstancePath != authority.InstancePath || instanceStatus != "active" ||
			desiredRevision != "" || !attemptID.Valid || attemptID.String != authority.AttemptID ||
			!grantID.Valid || attemptState.String != "accepted" {
			return topologyConflict(req, "readiness_retirement_not_current")
		}
		return VerifyFlowActivationAttemptProcessTx(ctx, tx, grantID.String, req.ProcessBinding)
	}
	if present {
		if plan.BundleHash != req.ProcessBinding.BundleHash {
			return topologyConflict(req, "readiness_generation_source_mismatch")
		}
		if preparation && (!attemptID.Valid || attemptID.String != authority.AttemptID) {
			return topologyConflict(req, "readiness_preparation_plan_not_current")
		}
		if preparation && !preparationRebind && attemptState.String != "planned" && attemptState.String != "aborted" && attemptState.String != "retired" {
			if !grantID.Valid {
				return topologyConflict(req, "readiness_preparation_predecessor_grant_missing")
			}
			foreign, err := FlowActivationPredecessorIsFromAnotherProcessTx(ctx, tx, grantID.String, req.ProcessBinding)
			if err != nil {
				return err
			}
			if !foreign {
				return topologyConflict(req, "readiness_preparation_predecessor_not_joined")
			}
		}
		if (!preparation || preparationRebind) && !takeoverPreparation && (authority.AttemptID == "" ||
			!attemptID.Valid || attemptID.String != authority.AttemptID ||
			!attemptState.Valid ||
			(attemptState.String != "accepted")) {
			return topologyConflict(req, "readiness_activation_attempt_not_current")
		}
		if (!preparation || preparationRebind) && !takeoverPreparation {
			if err := VerifyFlowActivationAttemptProcessTx(ctx, tx, grantID.String, req.ProcessBinding); err != nil {
				return err
			}
		}
		if strings.TrimSpace(instanceStatus) != "active" {
			return topologyConflict(req, "readiness_instance_not_active")
		}
		if desiredRevision != strings.TrimSpace(req.ConfigRevision) {
			return fmt.Errorf("%w: desired=%s requested=%s", topologyConflict(req, "readiness_agent_revision_mismatch"), desiredRevision, strings.TrimSpace(req.ConfigRevision))
		}
		return nil
	}
	if desiredRevision != "" && strings.TrimSpace(instanceStatus) != "terminated" {
		return topologyConflict(req, "readiness_agent_still_declared_on_active_instance")
	}
	return nil
}

func readinessRetirementAcrossProcesses(req runtimemanager.AgentLifecycleTransition) bool {
	return req.Topology.Authority.Kind == runtimeagenttopology.AuthorityFlowReadinessPlan &&
		req.OperationKind == "process_takeover" && req.Trigger == "teardown" && req.Agent == nil &&
		req.TargetPhase == runtimemanager.AgentLifecycleTerminated && req.RunMode == runtimemanager.AgentRunModeStopped &&
		req.Subordinate.Action == runtimesessions.LifecycleMutationTerminateCurrentSet &&
		req.Subordinate.TerminationReason == runtimesessions.TerminationReasonNormal && req.Subordinate.TerminationDetail == req.Trigger
}

func desiredAgentForIdentity(plan runtimeagenttopology.SourceSetPlan, identity runtimeagentidentity.Identity) (runtimeagenttopology.DesiredAgent, bool, error) {
	identity = identity.Normalize()
	identityPlan, err := identity.Plan()
	if err != nil {
		return runtimeagenttopology.DesiredAgent{}, false, err
	}
	var found *runtimeagenttopology.DesiredAgent
	for _, desired := range plan.Agents {
		if desired.Identity.Normalize() != identityPlan {
			continue
		}
		if found != nil {
			return runtimeagenttopology.DesiredAgent{}, false, fmt.Errorf("static source-set duplicates identity %s", identity.Description())
		}
		copy := desired
		found = &copy
	}
	if found == nil {
		return runtimeagenttopology.DesiredAgent{}, false, nil
	}
	return *found, true, nil
}

func topologyConflict(req runtimemanager.AgentLifecycleTransition, reason string) error {
	failure := runtimefailures.New(
		runtimefailures.ClassLifecycleConflict,
		"agent_topology_authority_conflict",
		"agent-lifecycle-store",
		req.OperationKind,
		map[string]any{"agent_id": req.AgentID, "reason": reason, "authority_kind": req.Topology.Authority.Kind},
	)
	return fmt.Errorf("%w: %s", failure, reason)
}
