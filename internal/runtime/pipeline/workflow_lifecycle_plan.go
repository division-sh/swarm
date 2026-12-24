package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentcontrol"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/core/timeridentity"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	runtimegenericschedule "github.com/division-sh/swarm/internal/runtime/genericschedule"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimeworkflowlifecycle "github.com/division-sh/swarm/internal/runtime/workflowlifecycle"
)

type WorkflowTimerMutationKind string

const (
	WorkflowTimerMutationInsert WorkflowTimerMutationKind = "insert"
	WorkflowTimerMutationCancel WorkflowTimerMutationKind = "cancel"
)

type WorkflowTimerMutation struct {
	Kind        WorkflowTimerMutationKind
	Activation  WorkflowTimerActivation
	ArmOnEntry  bool
	CancelCause WorkflowTimerCancelCause
	CancelledAt time.Time
}

func (m WorkflowTimerMutation) Validate(runID string, route runtimeflowidentity.Route, entityID string) error {
	m.Activation = m.Activation.normalized()
	if err := m.Activation.validate(); err != nil {
		return err
	}
	route = runtimeflowidentity.StoredRoute(route.ScopeKey, route.InstanceID, route.InstancePath)
	if m.Activation.RunID != strings.TrimSpace(runID) || m.Activation.EntityID != strings.TrimSpace(entityID) || m.Activation.Route != route {
		return fmt.Errorf("workflow timer mutation scope disagrees with engine state")
	}
	switch m.Kind {
	case WorkflowTimerMutationInsert:
		if m.CancelCause != "" || !m.CancelledAt.IsZero() {
			return fmt.Errorf("workflow timer insertion cannot carry cancellation instructions")
		}
		if m.Activation.Status != workflowTimerStatusActive {
			return fmt.Errorf("workflow timer insertion requires active status")
		}
	case WorkflowTimerMutationCancel:
		if m.Activation.Status != workflowTimerStatusActive {
			return fmt.Errorf("workflow timer cancellation requires the exact active record")
		}
		return m.Activation.ValidateCancellation(m.CancelCause, m.CancelledAt)
	default:
		return fmt.Errorf("workflow timer mutation kind %q is unsupported", m.Kind)
	}
	return nil
}

type WorkflowLifecycleMutationPlan struct {
	TurnTermination            *runtimeworkflowlifecycle.TurnTermination
	StageEntry                 *timeridentity.StageEntryRef
	Timers                     []WorkflowTimerMutation
	Schedules                  []WorkflowScheduleMutation
	GateCards                  []WorkflowGateCardMutation
	RequestCompletionCandidate bool
}

func emptyCommittedWorkflowLifecycleMutation(committed CommittedWorkflowLifecycleMutation) bool {
	return len(committed.Wakeups) == 0 &&
		len(committed.Cancellations) == 0 &&
		len(committed.GenericScheduleActivations) == 0 &&
		len(committed.GenericScheduleCancellations) == 0 &&
		len(committed.TurnCancellations) == 0 && len(committed.QueuedCancellations) == 0 && len(committed.QueuedDirectiveCancellations) == 0
}

type WorkflowScheduleMutationKind string

const (
	WorkflowScheduleMutationUpsert WorkflowScheduleMutationKind = "upsert"
	WorkflowScheduleMutationCancel WorkflowScheduleMutationKind = "cancel"
)

type WorkflowScheduleMutation struct {
	Kind        WorkflowScheduleMutationKind
	Command     runtimegenericschedule.AdmissionCommand
	CancelCause string
	CancelledAt time.Time
}

func (m WorkflowScheduleMutation) Validate(runID string) error {
	m.Command = m.Command.Canonical()
	if strings.TrimSpace(m.Command.RunID) != strings.TrimSpace(runID) {
		return fmt.Errorf("workflow schedule mutation run disagrees with engine state")
	}
	if err := m.Command.Validate(); err != nil {
		return err
	}
	switch m.Kind {
	case WorkflowScheduleMutationUpsert:
		if strings.TrimSpace(m.CancelCause) != "" || !m.CancelledAt.IsZero() {
			return fmt.Errorf("workflow schedule admission cannot carry cancellation facts")
		}
		return nil
	case WorkflowScheduleMutationCancel:
		if strings.TrimSpace(m.CancelCause) == "" || m.CancelledAt.IsZero() {
			return fmt.Errorf("workflow schedule cancellation requires typed cause and time")
		}
		return nil
	default:
		return fmt.Errorf("workflow schedule mutation kind %q is unsupported", m.Kind)
	}
}

type WorkflowGateCardMutationKind string

const (
	WorkflowGateCardMutationCreate    WorkflowGateCardMutationKind = "create"
	WorkflowGateCardMutationSupersede WorkflowGateCardMutationKind = "supersede"
)

type WorkflowGateCardMutation struct {
	Kind         WorkflowGateCardMutationKind
	Card         decisioncard.Card
	EntityID     string
	ActivationID string
	Reason       string
	OccurredAt   time.Time
}

func (m WorkflowGateCardMutation) Validate(runID, entityID string) error {
	if err := m.Card.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(m.Card.RunID) != strings.TrimSpace(runID) || strings.TrimSpace(m.EntityID) != strings.TrimSpace(entityID) {
		return fmt.Errorf("workflow gate card mutation scope disagrees with engine state")
	}
	switch m.Kind {
	case WorkflowGateCardMutationCreate:
		if strings.TrimSpace(m.ActivationID) != "" || strings.TrimSpace(m.Reason) != "" || !m.OccurredAt.IsZero() {
			return fmt.Errorf("workflow gate card creation cannot carry supersession facts")
		}
	case WorkflowGateCardMutationSupersede:
		if strings.TrimSpace(m.ActivationID) == "" || strings.TrimSpace(m.Reason) == "" || m.OccurredAt.IsZero() {
			return fmt.Errorf("workflow gate card supersession requires exact activation, reason, and time")
		}
	default:
		return fmt.Errorf("workflow gate card mutation kind %q is unsupported", m.Kind)
	}
	return nil
}

type PreparedWorkflowLifecycleMutation struct {
	Commit    WorkflowLifecycleMutationPlan
	Emissions []runtimeengine.EmitIntent
}

func (p WorkflowLifecycleMutationPlan) Validate(runID string, route runtimeflowidentity.Route, entityID string) error {
	route = runtimeflowidentity.StoredRoute(route.ScopeKey, route.InstanceID, route.InstancePath)
	if strings.TrimSpace(runID) == "" || !route.Valid() || strings.TrimSpace(entityID) == "" {
		return fmt.Errorf("workflow lifecycle plan requires exact engine scope")
	}
	if p.StageEntry != nil {
		if err := p.StageEntry.RequireOwner(runID, route.ScopeKey, route.InstanceID, route.InstancePath, entityID, p.StageEntry.Stage); err != nil {
			return err
		}
	}
	if p.TurnTermination != nil {
		if err := p.TurnTermination.Validate(); err != nil {
			return err
		}
		owner, cause := p.TurnTermination.Owner(), p.TurnTermination.Cause()
		if owner.RunID != runID || owner.Route != route || cause.EntityID().String() != entityID {
			return fmt.Errorf("turn termination disagrees with exact committing workflow scope")
		}
	}
	seen := make(map[string]WorkflowTimerMutationKind, len(p.Timers))
	for index, mutation := range p.Timers {
		if err := mutation.Validate(runID, route, entityID); err != nil {
			return fmt.Errorf("timer mutation %d: %w", index, err)
		}
		if mutation.ArmOnEntry && (mutation.Kind != WorkflowTimerMutationInsert || p.StageEntry == nil ||
			mutation.Activation.Ref.Cause == timeridentity.WorkflowTimerActivationCauseEvent || mutation.Activation.SourceTimerID != "") {
			return fmt.Errorf("stage timer arm requires a new stage entry")
		}
		id := mutation.Activation.Ref.ActivationID
		if previous, exists := seen[id]; exists {
			return fmt.Errorf("workflow timer %s has both %s and %s mutations", id, previous, mutation.Kind)
		}
		seen[id] = mutation.Kind
	}
	for index, mutation := range p.Schedules {
		if err := mutation.Validate(runID); err != nil {
			return fmt.Errorf("schedule mutation %d: %w", index, err)
		}
	}
	for index, mutation := range p.GateCards {
		if err := mutation.Validate(runID, entityID); err != nil {
			return fmt.Errorf("gate card mutation %d: %w", index, err)
		}
	}
	return nil
}

func (p WorkflowLifecycleMutationPlan) ValidateState(record WorkflowEngineStateRecord) error {
	if err := p.Validate(record.Identity.RunID, record.Identity.Route, record.EntityID); err != nil {
		return err
	}
	if p.TurnTermination != nil {
		transition, _ := p.TurnTermination.Cause().Transition()
		if record.Transition.PreservesState() || transition.From() != record.ExpectedState || transition.To() != record.CurrentState {
			return fmt.Errorf("turn termination requires its actual guarded stage write")
		}
	}
	var bookkeeping map[string]any
	if err := json.Unmarshal(record.Bookkeeping, &bookkeeping); err != nil {
		return err
	}
	entry, found, err := runtimeworkflowlifecycle.LoadStageEntry(bookkeeping)
	if err != nil {
		return err
	}
	if p.StageEntry != nil && (!found || entry != *p.StageEntry) {
		return fmt.Errorf("lifecycle entry disagrees with the committing state bookkeeping")
	}
	if found {
		if entry.Life != record.Life {
			return InstanceRestarted(record.Identity, entry.Life, record.Life)
		}
		return entry.RequireOwner(record.Identity.RunID, record.Identity.Route.ScopeKey, record.Identity.Route.InstanceID, record.Identity.Route.InstancePath, record.EntityID, record.CurrentState)
	}
	return nil
}

type CommittedWorkflowLifecycleMutation struct {
	TurnCancellations            []runtimeeffects.TurnCancellation
	QueuedCancellations          []runtimedelivery.Snapshot
	QueuedDirectiveCancellations []agentcontrol.DirectiveOperation
	// ChannelCardsChanged is a borrowed write fact, never execution authority.
	ChannelCardsChanged bool `json:"-"`
	// Committed distinguishes an acknowledged empty mutation from refusal.
	Committed                    bool
	Wakeups                      []timeridentity.WorkflowTimerActivationRef
	Cancellations                []timeridentity.WorkflowTimerActivationRef
	GenericScheduleActivations   []runtimegenericschedule.Activation
	GenericScheduleCancellations []runtimegenericschedule.Activation
}

func (r CommittedWorkflowLifecycleMutation) Validate() error {
	if err := r.validateTurnCancellationEvidence(); err != nil {
		return err
	}
	seen := make(map[string]string, len(r.Wakeups)+len(r.Cancellations))
	for _, item := range []struct {
		name string
		refs []timeridentity.WorkflowTimerActivationRef
	}{
		{name: "wakeup", refs: r.Wakeups},
		{name: "cancellation", refs: r.Cancellations},
	} {
		for index, ref := range item.refs {
			ref = ref.Normalize()
			if !ref.Valid() {
				return fmt.Errorf("%s evidence %d is invalid", item.name, index)
			}
			if previous, exists := seen[ref.ActivationID]; exists {
				return fmt.Errorf("workflow timer %s repeats as %s and %s evidence", ref.ActivationID, previous, item.name)
			}
			seen[ref.ActivationID] = item.name
		}
	}
	for index, activation := range append(append([]runtimegenericschedule.Activation(nil), r.GenericScheduleActivations...), r.GenericScheduleCancellations...) {
		if err := activation.Validate(); err != nil {
			return fmt.Errorf("generic schedule evidence %d: %w", index, err)
		}
	}
	return nil
}

func (r CommittedWorkflowLifecycleMutation) validateTurnCancellationEvidence() error {
	for _, op := range r.QueuedDirectiveCancellations {
		if op.State != agentcontrol.DirectiveOperationCanceled || op.CancellationReason != runtimedelivery.CancellationTerminate || op.ExecutionOwnerID != "" || !op.ExecutionAdmittedAt.IsZero() || r.Committed && !op.Acknowledged {
			return fmt.Errorf("queued directive cancellation requires exact unexecuted commit evidence")
		}
		if err := agentcontrol.ValidateDirectiveOperationEvidence(op); err != nil {
			return err
		}
	}
	for _, snapshot := range r.QueuedCancellations {
		if snapshot.Status != runtimedelivery.StatusCanceled || snapshot.SubscriberClass != runtimedelivery.SubscriberAgent || snapshot.ReasonCode != "terminate" {
			return fmt.Errorf("queued cancellation requires exact canceled-agent evidence")
		}
		if err := runtimedelivery.ValidateCanceledSnapshot(snapshot); err != nil {
			return err
		}
	}
	for _, intent := range r.TurnCancellations {
		if err := intent.ValidateFacts(); err != nil {
			return err
		}
		if r.Committed && !intent.Committed {
			return fmt.Errorf("committed lifecycle lacks its turn cancellation acknowledgment")
		}
	}
	return nil
}

func (r CommittedWorkflowLifecycleMutation) WithCommitAcknowledgment() CommittedWorkflowLifecycleMutation {
	r.Committed = true
	r.TurnCancellations = append([]runtimeeffects.TurnCancellation(nil), r.TurnCancellations...)
	r.QueuedCancellations = append([]runtimedelivery.Snapshot(nil), r.QueuedCancellations...)
	r.QueuedDirectiveCancellations = append([]agentcontrol.DirectiveOperation(nil), r.QueuedDirectiveCancellations...)
	for i := range r.QueuedDirectiveCancellations {
		r.QueuedDirectiveCancellations[i].Acknowledged = true
	}
	for i := range r.TurnCancellations {
		r.TurnCancellations[i].Committed = true
	}
	return r
}

func (pc *PipelineCoordinator) prepareWorkflowLifecycleMutation(ctx context.Context, owner runtimeflowidentity.RunScopedFlowInstance, instance *WorkflowInstance, effects []runtimeworkflowlifecycle.Effect, reconcileGenerations bool) (PreparedWorkflowLifecycleMutation, error) {
	var prepared PreparedWorkflowLifecycleMutation
	if len(effects) == 0 && !reconcileGenerations {
		return prepared, nil
	}
	if pc == nil || instance == nil || pc.workflowStore == nil || !pc.workflowStore.enabled() || pc.SemanticSource() == nil {
		return prepared, fmt.Errorf("workflow lifecycle planning requires selected workflow persistence and semantic source")
	}
	owner = owner.Normalize()
	if err := owner.Validate(); err != nil {
		return prepared, fmt.Errorf("workflow lifecycle planning requires exact live flow identity: %w", err)
	}
	mode, err := workflowLifecycleExecutionMode(effects)
	if err != nil {
		return PreparedWorkflowLifecycleMutation{}, err
	}
	for index, effect := range effects {
		if err := pc.planWorkflowLifecycleEffect(ctx, owner, instance, effect, &prepared); err != nil {
			return PreparedWorkflowLifecycleMutation{}, fmt.Errorf("workflow lifecycle effect %d: %w", index, err)
		}
	}
	if reconcileGenerations {
		if err := pc.planSupersededWorkflowArtifacts(ctx, owner, instance, effects[0].EntityID(), mode, &prepared.Commit); err != nil {
			return PreparedWorkflowLifecycleMutation{}, err
		}
	}
	return prepared, nil
}

func workflowLifecycleExecutionMode(effects []runtimeworkflowlifecycle.Effect) (executionmode.Mode, error) {
	if len(effects) == 0 {
		return "", fmt.Errorf("workflow lifecycle planning requires an execution-mode-bearing effect")
	}
	mode := effects[0].ExecutionMode()
	if !mode.Valid() {
		return "", fmt.Errorf("workflow lifecycle effect 0 requires typed execution mode authority")
	}
	for index := 1; index < len(effects); index++ {
		candidate := effects[index].ExecutionMode()
		if !candidate.Valid() || candidate != mode {
			return "", fmt.Errorf("workflow lifecycle effect %d execution mode conflicts with the mutation", index)
		}
	}
	return mode, nil
}

func (pc *PipelineCoordinator) planSupersededWorkflowArtifacts(ctx context.Context, owner runtimeflowidentity.RunScopedFlowInstance, instance *WorkflowInstance, entityID identity.EntityID, mode executionmode.Mode, plan *WorkflowLifecycleMutationPlan) error {
	if instance == nil || plan == nil {
		return nil
	}
	carrier, err := workflowInstanceStateCarrier(*instance)
	if err != nil {
		return fmt.Errorf("decode current loop state: %w", err)
	}
	loops, err := loopruntime.List(carrier.StateBuckets)
	if err != nil {
		return fmt.Errorf("list current loop state: %w", err)
	}
	current := make([]attemptgeneration.Generation, 0, len(loops))
	for _, activation := range loops {
		if generation := activation.Generation(); generation.Valid() && activation.Status == loopruntime.StatusOpen {
			current = append(current, generation)
		}
	}
	route := owner.Route
	if _, err := requireWorkflowInstanceIdentity(route, entityID, *instance); err != nil {
		return fmt.Errorf("validate loop artifact owner: %w", err)
	}
	runID := owner.RunID
	if runID == "" || entityID.IsZero() {
		return fmt.Errorf("loop artifact reconciliation requires exact run and entity identity")
	}
	active, err := pc.workflowStore.listPersistedWorkflowTimerActivations(ctx, runID, entityID.String(), true)
	if err != nil {
		return err
	}
	for _, activation := range active {
		if !activation.Ref.Generation.Valid() || workflowTimerGenerationPresent(current, activation.Ref.Generation) || workflowLifecycleHasTimerMutation(plan.Timers, activation.Ref.ActivationID) {
			continue
		}
		plan.Timers = append(plan.Timers, WorkflowTimerMutation{Kind: WorkflowTimerMutationCancel, Activation: activation})
		plan.RequestCompletionCandidate = true
	}
	joins, err := joinruntime.List(carrier.StateBuckets)
	if err != nil {
		return fmt.Errorf("list current joins: %w", err)
	}
	joinStateChanged := false
	for _, activation := range joins {
		if activation.Status != joinruntime.StatusClosed || activation.TimerCancelled || activation.TimerTaskID() == "" {
			continue
		}
		if activation.TimerEventType() == joinCompleteEvent && activation.OutcomePending && !activation.OutcomeFired {
			continue
		}
		command, err := joinSchedule(pc.SemanticSource(), owner, *instance, activation, mode)
		if err != nil {
			return err
		}
		if workflowLifecycleHasScheduleMutation(plan.Schedules, command.ScheduleKey) {
			continue
		}
		activation.TimerCancelled = true
		if err := joinruntime.Store(carrier.StateBuckets, activation); err != nil {
			return fmt.Errorf("persist closed join timer cancellation %s: %w", activation.Key(), err)
		}
		joinStateChanged = true
		plan.Schedules = append(plan.Schedules, WorkflowScheduleMutation{Kind: WorkflowScheduleMutationCancel, Command: command, CancelCause: "join_closed", CancelledAt: time.Now().UTC()})
		plan.RequestCompletionCandidate = true
	}
	if joinStateChanged {
		instance.StateBuckets = carrier.PersistedStateBuckets()
	}
	return nil
}

func workflowLifecycleHasTimerMutation(items []WorkflowTimerMutation, activationID string) bool {
	for _, item := range items {
		if item.Activation.Ref.ActivationID == activationID {
			return true
		}
	}
	return false
}

func workflowLifecycleHasScheduleMutation(items []WorkflowScheduleMutation, scheduleKey string) bool {
	for _, item := range items {
		if strings.TrimSpace(item.Command.ScheduleKey) == strings.TrimSpace(scheduleKey) {
			return true
		}
	}
	return false
}

func (pc *PipelineCoordinator) planWorkflowLifecycleEffect(ctx context.Context, owner runtimeflowidentity.RunScopedFlowInstance, instance *WorkflowInstance, effect runtimeworkflowlifecycle.Effect, prepared *PreparedWorkflowLifecycleMutation) error {
	entityID := effect.EntityID()
	route := owner.Route
	if err := validateWorkflowLifecycleEffectOwner(owner, *instance, effect); err != nil {
		return err
	}
	fromState, toState := "", ""
	cause := workflowTimerCause{Life: effect.Life(), OccurredAt: effect.OccurredAt(), ExecutionMode: effect.ExecutionMode()}
	switch effect.Kind() {
	case runtimeworkflowlifecycle.KindInitialEntry:
		if err := validateWorkflowInitialEntry(pc.SemanticSource(), *instance, effect.InitialStage()); err != nil {
			return err
		}
		if err := retainInstanceLifeStart(instance, effect.OccurredAt()); err != nil {
			return err
		}
		toState = effect.InitialStage()
		cause.Kind = workflowTimerCauseInitial
		cause.EventType = "state:" + toState
		cause.ToState = toState
	case runtimeworkflowlifecycle.KindAcceptedEvent:
		cause.Kind = workflowTimerCauseEvent
		cause.EventID = effect.EventID()
		cause.EventType = effect.EventType()
		if transition, ok := effect.Transition(); ok {
			if err := transition.Validate(); err != nil {
				return err
			}
			if transition.To() != strings.TrimSpace(instance.CurrentState) || transition.FlowID() != strings.TrimSpace(instance.WorkflowName) {
				return fmt.Errorf("workflow lifecycle transition disagrees with the prepared instance flow/stage")
			}
			if err := (pipelineEngineStateRepo{coordinator: pc}).validateMutationTransition(ctx, *instance, runtimeengine.StateMutation{
				Transition: &transition, TriggerEventID: effect.EventID(), TriggerEventType: effect.EventType(), TriggeredAt: effect.OccurredAt(),
			}, instance.WorkflowName); err != nil {
				return err
			}
			fromState, toState = transition.From(), transition.To()
			if err := prepareWorkflowTurnTermination(owner, effect, transition, prepared); err != nil {
				return err
			}
			cause.Kind = workflowTimerCauseTransition
			cause.TransitionID = transition.ID()
			cause.FromState, cause.ToState = fromState, toState
		}
	default:
		return fmt.Errorf("workflow lifecycle effect kind is unsupported")
	}
	if err := storePreparedStageEntry(owner, instance, effect, prepared); err != nil {
		return err
	}
	if err := pc.planWorkflowTimerEffect(ctx, owner.RunID, *instance, route, entityID, fromState, toState, cause, &prepared.Commit); err != nil {
		return err
	}
	if err := pc.planWorkflowJoinEffect(ctx, owner.RunID, instance, route, entityID, fromState, toState, effect.ExecutionMode(), effect.OccurredAt(), &prepared.Commit); err != nil {
		return err
	}
	if err := pc.planWorkflowGateEffect(ctx, owner.RunID, instance, route, entityID, fromState, toState, effect, prepared); err != nil {
		return err
	}
	return nil
}

func storePreparedStageEntry(owner runtimeflowidentity.RunScopedFlowInstance, instance *WorkflowInstance, effect runtimeworkflowlifecycle.Effect, prepared *PreparedWorkflowLifecycleMutation) error {
	entry, enters, err := effect.StageEntry(owner)
	if err != nil {
		return fmt.Errorf("admit lifecycle stage entry: %w", err)
	}
	if enters {
		if instance.Bookkeeping == nil {
			instance.Bookkeeping = map[string]any{}
		}
		if err := runtimeworkflowlifecycle.StoreStageEntry(instance.Bookkeeping, entry); err != nil {
			return err
		}
		prepared.Commit.StageEntry = &entry
	}
	return nil
}

func validateWorkflowLifecycleEffectOwner(owner runtimeflowidentity.RunScopedFlowInstance, instance WorkflowInstance, effect runtimeworkflowlifecycle.Effect) error {
	route, entityID := owner.Route, effect.EntityID()
	if effect.Life() != instance.Life {
		return InstanceRestarted(owner, effect.Life(), instance.Life)
	}
	if effect.OccurredAt().IsZero() {
		return fmt.Errorf("workflow lifecycle effect disagrees with the prepared instance scope")
	}
	if effect.Route() != route {
		return fmt.Errorf("workflow lifecycle effect route disagrees with the exact live flow owner")
	}
	if _, err := requireWorkflowInstanceIdentity(route, entityID, instance); err != nil {
		return fmt.Errorf("workflow lifecycle effect disagrees with the prepared instance scope: %w", err)
	}
	return nil
}

func prepareWorkflowTurnTermination(owner runtimeflowidentity.RunScopedFlowInstance, effect runtimeworkflowlifecycle.Effect, transition runtimeworkflowlifecycle.Transition, prepared *PreparedWorkflowLifecycleMutation) error {
	if transition.TerminatesAgentTurns() {
		if prepared.Commit.TurnTermination != nil {
			return fmt.Errorf("one workflow mutation cannot carry multiple turn termination causes")
		}
		termination, err := runtimeworkflowlifecycle.NewTurnTermination(owner, effect)
		if err != nil {
			return err
		}
		prepared.Commit.TurnTermination = &termination
		prepared.Commit.RequestCompletionCandidate = true
	}
	return nil
}

func (pc *PipelineCoordinator) planWorkflowTimerEffect(ctx context.Context, runID string, instance WorkflowInstance, route runtimeflowidentity.Route, entityID identity.EntityID, currentState, nextState string, cause workflowTimerCause, plan *WorkflowLifecycleMutationPlan) error {
	source := pc.SemanticSource()
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("workflow timer lifecycle requires run identity")
	}
	active, err := pc.readWorkflowPlanningTimers(ctx, runID, route, entityID.String(), cause)
	if err != nil {
		return err
	}
	activeByDeclaration, err := retainWorkflowTimerActivations(source, instance, active, currentState, nextState, cause.EventType, plan)
	if err != nil {
		return err
	}

	generationStage := firstNonEmptyString(nextState, currentState, instance.CurrentState)
	generation, _, err := workflowLoopGenerationForStage(source, &instance, generationStage)
	if err != nil {
		return err
	}
	for _, declaration := range workflowTimerDeclarationsForInstance(source, instance) {
		if !workflowTimerShouldStartOnTransition(declaration, currentState, nextState, cause.EventType) {
			continue
		}
		mayArm, err := workflowTimerMayArmAtStage(source, declaration, generationStage)
		if err != nil {
			return err
		}
		if !mayArm {
			continue
		}
		if err := validateWorkflowTimerTopology(source, declaration); err != nil {
			return err
		}
		if err := cause.validateForActivation(); err != nil {
			return err
		}
		interval := workflowTimerDuration(declaration, workflowTimerPolicy(source, declaration.OwningFlowID()))
		if interval <= 0 {
			return fmt.Errorf("workflow timer %s has no executable positive delay", declaration.ID)
		}
		activation, err := workflowTimerActivationForCause(source, runID, entityID.String(), route, declaration, generation, cause, interval)
		if err != nil {
			return err
		}
		key := workflowTimerGenerationKey(declaration.SemanticKey(), generation)
		if existing, found := activeByDeclaration[key]; found {
			if existing.Ref != activation.Ref {
				return fmt.Errorf("active workflow timer %s conflicts with the exact causal activation %s", existing.Ref.ActivationID, activation.Ref.ActivationID)
			}
			continue
		}
		plan.Timers = append(plan.Timers, WorkflowTimerMutation{
			Kind: WorkflowTimerMutationInsert, Activation: activation,
			ArmOnEntry: declaration.StageOwned && cause.Kind != workflowTimerCauseEvent,
		})
	}
	return nil
}

func retainWorkflowTimerActivations(source semanticview.Source, instance WorkflowInstance, active []WorkflowTimerActivation, currentState, nextState, eventType string, plan *WorkflowLifecycleMutationPlan) (map[string]WorkflowTimerActivation, error) {
	active, err := workflowTimersForLife(instance.Life, active)
	if err != nil {
		return nil, err
	}
	retained := make(map[string]WorkflowTimerActivation, len(active))
	for _, activation := range active {
		declaration, found := workflowTimerDeclarationForInstance(source, instance, activation.Ref.DeclarationKey)
		if !found {
			return nil, fmt.Errorf("active workflow timer %s references unknown declaration %s", activation.Ref.ActivationID, activation.Ref.DeclarationKey)
		}
		if err := validateWorkflowTimerTopology(source, declaration); err != nil {
			return nil, err
		}
		if workflowTimerShouldCancelOnTransition(declaration, currentState, nextState, eventType) {
			plan.Timers = append(plan.Timers, WorkflowTimerMutation{Kind: WorkflowTimerMutationCancel, Activation: activation})
			plan.RequestCompletionCandidate = true
			continue
		}
		retained[workflowTimerGenerationKey(activation.Ref.DeclarationKey, activation.Ref.Generation)] = activation
	}
	return retained, nil
}

func (pc *PipelineCoordinator) planWorkflowJoinEffect(ctx context.Context, runID string, instance *WorkflowInstance, route runtimeflowidentity.Route, entityID identity.EntityID, currentStage, nextStage string, mode executionmode.Mode, occurredAt time.Time, plan *WorkflowLifecycleMutationPlan) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("workflow join lifecycle requires exact run identity")
	}
	if !mode.Valid() {
		return fmt.Errorf("workflow join lifecycle requires an exact causal execution mode")
	}
	currentStage = strings.TrimSpace(currentStage)
	nextStage = strings.TrimSpace(nextStage)
	if instance == nil || entityID.IsZero() {
		return nil
	}
	owner, err := runtimeflowidentity.NewRunScopedFlowInstance(runID, route)
	if err != nil {
		return err
	}
	if _, err := requireWorkflowInstanceIdentity(route, entityID, *instance); err != nil {
		return err
	}
	carrier, err := workflowInstanceStateCarrier(*instance)
	if err != nil {
		return fmt.Errorf("decode join state: %w", err)
	}
	activations, err := joinruntime.List(carrier.StateBuckets)
	if err != nil {
		return fmt.Errorf("list join state: %w", err)
	}
	if nextStage == "" {
		return pc.planPendingJoinContinuations(owner, *instance, activations, mode, occurredAt, plan)
	}
	entry, found, err := runtimeworkflowlifecycle.LoadStageEntry(instance.Bookkeeping)
	if err != nil || !found {
		return errors.Join(err, fmt.Errorf("join arm requires its committed lifecycle entry"))
	}
	if entry.Life != instance.Life {
		return InstanceRestarted(owner, entry.Life, instance.Life)
	}
	if err := entry.RequireOwner(runID, route.ScopeKey, route.InstanceID, route.InstancePath, entityID.String(), nextStage); err != nil {
		return err
	}
	for _, activation := range activations {
		if activation.Stage() != currentStage || activation.JoinRef().StageEntry() == entry || !activation.CloseForStageExit() {
			continue
		}
		activation.TimerCancelled = true
		if err := joinruntime.Store(carrier.StateBuckets, activation); err != nil {
			return fmt.Errorf("close join %s on stage exit: %w", activation.Key(), err)
		}
		if !activation.FireAt.IsZero() {
			command, err := joinSchedule(pc.SemanticSource(), owner, *instance, activation, mode)
			if err != nil {
				return err
			}
			plan.Schedules = append(plan.Schedules, WorkflowScheduleMutation{Kind: WorkflowScheduleMutationCancel, Command: command, CancelCause: "join_stage_exit", CancelledAt: occurredAt})
		}
		plan.RequestCompletionCandidate = true
	}
	now := occurredAt.UTC()
	if now.IsZero() {
		return fmt.Errorf("workflow join lifecycle requires an exact occurrence time")
	}
	for _, joinPlan := range workflowJoinPlansForStage(pc.SemanticSource(), owner, nextStage) {
		if joinPlan.Mode != runtimecontracts.WorkflowJoinModeArrival {
			continue
		}
		if joinPlan.ResultType.Empty() {
			return fmt.Errorf("join handler %s has no resolved output type in the semantic plan", joinPlan.HandlerEvent)
		}
		members := []string{}
		if joinPlan.Spec.Members.Count == nil {
			var ok bool
			members, ok = joinMemberSnapshot(instance.Fields, joinPlan)
			if !ok {
				return failures.New(failures.ClassSchemaInvalid, "join_members_invalid", "join-lifecycle", "arm", map[string]any{
					"node_id": joinPlan.Node.Key(), "handler_event": joinPlan.HandlerEvent, "source": joinPlan.Spec.Members.From,
				})
			}
		}
		generation, _, err := workflowLoopGenerationForStage(pc.SemanticSource(), instance, nextStage)
		if err != nil {
			return err
		}
		ref, err := timeridentity.NewJoinRef(joinPlan.Node, joinPlan.HandlerEvent, joinPlan.Spec.Stage)
		if err != nil {
			return err
		}
		ref, err = ref.BindStageEntry(entry, generation)
		if err != nil {
			return err
		}
		key := joinruntime.ActivationKey(ref)
		if existing, found, err := joinruntime.Load(carrier.StateBuckets, joinPlan.Node, key); err != nil {
			return fmt.Errorf("load join %s: %w", key, err)
		} else if found {
			if !existing.JoinRef().Equal(ref) || !reflect.DeepEqual(existing.Members, members) || !reflect.DeepEqual(existing.MemberCount, joinPlan.Spec.Members.Count) {
				return fmt.Errorf("join %s same-entry arm contradicts its immutable snapshot", key)
			}
			continue
		}
		var due time.Time
		if joinPlan.Spec.Deadline != nil {
			delay := workflowTimerRenderedDelay(joinPlan.Spec.Deadline.After, workflowTimerPolicy(pc.SemanticSource(), joinPlan.Node.FlowPath()))
			interval, ok := timeridentity.ParseDelayDuration(delay)
			if !ok {
				return fmt.Errorf("join handler %s deadline.after %q did not resolve to a positive duration", joinPlan.HandlerEvent, joinPlan.Spec.Deadline.After)
			}
			due = now.Add(interval)
		}
		activation, err := joinruntime.NewActivation(ref, members, joinPlan.Spec.Members.Count, now, due)
		if err != nil {
			return fmt.Errorf("arm join handler %s: %w", joinPlan.HandlerEvent, err)
		}
		if activation.Completed() == activation.Expected() {
			activation.Close(joinruntime.CloseReasonComplete, true, false)
			completionHandle, handleErr := timeridentity.JoinCompleteHandle(ref)
			if handleErr != nil {
				return fmt.Errorf("arm join handler %s completion timer: %w", joinPlan.HandlerEvent, handleErr)
			}
			activation, err = activation.WithTimerHandle(completionHandle, now)
			if err != nil {
				return fmt.Errorf("arm join handler %s completion identity: %w", joinPlan.HandlerEvent, err)
			}
		}
		if err := joinruntime.Store(carrier.StateBuckets, activation); err != nil {
			return fmt.Errorf("persist join %s: %w", activation.Key(), err)
		}
		if activation.FireAt.IsZero() {
			continue
		}
		command, err := joinSchedule(pc.SemanticSource(), owner, *instance, activation, mode)
		if err != nil {
			return err
		}
		plan.Schedules = append(plan.Schedules, WorkflowScheduleMutation{Kind: WorkflowScheduleMutationUpsert, Command: command})
	}
	instance.StateBuckets = carrier.PersistedStateBuckets()
	return nil
}

func (pc *PipelineCoordinator) planPendingJoinContinuations(owner runtimeflowidentity.RunScopedFlowInstance, instance WorkflowInstance, activations []joinruntime.Activation, mode executionmode.Mode, occurredAt time.Time, plan *WorkflowLifecycleMutationPlan) error {
	for _, activation := range activations {
		if !activation.OutcomePending || activation.TimerCancelled || activation.TimerHandle().Kind() != timeridentity.TimerHandleJoinComplete {
			continue
		}
		if !activation.DeadlineAt.IsZero() {
			handle, err := timeridentity.JoinTimeoutHandle(activation.JoinRef())
			if err != nil {
				return err
			}
			deadline, err := activation.WithTimerHandle(handle, activation.DeadlineAt)
			if err != nil {
				return err
			}
			command, err := joinSchedule(pc.SemanticSource(), owner, instance, deadline, mode)
			if err != nil {
				return err
			}
			plan.Schedules = append(plan.Schedules, WorkflowScheduleMutation{Kind: WorkflowScheduleMutationCancel, Command: command, CancelCause: "join_closed", CancelledAt: occurredAt})
		}
		command, err := joinSchedule(pc.SemanticSource(), owner, instance, activation, mode)
		if err != nil {
			return err
		}
		plan.Schedules = append(plan.Schedules, WorkflowScheduleMutation{Kind: WorkflowScheduleMutationUpsert, Command: command})
	}
	return nil
}

func (pc *PipelineCoordinator) planWorkflowGateEffect(ctx context.Context, runID string, instance *WorkflowInstance, route runtimeflowidentity.Route, entityID identity.EntityID, currentStage, nextStage string, effect runtimeworkflowlifecycle.Effect, prepared *PreparedWorkflowLifecycleMutation) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("workflow gate lifecycle requires exact run identity")
	}
	currentStage = strings.TrimSpace(currentStage)
	nextStage = strings.TrimSpace(nextStage)
	if instance == nil || entityID.IsZero() || nextStage == "" || currentStage == nextStage {
		return nil
	}
	now := effect.OccurredAt().UTC()
	if now.IsZero() {
		return fmt.Errorf("workflow gate lifecycle requires an exact occurrence time")
	}
	sourceEvent := effect.EventType()
	if effect.Kind() == runtimeworkflowlifecycle.KindInitialEntry {
		sourceEvent = "state:" + nextStage
	}
	carrier, err := workflowInstanceStateCarrier(*instance)
	if err != nil {
		return fmt.Errorf("decode gate state: %w", err)
	}
	activations, err := gateruntime.List(carrier.StateBuckets)
	if err != nil {
		return fmt.Errorf("list gate activations: %w", err)
	}
	for _, activation := range activations {
		if activation.Stage != currentStage || activation.Stage == nextStage {
			continue
		}
		if activation.Status == gateruntime.StatusDecisionCommitted {
			return fmt.Errorf("stage %s cannot exit while decision card %s has a committed verdict awaiting its frozen route", currentStage, activation.CardID)
		}
		if !activation.Supersede(effect.EventType(), now) {
			continue
		}
		if err := gateruntime.Store(carrier.StateBuckets, activation); err != nil {
			return err
		}
		if pc.decisionCards == nil {
			return fmt.Errorf("decision card store is required to supersede gate activation %s", activation.ActivationID)
		}
		card, err := pc.decisionCards.GetDecisionCard(ctx, activation.CardID)
		if err != nil {
			return fmt.Errorf("load decision card %s for supersession: %w", activation.CardID, err)
		}
		evt, err := workflowGateExitSupersededEvent(card, activation, *instance, runID, effect)
		if err != nil {
			return err
		}
		prepared.Commit.GateCards = append(prepared.Commit.GateCards, WorkflowGateCardMutation{
			Kind: WorkflowGateCardMutationSupersede, Card: card, EntityID: entityID.String(),
			ActivationID: activation.ActivationID, Reason: activation.SupersededReason, OccurredAt: now,
		})
		prepared.Commit.RequestCompletionCandidate = true
		prepared.Emissions = append(prepared.Emissions, runtimeengine.EmitIntent{Event: evt})
	}
	flowID, gatePlan, ok := workflowGatePlanForInstance(pc, *instance, nextStage)
	if ok {
		if pc.decisionCards == nil {
			return fmt.Errorf("decision card store is required before entering gated stage %s", nextStage)
		}
		if existing, found, err := gateruntime.Load(carrier.StateBuckets, flowID, gatePlan.Decision); err != nil {
			return err
		} else if !found || existing.Stage != nextStage || existing.Status != gateruntime.StatusOpen && existing.Status != gateruntime.StatusDecisionCommitted {
			bundleHash := workflowGateBundleHash(ctx, pc)
			if runID == "" || bundleHash == "" {
				return fmt.Errorf("run and bundle identity are required before entering gated stage %s", nextStage)
			}
			enteredAt := instance.EnteredStageAt.UTC()
			if enteredAt.IsZero() {
				enteredAt = now
			}
			frozenOutcomes, err := pc.resolvedWorkflowGateOutcomes(gatePlan)
			if err != nil {
				return err
			}
			graph, ok := semanticview.WorkflowStageTopology(pc.SemanticSource(), flowID)
			if !ok {
				return fmt.Errorf("gate requires compiled flow topology")
			}
			transitions := make(map[string]runtimecontracts.CompiledTransition, len(frozenOutcomes))
			for verdict, outcome := range frozenOutcomes {
				compiled, err := graph.AdmitTransition(runtimecontracts.WorkflowTransitionSite{DecisionID: gatePlan.Decision, Verdict: verdict}, nextStage, outcome.AdvancesTo)
				if err != nil {
					return err
				}
				transitions[verdict] = compiled
			}
			routesJSON, err := gateruntime.FreezeRoutes(frozenOutcomes, transitions)
			if err != nil {
				return fmt.Errorf("freeze gate %s continuation routes: %w", gatePlan.Decision, err)
			}
			activation, err := gateruntime.New(runID, route.InstancePath, entityID.String(), flowID, nextStage, gatePlan.Decision, bundleHash, routesJSON, sourceEvent, enteredAt)
			if err != nil {
				return err
			}
			if err := gateruntime.Store(carrier.StateBuckets, activation); err != nil {
				return err
			}
			card, err := pc.buildWorkflowDecisionCard(ctx, runID, route, entityID, *instance, activation, gatePlan, frozenOutcomes)
			if err != nil {
				return err
			}
			prepared.Commit.GateCards = append(prepared.Commit.GateCards, WorkflowGateCardMutation{Kind: WorkflowGateCardMutationCreate, Card: card, EntityID: entityID.String()})
		}
	}
	instance.StateBuckets = carrier.PersistedStateBuckets()
	return nil
}

func (pc *PipelineCoordinator) finalizeWorkflowLifecycleMutation(ctx context.Context, committed CommittedWorkflowLifecycleMutation) error {
	if err := committed.Validate(); err != nil {
		return err
	}
	if len(committed.QueuedDirectiveCancellations) > 0 && !committed.Committed {
		return fmt.Errorf("queued directive cancellation requires an acknowledged lifecycle commit")
	}
	if len(committed.Wakeups)+len(committed.Cancellations)+len(committed.GenericScheduleActivations)+len(committed.GenericScheduleCancellations)+len(committed.TurnCancellations)+len(committed.QueuedCancellations) == 0 {
		return nil
	}
	if pc == nil {
		return fmt.Errorf("committed workflow lifecycle evidence requires the pipeline coordinator")
	}
	var result error
	if len(committed.QueuedCancellations) > 0 {
		if !committed.Committed {
			return fmt.Errorf("queued cancellation requires an acknowledged lifecycle commit")
		}
		result = errors.Join(result, pc.dispatchCommittedQueuedCancellations(ctx, committed.QueuedCancellations))
	}
	if len(committed.TurnCancellations) > 0 {
		if !committed.Committed {
			return fmt.Errorf("turn cancellation requires an acknowledged lifecycle commit")
		}
		result = errors.Join(result, pc.dispatchCommittedTurnCancellations(ctx, committed.TurnCancellations))
	}
	if len(committed.GenericScheduleActivations)+len(committed.GenericScheduleCancellations) > 0 && pc.genericSchedules == nil {
		result = errors.Join(result, fmt.Errorf("committed generic schedule evidence requires the lifecycle owner"))
	} else {
		for _, activation := range append(append([]runtimegenericschedule.Activation(nil), committed.GenericScheduleCancellations...), committed.GenericScheduleActivations...) {
			result = errors.Join(result, pc.reconcileCommittedGenericSchedule(ctx, activation.ID))
		}
	}
	if pc.workflowTimers != nil && pc.timerScheduler != nil {
		for _, ref := range committed.Cancellations {
			result = errors.Join(result, pc.reconcileCommittedWorkflowTimer(ctx, ref))
		}
		for _, ref := range committed.Wakeups {
			result = errors.Join(result, pc.reconcileCommittedWorkflowTimer(ctx, ref))
		}
	} else if len(committed.Wakeups)+len(committed.Cancellations) > 0 && pc.timerScheduler != nil {
		result = errors.Join(result, fmt.Errorf("committed workflow timer evidence requires the lifecycle owner"))
	}
	return result
}

func (pc *PipelineCoordinator) reconcileCommittedGenericSchedule(ctx context.Context, activationID string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("reconcile committed generic schedule %s panic: %v", activationID, recovered))
		}
	}()
	_, err = pc.genericSchedules.ReconcileWakeupWithRecovery(ctx, activationID)
	return err
}

func (pc *PipelineCoordinator) reconcileCommittedWorkflowTimer(ctx context.Context, ref timeridentity.WorkflowTimerActivationRef) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("reconcile committed workflow timer panic: %v", recovered))
		}
	}()
	return pc.workflowTimers.queueWakeupReconcile(ctx, ref)
}
