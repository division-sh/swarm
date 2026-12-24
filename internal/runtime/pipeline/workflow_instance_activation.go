package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/google/uuid"
)

// FlowConstructionInput is immutable construction provenance, not attachment
// progress or permission for a handler to create missing state.
type FlowConstructionInput struct {
	EventID string `json:"event_id"`
	Input   string `json:"input"`
}

func (i FlowConstructionInput) Validate() error {
	if i.EventID == "" && i.Input == "" {
		return nil // No-argument startup construction has no creating delivery.
	}
	id, err := uuid.Parse(i.EventID)
	if err != nil || id.String() != i.EventID || i.Input != strings.TrimSpace(i.Input) {
		return fmt.Errorf("flow construction requires exact creating event and local input")
	}
	return nil
}

type FlowInstanceActivationRequest struct {
	Context           events.DeliveryContext
	ContractBundle    semanticview.Source
	Instance          runtimeflowidentity.Instance
	InitialState      string
	ConstructorInput  string
	ResolvedKey       any
	PayloadProjection events.DeliveryPayloadProjection
	Bookkeeping       map[string]any
	TriggerEvent      events.Event
	OccurredAt        time.Time
	ScenarioSeed      *ScenarioSetupEntityRequest
	Restart           *FlowInstanceRestart
}

func (r FlowInstanceActivationRequest) ConstructorPayload() (map[string]any, error) {
	if r.ConstructorInput == "" {
		if !r.PayloadProjection.Empty() {
			return nil, fmt.Errorf("keyless construction cannot accept a payload projection")
		}
		return nil, nil
	}
	_, err := events.NewDeliveryEvent(r.TriggerEvent, events.DeliveryRoute{PayloadProjection: r.PayloadProjection})
	if err != nil {
		return nil, err
	}
	if !r.PayloadProjection.Empty() {
		if r.ContractBundle == nil {
			return nil, fmt.Errorf("constructor projection requires its admitted field contract")
		}
		schema, found := r.ContractBundle.FlowSchemaByID(r.Instance.TemplateID)
		contract, declared := entityruntime.ResolveForFlow(r.ContractBundle, r.Instance.TemplateID)
		fields := r.PayloadProjection.Fields()
		if !found || !declared || schema.Instance.Empty() || len(fields) != 1 {
			return nil, fmt.Errorf("constructor projection must contain only its resolved instance key")
		}
		key := schema.Instance.Path()
		stamped, present := fields[key]
		value, valueErr := entityruntime.NormalizeFieldValue(contract, key, stamped)
		resolved, resolvedErr := entityruntime.NormalizeFieldValue(contract, key, r.ResolvedKey)
		if !present || r.ResolvedKey == nil || valueErr != nil || resolvedErr != nil || !reflect.DeepEqual(value, resolved) {
			return nil, fmt.Errorf("constructor projection key %s contradicts its resolved typed key", key)
		}
	}
	var payload map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(r.TriggerEvent.Payload(), &payload); err != nil {
		return nil, err
	}
	return payload, nil
}

// FlowInstanceActivationPlan is the exact durable command derived from one
// admitted activation request. It contains semantic facts only: selected-store
// adapters own persistence and return post-commit evidence separately.
type FlowInstanceActivationPlan struct {
	Instance            WorkflowInstance
	Identity            runtimeflowidentity.Instance
	Readiness           DynamicFlowRuntimeReadinessPlan
	Lifecycle           WorkflowLifecycleMutationPlan
	CreatingInput       FlowConstructionInput
	Children            []FlowInstanceActivationPlan
	ActivationVariables map[string]string
	OccurredAt          time.Time
	Restart             *FlowInstanceRestart
}

// CommittedFlowInstanceActivation is exact selected-store evidence that the
// planned activation is durable. Process-local topology and readiness may be
// published only after this value is returned.
type CommittedFlowInstanceActivation struct {
	Plan                    FlowInstanceActivationPlan
	Created                 bool
	StartedOver             bool
	RestartedAgents         []InstanceRestartedAgent
	Lifecycle               CommittedWorkflowLifecycleMutation
	ReadinessAttemptOrdinal uint64
	Children                []CommittedFlowInstanceActivation
	// Acknowledged is set only after the selected-store commit is acknowledged.
	Acknowledged bool
}

type InstanceRestartedAgent struct {
	Token        effects.LifecycleToken
	TransitionID string
}

func (a CommittedFlowInstanceActivation) ChannelCardsChanged() bool {
	if a.Lifecycle.ChannelCardsChanged {
		return true
	}
	for _, child := range a.Children {
		if child.ChannelCardsChanged() {
			return true
		}
	}
	return false
}

func ChannelCardsChanged(activations []CommittedFlowInstanceActivation) bool {
	for _, activation := range activations {
		if activation.ChannelCardsChanged() {
			return true
		}
	}
	return false
}

// WithCommitAcknowledgment promotes the complete construction tree only after
// its enclosing selected-store transaction has acknowledged the commit.
func (a CommittedFlowInstanceActivation) WithCommitAcknowledgment() CommittedFlowInstanceActivation {
	a.Acknowledged = true
	children := make([]CommittedFlowInstanceActivation, len(a.Children))
	for index, child := range a.Children {
		children[index] = child.WithCommitAcknowledgment()
	}
	a.Children = children
	return a
}

func (a CommittedFlowInstanceActivation) Validate() error {
	if err := a.Plan.Validate(); err != nil {
		return err
	}
	if a.ReadinessAttemptOrdinal == 0 {
		return fmt.Errorf("committed flow instance activation requires an exact attachment attempt")
	}
	if err := a.Lifecycle.Validate(); err != nil {
		return fmt.Errorf("committed flow instance activation lifecycle: %w", err)
	}
	if a.Created && a.StartedOver || a.StartedOver && a.Plan.Restart == nil {
		return fmt.Errorf("committed instance restart cannot be a physical construction")
	}
	if len(a.RestartedAgents) != 0 && !a.StartedOver {
		return fmt.Errorf("only a committed instance restart can change actor generations")
	}
	if err := a.validateRestartedAgents(); err != nil {
		return err
	}
	if !a.Created && !a.StartedOver && !emptyCommittedWorkflowLifecycleMutation(a.Lifecycle) {
		return fmt.Errorf("replayed flow instance activation cannot carry new lifecycle evidence")
	}
	if len(a.Children) != len(a.Plan.Children) {
		return fmt.Errorf("committed construction omitted descendant evidence")
	}
	for index, child := range a.Children {
		if child.Plan.Identity != a.Plan.Children[index].Identity || (!a.Created && child.Created) {
			return fmt.Errorf("committed construction changed descendant identity or repeated construction")
		}
		if err := child.Validate(); err != nil {
			return fmt.Errorf("committed construction descendant %d: %w", index, err)
		}
	}
	return nil
}

func (a CommittedFlowInstanceActivation) validateRestartedAgents() error {
	for index, restarted := range a.RestartedAgents {
		identity := restarted.Token.Identity
		if !restarted.Token.Valid() {
			return fmt.Errorf("instance restart requires its committed actor token")
		}
		if _, err := uuid.Parse(restarted.TransitionID); err != nil {
			return fmt.Errorf("instance restart requires its exact actor transition")
		}
		if err := identity.Validate(); err != nil || identity.RunID != a.Plan.Readiness.RunID {
			return fmt.Errorf("instance restart requires exact acquired actor identities")
		}
		path := identity.Route.InstancePath
		if identity.Route.Presence == agentidentity.RouteRoot {
			path = identity.RunID
		}
		if path != a.Plan.Identity.InstancePath {
			return fmt.Errorf("instance restart actor belongs to another instance")
		}
		for _, previous := range a.RestartedAgents[:index] {
			if identity == previous.Token.Identity {
				return fmt.Errorf("instance restart repeated an actor identity")
			}
		}
	}
	return nil
}

// ConstructionPlans returns the exact parent-first tree for route projection.
// Persistence commits this same tree; callers cannot infer missing descendants.
func (p FlowInstanceActivationPlan) ConstructionPlans() []FlowInstanceActivationPlan {
	plans := []FlowInstanceActivationPlan{p}
	for _, child := range p.Children {
		plans = append(plans, child.ConstructionPlans()...)
	}
	return plans
}

// FlowInstanceActivationRecord is the exact immutable persistence projection
// for one planned activation. Runtime derives semantic facts; selected-store
// adapters decide only how those facts are represented by their backend.
type FlowInstanceActivationRecord struct {
	State                    WorkflowEngineStateRecord
	Identity                 runtimeflowidentity.RunScopedFlowInstance
	EntityID                 string
	WorkflowName             string
	WorkflowVersion          string
	Mode                     string
	CurrentState             string
	EntityType               string
	Slug                     string
	Name                     string
	Fields                   json.RawMessage
	Bookkeeping              json.RawMessage
	Accumulator              json.RawMessage
	Config                   json.RawMessage
	InitialProjectionVersion int
	InitialMaterialization   json.RawMessage
	Readiness                json.RawMessage
	ReadinessPlanHash        string
	EnteredStageAt           time.Time
	CreatedAt                time.Time
}

func (r FlowInstanceActivationRecord) Validate() error {
	if err := r.State.Validate(); err != nil {
		return fmt.Errorf("flow instance activation state: %w", err)
	}
	if !r.State.Transition.CreatesState() && !r.State.Transition.RestartsState() {
		return fmt.Errorf("flow instance activation requires a creating or restarting state record")
	}
	r.Identity = r.Identity.Normalize()
	if err := r.Identity.Validate(); err != nil || strings.TrimSpace(r.EntityID) == "" {
		return fmt.Errorf("flow instance activation record requires exact run, route, and entity identity")
	}
	if r.State.Identity != r.Identity || r.State.EntityID != r.EntityID {
		return fmt.Errorf("flow instance activation state identity disagrees with activation record")
	}
	if strings.TrimSpace(r.WorkflowName) == "" || strings.TrimSpace(r.WorkflowVersion) == "" || strings.TrimSpace(r.CurrentState) == "" {
		return fmt.Errorf("flow instance activation record requires exact workflow and initial state")
	}
	if strings.TrimSpace(r.State.EntityType) != strings.TrimSpace(r.EntityType) {
		return fmt.Errorf("flow instance activation record requires one exact entity contract")
	}
	if r.InitialProjectionVersion != workflowInitialMaterializationProjectionVersion {
		return fmt.Errorf("flow instance activation record requires initial projection version %d", workflowInitialMaterializationProjectionVersion)
	}
	if r.Mode != "template" && r.Mode != "static" {
		return fmt.Errorf("flow instance activation record mode %q is unsupported", r.Mode)
	}
	for label, raw := range map[string]json.RawMessage{
		"fields": r.Fields, "bookkeeping": r.Bookkeeping, "accumulator": r.Accumulator,
		"config": r.Config, "initial materialization": r.InitialMaterialization,
		"readiness": r.Readiness,
	} {
		if len(raw) == 0 || !json.Valid(raw) {
			return fmt.Errorf("flow instance activation record %s must be valid JSON", label)
		}
	}
	if r.EnteredStageAt.IsZero() || r.CreatedAt.IsZero() {
		return fmt.Errorf("flow instance activation record requires exact persisted times")
	}
	if _, err := DecodeFlowReadinessPlan(r.Readiness, r.ReadinessPlanHash); err != nil {
		return fmt.Errorf("flow instance activation record readiness hash is invalid")
	}
	return nil
}

// PersistenceRecord closes the planner/store boundary without exposing a
// database handle, transaction, dialect, or callback to runtime code.
func (p FlowInstanceActivationPlan) PersistenceRecord() (FlowInstanceActivationRecord, error) {
	normalized, err := p.Normalized()
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	if err := normalized.Validate(); err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	instance, identity, ok, err := normalizeWorkflowInstanceForPersistence(normalized.Instance)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	if !ok || identity.StorageRef != normalized.Identity.InstancePath || identity.RowID() != normalized.Identity.EntityID {
		return FlowInstanceActivationRecord{}, fmt.Errorf("flow instance activation persistence identity disagrees with planned route")
	}
	projection, err := workflowInstancePersistedProjectionFromInstance(instance, identity.StorageRef)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	fields, err := canonicaljson.MarshalPreservingNumberKinds(projection.Fields)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	bookkeeping, err := canonicaljson.MarshalPreservingNumberKinds(projection.Bookkeeping)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	accumulator, err := canonicaljson.MarshalPreservingNumberKinds(projection.Accumulator)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	config, err := canonicaljson.MarshalPreservingNumberKinds(projection.ConfigPayload(instance.WorkflowVersion))
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	initial := workflowInitialMaterializationProjection{
		Version:         workflowInitialMaterializationProjectionVersion,
		RunID:           normalized.Readiness.RunID,
		EntityID:        identity.RowID(),
		FlowInstance:    identity.StorageRef,
		InstanceKey:     instance.InstanceKey,
		WorkflowName:    instance.WorkflowName,
		WorkflowVersion: instance.WorkflowVersion,
		InitialState:    instance.CurrentState,
		OccurredAt:      canonicalWorkflowInstancePersistedTime(normalized.OccurredAt),
		Persisted:       projection,
		Identity:        normalized.Identity,
		BundleHash:      normalized.Readiness.BundleHash,
		ExecutionMode:   normalized.Readiness.ExecutionMode,
		CreationEvent:   normalized.Readiness.CreationEvent,
		CreatingInput:   normalized.CreatingInput,
	}
	initialJSON, err := EncodeFlowConstructionReceipt(initial)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	readinessJSON, err := canonicaljson.MarshalPreservingNumberKinds(normalized.Readiness)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	readinessHash, err := normalized.Readiness.Hash()
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	flowOwner, err := runtimeflowidentity.NewRunScopedFlowInstance(normalized.Readiness.RunID, normalized.Identity.Route())
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	transition, expectedState, expectedRevision := WorkflowEngineStateTransitionCreateStateAndCompanion, "", int64(0)
	if normalized.Restart != nil {
		transition, expectedState, expectedRevision = WorkflowEngineStateTransitionRestartStateAndCompanion, normalized.Restart.FinalStage.ID(), normalized.Restart.Revision
	}
	state, err := workflowEngineStateRecord(flowOwner, instance, expectedState, expectedRevision, transition, normalized.OccurredAt)
	if err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	record := FlowInstanceActivationRecord{
		State: state, Identity: state.Identity, EntityID: identity.RowID(),
		WorkflowName: instance.WorkflowName, WorkflowVersion: instance.WorkflowVersion, Mode: workflowInstanceMode(instance),
		CurrentState: instance.CurrentState, EntityType: projection.Control.EntityType, Slug: projection.Control.Slug, Name: projection.Control.Name,
		Fields: fields, Bookkeeping: bookkeeping, Accumulator: accumulator, Config: config,
		InitialProjectionVersion: workflowInitialMaterializationProjectionVersion,
		InitialMaterialization:   initialJSON, Readiness: readinessJSON, ReadinessPlanHash: readinessHash,
		EnteredStageAt: canonicalWorkflowInstancePersistedTime(instance.EnteredStageAt),
		CreatedAt:      canonicalWorkflowInstancePersistedTime(instance.CreatedAt),
	}
	if err := record.Validate(); err != nil {
		return FlowInstanceActivationRecord{}, err
	}
	return record, nil
}

func (p FlowInstanceActivationPlan) Normalized() (FlowInstanceActivationPlan, error) {
	if p.Instance.Life == 0 {
		p.Instance.Life = 1
	}
	if p.Instance.Status == "" {
		p.Instance.Status = "active"
	}
	p.Instance.Fields = cloneMap(p.Instance.Fields)
	p.Instance.Bookkeeping = cloneMap(p.Instance.Bookkeeping)
	readiness, err := p.Readiness.Normalized()
	if err != nil {
		return FlowInstanceActivationPlan{}, fmt.Errorf("flow instance activation readiness: %w", err)
	}
	p.Readiness = readiness
	p.Identity = readiness.Identity
	p.Instance.RuntimeReadiness = &p.Readiness
	p.Instance.EntityType = strings.TrimSpace(p.Instance.EntityType)
	p.ActivationVariables = cloneStringMap(p.ActivationVariables)
	p.OccurredAt = p.OccurredAt.UTC()
	children := make([]FlowInstanceActivationPlan, len(p.Children))
	for index, child := range p.Children {
		children[index], err = child.Normalized()
		if err != nil {
			return FlowInstanceActivationPlan{}, fmt.Errorf("construction descendant %d: %w", index, err)
		}
	}
	p.Children = children
	return p, nil
}

func (p FlowInstanceActivationPlan) Validate() error {
	if err := p.CreatingInput.Validate(); err != nil {
		return err
	}
	var err error
	p, err = p.Normalized()
	if err != nil {
		return err
	}
	if err := p.validateLifeConstruction(); err != nil {
		return err
	}
	if !p.Identity.Route().Valid() || p.Instance.StorageRef == "" || p.Instance.InstanceID == "" {
		return fmt.Errorf("flow instance activation plan requires exact instance identity")
	}
	if p.Instance.EntityType == "" && len(p.Instance.Fields) != 0 {
		return fmt.Errorf("fieldless flow instance activation cannot carry entity fields")
	}
	if p.Instance.StorageRef != p.Identity.InstancePath || p.Instance.InstanceID != p.Identity.InstanceID {
		return fmt.Errorf("flow instance activation plan identity does not match workflow instance")
	}
	if p.OccurredAt.IsZero() {
		return fmt.Errorf("flow instance activation plan requires exact occurrence time")
	}
	if err := p.Lifecycle.Validate(p.Readiness.RunID, p.Identity.Route(), p.Identity.EntityID); err != nil {
		return fmt.Errorf("flow instance activation lifecycle: %w", err)
	}
	if p.Lifecycle.RequestCompletionCandidate {
		return fmt.Errorf("flow instance activation cannot request run completion")
	}
	return p.validateConstructionChildren()
}

func (p FlowInstanceActivationPlan) validateLifeConstruction() error {
	if p.Restart != nil {
		if err := p.Restart.Validate(p.Instance); err != nil {
			return err
		}
		if err := p.Restart.ProcessBinding.Validate(); err != nil {
			return fmt.Errorf("instance restart process owner: %w", err)
		}
		if err := p.Restart.DiagnosticOrigin.Validate(); err != nil {
			return err
		}
		if len(p.Children) != 0 {
			return fmt.Errorf("instance restart cannot reconstruct existing descendants")
		}
	} else if p.Instance.Life != 1 {
		return fmt.Errorf("ordinary construction requires first life")
	}
	return nil
}

func (p FlowInstanceActivationPlan) validateConstructionChildren() error {
	seen := map[string]bool{p.Identity.InstancePath: true}
	for index, child := range p.Children {
		localScope := strings.TrimPrefix(child.Identity.ScopeKey, p.Identity.ScopeKey+"/")
		parentPath := p.Identity.InstancePath + "/"
		immediateScope := strings.HasPrefix(child.Identity.ScopeKey, p.Identity.ScopeKey+"/")
		// The run root owns a UUID coordinate, while its immediate children
		// keep their authored scope and optional local discriminator.
		if p.Identity.TemplateID == "." && p.Identity.ScopeKey == "." && p.Identity.InstancePath == p.Readiness.RunID &&
			p.Identity.InstanceID == p.Readiness.RunID && p.Identity.EntityID == runtimeflowidentity.EntityID(p.Readiness.RunID) {
			localScope, parentPath, immediateScope = child.Identity.ScopeKey, "", true
		}
		mode := workflowInstanceMode(child.Instance)
		expectedPath := parentPath + localScope
		expectedID := localScope
		if mode == "template" {
			expectedPath += "/" + child.Identity.InstanceID
			expectedID = child.Identity.InstanceID
		}
		withinParent := immediateScope && localScope != "" && localScope != "." && !strings.Contains(localScope, "/") &&
			expectedID != "" && !strings.Contains(expectedID, "/") && child.Identity.InstanceID == expectedID &&
			child.Identity.InstancePath == expectedPath && ValidateCapturedConstructionModeKey(mode, child.Instance.InstanceKey) == nil
		if child.Identity.ParentRoute != (runtimeflowidentity.ParentRoute{FlowID: p.Identity.TemplateID, FlowInstance: p.Identity.InstancePath, EntityID: p.Identity.EntityID}) ||
			child.Instance.ParentEntityID != p.Identity.EntityID || child.Readiness.RunID != p.Readiness.RunID ||
			child.Readiness.BundleHash != p.Readiness.BundleHash || child.Readiness.WorkflowVersion != p.Readiness.WorkflowVersion || child.Readiness.ExecutionMode != p.Readiness.ExecutionMode ||
			!child.OccurredAt.Equal(p.OccurredAt) || child.CreatingInput.EventID != p.CreatingInput.EventID || !withinParent {
			return fmt.Errorf("construction descendant %d disagrees with its exact parent/source/occurrence", index)
		}
		if err := child.Validate(); err != nil {
			return fmt.Errorf("construction descendant %d: %w", index, err)
		}
		for _, descendant := range child.ConstructionPlans() {
			if seen[descendant.Identity.InstancePath] {
				return fmt.Errorf("construction repeats descendant %s", descendant.Identity.InstancePath)
			}
			seen[descendant.Identity.InstancePath] = true
		}
	}
	return nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

type FlowInstanceActivator func(context.Context, FlowInstanceActivationRequest) error

type FlowInstanceActivationPlanner interface {
	PrepareFlowInstanceActivation(context.Context, FlowInstanceActivationRequest) (FlowInstanceActivationPlan, error)
}

// FlowInstanceActivationConflict preserves an occupied immutable constructor
// as a hard error. Only a rolled-back select-or-create plan may reconcile this
// coordinate through the durable receipt owner.
type FlowInstanceActivationConflict struct {
	Owner runtimeflowidentity.RunScopedFlowInstance
	Cause error
}

func (e *FlowInstanceActivationConflict) Error() string { return e.Cause.Error() }
func (e *FlowInstanceActivationConflict) Unwrap() error { return e.Cause }

// IsolatedFlowInstanceActivationConflict refuses independent errors joined
// either by the transaction owner or by a later operation-boundary wrapper.
func IsolatedFlowInstanceActivationConflict(err error) (runtimeflowidentity.RunScopedFlowInstance, bool) {
	for err != nil {
		if conflict, ok := err.(*FlowInstanceActivationConflict); ok {
			return conflict.Owner, conflict.Owner.Validate() == nil
		}
		switch wrapped := err.(type) {
		case interface{ Unwrap() []error }:
			children := wrapped.Unwrap()
			if len(children) != 1 {
				return runtimeflowidentity.RunScopedFlowInstance{}, false
			}
			err = children[0]
		case interface{ Unwrap() error }:
			err = wrapped.Unwrap()
		default:
			return runtimeflowidentity.RunScopedFlowInstance{}, false
		}
	}
	return runtimeflowidentity.RunScopedFlowInstance{}, false
}

// RolledBackFlowConstruction is the selected store's evidence that a mutation
// ended in a constructor conflict before COMMIT admission, with no independent
// transaction or cleanup failure. A missing acknowledgment alone never yields it.
func RolledBackFlowConstruction(beforeCommitAdmission bool, err error) *runtimeflowidentity.RunScopedFlowInstance {
	if !beforeCommitAdmission {
		return nil
	}
	if owner, isolated := IsolatedFlowInstanceActivationConflict(err); isolated {
		return &owner
	}
	return nil
}

// ErrConstructionNotReusable reports a receiver whose declared resolution
// refuses an existing instance; the original constructor conflict stands.
var ErrConstructionNotReusable = errors.New("rolled-back construction is not select-or-create")

// ConstructionElections bounds one publication to a single fresh plan for each
// receiver that another publication constructed first. The caller has released
// the failed plan and joined that cleanup into err, so a cleanup failure, an
// uncertain COMMIT or a second loss of the same receiver ends in the error.
type ConstructionElections struct{ elected map[string]struct{} }

func (e *ConstructionElections) Next(rolledBack *runtimeflowidentity.RunScopedFlowInstance, err error, reconcile func(runtimeflowidentity.RunScopedFlowInstance) error) (bool, error) {
	if !ConfirmsRolledBackFlowConstruction(rolledBack, err) {
		return false, err
	}
	key := rolledBack.Key()
	if _, repeated := e.elected[key]; repeated {
		return false, errors.Join(err, errors.New("constructor reconciliation made no durable progress"))
	}
	if reconcileErr := reconcile(*rolledBack); reconcileErr == ErrConstructionNotReusable {
		return false, err
	} else if reconcileErr != nil {
		return false, errors.Join(err, reconcileErr)
	}
	if e.elected == nil {
		e.elected = make(map[string]struct{})
	}
	e.elected[key] = struct{}{}
	return true, nil
}

// ConfirmsRolledBackFlowConstruction rechecks that evidence against the error
// which reached the operation boundary, after its own cleanup joined.
func ConfirmsRolledBackFlowConstruction(rolledBack *runtimeflowidentity.RunScopedFlowInstance, err error) bool {
	if rolledBack == nil {
		return false
	}
	owner, isolated := IsolatedFlowInstanceActivationConflict(err)
	return isolated && owner == *rolledBack
}

// CommittedFlowInstanceActivationFinalizer consumes only durable activation
// evidence. It owns process-local topology installation and readiness retry;
// persistence remains entirely inside the selected-store operation.
type CommittedFlowInstanceActivationFinalizer interface {
	FinalizeCommittedFlowInstanceActivation(context.Context, CommittedFlowInstanceActivation) error
}

type CommittedFlowInstanceActivationFinalizerFunc func(context.Context, CommittedFlowInstanceActivation) error

func (fn CommittedFlowInstanceActivationFinalizerFunc) FinalizeCommittedFlowInstanceActivation(ctx context.Context, committed CommittedFlowInstanceActivation) error {
	if fn == nil {
		return fmt.Errorf("committed flow instance activation finalizer is required")
	}
	return fn(ctx, committed)
}

type FlowInstanceActivationPlannerFunc func(context.Context, FlowInstanceActivationRequest) (FlowInstanceActivationPlan, error)

func (fn FlowInstanceActivationPlannerFunc) PrepareFlowInstanceActivation(ctx context.Context, req FlowInstanceActivationRequest) (FlowInstanceActivationPlan, error) {
	if fn == nil {
		return FlowInstanceActivationPlan{}, fmt.Errorf("flow instance activation planner is required")
	}
	return fn(ctx, req)
}

type FlowInstanceDeactivationRequest struct {
	ContractBundle semanticview.Source
	Instance       runtimeflowidentity.Instance
	FinalState     string
}

// PreparedFlowInstanceDeactivation owns completion before a terminal mutation.
// Commit consumes selected-store commit evidence at the caller; Abort releases
// the unused reservation on rollback. Neither operation admits another task.
type PreparedFlowInstanceDeactivation interface {
	Commit() error
	Abort() error
}

func DeriveFlowInstancePath(source semanticview.Source, templateID, instanceID string) string {
	return runtimeflowidentity.InstancePath(source, templateID, instanceID)
}

func (pc *PipelineCoordinator) handlerEmitEnvelope(ctx context.Context, triggerCtx workflowTriggerContext, eventType string) map[string]any {
	payload := parsePayloadMap(triggerCtx.Event.Payload())
	out := map[string]any{}
	entityID := resolveEmittedEntityID(
		pc.SemanticSource(),
		pipelineFlowScope(ctx),
		eventType,
		triggerCtx.State,
		triggerCtx.Event,
		triggerCtx.State.EntityID,
		workflowEventEntityIDWithPayload(triggerCtx.Event, payload),
	)
	if entityID != "" {
		out["entity_id"] = entityID
	}
	if strings.TrimSpace(eventType) != "" {
		out["trigger_event_type"] = strings.TrimSpace(string(triggerCtx.Event.Type()))
	}
	if state := strings.TrimSpace(string(triggerCtx.State.Stage)); state != "" {
		out["current_state"] = state
	}
	return out
}
