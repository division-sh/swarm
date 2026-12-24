package pipeline

import (
	"context"
	"fmt"
	"math"

	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

// Selection contains an admitted receiver, a pure R5.1 construction plan, or
// unavailable occupancy. None is authority to commit or attach that receiver.
type FlowInstanceSelection struct {
	Observation FlowInstanceObservation
	Activation  *FlowInstanceActivationPlan
	Proposed    *FlowInstanceActivationPlan
	unavailable flowidentity.RunScopedFlowInstance
}

// UnavailableReceiver reports admitted occupancy, not execution authority.
// Reader errors cannot produce this selection-owned diagnostic coordinate.
func (s FlowInstanceSelection) UnavailableReceiver() (flowidentity.RunScopedFlowInstance, bool) {
	return s.unavailable, s.unavailable.RunID != ""
}

func (s FlowInstanceSelection) Identity() flowidentity.Instance {
	if s.Activation != nil {
		return s.Activation.Identity
	}
	if s.Proposed != nil {
		return s.Proposed.Identity
	}
	return s.Observation.Identity()
}

type FlowInstanceSelectionRequest struct {
	Lookup            FlowInstanceLookupRequest
	Mode              contracts.FlowInputResolutionMode
	MissingInstanceID string
	Constructor       FlowInstanceActivationRequest
	Prepared          []FlowInstanceActivationPlan
	RunProposal       FlowInstanceRunProposal
}

// PrepareFlowInstanceSelection is the shared R5.1 select/create boundary.
// A stored identity is never reconstructed from fields or a creation hash.
func PrepareFlowInstanceSelection(ctx context.Context, reader FlowInstanceIndexReader, planner FlowInstanceActivationPlanner, request FlowInstanceSelectionRequest) (FlowInstanceSelection, error) {
	if err := ctx.Err(); err != nil {
		return FlowInstanceSelection{}, err
	}
	if reader == nil || !request.Lookup.Valid() || !request.Lookup.DeclaredSelection() {
		return FlowInstanceSelection{}, fmt.Errorf("flow selection requires its admitted declared lookup and index owner")
	}
	switch request.Mode {
	case contracts.FlowInputResolutionModeCreate, contracts.FlowInputResolutionModeSelect, contracts.FlowInputResolutionModeSelectOrCreate:
	default:
		return FlowInstanceSelection{}, fmt.Errorf("flow selection requires an ordinary resolution mode")
	}
	proposed, parentPrepared, err := selectPreparedFlowInstance(request)
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	if request.RunProposal.Present() {
		if err := request.RunProposal.Validate(request.Lookup.RunID(), request.Lookup.SourceFact()); err != nil {
			return FlowInstanceSelection{}, err
		}
		if request.Lookup.ParentIdentity() != (flowidentity.Instance{}) && !parentPrepared {
			return FlowInstanceSelection{}, fmt.Errorf("proposed run receiver requires its prepared construction parent")
		}
	}
	if proposed != nil {
		if request.Mode == contracts.FlowInputResolutionModeCreate {
			owner, err := flowidentity.NewRunScopedFlowInstance(request.Lookup.RunID(), proposed.Identity.Route())
			if err != nil {
				return FlowInstanceSelection{}, err
			}
			return FlowInstanceSelection{}, flowInstanceOccupiedConflict(owner)
		}
		return FlowInstanceSelection{Proposed: proposed}, nil
	}
	if request.RunProposal.Present() {
		if request.Mode == contracts.FlowInputResolutionModeSelect {
			return FlowInstanceSelection{}, &WorkflowInstanceLookupMiss{RequestedKey: request.Lookup.FlowID()}
		}
		return prepareMissingFlowInstance(ctx, planner, request)
	}
	observation, found, err := readFlowInstanceSelection(ctx, reader, request.Lookup, parentPrepared)
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	if !found && observation.Valid() {
		return FlowInstanceSelection{}, fmt.Errorf("instance index returned an observation as absence")
	}
	if found {
		return selectObservedFlowInstance(ctx, planner, request, observation)
	}
	if request.Mode == contracts.FlowInputResolutionModeSelect {
		return FlowInstanceSelection{}, &WorkflowInstanceLookupMiss{RequestedKey: request.Lookup.FlowID()}
	}
	return prepareMissingFlowInstance(ctx, planner, request)
}

func selectObservedFlowInstance(ctx context.Context, planner FlowInstanceActivationPlanner, request FlowInstanceSelectionRequest, observation FlowInstanceObservation) (FlowInstanceSelection, error) {
	if err := observation.ValidateSelection(request.Lookup); err != nil {
		return FlowInstanceSelection{}, err
	}
	instance, err := observation.WorkflowInstance()
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	if request.Mode != contracts.FlowInputResolutionModeSelect && instance.StageDefined && instance.Status == "active" && instance.TerminatedAt.IsZero() {
		topology, found := semanticview.WorkflowStageTopology(request.Lookup.Source(), instance.WorkflowName)
		if !found {
			return FlowInstanceSelection{}, fmt.Errorf("existing receiver requires its compiled stage topology")
		}
		stage, err := topology.ResolveStoredStage(instance.CurrentState)
		if err != nil {
			return FlowInstanceSelection{}, err
		}
		if stage.IsFinal() {
			return prepareRestartedFlowInstance(ctx, planner, request, observation, instance, stage)
		}
	}
	if request.Mode == contracts.FlowInputResolutionModeCreate {
		return FlowInstanceSelection{}, flowInstanceOccupiedConflict(observation.Owner())
	}
	stage := ""
	if instance.StageDefined {
		stage = instance.CurrentState
	}
	if err := NewDeliveryTargetAvailability(stage, instance.Status, !instance.TerminatedAt.IsZero()).Validate(request.Lookup.Source(), request.Lookup.FlowID()); err != nil {
		if refusal, ok := err.(*NoHandlerError); ok {
			refusal.FlowInstance = instance.StorageRef
		}
		switch err.(type) {
		case *NoHandlerError, *TerminatedReceiverError:
			return FlowInstanceSelection{unavailable: observation.Owner()}, err
		}
		return FlowInstanceSelection{}, err
	}
	return FlowInstanceSelection{Observation: observation}, nil
}

func prepareRestartedFlowInstance(ctx context.Context, planner FlowInstanceActivationPlanner, request FlowInstanceSelectionRequest, observation FlowInstanceObservation, instance WorkflowInstance, stage contracts.StoredStageRef) (FlowInstanceSelection, error) {
	if planner == nil || instance.Life <= 0 || instance.Life == math.MaxInt64 {
		return FlowInstanceSelection{}, fmt.Errorf("finished receiver requires its constructor and incrementable life")
	}
	constructor := request.Constructor
	constructor.Instance = observation.Identity()
	constructor.Restart = &FlowInstanceRestart{Life: instance.Life, Revision: instance.Revision, FinalStage: stage}
	plan, err := planner.PrepareFlowInstanceActivation(ctx, constructor)
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	if plan.Identity != observation.Identity() || plan.Restart == nil ||
		plan.Restart.Life != constructor.Restart.Life || plan.Restart.Revision != constructor.Restart.Revision ||
		plan.Restart.FinalStage != constructor.Restart.FinalStage || plan.Instance.Life != instance.Life+1 {
		return FlowInstanceSelection{}, fmt.Errorf("instance restart changed its observed identity or prepared life")
	}
	readiness, present := observation.Readiness()
	if !present {
		return FlowInstanceSelection{}, fmt.Errorf("instance restart requires its original attachment owner")
	}
	// Restart is another life of this physical instance, not another birth or
	// another construction of its existing descendants. The stored version names
	// the files of that birth; the new life itself runs with the run's files.
	plan.Instance.CreatedAt = instance.CreatedAt
	plan.Instance.WorkflowVersion = instance.WorkflowVersion
	plan.Instance.TemplateVersion = instance.TemplateVersion
	plan.Instance.Status = instance.Status
	plan.Instance.TransitionHistory = append([]WorkflowTransitionRecord(nil), instance.TransitionHistory...)
	plan.Readiness, plan.Children = readiness.Plan, nil
	if err := plan.Validate(); err != nil {
		return FlowInstanceSelection{}, err
	}
	return FlowInstanceSelection{Activation: &plan}, nil
}

func selectPreparedFlowInstance(request FlowInstanceSelectionRequest) (*FlowInstanceActivationPlan, bool, error) {
	var selected *FlowInstanceActivationPlan
	parentPrepared := false
	for _, tree := range request.Prepared {
		for _, plan := range tree.ConstructionPlans() {
			if err := plan.Validate(); err != nil {
				return nil, false, err
			}
			if plan.Readiness.RunID != request.Lookup.RunID() || plan.Readiness.BundleHash != request.Lookup.SourceFact().BundleHash() {
				return nil, false, fmt.Errorf("prepared tree contradicts the selected source or run")
			}
			parentPrepared = parentPrepared || plan.Identity == request.Lookup.ParentIdentity()
			if plan.Identity.TemplateID != request.Lookup.FlowID() || plan.Instance.ParentFlowInstance != request.Lookup.ParentInstance() || plan.Instance.InstanceKey != request.Lookup.InstanceKey() {
				continue
			}
			if err := validateObservedInstanceSelection(request.Lookup, plan.Identity, plan.Instance); err != nil {
				return nil, false, err
			}
			if selected != nil {
				return nil, false, fmt.Errorf("prepared tree has ambiguous receiver occupancy")
			}
			copy := plan
			selected = &copy
		}
	}
	return selected, parentPrepared, nil
}

func readFlowInstanceSelection(ctx context.Context, reader FlowInstanceIndexReader, lookup FlowInstanceLookupRequest, parentPrepared bool) (FlowInstanceObservation, bool, error) {
	if !parentPrepared {
		return reader.LookupFlowInstance(ctx, lookup)
	}
	// A prospective parent is not persisted permission. Admit the bounded native
	// declaration inventory before declaring its dependent receiver absent.
	scope, err := NewFlowInstanceLookupScope(lookup.Source(), lookup.SourceFact(), lookup.RunID(), []string{lookup.FlowID()}, nil)
	if err != nil {
		return FlowInstanceObservation{}, false, err
	}
	observations, err := reader.ListFlowInstances(ctx, scope)
	if err != nil {
		return FlowInstanceObservation{}, false, err
	}
	var selected FlowInstanceObservation
	for _, observation := range observations {
		if observation.Identity().ParentRoute.FlowInstance != lookup.ParentInstance() || observation.InstanceKey() != lookup.InstanceKey() {
			continue
		}
		if err := observation.ValidateSelection(lookup); err != nil {
			return FlowInstanceObservation{}, false, err
		}
		if selected.Valid() {
			return FlowInstanceObservation{}, false, &FlowInstanceConstructionCorruption{RunID: lookup.RunID(), FlowID: lookup.FlowID(), Cause: fmt.Errorf("selector has ambiguous stored receivers")}
		}
		selected = observation
	}
	if !selected.Valid() {
		return FlowInstanceObservation{}, false, nil
	}
	exact, err := NewExactFlowInstanceLookup(lookup.Source(), lookup.SourceFact(), selected.Owner())
	if err != nil {
		return FlowInstanceObservation{}, false, err
	}
	current, found, err := reader.LookupFlowInstance(ctx, exact)
	if err != nil {
		return FlowInstanceObservation{}, false, err
	}
	if !found || current.Identity() != selected.Identity() {
		return FlowInstanceObservation{}, false, &FlowInstanceConstructionCorruption{
			RunID: lookup.RunID(), FlowID: lookup.FlowID(), InstancePath: exact.ExactPath(),
			Cause: fmt.Errorf("inventory receiver lacks its exact stored identity"),
		}
	}
	if err := current.ValidateSelection(lookup); err != nil {
		return FlowInstanceObservation{}, false, err
	}
	return current, true, nil
}

func prepareMissingFlowInstance(ctx context.Context, planner FlowInstanceActivationPlanner, request FlowInstanceSelectionRequest) (FlowInstanceSelection, error) {
	if planner == nil || request.Constructor.Instance != (flowidentity.Instance{}) {
		return FlowInstanceSelection{}, fmt.Errorf("missing receiver requires R5.1 preparation, not a preselected creation identity")
	}
	lookup := request.Lookup
	constructor := request.Constructor
	if err := validateFlowInstanceLookupSource(constructor.ContractBundle, lookup.SourceFact(), lookup.RunID()); err != nil {
		return FlowInstanceSelection{}, err
	}
	if constructor.ContractBundle.WorkflowVersion() != lookup.Source().WorkflowVersion() {
		return FlowInstanceSelection{}, fmt.Errorf("constructor source contradicts the selected workflow version")
	}
	var err error
	if lookup.ParentIdentity() == (flowidentity.Instance{}) {
		constructor.Instance = flowidentity.Stored(lookup.Source(), lookup.FlowID(), lookup.RunID(), lookup.RunID(), lookup.RunID(), "")
	} else if flow, _ := lookup.Source().FlowSchemaByID(lookup.FlowID()); flow.Instance.Empty() {
		constructor.Instance, err = flowidentity.KeylessChild(lookup.Source(), lookup.ParentIdentity(), lookup.FlowID())
	} else {
		constructor.Instance, err = flowidentity.KeyedChild(lookup.Source(), lookup.ParentIdentity(), lookup.FlowID(), request.MissingInstanceID)
	}
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	plan, err := planner.PrepareFlowInstanceActivation(ctx, constructor)
	if err != nil {
		return FlowInstanceSelection{}, err
	}
	if err := plan.Validate(); err != nil {
		return FlowInstanceSelection{}, err
	}
	if err := validateObservedInstanceSelection(lookup, plan.Identity, plan.Instance); err != nil {
		return FlowInstanceSelection{}, err
	}
	if plan.Readiness.RunID != lookup.RunID() || plan.Readiness.BundleHash != lookup.SourceFact().BundleHash() {
		return FlowInstanceSelection{}, fmt.Errorf("prepared construction contradicts its selected source or run")
	}
	return FlowInstanceSelection{Activation: &plan}, nil
}

func flowInstanceOccupiedConflict(owner flowidentity.RunScopedFlowInstance) error {
	return &FlowInstanceActivationConflict{Owner: owner, Cause: failures.New(
		failures.ClassConflictingDuplicate, "flow_instance_already_exists", "flow-instance-selection", "prepare",
		map[string]any{"flow_instance": owner.Route.InstancePath},
	)}
}
