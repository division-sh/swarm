package runforkexecution

import (
	"context"
	"errors"

	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
)

// RequireNormalControl classifies the exact durable run, never loaded artifacts.
// It performs no mutation and cannot construct a selected execution context.
func (o SelectedContractExecutionOwner) RequireNormalControl(ctx context.Context, runID string, operation runfork.SelectedControl) error {
	if err := operation.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ports, err := o.require()
	if err != nil {
		return err
	}
	binding, exists, err := ports.fork.LoadRunForkSelectedContractBinding(ctx, runID)
	if err != nil {
		return err
	}
	if exists {
		if operation == runfork.ControlEventPublish {
			admitted, err := o.admitLiveSelectedPublication(ctx, runID, binding)
			if err != nil || admitted {
				return err
			}
		}
		ordinary, availability, err := o.observeOrdinaryHandoff(ctx, runID, binding)
		if err != nil || ordinary {
			return err
		}
		err = runfork.RequireNormalControlForBinding(runID, operation, binding, true)
		var refused *runfork.SelectedForkControlUnsupported
		if (operation == runfork.ControlRunPause || operation.IsOrdinaryAgentOrReplayControl()) && errors.As(err, &refused) {
			refused.LiveOwed = availability.RunID == runID && availability.Status == runfork.RunForkLiveStatus &&
				availability.Available() && availability.RootReference == binding.TargetRootReference
		}
		return err
	}
	return runfork.RequireNormalControlForBinding(runID, operation, binding, exists)
}

// Publication can persist ordinary input before handoff; the native delivery
// claim still holds dispatch until the selected executor transfers ownership.
func (o SelectedContractExecutionOwner) admitLiveSelectedPublication(ctx context.Context, runID string, binding runfork.RunForkSelectedContractBinding) (bool, error) {
	var selected *runfork.SelectedForkControlUnsupported
	if err := runfork.RequireNormalControlForBinding(runID, runfork.ControlEventPublish, binding, true); !errors.As(err, &selected) {
		return false, err
	}
	available, err := o.ports.fork.LoadRunBundleAvailability(ctx, runID)
	return available.RunID == runID && available.Status == runfork.RunForkLiveStatus &&
		available.RootReference == binding.TargetRootReference && available.Available(), err
}

func (o SelectedContractExecutionOwner) ordinaryHandoff(ctx context.Context, runID string, binding runfork.RunForkSelectedContractBinding) (bool, error) {
	ordinary, _, err := o.observeOrdinaryHandoff(ctx, runID, binding)
	return ordinary, err
}

func (o SelectedContractExecutionOwner) observeOrdinaryHandoff(ctx context.Context, runID string, binding runfork.RunForkSelectedContractBinding) (bool, runbundle.Availability, error) {
	var selected *runfork.SelectedForkControlUnsupported
	if err := runfork.RequireNormalControlForBinding(runID, runfork.ControlRunPause, binding, true); !errors.As(err, &selected) {
		return false, runbundle.Availability{}, err
	}
	reader, available := o.ports.manager.(manager.RetainedActorInspectionReader)
	if !available {
		return false, runbundle.Availability{}, nil
	}
	availability, err := o.ports.fork.LoadRunBundleAvailability(ctx, runID)
	if err != nil {
		return false, availability, err
	}
	fact, err := correlation.DecodeSourceArtifactFact(availability.BundleHash)
	if err != nil {
		return false, availability, err
	}
	ordinary, err := reader.ObserveOrdinaryRunSource(ctx, fact, runID)
	return ordinary, availability, err
}
