package runcontrol

import (
	"fmt"

	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/google/uuid"
)

type SelectedForkRecoveryRequest struct {
	Entry         runfork.SelectedForkRecoveryEntry
	Process       processbinding.LeaseStamp
	Effects       effects.RecoveryRequest
	Cancellations []effects.CanceledTurnCommand
}

func (r SelectedForkRecoveryRequest) validateCancellationCommands() error {
	for i, command := range r.Cancellations {
		if err := command.Validate(); err != nil {
			return err
		}
		if command.Attempt != nil && (command.Attempt.Authority.Kind != effects.AuthoritySelectedContractFork || command.Attempt.Authority.Target.RunID != r.Entry.Binding.ForkRunID) {
			return fmt.Errorf("selected recovery cancellation differs from its fork scope")
		}
		for _, previous := range r.Cancellations[:i] {
			if command.Origin.Same(previous.Origin) {
				return fmt.Errorf("selected recovery repeats an exact canceled origin")
			}
		}
	}
	return nil
}

func (r SelectedForkRecoveryRequest) Validate() error {
	if err := r.Process.Validate(); err != nil {
		return err
	}
	if err := r.Effects.Validate(); err != nil {
		return err
	}
	if err := r.validateCancellationCommands(); err != nil {
		return err
	}
	if err := runtimeidentity.ValidateCanonicalBundleHash(r.Entry.BundleHash); err != nil {
		return err
	}
	b := r.Entry.Binding
	for _, value := range []string{b.BindingID, b.ForkRunID, b.SourceRunID} {
		id, err := uuid.Parse(value)
		if err != nil || id == uuid.Nil || id.String() != value {
			return fmt.Errorf("selected recovery requires exact canonical binding")
		}
	}
	if b.Owner != runfork.RunForkSelectedContractBindingOwner || b.CreatedAt.IsZero() || b.ForkRunID == b.SourceRunID {
		return fmt.Errorf("selected recovery binding is invalid")
	}
	if err := b.ForkPoint.Validate(); err != nil {
		return fmt.Errorf("selected recovery fork point: %w", err)
	}
	if b.ForkEventID != b.ForkPoint.EventID {
		return fmt.Errorf("selected recovery binding event differs from its fork point")
	}
	if b.ForkPoint.Kind == runfork.RunForkPointEvent {
		id, err := uuid.Parse(b.ForkEventID)
		if err != nil || id == uuid.Nil || id.String() != b.ForkEventID {
			return fmt.Errorf("selected recovery requires exact canonical fork event")
		}
	}
	switch b.ContractSelection.Mode {
	case runfork.RunForkContractSelectionModeSelectedContracts:
		if b.ContractSelection.BundleHash != "" {
			return fmt.Errorf("selected recovery source selection carries replacement hash")
		}
	case runfork.RunForkContractSelectionModeBundleHash:
		if err := b.TargetRootReference.Validate(); err != nil {
			return fmt.Errorf("selected recovery target root: %w", err)
		}
		if b.ContractSelection.BundleHash != b.TargetRootReference.BundleHash {
			return fmt.Errorf("selected recovery replacement differs from its fixed root")
		}
	default:
		return fmt.Errorf("selected recovery selection is invalid")
	}
	return nil
}
