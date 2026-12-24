package runcontrol

import (
	"errors"
	"fmt"

	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
)

// StepWorkingError reports the foreground publication refusal at the locked
// ordinary stop boundary, retaining its original failure for diagnostics.
type StepWorkingError struct {
	RunID         string
	CurrentStatus string
	cause         error
}

func (e *StepWorkingError) Error() string { return e.cause.Error() }
func (e *StepWorkingError) Unwrap() error { return e.cause }

func StopWorkRefusal(state State, err error) error {
	failure, ok := runtimefailures.EnvelopeFromError(err)
	if !ok || failure.Class != runtimefailures.ClassLifecycleConflict ||
		failure.Component != "runtime.pipeline" || failure.Operation != "terminalize_parent" ||
		failure.Detail.Code != "pipeline_parent_claim_busy" ||
		failure.Detail.Attributes["stage"] != "pipeline_claim" ||
		failure.Detail.Attributes["purpose"] != string(pipelineobligation.PurposePublication) ||
		failure.Detail.Attributes["claim_owner"] != "local" ||
		!onlyPublicationBusy(err) {
		return err
	}
	return &StepWorkingError{RunID: state.RunID, CurrentStatus: state.Status, cause: err}
}

func StepWorkingRefusal(err error) (*StepWorkingError, bool) {
	var refusal *StepWorkingError
	ok := errors.As(err, &refusal) && refusal != nil && onlyPublicationBusy(err)
	return refusal, ok
}

func onlyPublicationBusy(err error) bool {
	for err != nil {
		if joined, ok := err.(interface{ Unwrap() []error }); ok {
			branches := joined.Unwrap()
			if len(branches) != 1 {
				return false
			}
			err = branches[0]
		} else if err == pipelineobligation.ErrBusy {
			return true
		} else {
			err = errors.Unwrap(err)
		}
	}
	return false
}

// StopFailure preserves a narrower owner's failure and its original cause.
// Stages are chosen at the operation boundary, never from database error text.
func StopFailure(stage string, err error) error {
	if err == nil {
		return nil
	}
	if _, typed := runtimefailures.EnvelopeFromError(err); typed {
		return err
	}
	failure := runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "run_stop_failed", "runtime.run_control", "stop", map[string]any{"stage": stage}, err)
	return fmt.Errorf("%v: %w", err, failure)
}
