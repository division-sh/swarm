package deliverycontinuation

import (
	"runtime"

	"github.com/google/uuid"
)

// FailureObservation preserves error identity and the stack where the owner
// observed the error, not a purported stack where the error originated.
type FailureObservation struct {
	cause            error
	Phase, Run, Flow string
	PCs              []uintptr
}

func (e *FailureObservation) Error() string { return e.cause.Error() }
func (e *FailureObservation) Unwrap() error { return e.cause }

func (c *Coordinator) observeFailure(err error, phase string, job *dispatchJob) error {
	if err == nil || c.earlyFailure == nil {
		return err
	}
	observation := &FailureObservation{cause: err, Phase: phase}
	if job != nil && job.route.Context.RunID == job.event.RunID() {
		if id, err := uuid.Parse(job.event.RunID()); err == nil && id.String() == job.event.RunID() {
			observation.Run, observation.Flow = id.String(), job.event.RoutingSource().Route().FlowID
		}
	}
	var pcs [24]uintptr
	observation.PCs = pcs[:runtime.Callers(2, pcs[:])]
	return observation
}
