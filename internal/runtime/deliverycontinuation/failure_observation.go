package deliverycontinuation

import (
	"runtime"

	"github.com/google/uuid"
)

// FailureObservation preserves error identity and the stack where the owner
// observed the error, not a purported stack where the error originated.
type FailureObservation struct {
	Cause            error
	Phase, Run, Flow string
	PCs              []uintptr
	StackIncomplete  bool
}

func (e *FailureObservation) Error() string { return e.Cause.Error() }
func (e *FailureObservation) Unwrap() error { return e.Cause }

func (c *Coordinator) observeFailure(err error, phase string, job *dispatchJob) error {
	if err == nil || c.earlyFailure == nil {
		return err
	}
	observation := &FailureObservation{Cause: err, Phase: phase}
	if job != nil && job.route.Context.RunID == job.event.RunID() {
		if id, err := uuid.Parse(job.event.RunID()); err == nil && id.String() == job.event.RunID() {
			observation.Run, observation.Flow = id.String(), job.event.RoutingSource().Route().FlowID
		}
	}
	const limit = 24
	var pcs [limit + 1]uintptr
	n := runtime.Callers(2, pcs[:])
	observation.PCs, observation.StackIncomplete = pcs[:min(n, limit)], n > limit
	return observation
}
