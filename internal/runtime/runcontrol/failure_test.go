package runcontrol

import (
	"errors"
	"strings"
	"testing"

	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
)

func TestStopWorkRefusalRequiresLocalForegroundClaimAndNoIndependentError(t *testing.T) {
	state := State{RunID: "target", Status: "paused"}
	busy := func(purpose, owner string) error {
		return runtimefailures.Wrap(runtimefailures.ClassLifecycleConflict, "pipeline_parent_claim_busy",
			"runtime.pipeline", "terminalize_parent",
			map[string]any{"stage": "pipeline_claim", "purpose": purpose, "claim_owner": owner}, pipelineobligation.ErrBusy)
	}
	foreground := busy("publication", "local")
	marked := StopWorkRefusal(state, foreground)
	if refusal, ok := StepWorkingRefusal(errors.Join(marked)); !ok || refusal.RunID != state.RunID ||
		refusal.CurrentStatus != state.Status || errors.Unwrap(refusal) != foreground {
		t.Fatalf("lost the exact locked status or original refusal: %v", marked)
	}
	cleanup := errors.New("independent cleanup failure")
	for _, err := range []error{
		errors.New(foreground.Error()), pipelineobligation.ErrBusy, busy("publication", "external"),
		busy("publication", "acquiring"), busy("recovery", "recovery"), errors.Join(foreground, cleanup),
	} {
		if got := StopWorkRefusal(state, err); got != err {
			t.Fatalf("misclassified %v as %v", err, got)
		}
	}
	if _, ok := StepWorkingRefusal(errors.Join(marked, cleanup)); ok {
		t.Fatal("public refusal would hide an independent cleanup error")
	}
}

func TestStopFailurePreservesDiagnosticAndTypedCause(t *testing.T) {
	cause := errors.New("restore the standing declaration, then use its service control")
	err := StopFailure("standing_admission", cause)
	failure, typed := runtimefailures.EnvelopeFromError(err)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), cause.Error()) || !typed || failure.Detail.Attributes["stage"] != "standing_admission" {
		t.Fatalf("stop erased original diagnostic or typed cause: %v %+v", err, failure)
	}
	if again := StopFailure("transition", err); again != err {
		t.Fatalf("outer classification replaced narrower envelope: %v", again)
	}
}
