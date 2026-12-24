package runforkexecution

import (
	"errors"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

func TestForkPausedReadRefusalUsesResultNotErrorText(t *testing.T) {
	stopped := forkPausedReadRefusal(false, nil)
	var refusal *runfork.RefusalError
	if !errors.As(stopped, &refusal) || refusal.Name != runfork.RefusalSourceNoLongerPaused {
		t.Fatalf("no longer parked: %v", stopped)
	}
	readErr := errors.New(stopped.Error())
	got := forkPausedReadRefusal(false, readErr)
	if !errors.As(got, &refusal) || refusal.Name != runfork.RefusalPauseReadFailed || !errors.Is(got, readErr) {
		t.Fatalf("failed read: %v", got)
	}
	if got := forkPausedReadRefusal(true, nil); got != nil {
		t.Fatalf("still parked: %v", got)
	}
	missing := &runlifecycle.SourceArtifactUnavailableError{Cause: "missing_source_artifact"}
	if got := forkPausedReadRefusal(false, missing); !errors.Is(got, missing) || !strings.HasPrefix(got.Error(), runbundle.CodeBundleUnavailable+":") {
		t.Fatalf("missing source: %v", got)
	}
	records := &runlifecycle.DispatchRecordsError{Name: runlifecycle.DispatchRunningControlConflict, Cause: readErr}
	if got := forkPausedReadRefusal(false, records); got != records {
		t.Fatalf("contradictory records lost their identity: %v", got)
	}
}
