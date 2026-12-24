package runfork

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/failures"
)

const (
	preactivationFailureCode = "selected_execution_failed"
	forkWriterChanged        = "another writer changed the run"
	forkRetirementPending    = "the previous runtime could not be safely retired"
	forkWorkExpired          = "the wait for the fork's work ran out"
	forkWorkInterrupted      = "the fork's work was interrupted"
	forkWorkFailed           = "Swarm could not finish the required work before activation"
)

func NewPreactivationFailure(cause error) ForkOperationFailure {
	var reasons []string
	collectForkFailure(cause, &reasons)
	return ForkOperationFailure{Code: preactivationFailureCode, Reason: strings.Join(reasons, "; ")}
}

func collectForkFailure(cause error, reasons *[]string) {
	if joined, ok := cause.(interface{ Unwrap() []error }); ok {
		for _, branch := range joined.Unwrap() {
			collectForkFailure(branch, reasons)
		}
		return
	}
	reason := specificForkFailure(cause)
	if reason == "" {
		if nested := errors.Unwrap(cause); nested != nil {
			collectForkFailure(nested, reasons)
			return
		}
		reason = forkWorkFailed
	}
	if !slices.Contains(*reasons, reason) {
		*reasons = append(*reasons, reason)
	}
}

func specificForkFailure(cause error) string {
	switch typed := cause.(type) {
	case *failures.RunForkPublicationConflict:
		return forkWriterChanged
	case *failures.Error:
		if typed.Failure.Detail.Code == "run_fork_write_conflict" {
			return forkWriterChanged
		}
	case interface{ SQLState() string }:
		if typed.SQLState() == "40001" {
			return forkWriterChanged
		}
	}
	switch {
	case cause == context.DeadlineExceeded:
		return forkWorkExpired
	case cause == context.Canceled:
		return forkWorkInterrupted
	case cause != nil && cause.Error() == "dynamic flow runtime readiness retains predecessor retirement":
		return forkRetirementPending
	}
	return ""
}

// PreactivationReason does not publish stored diagnostic text from older
// writers, which used the same code but retained raw work errors.
func (f ForkOperationFailure) PreactivationReason() (reason string, report bool) {
	if f.Code != preactivationFailureCode {
		return "", false
	}
	for _, part := range strings.Split(f.Reason, "; ") {
		switch part {
		case forkWriterChanged, forkRetirementPending, forkWorkFailed:
			report = true
		case forkWorkExpired, forkWorkInterrupted:
		default:
			return "", false
		}
	}
	return f.Reason, report
}
