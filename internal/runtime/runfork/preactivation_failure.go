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
	forkWriterChanged        = "another write got in first"
	forkRetirementPending    = "earlier work was still stopping"
	forkWorkExpired          = "the wait for the fork's work ran out"
	forkWorkInterrupted      = "the fork's work was interrupted"
	forkWorkFailed           = "Swarm could not finish the required work before activation"
	forkMemorySourceResumed  = "the original resumed before its memory was copied. Fork it again"
	ForkIssueExecutor        = "Swarm could not prepare the fork's executor"
	ForkClaimExecutor        = "Swarm could not claim the fork's executor"
	ForkPrepareChild         = "Swarm could not prepare the copied run"
	ForkAttachChild          = "Swarm could not attach the copied run to its runtime"
	ForkPublishInput         = "Swarm could not store the fork's selected input"
	ForkDispatchInput        = "Swarm could not dispatch the fork's selected input"
	ForkSettleWork           = "Swarm could not settle the fork's running work"
	ForkActivateChild        = "Swarm could not make the fork live"
	ForkCheckEarlierWork     = "Swarm could not check or restore earlier work"
	ForkReleaseRuntime       = "Swarm could not release the runtime used by the fork"
)

type forkFailureSeat struct {
	error
	reason string
}

func (e forkFailureSeat) Unwrap() error { return e.error }

func MarkForkFailureSeat(cause error, reason string) error {
	if cause == nil {
		return nil
	}
	return forkFailureSeat{cause, reason}
}

func NewPreactivationFailure(cause error) ForkOperationFailure {
	var reasons []string
	collectForkFailure(cause, forkWorkFailed, &reasons)
	// Reconciliation after a refusal can observe retirement still in progress.
	// It explains a refusal on its own, not a separate failure of the fork.
	if len(reasons) > 1 {
		reasons = slices.DeleteFunc(reasons, func(reason string) bool { return reason == forkRetirementPending })
	}
	return ForkOperationFailure{Code: preactivationFailureCode, Reason: strings.Join(reasons, "; ")}
}

func collectForkFailure(cause error, fallback string, reasons *[]string) {
	if seat, ok := cause.(forkFailureSeat); ok {
		collectForkFailure(seat.error, seat.reason, reasons)
		return
	}
	if joined, ok := cause.(interface{ Unwrap() []error }); ok {
		for _, branch := range joined.Unwrap() {
			collectForkFailure(branch, fallback, reasons)
		}
		return
	}
	reason := specificForkFailure(cause)
	if reason == "" {
		if nested := errors.Unwrap(cause); nested != nil {
			collectForkFailure(nested, fallback, reasons)
			return
		}
		reason = fallback
	}
	if !slices.Contains(*reasons, reason) {
		*reasons = append(*reasons, reason)
	}
}

func specificForkFailure(cause error) string {
	switch typed := cause.(type) {
	case *RefusalError:
		if typed.Name == RefusalSourceResumedDuringCopy {
			return forkMemorySourceResumed
		}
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
		case forkWriterChanged, forkRetirementPending, forkWorkFailed,
			ForkIssueExecutor, ForkClaimExecutor, ForkPublishInput, ForkDispatchInput, ForkSettleWork, ForkActivateChild,
			ForkPrepareChild, ForkAttachChild, ForkCheckEarlierWork, ForkReleaseRuntime:
			report = true
		case forkWorkExpired, forkWorkInterrupted, forkMemorySourceResumed:
		default:
			return "", false
		}
	}
	return f.Reason, report
}
