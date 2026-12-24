package serveapp

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/store"
	"github.com/lib/pq"
	"modernc.org/sqlite"
)

func (p *serveLifecyclePresenter) continuationFailure(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	first := p.continuationCauses == nil
	if first {
		p.continuationCauses = make(map[error]struct{})
	}
	var safe, private strings.Builder
	remaining := 128
	p.describeContinuationFailure(err, "", &safe, &private, &remaining, false)
	if safe.Len() == 0 {
		return
	}
	if private.Len() > 0 {
		fmt.Fprintf(p.errOut, "Verbose error text (may contain private data; do not post):\n%s", private.String())
	}
	if first {
		fmt.Fprintln(p.errOut, "Swarm stopped because of an internal failure: delivery continuation failed.")
		fmt.Fprintln(p.errOut, "Messages that were stored are kept. You can start the server again.")
		fmt.Fprintln(p.errOut, "Please report this with the lines below. Remove anything private first:")
		fmt.Fprintln(p.errOut, "https://github.com/division-sh/swarm/issues")
		fmt.Fprintf(p.errOut, "Swarm version: %s\n", cliapp.InjectedBuildMetadata().Version)
	} else {
		fmt.Fprintln(p.errOut, "Additional internal failure causes:")
	}
	fmt.Fprint(p.errOut, safe.String())
}

func (p *serveLifecyclePresenter) describeContinuationFailure(err error, indent string, safe, private *strings.Builder, remaining *int, insideObservation bool) bool {
	if err == nil {
		return false
	}
	observed, observation := err.(*deliverycontinuation.FailureObservation)
	seen := rememberContinuationCause(p.continuationCauses, err)
	if seen && (observation || !insideObservation) {
		return false
	}
	*remaining--
	var children []error
	switch node := err.(type) {
	case interface{ Unwrap() []error }:
		children = node.Unwrap()
	case interface{ Unwrap() error }:
		children = []error{node.Unwrap()}
	}
	var nested strings.Builder
	fresh := observation || len(children) == 0
	for _, child := range children {
		if *remaining == 0 {
			fmt.Fprintln(&nested, indent+"  cause chain incomplete")
			fresh = true
			break
		}
		fresh = p.describeContinuationFailure(child, indent+"  ", &nested, private, remaining, insideObservation || observation) || fresh
	}
	if !fresh {
		return false
	}
	if observation {
		fmt.Fprintf(safe, "%s%s observation stack (run=%q flow=%q):\n", indent, observed.Phase, observed.Run, observed.Flow)
		frames := runtime.CallersFrames(observed.PCs)
		for {
			frame, more := frames.Next()
			fmt.Fprintf(safe, "%s  %s %s:%d\n", indent, frame.Function, filepath.Base(frame.File), frame.Line)
			if !more {
				break
			}
		}
		if observed.StackIncomplete {
			fmt.Fprintln(safe, indent+"  observation stack incomplete")
		}
	} else {
		fmt.Fprintf(safe, "%s%s (error text omitted)\n", indent, safeContinuationCause(err))
		if p.verbose && !seen && fmt.Sprintf("%T", err) != continuationJoin {
			fmt.Fprintln(private, err.Error())
		}
	}
	safe.WriteString(nested.String())
	return true
}

func rememberContinuationCause(causes map[error]struct{}, err error) (seen bool) {
	// Non-comparable error values are still reported, but cannot be remembered.
	defer func() {
		if failure := recover(); failure != nil {
			key, ok := failure.(runtime.Error)
			if !ok || !strings.HasPrefix(strings.TrimPrefix(key.Error(), "runtime error: "), "hash of unhashable type") {
				panic(failure)
			}
			seen = false
		}
	}()
	_, seen = causes[err]
	if !seen {
		causes[err] = struct{}{}
	}
	return seen
}

var continuationSQLState = regexp.MustCompile(`^[A-Z0-9]{5}$`)
var continuationJoin = fmt.Sprintf("%T", errors.Join(context.Canceled))

func safeContinuationCause(err error) string {
	switch typed := err.(type) {
	case *pq.Error:
		if state := typed.SQLState(); continuationSQLState.MatchString(state) {
			return "SQLSTATE " + state
		}
	case *sqlite.Error:
		return fmt.Sprintf("SQLite result code %d", typed.Code())
	case *failures.Error:
		if slices.Contains(failures.Classes(), typed.Failure.Class) {
			return string(typed.Failure.Class)
		}
	}
	if store.IsSQLConnectionClosed(err) {
		return "connection closed"
	}
	switch err {
	case net.ErrClosed, driver.ErrBadConn, syscall.EPIPE, syscall.ECONNRESET:
		return "connection closed"
	case syscall.ECONNREFUSED:
		return "connection refused"
	case context.DeadlineExceeded, syscall.ETIMEDOUT:
		return "timed out"
	case context.Canceled:
		return "canceled"
	case worklifetime.ErrAdmissionFenced:
		return "admission fenced"
	}
	if cause, known := deliverycontinuation.StaticRetirementCause(err); known {
		return cause
	}
	return fmt.Sprintf("%T", err)
}
