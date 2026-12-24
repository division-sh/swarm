package apiv1

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

type runForkReportedRefusal struct {
	error
	remediation string
	reasons     []string
}

func (e *runForkReportedRefusal) Unwrap() error { return e.error }

type forkRefusalReason struct{ group, why string }

const noRunPausedByFork = "No run was paused by this command."

var forkUnrevisionedFacts = regexp.MustCompile(`^run [0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12} has unsupported unrevisioned [a-z][a-z_]* facts; recreate the store and retry$`)

var forkRefusalReasons = map[string]forkRefusalReason{
	runfork.RefusalSourceWorkUnavailable:                             {"server", "it can't tell which work of this run is still running"},
	runfork.RefusalPauseReadFailed:                                   {"server", "it couldn't check whether the run is still paused"},
	runfork.RefusalSourceNoLongerPaused:                              {"server", "the run was continued or stopped while the fork was being made"},
	runfork.RefusalSourceResumedDuringCopy:                           {"server", "the original resumed before its memory was copied. Fork it again"},
	runfork.RefusalStartProjectionAbsent:                             {"records", ""},
	runfork.RefusalStartProjectionRead:                               {"server", "it couldn't read how the run started"},
	runlifecycle.DispatchRunningControlConflict:                      {"records", ""},
	runlifecycle.DispatchPausedControlMissing:                        {"records", ""},
	runlifecycle.DispatchStateInvalid:                                {"records", ""},
	BundleUnavailableCode:                                            {"server", "the required flow files are not available"},
	BundleDataIntegrityErrorCode:                                     {"records", ""},
	"fork activation source revision frontier is missing":            {"records", ""},
	"fork activation source revision frontier is corrupt":            {"records", ""},
	"unsupported revisioned source family":                           {"records", ""},
	"selected contract fan_out correspondence":                       {"files", "the selected files change the fan-out that is still waiting"},
	runbundle.ForkSubFlowAddedReason:                                 {"files", "the selected files add a sub-flow"},
	"selected contract changed fan_out delivery join declaration":    {"files", "the selected files change the join of the waiting fan-out"},
	"live fork source changed after pause":                           {"server", "which run receives messages changed during the fork"},
	"paused fork source":                                             {"server", "the paused run became live before Swarm could copy it"},
	"run start fact is outside original creation coordinates":        {"records", ""},
	"run-start first turn is missing from selected frontier":         {"records", ""},
	"timer_history_unproven":                                         {"point", "the timers at that point cannot be restored exactly"},
	"session_history_unproven":                                       {"point", "a session at that point cannot be restored exactly"},
	"conversation_audit_history_unproven":                            {"point", "a conversation's audit history cannot be carried to that point"},
	"active_turn_history_unproven":                                   {"point", "a turn was still running and cannot be restored at that point"},
	"delivery_history_unproven":                                      {"point", "a waiting delivery cannot be restored at that point"},
	"non_agent_delivery_replay_unsupported":                          {"point", "a waiting non-agent delivery cannot be replayed"},
	"committed_replay_scope_replay_unsupported":                      {"point", "the earlier replay at that point cannot be carried over"},
	"open_reply_context_unsupported":                                 {"point", "an open reply cannot be carried over at that point"},
	"source_active_conversation_session_coupling_after_fork_point":   {"point", "an active conversation still owns a delivery made after that point"},
	"publication is not an accepted feed of the selected source run": {"point", "the selected publication was not accepted as a feed of this run"},
	"selected-contract event-point execution requires selected frontier events or an exact owed schedule": {"point", "there is no provable saved work or schedule for this event"},
	"selected-contract deployment revision has no fixed-revision feed work":                               {"point", "the selected revision has no provable feed work"},
	"contract_frontier_route_unresolved":                                                                  {"files", "waiting work has no matching route in the selected files"},
	"root input does not own":                                                                             {"files", "the selected files do not declare the original input"},
	"selected provider input lacks its exact compiled ingress binding":                                    {"files", "the selected files do not have the binding of the original provider input"},
	"selected starting input":                                                                             {"files", "the retained input does not fit the selected files"},
	"selected input":                                                                                      {"files", "the retained input does not fit its recipient's schema"},
	"selected captured receiver requires one exact key/parent match":                                      {"files", "the waiting work does not select exactly one receiver"},
	"historical create selector does not own the captured constructor":                                    {"records", ""},
	"fixed constructor":                                                                                   {"records", ""},
	"fixed receiver":                                                                                      {"records", ""},
	"fixed selector":                                                                                      {"records", ""},
	"fixed topology":                                                                                      {"records", ""},
	"selected publication":                                                                                {"files", "the selected routes do not preserve all waiting recipients"},
	"selected contract is missing pending fan_out declaration":                                            {"files", "the selected files no longer declare a fan-out that is still waiting"},
	"selected_contract_deferred_work_owner_unavailable":                                                   {"server", "it cannot resume the selected kind of waiting work"},
	"command-selected mock execution rejects live execution":                                              {"server", "it is set up for mock execution, but the fork needs live execution"},
	"live fork source differs from its exact admitted bundle":                                             {"server", "the exact source of the run is no longer available"},
	"live fork source is not pausable":                                                                    {"server", "the run is no longer in a state that can be paused"},
	"live fork source requires its original admitted runtime":                                             {"server", "the runtime needed by the source run is not loaded"},
	"live fork source runtime was unloaded before its work joined":                                        {"server", "the runtime needed by the source run is not loaded"},
	"live predecessor requires its exact admitted runtime":                                                {"server", "the runtime that currently receives messages is not loaded"},
	"live predecessor has a different admitted root":                                                      {"server", "the run receiving messages has a different source root"},
	"entity_snapshot_metadata_unproven":                                                                   {"records", ""},
	"selected_contract_route_recovery_unproven":                                                           {"records", ""},
	"selected-contract route resolution requires":                                                         {"records", ""},
	"source has no committed fork head":                                                                   {"records", ""},
	"publication feeds do not share one committed revision":                                               {"records", ""},
	"unsupported unrevisioned":                                                                            {"records", ""},
	"live fork source changed during paused readback":                                                     {"records", ""},
	"live fork source changed during pause readback":                                                      {"records", ""},
	"run start requires a positive committed revision":                                                    {"records", ""},
	"run start first-turn reference differs from immutable creation origin":                               {"records", ""},
	"retained paused fork source":                                                                         {"records", ""},
}

func reportEndedFork(ctx context.Context, req Request, opts RunForkHandlerOptions, stored runfork.ForkOperationRecord, cause error) error {
	if stored.Status != runfork.ForkOperationFailed || stored.Failure == nil {
		return nil
	}
	reason, report := stored.Failure.PreactivationReason()
	if reason == "" {
		return nil
	}
	remediation := "The fork failed: " + reason + ". It was ended and won't start again."
	remediation += "\n" + forkRefusalState(ctx, req.Params, opts, false, false)
	if report {
		remediation += "\nThis should not happen. Please report it with this message and your Swarm version:\nhttps://github.com/division-sh/swarm/issues"
	}
	return &runForkReportedRefusal{
		error:       failures.Wrap(failures.ClassInternalFailure, "run_fork_failed", "api", "run.fork", nil, cause),
		remediation: remediation,
		reasons:     []string{stored.Failure.Code},
	}
}

func reportRunForkRefusal(ctx context.Context, req Request, opts RunForkHandlerOptions, beforePause bool, err, evidence error) error {
	if opts.ReadLanding == nil || unsettledForkRefusal(err) || unsettledForkRefusal(evidence) || hasRunForkWriteConflict(err) || hasRunForkWriteConflict(evidence) {
		return err
	}
	var app *ApplicationError
	var invalid *InvalidParamsError
	var details any
	original := "internal error"
	if errors.As(err, &app) {
		details = app.Details
		original = applicationErrorMessage(app.Code)
	} else if errors.As(err, &invalid) {
		details = invalid.Details
		original = invalid.Error()
	}
	if evidence == nil {
		evidence = err
	}
	var names []string
	forkRefusalNames(evidence, &names)
	if app != nil && (app.Code == BundleDataIntegrityErrorCode || app.Code == BundleUnavailableCode) {
		if len(names) == 1 && names[0] == "" {
			names = names[:0]
		}
		names = append(names, app.Code)
	}
	state := noRunPausedByFork
	if app == nil || app.Code != RunNotFoundCode || !beforePause {
		state = forkRefusalState(ctx, req.Params, opts, beforePause, slices.Contains(names, runfork.RefusalSourceNoLongerPaused))
	}
	sentence := runForkRefusalSentence(req.Params, names, original, evidence)
	if fields, ok := details.(map[string]any); ok && !strings.HasPrefix(sentence, forkRecordsLead) {
		if reason, _ := fields["reason"].(string); strings.Contains(reason, "recreate the store and retry") {
			name := original
			if app != nil {
				name = app.Code
			}
			sentence = forkRecordsRefusal(name)
		}
	}
	sentence += "\n" + state
	reasons := orderedForkRefusalNames(names)
	if app == nil && invalid == nil {
		return &runForkReportedRefusal{error: err, remediation: sentence, reasons: reasons}
	}
	next, ok := details.(map[string]any)
	if (!ok && details != nil) || next["remediation"] != nil {
		return err
	}
	next = maps.Clone(next)
	if next == nil {
		next = make(map[string]any)
	}
	next["remediation"] = sentence
	next["reasons"] = reasons
	if app != nil {
		return NewApplicationError(app.Code, app.Retryable, next)
	}
	return NewInvalidParamsError(next)
}

func unsettledForkRefusal(err error) bool {
	if err == nil {
		return false
	}
	switch typed := err.(type) {
	case *runForkOutcomeReadbackFailure, *failures.RunForkPublicationConflict:
		return true
	case *failures.Error:
		if typed.Failure.Class == failures.ClassOutcomeUncertain {
			return true
		}
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(typed.Unwrap(), unsettledForkRefusal)
	}
	return err == errForkActivationIdentity || err == context.Canceled || err == context.DeadlineExceeded ||
		unsettledForkRefusal(errors.Unwrap(err))
}

func forkRefusalState(ctx context.Context, params map[string]any, opts RunForkHandlerOptions, beforePause, pauseLost bool) string {
	beforePause = beforePause && !pauseLost
	source, _ := requiredUUIDParam(params, "source_run_id")
	if source != "" && opts.ReadLanding != nil {
		landing, found, err := opts.ReadLanding(ctx, source)
		switch {
		case landing.RunID == "":
		case found && err == nil && !pauseLost && landing.State == runlifecycle.StatePaused:
			return fmt.Sprintf("Run %s is now paused and answers nobody. Start it again with `swarm control continue %s`. Stored messages are then handled.", landing.RunID, landing.RunID)
		case found && err == nil && beforePause && landing.State == runlifecycle.StateLive:
			return fmt.Sprintf("Run %s was not paused by this command.", landing.RunID)
		default:
			return fmt.Sprintf("It isn't known whether run %s is paused. Check with `swarm run status %s`.", landing.RunID, landing.RunID)
		}
	}
	if beforePause {
		return noRunPausedByFork
	}
	return "It isn't known which run receives your messages, or whether it is paused. `swarm run list` shows the state of your runs."
}

func forkRefusalNames(err error, names *[]string) {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, branch := range joined.Unwrap() {
			forkRefusalNames(branch, names)
		}
		return
	}
	if err == nil {
		return
	}
	if name := listedForkRefusalName(err); name != "" {
		*names = append(*names, name)
	} else if blocked, ok := strings.CutPrefix(err.Error(), "selected-contract fork execution materialization blocked: "); ok && !strings.Contains(blocked, "\n") {
		*names = append(*names, strings.Split(blocked, ",")...)
	} else if cause := errors.Unwrap(err); cause != nil {
		forkRefusalNames(cause, names)
	} else {
		*names = append(*names, "")
	}
}

func listedForkRefusalName(err error) string {
	switch typed := err.(type) {
	case *runbundle.ForkSubFlowAdded:
		return runbundle.ForkSubFlowAddedReason
	case *ApplicationError:
		if _, ok := forkRefusalReasons[typed.Code]; ok {
			return typed.Code
		}
	case *failures.Error:
		if _, ok := forkRefusalReasons[typed.Failure.Detail.Code]; ok {
			return typed.Failure.Detail.Code
		}
	case *runfork.RefusalError:
		if _, ok := forkRefusalReasons[typed.Name]; ok {
			return typed.Name
		}
	case *runlifecycle.DispatchRecordsError:
		if _, ok := forkRefusalReasons[typed.Name]; ok {
			return typed.Name
		}
	}
	message, name := err.Error(), ""
	if strings.Contains(message, "\n") {
		return ""
	}
	for candidate := range forkRefusalReasons {
		if len(candidate) > len(name) && forkRefusalMatches(message, candidate) {
			name = candidate
		}
	}
	return name
}

func runForkRefusalSentence(params map[string]any, names []string, original string, evidence error) string {
	var addition *runbundle.ForkSubFlowAdded
	if len(names) == 1 && errors.As(evidence, &addition) {
		return addition.Error()
	}
	groups := make(map[string][]string)
	for _, raw := range names {
		name := strings.TrimSpace(raw)
		reason := forkRefusalReasons[name]
		label := reason.why
		if reason.group == "records" {
			label = name
		}
		if !slices.Contains(groups[reason.group], label) {
			groups[reason.group] = append(groups[reason.group], label)
		}
	}
	if records := groups["records"]; len(records) != 0 {
		return forkRecordsRefusal(strings.Join(records, ", "))
	}
	var lines []string
	if reasons := groups["point"]; len(reasons) != 0 {
		sentence := "This run can't be forked at that point: " + strings.Join(reasons, "; ") + ". Choose another point."
		if params["at_start"] == true || params["fork_event_id"] != nil || params["publication_id"] != nil {
			sentence += " Or leave the point out, to try with the run as it is now."
		}
		lines = append(lines, sentence)
	}
	if reasons := groups["files"]; len(reasons) != 0 {
		lines = append(lines, "The flow files and the work that is still waiting don't fit together: "+strings.Join(reasons, "; ")+". Change the files, or choose another point.")
	}
	if reasons := groups["server"]; len(reasons) != 0 {
		lines = append(lines, "This server can't make the fork: "+strings.Join(reasons, "; ")+". `swarm run list` shows the state of your runs.")
	}
	if len(groups[""]) != 0 || len(lines) == 0 {
		lines = append(lines, original)
	}
	return strings.Join(lines, "\n")
}

func orderedForkRefusalNames(names []string) []string {
	var out []string
	// Records wins the human text; put the hidden known groups after it.
	for _, group := range []string{"records", "point", "files", "server", ""} {
		for _, raw := range names {
			name := strings.TrimSpace(raw)
			if forkRefusalReasons[name].group != group {
				continue
			}
			if group == "" {
				name = "unlisted"
			}
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}
	return out
}

func forkRefusalMatches(message, name string) bool {
	if name == "unsupported unrevisioned" {
		return forkUnrevisionedFacts.MatchString(message)
	}
	if name == "fork activation source revision frontier is missing" || name == "fork activation source revision frontier is corrupt" {
		return message == name+"; recreate the store and retry"
	}
	if name == "paused fork source" {
		return strings.HasPrefix(message, name+" ") && strings.HasSuffix(message, " became live before materialization")
	}
	if name == "selected input" || name == "selected publication" {
		return strings.HasPrefix(message, name+" ") && (strings.Contains(message, " recipient schema:") ||
			strings.HasSuffix(message, " cannot resolve its complete unfinished partition"))
	}
	return message == name || strings.HasPrefix(message, name+":") || strings.HasPrefix(message, name+" ")
}

const forkRecordsLead = "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below."

func forkRecordsRefusal(name string) string {
	return forkRecordsLead + "\n" + name + "\nhttps://github.com/division-sh/swarm/issues"
}
