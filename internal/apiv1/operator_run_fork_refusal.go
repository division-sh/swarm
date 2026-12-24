package apiv1

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

type runForkReportedRefusal struct {
	error
	remediation string
}

func (e *runForkReportedRefusal) Unwrap() error { return e.error }

type forkRefusalReason struct{ group, why string }

var forkUnrevisionedFacts = regexp.MustCompile(`^run [0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12} has unsupported unrevisioned [a-z][a-z_]* facts; recreate the store and retry$`)

var forkRefusalReasons = map[string]forkRefusalReason{
	"selected contract fan_out correspondence":                       {"files", "the selected files change the fan-out that is still waiting"},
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
	"selected publication":                                                                                {"files", "the selected routes do not preserve all waiting recipients"},
	"selected contract is missing pending fan_out declaration":                                            {"files", "the selected files no longer declare a fan-out that is still waiting"},
	"selected_contract_deferred_work_owner_unavailable":                                                   {"server", "it cannot resume the selected kind of waiting work"},
	"command-selected mock execution rejects live execution":                                              {"server", "it is set up for mock execution, but the fork needs live execution"},
	"live fork source differs from its exact admitted bundle":                                             {"server", "the exact source of the run is no longer available"},
	"live fork source is not pausable":                                                                    {"server", "the run is no longer in a state that can be paused"},
	"live fork source requires its original admitted runtime":                                             {"server", "the runtime needed by the source run is not loaded"},
	"live predecessor requires its exact admitted runtime":                                                {"server", "the runtime that currently receives messages is not loaded"},
	"live predecessor has a different admitted root":                                                      {"server", "the run receiving messages has a different source root"},
	"entity_snapshot_metadata_unproven":                                                                   {"records", ""},
	"selected_contract_route_recovery_unproven":                                                           {"records", ""},
	"selected-contract route resolution requires":                                                         {"records", ""},
	"source has no committed fork head":                                                                   {"records", ""},
	"publication feeds do not share one committed revision":                                               {"records", ""},
	"unsupported unrevisioned":                                                                            {"records", ""},
	"live fork source changed during paused readback":                                                     {"records", ""},
	"retained paused fork source":                                                                         {"records", ""},
}

func reportRunForkRefusal(ctx context.Context, req Request, opts RunForkHandlerOptions, beforePause bool, err error) error {
	if opts.ReadLanding == nil || failures.Normalize(err, "api", "run.fork").Class == failures.ClassOutcomeUncertain || hasRunForkWriteConflict(err) {
		return err
	}
	var app *ApplicationError
	var invalid *InvalidParamsError
	var details any
	var sentence string
	if errors.As(err, &app) {
		details = app.Details
		switch app.Code {
		case BundleUnavailableCode:
			sentence = "This server can't make the fork: the required flow files are not available. `swarm run list` shows the state of your runs."
		case BundleDataIntegrityErrorCode:
			sentence = forkRecordsRefusal(app.Code)
		}
	} else if errors.As(err, &invalid) {
		details = invalid.Details
	} else {
		sentence = runForkRefusalSentence(req.Params, err)
		if sentence == "" {
			return err
		}
	}
	source, _ := requiredUUIDParam(req.Params, "source_run_id")
	if source != "" {
		landing, found, readErr := opts.ReadLanding(ctx, source)
		if landing.RunID != "" {
			var state string
			switch {
			case found && readErr == nil && landing.State == runlifecycle.StatePaused:
				state = fmt.Sprintf("Run %s is now paused and answers nobody. Start it again with `swarm control continue %s`. Stored messages are then handled.", landing.RunID, landing.RunID)
			case found && readErr == nil && beforePause && landing.State == runlifecycle.StateLive:
				state = fmt.Sprintf("Run %s was not paused by this command.", landing.RunID)
			default:
				state = fmt.Sprintf("It isn't known whether run %s is paused. Check with `swarm run status %s`.", landing.RunID, landing.RunID)
			}
			sentence = strings.TrimSpace(sentence + "\n" + state)
		}
	}
	if sentence == "" {
		return err
	}
	if app == nil && invalid == nil {
		return &runForkReportedRefusal{error: err, remediation: sentence}
	}
	next, ok := details.(map[string]any)
	if !ok || next["remediation"] != nil {
		return err
	}
	next = maps.Clone(next)
	if next == nil {
		next = make(map[string]any)
	}
	next["remediation"] = sentence
	if app != nil {
		return NewApplicationError(app.Code, app.Retryable, next)
	}
	return NewInvalidParamsError(next)
}

func runForkRefusalSentence(params map[string]any, err error) string {
	var names []string
	for branch := err; branch != nil; branch = errors.Unwrap(branch) {
		if joined, ok := branch.(interface{ Unwrap() []error }); ok {
			leaves := joined.Unwrap()
			if len(leaves) != 1 {
				return ""
			}
			return runForkRefusalSentence(params, leaves[0])
		}
		if blocked, ok := strings.CutPrefix(branch.Error(), "selected-contract fork execution materialization blocked: "); ok {
			names = strings.Split(blocked, ",")
			break
		}
		for name := range forkRefusalReasons {
			if forkRefusalMatches(branch.Error(), name) {
				names = []string{name}
				break
			}
		}
		if len(names) != 0 {
			break
		}
	}
	var group string
	var why []string
	for i, raw := range names {
		names[i] = strings.TrimSpace(raw)
		reason, ok := forkRefusalReasons[names[i]]
		if !ok || (group != "" && reason.group != group) {
			return ""
		}
		group = reason.group
		why = append(why, reason.why)
	}
	switch group {
	case "point":
		sentence := "This run can't be forked at that point: " + strings.Join(why, "; ") + ". Choose another point."
		if params["at_start"] == true || params["fork_event_id"] != nil || params["publication_id"] != nil {
			sentence += " Or leave the point out, to try with the run as it is now."
		}
		return sentence
	case "files":
		return "The flow files and the work that is still waiting don't fit together: " + strings.Join(why, "; ") + ". Change the files, or choose another point."
	case "server":
		return "This server can't make the fork: " + strings.Join(why, "; ") + ". `swarm run list` shows the state of your runs."
	case "records":
		return forkRecordsRefusal(strings.Join(names, ", "))
	}
	return ""
}

func forkRefusalMatches(message, name string) bool {
	if name == "unsupported unrevisioned" {
		return forkUnrevisionedFacts.MatchString(message)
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

func forkRecordsRefusal(name string) string {
	return "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below.\n" + name + "\nhttps://github.com/division-sh/swarm/issues"
}
