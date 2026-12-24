package apiv1

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

const unrevisionedEventFacts = "run 11111111-1111-1111-1111-111111111111 has unsupported unrevisioned entity_metadata facts; recreate the store and retry"

func TestForkRefusalUsesExactWordsAndCheckedLanding(t *testing.T) {
	const sourceID = "11111111-1111-1111-1111-111111111111"
	const landingID = "22222222-2222-2222-2222-222222222222"
	readErr := errors.New("test: landing observation unavailable")
	const paused = "Run " + landingID + " is now paused and answers nobody. Start it again with `swarm control continue " + landingID + "`. Stored messages are then handled."
	const notPaused = "Run " + landingID + " was not paused by this command."
	const unknown = "It isn't known whether run " + landingID + " is paused. Check with `swarm run status " + landingID + "`."
	const point = "This run can't be forked at that point: the timers at that point cannot be restored exactly. Choose another point."
	for _, tc := range []struct {
		name, reason, want string
		state              runlifecycle.State
		early, namedPoint  bool
		readErr            error
	}{
		{"point named", "timer_history_unproven", point + " Or leave the point out, to try with the run as it is now.\n" + notPaused, runlifecycle.StateLive, true, true, nil},
		{"point omitted", "timer_history_unproven", point + "\n" + notPaused, runlifecycle.StateLive, true, false, nil},
		{"files", "contract_frontier_route_unresolved", "The flow files and the work that is still waiting don't fit together: waiting work has no matching route in the selected files. Change the files, or choose another point.\n" + paused, runlifecycle.StatePaused, false, true, nil},
		{"server", "live predecessor requires its exact admitted runtime", "This server can't make the fork: the runtime that currently receives messages is not loaded. `swarm run list` shows the state of your runs.\n" + unknown, runlifecycle.StatePaused, false, false, readErr},
		{"records", "entity_snapshot_metadata_unproven", "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below.\nentity_snapshot_metadata_unproven\nhttps://github.com/division-sh/swarm/issues\n" + unknown, runlifecycle.StateLive, false, true, nil},
		{"unrevisioned records", unrevisionedEventFacts, "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below.\nunsupported unrevisioned\nhttps://github.com/division-sh/swarm/issues\n" + unknown, runlifecycle.StateLive, false, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := map[string]any{"source_run_id": sourceID}
			if tc.namedPoint {
				params["at_start"] = true
			}
			reads := 0
			opts := RunForkHandlerOptions{ReadLanding: func(_ context.Context, id string) (runlifecycle.LandingRun, bool, error) {
				if id != sourceID {
					t.Fatalf("landing read did not start with the source scope: %s", id)
				}
				reads++
				return runlifecycle.LandingRun{LiveRun: runlifecycle.LiveRun{RunID: landingID}, State: tc.state}, tc.readErr == nil, tc.readErr
			}}
			cause := errors.New(tc.reason)
			got := reportRunForkRefusal(t.Context(), Request{Params: params}, opts, tc.early, cause)
			var notice *runForkReportedRefusal
			if !errors.As(got, &notice) || notice.remediation != tc.want || !errors.Is(got, cause) || reads != 1 {
				t.Fatalf("refusal=%+v reads=%d, want %q", notice, reads, tc.want)
			}
		})
	}
}

func TestForkRefusalPreservesNamedAndUncertainOutcomes(t *testing.T) {
	const runID = "11111111-1111-1111-1111-111111111111"
	req := Request{Params: map[string]any{"source_run_id": runID}}
	reads := 0
	opts := RunForkHandlerOptions{ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
		reads++
		return runlifecycle.LandingRun{LiveRun: runlifecycle.LiveRun{RunID: runID}, State: runlifecycle.StateLive}, true, nil
	}}
	details := map[string]any{"reason": "existing pin mismatch"}
	app := NewApplicationError("DATA_PIN_CONFLICT", false, details)
	var got *ApplicationError
	if err := reportRunForkRefusal(t.Context(), req, opts, true, app); !errors.As(err, &got) || got.Code != app.Code || got.Retryable != app.Retryable {
		t.Fatalf("changed named refusal: %v", err)
	}
	fields, _ := got.Details.(map[string]any)
	if fields["reason"] != details["reason"] || fields["remediation"] != "Run "+runID+" was not paused by this command." || details["remediation"] != nil {
		t.Fatalf("changed original named details: %#v", got.Details)
	}
	for _, err := range []error{
		failures.WrapRunForkUnconfirmed(failures.RunForkExecutionFailure, failures.RunForkOutcomeReadback, errors.New("timer_history_unproven")),
		errors.Join(errors.New("timer_history_unproven"), errors.New("independent cleanup error")),
		errors.Join(errors.New(unrevisionedEventFacts), errors.New("independent cleanup error")),
		errors.New("unsupported unrevisioned " + unrevisionedEventFacts),
		errors.New(unrevisionedEventFacts + "; unrelated error"),
		errors.New("selected-contract fork execution materialization blocked: timer_history_unproven, unknown_blocker"),
	} {
		if got := reportRunForkRefusal(t.Context(), req, opts, false, err); got != err || strings.Contains(got.Error(), "now paused") {
			t.Fatalf("uncertain or unclassified fork error was rewritten: %v", got)
		}
	}
	if reads != 1 {
		t.Fatalf("uncertain or unclassified outcomes looked up landing: reads=%d", reads)
	}
}
