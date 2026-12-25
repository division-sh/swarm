package apiv1

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
)

const unrevisionedEventFacts = "run 11111111-1111-1111-1111-111111111111 has unsupported unrevisioned entity_metadata facts; recreate the store and retry"

func TestForkRefusalWireReasons(t *testing.T) {
	const prefix = "selected-contract fork execution materialization blocked: "
	const hidden = "unknown internal message content"
	timer := errors.New("timer_history_unproven")
	mapped := errors.Join(fmt.Errorf("%s: exact selected source is missing", BundleUnavailableCode), timer)
	root, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
	openRPC, _ := loadComplianceOpenRPC(t, complianceOpenRPCPath(repoRoot(t)))
	validator := newOpenRPCResultSchemaValidator(t, openRPC)
	for _, tc := range []struct {
		name               string
		err                error
		names              []any
		contains, excludes string
	}{
		{"records_point", errors.Join(errors.New(prefix+"timer_history_unproven, entity_snapshot_metadata_unproven"), errors.New(hidden)), []any{"entity_snapshot_metadata_unproven", "timer_history_unproven", "unlisted"}, forkRecordsLead, "Choose another point"},
		{"point_files", errors.New(prefix + "contract_frontier_route_unresolved, timer_history_unproven, timer_history_unproven"), []any{"timer_history_unproven", "contract_frontier_route_unresolved"}, "Choose another point. Or leave the point out", "The records"},
		{"unlisted", errors.New(hidden), []any{"unlisted"}, "internal error\n", hidden},
		{"mapped", mapped, []any{"timer_history_unproven", BundleUnavailableCode}, "required flow files are not available", "exact selected source is missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := RunForkHandlerOptions{
				Availability: &recordingRunForkAvailability{rows: map[string]runbundle.Availability{runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, root.Admission())}},
				Operations:   newRecordingRunForkOperations(),
				Executor:     &recordingRunForkExecutor{selectedSource: root, err: tc.err},
				ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
					return runlifecycle.LandingRun{}, false, nil
				},
			}
			handler := testHandler(t, Options{AuthTokens: []string{testToken}, Handlers: OperatorRunForkHandlers(opts)})
			resp := rpcCall(t, handler, fmt.Sprintf(`{"jsonrpc":"2.0","id":"fork","method":"run.fork","params":{"source_run_id":%q,"fork_event_id":%q}}`, runForkTestSourceRunID, runForkTestEventID))
			if resp.Error == nil {
				t.Fatal("expected a refusal")
			}
			data := asMap(t, resp.Error.Data)
			details := asMap(t, data["details"])
			notice, _ := details["remediation"].(string)
			if !reflect.DeepEqual(details["reasons"], tc.names) || !strings.Contains(notice, tc.contains) || strings.Contains(notice, tc.excludes) || strings.Contains(compactJSON(details), hidden) {
				t.Fatalf("wire details = %#v, want names %v and safe remediation", details, tc.names)
			}
			if tc.name == "mapped" {
				validator.validateMethodErrorData(t, "run.fork", resp.Error.Code, data)
				if data["code"] != BundleUnavailableCode || data["retryable"] != false || details["reason"] != mapped.Error() || details["event_id"] != runForkTestEventID || details["run_id"] != runForkTestSourceRunID {
					t.Fatalf("mapped error identity or details changed: %#v", data)
				}
			} else if resp.Error.Code != codeInternalError || asMap(t, asMap(t, details["failure"])["detail"])["code"] != "unclassified_runtime_error" {
				t.Fatalf("internal error identity changed: %#v", resp.Error)
			}
		})
	}
}

func TestForkRefusalTypedSourcesAndLostPause(t *testing.T) {
	const landing = "22222222-2222-2222-2222-222222222222"
	const unknown = "It isn't known whether run " + landing + " is paused. Check with `swarm run status " + landing + "`."
	req := Request{Params: map[string]any{"source_run_id": runForkTestSourceRunID}}
	opts := RunForkHandlerOptions{ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
		return runlifecycle.LandingRun{LiveRun: runlifecycle.LiveRun{RunID: landing}, State: runlifecycle.StatePaused}, true, nil
	}}
	for _, tc := range []struct {
		code, want string
	}{
		{runfork.RefusalSourceWorkUnavailable, "it can't tell which work of this run is still running"},
		{runfork.RefusalPauseReadFailed, "it couldn't check whether the run is still paused"},
		{runfork.RefusalSourceNoLongerPaused, "the run was continued or stopped while the fork was being made"},
		{runfork.RefusalStartProjectionAbsent, forkRecordsLead},
		{runfork.RefusalStartProjectionRead, "it couldn't read how the run started"},
		{runlifecycle.DispatchPausedControlMissing, forkRecordsLead},
	} {
		t.Run(tc.code, func(t *testing.T) {
			cause := errors.New("same private diagnostic for all cases")
			var err error = &runfork.RefusalError{Name: tc.code, Cause: cause}
			if tc.code == runlifecycle.DispatchPausedControlMissing {
				err = &runlifecycle.DispatchRecordsError{Name: tc.code, Cause: cause}
			}
			report := reportRunForkRefusal(t.Context(), req, opts, false, err, nil).(*runForkReportedRefusal)
			if !reflect.DeepEqual(report.reasons, []string{tc.code}) || !strings.Contains(report.remediation, tc.want) || strings.Contains(report.remediation, cause.Error()) {
				t.Fatalf("unexpected report: %q, reasons %v", report.remediation, report.reasons)
			}
			if tc.code == runfork.RefusalSourceNoLongerPaused && !strings.HasSuffix(report.remediation, unknown) {
				t.Fatalf("lost pause was reported as checked: %s", report.remediation)
			}
		})
	}
}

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
			got := reportRunForkRefusal(t.Context(), Request{Params: params}, opts, tc.early, cause, nil)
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
	if err := reportRunForkRefusal(t.Context(), req, opts, true, app, nil); !errors.As(err, &got) || got.Code != app.Code || got.Retryable != app.Retryable {
		t.Fatalf("changed named refusal: %v", err)
	}
	fields, _ := got.Details.(map[string]any)
	if fields["reason"] != details["reason"] || fields["remediation"] != "Application error: DATA_PIN_CONFLICT\nRun "+runID+" was not paused by this command." || details["remediation"] != nil {
		t.Fatalf("changed original named details: %#v", got.Details)
	}
	uncertain := failures.WrapRunForkUnconfirmed(failures.RunForkExecutionFailure, failures.RunForkOutcomeReadback, errors.New("timer_history_unproven"))
	for _, err := range []error{
		uncertain,
		errors.Join(failures.New(failures.ClassTargetUnreachable, "contract_frontier_route_unresolved", "run-fork", "prepare", nil), uncertain),
		errors.Join(errors.New(unrevisionedEventFacts), context.Canceled),
		errors.Join(errors.New(unrevisionedEventFacts), failures.MarkRunForkPublicationConflict(errors.New("prior writer conflict"))),
	} {
		if got := reportRunForkRefusal(t.Context(), req, opts, false, err, nil); got != err {
			t.Fatalf("uncertain fork error was rewritten: %v", got)
		}
	}
	if reads != 1 {
		t.Fatalf("uncertain outcomes looked up landing: reads=%d", reads)
	}
}

func TestForkRefusalGroupingAndMissingLanding(t *testing.T) {
	const point = "This run can't be forked at that point: the timers at that point cannot be restored exactly. Choose another point."
	const files = "The flow files and the work that is still waiting don't fit together: waiting work has no matching route in the selected files. Change the files, or choose another point."
	const unpaused = "No run was paused by this command."
	const unknown = "It isn't known which run receives your messages, or whether it is paused. `swarm run list` shows the state of your runs."
	const records = "Swarm can't confirm its own records of this run, so it made no fork. Don't delete anything. Please report this with the name below.\n"
	const report = "\nhttps://github.com/division-sh/swarm/issues"
	timer := errors.New("timer_history_unproven")
	unlisted := errors.New("unclassified native text, not for the caller")
	noLanding := RunForkHandlerOptions{ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
		return runlifecycle.LandingRun{}, false, nil
	}}
	for _, tc := range []struct {
		name  string
		err   error
		early bool
		want  string
	}{
		{"records precedence", errors.Join(timer, errors.New(unrevisionedEventFacts), unlisted, errors.New("entity_snapshot_metadata_unproven"), errors.New(unrevisionedEventFacts)), true, records + "unsupported unrevisioned, entity_snapshot_metadata_unproven" + report + "\n" + unpaused},
		{"point files", errors.New("selected-contract fork execution materialization blocked: contract_frontier_route_unresolved, timer_history_unproven, timer_history_unproven"), false, point + "\n" + files + "\n" + unknown},
		{"unlisted after point", errors.Join(unlisted, timer), true, point + "\ninternal error\n" + unpaused},
		{"unlisted alone", unlisted, false, "internal error\n" + unknown},
		{"unrevisioned lookalike", errors.New("unsupported unrevisioned " + unrevisionedEventFacts), false, "internal error\n" + unknown},
		{"unrevisioned suffix lookalike", errors.New(unrevisionedEventFacts + "; unrelated error"), false, "internal error\n" + unknown},
		{"captured construction", errors.New("fixed constructor and selector have foreign source bundles"), false, records + "fixed constructor" + report + "\n" + unknown},
		{"captured receiver", errors.New("fixed receiver lacks structural parent"), false, records + "fixed receiver" + report + "\n" + unknown},
		{"captured selector", errors.New("fixed selector has no exact constructed source"), false, records + "fixed selector" + report + "\n" + unknown},
		{"captured topology", errors.New("fixed topology lost captured constructor"), false, records + "fixed topology" + report + "\n" + unknown},
		{"captured create", errors.New("historical create selector does not own the captured constructor"), false, records + "historical create selector does not own the captured constructor" + report + "\n" + unknown},
		{"corrupt activation frontier", errors.New("fork activation source revision frontier is corrupt; recreate the store and retry"), false, records + "fork activation source revision frontier is corrupt" + report + "\n" + unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := Request{Params: map[string]any{"source_run_id": runForkTestSourceRunID}}
			err := reportRunForkRefusal(t.Context(), req, noLanding, tc.early, tc.err, nil)
			var notice *runForkReportedRefusal
			if !errors.Is(err, tc.err) || !errors.As(err, &notice) || notice.remediation != tc.want {
				t.Fatalf("report: %+v, want %q", notice, tc.want)
			}
		})
	}
}

func TestForkRefusalMissingSourceBeforePauseDoesNotReadLanding(t *testing.T) {
	opts := RunForkHandlerOptions{
		Availability: &recordingRunForkAvailability{err: runbundle.ErrRunNotFound},
		Operations:   newRecordingRunForkOperations(),
		Executor:     &recordingRunForkExecutor{},
		ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
			t.Fatal("a nonexistent source cannot identify the message landing")
			return runlifecycle.LandingRun{}, false, nil
		},
	}
	req := Request{ActorTokenID: "test-agent", Params: map[string]any{"source_run_id": runForkTestSourceRunID}}
	_, err := executeRunFork(t.Context(), req, opts, time.Time{})
	var app *ApplicationError
	if !errors.As(err, &app) || app.Code != RunNotFoundCode {
		t.Fatalf("missing source returned %v", err)
	}
	details := asMap(t, app.Details)
	if details["remediation"] != "Application error: RUN_NOT_FOUND\nNo run was paused by this command." || details["run_id"] != runForkTestSourceRunID {
		t.Fatalf("missing source details = %#v", details)
	}
}

func TestForkRefusalKeepsUnderlyingReasonsThroughAPIMapping(t *testing.T) {
	root, _ := sourceartifactfixture.Rooted(t, "selected-target", runForkTestArtifact)
	cause := errors.Join(NewApplicationError(BundleUnavailableCode, false, map[string]any{"reason": "selected bundle missing"}), errors.New("timer_history_unproven"))
	opts := RunForkHandlerOptions{
		Availability: &recordingRunForkAvailability{rows: map[string]runbundle.Availability{runForkTestSourceRunID: runForkAvailable(runForkTestSourceRunID, root.Admission())}},
		Operations:   newRecordingRunForkOperations(),
		Executor:     &recordingRunForkExecutor{selectedSource: root, err: cause},
		ReadLanding: func(context.Context, string) (runlifecycle.LandingRun, bool, error) {
			return runlifecycle.LandingRun{}, false, nil
		},
	}
	req := Request{ActorTokenID: "test-agent", RequestHash: "exact-transport-hash", Params: map[string]any{"source_run_id": runForkTestSourceRunID}}
	_, err := executeRunFork(t.Context(), req, opts, time.Time{})
	var app *ApplicationError
	if !errors.As(err, &app) || app.Code != BundleUnavailableCode || app.Retryable {
		t.Fatalf("changed mapped error: %v", err)
	}
	const want = "This run can't be forked at that point: the timers at that point cannot be restored exactly. Choose another point.\nThis server can't make the fork: the required flow files are not available. `swarm run list` shows the state of your runs.\nIt isn't known which run receives your messages, or whether it is paused. `swarm run list` shows the state of your runs."
	details := asMap(t, app.Details)
	if details["remediation"] != want || details["reason"] != "selected bundle missing" {
		t.Fatalf("refusal details = %#v, want %q", details, want)
	}
}

func TestForkEndReadbackControlsRefusalInsteadOfAnInnerError(t *testing.T) {
	req := Request{Method: "run.fork", Params: map[string]any{"source_run_id": runForkTestSourceRunID}}
	retiring := errors.New("dynamic flow runtime readiness retains predecessor retirement")
	if got, _ := runfork.NewPreactivationFailure(retiring).PreactivationReason(); got != "earlier work was still stopping" {
		t.Fatalf("lost standalone retirement: %q", got)
	}
	cause := errors.Join(retiring, runfork.MarkForkFailureSeat(errors.New("private publication error"), runfork.ForkPublishInput),
		runfork.MarkForkFailureSeat(NewApplicationError(BundleUnavailableCode, false, nil), runfork.ForkActivateChild))
	failure := runfork.NewPreactivationFailure(cause)
	notice := reportEndedFork(t.Context(), req, RunForkHandlerOptions{}, runfork.ForkOperationRecord{Status: runfork.ForkOperationFailed, Failure: &failure}, cause)
	reply := (&Handler{}).responseFromResult(req, nil, notice)
	wire := requireRPCFailure(t, reply.Error, failures.ClassInternalFailure, "run_fork_failed")
	if wire.Retryable || reply.Error.Code != codeInternalError {
		t.Fatal("a confirmed fork end must not be retryable")
	}
	if !strings.HasPrefix(notice.(*runForkReportedRefusal).remediation, "The fork failed: "+runfork.ForkPublishInput+"; "+runfork.ForkActivateChild+".") || !errors.Is(notice, retiring) {
		t.Fatal("joined refusal redacted or collapsed a known cause")
	}
}

func TestKnownForkUncertaintyWireBothReadbackCuts(t *testing.T) {
	for _, mode := range []string{"loaded_then_missing", "settlement_failed", "read_failed"} {
		t.Run(mode, func(t *testing.T) {
			ops := newRecordingRunForkOperations()
			req := runForkOperationTestRequest("held-key", "exact-held-hash")
			request := runfork.ForkOperationRequest{OperationID: runForkTestForkRunID, Actor: "bearer_token:" + req.ActorTokenID,
				IdempotencyKey: "held-key", TransportHash: req.RequestHash, SourceRunID: runForkTestSourceRunID,
				ForkEventID: runForkTestEventID, TargetBundleHash: runForkTestBundleHash, TargetRootReference: apiArtifactRoot(t, runForkTestArtifact).Reference(),
				ContractSelection: runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeSelectedContracts}}
			if err := ops.activate(request, runForkActivatedTestResult()); err != nil {
				t.Fatal(err)
			}
			record := ops.byID[request.OperationID]
			record.Status, record.Result = runfork.ForkOperationMaterialized, nil
			ops.byID[request.OperationID] = record
			opts := RunForkHandlerOptions{Operations: ops, Availability: &recordingRunForkAvailability{}, Executor: &recordingRunForkExecutor{
				execute: func(context.Context, RunForkExecutionRequest) (RunForkExecutionResult, error) {
					switch mode {
					case "loaded_then_missing":
						clear(ops.byKey)
						return RunForkExecutionResult{}, nil
					case "read_failed":
						ops.readErr = context.DeadlineExceeded
					}
					return RunForkExecutionResult{}, failures.New(failures.ClassOutcomeUncertain, "effect_recovery_outcome_unconfirmed", "test", "settle", nil)
				},
			}}
			_, err := executeRunFork(t.Context(), req, opts, time.Time{})
			rpcErr := (&Handler{}).responseFromResult(req, nil, err).Error
			wire := requireRPCFailure(t, rpcErr, failures.ClassOutcomeUncertain, "run_fork_commit_unconfirmed")
			if wire.Retryable || !strings.Contains(wire.Message, "Do not fork again yet:") ||
				!strings.HasSuffix(wire.Message, "Please report this with the whole message and your Swarm version:\nhttps://github.com/division-sh/swarm/issues") {
				t.Fatalf("unexpected uncertain advice: %+v", wire)
			}
		})
	}
}
