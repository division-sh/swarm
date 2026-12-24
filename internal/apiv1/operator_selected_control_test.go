package apiv1

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/google/uuid"
)

type selectedControlRefusalFixture struct {
	runID     string
	bindingID string
	operation runfork.SelectedControl
	calls     int
}

func TestSelectedForkLiveOwedRefusalPreservesApplicationCodeAndDetails(t *testing.T) {
	runID, bindingID := uuid.NewString(), uuid.NewString()
	h := &Handler{registry: testRegistry(t)}
	for _, control := range []runfork.SelectedControl{runfork.ControlAgentDirective, runfork.ControlAgentRestart,
		runfork.ControlAgentReplay, runfork.ControlEventReplay, runfork.ControlMailboxDefer, runfork.ControlRunPause, runfork.ControlRunStop, runfork.ControlRunContinue} {
		for _, liveOwed := range []bool{false, true} {
			refusal := &runfork.SelectedForkControlUnsupported{
				RunID: runID, BindingID: bindingID, Operation: control, LiveOwed: liveOwed,
			}
			response := h.responseFromResult(Request{Method: string(control)}, nil, selectedForkControlAPIError(refusal)).Error
			code, _ := h.registry.ApplicationErrorCode("SELECTED_FORK_CONTROL_UNSUPPORTED")
			data := response.Data.(applicationErrorData)
			wantMessage := "Application error: SELECTED_FORK_CONTROL_UNSUPPORTED"
			wantRetryable := liveOwed && (control.IsOrdinaryAgentOrReplayControl() || control == runfork.ControlRunPause)
			wantCode := "SELECTED_FORK_CONTROL_UNSUPPORTED"
			switch {
			case liveOwed && control == runfork.ControlRunPause:
				wantMessage = "This fork is still working through what it took over and can't be paused yet. Nothing was changed. Try again later. Stopping `swarm serve` halts it too, together with everything else that runs there. After the next start the fork goes on. It fails if the stop cut off a call that may not be repeated."
			case liveOwed && control == runfork.ControlRunStop:
				wantCode = RunNotPausedCode
				code, _ = h.registry.ApplicationErrorCode(wantCode)
				wantMessage = "This fork is still working through what it took over and can't be stopped yet. Nothing was changed. Try again later. Stopping `swarm serve` halts it too, together with everything else that runs there. After the next start the fork goes on. It fails if the stop cut off a call that may not be repeated."
			case liveOwed && control.IsOrdinaryAgentOrReplayControl():
				wantMessage = "This fork is still finishing the work it took over from its source run. Nothing was changed. Try again later."
			}
			details := map[string]any{"run_id": runID, "binding_id": bindingID, "operation": control, "required_capability": "selected_fork_deferred_execution"}
			if response.Code != code || response.Message != wantMessage || data.Retryable != wantRetryable ||
				data.Code != wantCode || !reflect.DeepEqual(data.Details, details) {
				t.Fatalf("control %s/live_owed=%t: wrong refusal %+v", control, liveOwed, response)
			}
		}
	}
}

func (s *selectedControlRefusalFixture) RequireNormalControl(_ context.Context, runID string, operation runfork.SelectedControl) error {
	s.runID, s.operation = runID, operation
	s.calls++
	return &runfork.SelectedForkControlUnsupported{RunID: runID, BindingID: s.bindingID, Operation: operation}
}

func TestSelectedForkPublicControlRefusesBeforeLoadedAcquisitionOrMutation(t *testing.T) {
	runID := uuid.NewString()
	for _, method := range []string{"run.pause", "run.continue", "agent.restart", "agent.send_directive", "mailbox.decide", "mailbox.defer", "mailbox.begin_input", "mailbox.cancel_input"} {
		t.Run(method, func(t *testing.T) {
			owner := &selectedControlRefusalFixture{bindingID: uuid.NewString()}
			req := Request{Method: method, Params: map[string]any{"run_id": runID, "agent_id": "same-name", "directive": "must not execute"}}
			var err error
			// No mutation/controller dependencies are installed: reaching one is a
			// test failure, not an acceptable alternate refusal.
			switch method {
			case "run.pause":
				_, err = executeRunControl(context.Background(), req, RunControlHandlerOptions{SelectedForkControls: owner}, time.Now(), "pause")
			case "run.continue":
				_, err = executeRunControl(context.Background(), req, RunControlHandlerOptions{SelectedForkControls: owner}, time.Now(), "continue")
			case "agent.restart":
				_, err = executeAgentRestart(context.Background(), req, AgentControlHandlerOptions{SelectedForkControls: owner}, time.Now())
			case "agent.send_directive":
				_, err = executeAgentSendDirective(context.Background(), req, AgentControlHandlerOptions{SelectedForkControls: owner}, time.Now())
			case "mailbox.decide", "mailbox.defer", "mailbox.begin_input", "mailbox.cancel_input":
				err = decisionCardAPIError("card", owner.RequireNormalControl(context.Background(), runID, runfork.SelectedControl(method)))
			}
			var application *ApplicationError
			if !errors.As(err, &application) || application.Code != "SELECTED_FORK_CONTROL_UNSUPPORTED" || application.Retryable || owner.calls != 1 || owner.runID != runID || string(owner.operation) != method {
				t.Fatalf("wrong selected refusal: %v, owner=%+v", err, owner)
			}
		})
	}
}
