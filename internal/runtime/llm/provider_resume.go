package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/agentframe"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

func resumeMismatch(call *managedProviderCall) error {
	return runtimefailures.NewDetail("effect_recovery_outcome_unconfirmed", "llm-conversation", "compare_provider_resume",
		map[string]any{"changed_files": call.resume.Journal.SourceHash != call.frame.Session.SourceArtifact.Hash})
}

func freezeManagedProviderInput(session *Session, call *managedProviderCall, contract ProviderContract) error {
	if call == nil {
		return nil
	}
	messages, err := json.Marshal(append(append([]Message(nil), session.Messages...), call.message))
	if err != nil {
		return err
	}
	rawContract, err := json.Marshal(contract)
	if err != nil {
		return err
	}
	call.frozen = &runtimeeffects.ProviderCall{SessionID: session.ID, TurnCount: session.TurnCount,
		Memory: session.Memory, Messages: messages, ProviderContract: rawContract}
	if call.resume != nil {
		old := call.resume.Journal.Call
		if !bytes.Equal(messages, old.Messages) || !bytes.Equal(rawContract, old.ProviderContract) || session.TurnCount != old.TurnCount {
			return resumeMismatch(call)
		}
		call.frozen.PredecessorAttemptID = call.resume.Journal.AttemptID
	}
	return nil
}

func managedHTTPProviderCall(payload []byte, request *http.Request, managed *managedProviderCall) (runtimeeffects.ProviderCall, error) {
	if managed.frozen == nil {
		return runtimeeffects.ProviderCall{}, fmt.Errorf("managed HTTP provider call requires frozen input")
	}
	call := *managed.frozen
	headers := make(map[string]string)
	for name, values := range request.Header {
		name = strings.ToLower(name)
		if name == "authorization" || name == "x-api-key" {
			continue
		}
		if len(values) != 1 {
			return runtimeeffects.ProviderCall{}, fmt.Errorf("provider call semantic header must have one exact value")
		}
		headers[name] = values[0]
	}
	call.Request = runtimeeffects.ProviderCallRequest{Method: request.Method, Destination: request.URL.String(), Headers: headers, Body: append([]byte(nil), payload...)}
	if managed.resume != nil {
		fingerprint, err := call.Request.Fingerprint()
		if err != nil {
			return runtimeeffects.ProviderCall{}, err
		}
		previous, err := managed.resume.Journal.Call.Request.Fingerprint()
		if err != nil || previous != fingerprint {
			return runtimeeffects.ProviderCall{}, resumeMismatch(managed)
		}
	}
	return call, nil
}

func bindFrozenContextCheckpoint(session *Session, managed *managedProviderCall) error {
	if managed == nil || managed.frozen == nil {
		return nil
	}
	checkpointID := ""
	if len(session.ContextCheckpoints) != 0 {
		checkpointID = session.ContextCheckpoints[len(session.ContextCheckpoints)-1].ID
	}
	if managed.resume != nil && managed.resume.Journal.Call.ContextCheckpointID != checkpointID {
		return contextCompactionLimitation("frozen_checkpoint_identity_changed")
	}
	managed.frozen.ContextCheckpointID = checkpointID
	return nil
}

func (c *Conversation) recoverInterruptedProviderCall(ctx context.Context, previous *Response) (*Response, bool, error) {
	controller, ok := runtimeeffects.ControllerFromContext(ctx)
	if !ok {
		return nil, false, nil
	}
	recovery, found, err := controller.LoadProviderCallResume(ctx, c.Session.ID, c.Session.Memory)
	if err != nil || !found {
		return nil, found, err
	}
	var messages []Message
	if err := json.Unmarshal(recovery.Journal.Call.Messages, &messages); err != nil || len(messages) == 0 {
		return nil, true, fmt.Errorf("provider resume conversation input is invalid")
	}
	if c.seed == nil {
		return nil, true, fmt.Errorf("provider resume session contract is missing")
	}
	if c.causalEvent == nil || recovery.Frame.Turn.Event.ID != c.causalEvent.ID() {
		return nil, true, fmt.Errorf("provider resume causal event differs from its delivery")
	}
	// The cut-off request belongs to the model it was written for.
	if recovery.Frame.Session.Provider != c.seed.ProviderSelection() {
		return nil, true, runtimefailures.NewDetail("effect_recovery_outcome_unconfirmed", "llm-conversation", "compare_provider_resume",
			map[string]any{"changed_files": false})
	}
	message, err := renderManagedMessage(recovery.Frame, *c.seed, *c.causalEvent)
	last := messages[len(messages)-1]
	if err != nil || last.Role != message.Role || last.Content != message.Content || len(last.ToolCalls) != 0 {
		return nil, true, fmt.Errorf("provider resume input differs from its frozen frame")
	}
	c.Session.Messages = append([]Message(nil), messages[:len(messages)-1]...)
	c.Session.TurnCount = recovery.Journal.Call.TurnCount
	c.Messages, c.TurnCount = append([]Message(nil), c.Session.Messages...), c.Session.TurnCount
	draft := agentframe.TurnDraft{Kind: recovery.Frame.Turn.Kind, Event: *c.causalEvent,
		ParentFrameID: recovery.Frame.Turn.ParentFrameID}
	if draft.Kind == agentframe.TurnToolContinuation {
		continuation, err := agentframe.NewToolContinuation(draft.ParentFrameID, recovery.Frame.Turn.ToolResult)
		if err != nil {
			return nil, true, err
		}
		draft = continuation.Draft(*c.causalEvent)
	} else if c.Session.Memory.Enabled {
		// The stored history gains a staged result only with the turn's first
		// settled call.
		c.Session.pendingAsync = c.pendingAsync
	}
	response, err := c.continueManagedProviderCall(ctx, draft, previous, &recovery)
	return response, true, err
}
