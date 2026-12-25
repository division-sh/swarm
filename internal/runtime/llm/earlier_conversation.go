package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"

	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

// EarlierConversationTooLong is the failure code of a new session whose earlier conversation the model can't hold.
const EarlierConversationTooLong = "earlier_conversation_too_long"

// continuesFromAnotherProvider reports whether the session's last confirmed turn was made with another provider,
// and then drops the head from before it. That turn decides, never a missing head: Claude Code's own lost session stays refused.
func (r *ClaudeCLIRuntime) continuesFromAnotherProvider(ctx context.Context, s *Session, resolved resolvedMemoryExecution) (bool, error) {
	if !resolved.Enabled() {
		return false, nil
	}
	if s.TurnCount == 0 {
		// A fork's agent has a copied conversation, never one of Claude Code's, and no turn of its own yet.
		return slices.ContainsFunc(s.Messages, func(m Message) bool { return m.Role == "user" && m.RuntimeContext == "" }), nil
	}
	adapter, err := runtimeeffects.SessionTurnAdapter(runtimeeffects.WithController(ctx, r.completionController), s.ID, s.TurnCount)
	if err != nil || adapter == claudeCLICompletionAdapter {
		return false, err
	}
	if adapter == "" {
		return false, claudeHeadMissing(s)
	}
	s.ProviderSessionID = ""
	return true, nil
}

func claudeHeadMissing(s *Session) error {
	return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "claude_provider_head_missing", "claude-cli-adapter", "continue_session", map[string]any{"session_id": s.ID})
}

func claudeContinuationPrompt(s *Session, prompt string, elsewhere bool) (string, error) {
	if elsewhere {
		return withEarlierConversation(s, prompt)
	}
	if s.TurnCount > 0 && strings.TrimSpace(s.ProviderSessionID) == "" {
		return "", claudeHeadMissing(s)
	}
	return prompt, nil
}

// earlierConversationFailure names Claude Code's own refusal of a prompt that is too long. Nothing ran for it.
func earlierConversationFailure(err error) error {
	failure := claudeAttemptFailure(err)
	if failure == nil || !failure.promptTooLong {
		return err
	}
	failure.state = runtimeeffects.StateTerminalFailure
	failure.err = runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, EarlierConversationTooLong, "claude-cli-adapter", "continue_session", nil, failure.err)
	return failure
}

// claudeSaidPromptTooLong reads only Claude Code's result, never other output that may mention the words.
// After more than one turn a tool may already have run, so that is no refusal of the prompt.
func claudeSaidPromptTooLong(raw []byte) bool {
	for _, line := range bytes.Split(raw, []byte("\n")) {
		var result struct {
			Type           string `json:"type"`
			IsError        bool   `json:"is_error"`
			Turns          *int   `json:"num_turns"`
			Result         string `json:"result"`
			TerminalReason string `json:"terminal_reason"`
		}
		if json.Unmarshal(line, &result) == nil && result.Type == "result" && result.IsError && result.Turns != nil && *result.Turns >= 0 && *result.Turns <= 1 &&
			(result.TerminalReason == "prompt_too_long" || strings.TrimSpace(result.Result) == "Prompt is too long") {
			return true
		}
	}
	return false
}

// claudeCallRefused reports whether the call's outcome is known: Claude Code refused it, and nothing ran.
func claudeCallRefused(err error) bool {
	failure := claudeAttemptFailure(err)
	return failure != nil && failure.state == runtimeeffects.StateTerminalFailure
}

// withEarlierConversation puts what was said with another provider before the new message.
// Each entry is one line of JSON, so a speaker's own words can't pass for another entry.
func withEarlierConversation(session *Session, prompt string) (string, error) {
	type toolCall struct {
		Name      string `json:"name"`
		Arguments any    `json:"arguments,omitempty"`
	}
	type entry struct {
		From      string     `json:"from"`
		Text      string     `json:"text,omitempty"`
		ToolCalls []toolCall `json:"tool_calls,omitempty"`
	}
	var entries []entry
	// A summary holds only for the model it was made with, so all the messages go in, also those it covers.
	for _, message := range session.Messages {
		item := entry{From: message.Role, Text: message.Content}
		switch {
		case message.RuntimeContext != "":
			item.From = "swarm"
		case message.Role == "assistant":
			item.From = "you"
		case message.Role == "tool":
			if results := providerToolResults(message.Content); len(results) != 0 {
				var texts []string
				for _, result := range results {
					texts = append(texts, result.Payload)
				}
				item.Text = strings.Join(texts, "\n")
			}
		}
		for _, call := range message.ToolCalls {
			item.ToolCalls = append(item.ToolCalls, toolCall{Name: call.Name, Arguments: call.Arguments})
		}
		entries = append(entries, item)
	}
	var out strings.Builder
	out.WriteString("The conversation so far, one JSON object per line, oldest first. Its tool calls are done: don't repeat them.\n")
	for _, item := range entries {
		line, err := json.Marshal(item)
		if err != nil {
			return "", err
		}
		out.Write(line)
		out.WriteString("\n")
	}
	out.WriteString("End of the conversation so far. The new message:\n")
	out.WriteString(prompt)
	return out.String(), nil
}
