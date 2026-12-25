package llm

import (
	"errors"
	"strings"
	"testing"

	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

func TestEarlierConversationIsTooLongOnlyByClaudesOwnResult(t *testing.T) {
	for _, tc := range []struct {
		name, stdout, stderr string
		class                runtimefailures.Class
		tooLong              bool
	}{
		{"result", `{"type":"system","subtype":"init"}` + "\n" + `{"type":"result","is_error":true,"num_turns":1,"result":"Prompt is too long"}`, "", runtimefailures.ClassConnectorFailure, true},
		{"reason", `{"type":"result","is_error":true,"num_turns":1,"terminal_reason":"prompt_too_long"}`, "", runtimefailures.ClassConnectorFailure, true},
		{"negative_turns", `{"type":"result","is_error":true,"num_turns":-1,"terminal_reason":"prompt_too_long"}`, "", runtimefailures.ClassConnectorFailure, false},
		{"after_a_tool", `{"type":"result","is_error":true,"num_turns":2,"terminal_reason":"prompt_too_long"}`, "", runtimefailures.ClassConnectorFailure, false},
		{"timeout_with_text", "", "Prompt is too long", runtimefailures.ClassTimeout, false},
		{"plain_text", "Prompt is too long", "Input is too long", runtimefailures.ClassConnectorFailure, false},
		{"answer", `{"type":"result","is_error":false,"num_turns":1,"result":"Prompt is too long"}`, "", runtimefailures.ClassConnectorFailure, false},
		{"other_error", `{"type":"result","is_error":true,"num_turns":1,"result":"I was told: Prompt is too long"}`, "", runtimefailures.ClassConnectorFailure, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cause := runtimefailures.New(tc.class, "claude_cli_process_failed", "claude-cli-adapter", "run", nil)
			evidence := map[string]any{"stdout": tc.stdout, "stderr": tc.stderr}
			err := earlierConversationFailure(retainClaudeFailureObservations(&claudeCompletionAttemptFailure{state: runtimeeffects.StateOutcomeUncertain, err: cause, operation: "wait", evidence: evidence}, []byte(tc.stdout)))
			failure, ok := runtimefailures.As(err)
			if !ok || !errors.Is(err, cause) {
				t.Fatalf("lost the cause: %v", err)
			}
			if said := failure.Failure.Detail.Code == EarlierConversationTooLong; said != tc.tooLong || claudeCallRefused(err) != tc.tooLong {
				t.Fatalf("too long=%v refused=%v, want %v: %v", said, claudeCallRefused(err), tc.tooLong, err)
			}
			if uncertain := failure.Failure.Class == runtimefailures.ClassOutcomeUncertain; uncertain == tc.tooLong {
				t.Fatalf("uncertain=%v: %v", uncertain, err)
			}
		})
	}
}

func TestEarlierConversationBringsMessagesInsteadOfTheirSummary(t *testing.T) {
	session := &Session{
		Messages:           []Message{{Role: "user", Content: "first"}, {Role: "assistant", Content: "second"}, {Role: "user", Content: "third"}},
		ContextCheckpoints: []ContextCompactionCheckpoint{{Method: "platform_summary", Summary: "made for another model", CoveredMessages: 2, FirstKeptMessage: 2}},
	}
	text, err := withEarlierConversation(session, "fourth")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`{"from":"user","text":"first"}`, `{"from":"you","text":"second"}`, `{"from":"user","text":"third"}`, "End of the conversation so far. The new message:", "fourth"}
	if got := strings.Split(text, "\n")[1:]; strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("got %q, want %q", got, want)
	}
}
