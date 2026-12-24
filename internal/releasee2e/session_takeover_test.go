package releasee2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestSessionTakeoverPreservesNewMessagesBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, scenario := range []string{"one", "burst", "webhook", "grace", "second_kill", "tool", "stateless", "lost_session"} {
				if scenario == "lost_session" && backend != "postgres" {
					continue
				}
				t.Run(scenario, func(t *testing.T) {
					proveSessionTakeover(t, binary, filepath.Join(root, backend, scenario), backend, scenario)
				})
			}
		})
	}
}

func proveSessionTakeover(t *testing.T, binary, dir, backend, scenario string) {
	t.Helper()
	const secret = "session-restart-signing"
	ctx, cancel := context.WithTimeout(t.Context(), fullLifecycleRunLimit)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	late := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var effects atomic.Int32
	var uncertain atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/marker" {
			t.Errorf("unexpected tool request: %s %s", r.Method, r.URL.Path)
		}
		if effects.Add(1) == 1 {
			close(entered)
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"receipt":"once"}`)
	}))
	defer tool.Close()
	model := startReleaseModel(t, "restart-model-key", func(req releaseModelRequest) (releaseModelReply, error) {
		var input struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(req.Body, &input); err != nil || len(input.Messages) == 0 {
			return releaseModelReply{}, fmt.Errorf("invalid model request: %v", err)
		}
		last := input.Messages[len(input.Messages)-1]
		t.Logf("call %d: %s %s", req.Number, last.Role, last.Content)
		if last.Role == "tool" && strings.Contains(last.Content, "external_effect_replay_outcome_uncertain") {
			uncertain.Add(1)
		}
		reply := releaseModelReply{ID: fmt.Sprintf("reply-%d", req.Number), Model: "fixture", Text: fmt.Sprintf("answer-%d", req.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if req.Number == 1 {
			if scenario == "tool" {
				reply.Text = ""
				reply.Tools = []releaseModelToolCall{{ID: "once", Name: "record_marker", Arguments: json.RawMessage(`{"message":"cut"}`)}}
			} else {
				close(entered)
				<-release
				close(late)
			}
		}
		return reply, nil
	})
	defer unblock()
	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, secret, handedOffRestartCut{})
	writeSessionTakeoverFlow(t, spec.Source, tool.URL, scenario != "stateless")
	start := func() *releaseServeProcess {
		t.Helper()
		p := startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve readiness: %v\n%s", err, p.output.String())
		}
		return p
	}
	p := start()
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
	send := func(customer, note string) {
		t.Helper()
		var receipt struct {
			ID string `json:"event_id"`
		}
		err := p.rpc.call(ctx, "event.publish", map[string]any{
			"run_id": run, "event_name": "account.asked", "idempotency_key": note,
			"payload": map[string]any{"account_id": customer, "note": note},
		}, &receipt)
		if err != nil || receipt.ID == "" {
			t.Fatalf("publish %s: %+v %v", note, receipt, err)
		}
	}
	send("first", "cut")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatalf("first turn did not reach its cut: %s", p.output.String())
	}
	var interrupted goldenEvent
	if scenario == "second_kill" {
		events, err := listGoldenEvents(ctx, p.rpc, run)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			if event.EventName == "account.ready" && event.Payload["note"] == "cut" {
				if interrupted.EventID != "" || len(event.Deliveries) != 1 {
					t.Fatalf("ambiguous interrupted event: %+v", event)
				}
				interrupted = event
			}
		}
		if interrupted.EventID == "" || interrupted.Deliveries[0].DeliveryID == "" || interrupted.Deliveries[0].Status != "in_progress" {
			t.Fatalf("missing original in-flight delivery: %+v", interrupted)
		}
		// Hold dispatch on the middle boot, not the recovery of the old call.
		pausedControl(t, spec, p, "control", "pause", "--all")
	}
	kill := func() {
		t.Helper()
		if err := p.killAndWait(goldenShutdownGrace); err != nil || p.waitError() == nil {
			t.Fatalf("kill: %v, process %v", err, p.waitError())
		}
	}
	if scenario == "grace" {
		err := p.signalAndWait(syscall.SIGTERM, goldenShutdownGrace+10*time.Second)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(p.output.String(), "shutdown incomplete: grace expired before accepted work and cleanup joined") {
			t.Fatalf("held turn did not exceed graceful shutdown: %v\n%s", err, p.output.String())
		}
		t.Log("joined exit 1: shutdown incomplete: grace expired before accepted work and cleanup joined")
	} else if scenario == "lost_session" {
		if err := store.endRetainedProcessSession(ctx); err != nil {
			t.Fatalf("cut retained session: %v", err)
		}
		select {
		case <-p.exited:
			if p.waitError() == nil || !strings.Contains(p.output.String(), "This serve can no longer verify project ownership and is shutting down.") {
				t.Fatalf("ownership loss: %v\n%s", p.waitError(), p.output.String())
			}
		case <-ctx.Done():
			t.Fatal("old server did not exit after session loss")
		}
		p = start()
		unblock()
		<-late
		t.Log("old model response released after successor readiness")
	} else {
		kill()
	}
	if scenario != "lost_session" {
		unblock()
		p = start()
	}
	if scenario == "second_kill" {
		pausedControl(t, spec, p, "control", "continue", "--all")
		var health struct {
			Alive, Ready bool
			Restart      bool `json:"restart_required"`
		}
		if err := p.rpc.call(ctx, "health.check", map[string]any{}, &health); err != nil || !health.Alive || !health.Ready || !health.Restart {
			t.Fatalf("middle boot did not hold dispatch: %+v %v", health, err)
		}
		var waiting goldenEvent
		if err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": interrupted.EventID}, &waiting); err != nil ||
			waiting.EventID != interrupted.EventID || waiting.RunID != run || len(waiting.Deliveries) != 1 {
			t.Fatalf("interrupted event readback: %+v %v", waiting, err)
		}
		d := waiting.Deliveries[0]
		if d.DeliveryID != interrupted.Deliveries[0].DeliveryID || d.Status != "failed" || d.Terminal ||
			!d.RetryScheduled || d.RetryCount != 1 || d.ReasonCode != "effect_recovery_outcome_unconfirmed" || len(model.Requests()) != 1 {
			t.Fatalf("second kill requires the original scheduled retry: %+v calls=%d", d, len(model.Requests()))
		}
		t.Logf("held retry before second kill: %s %+v", waiting.EventID, d)
		kill()
		if len(model.Requests()) != 1 {
			t.Fatal("the second kill missed the wait before the interrupted call resumed")
		}
		p = start()
	}
	notes := []string{"new-1"}
	if scenario == "lost_session" {
		notes = nil
	}
	if scenario == "burst" || scenario == "grace" {
		notes = append(notes, "new-2", "new-3")
	}
	for _, note := range notes {
		if scenario == "webhook" {
			sendHandedOffRestartMessage(t, ctx, p, secret, run, note)
		} else {
			send("first", note)
		}
	}
	if scenario != "lost_session" {
		send("second", "other")
		notes = append(notes, "other")
	}
	notes = append(notes, "cut")
	want := make(map[string]bool)
	for _, note := range notes {
		want[note] = true
	}
	answered := map[string]string{}
	var last []goldenEvent
	err := pollReleaseCondition(ctx, 30*time.Millisecond, func() (bool, error) {
		var err error
		last, err = listGoldenEvents(ctx, p.rpc, run)
		if err != nil {
			return false, err
		}
		clear(answered)
		for _, event := range last {
			note, _ := event.Payload["note"].(string)
			for _, delivery := range event.Deliveries {
				if delivery.SubscriberType != "agent" {
					continue
				}
				if !want[note] || answered[note] != "" || delivery.RetryCount > 1 || note != "cut" && delivery.RetryCount != 0 {
					return false, fmt.Errorf("unexpected delivery %q: %+v", note, delivery)
				}
				if delivery.Terminal && delivery.Status != "delivered" {
					return false, fmt.Errorf("lost %q: %+v", note, delivery)
				}
				if delivery.Status == "delivered" {
					answered[note] = event.EventID
				}
			}
		}
		return len(answered) == len(want), nil
	})
	if err != nil {
		t.Fatalf("delivery: %v, answered %v; events %+v\n%s", err, answered, last, p.output.String())
	}
	if scenario != "tool" {
		if scenario == "second_kill" && answered["cut"] != interrupted.EventID {
			t.Fatalf("answered a different event: %q, want %q", answered["cut"], interrupted.EventID)
		}
		for _, event := range last {
			if event.EventID == answered["cut"] && (len(event.Deliveries) != 1 || event.Deliveries[0].RetryCount != 1 ||
				scenario == "second_kill" && event.Deliveries[0].DeliveryID != interrupted.Deliveries[0].DeliveryID) {
				t.Fatalf("interrupted delivery did not use exactly one retry: %+v", event)
			}
		}
	}
	var expectedTools int32
	if scenario == "tool" {
		expectedTools = 1
	}
	if effects.Load() != expectedTools || uncertain.Load() != expectedTools {
		t.Fatalf("external calls=%d, uncertain outcomes returned to model=%d, want %d each", effects.Load(), uncertain.Load(), expectedTools)
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
	p = start()
	if scenario != "stateless" {
		turns := map[string]int{}
		sessions := map[string]string{}
		replies := map[string]bool{}
		for _, conversation := range listGoldenConversations(t, ctx, p.rpc, run) {
			var page struct {
				Conversation goldenConversation `json:"conversation"`
				Turns        []goldenTurn       `json:"turns"`
				NextCursor   string             `json:"next_cursor"`
			}
			if err := p.rpc.call(ctx, "conversation.list_turns", map[string]any{"session_id": conversation.SessionID, "limit": 100}, &page); err != nil {
				t.Fatal(err)
			}
			if page.NextCursor != "" || page.Conversation.SessionID != conversation.SessionID || len(page.Turns) == 0 {
				t.Fatalf("incomplete conversation: %+v", page)
			}
			for _, turn := range page.Turns {
				if turn.ParseOK && turn.Failure == nil {
					var detail releaseTurnDetail
					if err := p.rpc.call(ctx, "conversation.get_turn", map[string]any{"session_id": conversation.SessionID, "turn_id": turn.TurnID}, &detail); err != nil {
						t.Fatal(err)
					}
					output := detail.Turn.AssistantVisibleOutput
					if output == "" && scenario == "tool" && turn.TriggerEventID == answered["cut"] {
						continue
					}
					if !strings.HasPrefix(output, "answer-") || output == "answer-1" || replies[output] {
						t.Fatalf("unexpected or repeated answer %q for %s", output, turn.TriggerEventID)
					}
					replies[output] = true
					turns[turn.TriggerEventID]++
					sessions[turn.TriggerEventID] = conversation.SessionID
				}
			}
		}
		if len(turns) != len(answered) {
			t.Fatalf("unexpected successful turns: %v for %v", turns, answered)
		}
		for note, id := range answered {
			if turns[id] != 1 {
				t.Fatalf("%s: %d answers", note, turns[id])
			}
			if scenario != "lost_session" && ((sessions[id] == sessions[answered["other"]]) != (note == "other") || note != "other" && sessions[id] != sessions[answered["new-1"]]) {
				t.Fatalf("wrong customer session for %s: %v", note, sessions)
			}
		}
		if scenario == "lost_session" {
			// No event was emitted: memory settlement retains just the input.
			// The committed turn below must contain the successor's reply.
			messages := retainedSessionMessages(t, store)
			if len(messages) != 1 || messages[0].Role != "user" || messages[0].Content != `{"account_id":"first","note":"cut"}` {
				t.Fatalf("session messages: %+v", messages)
			}
		}
		for i := 2; i <= len(want)+1; i++ {
			if !replies[fmt.Sprintf("answer-%d", i)] {
				t.Fatalf("answer %d was not retained: %v", i, replies)
			}
		}
	}
	if got, expected := len(model.Requests()), len(want)+1; got != expected {
		t.Fatalf("model calls = %d, want %d", got, expected)
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}

func writeSessionTakeoverFlow(t *testing.T, root, toolURL string, memory bool) {
	t.Helper()
	memoryLine := ""
	if memory {
		memoryLine = "  memory: true\n"
	}
	for file, body := range map[string]string{
		"schema.yaml": `stages: []
inputs: [account.asked, inbound.simple.raw]
outputs: [account.ready, inbound.simple.raw]
connect:
  - {event: account.ready, from: ., to: account, resolution: select-or-create}
`,
		"events.yaml": `account.asked:
  account_id: text
  note: text
account.ready:
  _key: account_id
  account_id: text
  note: text
`,
		"nodes.yaml": `route:
  account.asked:
    emit: {event: account.ready, fields: {account_id: payload.account_id, note: payload.note}}
  inbound.simple.raw:
    emit: {event: account.ready, fields: {account_id: 'first', note: payload.provider_event_id}}
`,
		"account/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"account/schema.yaml":   "instance: account_id\nstages: {open: {}}\ninputs: [account.ready]\n",
		"account/state.yaml":    "account_id: text\n",
		"account/agents.yaml": fmt.Sprintf(`clerk:
  role: clerk
  intent: {inline: 'Answer the customer.'}
  model: regular
%s  subscriptions: [account.ready]
  tools: [record_marker]
`, memoryLine),
		"account/tools.yaml": fmt.Sprintf(`record_marker:
  description: Record one marker.
  handler_type: http
  input_schema:
    type: object
    properties: {message: {type: string}}
    required: [message]
  output_schema:
    type: object
    properties: {receipt: {type: string}}
    required: [receipt]
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {message: "{{input.message}}"}
`, toolURL+"/marker"),
	} {
		writeReleaseFile(t, filepath.Join(root, file), body)
	}
}
