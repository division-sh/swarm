package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestKeyedAgentReplayBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"clean", "given_up", "subscriber", "agent", "two_customers", "second", "root", "keyless", "ended", "new_life", "fan_out", "fan_out_restart"} {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				proveKeyedAgentReplay(t, binary, filepath.Join(root, backend, cell), backend, cell)
			})
		}
	}
}

func replayAgentSource(t *testing.T, source, cell string) {
	t.Helper()
	write := func(name, text string) { writeReleaseFile(t, filepath.Join(source, name), text) }
	agent := `clerk:
  role: clerk
  intent: {inline: Answer the customer's request.}
  model: regular
  subscriptions: [account.ready]
  emit_events: [account.answered]
`
	events := "account.ready:\n  account_id: text\n  note: text\naccount.answered:\n  account_id: text\n  note: text\n"
	if cell == "root" {
		write("schema.yaml", "stages: []\ninputs: [account.ready]\noutputs: [account.answered]\n")
		write("events.yaml", events)
		write("agents.yaml", agent)
		return
	}
	write("account/manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	write("account/agents.yaml", agent)
	write("account/events.yaml", "account.answered:\n  account_id: text\n  note: text\n")
	if cell == "keyless" {
		write("account/schema.yaml", "stages: []\ninputs: [account.ready]\noutputs: [account.answered]\n")
		write("schema.yaml", "stages: []\ninputs: [account.ready]\nconnect:\n  - {event: account.ready, from: ., to: account}\n")
		write("events.yaml", events)
		return
	}
	write("account/schema.yaml", "instance: account_id\nstages:\n  open: {}\n  closed: {final: true}\ninputs: [account.ready, account.close]\noutputs: [account.answered]\n")
	write("account/state.yaml", "account_id: text\n")
	write("account/nodes.yaml", "closing:\n  account.close: {advances_to: closed}\n")
	connect := `connect:
  - {event: account.ready, from: ., to: account, resolution: select-or-create}
  - {event: account.close, from: ., to: account, resolution: select}
`
	events = strings.Replace(events, "account.ready:\n", "account.ready:\n  _key: account_id\n", 1) +
		"account.close:\n  _key: account_id\n  account_id: text\naccount.finish:\n  account_id: text\n"
	nodes := `keeper:
  account.finish:
    emit: {event: account.close, fields: {account_id: payload.account_id}}
`
	if strings.HasPrefix(cell, "fan_out") {
		write("schema.yaml", "stages:\n  waiting: {}\n  joining: {}\n  done: {final: true}\ninputs: [batch.started, account.finish, account.answered]\noutputs: [account.ready, account.close]\n"+connect+"  - {event: account.answered, from: account, to: .}\n")
		write("state.yaml", "items: [text]\n")
		write("events.yaml", events+"batch.started:\n  items: [text]\n")
		write("nodes.yaml", nodes+`  batch.started:
    advances_to: joining
    data_accumulation:
      writes:
        - {source_field: items, target_field: items}
    fan_out:
      items_from: payload.items
      as: customer
      identity: customer
      emit:
        event: account.ready
        fields: {account_id: customer, note: customer}
  account.answered:
    join:
      stage: joining
      members: {from: state.items, by: payload.account_id}
      output: payload.note
      on_complete: {advances_to: done}
`)
		return
	}
	write("schema.yaml", "stages: []\ninputs: [account.asked, account.finish]\noutputs: [account.ready, account.close]\n"+connect)
	write("events.yaml", events+"account.asked:\n  account_id: text\n  note: text\n")
	write("nodes.yaml", nodes+`  account.asked:
    emit: {event: account.ready, fields: {account_id: payload.account_id, note: payload.note}}
`)
}

func proveKeyedAgentReplay(t *testing.T, binary, root, backend, cell string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	fan := strings.HasPrefix(cell, "fan_out")
	var failed atomic.Bool
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "fixture", Text: "Answered.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(request.Body, &body); err != nil {
			return reply, err
		}
		for _, message := range body.Messages {
			if message.Role == "tool" {
				return reply, nil
			}
		}
		for _, message := range body.Messages {
			if message.Role != "user" {
				continue
			}
			var data map[string]string
			if err := json.Unmarshal([]byte(message.Content), &data); err != nil || data["account_id"] == "" {
				return reply, fmt.Errorf("customer input missing: %q: %v", message.Content, err)
			}
			if (cell == "given_up" || fan && data["account_id"] == "b") && failed.CompareAndSwap(false, true) {
				return llmapi.Reply{StatusCode: http.StatusInternalServerError, ErrorBody: `{"error":{"message":"fixture refused first request"}}`}, nil
			}
			args, err := json.Marshal(data)
			reply.Tools = []llmapi.ToolCall{{ID: "answer-" + reply.ID, Name: "emit_account_answered", Arguments: args}}
			return reply, err
		}
		return reply, fmt.Errorf("missing customer message")
	})
	store := goldenSQLiteStore(root)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, root, backend, store, model.URL, "replay-secret", handedOffRestartCut{})
	if err := os.RemoveAll(spec.Source); err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, filepath.Join(spec.Source, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	replayAgentSource(t, spec.Source, cell)
	s := &joinedRetainedScenario{t: t, ctx: ctx, spec: spec, binary: binary}
	s.start()
	hash := goldenServedBundleHash(t, s.process.rpc, "live")
	s.runID = waitForFullLifecycleStandingRun(t, s.process.rpc, hash, "").RunID
	send := func(name, key string, payload map[string]any) {
		var result struct {
			EventID string `json:"event_id"`
		}
		if err := s.process.rpc.call(ctx, "event.publish", map[string]any{"run_id": s.runID, "bundle_hash": hash, "event_name": name, "idempotency_key": key, "payload": payload}, &result); err != nil || result.EventID == "" {
			t.Fatalf("send %s: %+v %v", name, result, err)
		}
	}
	events := func() []fullLifecycleEvent {
		list, err := listFullLifecycleEvents(ctx, s.process.rpc, s.runID)
		if err != nil {
			t.Fatal(err)
		}
		return list
	}
	ready := func(customer, note, status string) fullLifecycleEvent {
		var result fullLifecycleEvent
		if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
			for _, row := range events() {
				if row.EventName == "account.ready" && row.Payload["account_id"] == customer && row.Payload["note"] == note {
					result = row
					return true, nil
				}
			}
			return false, nil
		}); err != nil {
			t.Fatalf("missing input %s/%s: %v", customer, note, err)
		}
		s.waitDelivery(result.EventID, "clerk", status)
		return result
	}
	ask := func(customer, note, status string) fullLifecycleEvent {
		name := "account.asked"
		if cell == "root" || cell == "keyless" {
			name = "account.ready"
		}
		send(name, note, map[string]any{"account_id": customer, "note": note})
		return ready(customer, note, status)
	}
	var first, second fullLifecycleEvent
	if fan {
		send("batch.started", "batch", map[string]any{"items": []string{"a", "b", "c"}})
		ready("a", "a", "delivered")
		first = ready("b", "b", "dead_letter")
		ready("c", "c", "delivered")
	} else {
		status := "delivered"
		if cell == "given_up" {
			status = "dead_letter"
		}
		first = ask("a", "first", status)
		if cell == "two_customers" {
			ask("b", "other", "delivered")
		}
		if cell == "second" || cell == "ended" || cell == "new_life" {
			second = ask("a", "second", "delivered")
		}
	}
	if cell == "fan_out_restart" {
		if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
		s.start()
		waitForFullLifecycleStandingRun(t, s.process.rpc, hash, s.runID)
	}
	if cell == "ended" || cell == "new_life" {
		send("account.finish", "close", map[string]any{"account_id": "a"})
		if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
			for _, row := range listGoldenEntities(t, ctx, s.process.rpc, s.runID) {
				if row.CurrentState == "closed" {
					return true, nil
				}
			}
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		if cell == "new_life" {
			ask("a", "new", "delivered")
		}
	}
	original := first
	if cell == "second" {
		original = second
	}
	before := listGoldenEntities(t, ctx, s.process.rpc, s.runID)
	if cell == "ended" || cell == "new_life" {
		for _, event := range []fullLifecycleEvent{second, first} {
			result := runReplayCLI(t, s, event, cell)
			if result.err == nil || !strings.Contains(result.output, "EVENT_REPLAY_SUBSCRIBER_UNAVAILABLE") {
				t.Fatalf("old life must not be replayed: %v %s", result.err, result.output)
			}
		}
	} else {
		result := runReplayCLI(t, s, original, cell)
		if result.err != nil {
			t.Fatalf("replay: %v %s", result.err, result.output)
		}
		_, tail, ok := strings.Cut(result.output, "replay_event_id=")
		if !ok || len(strings.Fields(tail)) == 0 {
			t.Fatalf("missing replay identity: %s", result.output)
		}
		id := strings.Fields(tail)[0]
		delivered := s.waitReceiver(id, "clerk", "agent", "delivered")
		if len(original.Deliveries) != 1 || delivered.DeliveryID == original.Deliveries[0].DeliveryID ||
			delivered.Target.FlowInstance != original.Deliveries[0].Target.FlowInstance || delivered.Target.EntityID != original.Deliveries[0].Target.EntityID {
			t.Fatalf("replay changed the receiver: %v vs %v", delivered, original.Deliveries)
		}
	}
	after := listGoldenEntities(t, ctx, s.process.rpc, s.runID)
	if !fan && !reflect.DeepEqual(before, after) {
		t.Fatalf("replay changed instances: before=%+v after=%+v", before, after)
	}
	if fan {
		checkReplayedJoin(t, s, before, after)
	}
	if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}

func runReplayCLI(t *testing.T, s *joinedRetainedScenario, event fullLifecycleEvent, cell string) releaseCommandResult {
	t.Helper()
	args := []string{"event", "replay", event.EventID}
	switch cell {
	case "subscriber":
		args = append(args, "--subscriber", "clerk")
	case "agent":
		args = []string{"agent", "replay", "clerk", "--event-id", event.EventID, "--run-id", s.runID, "--flow-instance", event.Deliveries[0].Target.FlowInstance}
	}
	args = append(args, "--config", s.spec.ConfigPath, "--api-server", s.process.apiBase, "--api-token-file", s.spec.TokenFile)
	return runReleaseCommand(t, goldenStartupTimeout, s.spec.WorkingDir, s.spec.Env, "", s.binary, args...)
}

func checkReplayedJoin(t *testing.T, s *joinedRetainedScenario, before, after []goldenEntitySummary) {
	t.Helper()
	if len(before) != 4 || len(after) != 4 {
		t.Fatalf("wanted root and three instances: before=%+v after=%+v", before, after)
	}
	for _, row := range before {
		if row.FlowInstance == s.runID {
			stage, join := s.readRetainedJoin(row.EntityID)
			if stage != "done" || join.Status != "closed" || !join.OutcomeFired || join.CloseReason != "complete" || len(join.Outputs) != 3 ||
				join.Outputs["a"].Value != "a" || join.Outputs["b"].Value != "b" || join.Outputs["c"].Value != "c" {
				t.Fatalf("join did not close with all three answers: %s %s", stage, join.Raw)
			}
			events, err := listGoldenEvents(s.ctx, s.process.rpc, s.runID)
			if err != nil {
				t.Fatal(err)
			}
			goldenSingleNamedEvent(t, events, "platform.join_complete")
			return
		}
	}
	t.Fatal("missing root join")
}
