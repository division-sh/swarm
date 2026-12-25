package releasee2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestKeyedAgentReplayBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"clean", "given_up", "subscriber", "subscriber_given_up", "agent", "agent_given_up", "two_customers", "second", "root", "keyless", "ended", "new_life", "new_life_race", "gone", "fan_out", "fan_out_restart"} {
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
		write("account/schema.yaml", "stages: []\ninputs: [account.ready]\n")
		write("schema.yaml", "stages: []\ninputs: [account.ready]\nconnect:\n  - {event: account.ready, from: ., to: account}\n")
		write("events.yaml", strings.Split(events, "account.answered:")[0])
		write("account/nodes.yaml", "observer:\n  account.answered: {guard: true}\n")
		return
	}
	childSchema := "instance: account_id\nstages:\n  open: {}\n  closed: {final: true}\ninputs: [account.ready, account.close]\n"
	if strings.HasPrefix(cell, "fan_out") {
		childSchema += "outputs: [account.answered]\n"
	}
	write("account/schema.yaml", childSchema)
	write("account/state.yaml", "account_id: text\n")
	write("account/nodes.yaml", "closing:\n  account.close: {advances_to: closed}\n  account.answered: {guard: true}\n")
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
	write("events.yaml", strings.Replace(events, "account.answered:\n  account_id: text\n  note: text\n", "", 1)+"account.asked:\n  account_id: text\n  note: text\n")
	write("nodes.yaml", nodes+`  account.asked:
    emit: {event: account.ready, fields: {account_id: payload.account_id, note: payload.note}}
`)
}

func proveKeyedAgentReplay(t *testing.T, binary, root, backend, cell string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	fan := strings.HasPrefix(cell, "fan_out")
	var failCustomer string
	if strings.HasSuffix(cell, "given_up") {
		failCustomer = "a"
	} else if fan {
		failCustomer = "b"
	}
	model := startReplayModel(t, failCustomer)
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
	send := func(name, key string, payload map[string]any) string {
		var result struct {
			EventID string `json:"event_id"`
		}
		if err := s.process.rpc.call(ctx, "event.publish", map[string]any{"run_id": s.runID, "bundle_hash": hash, "event_name": name, "idempotency_key": key, "payload": payload}, &result); err != nil || result.EventID == "" {
			t.Fatalf("send %s: %+v %v", name, result, err)
		}
		return result.EventID
	}
	events := func() []fullLifecycleEvent {
		list, err := listFullLifecycleEvents(ctx, s.process.rpc, s.runID)
		if err != nil {
			t.Fatal(err)
		}
		return list
	}
	answers := func() map[string]int {
		counts := map[string]int{}
		for _, row := range events() {
			if row.EventName != "account.answered" && !strings.HasSuffix(row.EventName, "/account.answered") {
				continue
			}
			customer, _ := row.Payload["account_id"].(string)
			note, _ := row.Payload["note"].(string)
			counts[customer+"/"+note]++
		}
		return counts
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
		if status == "delivered" {
			// Its log entry is an event of the run as well and follows a moment later.
			if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
				return slices.ContainsFunc(events(), func(row fullLifecycleEvent) bool {
					details, _ := row.Payload["details"].(map[string]any)
					return row.EventName == "platform.runtime_log" && row.SourceEventID == result.EventID && details["delivery_transition"] == status
				}), nil
			}); err != nil {
				t.Fatalf("missing log entry of the delivery %s/%s: %v", customer, note, err)
			}
		}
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
		if failCustomer != "" {
			status = "dead_letter"
		}
		first = ask("a", "first", status)
		if cell == "two_customers" {
			ask("b", "other", "delivered")
		}
		if cell == "second" || cell == "ended" || cell == "new_life" || cell == "new_life_race" || cell == "gone" {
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
	if cell == "gone" {
		pauseFullLifecycleRun(t, s.process.rpc, s.runID)
		if err := pollReleaseCondition(ctx, 100*time.Millisecond, func() (bool, error) {
			err := s.process.rpc.call(ctx, "run.stop", map[string]any{"run_id": s.runID, "idempotency_key": "stop"}, new(map[string]any))
			if isPausedStepStillWorking(err, s.runID) {
				return false, nil
			}
			return err == nil, err
		}); err != nil {
			t.Fatal(err)
		}
		waitForFullLifecycleRunStatus(t, s.process.rpc, s.runID, "cancelled")
	}
	readLife := func() int64 {
		var detail struct {
			Entity struct {
				Life int64 `json:"life"`
			} `json:"entity"`
		}
		if err := s.process.rpc.call(ctx, "entity.get", map[string]any{"run_id": s.runID, "entity_id": first.Deliveries[0].Target.EntityID}, &detail); err != nil {
			t.Fatal(err)
		}
		return detail.Entity.Life
	}
	if cell == "ended" || cell == "new_life" || cell == "new_life_race" {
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
		if cell == "new_life_race" {
			// Start both public requests together. A winning replay must settle
			// in the old life; a losing replay must not leave a delivery behind.
			start := make(chan struct{})
			done := make(chan error, 1)
			var replay struct {
				ID string `json:"replay_event_id"`
			}
			go func() {
				<-start
				done <- s.process.rpc.call(ctx, "event.replay", map[string]any{"event_id": second.EventID, "idempotency_key": "race"}, &replay)
			}()
			close(start)
			request := send("account.asked", "new", map[string]any{"account_id": "a", "note": "new"})
			replayErr := <-done
			if err := replayErr; err == nil {
				if replay.ID == "" {
					t.Fatal("successful race replay has no event")
				}
				s.waitReceiver(replay.ID, "clerk", "agent", "delivered")
			} else if rejection, ok := err.(*releaseRPCRejection); !ok || rejection.appCode != "EVENT_REPLAY_NOT_ELIGIBLE" {
				t.Fatalf("racing replay: %v", err)
			}
			var input fullLifecycleEvent
			if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
				if err := s.process.rpc.call(ctx, "event.get", map[string]any{"event_id": request}, &input); err != nil {
					return false, err
				}
				return len(input.Deliveries) == 1 && input.Deliveries[0].Terminal, nil
			}); err != nil {
				t.Fatal(err)
			}
			receiver := input.Deliveries[0]
			t.Logf("race replay=%s input=%s life=%d failure=%v", replay.ID, receiver.Status, readLife(), receiver.Failure)
			switch receiver.Status {
			case "delivered":
				ready("a", "new", "delivered")
			case "dead_letter":
				detail, _ := receiver.Failure["detail"].(map[string]any)
				if replay.ID == "" || detail["code"] != "instance_not_quiescent" || readLife() != 1 {
					t.Fatalf("unexpected restart refusal: %+v", receiver)
				}
				// The first input was refused, not retried. Issue a distinct
				// input after the accepted replay has finished.
				ask("a", "after-race", "delivered")
			default:
				t.Fatalf("unexpected restart delivery: %+v", receiver)
			}
			if readLife() != 2 {
				t.Fatal("the customer did not reach the next life")
			}
			for _, row := range events() {
				if row.SourceEventID == second.EventID && row.EventName == second.EventName && row.EventID != replay.ID {
					t.Fatalf("unexpected stored replay %s", row.EventID)
				}
			}
			if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			s.start()
			waitForFullLifecycleStandingRun(t, s.process.rpc, hash, s.runID)
			if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			return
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
	if cell == "new_life" && readLife() != 2 {
		t.Fatal("expected second life for same customer")
	}
	wantAnswers := map[string]int{"a/first": 1}
	switch cell {
	case "given_up", "subscriber_given_up", "agent_given_up":
		delete(wantAnswers, "a/first")
	case "two_customers":
		wantAnswers["b/other"] = 1
	case "second", "ended", "new_life", "gone":
		wantAnswers["a/second"] = 1
		if cell == "new_life" {
			wantAnswers["a/new"] = 1
		}
	case "fan_out", "fan_out_restart":
		wantAnswers = map[string]int{"a/a": 1, "c/c": 1}
	}
	if got := answers(); !reflect.DeepEqual(got, wantAnswers) {
		t.Fatalf("answers before replay: got %v want %v", got, wantAnswers)
	}
	var pending joinedActivationReadback
	if fan {
		pending = pendingReplayJoin(t, s, before)
	}
	selected := []fullLifecycleEvent{original}
	if cell == "ended" || cell == "new_life" || cell == "gone" {
		selected = []fullLifecycleEvent{second, first}
	}
	beforeEvents := events()
	var refusal string
	if cell == "gone" {
		refusal = "JSON-RPC -32603: internal error"
	}
	for _, original := range selected {
		if cell == "new_life" {
			instance := original.Deliveries[0].Target.FlowInstance
			reason := fmt.Sprintf("This message belongs to an earlier round of %s, which has ended and started anew since. It can't be replayed. If it should be handled now and its event is one of the flow's inputs, publish its content as a new message.", instance)
			for _, command := range []string{"event", "subscriber", "agent"} {
				result := runReplayCLI(t, s, original, command)
				if result.err == nil || result.err.Error() != "exit status 6" || !strings.Contains(result.output, "EVENT_REPLAY_NOT_ELIGIBLE") || !strings.Contains(result.output, reason) {
					t.Fatalf("%s replay of %s: %v %s", command, original.EventID, result.err, result.output)
				}
				if got := events(); !reflect.DeepEqual(beforeEvents, got) {
					t.Fatalf("%s refusal changed event history: before=%d after=%d", command, len(beforeEvents), len(got))
				}
			}
			continue
		}
		result := runReplayCLI(t, s, original, cell)
		if refusal != "" {
			if result.err == nil || result.err.Error() != "exit status 3" || !strings.Contains(result.output, refusal) {
				t.Fatalf("old delivery %s: expected %s, got %v %s", original.EventID, refusal, result.err, result.output)
			}
			if got := events(); !reflect.DeepEqual(beforeEvents, got) {
				t.Fatalf("refusal changed event history: before=%d after=%d", len(beforeEvents), len(got))
			}
			continue
		}
		if result.err != nil {
			t.Fatalf("replay: %v %s", result.err, result.output)
		}
		_, tail, ok := strings.Cut(result.output, "replay_event_id=")
		if !ok || len(strings.Fields(tail)) == 0 {
			t.Fatalf("missing replay identity: %s", result.output)
		}
		id := strings.Fields(tail)[0]
		delivered := s.waitReceiver(id, "clerk", "agent", "delivered")
		// At an authored final stage the existing second-message control
		// delivers, but the stage admits no further answer.
		if cell != "ended" {
			wantAnswers[fmt.Sprintf("%s/%s", original.Payload["account_id"], original.Payload["note"])]++
		}
		if len(original.Deliveries) != 1 || delivered.DeliveryID == original.Deliveries[0].DeliveryID ||
			!strings.Contains(result.output, "source_delivery_id="+original.Deliveries[0].DeliveryID) ||
			!strings.Contains(result.output, "delivery_id="+delivered.DeliveryID) ||
			delivered.Target.FlowID != original.Deliveries[0].Target.FlowID ||
			delivered.Target.FlowInstance != original.Deliveries[0].Target.FlowInstance || delivered.Target.EntityID != original.Deliveries[0].Target.EntityID {
			t.Fatalf("replay changed the receiver: %v vs %v", delivered, original.Deliveries)
		}
	}
	if cell == "new_life" && readLife() != 2 {
		t.Fatal("replay changed the new life")
	}
	after := listGoldenEntities(t, ctx, s.process.rpc, s.runID)
	if got := answers(); !reflect.DeepEqual(got, wantAnswers) {
		t.Fatalf("answers after replay: got %v want %v", got, wantAnswers)
	}
	if !fan && !reflect.DeepEqual(before, after) {
		t.Fatalf("replay changed instances: before=%+v after=%+v", before, after)
	}
	if fan {
		checkReplayedJoin(t, s, before, after, pending)
	}
	if cell == "new_life" {
		for i := 0; i < 2; i++ {
			if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
			s.start()
			waitForFullLifecycleStandingRun(t, s.process.rpc, hash, s.runID)
			if readLife() != 2 {
				t.Fatalf("restart %d changed the retained life", i+1)
			}
			for _, row := range events() {
				if row.EventName == "event.replayed" || (row.EventName == "account.ready" && (row.SourceEventID == first.EventID || row.SourceEventID == second.EventID)) {
					t.Fatalf("restart %d exposed replay evidence: %+v", i+1, row)
				}
			}
		}
		ask("a", "after", "delivered")
		wantAnswers["a/after"] = 1
		if got := answers(); !reflect.DeepEqual(got, wantAnswers) {
			t.Fatalf("answers after restart: got %v want %v", got, wantAnswers)
		}
	}
	if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}

func runReplayCLI(t *testing.T, s *joinedRetainedScenario, event fullLifecycleEvent, cell string) releaseCommandResult {
	t.Helper()
	args := []string{"event", "replay", event.EventID}
	switch strings.TrimSuffix(cell, "_given_up") {
	case "subscriber":
		args = append(args, "--subscriber", "clerk")
	case "agent":
		args = []string{"agent", "replay", "clerk", "--event-id", event.EventID, "--run-id", s.runID, "--flow-instance", event.Deliveries[0].Target.FlowInstance}
	}
	args = append(args, "--config", s.spec.ConfigPath, "--api-server", s.process.apiBase, "--api-token-file", s.spec.TokenFile)
	return runReleaseCommand(t, goldenStartupTimeout, s.spec.WorkingDir, s.spec.Env, "", s.binary, args...)
}

func pendingReplayJoin(t *testing.T, s *joinedRetainedScenario, before []goldenEntitySummary) joinedActivationReadback {
	t.Helper()
	for _, row := range before {
		if row.FlowInstance == s.runID {
			stage, join := s.readRetainedJoin(row.EntityID)
			if stage != "joining" || join.Status != "open" || join.OutcomeFired || len(join.Outputs) != 2 ||
				join.Outputs["a"].Value != "a" || join.Outputs["c"].Value != "c" || !join.DeadlineAt.IsZero() {
				t.Fatalf("expected a pending join missing b: %s %s", stage, join.Raw)
			}
			return join
		}
	}
	t.Fatal("missing root join")
	return joinedActivationReadback{}
}

func checkReplayedJoin(t *testing.T, s *joinedRetainedScenario, before, after []goldenEntitySummary, pending joinedActivationReadback) {
	t.Helper()
	if len(before) != 4 || len(after) != 4 {
		t.Fatalf("wanted root and three instances: before=%+v after=%+v", before, after)
	}
	for _, row := range before {
		if row.FlowInstance != s.runID && !slices.Contains(after, row) {
			t.Fatalf("changed child %+v: %+v", row, after)
		}
	}
	for _, row := range before {
		if row.FlowInstance == s.runID {
			if err := pollReleaseCondition(s.ctx, 20*time.Millisecond, func() (bool, error) {
				_, join := s.readRetainedJoin(row.EntityID)
				return join.OutcomeFired, nil
			}); err != nil {
				t.Fatalf("join did not finish: %v", err)
			}
			stage, join := s.readRetainedJoin(row.EntityID)
			if join.Key != pending.Key || join.EntryEvent != pending.EntryEvent || stage != "done" || join.Status != "closed" || !join.OutcomeFired || join.CloseReason != "complete" || len(join.Outputs) != 3 ||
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
