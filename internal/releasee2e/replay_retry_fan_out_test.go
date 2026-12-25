package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSwarmReplayReplacesFanOutRetryBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, join := range []string{"deliveries", "answers"} {
			t.Run(backend+"/"+join, func(t *testing.T) {
				proveReplayFanOut(t, binary, filepath.Join(root, backend, join), backend, join)
			})
		}
	}
}

func proveReplayFanOut(t *testing.T, binary, dir, backend, join string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), fullLifecycleRunLimit)
	defer cancel()
	held, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	model := startReleaseModel(t, "restart-model-key", func(req releaseModelRequest) (releaseModelReply, error) {
		var input struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(req.Body, &input); err != nil || len(input.Messages) == 0 {
			return releaseModelReply{}, fmt.Errorf("invalid request: %v", err)
		}
		last := input.Messages[len(input.Messages)-1]
		reply := releaseModelReply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "done", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if last.Role == "tool" {
			return reply, nil
		}
		var payload struct {
			Member string `json:"member_id"`
		}
		if err := json.Unmarshal([]byte(last.Content), &payload); err != nil || payload.Member == "" {
			return releaseModelReply{}, fmt.Errorf("invalid member: %q", last.Content)
		}
		if payload.Member == "b" {
			switch calls.Add(1) {
			case 1:
				return releaseModelReply{StatusCode: 429, ErrorBody: `{"error":{"message":"retry later","type":"rate_limit_error"}}`}, nil
			case 2:
				close(held)
				<-release
			default:
				return releaseModelReply{}, fmt.Errorf("unexpected extra call for b")
			}
		}
		reply.Text = ""
		args, _ := json.Marshal(map[string]string{"member_id": payload.Member, "result": "answer-" + payload.Member})
		reply.Tools = []releaseModelToolCall{{ID: fmt.Sprint("call-", req.Number), Name: "emit_item_reported", Arguments: args}}
		return reply, nil
	})
	defer unblock()
	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "replay-signing", handedOffRestartCut{})
	writeReplayFanOut(t, spec.Source, join)
	p := startReleaseServe(t, spec)
	if err := p.waitReady(ctx); err != nil {
		t.Fatalf("serve: %v\n%s", err, p.output.String())
	}
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
	if err := p.rpc.call(ctx, "event.publish", map[string]any{
		"run_id": run, "event_name": "batch.ready", "payload": map[string]any{"items": []string{"a", "b", "c"}},
	}, new(map[string]any)); err != nil {
		t.Fatal(err)
	}
	var original string
	var events []goldenEvent
	wait := func(check func() bool) {
		t.Helper()
		if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
			var err error
			events, err = listGoldenEvents(ctx, p.rpc, run)
			return err == nil && check(), err
		}); err != nil {
			t.Fatalf("wait: %v; events %+v\n%s", err, events, p.output.String())
		}
	}
	wait(func() bool {
		answered := 0
		for _, e := range events {
			if strings.HasSuffix(e.EventName, "item.reported") {
				answered++
			}
			if e.Payload["member_id"] == "b" && len(e.Deliveries) == 1 && e.Deliveries[0].Status == "failed" && e.Deliveries[0].RetryScheduled {
				original = e.EventID
			}
		}
		return original != "" && answered == 2
	})
	replay := runReleaseCommand(t, goldenStartupTimeout, dir, spec.Env, "", binary, "event", "replay", original, "--idempotency-key", "replace-b",
		"--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
	if replay.err != nil {
		t.Fatalf("replay: %v %s", replay.err, replay.output)
	}
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal("replay never reached the model")
	}
	check := func(done bool) bool {
		var closes, reports, replies int
		for _, e := range events {
			if e.EventID == original {
				d := e.Deliveries[0]
				if d.Status != "canceled" || d.ReasonCode != "replay_replaced" || d.RetryScheduled || !d.Terminal {
					t.Fatalf("original: %+v", d)
				}
			}
			if strings.HasSuffix(e.EventName, "item.reported") {
				reports++
				if e.Payload["member_id"] == "b" {
					replies++
				}
			}
			if e.EventName == "batch.closed" || e.EventName == "batch.done" {
				closes++
				if join == "deliveries" && (e.Payload["total"] != float64(3) || e.Payload["canceled"] != float64(1) || e.Payload["succeeded"] != float64(2) || e.Payload["dead_lettered"] != float64(0)) {
					t.Fatalf("delivery join: %+v", e.Payload)
				}
				if join == "answers" && (e.Payload["completed"] != float64(3) || e.Payload["timed_out"] != false) {
					t.Fatalf("answer join: %+v", e.Payload)
				}
			}
		}
		if closes > 1 || reports > 3 || replies > 1 || (!done && (replies != 0 || join == "answers" && closes != 0)) {
			t.Fatalf("unexpected join while done=%v: closes=%d reports=%d replies=%d", done, closes, reports, replies)
		}
		if !done {
			return join == "answers" || closes == 1
		}
		return closes == 1 && reports == 3 && replies == 1
	}
	wait(func() bool { return check(false) })
	unblock()
	wait(func() bool { return check(true) })
	if calls.Load() != 2 {
		t.Fatalf("b calls: %d", calls.Load())
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}

func writeReplayFanOut(t *testing.T, root, join string) {
	t.Helper()
	schema := "stages: {waiting: {}, collecting: {}, done: {}}\ninputs: [batch.ready, item.reported]\noutputs: [item.requested, batch.done]\nconnect:\n  - {event: item.requested, from: ., to: workers, resolution: select-or-create}\n  - {event: item.reported, from: workers, to: .}\n"
	events := "batch.ready:\n  items: [text]\nitem.requested:\n  member_id: text\nbatch.done:\n  expected: integer\n  completed: integer\n  missing: [text]\n  results: [text]\n  timed_out: boolean\n  close_reason: text\n"
	state := "items: [text]\nordered_results: [text]\n"
	nodes := `scatter:
  batch.ready:
    data_accumulation:
      writes:
        - {source_field: items, target_field: items}
    advances_to: collecting
    fan_out:
      items_from: payload.items
      as: member
      emit:
        event: item.requested
        fields: {member_id: member}
collector:
  item.reported:
    join:
      stage: collecting
      members: {from: state.items, by: payload.member_id}
      output: payload.result
      on_complete:
        data_accumulation:
          writes:
            - {target_field: ordered_results, value: join.results}
        advances_to: done
        emit:
          event: batch.done
          fields: {expected: join.expected, completed: join.completed, missing: join.missing, results: join.results, timed_out: join.timed_out, close_reason: join.close_reason}
`
	agent := "worker:\n  role: worker\n  intent: {inline: 'Report the member ID and result.'}\n  model: regular\n  subscriptions: [item.work.requested]\n  emit_events: [item.reported]\n"
	if join == "deliveries" {
		schema = "stages: {waiting: {}, done: {}}\ninputs: [batch.ready]\noutputs: [batch.closed]\n"
		events = "batch.ready:\n  items: [text]\nitem.requested:\n  member_id: text\nitem.reported:\n  member_id: text\n  result: text\nbatch.closed:\n  total: integer\n  succeeded: integer\n  dead_lettered: integer\n  no_route: integer\n  semantic_rejected: integer\n  canceled: integer\n"
		state = "last_result: text\n"
		nodes = `scatter:
  batch.ready:
    fan_out:
      items_from: payload.items
      as: member
      emit:
        event: item.requested
        fields: {member_id: member}
    join:
      members: {from_fan_out: true}
      on_complete:
        advances_to: done
        emit:
          event: batch.closed
          fields: {total: join.total, succeeded: join.dispositions.succeeded, dead_lettered: join.dispositions.dead_lettered, no_route: join.dispositions.no_route, semantic_rejected: join.dispositions.semantic_rejected, canceled: join.dispositions.canceled}
collector:
  item.reported:
    data_accumulation:
      writes:
        - {source_field: result, target_field: last_result}
`
		writeReleaseFile(t, filepath.Join(root, "agents.yaml"), strings.Replace(agent, "item.work.requested", "item.requested", 1))
	} else {
		writeReleaseFile(t, filepath.Join(root, "workers/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeReleaseFile(t, filepath.Join(root, "workers/schema.yaml"), "instance: member_id\nstages: {waiting: {}, working: {}}\ninputs: [item.requested]\noutputs: [item.reported]\n")
		writeReleaseFile(t, filepath.Join(root, "workers/state.yaml"), "member_id: text\n")
		writeReleaseFile(t, filepath.Join(root, "workers/events.yaml"), "item.reported:\n  member_id: text\n  result: text\nitem.work.requested:\n  member_id: text\n")
		writeReleaseFile(t, filepath.Join(root, "workers/nodes.yaml"), "intake:\n  item.requested:\n    data_accumulation:\n      writes:\n        - {source_field: member_id, target_field: member_id}\n    advances_to: working\n    emit:\n      event: item.work.requested\n      fields: {member_id: payload.member_id}\n")
		writeReleaseFile(t, filepath.Join(root, "workers/agents.yaml"), agent)
	}
	for name, data := range map[string]string{"schema.yaml": schema, "state.yaml": state, "nodes.yaml": nodes, "events.yaml": events, "policy.yaml": "handler_retry_base_seconds: 3600\n"} {
		writeReleaseFile(t, filepath.Join(root, name), data)
	}
}
