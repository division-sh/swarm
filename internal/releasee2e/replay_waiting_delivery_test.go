package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSwarmReplayWaitingDeliveryBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, scenario := range []string{"kill", "memory", "kill_after_replay", "give_up", "begun", "subset", "delivered", "dead_letter"} {
			t.Run(backend+"/"+scenario, func(t *testing.T) {
				proveWaitingReplay(t, binary, filepath.Join(root, backend, scenario), backend, scenario)
			})
		}
	}
}

func TestSwarmReplayAuditIsNotTheReplacementBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), fullLifecycleRunLimit)
			defer cancel()
			dir := filepath.Join(root, backend)
			store := goldenSQLiteStore(dir)
			if backend == "postgres" {
				store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
			}
			model := startReleaseModel(t, "restart-model-key", func(req releaseModelRequest) (releaseModelReply, error) {
				if req.Number == 1 {
					return releaseModelReply{StatusCode: 429, ErrorBody: `{"error":{"message":"wait","type":"rate_limit_error"}}`}, nil
				}
				return releaseModelReply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "done", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
			})
			spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "replay-signing", handedOffRestartCut{})
			writeReleaseFile(t, filepath.Join(spec.Source, "policy.yaml"), "handler_retry_base_seconds: 3600\n")
			writeReleaseFile(t, filepath.Join(spec.Source, "agents.yaml"), "worker:\n  role: worker\n  intent: {inline: 'Observe the event.'}\n  model: regular\n  subscriptions: [task.requested, event.replayed]\n")
			p := startReleaseServe(t, spec)
			if err := p.waitReady(ctx); err != nil {
				t.Fatalf("serve: %v\n%s", err, p.output.String())
			}
			bundle := goldenServedBundleHash(t, p.rpc, "live")
			run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
			id := publishRestartFixtureEvent(t, ctx, p, bundle, run, "task.requested", "first")
			wait := func(event, status string) {
				t.Helper()
				var row goldenEvent
				if err := pollReleaseCondition(ctx, 40*time.Millisecond, func() (bool, error) {
					err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": event}, &row)
					return len(row.Deliveries) == 1 && row.Deliveries[0].SubscriberID == "worker" && row.Deliveries[0].Status == status, err
				}); err != nil {
					t.Fatalf("wait for %s: %v %+v", status, err, row)
				}
			}
			wait(id, "failed")
			type ids struct {
				Replay string `json:"replay_event_id"`
				Audit  string `json:"audit_event_id"`
			}
			replay := func(event, key string) ids {
				t.Helper()
				var result ids
				if err := p.rpc.call(ctx, "event.replay", map[string]any{"event_id": event, "idempotency_key": key}, &result); err != nil || result.Replay == "" || result.Audit == "" {
					t.Fatalf("replay: %+v %v\n%s", result, err, p.output.String())
				}
				return result
			}
			first := replay(id, "first")
			wait(first.Replay, "delivered")
			wait(first.Audit, "delivered")
			wait(id, "canceled")
			if replay(id, "first") != first {
				t.Fatal("same key changed the replacement or audit")
			}
			refusal := runReleaseCommand(t, goldenStartupTimeout, dir, spec.Env, "", binary, "event", "replay", id, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)
			if refusal.err == nil || !strings.Contains(refusal.output, "EVENT_REPLAY_NOT_ELIGIBLE") || !strings.Contains(refusal.output, first.Replay) || strings.Contains(refusal.output, first.Audit) {
				t.Fatalf("wrong replacement: %v %s", refusal.err, refusal.output)
			}
			second := replay(first.Audit, "audit")
			wait(second.Replay, "delivered")
			wait(second.Audit, "delivered")
			if len(model.Requests()) != 5 {
				t.Fatalf("unexpected model calls: %d", len(model.Requests()))
			}
			if err := p.stopAndWait(goldenShutdownGrace); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func proveWaitingReplay(t *testing.T, binary, dir, backend, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), fullLifecycleRunLimit)
	defer cancel()
	held, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls, peers atomic.Int32
	var tools atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/marker" {
			t.Errorf("unexpected tool call: %s %s", r.Method, r.URL.Path)
		}
		tools.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"receipt":"once"}`))
	}))
	defer tool.Close()
	crash := scenario == "kill" || scenario == "memory" || scenario == "begun"
	cut, finishCut := make(chan struct{}), make(chan struct{})
	releaseCut := sync.OnceFunc(func() { close(finishCut) })
	defer releaseCut()
	model := startReleaseModel(t, "restart-model-key", func(req releaseModelRequest) (releaseModelReply, error) {
		var input struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(req.Body, &input); err != nil || len(input.Messages) == 0 {
			return releaseModelReply{}, fmt.Errorf("invalid model request: %v", err)
		}
		reply := releaseModelReply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: fmt.Sprintf("reply-%d", req.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if input.Messages[len(input.Messages)-1].Role == "tool" {
			return reply, nil
		}
		if strings.Contains(string(req.Body), "Hold the peer") {
			if peers.Add(1) != 1 {
				return releaseModelReply{}, fmt.Errorf("peer called twice")
			}
			close(held)
			<-release
			return reply, nil
		}
		n := calls.Add(1)
		if n == 2 && scenario == "kill" {
			reply.Text = ""
			reply.Tools = []releaseModelToolCall{{ID: "one", Name: "record_marker", Arguments: json.RawMessage(`{"message":"cut"}`)}}
		}
		if crash && n == 1 {
			close(cut)
			<-finishCut
		}
		if scenario == "begun" && n == 2 {
			close(held)
			<-release
		}
		if n == 1 && scenario == "dead_letter" || n == 2 && scenario == "give_up" {
			return releaseModelReply{StatusCode: 500, ErrorBody: `{"error":{"message":"give up","type":"server_error"}}`}, nil
		}
		if n == 1 && !crash && scenario != "delivered" {
			return releaseModelReply{StatusCode: 429, ErrorBody: `{"error":{"message":"wait","type":"rate_limit_error"}}`}, nil
		}
		return reply, nil
	})
	defer unblock()
	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "replay-signing", handedOffRestartCut{})
	writeSessionTakeoverFlow(t, spec.Source, tool.URL, scenario == "memory")
	// Instance creation is a separate publication. Replay the agent's work,
	// not the receiver initialization covered by #3238.
	writeReleaseFile(t, filepath.Join(spec.Source, "account/events.yaml"), "account.work:\n  account_id: text\n  note: text\n")
	writeReleaseFile(t, filepath.Join(spec.Source, "account/nodes.yaml"), "intake:\n  account.ready:\n    emit: {event: account.work, fields: {account_id: payload.account_id, note: payload.note}}\n")
	path := filepath.Join(spec.Source, "account/agents.yaml")
	agents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	workers := strings.Replace(string(agents), "account.ready", "account.work", 1)
	if scenario == "subset" {
		workers += "peer:\n  role: peer\n  intent: {inline: 'Hold the peer.'}\n  model: regular\n  subscriptions: [account.work]\n"
	}
	writeReleaseFile(t, path, workers)
	if !crash && scenario != "dead_letter" {
		writeReleaseFile(t, filepath.Join(spec.Source, "policy.yaml"), "handler_retry_base_seconds: 3600\n")
	}
	start := func() *releaseServeProcess {
		t.Helper()
		p := startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("serve: %v\n%s", err, p.output.String())
		}
		return p
	}
	p := start()
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	run := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
	if err := p.rpc.call(ctx, "event.publish", map[string]any{
		"run_id": run, "event_name": "account.asked", "payload": map[string]any{"account_id": "first", "note": "cut"},
	}, new(map[string]any)); err != nil {
		t.Fatal(err)
	}
	kill := func() {
		t.Helper()
		if err := p.killAndWait(goldenShutdownGrace); err != nil || p.waitError() == nil {
			t.Fatalf("kill: %v, process %v", err, p.waitError())
		}
	}
	if crash {
		select {
		case <-cut:
		case <-ctx.Done():
			t.Fatal("first call did not reach the cut")
		}
		pauseFullLifecycleRun(t, p.rpc, run)
		kill()
		releaseCut()
		p = start()
		if scenario == "begun" {
			continueFullLifecycleRun(t, p.rpc, run)
		}
	}
	if scenario == "begun" || scenario == "subset" {
		select {
		case <-held:
		case <-ctx.Done():
			t.Fatal("model call did not reach the cut")
		}
	}
	status := "failed"
	switch scenario {
	case "begun":
		status = "in_progress"
	case "delivered", "dead_letter":
		status = scenario
	}
	var original string
	var events []goldenEvent
	wait := func(check func() bool) {
		t.Helper()
		if err := pollReleaseCondition(ctx, 40*time.Millisecond, func() (bool, error) {
			var err error
			events, err = listGoldenEvents(ctx, p.rpc, run)
			return err == nil && check(), err
		}); err != nil {
			t.Fatalf("wait: %v; events %+v\n%s", err, events, p.output.String())
		}
	}
	wait(func() bool {
		for _, e := range events {
			for _, d := range e.Deliveries {
				if d.SubscriberID == "clerk" && d.Status == status && (status != "failed" || d.RetryScheduled) {
					original = e.EventID
					return true
				}
			}
		}
		return false
	})
	replay := func(key string, subset, refuse bool) string {
		t.Helper()
		args := []string{"event", "replay", original, "--idempotency-key", key, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile}
		if subset {
			args = append(args, "--subscriber", "clerk")
		}
		result := runReleaseCommand(t, goldenStartupTimeout, dir, spec.Env, "", binary, args...)
		if refuse {
			if result.err == nil || !strings.Contains(result.output, "EVENT_REPLAY_NOT_ELIGIBLE") {
				t.Fatalf("expected refusal: %v %s", result.err, result.output)
			}
		} else if result.err != nil {
			t.Fatalf("replay: %v %s\n%s", result.err, result.output, p.output.String())
		}
		return result.output
	}
	if scenario == "begun" || scenario == "subset" {
		replay("all", false, true)
		wait(func() bool {
			for _, e := range events {
				if e.SourceEventID == original && e.EventName == "event.replayed" {
					t.Fatal("refusal wrote an audit")
				}
				if e.EventID == original {
					for _, d := range e.Deliveries {
						if d.SubscriberID == "clerk" && d.Status != status {
							t.Fatalf("refusal changed the original: %+v", d)
						}
					}
				}
			}
			return true
		})
	}
	if scenario == "kill_after_replay" {
		pauseFullLifecycleRun(t, p.rpc, run)
	}
	if scenario != "begun" {
		replay("replacement", scenario == "subset", false)
		replay("replacement", scenario == "subset", false)
	}
	if scenario == "kill_after_replay" {
		kill()
		p = start()
	}
	if crash && scenario != "begun" || scenario == "kill_after_replay" {
		continueFullLifecycleRun(t, p.rpc, run)
	}
	unblock()
	var replacement string
	wait(func() bool {
		var originals, replays, audits, answers int
		for _, e := range events {
			if e.EventID == original {
				for _, d := range e.Deliveries {
					if d.SubscriberID == "peer" {
						if d.Status != "delivered" {
							return false
						}
						continue
					}
					originals++
					if status == "failed" {
						if d.Status != "canceled" || d.ReasonCode != "replay_replaced" || d.RetryScheduled || !d.Terminal {
							t.Fatalf("old retry: %+v", d)
						}
					} else if scenario == "begun" {
						if d.Status != "delivered" {
							return false
						}
						answers++
					} else if d.Status != status {
						t.Fatalf("terminal history changed: %+v", d)
					}
				}
			} else if e.SourceEventID == original {
				if e.EventName == "event.replayed" {
					audits++
				} else if len(e.Deliveries) == 1 && e.Deliveries[0].SubscriberID == "clerk" {
					replays++
					replacement = e.EventID
					d := e.Deliveries[0]
					if !d.Terminal {
						return false
					}
					if scenario == "give_up" && d.Status == "dead_letter" {
						continue
					}
					if d.Status != "delivered" || d.RetryCount != 0 {
						t.Fatalf("replay delivery: %+v", d)
					}
					answers++
				}
			}
		}
		if originals != 1 || replays > 1 || audits > 1 || answers > 1 {
			t.Fatalf("unexpected counts: originals=%d replays=%d audits=%d answers=%d", originals, replays, audits, answers)
		}
		if scenario == "begun" {
			return replays == 0 && audits == 0 && answers == 1
		}
		return replays == 1 && audits == 1 && (answers == 1 || scenario == "give_up")
	})
	if status == "failed" {
		if output := replay("fresh", true, true); !strings.Contains(output, replacement) {
			t.Fatalf("refusal did not name %s: %s", replacement, output)
		}
	}
	var diagnosed goldenDiagnosis
	if err := pollReleaseCondition(ctx, 50*time.Millisecond, func() (bool, error) {
		err := p.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": run}, &diagnosed)
		return err == nil && diagnosed.TestQuiescence.Ready && goldenActiveWork(diagnosed.TestQuiescence) == 0, err
	}); err != nil {
		t.Fatalf("run not settled: %v %+v", err, diagnosed)
	}
	if calls.Load() != 2 || scenario == "subset" && peers.Load() != 1 || (tools.Load() == 1) != (scenario == "kill") || tools.Load() > 1 {
		t.Fatalf("calls=%d peers=%d tools=%d", calls.Load(), peers.Load(), tools.Load())
	}
	visible := map[string]int{}
	for _, conversation := range listGoldenConversations(t, ctx, p.rpc, run) {
		var page struct {
			Turns      []goldenTurn `json:"turns"`
			NextCursor string       `json:"next_cursor"`
		}
		if err := p.rpc.call(ctx, "conversation.list_turns", map[string]any{"session_id": conversation.SessionID, "limit": 100}, &page); err != nil || page.NextCursor != "" {
			t.Fatalf("turn readback: %v %s", err, page.NextCursor)
		}
		for _, turn := range page.Turns {
			if turn.Failure != nil || !turn.ParseOK {
				continue
			}
			var detail releaseTurnDetail
			if err := p.rpc.call(ctx, "conversation.get_turn", map[string]any{"session_id": conversation.SessionID, "turn_id": turn.TurnID}, &detail); err != nil {
				t.Fatal(err)
			}
			if detail.Turn.AssistantVisibleOutput != "" {
				visible[turn.TriggerEventID]++
			}
		}
	}
	wantOld, wantNew := 0, 1
	if scenario == "begun" || scenario == "delivered" || scenario == "subset" {
		wantOld = 1
	}
	if scenario == "begun" || scenario == "give_up" {
		wantNew = 0
	}
	if visible[original] != wantOld || visible[replacement] != wantNew {
		t.Fatalf("committed answers: %v; want old=%d new=%d", visible, wantOld, wantNew)
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}
