package releasee2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type forkAgentCase struct {
	name                                   string
	agents                                 int
	memory, changed, paused, partial, step bool
}

func TestForkAgentCallsBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, tc := range []forkAgentCase{
			{name: "two_with_step", agents: 2, step: true},
			{name: "three_changed", agents: 3, changed: true},
			{name: "two_memory", agents: 2, memory: true},
			{name: "three_memory_changed", agents: 3, memory: true, changed: true},
			{name: "paused_no_point", agents: 2, paused: true, step: true},
			{name: "one_finished", agents: 2, partial: true},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				proveForkAgentCalls(t, binary, filepath.Join(root, backend, tc.name), backend, tc)
			})
		}
	}
}

func proveForkAgentCalls(t *testing.T, binary, dir, backend string, tc forkAgentCase) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(req llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}
		if tc.partial && req.Number <= 2 && strings.Contains(string(req.Body), "Hold this task.") {
			select {
			case <-release:
			case <-ctx.Done():
				return llmapi.Reply{}, ctx.Err()
			}
			reply.Text = ""
			reply.Tools = []llmapi.ToolCall{{ID: "mark", Name: "emit_cut_marker", Arguments: []byte(`{"note":"cut"}`)}}
		}
		return reply, nil
	})
	store := goldenSQLiteStore(dir)
	if backend == "postgres" {
		store = goldenPostgresStore(t, os.Getenv(goldenPostgresEnv))
	}
	spec := handedOffRestartSpec(t, binary, dir, backend, store, model.URL, "fork-agent-ingress", handedOffRestartCut{kill: true})
	owner, eventName, memory := spec.Source, "task.requested", ""
	if tc.memory {
		owner, eventName, memory = filepath.Join(spec.Source, "account"), "account.ready", "  memory: true\n"
		writeReleaseFile(t, filepath.Join(spec.Source, "schema.yaml"), `stages: []
inputs: [task.requested, inbound.simple.raw]
outputs: [account.ready, inbound.simple.raw]
connect:
  - {event: account.ready, from: ., to: account, resolution: select-or-create}
`)
		writeReleaseFile(t, filepath.Join(spec.Source, "events.yaml"), `task.requested:
  note: text
account.ready:
  _key: account_id
  account_id: text
  note: text
`)
		writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), `route:
  task.requested:
    emit: {event: account.ready, fields: {account_id: 'first', note: payload.note}}
  inbound.simple.raw:
    emit: {event: account.ready, fields: {account_id: 'first', note: payload.provider_event_id}}
`)
		writeReleaseFile(t, filepath.Join(owner, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeReleaseFile(t, filepath.Join(owner, "schema.yaml"), "instance: account_id\nstages: {open: {}}\ninputs: [account.ready]\n")
		writeReleaseFile(t, filepath.Join(owner, "state.yaml"), "account_id: text\n")
		for _, file := range []string{"agents.yaml", "prompts/worker.md"} {
			if err := os.Remove(filepath.Join(spec.Source, file)); err != nil {
				t.Fatal(err)
			}
		}
	}
	agents := []string{"worker", "helper", "reader"}[:tc.agents]
	var declarations strings.Builder
	for _, name := range agents {
		prompt := "Finish the test task.\n"
		emits := ""
		if tc.partial && name == "worker" {
			prompt = "Hold this task.\n"
			emits = "  emit_events: [cut.marker]\n"
		}
		fmt.Fprintf(&declarations, "%s:\n  role: worker\n  intent: prompts/%s.md\n  model: regular\n%s%s  subscriptions: [%s]\n", name, name, memory, emits, eventName)
		writeReleaseFile(t, filepath.Join(owner, "prompts", name+".md"), prompt)
	}
	writeReleaseFile(t, filepath.Join(owner, "agents.yaml"), declarations.String())
	if tc.step {
		writeReleaseFile(t, filepath.Join(spec.Source, "nodes.yaml"), "observer:\n  task.requested:\n    emit: {event: proof.answered}\n")
	}
	if tc.partial {
		writeReleaseFile(t, filepath.Join(spec.Source, "schema.yaml"), "stages: []\ninputs: [task.requested, inbound.simple.raw]\noutputs: [inbound.simple.raw, proof.answered, cut.marker]\n")
		writeReleaseFile(t, filepath.Join(spec.Source, "events.yaml"), "task.requested:\n  note: text\nproof.answered:\ncut.marker:\n  note: text\n")
	}
	start := func() *releaseServeProcess {
		p := startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("start: %v\n%s", err, p.output.String())
		}
		return p
	}
	stop := func(p *releaseServeProcess) {
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatalf("stop: %v\n%s", err, p.output.String())
		}
	}
	var target, targetHash string
	if tc.changed {
		// Serve both sources, then select the earlier one explicitly at the cut.
		p := start()
		targetHash = goldenServedBundleHash(t, p.rpc, "live")
		stop(p)
		target = filepath.Join(dir, "target", "ingress")
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(target, os.DirFS(spec.Source)); err != nil {
			t.Fatal(err)
		}
		for _, name := range agents {
			writeReleaseFile(t, filepath.Join(owner, "prompts", name+".md"), "Answer the original task.\n")
		}
	}
	p := start()
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	if tc.changed && targetHash == bundle {
		t.Fatal("no source change")
	}
	source := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
	if tc.paused {
		pauseFullLifecycleRun(t, p.rpc, source)
	}
	input := publishRestartFixtureEvent(t, ctx, p, bundle, source, "task.requested", "fork-input")
	point := input
	if tc.partial {
		waitForkAgentInput(t, ctx, p, source, eventName, agents, false, true)
		unblock()
	}
	if !tc.paused {
		event := waitForkAgentInput(t, ctx, p, source, eventName, agents, tc.step, false)
		if tc.memory {
			point = event.EventID
		}
	}
	wantSource := len(agents)
	if tc.partial {
		events, err := listGoldenEvents(ctx, p.rpc, source)
		if err != nil {
			t.Fatal(err)
		}
		for _, event := range events {
			if event.EventName == "cut.marker" && event.SourceEventID == input {
				point = event.EventID
			}
		}
		if point == input {
			t.Fatal("worker never published the cut marker")
		}
	}
	before := len(model.Requests())
	if tc.paused && before != 0 || !tc.paused && before != wantSource {
		t.Fatalf("source calls=%d, paused=%v agents=%v", before, tc.paused, agents)
	}
	cli := func(args ...string) string {
		result := runReleaseCommand(t, 30*time.Second, dir, spec.Env, "", binary, append(args, "--config", spec.ConfigPath, "--api-server", p.apiBase, "--api-token-file", spec.TokenFile)...)
		if result.err != nil {
			t.Fatalf("%v: %v\n%s\n%s", args, result.err, result.output, p.output.String())
		}
		return result.output
	}
	args := []string{"run", "fork", source}
	if !tc.paused {
		args = append(args, "--at-event", point)
	}
	if tc.changed {
		args = append(args, "--source", target)
	}
	fork := cli(args...)
	match := regexp.MustCompile(`fork_run_id=([0-9a-f-]{36})`).FindStringSubmatch(fork)
	if len(match) != 2 || !strings.Contains(fork, "Fork created") || !strings.Contains(fork, "status=live") {
		t.Fatal(fork)
	}
	child := match[1]
	if tc.partial {
		agents = []string{"worker"}
	}
	event := waitForkAgentInput(t, ctx, p, child, eventName, agents, tc.step, false)
	status := cli("run", "status", child)
	if strings.Contains(status, "dead letter") || strings.Contains(status, "terminal_failure") {
		t.Fatal(status)
	}
	calls := model.Requests()
	wantCalls := len(agents)
	if len(calls) != before+wantCalls {
		t.Fatalf("calls before=%d total=%d want %d fork calls; %s", before, len(calls), wantCalls, status)
	}
	inputCalls := 0
	for _, request := range calls[before:] {
		if strings.Contains(string(request.Body), "fork-input") {
			inputCalls++
		}
		if tc.changed && !strings.Contains(string(request.Body), "Finish the test task.") {
			t.Fatalf("wrong fork request: %s", request.Body)
		}
	}
	if inputCalls != len(agents) {
		t.Fatalf("input reached the model %d times, want %d", inputCalls, len(agents))
	}
	stop(p)
	if tc.changed {
		spec.Source = target
	}
	p = start()
	waitForFullLifecycleRunStatus(t, p.rpc, child, "live")
	waitForFullLifecycleRunStatus(t, p.rpc, source, "paused")
	if got := waitForkAgentInput(t, ctx, p, child, eventName, agents, tc.step, false); !reflect.DeepEqual(got, event) {
		t.Fatalf("restart changed delivery: before=%+v after=%+v", event, got)
	}
	stop(p)
	if got := len(model.Requests()); got != len(calls) {
		t.Fatalf("restart repeated model calls: %d -> %d", len(calls), got)
	}
}

func waitForkAgentInput(t *testing.T, ctx context.Context, p *releaseServeProcess, run, eventName string, agents []string, step, held bool) goldenEvent {
	t.Helper()
	var input goldenEvent
	err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, p.rpc, run)
		if err != nil {
			return false, err
		}
		answers := 0
		input = goldenEvent{}
		for _, event := range events {
			switch event.EventName {
			case eventName:
				if input.EventID != "" {
					return false, fmt.Errorf("duplicate input: %s", event.EventID)
				}
				input = event
			case "proof.answered":
				answers++
			}
		}
		if input.EventID == "" {
			return false, nil
		}
		if len(input.DeadLetters) != 0 {
			return false, fmt.Errorf("dead letters: %s", input.DeadLetters)
		}
		want := map[string]string{}
		for _, name := range agents {
			want["agent/"+name] = "delivered"
		}
		if held {
			want["agent/worker"] = "in_progress"
		}
		if step {
			want["node/Lg.b2JzZXJ2ZXI"] = "delivered"
		}
		if len(input.Deliveries) != len(want) {
			return false, fmt.Errorf("want %v, got %+v", want, input.Deliveries)
		}
		for _, d := range input.Deliveries {
			key := d.SubscriberType + "/" + d.SubscriberID
			state, ok := want[key]
			if !ok || d.RetryCount != 0 || d.DeliveryID == "" {
				return false, fmt.Errorf("unexpected delivery: %+v", d)
			}
			if d.Status != state || d.Terminal != (state == "delivered") {
				return false, nil
			}
			delete(want, key)
		}
		if answers > 1 || !step && answers != 0 {
			return false, fmt.Errorf("step emitted %d times", answers)
		}
		return !step || answers == 1, nil
	})
	if err != nil {
		t.Fatalf("run %s: %+v %v\n%s", run, input, err, p.output.String())
	}
	return input
}
