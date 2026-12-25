package serveapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/division-sh/swarm/tests/support/testutil/testprocess"
)

func TestAgentRemovalAndRecoveryBothStores(t *testing.T) {
	if root := os.Getenv("SWARM_TEST_AGENT_MOVE_ROOT"); root != "" {
		runAgentMoveChild(t, root)
		return
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		cells := []string{"idle", "unused", "rename", "only", "two", "paused", "waiting", "interrupted", "question", "plan", "partial", "model", "third", "retiring", "retiring_forward", "keyed", "fork_remove", "fork_add"}
		if os.Getenv("SWARM_TEST_3233_MASTER_BINARY") != "" {
			cells = append(cells, "locked_removal", "locked_previous", "locked_child", "locked_agent_child", "locked_pack", "locked_fork_old", "locked_fork_new", "locked_fork_cross", "fork_source")
		}
		for _, cell := range cells {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				h := newAgentMoveFixture(t, backend, cell)
				h.exercise(cell)
			})
		}
	}
}

type agentMoveFixture struct {
	t                                                 *testing.T
	root, state, config, backend, location, run, hash string
	provider, other                                   *llmapi.Server
	entered, release                                  chan struct{}
	unblock                                           func()
	question                                          atomic.Bool
	hold                                              atomic.Bool
	cut                                               string
}

type agentMovePlanCut struct {
	pipeline.WorkflowPersistenceOwner
}

func (s agentMovePlanCut) ReconcileDynamicFlowRuntimeReadinessPlans(ctx context.Context, req []pipeline.DynamicFlowRuntimeReadinessPlanReconciliation, at time.Time) ([]pipeline.DynamicFlowRuntimeReadinessPlanReconciliationResult, error) {
	rows, err := s.WorkflowPersistenceOwner.ReconcileDynamicFlowRuntimeReadinessPlans(ctx, req, at)
	if err == nil && len(rows) != 0 {
		fmt.Println("agent move plan committed:", req[0].Expected.BundleHash)
		<-ctx.Done()
	}
	return rows, err
}

type partialAgentMoveCut struct {
	manager.AgentLifecycleStateReader
	census manager.AgentLifecycleCellCensus
}

func (s partialAgentMoveCut) LoadAgentLifecycleState(ctx context.Context, id agentidentity.Identity) (manager.AgentLifecycleState, bool, error) {
	state, found, err := s.AgentLifecycleStateReader.LoadAgentLifecycleState(ctx, id)
	if err != nil || !found {
		return state, found, err
	}
	rows, err := s.census.ListDurableAgentLifecycleStates(ctx)
	if err != nil {
		return state, found, err
	}
	if len(rows) == 2 && (rows[0].ProcessBinding.BundleHash != rows[1].ProcessBinding.BundleHash ||
		rows[0].Topology.Authority.Readiness.PlanFingerprint != rows[1].Topology.Authority.Readiness.PlanFingerprint) {
		fmt.Println("one agent moved")
		<-ctx.Done()
	}
	return state, found, nil
}

func runAgentMoveChild(t *testing.T, root string) {
	t.Helper()
	if cut := os.Getenv("SWARM_TEST_AGENT_MOVE_CUT"); cut == "plan" || cut == "partial" {
		previous := projectRuntimePersistenceForServe
		projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
			p := previous(owner)
			if cut == "partial" {
				roles := &p.deps.ManagerPersistenceRoles
				roles.LifecycleState = partialAgentMoveCut{roles.LifecycleState, roles.LifecycleCensus}
			} else {
				p.deps.WorkflowPersistence = pipeline.NewWorkflowPersistence(agentMovePlanCut{p.deps.EventStore.(pipeline.WorkflowPersistenceOwner)})
			}
			return p
		}
	}
	opts := cliapp.DefaultServeOptions()
	opts.SourceRoot, opts.ConfigPath = root, os.Getenv("SWARM_TEST_AGENT_MOVE_CONFIG")
	opts.SwarmDir, opts.SwarmDirSet = os.Getenv("SWARM_TEST_AGENT_MOVE_STATE"), true
	opts.StoreMode, opts.StoreModeSet = os.Getenv("SWARM_TEST_AGENT_MOVE_STORE"), true
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = "host", true
	opts.APIListenAddr, opts.MCPListenAddr = "127.0.0.1:0", "127.0.0.1:0"
	opts.NoColor, opts.SelfCheck = true, true
	opts.Output, opts.ErrorOutput = os.Stdout, os.Stderr
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt)
	defer stop()
	if os.Getenv("SWARM_TEST_AGENT_MOVE_CUT") == "handoff" {
		installHandoffCommitProbe(&opts, ctx)
	}
	if os.Getenv("SWARM_TEST_AGENT_MOVE_CUT") == "failure" {
		installHandoffFailure(&opts)
	}
	if code := runFrom(ctx, repoRootForTest(), opts); code != 0 {
		t.Fatalf("serve exit=%d", code)
	}
}

func newAgentMoveFixture(t *testing.T, backend, cell string) *agentMoveFixture {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	h := &agentMoveFixture{t: t, root: t.TempDir(), state: t.TempDir(), backend: backend, entered: make(chan struct{}), release: make(chan struct{})}
	h.put("manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	h.put("schema.yaml", "stages: []\ninputs: [task.requested]\n")
	h.put("events.yaml", "task.requested:\n  note: text\n")
	h.provider = llmapi.New(t, llmapi.OpenAIResponses, "/v1/responses", "restart-key", func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprintf("reply-%d", request.Number), Model: "resume-model", Text: "Done.", TextID: fmt.Sprintf("text-%d", request.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if h.hold.CompareAndSwap(true, false) {
			close(h.entered)
			<-h.release
		}
		if h.question.CompareAndSwap(true, false) {
			reply.Text = ""
			reply.Tools = []llmapi.ToolCall{{ID: "ask", OutputID: "out", Name: "ask_human", Arguments: json.RawMessage(`{"scope":"global","category":"review","description":"Review the work"}`)}}
		}
		return reply, nil
	})
	h.unblock = sync.OnceFunc(func() { close(h.release) })
	t.Cleanup(h.unblock)
	h.location = filepath.Join(h.state, "selected.sqlite")
	if backend == "postgres" {
		h.location = testutil.StartEmptyPostgresDSN(t)
		h.config = writeChannelOnboardingPostgresRuntimeConfig(t, h.location)
	} else {
		h.config = writeStandingMockRuntimeConfig(t, backend, h.location)
	}
	const profile = "openai_responses"
	configureProviderResume(t, h.config, profile, h.provider.URL)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(h.state, "credentials.json"))
	secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	selected, err := llmselection.ResolveActiveBackend(profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := secrets.Set(t.Context(), selected.Credential.EnvVar, "restart-key"); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *agentMoveFixture) put(name, text string) {
	h.t.Helper()
	path := filepath.Join(h.root, name)
	if text == "" {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			h.t.Fatal(err)
		}
		return
	}
	writeWorkflowValidationFixtureFile(h.t, path, text)
}

func (h *agentMoveFixture) agents(names ...string) string {
	var out strings.Builder
	for _, name := range names {
		fmt.Fprintf(&out, "%s:\n  role: %s\n  model: resume-model\n  intent: {inline: 'Finish the task.'}\n  subscriptions: [task.requested]\n", name, name)
		if name == "asker" {
			out.WriteString("  permissions: [ask_human]\n")
		}
	}
	return out.String()
}

func (h *agentMoveFixture) launch() *channelOnboardingCrashServeProcess {
	h.t.Helper()
	return startServedCrashProcessBeforeReadiness(h.t, "TestAgentRemovalAndRecoveryBothStores", []string{
		"SWARM_TEST_AGENT_MOVE_ROOT=" + h.root, "SWARM_TEST_AGENT_MOVE_CONFIG=" + h.config,
		"SWARM_TEST_AGENT_MOVE_STORE=" + h.backend, "SWARM_TEST_AGENT_MOVE_STATE=" + h.state, "SWARM_TEST_AGENT_MOVE_CUT=" + h.cut,
	})
}

func (h *agentMoveFixture) start() (*channelOnboardingCrashServeProcess, string) {
	h.t.Helper()
	p := h.launch()
	return p, p.endpoint(h.t) + "/v1/rpc"
}

func (h *agentMoveFixture) send(endpoint, key string, want ...string) string {
	return h.sendEvent(endpoint, "task.requested", key, want...)
}

func (h *agentMoveFixture) sendEvent(endpoint, event, key string, want ...string) string {
	return h.sendNote(endpoint, event, key, key, want...)
}

func (h *agentMoveFixture) sendNote(endpoint, event, key, note string, want ...string) string {
	h.t.Helper()
	params := map[string]any{"event_name": event, "payload": map[string]any{"note": note}, "idempotency_key": key}
	if h.run != "" {
		params["run_id"] = h.run
	}
	seed := requireServedEventPublishRPCResult(h.t, endpoint, params)
	if h.run != "" && h.run != seed.RunID {
		h.t.Fatalf("changed run %s -> %s", h.run, seed.RunID)
	}
	h.run = seed.RunID
	if want == nil {
		return seed.EventID
	}
	h.waitMessage(endpoint, seed.EventID, want)
	return seed.EventID
}

func (h *agentMoveFixture) waitMessage(endpoint, eventID string, want []string) {
	h.t.Helper()
	for deadline := time.Now().Add(serveRuntimeReadyTimeout); time.Now().Before(deadline); {
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(h.t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
		if len(event.Deliveries) != len(want) {
			h.t.Fatalf("deliveries=%+v want %v", event.Deliveries, want)
		}
		pending := false
		remaining := slices.Clone(want)
		for _, d := range event.Deliveries {
			index := slices.Index(remaining, d.SubscriberID)
			if index < 0 {
				h.t.Fatalf("unexpected subscriber or duplicate: %+v want %v", d, want)
			}
			remaining = slices.Delete(remaining, index, index+1)
			if !d.Terminal {
				pending = true
				continue
			}
			if d.Status != "delivered" || d.RetryCount != 0 {
				h.t.Fatalf("unexpected delivery %+v", d)
			}
		}
		if !pending {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatal("agent message did not settle")
}

func (h *agentMoveFixture) stop(p *channelOnboardingCrashServeProcess) {
	h.t.Helper()
	if err := p.stop(); err != nil {
		h.t.Fatalf("stop: %v: %s", err, p.output.String())
	}
}

func (h *agentMoveFixture) control(endpoint, action string) {
	h.t.Helper()
	requireServedOKJSONRPC(h.t, endpoint, "run."+action, map[string]any{"run_id": h.run, "idempotency_key": action + "-" + h.run})
}

func (h *agentMoveFixture) verify() (int, string) {
	h.t.Helper()
	var out, diag bytes.Buffer
	code := executeCLIFrom(h.t.Context(), repoRootForTest(), []string{"verify", h.root, "--config", h.config, "--swarm-dir", h.state}, &out, &diag, nil)
	return code, out.String() + diag.String()
}

func (h *agentMoveFixture) inspect() map[string]storetest.SelectedForkStorageTableSnapshot {
	h.t.Helper()
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(h.backend, h.location)
	if err != nil {
		h.t.Fatal(err)
	}
	defer reader.Close()
	return readBundleTreeProbe(h.t, reader)
}

func (h *agentMoveFixture) refused(before map[string]storetest.SelectedForkStorageTableSnapshot, words ...string) {
	h.t.Helper()
	code, verify := h.verify()
	if code != 6 {
		h.t.Fatalf("verify exit=%d: %s", code, verify)
	}
	p := h.launch()
	select {
	case <-p.exited:
	case <-time.After(serveRuntimeReadyTimeout):
		h.t.Fatal("startup did not refuse")
	}
	if p.waitError() == nil || serveOutputIsReady(p.output.String()) {
		h.t.Fatalf("unexpected startup: %s", p.output.String())
	}
	for _, text := range []string{verify, p.output.String()} {
		for _, word := range append(words, h.run, "bundle upgrade would strand retained work", "agents.yaml", "previous files") {
			if !strings.Contains(text, word) {
				h.t.Fatalf("missing %q: %s", word, text)
			}
		}
	}
	if after := h.inspect(); !reflect.DeepEqual(before, after) {
		h.t.Fatal("refusal changed retained run or work")
	}
}

func (h *agentMoveFixture) exercise(cell string) {
	h.t.Helper()
	if cell == "keyed" {
		h.keyedRemoval()
		return
	}
	if strings.Contains(cell, "fork_") {
		h.forkChange(cell)
		return
	}
	before, after := []string{"worker", "helper"}, []string{"worker"}
	switch cell {
	case "rename":
		after = []string{"worker", "aide"}
	case "only":
		before, after = []string{"helper"}, nil
	case "two":
		before = []string{"worker", "helper", "extra"}
	case "waiting", "interrupted":
		before, after = []string{"helper"}, nil
	case "question":
		before, after = []string{"asker"}, nil
	case "plan", "partial", "model", "third":
		after = before
	}
	h.put("agents.yaml", h.agents(before...))
	h.hash = servedEventPublishFixtureBundleHash(h.t, h.root)
	p, endpoint := h.start()
	if cell != "unused" {
		if cell == "question" {
			h.question.Store(true)
		}
		h.send(endpoint, "first", before...)
	} else {
		h.run = requireServedLiveLandingRunID(h.t, endpoint, h.hash, ".")
	}
	if cell == "paused" || cell == "waiting" {
		h.control(endpoint, "pause")
	}
	var waiting string
	if cell == "waiting" {
		waiting = h.send(endpoint, "waiting")
	}
	if cell == "interrupted" {
		h.hold.Store(true)
		waiting = h.send(endpoint, "cut")
		select {
		case <-h.entered:
		case <-time.After(serveRuntimeReadyTimeout):
			h.t.Fatal("model call not reached")
		}
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(h.t, endpoint, "event.get", map[string]any{"event_id": waiting}, &event)
		if len(event.Deliveries) != 1 || event.Deliveries[0].SubscriberID != "helper" || event.Deliveries[0].Status != "in_progress" {
			h.t.Fatalf("expected the removed agent's claimed delivery: %+v", event.Deliveries)
		}
		if err := p.kill(); err != nil {
			h.t.Fatal(err)
		}
	} else {
		h.stop(p)
	}
	old := h.inspect()
	h.put("agents.yaml", h.agents(after...))
	if strings.HasPrefix(cell, "locked_") {
		h.locked(cell, before, after, old)
		return
	}
	if cell == "model" {
		h.interruptModel(before)
		return
	}
	if cell == "plan" || cell == "partial" || cell == "third" || cell == "retiring" || cell == "retiring_forward" {
		h.interruptMove(cell, before, after)
		return
	}
	switch cell {
	case "question", "waiting", "interrupted":
		reason := map[string]string{"question": "open question", "waiting": "pending", "interrupted": "unfinished turn or provider call"}[cell]
		if cell == "interrupted" {
			h.refused(old, before[0], reason, "in_progress", "task.requested")
		} else {
			h.refused(old, before[0], reason)
		}
		h.put("agents.yaml", h.agents(before...))
		p, endpoint = h.start()
		if cell == "waiting" {
			h.control(endpoint, "continue")
			h.waitMessage(endpoint, waiting, before)
		} else if cell == "interrupted" {
			var event operatorread.OperatorEventFull
			waitSessionRecovery(h.t, func() bool {
				requireServedJSONRPCResult(h.t, endpoint, "event.get", map[string]any{"event_id": waiting}, &event)
				return len(event.Deliveries) == 1 && event.Deliveries[0].Terminal
			}, func() string { return fmt.Sprint(event.Deliveries) })
			d := event.Deliveries[0]
			if d.SubscriberID != "helper" || d.RetryScheduled || d.Status != "delivered" && d.Status != "dead_letter" {
				h.t.Fatalf("interrupted delivery: %+v", d)
			}
		} else if cell == "question" {
			var pending cursorMailboxPage
			requireServedJSONRPCResult(h.t, endpoint, "mailbox.list", map[string]any{"run_id": h.run, "status": "pending", "anchor_kind": "human_task"}, &pending)
			if len(pending.Items) != 1 {
				h.t.Fatalf("pending questions: %+v", pending)
			}
			params := lifecycleDecisionParamsFromEndpoint(h.t, endpoint, pending.Items[0].Card.CardID, "approve")
			requireServedOKJSONRPC(h.t, endpoint, "mailbox.decide", params)
		}
		h.send(endpoint, "restored", before...)
		h.stop(p)
		h.put("agents.yaml", "")
		p, _ = h.start()
		h.stop(p)
		return
	}
	if code, text := h.verify(); code != 0 {
		h.t.Fatalf("verify exit=%d: %s", code, text)
	}
	for i := 0; i < 2; i++ {
		p, endpoint = h.start()
		if i == 0 && cell == "paused" {
			h.control(endpoint, "continue")
		}
		if len(after) > 0 {
			h.send(endpoint, fmt.Sprintf("next-%d", i), after...)
		}
		h.stop(p)
	}
	h.put("agents.yaml", h.agents(before...))
	p, endpoint = h.start()
	h.send(endpoint, "reintroduced", before...)
	h.stop(p)
}

func (h *agentMoveFixture) fork(endpoint string, options ...string) string {
	h.t.Helper()
	args := append([]string{"run", "fork", h.run, "--json", "--idempotency-key", "agent-fork"}, options...)
	out, diag, code := runServedCLICommand(h.t, endpoint, args)
	var fork apiv1.RunForkExecutionResult
	if code != 0 || json.Unmarshal([]byte(out), &fork) != nil || fork.SourceRunStatus != "paused" || fork.ForkRunStatus != "live" || fork.ForkRunID == "" {
		h.t.Fatalf("fork exit=%d: %s %s", code, out, diag)
	}
	return fork.ForkRunID
}

func (h *agentMoveFixture) forkChange(cell string) {
	h.t.Helper()
	before, after := []string{"worker"}, []string{"worker", "helper"}
	if cell == "fork_remove" {
		before, after = after, before
	}
	h.put("agents.yaml", h.agents(before...))
	p, endpoint := h.start()
	h.send(endpoint, "first", before...)
	if cell == "fork_source" {
		h.stop(p)
		original := h.root
		h.root = h.t.TempDir()
		for _, name := range []string{"manifest.yaml", "schema.yaml", "events.yaml"} {
			raw, err := os.ReadFile(filepath.Join(original, name))
			if err != nil {
				h.t.Fatal(err)
			}
			h.put(name, string(raw))
		}
		h.put("agents.yaml", h.agents(after...))
		p, endpoint = h.start()
		h.send(endpoint, "new-source", after...)
		h.run = h.fork(endpoint, "--source", original)
	} else {
		h.run = h.fork(endpoint)
	}
	h.send(endpoint, "fork-before", before...)
	h.stop(p)
	calls := len(h.provider.Requests())
	h.put("agents.yaml", h.agents(after...))
	if strings.HasPrefix(cell, "locked_") {
		// With #3227 the larger set starts; switching back strands the added agent.
		h.legacyStart("")
		h.put("agents.yaml", h.agents(before...))
		h.legacyStart("readiness_takeover_must_only_rebind_execution")
		if cell != "locked_fork_old" {
			h.put("agents.yaml", h.agents(after...))
			h.legacyStart("readiness_plan_changed")
		}
		if cell == "locked_fork_cross" {
			h.put("agents.yaml", h.agents(before...))
			h.legacyStart("readiness_takeover_must_only_rebind_execution")
			h.put("agents.yaml", h.agents(after...))
			h.legacyStart("readiness_plan_changed")
			h.put("agents.yaml", h.agents(before...))
			after = before
		} else if cell == "locked_fork_old" {
			after = before
		}
	}
	for i := 0; i < 2; i++ {
		p, endpoint = h.start()
		requireServedRunStatus(h.t, endpoint, h.run, "live")
		h.send(endpoint, fmt.Sprintf("fork-after-%d", i), after...)
		calls += len(after)
		if got := len(h.provider.Requests()); got != calls {
			h.t.Fatalf("fork repeated or lost a turn: got %d calls want %d", got, calls)
		}
		h.stop(p)
	}
}

func (h *agentMoveFixture) keyedRemoval() {
	h.t.Helper()
	h.put("schema.yaml", "stages: []\ninputs: [task.requested]\nconnect:\n  - {event: task.requested, from: ., to: customer, resolution: select-or-create}\n")
	h.put("customer/manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
	h.put("customer/schema.yaml", "instance: note\nstages: []\ninputs: [task.requested]\n")
	h.put("customer/state.yaml", "note: text\n")
	h.put("customer/agents.yaml", h.agents("worker", "helper"))
	p, endpoint := h.start()
	h.send(endpoint, "first", "worker", "helper")
	h.stop(p)
	old := h.agentRows()
	h.put("customer/agents.yaml", h.agents("worker"))
	p, endpoint = h.start()
	h.sendNote(endpoint, "task.requested", "first-again", "first", "worker")
	h.stop(p)
	current := h.agentRows()
	if len(old) != 2 || len(current) != 2 || len(h.provider.Requests()) != 3 {
		h.t.Fatalf("expected two retained agents and three calls: %v -> %v, calls=%d", old, current, len(h.provider.Requests()))
	}
	instance, _ := old["worker"]["flow_instance"].Text()
	for _, name := range []string{"helper", "worker"} {
		previous, _ := old[name]["flow_instance"].Text()
		retained, _ := current[name]["flow_instance"].Text()
		phase, _ := current[name]["lifecycle_phase"].Text()
		if instance == "" || previous != instance || retained != instance || (phase == "terminated") != (name == "helper") {
			h.t.Fatalf("%s: instance %q -> %q, phase=%s", name, previous, retained, phase)
		}
	}
}

func (h *agentMoveFixture) agentRows() map[string]map[string]storetest.SelectedForkSnapshotCell {
	h.t.Helper()
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(h.backend, h.location)
	if err != nil {
		h.t.Fatal(err)
	}
	defer reader.Close()
	byName := make(map[string]map[string]storetest.SelectedForkSnapshotCell)
	err = reader.InspectSnapshot(h.t.Context(), func(ctx context.Context) error {
		snapshot, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, reader)
		if err != nil {
			return err
		}
		rows, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["agents"])
		if err != nil {
			return err
		}
		for _, row := range rows {
			name, err := row["agent_id"].Text()
			run, _ := row["run_id"].Text()
			if err != nil || run != h.run || byName[name] != nil {
				return fmt.Errorf("invalid or duplicate agent %q: %v", name, err)
			}
			byName[name] = row
		}
		return nil
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return byName
}

func (h *agentMoveFixture) legacyStart(reason string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), 30*time.Second)
	defer cancel()
	output := &lockedBuffer{}
	cmd := exec.CommandContext(ctx, os.Getenv("SWARM_TEST_3233_MASTER_BINARY"), "serve", h.root, "--config", h.config,
		"--swarm-dir", h.state, "--store", h.backend, "--workspace-backend", "host", "--api-listen-addr", "127.0.0.1:0",
		"--mcp-listen-addr", "127.0.0.1:0", "--no-color")
	cmd.Dir, cmd.Stdout, cmd.Stderr = repoRootForTest(), output, output
	cmd.Env = append(releaseProviderTriggerProcessEnv(), "SWARM_CREDENTIALS_FILE="+os.Getenv("SWARM_CREDENTIALS_FILE"), "PGPASSWORD="+os.Getenv("PGPASSWORD"))
	if err := testprocess.Start(cmd); err != nil {
		h.t.Fatal(err)
	}
	if reason == "" {
		p := &channelOnboardingCrashServeProcess{cmd: cmd, output: output, exited: make(chan struct{})}
		go func() {
			err := cmd.Wait()
			p.waitMu.Lock()
			p.waitErr = err
			p.waitMu.Unlock()
			close(p.exited)
		}()
		defer p.kill()
		p.endpoint(h.t)
		h.stop(p)
		return
	}
	if err := cmd.Wait(); err == nil || ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 || serveOutputIsReady(output.String()) || !strings.Contains(output.String(), reason) {
		h.t.Fatalf("expected master refusal %s: %v: %s", reason, err, output.String())
	}
	h.t.Logf("master refused %s", reason)
}

func (h *agentMoveFixture) locked(cell string, before, after []string, original map[string]storetest.SelectedForkStorageTableSnapshot) {
	h.t.Helper()
	child := strings.HasSuffix(cell, "child") || cell == "locked_pack"
	if child {
		h.put("agents.yaml", h.agents(before...))
		if cell == "locked_pack" {
			importTreeUpgradePack(h.t, h.root)
			h.put("schema.yaml", "stages: []\ninputs: [task.requested, upgrade.input]\nconnect:\n  - {event: upgrade.input, from: ., to: pack-example}\n")
			h.put("events.yaml", "task.requested:\n  note: text\nupgrade.input:\n  note: text\n")
		} else {
			h.put("child/manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
			h.put("child/schema.yaml", "stages: {waiting: {}}\n")
		}
		if cell == "locked_agent_child" {
			h.put("schema.yaml", "stages: []\ninputs: [task.requested, child.work]\noutputs: [child.work]\nconnect:\n  - {event: child.work, from: ., to: child}\n")
			h.put("events.yaml", "task.requested:\n  note: text\nchild.work:\n  note: text\n")
			h.put("child/schema.yaml", "stages: []\ninputs: [child.work]\n")
			h.put("child/agents.yaml", "childworker:\n  role: worker\n  model: resume-model\n  intent: {inline: 'Respond.'}\n  subscriptions: [child.work]\n")
		}
		h.legacyStart("constructed tree member")
	} else {
		h.legacyStart("readiness_takeover_must_only_rebind_execution")
	}
	if child || cell == "locked_previous" {
		if child {
			dir := "child"
			if cell == "locked_pack" {
				dir = "pack-example"
			}
			if err := os.RemoveAll(filepath.Join(h.root, dir)); err != nil {
				h.t.Fatal(err)
			}
			h.put("schema.yaml", "stages: []\ninputs: [task.requested]\n")
			h.put("events.yaml", "task.requested:\n  note: text\n")
		}
		h.put("agents.yaml", h.agents(before...))
		h.legacyStart("readiness_plan_changed")
		after = before
	}
	calls := len(h.provider.Requests())
	for i := 0; i < 2; i++ {
		if child && i == 1 {
			h.put("agents.yaml", h.agents(before...)+"# ordinary edit\n")
		}
		p, endpoint := h.start()
		if child && i == 0 {
			restored := h.inspect()
			for _, table := range []string{"entity_state", "flow_instances"} {
				if !reflect.DeepEqual(original[table], restored[table]) {
					h.t.Fatalf("restoring previous files changed %s", table)
				}
			}
		}
		h.send(endpoint, fmt.Sprintf("unlocked-%d", i), after...)
		calls += len(after)
		if got := len(h.provider.Requests()); got != calls {
			h.t.Fatalf("restart repeated or lost a turn: got %d calls want %d", got, calls)
		}
		h.stop(p)
	}
}

// useModel changes only swarm.yaml.
func (h *agentMoveFixture) useModel(name string) {
	h.t.Helper()
	h.useProvider("openai_responses", name)
}

// switchProvider changes to another provider and model, or back.
func (h *agentMoveFixture) switchProvider() {
	h.t.Helper()
	if h.other != nil {
		h.provider, h.other = h.other, nil
		h.useModel("resume-model")
		return
	}
	selected, err := llmselection.ResolveActiveBackend("openai_compatible")
	if err != nil {
		h.t.Fatal(err)
	}
	secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
	if err != nil {
		h.t.Fatal(err)
	}
	if err := secrets.Set(h.t.Context(), selected.Credential.EnvVar, "other-key"); err != nil {
		h.t.Fatal(err)
	}
	h.other = h.provider
	h.provider = llmapi.New(h.t, llmapi.OpenAICompatible, "/v1/chat/completions", "other-key", func(request llmapi.Request) (llmapi.Reply, error) {
		return llmapi.Reply{ID: fmt.Sprintf("other-%d", request.Number), Model: "other-model", Text: "Done.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
	})
	h.useProvider("openai_compatible", "other-model")
}

func (h *agentMoveFixture) verified() {
	h.t.Helper()
	if code, text := h.verify(); code != 0 {
		h.t.Fatalf("verify exit=%d: %s", code, text)
	}
}

func (h *agentMoveFixture) useProvider(profile, name string) {
	h.t.Helper()
	configureProviderResume(h.t, h.config, profile, h.provider.URL)
	raw, err := os.ReadFile(h.config)
	if err != nil {
		h.t.Fatal(err)
	}
	text := strings.Replace(string(raw), profile+": resume-model", profile+": "+name, 1)
	if !strings.Contains(text, profile+": "+name) {
		h.t.Fatalf("no model to change: %s", text)
	}
	if !strings.Contains(text, "\nserve:") { // verify checks these ports
		text += "\nserve: {api_listen_addr: '127.0.0.1:0', mcp_listen_addr: '127.0.0.1:0'}\n"
	}
	if err := os.WriteFile(h.config, []byte(text), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

func (h *agentMoveFixture) askedModel(want string) {
	h.t.Helper()
	requests := h.provider.Requests()
	var last struct{ Model string }
	if err := json.Unmarshal(requests[len(requests)-1].Body, &last); err != nil || last.Model != want {
		h.t.Fatalf("the last call went to %q, want %q: %v", last.Model, want, err)
	}
}

// interruptModel kills the renewal after a change of only the model, once the
// plan is stored or one of two agents has moved, and goes on or back.
func (h *agentMoveFixture) interruptModel(agents []string) {
	h.t.Helper()
	for i, step := range []struct{ cut, output, change, next string }{
		{"plan", "agent move plan committed: " + h.hash, "second", "second"},
		{"plan", "agent move plan committed: " + h.hash, "third", "second"},
		{"partial", "one agent moved", "fourth", "fourth"},
		{"partial", "one agent moved", "fifth", "fourth"},
	} {
		h.cut = step.cut
		h.useModel(step.change)
		held := h.launch()
		waitSessionRecovery(h.t, func() bool { return strings.Contains(held.output.String(), step.output) }, held.output.String)
		if err := held.kill(); err != nil {
			h.t.Fatal(err)
		}
		h.cut = ""
		h.useModel(step.next)
		h.verified()
		calls := len(h.provider.Requests())
		p, endpoint := h.start()
		h.send(endpoint, fmt.Sprintf("model-%d", i), agents...)
		h.askedModel(step.next)
		if made := len(h.provider.Requests()) - calls; made != len(agents) {
			h.t.Fatalf("step %d: %d calls, want %d", i, made, len(agents))
		}
		h.stop(p)
	}
}

func (h *agentMoveFixture) interruptMove(cell string, before, after []string) {
	h.t.Helper()
	newFiles := strings.Replace(h.agents(after...), "Finish the task.", "Finish the revised task.", 1)
	h.put("agents.yaml", newFiles)
	h.cut = "plan"
	newHash := servedEventPublishFixtureBundleHash(h.t, h.root)
	want := "agent move plan committed: " + newHash
	if cell == "partial" {
		h.cut = "partial"
		want = "one agent moved"
	}
	held := h.launch()
	defer held.kill()
	for deadline := time.Now().Add(serveRuntimeReadyTimeout); !strings.Contains(held.output.String(), want); {
		select {
		case <-held.exited:
			h.t.Fatalf("startup exited before plan: %s", held.output.String())
		default:
			if time.Now().After(deadline) {
				h.t.Fatalf("missing plan commit: %s", held.output.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if err := held.kill(); err != nil {
		h.t.Fatal(err)
	}
	h.cut = ""
	if cell == "partial" {
		rows := h.agentRows()
		worker, _ := rows["worker"]["lifecycle_bundle_hash"].Text()
		helper, _ := rows["helper"]["lifecycle_bundle_hash"].Text()
		if len(rows) != 2 || !(worker == newHash && helper == h.hash || helper == newHash && worker == h.hash) {
			h.t.Fatalf("expected one old and one new agent: worker=%s helper=%s", worker, helper)
		}
	}
	oldFiles := h.agents(before...)
	versions := []string{oldFiles, newFiles, oldFiles}
	switch cell {
	case "third":
		versions = []string{oldFiles + "# third source\n", oldFiles}
	case "retiring_forward":
		versions = []string{newFiles, oldFiles}
	}
	for i, files := range versions {
		if i != 0 || cell != "retiring_forward" {
			h.put("agents.yaml", files)
		}
		p, endpoint := h.start()
		want := before
		if files == newFiles {
			want = after
		}
		h.send(endpoint, fmt.Sprintf("recovered-%d", i), want...)
		h.stop(p)
	}
}
