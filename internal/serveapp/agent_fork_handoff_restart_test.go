package serveapp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/storetest"
)

type handoffCommitProbe struct {
	stop  context.Context
	ready chan *runtimepkg.Runtime
}

type failedHandoff struct {
	pipeline.WorkflowPersistenceOwner
	armed atomic.Bool
}

func installHandoffFailure(opts *cliapp.ServeOptions) {
	fault := &failedHandoff{}
	opts.TestLifecycleProbe = fault
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		p := previous(owner)
		fault.WorkflowPersistenceOwner = p.deps.EventStore.(pipeline.WorkflowPersistenceOwner)
		p.deps.WorkflowPersistence = pipeline.NewWorkflowPersistence(fault)
		return p
	}
}

func (f *failedHandoff) NotifyLifecycle(_ context.Context, signal lifecycleprobe.Signal) {
	if signal.Kind == lifecycleprobe.LiveForkHandoffCommitted {
		f.armed.Store(true)
	}
}

func (f *failedHandoff) InspectDynamicFlowRuntimeReadinessForSource(ctx context.Context, source correlation.SourceArtifactFact) (pipeline.DynamicFlowRuntimeReadinessProjection, error) {
	if f.armed.Load() {
		fmt.Println("fork handoff inspection refused")
		return pipeline.DynamicFlowRuntimeReadinessProjection{}, errors.New("injected postcommit readiness failure")
	}
	return f.WorkflowPersistenceOwner.InspectDynamicFlowRuntimeReadinessForSource(ctx, source)
}

func (f *failedHandoff) LoadDynamicFlowRuntimeReadiness(ctx context.Context, runID string, route flowidentity.Route) (pipeline.DynamicFlowRuntimeReadiness, bool, error) {
	if f.armed.Load() {
		return pipeline.DynamicFlowRuntimeReadiness{}, false, errors.New("injected postcommit readiness failure")
	}
	return f.WorkflowPersistenceOwner.LoadDynamicFlowRuntimeReadiness(ctx, runID, route)
}

func installHandoffCommitProbe(opts *cliapp.ServeOptions, stop context.Context) {
	probe := handoffCommitProbe{stop, make(chan *runtimepkg.Runtime, 1)}
	opts.TestRuntimeReadyHook = func(rt *runtimepkg.Runtime) { probe.ready <- rt }
	opts.TestLifecycleProbe = probe
}

func (p handoffCommitProbe) NotifyLifecycle(_ context.Context, signal lifecycleprobe.Signal) {
	if signal.Kind == lifecycleprobe.LiveForkHandoffCommitted {
		fmt.Println("fork handoff committed:", signal.EventID)
		<-p.stop.Done()
		rt := <-p.ready
		for until := time.Now().Add(serveRuntimeStopTimeout); !rt.WorkOccurrence().DispatchClosed() && time.Now().Before(until); {
			time.Sleep(time.Millisecond)
		}
	}
}

func TestAgentForkHandoffRestartBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		cells := []string{"stop", "webhook", "pause_during", "two", "kill_gap", "at_start", "source", "comment", "prompt", "removed", "continue", "failure", "finished", "model", "paused", "kill_turn"}
		if os.Getenv("SWARM_TEST_3233_MASTER_BINARY") != "" {
			cells = append(cells, "locked", "locked_comment", "halfway")
		}
		for _, cell := range cells {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				newAgentMoveFixture(t, backend, cell).handoffRestart(cell)
			})
		}
	}
}

func (h *agentMoveFixture) handoffRestart(cell string) {
	t := h.t
	agents := []string{"worker"}
	if cell == "two" || cell == "removed" {
		agents = append(agents, "helper")
		h.put("schema.yaml", "stages: []\ninputs: [task.requested, other.requested]\n")
		h.put("events.yaml", "task.requested:\n  note: text\nother.requested:\n  note: text\n")
	}
	files := h.agents(agents...)
	if len(agents) == 2 {
		files = h.agents("worker") + strings.Replace(h.agents("helper"), "task.requested", "other.requested", 1)
	}
	h.put("agents.yaml", files)
	if cell == "webhook" {
		h.put("schema.yaml", "stages: []\ninputs: [task.requested, inbound.simple.raw]\noutputs: [inbound.simple.raw]\n")
		h.put("nodes.yaml", "observer:\n  inbound.simple.raw: {guard: true}\n")
		h.put("simple/manifest.yaml", "version: 1.0.0\nplatform_version: '*'\n")
		h.put("simple/trigger.yaml", `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
		secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
		if err != nil {
			t.Fatal(err)
		}
		if err := secrets.Set(t.Context(), "simple.webhook_signing_secret", "handoff-secret"); err != nil {
			t.Fatal(err)
		}
	}
	if cell == "failure" {
		h.cut = "failure"
	}
	if cell == "source" || cell == "at_start" || cell == "model" || cell == "kill_gap" {
		h.cut = "handoff"
	}
	p, endpoint := h.start()
	seed := h.send(endpoint, "first", "worker")
	var waiting string
	params := map[string]any{"source_run_id": h.run, "fork_event_id": seed, "idempotency_key": "handoff"}
	if cell == "failure" {
		result := publicationCompletionHTTPMethod(t.Context(), endpoint, "run.fork", params)
		if result.err != nil || result.rpcError != nil || !strings.Contains(string(result.result), `"fork_run_status":"live"`) {
			t.Fatalf("fork acknowledgement: %s %s %v", result.rpcError, result.result, result.err)
		}
		waitSessionRecovery(t, func() bool {
			output := p.output.String()
			return strings.Contains(output, "fork handoff inspection refused") &&
				strings.Contains(output, "injected postcommit readiness failure")
		}, p.output.String)
		h.handoffChild(false, "selected_fork_declaration_plan")
		h.stop(p)
		h.cut = ""
		h.run = h.handoffChild(false, "selected_fork_declaration_plan")
	} else if cell == "finished" || cell == "paused" {
		h.run = h.fork(endpoint)
		if cell == "paused" {
			h.control(endpoint, "pause")
		}
		h.stop(p)
	} else {
		waiting = h.cutFork(p, endpoint, cell, params)
		h.cut = ""
		if cell == "kill_turn" {
			p, _ = h.start()
			h.stop(p)
			return
		}
		h.run = h.handoffChild(false, "selected_fork_declaration_plan")
	}
	calls := len(h.provider.Requests())
	want := 2
	if cell == "at_start" || cell == "paused" || cell == "finished" {
		want = 1
	}
	if calls != want {
		t.Fatalf("source and fork turns: %d calls want %d", calls, want)
	}
	if cell == "locked" || cell == "locked_comment" || cell == "halfway" {
		h.legacyStart("selected declaration topology differs from runtime generation grant")
	}
	if cell == "halfway" {
		h.put("agents.yaml", files+"# changed\n")
		// #3227 is already in this master: the comment-only start succeeds.
		h.legacyStart("")
		h.put("agents.yaml", files)
	}
	if cell == "comment" || cell == "locked_comment" || cell == "kill_gap" {
		h.put("agents.yaml", files+"# changed\n")
	} else if cell == "prompt" {
		h.put("agents.yaml", strings.Replace(files, "Finish the task.", "Finish the revised task.", 1))
	} else if cell == "removed" {
		agents = agents[:1]
		h.put("agents.yaml", h.agents(agents...))
	}
	for i := 0; i < 2; i++ {
		if i == 1 && cell != "removed" {
			h.put("agents.yaml", files)
		}
		if cell == "model" {
			// The first start still finds the agent under the fork's declaration.
			if i == 0 {
				h.useModel("other-model")
				h.verified()
			}
			h.switchProvider()
			calls = len(h.provider.Requests())
			h.verified()
		}
		p, endpoint = h.start()
		if i == 0 && cell == "continue" {
			h.control(endpoint, "pause")
		}
		if i == 0 && (cell == "continue" || cell == "paused") {
			h.control(endpoint, "continue")
		}
		requireServedRunStatus(t, endpoint, h.run, "live")
		if waiting != "" {
			h.waitMessage(endpoint, waiting, []string{"worker"})
			if i == 0 {
				calls++
			}
		}
		h.send(endpoint, fmt.Sprintf("next-%d", i), "worker")
		if cell == "model" {
			h.askedModel([]string{"other-model", "resume-model"}[i])
		}
		if len(agents) == 2 {
			h.sendEvent(endpoint, "other.requested", fmt.Sprintf("helper-%d", i), "helper")
		}
		calls += len(agents)
		if got := len(h.provider.Requests()); got != calls {
			t.Fatalf("repeated or lost fork turn: got %d calls, want %d", got, calls)
		}
		h.stop(p)
		if got := h.handoffChild(false, "flow_readiness_plan"); got != h.run {
			t.Fatalf("startup replaced the fork: got %s want %s", got, h.run)
		}
	}
}

func (h *agentMoveFixture) cutFork(p *channelOnboardingCrashServeProcess, endpoint, cell string, params map[string]any) string {
	t := h.t
	h.hold.Store(h.cut == "")
	done := make(chan publicationAuditHTTPResult, 1)
	go func() {
		if cell == "source" || cell == "at_start" {
			args := []string{"run", "fork", h.run, "--idempotency-key", "handoff", "--json"}
			if cell == "source" {
				args = append(args, "--source", h.root, "--at-event", params["fork_event_id"].(string))
			} else {
				args = append(args, "--at-start")
			}
			_, _, _ = runServedCLICommand(t, endpoint, args)
			done <- publicationAuditHTTPResult{}
			return
		}
		done <- publicationCompletionHTTPMethod(t.Context(), endpoint, "run.fork", params)
	}()
	defer func() { h.unblock(); <-done }()
	if h.cut == "handoff" {
		waitSessionRecovery(t, func() bool {
			return strings.Contains(p.output.String(), "fork handoff committed:")
		}, p.output.String)
	} else {
		select {
		case <-h.entered:
		case <-time.After(serveRuntimeReadyTimeout):
			t.Fatalf("fork turn not reached: %s", p.output.String())
		}
	}
	if cell == "kill_gap" || cell == "kill_turn" {
		var waiting string
		if cell == "kill_gap" {
			original := h.run
			h.run = h.handoffChild(false, "selected_fork_declaration_plan")
			waiting = h.send(endpoint, "waiting-at-handoff")
			var event operatorread.OperatorEventFull
			requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": waiting}, &event)
			if len(event.Deliveries) != 1 || event.Deliveries[0].SubscriberType != "agent" ||
				event.Deliveries[0].SubscriberID != "worker" || event.Deliveries[0].Status != "pending" || event.Deliveries[0].Terminal {
				t.Fatalf("expected one pending fork worker before kill: %+v", event.Deliveries)
			}
			h.run = original
		}
		if err := p.kill(); err != nil {
			t.Fatal(err)
		}
		return waiting
	}
	if cell == "pause_during" {
		child := h.handoffChild(true, "selected_fork_declaration_plan")
		result := publicationCompletionHTTPMethod(t.Context(), endpoint, "run.pause", map[string]any{"run_id": child, "idempotency_key": "pause-during"})
		if result.err != nil || !strings.Contains(string(result.rpcError), "SELECTED_FORK_CONTROL_UNSUPPORTED") {
			t.Fatalf("pause during selected takeover: %v %s", result.err, result.rpcError)
		}
	}
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if h.cut == "" {
		select {
		case <-p.exited:
			t.Fatalf("stop did not join the turn: %s", p.output.String())
		case <-time.After(500 * time.Millisecond):
		}
		h.unblock()
	}
	if err := p.waitErrorAfterExit(t); err != nil {
		t.Fatalf("stop: %v: %s", err, p.output.String())
	}
	return ""
}

func (p *channelOnboardingCrashServeProcess) waitErrorAfterExit(t *testing.T) error {
	t.Helper()
	select {
	case <-p.exited:
		return p.waitError()
	case <-time.After(serveRuntimeStopTimeout):
		t.Fatal("stop did not finish")
		return nil
	}
}

func (h *agentMoveFixture) handoffChild(pending bool, authority string) string {
	h.t.Helper()
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(h.backend, h.location)
	if err != nil {
		h.t.Fatal(err)
	}
	defer reader.Close()
	var child string
	err = reader.InspectSnapshot(h.t.Context(), func(ctx context.Context) error {
		child = h.readHandoffChild(ctx, reader, pending, authority)
		return nil
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return child
}

func (h *agentMoveFixture) readHandoffChild(ctx context.Context, reader storetest.ReleaseProcessReadOnlyInspection, pending bool, authority string) string {
	h.t.Helper()
	snapshot, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, reader)
	if err != nil {
		h.t.Fatal(err)
	}
	rows, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["agents"])
	if err != nil {
		h.t.Fatal(err)
	}
	var child string
	for _, row := range rows {
		run, _ := row["run_id"].Text()
		if run == h.run && authority == "selected_fork_declaration_plan" {
			continue
		}
		if authority == "flow_readiness_plan" && run != h.run {
			continue
		}
		if child != "" && child != run {
			h.t.Fatal("more than one fork")
		}
		kind, _ := row["topology_authority_kind"].Text()
		if kind != authority {
			h.t.Fatalf("unexpected fork authority %q", kind)
		}
		child = run
	}
	if child == "" {
		h.t.Fatal("no fork agent")
	}
	executions, err := issue642ReadFutureExecutions(ctx, reader, child)
	if err != nil || len(executions) != 1 || (executions[0].State == "closed") == pending {
		h.t.Fatalf("fork execution: %+v: %v", executions, err)
	}
	return child
}
