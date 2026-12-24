package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/timerobligation"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type a9ConstructorElectionBarrier struct {
	inboundpublication.Runner
	mode      string
	calls     atomic.Int32
	prepared  chan inboundpublication.CommitCommand
	committed chan inboundpublication.CommitResult
	release   chan struct{}
	joined    sync.Once
	adjust    func(inboundpublication.CommitResult) inboundpublication.CommitResult
}

func (b *a9ConstructorElectionBarrier) unblock() { b.joined.Do(func() { close(b.release) }) }

func (b *a9ConstructorElectionBarrier) CommitInboundPublication(ctx context.Context, command inboundpublication.CommitCommand) (inboundpublication.CommitResult, error) {
	call := b.calls.Add(1)
	if b.mode == "both_planned" && call <= 2 || b.mode == "winner_not_installed" && call == 2 {
		b.prepared <- command
		if b.mode == "both_planned" {
			select {
			case <-b.release:
			case <-ctx.Done():
				return inboundpublication.CommitResult{}, ctx.Err()
			}
		}
	}
	result, err := b.Runner.CommitInboundPublication(ctx, command)
	if b.mode == "winner_not_installed" && call == 1 && result.Acknowledged && err == nil {
		b.committed <- result
		select {
		case <-b.release:
			if b.adjust != nil {
				result = b.adjust(result)
			}
		case <-ctx.Done():
			return result, ctx.Err()
		}
	}
	return result, err
}

func TestA9PausedForkRetainsAcknowledgedConstructionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, order := range []string{"ordinary", "live_fork", "paused_at_commit", "pause_after_commit", "continue_before_check", "continue_then_pause", "continue_before_release", "invalid_evidence", "pause_with_independent_error", "pending_live", "pending_mixed_error"} {
			t.Run(backend+"/"+order, func(t *testing.T) { a9PausedForkConstruction(t, backend, order) })
		}
	}
}

func a9PausedForkConstruction(t *testing.T, backend, order string) {
	t.Helper()
	pendingTakeover := order == "pending_live" || order == "pending_mixed_error"
	secret := a9SetRawIngressCredential(t)
	root := canonicalrouting.CopyNestedKeyedRawIngress(t)
	for path, source := range map[string]string{
		"schema.yaml": `stages: []
inputs: [probe.anchor, inbound.partner.raw]
connect:
  - {event: inbound.partner.raw, from: ., to: parent, resolution: select-or-create, key_from: payload.provider_event_type}
  - {event: inbound.partner.raw, from: ., to: parent/middle/leaf, resolution: select-or-create, key_from: payload.provider}
`,
		"events.yaml":                    "probe.anchor:\n  note: text\n",
		"state.yaml":                     "anchor_count: 0\n",
		"nodes.yaml":                     "anchor:\n  probe.anchor:\n    data_accumulation:\n      writes: [{target_field: anchor_count, value: state.anchor_count + 1}]\n",
		"partner/trigger.yaml":           "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {json_path: $.sender, required: true}\nevent_name: {literal: raw}\n",
		"parent/schema.yaml":             "instance: id\ninputs: [inbound.partner.raw]\nstages:\n  waiting:\n    timers: [{after: 1h, advances_to: done}]\n  done: {final: true}\n",
		"parent/middle/leaf/agents.yaml": "observer:\n  role: observer\n  intent: {inline: Observe a delivery.}\n  model: regular\n  subscriptions: [inbound.partner.raw]\n",
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), source)
	}
	opts, start := clockDeploymentHarness(t, backend, root)
	configureHostWorkspaceProofLifecycle(t)
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = workspace.BackendHost, true
	opts.TestLLMRuntime = servedNoopLLMRuntime{}
	var takeoverEntered <-chan struct{}
	var finishTakeover func()
	if pendingTakeover {
		takeoverEntered, finishTakeover = a9HoldSelectedProviderCall(t, root, opts.ConfigPath)
		opts.TestLLMRuntime = nil
		defer finishTakeover()
	}
	barrier := &a9ConstructorElectionBarrier{mode: "winner_not_installed", prepared: make(chan inboundpublication.CommitCommand, 2), committed: make(chan inboundpublication.CommitResult, 1), release: make(chan struct{})}
	if order == "invalid_evidence" {
		barrier.adjust = func(result inboundpublication.CommitResult) inboundpublication.CommitResult {
			result.Publications = append([]runtimebus.CommittedPublication(nil), result.Publications...)
			result.Publications[0].AcceptedStage = &pipelineobligation.CommittedStageReceipt{}
			return result
		}
	}
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	hold := &servedPublicationReleaseHold{entered: make(chan pipelineobligation.Claim, 1), release: release}
	previous := projectRuntimePersistenceForServe
	var native any
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		projection := previous(owner)
		native = projection.deps.DeliveryStore
		barrier.Runner, projection.deps.InboundStore = projection.deps.InboundStore, barrier
		if order == "continue_before_release" {
			hold.Store = projection.deps.PipelineObligations
			hold.ResumeAdmissionPreflighter = hold.Store.(pipelineobligation.ResumeAdmissionPreflighter)
			projection.deps.PipelineObligations = struct {
				*servedPublicationReleaseHold
				pipelineobligation.ParentTransitionOwner
				pipelineobligation.PublicationCommitObserver
			}{hold, hold.Store.(pipelineobligation.ParentTransitionOwner), hold.Store.(pipelineobligation.PublicationCommitObserver)}
		}
		return projection
	}
	t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
	process, served := start()
	t.Cleanup(func() {
		if code := process.stop(); code != 0 {
			t.Errorf("joined server shutdown = %d", code)
		}
	})
	rt := servedTestProcessRuntime(t, process)
	statuses, err := readServedLandingRuns(t.Context(), rt)
	if err != nil || len(statuses) != 1 {
		t.Fatalf("expected one original standing run: %+v, %v", statuses, err)
	}
	runID := statuses[0].RunID
	if order != "ordinary" {
		anchor := requireServedEventPublishRPCResult(t, served.Endpoint, map[string]any{"run_id": runID, "bundle_hash": served.BundleHash, "event_name": "probe.anchor", "payload": map[string]any{"note": "first"}, "idempotency_key": "anchor"})
		recipients := 1
		if pendingTakeover {
			recipients++
		}
		a9RequireIngressDeliveries(t, served.Endpoint, anchor.EventID, recipients)
		var fork apiv1.RunForkExecutionResult
		requireServedJSONRPCResult(t, served.Endpoint, "run.fork", map[string]any{
			"source_run_id": runID, "bundle_hash": served.BundleHash, "fork_event_id": anchor.EventID, "idempotency_key": "ingress-handoff",
		}, &fork)
		requireServedRunStatus(t, served.Endpoint, runID, "paused")
		runID = fork.ForkRunID
		if pendingTakeover {
			select {
			case <-takeoverEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("selected fork did not start its held provider call")
			}
			state, err := storetest.ReadSelectedExecutionStorage(t.Context(), native, runID)
			if err != nil || state.State != "running" || state.RunStatus != "live" {
				t.Fatalf("expected acknowledged selected takeover: %+v %v", state, err)
			}
		} else {
			a9WaitForForkHandoff(t, native, runID)
		}
	}
	requireServedRunStatus(t, served.Endpoint, runID, "live")
	control := func(action, key, status string) {
		requireServedOKJSONRPC(t, served.Endpoint, "run."+action, map[string]any{"run_id": runID, "idempotency_key": key})
		requireServedRunStatus(t, served.Endpoint, runID, status)
	}
	pausedAtCommit := !pendingTakeover && order != "ordinary" && order != "live_fork" && order != "pause_after_commit"
	if pausedAtCommit {
		control("pause", "first-pause", "paused")
	}
	if order == "continue_before_release" {
		hold.mu.Lock()
		hold.armed = true
		hold.mu.Unlock()
	}
	const body = `{"delivery_id":"left","sender":"alice"}`
	endpoint := strings.TrimSuffix(served.Endpoint, "/v1/rpc") + "/webhooks/nested-shop/partner"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	type response struct {
		code int
		body []byte
		err  error
	}
	responses := make(chan response, 1)
	var client sync.WaitGroup
	client.Go(func() {
		code, raw, err := a9SignedRawIngress(ctx, endpoint, secret, body)
		responses <- response{code, raw, err}
	})
	defer func() { cancel(); barrier.unblock(); unblock(); client.Wait() }()
	var result inboundpublication.CommitResult
	select {
	case result = <-barrier.committed:
	case response := <-responses:
		t.Fatalf("response before acknowledged native construction: %+v", response)
	case <-ctx.Done():
		t.Fatal("original ingress did not reach native acknowledgement")
	}
	if result.Record.ResolvedRunID != runID || len(result.Record.Events) != 1 || len(result.Publications) != 1 || len(result.Publications[0].Activations) == 0 {
		t.Fatalf("held acknowledgement is not fresh scoped construction: %+v", result)
	}
	eventID := result.Record.Events[0].EventID
	var mixedPause atomic.Bool
	if order == "pause_with_independent_error" || order == "pending_mixed_error" {
		rt.Bus.SetCommittedAgentReadinessFinalizer(runtimebus.CommittedAgentReadinessFinalizerFunc(func(ctx context.Context, event events.Event, routes []events.DeliveryRoute) error {
			err := rt.Manager.FinalizeCommittedAgentReadiness(ctx, event, routes)
			if event.ID() == eventID && runtimebus.OnlyDeferredInboundAttachment(ctx, runID, err) {
				mixedPause.Store(true)
				return errors.Join(err, errors.New("independent served readiness failure"))
			}
			return err
		}))
	}
	var parent pipeline.WorkflowInstance
	for _, activation := range result.Publications[0].Activations {
		if activation.Plan.Identity.TemplateID == "parent" {
			parent = activation.Plan.Instance
		}
	}
	if parent.CurrentState != "waiting" || parent.EnteredStageAt.IsZero() {
		t.Fatalf("no durable initial stage at acknowledgement: %+v", parent)
	}
	for _, cfg := range rt.Manager.ListAgentConfigs() {
		if cfg.Identity.RunID == runID && cfg.Identity.AgentID() == "observer" {
			t.Fatalf("descendant agent already attached before finalization: %+v", cfg.Identity)
		}
	}
	scope, err := timerobligation.Run(runID)
	if err != nil {
		t.Fatal(err)
	}
	readTimers := func() []timerobligation.Activation {
		view, err := rt.Pipeline.ReadTimerObligations(t.Context(), scope, time.Now())
		if err != nil || len(view.Activations) != 1 || view.Activations[0].ActivationID == "" {
			t.Fatalf("expected the original active stage timer: %+v, %v", view, err)
		}
		return view.Activations
	}
	beforeTimers := readTimers()
	switch order {
	case "pause_after_commit":
		control("pause", "pause-after-ack", "paused")
	case "continue_before_check", "continue_then_pause":
		control("continue", "continue-before-check", "live")
		leaf, found := a9FindCommittedDescendant(result.Publications[0].Activations, "parent/middle/leaf")
		if !found || len(leaf.Plan.Readiness.Agents) != 1 {
			t.Fatalf("no exact committed descendant agent: %+v", leaf)
		}
		// Keep the acknowledgement held until Continue has actually finished attaching.
		for {
			var status struct {
				RuntimeReadiness *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
			}
			requireServedJSONRPCResult(t, served.Endpoint, "run.get", map[string]any{"run_id": runID}, &status)
			if status.RuntimeReadiness != nil {
				if status.RuntimeReadiness.Ready {
					break
				}
				if status.RuntimeReadiness.Failure != nil {
					t.Fatalf("Continue failed while acknowledgement was held: %+v", status.RuntimeReadiness)
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("Continue did not finish attachment before the held check")
			case <-time.After(20 * time.Millisecond):
			}
		}
		row, found, err := rt.Pipeline.LoadDynamicFlowRuntimeReadiness(ctx, runID, leaf.Plan.Identity.Route())
		wantAgent := leaf.Plan.Readiness.Agents[0]
		if err != nil || !found || row.Pending() || row.Phase != pipeline.FlowAttachmentReady || row.AttemptOrdinal != leaf.ReadinessAttemptOrdinal || row.Plan.Identity != leaf.Plan.Identity || !reflect.DeepEqual(row.Plan.Agents, leaf.Plan.Readiness.Agents) {
			t.Fatalf("Continue did not complete the exact descendant attachment: row=%+v err=%v", row, err)
		}
		cfg, err := rt.Manager.ResolveAgentConfig(runID, wantAgent.Identity.AgentID(), wantAgent.Identity.FlowInstance())
		if err != nil || cfg.Identity != wantAgent.Identity || cfg.EntityID != wantAgent.EntityID {
			t.Fatalf("Continue did not install the exact descendant agent: cfg=%+v err=%v", cfg, err)
		}
		if order == "continue_then_pause" {
			control("pause", "pause-again", "paused")
		}
	}
	barrier.unblock()
	if order == "continue_before_release" {
		select {
		case claim := <-hold.entered:
			if claim.EventID() != eventID || claim.Purpose() != pipelineobligation.PurposePublication {
				t.Fatalf("held different foreground publication: %s/%s", claim.EventID(), claim.Purpose())
			}
		case <-ctx.Done():
			t.Fatal("no original foreground release to hold")
		}
		control("continue", "continue-before-release", "live")
		unblock()
	}
	var first response
	select {
	case first = <-responses:
	case <-ctx.Done():
		t.Fatal("original response did not join")
	}
	wantStatus := http.StatusAccepted
	if order == "invalid_evidence" || order == "pause_with_independent_error" || order == "pending_mixed_error" {
		wantStatus = http.StatusServiceUnavailable
	}
	if first.err != nil || first.code != wantStatus {
		t.Fatalf("acknowledged ingress = %d %s, %v; want %d", first.code, first.body, first.err, wantStatus)
	}
	if wantStatus == http.StatusServiceUnavailable && strings.TrimSpace(string(first.body)) != "committed inbound publication evidence is invalid" {
		t.Fatalf("wrong HTTP refusal: %s", first.body)
	}
	if (order == "pause_with_independent_error" || order == "pending_mixed_error") && !mixedPause.Load() {
		t.Fatal("HTTP refusal did not join the independent error to the real pause result")
	}
	if pendingTakeover {
		requireA9PendingTakeoverDeliveries(t, native, runID, eventID)
		finishTakeover()
		a9WaitForForkHandoff(t, native, runID)
		a9RequireIngressDeliveries(t, served.Endpoint, eventID, 3)
		requireA9OrdinaryTakeoverDelivery(t, native, eventID)
	}
	code, duplicate := a9PostSignedRawIngress(t, endpoint, secret, body)
	if code != http.StatusOK {
		t.Fatalf("exact repeat = %d %s; first = %s", code, duplicate, first.body)
	}
	wantReceipt := a9AliasReceipt(t, duplicate)
	if wantStatus == http.StatusAccepted && !reflect.DeepEqual(a9AliasReceipt(t, first.body), wantReceipt) ||
		wantReceipt["publication_id"] != result.Record.PublicationID || wantReceipt["run_id"] != runID || !reflect.DeepEqual(wantReceipt["event_ids"], []any{eventID}) {
		t.Fatalf("exact repeat = %d %s; first = %s", code, duplicate, first.body)
	}
	if (pausedAtCommit || order == "pause_after_commit") && order != "continue_before_check" && order != "continue_before_release" {
		var pending operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, served.Endpoint, "event.get", map[string]any{"event_id": eventID}, &pending)
		for _, delivery := range pending.Deliveries {
			if delivery.Terminal {
				t.Fatalf("paused delivery advanced before Continue: %+v", delivery)
			}
		}
		control("continue", "continue-after-response", "live")
	}
	settled := a9RequireIngressDeliveries(t, served.Endpoint, eventID, 3)
	var agents int
	for _, delivery := range settled.Deliveries {
		if delivery.SubscriberType == "agent" {
			if delivery.SubscriberID != "observer" || delivery.Target.FlowID != "parent/middle/leaf" {
				t.Fatalf("wrong descendant agent handled original delivery: %+v", delivery)
			}
			agents++
			continue
		}
		var entity operatorread.OperatorEntityFull
		requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": delivery.Target.EntityID}, &entity)
		if entity.Fields["seen"] != float64(1) {
			t.Fatalf("original delivery did not run exactly once: %+v", entity)
		}
		if delivery.Target.FlowID == "parent" && (entity.Entity.CurrentState == nil || *entity.Entity.CurrentState != parent.CurrentState || entity.Entity.EnteredStateAt == nil || !entity.Entity.EnteredStateAt.Equal(parent.EnteredStageAt)) {
			t.Fatalf("initial stage changed: admission=%+v observed=%+v", parent, entity.Entity)
		}
	}
	if after := readTimers(); agents != 1 || !reflect.DeepEqual(beforeTimers, after) {
		t.Fatalf("expected one actor and unchanged timer: agents=%d before=%+v after=%+v", agents, beforeTimers, after)
	}
	if order == "paused_at_commit" {
		control("pause", "pause-reused-and-fresh", "paused")
		var ids []string
		for _, next := range []string{`{"delivery_id":"right","sender":"bob"}`, `{"delivery_id":"again","sender":"alice"}`} {
			status, raw := a9PostSignedRawIngress(t, endpoint, secret, next)
			if status != http.StatusAccepted {
				t.Fatalf("fresh delivery for %s = %d %s", next, status, raw)
			}
			id := a9AliasReceipt(t, raw)["event_ids"].([]any)[0].(string)
			ids = append(ids, id)
		}
		control("continue", "continue-reused-and-fresh", "live")
		for i, id := range ids {
			for _, delivery := range a9RequireIngressDeliveries(t, served.Endpoint, id, 3).Deliveries {
				if delivery.Target.FlowID != "parent" {
					continue
				}
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": delivery.Target.EntityID}, &entity)
				if entity.Fields["seen"] != float64(i+1) || (delivery.Target.EntityID == parent.EntityID) != (i == 1) {
					t.Fatalf("fresh and reused constructor recipients drifted: %+v", entity)
				}
			}
		}
	}
}

func a9HoldSelectedProviderCall(t *testing.T, root, configuration string) (<-chan struct{}, func()) {
	t.Helper()
	const key = "a9-takeover-test-key"
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(req llmapi.Request) (llmapi.Reply, error) {
		if reply, boot := llmapi.StartupAnswer(req); boot {
			return reply, nil
		}
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "resume-model", Text: "Completed", InputTokens: 1, OutputTokens: 1}, nil
	})
	t.Cleanup(unblock)
	configureProviderResume(t, configuration, "openai_compatible", provider.URL)
	credentialStore, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	if err := credentialStore.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", key); err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "agents.yaml"), "takeover:\n  role: takeover\n  intent: {inline: Observe a fork input.}\n  model: resume-model\n  subscriptions: [probe.anchor]\n  tools: []\n")
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "parent/middle/leaf/agents.yaml"), "observer:\n  role: observer\n  intent: {inline: Observe a delivery.}\n  model: resume-model\n  subscriptions: [inbound.partner.raw]\n  tools: []\n")
	return entered, unblock
}

func a9WaitForForkHandoff(t *testing.T, native any, runID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		state, err := storetest.ReadSelectedExecutionStorage(ctx, native, runID)
		if err != nil || state.RunStatus == "failed" {
			t.Fatalf("selected fork failed before handoff: %+v %v", state, err)
		}
		if state.State == "closed" && state.RunStatus == "live" {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("selected fork did not hand off: %+v", state)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func requireA9PendingTakeoverDeliveries(t *testing.T, native any, runID, eventID string) {
	t.Helper()
	state, err := storetest.ReadSelectedExecutionStorage(t.Context(), native, runID)
	if err != nil || state.State != "running" || state.RunStatus != "live" {
		t.Fatalf("input did not cross the held takeover: %+v %v", state, err)
	}
	for _, row := range a9TakeoverDeliveries(t, native, eventID) {
		if row.Status != deliverylifecycle.StatusPending || row.ClaimVersion != 0 {
			t.Fatalf("ordinary input ran before takeover: %+v", row)
		}
	}
}

func requireA9OrdinaryTakeoverDelivery(t *testing.T, native any, eventID string) {
	t.Helper()
	for _, row := range a9TakeoverDeliveries(t, native, eventID) {
		if row.Status != deliverylifecycle.StatusDelivered || row.ClaimVersion != 1 || row.RetryCount != 0 || row.Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime {
			t.Fatalf("input did not run once under ordinary custody: %+v", row)
		}
	}
}

func a9TakeoverDeliveries(t *testing.T, native any, eventID string) []deliverylifecycle.Snapshot {
	t.Helper()
	reader := native.(interface {
		DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
	})
	rows, err := reader.DeliverySnapshotsForEvent(t.Context(), eventID)
	if err != nil || len(rows) != 3 {
		t.Fatalf("expected three exact native deliveries for %s: %+v %v", eventID, rows, err)
	}
	return rows
}

func a9FindCommittedDescendant(activations []pipeline.CommittedFlowInstanceActivation, flow string) (pipeline.CommittedFlowInstanceActivation, bool) {
	for _, activation := range activations {
		if activation.Plan.Identity.TemplateID == flow {
			return activation, true
		}
		if descendant, found := a9FindCommittedDescendant(activation.Children, flow); found {
			return descendant, true
		}
	}
	return pipeline.CommittedFlowInstanceActivation{}, false
}

func TestA9ConcurrentKeyedIngressElectionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, distinct := range []bool{false, true} {
			for _, mode := range []string{"concurrent_start", "both_planned", "winner_not_installed"} {
				t.Run(fmt.Sprintf("%s/distinct_leaves=%t/%s", backend, distinct, mode), func(t *testing.T) {
					secret := a9SetRawIngressCredential(t)
					_, start := clockDeploymentHarness(t, backend, canonicalrouting.CopyNestedConcurrentRawIngress(t, distinct))
					barrier := &a9ConstructorElectionBarrier{mode: mode, prepared: make(chan inboundpublication.CommitCommand, 2), committed: make(chan inboundpublication.CommitResult, 1), release: make(chan struct{})}
					defer barrier.unblock()
					previous := projectRuntimePersistenceForServe
					projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
						projection := previous(owner)
						barrier.Runner = projection.deps.InboundStore
						projection.deps.InboundStore = barrier
						return projection
					}
					t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
					process, served := start()
					t.Cleanup(func() {
						if code := process.stop(); code != 0 {
							t.Errorf("concurrent shutdown=%d", code)
						}
					})
					rt := servedTestProcessRuntime(t, process)
					statuses, err := readServedLandingRuns(t.Context(), rt)
					if err != nil || len(statuses) != 1 {
						t.Fatalf("binding=%+v err=%v", statuses, err)
					}
					runID := statuses[0].RunID
					endpoint := strings.TrimSuffix(served.Endpoint, "/v1/rpc") + "/webhooks/nested-shop/partner"
					gate := make(chan struct{})
					type response struct {
						key    string
						status int
						body   []byte
						err    error
					}
					responses := make(chan response, 4)
					ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
					defer cancel()
					var clients sync.WaitGroup
					defer func() { cancel(); barrier.unblock(); clients.Wait() }()
					launch := func(key string) {
						clients.Add(1)
						go func() {
							defer clients.Done()
							<-gate
							status, body, err := a9SignedRawIngress(ctx, endpoint, secret, `{"delivery_id":"`+key+`"}`)
							responses <- response{key: key, status: status, body: body, err: err}
						}()
					}
					launch("left")
					if mode != "winner_not_installed" {
						for _, key := range []string{"right", "left", "right"} {
							launch(key)
						}
					}
					close(gate)
					if mode == "both_planned" {
						for range 2 {
							select {
							case command := <-barrier.prepared:
								if len(command.Publications) != 1 || len(command.Publications[0].Activations) != 2 {
									t.Fatal("both plans must carry the same fresh parent and a fresh leaf")
								}
							case <-ctx.Done():
								t.Fatal("two fresh plans did not reach native commit")
							}
						}
						barrier.unblock()
					}
					if mode == "winner_not_installed" {
						select {
						case <-barrier.committed:
						case <-ctx.Done():
							t.Fatal("winner did not commit before installation")
						}
						for _, key := range []string{"right", "left", "right"} {
							launch(key)
						}
						select {
						case command := <-barrier.prepared:
							for _, publication := range command.Publications {
								for _, activation := range publication.Activations {
									if activation.Identity.TemplateID == "parent" {
										t.Fatal("durable winner was re-created while local installation was held")
									}
								}
							}
						case <-ctx.Done():
							t.Fatal("fresh reuse depended on local construction installation")
						}
						barrier.unblock()
					}
					receipts := make(map[string]map[string]any)
					var failures []response
					for range 4 {
						var result response
						select {
						case result = <-responses:
						case <-ctx.Done():
							t.Fatal("concurrent native election failed to join")
						}
						if result.err != nil || result.status != http.StatusAccepted && result.status != http.StatusOK {
							failures = append(failures, result)
							continue
						}
						receipt := a9AliasReceipt(t, result.body)
						if previous, found := receipts[result.key]; found && !reflect.DeepEqual(previous, receipt) {
							t.Fatalf("one identity elected two receipts: %+v / %+v", previous, receipt)
						}
						receipts[result.key] = receipt
					}
					if len(failures) > 0 {
						for _, key := range []string{"left", "right"} {
							status, retry := a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"`+key+`"}`)
							t.Logf("election retry %s=%d %s", key, status, retry)
						}
						var logs operatorread.OperatorRuntimeLogListResult
						requireServedJSONRPCResult(t, served.Endpoint, "runtime.logs", map[string]any{"limit": 100}, &logs)
						for _, log := range logs.Logs {
							if log.Level == "error" {
								t.Logf("native election error: %+v", log)
							}
						}
						t.Fatalf("concurrent arrivals refused: %+v", failures)
					}
					if receipts["left"]["publication_id"] == receipts["right"]["publication_id"] {
						t.Fatal("distinct deliveries sharing a business key aliased receipts")
					}
					eventIDs := make(map[string]bool)
					for _, receipt := range receipts {
						ids, ok := receipt["event_ids"].([]any)
						if !ok || len(ids) != 1 {
							t.Fatalf("raw receipt cardinality=%+v", receipt)
						}
						id := ids[0].(string)
						eventIDs[id] = true
						a9RequireNestedIngressSettlement(t, served.Endpoint, id)
					}
					instances, err := rt.Pipeline.ListWorkflowInstances(t.Context(), runID)
					wantInstances := 4
					if distinct {
						wantInstances++
					}
					if err != nil || len(instances) != wantInstances {
						t.Fatalf("concurrent construction cardinality=%+v want=%d err=%v", instances, wantInstances, err)
					}
					initial := make(map[string]pipeline.FlowConstructionPublicationEvidence)
					for _, instance := range instances {
						if instance.WorkflowName == "." || instance.WorkflowName == "parent/middle" {
							continue
						}
						var entity operatorread.OperatorEntityFull
						requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": instance.EntityID}, &entity)
						want := float64(2)
						if distinct && instance.WorkflowName == "parent/middle/leaf" {
							want = 1
						}
						if entity.Fields["seen"] != want {
							t.Fatalf("duplicate or lost same-key work: %+v want=%v", entity, want)
						}
						if instance.WorkflowName == "parent" {
							created := servedClockEvents(t, served.Endpoint, runID, instance.StorageRef+"/parent.created")
							if len(created) != 1 || !eventIDs[created[0].SourceEventID] {
								t.Fatalf("elected parent creation publication repeated or missing: %+v entity=%+v", created, entity)
							}
							a9RequireIngressDeliveries(t, served.Endpoint, created[0].EventID, 1)
							requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": instance.EntityID}, &entity)
							if entity.Fields["creation_count"] != float64(1) {
								t.Fatalf("creation handler repeated or missing: %+v", entity)
							}
						}
						coordinate, err := flowidentity.NewRunScopedFlowInstance(runID, flowidentity.StoredRoute(instance.WorkflowName, instance.InstanceID, instance.StorageRef))
						if err != nil {
							t.Fatal(err)
						}
						original, err := rt.Pipeline.LoadFlowConstructionPublication(t.Context(), coordinate, instance.EntityID)
						if err != nil || !eventIDs[original.CreatingInput.EventID] || original.CreatingInput.Input != "inbound.partner.raw" || original.Fields["seen"] != int64(0) {
							t.Fatalf("elected constructor lost original fields/input: %+v err=%v", original, err)
						}
						initial[instance.EntityID] = original
					}
					for key, receipt := range receipts {
						status, duplicate := a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"`+key+`"}`)
						if status != http.StatusOK || !reflect.DeepEqual(receipt, a9AliasReceipt(t, duplicate)) {
							t.Fatalf("concurrent election replay changed=%d %s", status, duplicate)
						}
					}
					for _, instance := range instances {
						if expected, checked := initial[instance.EntityID]; checked {
							coordinate, err := flowidentity.NewRunScopedFlowInstance(runID, flowidentity.StoredRoute(instance.WorkflowName, instance.InstanceID, instance.StorageRef))
							if err != nil {
								t.Fatal(err)
							}
							current, err := rt.Pipeline.LoadFlowConstructionPublication(t.Context(), coordinate, instance.EntityID)
							if err != nil || !reflect.DeepEqual(expected, current) {
								t.Fatal("concurrent replay replaced elected constructor")
							}
						}
					}
				})
			}
		}
	}
}

func TestA9IndependentReceiverProgressWhileSiblingHandlerHeldBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			secret := a9SetRawIngressCredential(t)
			opts, start := clockDeploymentHarness(t, backend, canonicalrouting.CopyNestedConcurrentRawIngress(t, true))
			held, release := make(chan string, 1), make(chan struct{})
			var unblock sync.Once
			defer unblock.Do(func() { close(release) })
			opts.TestWorkflowNodeHandlerStartHook = func(ctx context.Context, key string, event events.Event) error {
				node, err := identity.ParseExecutableNodeKey(key)
				if err != nil {
					return err
				}
				if node.FlowPath() != "parent/middle/leaf" || event.Type() != "inbound.partner.raw" {
					return nil
				}
				var payload map[string]any
				if err := json.Unmarshal(event.Payload(), &payload); err != nil {
					return err
				}
				if payload["provider_event_id"] != "left" {
					return nil
				}
				held <- event.ID()
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("held sibling shutdown=%d", code)
				}
			})
			endpoint := strings.TrimSuffix(served.Endpoint, "/v1/rpc") + "/webhooks/nested-shop/partner"
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			type response struct {
				status int
				body   []byte
				err    error
			}
			returned := make(chan response, 1)
			var clients sync.WaitGroup
			defer func() { cancel(); unblock.Do(func() { close(release) }); clients.Wait() }()
			clients.Add(1)
			go func() {
				defer clients.Done()
				status, body, err := a9SignedRawIngress(ctx, endpoint, secret, `{"delivery_id":"left"}`)
				returned <- response{status, body, err}
			}()
			var heldID string
			select {
			case heldID = <-held:
			case <-ctx.Done():
				t.Fatal("left receiver never reached its execution barrier")
			}
			status, raw := a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"right"}`)
			if status != http.StatusAccepted {
				t.Fatalf("independent key blocked or failed=%d %s", status, raw)
			}
			right := a9AliasReceipt(t, raw)
			ids := right["event_ids"].([]any)
			a9RequireNestedIngressSettlement(t, served.Endpoint, ids[0].(string))
			var pending operatorread.OperatorEventFull
			requireServedJSONRPCResult(t, served.Endpoint, "event.get", map[string]any{"event_id": heldID}, &pending)
			if len(pending.Deliveries) != 2 || len(pending.DeadLetters) != 0 {
				t.Fatalf("held sibling lost its exact obligations: %+v", pending)
			}
			allTerminal := true
			for _, delivery := range pending.Deliveries {
				allTerminal = allTerminal && delivery.Terminal
			}
			if allTerminal {
				t.Fatal("held handler settled before its barrier released")
			}
			unblock.Do(func() { close(release) })
			select {
			case left := <-returned:
				if left.err != nil || left.status != http.StatusAccepted {
					t.Fatalf("left return=%d %s err=%v", left.status, left.body, left.err)
				}
			case <-ctx.Done():
				t.Fatal("left carrier failed to join")
			}
			a9RequireNestedIngressSettlement(t, served.Endpoint, heldID)
		})
	}
}

func TestA9ConcurrentKeyedRootPreservesCreationBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, mode := range []string{"both_planned", "winner_not_installed"} {
			t.Run(backend+"/"+mode, func(t *testing.T) {
				secret := a9SetRawIngressCredential(t)
				_, start := clockDeploymentHarness(t, backend, canonicalrouting.CopyConcurrentKeyedRootRawIngress(t))
				barrier := &a9ConstructorElectionBarrier{mode: mode, prepared: make(chan inboundpublication.CommitCommand, 2), committed: make(chan inboundpublication.CommitResult, 1), release: make(chan struct{})}
				defer barrier.unblock()
				previous := projectRuntimePersistenceForServe
				projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
					projection := previous(owner)
					barrier.Runner = projection.deps.InboundStore
					projection.deps.InboundStore = barrier
					return projection
				}
				t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
				process, served := start()
				t.Cleanup(func() {
					if code := process.stop(); code != 0 {
						t.Errorf("root election shutdown=%d", code)
					}
				})
				rt := servedTestProcessRuntime(t, process)
				statuses, err := readServedLandingRuns(t.Context(), rt)
				if err != nil || len(statuses) != 1 {
					t.Fatalf("root binding=%+v err=%v", statuses, err)
				}
				runID := statuses[0].RunID
				endpoint := strings.TrimSuffix(served.Endpoint, "/v1/rpc") + "/webhooks/keyed-shop/partner"
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				type response struct {
					key    string
					status int
					body   []byte
					err    error
				}
				returned := make(chan response, 2)
				var clients sync.WaitGroup
				defer func() { cancel(); barrier.unblock(); clients.Wait() }()
				launch := func(key string) {
					clients.Add(1)
					go func() {
						defer clients.Done()
						status, body, err := a9SignedRawIngress(ctx, endpoint, secret, `{"delivery_id":"`+key+`"}`)
						returned <- response{key, status, body, err}
					}()
				}
				launch("left")
				if mode == "winner_not_installed" {
					select {
					case <-barrier.committed:
					case <-ctx.Done():
						t.Fatal("root winner did not commit")
					}
				}
				launch("right")
				plans := 2
				if mode == "winner_not_installed" {
					plans = 1
				}
				for range plans {
					select {
					case command := <-barrier.prepared:
						if len(command.Publications) != 1 {
							t.Fatal("root batch lost its event")
						}
						if mode == "both_planned" && len(command.Publications[0].Activations) != 1 {
							t.Fatal("expected two fresh root proposals")
						}
						if mode == "winner_not_installed" && len(command.Publications[0].Activations) != 0 {
							t.Fatal("committed root was reconstructed while installation held")
						}
					case <-ctx.Done():
						t.Fatal("root election did not reach the deterministic barrier")
					}
				}
				barrier.unblock()
				receipts := make(map[string]map[string]any)
				eventIDs := make(map[string]bool)
				for range 2 {
					select {
					case result := <-returned:
						if result.err != nil || result.status != http.StatusAccepted {
							t.Fatalf("root first arrival refused=%d %s err=%v", result.status, result.body, result.err)
						}
						receipts[result.key] = a9AliasReceipt(t, result.body)
						id := receipts[result.key]["event_ids"].([]any)[0].(string)
						eventIDs[id] = true
						a9RequireRootIngressSettlement(t, served.Endpoint, runID, id)
					case <-ctx.Done():
						t.Fatal("root carriers did not join")
					}
				}
				if receipts["left"]["publication_id"] == receipts["right"]["publication_id"] {
					t.Fatal("root receiver key merged distinct provider receipts")
				}
				created := servedClockEvents(t, served.Endpoint, runID, "root.created")
				if len(created) != 1 || !eventIDs[created[0].SourceEventID] {
					t.Fatalf("root creation repeated=%+v", created)
				}
				a9RequireRootIngressSettlement(t, served.Endpoint, runID, created[0].EventID)
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, served.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": runID}, &entity)
				if entity.Fields["processed_count"] != float64(2) || entity.Fields["creation_count"] != float64(1) {
					t.Fatalf("root work repeated or lost=%+v", entity)
				}
				initial := a9RootConstructionReceipt(t, rt.Pipeline, runID)
				for key, receipt := range receipts {
					code, duplicate := a9PostSignedRawIngress(t, endpoint, secret, `{"delivery_id":"`+key+`"}`)
					if code != http.StatusOK || !reflect.DeepEqual(receipt, a9AliasReceipt(t, duplicate)) {
						t.Fatalf("root duplicate=%d %s", code, duplicate)
					}
				}
				if !reflect.DeepEqual(initial, a9RootConstructionReceipt(t, rt.Pipeline, runID)) {
					t.Fatal("root election rewrote immutable construction")
				}
			})
		}
	}
}
