package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/identitytest"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type instanceLifeJourneyReadback struct {
	EntityID string  `json:"entity_id"`
	Life     *int64  `json:"life"`
	State    *string `json:"current_state"`
}

func TestInstanceLifeResetPublicJourneyBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			runProviderEvidenceJourney(t, backend, "instance_life", false)
			t.Run("limits_and_decisions", func(t *testing.T) { proveInstanceLifeLimitsAndDecisions(t, backend, false) })
			t.Run("pending_proposal", func(t *testing.T) { proveInstanceLifeLimitsAndDecisions(t, backend, true) })
			t.Run("card_matrix", func(t *testing.T) { proveInstanceLifeCardMatrix(t, backend) })
			for _, kind := range []string{"agent", "node"} {
				t.Run("stale_"+kind, func(t *testing.T) { proveStaleDelivery(t, backend, kind) })
			}
		})
	}
}

func requireInstanceLifeReadPresentation(t *testing.T, h *channelOnboardingE2EHarness, runID, entityID string) {
	t.Helper()
	args := []string{"entity", "view", entityID, "--run-id", runID}
	raw, stderr, code := runServedCLICommand(t, h.endpoint, append(args, "--json"))
	var current struct {
		Entity      instanceLifeJourneyReadback `json:"entity"`
		Bookkeeping map[string]any              `json:"bookkeeping"`
	}
	if code != 0 || json.Unmarshal([]byte(raw), &current) != nil || current.Entity.Life == nil || *current.Entity.Life != 2 {
		t.Fatalf("current-life status lost its public read: exit=%d stderr=%s", code, stderr)
	}
	started, found := current.Bookkeeping["instance_life_started_at"].(string)
	if _, err := time.Parse(time.RFC3339Nano, started); !found || err != nil {
		t.Fatal("current-life status lost its retained restart date")
	}
	text, stderr, code := runServedCLICommand(t, h.endpoint, args)
	if code != 0 || !strings.Contains(text, "started over on "+started) {
		t.Fatalf("current-life status did not render its exact retained restart date: exit=%d text=%s stderr=%s", code, text, stderr)
	}
	for _, summary := range []bool{false, true} {
		args := []string{"run", "trace", runID, "--entity-id", entityID}
		if summary {
			args = append(args, "--delivery-summary")
		}
		text, stderr, code := runServedCLICommand(t, h.endpoint, args)
		if code != 0 || !strings.Contains(text, "life 2 started over on "+started) {
			t.Fatalf("current-life trace lost exact restart presentation (summary=%t): exit=%d text=%s stderr=%s", summary, code, text, stderr)
		}
		text, stderr, code = runServedCLICommand(t, h.endpoint, append(args, "--iter", "1"))
		if code != 0 || !strings.Contains(text, "life 1") || strings.Contains(text, "started over on") {
			t.Fatalf("prior-life trace substituted the current life/date (summary=%t): exit=%d text=%s stderr=%s", summary, code, text, stderr)
		}
	}
}

func readInstanceLifeTrace(t *testing.T, h *channelOnboardingE2EHarness, runID, entityID string, life *int64) map[string]bool {
	t.Helper()
	filter := map[string]any{"entity_id": []string{entityID}}
	if life != nil {
		filter["iter"] = *life
	}
	var result struct {
		Trace []struct {
			EventID string `json:"event_id"`
		} `json:"trace"`
	}
	requireServedJSONRPCResult(t, h.rpcEndpoint(), "run.trace", map[string]any{"run_id": runID, "filter": filter, "limit": 200}, &result)
	ids := map[string]bool{}
	for _, row := range result.Trace {
		if row.EventID == "" {
			t.Fatal("life trace omitted its event identity")
		}
		ids[row.EventID] = true
	}
	if len(ids) == 0 {
		t.Fatal("life trace lost the public journey's emitted event")
	}
	return ids
}

func waitInstanceLifeFinished(t *testing.T, h *channelOnboardingE2EHarness, runID, inputID string) instanceLifeJourneyReadback {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var result struct {
			Entities []instanceLifeJourneyReadback `json:"entities"`
		}
		requireServedJSONRPCResult(t, h.rpcEndpoint(), "entity.list", map[string]any{"run_id": runID, "flow": "worker"}, &result)
		if len(result.Entities) == 1 && result.Entities[0].State != nil && *result.Entities[0].State == "done" {
			return result.Entities[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("instance did not finish for input %s", inputID)
	return instanceLifeJourneyReadback{}
}

func proveStaleDelivery(t *testing.T, backend servedparity.Backend, kind string) {
	t.Helper()
	h := newChannelOnboardingE2EHarness(t, backend, false)
	root := writeProviderEvidenceSource(t, "instance_life")
	h.opts.SourceRoot, h.opts.TestLLMRuntime = root, nil
	put := func(path, text string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), text) }
	put("schema.yaml", "inputs: [evidence.requested, evidence.completed, evidence.old, evidence.open, evidence.close]\nconnect:\n  - {event: evidence.requested, from: ., to: worker, resolution: select-or-create}\n  - {event: evidence.open, from: ., to: worker, resolution: select-or-create}\n  - {event: evidence.close, from: ., to: worker, resolution: select}\n  - {event: evidence.old, from: ., to: worker, resolution: select}\n  - {event: evidence.completed, from: worker, to: .}\n")
	put("events.yaml", "evidence.requested: {conversation: string, sequence: integer}\nevidence.open: {conversation: string, sequence: integer}\nevidence.close: {conversation: string, sequence: integer}\nevidence.old: {conversation: string, sequence: integer}\n")
	put("worker/schema.yaml", "instance: conversation\nstages: {active: {}, done: {final: true}}\ninputs: [evidence.requested, evidence.old, evidence.open, evidence.close]\noutputs: [evidence.completed]\n")
	nodes := "finish:\n  evidence.completed: {advances_to: done}\n  evidence.open: {guard: true}\n  evidence.close: {advances_to: done}\n"
	if kind == "node" {
		nodes += "  evidence.old: {emit: {event: evidence.completed, fields: {sequence: payload.sequence}}}\n"
	} else {
		put("worker/agents.yaml", "witness:\n  role: evidence\n  model: regular\n  memory: true\n  subscriptions: [evidence.requested, evidence.old]\n  emit_events: [evidence.completed]\n  intent: {inline: 'Use emit_evidence_completed once.'}\n")
	}
	put("worker/nodes.yaml", nodes)
	denyProviderJourneyExternalNetwork(t)
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "synthetic-evidence-key", func(req llmapi.Request) (llmapi.Reply, error) { return providerEvidenceReply(req, "instance_life") })
	setDoctorProviderSecret(t, "OPENAI_COMPATIBLE_API_KEY", "synthetic-evidence-key")
	configureProviderJourneyLLM(t, h.opts.ConfigPath, "openai_compatible", model.URL, "deepseek-flash")
	var hold atomic.Bool
	audit := installPublicationCompletionAudit(t, false)
	audit.beforeCommit = func(ctx context.Context) {
		if hold.CompareAndSwap(true, false) {
			close(audit.entered)
			select {
			case <-audit.release:
			case <-ctx.Done():
			}
		}
	}
	h.start(t)
	defer h.stop(t)
	hash := servedEventPublishFixtureBundleHash(t, root)
	run := requireServedLiveLandingRunID(t, h.rpcEndpoint(), hash, ".")
	params := func(name, customer string, n int) map[string]any {
		return map[string]any{"run_id": run, "bundle_hash": hash, "event_name": name, "idempotency_key": fmt.Sprintf("input-%d", n), "payload": map[string]any{"conversation": customer, "sequence": n}}
	}
	send := func(name, customer string, n int) string {
		return requireServedEventPublishRPCResult(t, h.rpcEndpoint(), params(name, customer, n)).EventID
	}
	waitProviderResumeSeedDelivery(t, h.rpcEndpoint(), send("evidence.open", "a", 1))
	// Hold only the stale publication, outside the storing transaction.
	hold.Store(true)
	done := make(chan publicationAuditHTTPResult, 1)
	go func() { done <- publicationAuditHTTP(t.Context(), h.rpcEndpoint(), params("evidence.old", "a", 2)) }()
	release := sync.OnceValue(func() publicationAuditHTTPResult {
		audit.releaseOnce.Do(func() { close(audit.release) })
		return <-done
	})
	defer release()
	select {
	case <-audit.entered:
	case <-time.After(serveRuntimeReadyTimeout):
		t.Fatal("missing prepared publication")
	}
	waitProviderResumeSeedDelivery(t, h.rpcEndpoint(), send("evidence.close", "a", 3))
	waitProviderResumeSeedDelivery(t, h.rpcEndpoint(), send("evidence.open", "a", 6))
	result := release()
	var published servedEventPublishRPCResult
	if result.err != nil || result.rpcError != nil || json.Unmarshal(result.result, &published) != nil || published.EventID == "" {
		t.Fatalf("old publication: %v %s", result.err, result.rpcError)
	}
	check := func() {
		var event operatorread.OperatorEventFull
		waitSessionRecovery(t, func() bool {
			requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.get", map[string]any{"event_id": published.EventID}, &event)
			return len(event.Deliveries) == 1 && event.Deliveries[0].Terminal
		}, func() string { return fmt.Sprint(event.Deliveries) })
		d := event.Deliveries[0]
		if d.Status != "dead_letter" || d.SubscriberType != kind || len(d.DeadLetters) != 1 || d.DeadLetters[0].ClaimVersion != 1 ||
			d.DeadLetters[0].Failure.Detail.Code != "instance_restarted" || d.Failure == nil || d.Failure.Detail.Code != "instance_restarted" ||
			fmt.Sprint(d.Failure.Detail.Attributes["life"]) != "1" || fmt.Sprint(d.Failure.Detail.Attributes["current_life"]) != "2" {
			t.Fatalf("stale delivery: %+v", d)
		}
	}
	check()
	var page operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, h.rpcEndpoint(), "event.list", map[string]any{"filter": map[string]any{"run_id": run}, "limit": 100}, &page)
	if page.NextCursor != "" || len(model.Requests()) != 0 {
		t.Fatal("incomplete event history or provider called for stale input")
	}
	for _, e := range page.Events {
		if strings.HasSuffix(e.EventName, "evidence.completed") {
			t.Fatal("stale handler emitted a result")
		}
	}
	for i, customer := range []string{"b", "a"} {
		id := send("evidence.requested", customer, i+4)
		requireProviderEvidenceOutput(t, h, run, id, i+4, identitytest.FlowNode(t, "worker", "finish").Key())
	}
	if len(model.Requests()) != 2 {
		t.Fatal("expected one provider call per fresh input")
	}
	for i := 0; i < 2; i++ {
		h.stop(t)
		if i == 1 {
			put("README.md", "Changed files.\n")
		}
		h.start(t)
		check()
	}
}
