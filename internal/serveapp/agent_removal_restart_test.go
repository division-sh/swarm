package serveapp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestAgentRemovalAndRecoveryBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"idle", "unused", "rename", "only", "two", "paused", "waiting", "interrupted", "question"} {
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
	provider                                          *llmapi.Server
	entered, release                                  chan struct{}
	question                                          atomic.Bool
	hold                                              atomic.Bool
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
	t.Cleanup(func() { close(h.release) })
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
	request, err := json.Marshal(map[string]any{"ConfigPath": h.config, "Source": h.root, "Live": true, "Store": h.backend,
		"Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(5 * time.Second)})
	if err != nil {
		h.t.Fatal(err)
	}
	return startServedCrashProcessBeforeReadiness(h.t, "TestOwnedMockLifecycleProcessEntry", []string{"SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST=" + string(request)})
}

func (h *agentMoveFixture) start() (*channelOnboardingCrashServeProcess, string) {
	h.t.Helper()
	p := h.launch()
	return p, p.endpoint(h.t) + "/v1/rpc"
}

func (h *agentMoveFixture) send(endpoint, key string, want ...string) string {
	h.t.Helper()
	params := map[string]any{"event_name": "task.requested", "payload": map[string]any{"note": key}, "idempotency_key": key}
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
	for deadline := time.Now().Add(serveRuntimeReadyTimeout); time.Now().Before(deadline); {
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(h.t, endpoint, "event.get", map[string]any{"event_id": seed.EventID}, &event)
		if len(event.Deliveries) != len(want) {
			h.t.Fatalf("deliveries=%+v want %v", event.Deliveries, want)
		}
		pending := false
		for _, d := range event.Deliveries {
			if !d.Terminal {
				pending = true
				continue
			}
			if d.Status != "delivered" || d.RetryCount != 0 || !slices.Contains(want, d.SubscriberID) {
				h.t.Fatalf("unexpected delivery %+v", d)
			}
		}
		if !pending {
			return seed.EventID
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatal("agent message did not settle")
	return ""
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
	if cell == "waiting" {
		h.send(endpoint, "waiting")
	}
	if cell == "interrupted" {
		h.hold.Store(true)
		h.send(endpoint, "cut")
		select {
		case <-h.entered:
		case <-time.After(serveRuntimeReadyTimeout):
			h.t.Fatal("model call not reached")
		}
		if err := p.kill(); err != nil {
			h.t.Fatal(err)
		}
	} else {
		h.stop(p)
	}
	old := h.inspect()
	h.put("agents.yaml", h.agents(after...))
	switch cell {
	case "question", "waiting", "interrupted":
		reason := map[string]string{"question": "open question", "waiting": "pending", "interrupted": "unfinished turn or provider call"}[cell]
		h.refused(old, before[0], reason)
		h.put("agents.yaml", h.agents(before...))
		p, endpoint = h.start()
		if cell == "waiting" {
			h.control(endpoint, "continue")
		}
		h.send(endpoint, "restored", before...)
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
