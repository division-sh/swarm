package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

const (
	stoppedRunServeEnv      = "SWARM_TEST_STOPPED_RUN_SERVE"
	stoppedRunSettlementEnv = "SWARM_TEST_STOPPED_RUN_SETTLEMENT_HOLD"
	stoppedRunLaunchEnv     = "SWARM_TEST_STOPPED_RUN_LAUNCH_HOLD"
	stoppedRunLaunchHeld    = "the recorded call is held before it is sent"
)

// launchHeld holds a recorded model call before it is sent, until the server is
// killed, or stopped and at the end of its grace, where swarm ends the process.
// "expired" and "sent" let the message's claim run out, as two minutes would;
// with "sent" the call goes out.
type launchHeld struct {
	runtimeeffects.Store
	runtimeeffects.TurnLifetimeStore
	runtimeeffects.ProviderCallResumeStore
	claim string
}

func (s launchHeld) MarkExternalAttemptLaunched(ctx context.Context, attempt runtimeeffects.Attempt, at time.Time) (launch runtimeeffects.ExternalAttemptLaunch, err error) {
	if s.claim == "sent" {
		if launch, err = s.Store.MarkExternalAttemptLaunched(ctx, attempt, at); err != nil {
			return launch, err
		}
	}
	if s.claim != "valid" {
		if err := storetest.ExpireExactDeliveryClaimFault(ctx, s.Store, attempt.Origin.Delivery); err != nil {
			return launch, err
		}
	}
	if s.claim == "sent" {
		return launch, nil
	}
	stopped := make(chan os.Signal, 1)
	signal.Notify(stopped, os.Interrupt)
	fmt.Println(stoppedRunLaunchHeld)
	<-stopped
	time.Sleep(time.Second)
	os.Exit(1)
	return launch, nil
}

// settlementHeldAtStop stops the server when an answer comes in, and holds the
// settlement of that call until the stop lets no accepted work go on, as it
// happens by itself when a stop comes at that moment. The store then decides.
type settlementHeldAtStop struct {
	runtimeeffects.CompletionStore
	runtimeeffects.CompletionContinuationStore
	t *testing.T
}

func (s settlementHeldAtStop) SettleCompletion(ctx context.Context, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (runtimeeffects.CompletionSettlementResult, error) {
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		s.t.Error(err)
	}
	occurrence, _ := worklifetime.OccurrenceFromContext(ctx)
	accepted, ok := occurrence.(interface {
		BeginAcceptedDescendant(context.Context) (*worklifetime.Lease, error)
	})
	if !ok {
		return runtimeeffects.CompletionSettlementResult{}, fmt.Errorf("the settlement has no work owner: %T", occurrence)
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		lease, err := accepted.BeginAcceptedDescendant(ctx)
		if err != nil {
			break
		}
		if err := lease.Done(); err != nil {
			s.t.Error(err)
		}
	}
	return s.CompletionStore.SettleCompletion(ctx, attempt, settlement)
}

// An operator ends runs whose agent still waits for its model or for a tool.
// However the server goes down after that, the next start works, the calls
// aren't made again, and the customers of the other flows get answers.
func TestOpenCallNeverLocksNextStartBothStores(t *testing.T) {
	if os.Getenv(stoppedRunServeEnv) != "" {
		configureHostWorkspaceProofLifecycle(t)
		if os.Getenv(stoppedRunSettlementEnv) != "" {
			previous := projectRuntimePersistenceForServe
			projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
				p := previous(owner)
				p.deps.CompletionStore = settlementHeldAtStop{p.deps.CompletionStore, p.deps.CompletionStore.(runtimeeffects.CompletionContinuationStore), t}
				return p
			}
		}
		if claim := os.Getenv(stoppedRunLaunchEnv); claim != "" {
			previous := projectRuntimePersistenceForServe
			projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
				p := previous(owner)
				effects := p.deps.EffectsStore
				p.deps.EffectsStore = launchHeld{effects, effects.(runtimeeffects.TurnLifetimeStore), effects.(runtimeeffects.ProviderCallResumeStore), claim}
				return p
			}
		}
		runOwnedMockLifecycleProcessEntry(t, nil)
		return
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			unsetStoreSelectorEnv(t)
			var mu sync.Mutex
			var gate chan struct{}
			hold := func() {
				mu.Lock()
				defer mu.Unlock()
				gate = make(chan struct{})
			}
			release := func() {
				mu.Lock()
				defer mu.Unlock()
				if gate != nil {
					close(gate)
					gate = nil
				}
			}
			wait := func() {
				mu.Lock()
				held := gate
				mu.Unlock()
				if held != nil {
					<-held
				}
			}
			t.Cleanup(release)
			var models, answered, tools atomic.Int32
			provider := llmapi.New(t, llmapi.Protocol("openai_compatible"), "/v1/chat/completions", "stopped-key", func(request llmapi.Request) (llmapi.Reply, error) {
				models.Add(1)
				defer answered.Add(1)
				body := string(request.Body)
				held := strings.Contains(body, "keep it open")
				mu.Lock()
				held = held && gate != nil
				mu.Unlock()
				if held {
					wait()
				}
				// The held answer comes late, and it asks for a tool, too.
				if held || strings.Contains(body, "use the tool") && !strings.Contains(body, `"role":"tool"`) {
					return llmapi.Reply{ID: "late", Model: "resume-model", Tools: []llmapi.ToolCall{{ID: "marker", Name: "record_marker", Arguments: json.RawMessage(`{"message":"late"}`)}}}, nil
				}
				return llmapi.Reply{ID: "one", Model: "resume-model", Text: "answered", TextID: "one", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
			})
			outside := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				tools.Add(1)
				defer answered.Add(1)
				wait()
				_, _ = io.WriteString(w, `{"receipt":"marker"}`)
			}))
			t.Cleanup(outside.Close)
			source := writeStoppedRunSource(t, outside.URL)
			root := t.TempDir()
			location := filepath.Join(root, "stopped.sqlite")
			var config string
			if backend == "postgres" {
				location = testutil.StartEmptyPostgresDSN(t)
				config = writeChannelOnboardingPostgresRuntimeConfig(t, location)
			} else {
				config = writeStandingMockRuntimeConfig(t, backend, location)
			}
			configureProviderResume(t, config, "openai_compatible", provider.URL)
			t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(root, "credentials.json"))
			secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
			if err != nil {
				t.Fatal(err)
			}
			if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", "stopped-key"); err != nil {
				t.Fatal(err)
			}
			var p *channelOnboardingCrashServeProcess
			var endpoint string
			grace := 5 * time.Second
			start := func(environment ...string) {
				t.Helper()
				request, err := json.Marshal(map[string]any{"ConfigPath": config, "Source": source, "Live": true,
					"Store": backend, "Token": apiv1.DefaultLoopbackAPIToken, "ShutdownGrace": int64(grace)})
				if err != nil {
					t.Fatal(err)
				}
				p = startServedCrashProcess(t, "TestOpenCallNeverLocksNextStartBothStores", append(environment,
					stoppedRunServeEnv+"=1", "SWARM_TEST_INTERNAL_MOCK_LIFECYCLE_REQUEST="+string(request)))
				endpoint = p.endpoint(t) + "/v1/rpc"
			}
			var seen string
			await := func(what string, done func() bool) {
				t.Helper()
				seen = ""
				for deadline := time.Now().Add(servedEventPublishLifecycleProbeWaitTimeout); !done(); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for %s: model=%d tool=%d answered=%d %s\n%s", what, models.Load(), tools.Load(), answered.Load(), seen, p.output.String())
					}
				}
			}
			bundle := func() string { return servedEventPublishFixtureBundleHash(t, source) }
			publish := 0
			send := func(run servedEventPublishRPCResult, event, note string) servedEventPublishRPCResult {
				t.Helper()
				publish++
				return requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": event, "run_id": run.RunID,
					"source_event_id": run.EventID, "payload": map[string]any{"note": note}, "idempotency_key": fmt.Sprintf("message-%d", publish)})
			}
			begin := func(name string) servedEventPublishRPCResult {
				t.Helper()
				run := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received",
					"bundle_hash": bundle(), "payload": map[string]any{"item_id": name}, "idempotency_key": name})
				waitProviderResumeSeedDelivery(t, endpoint, run.EventID)
				return run
			}
			delivered := func(eventID string) {
				t.Helper()
				await("the answer", func() bool {
					var event operatorread.OperatorEventFull
					requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
					for _, d := range event.Deliveries {
						if d.Status != "delivered" {
							seen = fmt.Sprintf("%s: %s %s", d.SubscriberID, d.Status, d.ReasonCode)
							return false
						}
					}
					return len(event.Deliveries) != 0
				})
			}
			control := func(run servedEventPublishRPCResult, actions ...string) {
				t.Helper()
				for _, action := range actions {
					requireServedOKJSONRPC(t, endpoint, "run."+action, map[string]any{"run_id": run.RunID, "idempotency_key": action + run.RunID})
				}
			}
			// A fork from the original's start takes the next customers.
			var original servedEventPublishRPCResult
			next := func() servedEventPublishRPCResult {
				t.Helper()
				publish++
				name := fmt.Sprintf("customer-%d", publish)
				requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{"source_run_id": original.RunID, "at_start": true, "idempotency_key": "fork-" + name})
				return begin(name)
			}
			// The answer to the open call comes after the run was stopped.
			end := func(run servedEventPublishRPCResult) {
				t.Helper()
				late := answered.Load()
				control(run, "pause", "stop")
				release()
				await("the late answer", func() bool { return answered.Load() == late+1 })
			}
			// A server reports a failed shutdown once a fork was stopped in it. That
			// is a defect of its own; what counts here is the next start.
			stopAfterFork := func() { _ = p.stop() }
			stop := func() {
				t.Helper()
				if err := p.stop(); err != nil {
					t.Fatalf("orderly stop: %v\n%s", err, p.output.String())
				}
			}
			var reader storetest.ReleaseProcessReadOnlyInspection
			openAttempts := func(run servedEventPublishRPCResult) int {
				t.Helper()
				var effects storetest.ManagedTurnEffectStorage
				if err := reader.InspectSnapshot(t.Context(), func(ctx context.Context) error {
					var err error
					effects, err = storetest.ReadManagedTurnEffectStorage(ctx, reader, run.RunID, "")
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return effects.ActiveProviderAttempts
			}
			serves := func(live servedEventPublishRPCResult, ended ...servedEventPublishRPCResult) servedEventPublishRPCResult {
				t.Helper()
				modelCalls, toolCalls := models.Load(), tools.Load()
				start()
				if live.RunID == "" {
					live = next()
				}
				delivered(send(live, "item.desk", "a customer of another flow").EventID)
				if models.Load() != modelCalls+1 || tools.Load() != toolCalls {
					t.Fatalf("calls after the start: model=%d want %d, tool=%d want %d", models.Load(), modelCalls+1, tools.Load(), toolCalls)
				}
				for _, run := range ended {
					var reply struct{ Run operatorread.RunHeader }
					requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": run.RunID}, &reply)
					if reply.Run.Status != "cancelled" {
						t.Fatalf("stopped run %s is %s", run.RunID, reply.Run.Status)
					}
					if attempts := openAttempts(run); attempts != 0 {
						t.Fatalf("stopped run %s still has %d open model calls", run.RunID, attempts)
					}
				}
				return live
			}

			start()
			reader, err = storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = reader.Close() })
			open := func(run servedEventPublishRPCResult) servedEventPublishRPCResult {
				t.Helper()
				hold()
				calls := models.Load()
				message := send(run, "item.agent_hold", "keep it open")
				await("the open call", func() bool { return models.Load() == calls+1 })
				return message
			}
			original = begin("original")
			open(original)
			end(original)
			live := next()
			stop()
			prompt := filepath.Join(source, "hold", "prompts", "load-agent.md")
			unchanged, err := os.ReadFile(prompt)
			if err != nil {
				t.Fatal(err)
			}
			writeWorkflowValidationFixtureFile(t, prompt, "Summarize the incoming item in one sentence.\n")
			serves(live, original)
			stop()

			// The next runs are forks. One's call is still open when the server stops.
			writeWorkflowValidationFixtureFile(t, prompt, string(unchanged))
			grace = time.Second
			start()
			open(live)
			control(live, "pause", "stop")
			stopAfterFork()
			release()
			grace = 5 * time.Second
			tool := serves(servedEventPublishRPCResult{}, original, live)

			hold()
			send(tool, "item.agent_hold", "use the tool")
			await("the open tool call", func() bool { return tools.Load() == 1 })
			end(tool)
			stopAfterFork()
			quiet := serves(servedEventPublishRPCResult{}, tool)

			control(quiet, "pause", "stop")
			stopAfterFork()
			killed := serves(servedEventPublishRPCResult{}, quiet)

			open(killed)
			control(killed, "pause", "stop")
			if err := p.kill(); err != nil {
				t.Fatal(err)
			}
			release()
			broken := serves(servedEventPublishRPCResult{}, killed)

			// Two ended runs' calls can't be settled any more: one record can't be
			// read, and one, of an agent that still counts as running, names another
			// receiver. The start names the run and serves the other customers.
			named := func(run servedEventPublishRPCResult) {
				t.Helper()
				if out := p.output.String(); !strings.Contains(out, "Run "+run.RunID+" has ended, but its open call ") || openAttempts(run) != 1 {
					t.Fatalf("the start doesn't name the run it left alone, open calls=%d\n%s", openAttempts(run), out)
				}
			}
			open(broken)
			end(broken)
			stopAfterFork()
			damageOpenCall(t, backend, location, func(store any) { storetest.CorruptOpenCallFrame(t, t.Context(), store) })
			foreign := serves(servedEventPublishRPCResult{})
			named(broken)
			open(foreign)
			control(foreign, "pause", "stop")
			if err := p.kill(); err != nil {
				t.Fatal(err)
			}
			release()
			damageOpenCall(t, backend, location, func(store any) { storetest.CorruptOpenCallReceiver(t, t.Context(), store, foreign.RunID) })
			live = serves(servedEventPublishRPCResult{})
			named(broken)
			named(foreign)
			stop()

			// The run goes on, or is only paused, and its agent was released with
			// the call still open. The kill leaves the agent running instead. All
			// three times the message is asked for once more and answered.
			again := func(message servedEventPublishRPCResult, calls int32, paused bool) {
				t.Helper()
				start()
				if paused {
					if models.Load() != calls {
						t.Fatalf("the paused run's model was called %d times", models.Load()-calls)
					}
					control(live, "continue")
				}
				delivered(message.EventID)
				if models.Load() != calls+1 || openAttempts(live) != 0 {
					t.Fatalf("model calls after the start=%d want 1, still open=%d", models.Load()-calls, openAttempts(live))
				}
			}
			for _, paused := range []bool{false, true} {
				grace = time.Second
				start(stoppedRunSettlementEnv + "=1")
				message := open(live)
				if paused {
					control(live, "pause")
				}
				release()
				select {
				case <-p.exited:
				case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
					t.Fatalf("server did not stop: %s", p.output.String())
				}
				grace = 5 * time.Second
				if attempts := openAttempts(live); attempts != 1 {
					t.Fatalf("open model calls after the stop = %d, want 1\n%s", attempts, p.output.String())
				}
				again(message, models.Load(), paused)
				stop()
			}
			// The start comes early, or after the message's claim has run out.
			for _, environment := range [][]string{nil, {stoppedRunLaunchEnv + "=sent"}} {
				start(environment...)
				message := open(live)
				if err := p.kill(); err != nil {
					t.Fatal(err)
				}
				release()
				again(message, models.Load(), false)
				stop()
			}

			// The server is killed, or its stop's grace runs out, after the call was
			// recorded and before it was sent. The start comes early, or after the
			// message's claim has run out. That message is given up. The ones waiting
			// behind it are answered.
			for _, end := range []struct {
				claim string
				stop  bool
			}{{"valid", false}, {"valid", true}, {"expired", false}, {"expired", true}} {
				claim := fmt.Sprintf("stop=%t, %s", end.stop, end.claim)
				t.Log("unsent call:", claim)
				grace = time.Second
				start(stoppedRunLaunchEnv + "=" + end.claim)
				grace = 5 * time.Second
				calls := models.Load()
				unsent := send(live, "item.agent_hold", "never sent")
				await("the recorded call", func() bool { return strings.Contains(p.output.String(), stoppedRunLaunchHeld) })
				waiting := []servedEventPublishRPCResult{send(live, "item.agent_hold", "next customer"), send(live, "item.agent_hold", "one more customer")}
				// Only the agent's part is open when the server ends.
				for _, message := range waiting {
					await("the flow's step", func() bool {
						var event operatorread.OperatorEventFull
						requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": message.EventID}, &event)
						for _, d := range event.Deliveries {
							if d.SubscriberType == "node" && d.Status == "delivered" {
								return true
							}
						}
						return false
					})
				}
				if end.stop {
					if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
						t.Fatal(err)
					}
					select {
					case <-p.exited:
					case <-time.After(servedEventPublishLifecycleProbeWaitTimeout):
						t.Fatalf("server did not stop: %s", p.output.String())
					}
				} else if err := p.kill(); err != nil {
					t.Fatal(err)
				}
				start()
				for _, message := range waiting {
					delivered(message.EventID)
				}
				var event operatorread.OperatorEventFull
				requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": unsent.EventID}, &event)
				givenUp := 0
				for _, d := range event.Deliveries {
					if d.Status == "dead_letter" && d.ReasonCode == "provider_attempt_superseded_before_launch" {
						givenUp++
					} else if d.Status != "delivered" {
						t.Fatalf("%s claim: a delivery is %s %s", claim, d.Status, d.ReasonCode)
					}
				}
				if givenUp != 1 {
					t.Fatalf("%s claim: the message that was never sent was given up %d times, want 1", claim, givenUp)
				}
				if models.Load() != calls+2 || openAttempts(live) != 0 {
					t.Fatalf("%s claim: model calls=%d want 2, still open=%d", claim, models.Load()-calls, openAttempts(live))
				}
				stop()
			}
		})
	}
}

// damageOpenCall changes the stopped server's store through its own owner.
func damageOpenCall(t *testing.T, backend, location string, damage func(store any)) {
	t.Helper()
	var stores *selectedStoreOwner
	if backend == "postgres" {
		var err error
		stores, err = storeselected.OpenRuntime(t.Context(), storeselected.RuntimeRequest{
			Selection: storebackend.Selection{Backend: storebackend.BackendPostgres}, PostgresDSN: location,
		})
		if err != nil {
			t.Fatal(err)
		}
	} else {
		stores = openSelectedSQLiteOwner(t, location, &config.Config{})
	}
	defer closeUnactivatedSelectedStore(t, stores)
	damage(stores.RuntimeDeps().EventStore)
}

func writeStoppedRunSource(t *testing.T, toolURL string) string {
	t.Helper()
	root := writeProviderResumeSource(t, toolURL, true)
	replace := func(file, old, new string) {
		t.Helper()
		path := filepath.Join(root, file)
		raw, err := os.ReadFile(path)
		if err != nil || strings.Count(string(raw), old) != 1 {
			t.Fatalf("%s: %v\n%s", file, err, raw)
		}
		writeWorkflowValidationFixtureFile(t, path, strings.Replace(string(raw), old, new, 1))
	}
	replace("schema.yaml", "  - item.agent_hold\noutputs: [item.agent_hold, item.processed]\nconnect:\n",
		"  - item.agent_hold\n  - item.desk\noutputs: [item.agent_hold, item.desk, item.processed]\nconnect:\n  - {event: item.desk, from: ., to: desk}\n")
	replace("events.yaml", "item.agent_hold:\n  note: text\n", "item.agent_hold:\n  note: text\nitem.desk:\n  note: text\n")
	for file, content := range map[string]string{
		"manifest.yaml":         "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":           "stages: []\ninputs: [item.desk]\n",
		"prompts/desk-agent.md": "Answer the customer in one sentence.\n",
		"agents.yaml":           "desk-agent:\n  role: desk_agent\n  intent: prompts/desk-agent.md\n  model: resume-model\n  subscriptions: [item.desk]\n",
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, "desk", file), content)
	}
	return root
}
