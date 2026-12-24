package releasee2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"gopkg.in/yaml.v3"
)

// The process journeys share the same OpenAI-compatible HTTP stand-in.
type releaseModelRequest = llmapi.Request
type releaseModelReply = llmapi.Reply
type releaseModelToolCall = llmapi.ToolCall

func startReleaseModel(t *testing.T, key string, respond func(releaseModelRequest) (releaseModelReply, error)) *llmapi.Server {
	t.Helper()
	return llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, respond)
}

type releaseTurnDetail struct {
	Turn struct {
		AssistantVisibleOutput string `json:"assistant_visible_output"`
	} `json:"turn"`
}

func writePausedModelReply(w http.ResponseWriter, n int32) {
	_ = llmapi.WriteReply(w, llmapi.OpenAICompatible, llmapi.Reply{ID: fmt.Sprint(n), Model: "fixture", Text: "reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1})
}

func startHandedOffRestartModel(t *testing.T, holdCall int32, holdActorRequest, holdReplay func()) (string, func(string) int) {
	t.Helper()
	var calls atomic.Int32
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(req llmapi.Request) (llmapi.Reply, error) {
		if reply, boot := llmapi.StartupAnswer(req); boot {
			return reply, nil
		}
		switch calls.Add(1) {
		case holdCall:
			holdActorRequest()
		case holdCall + 1:
			if holdReplay != nil {
				holdReplay()
			}
		}
		return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "restart fixture reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}, nil
	})
	return model.URL, func(marker string) int {
		calls := 0
		for _, req := range model.Requests() {
			if strings.Contains(string(req.Body), marker) {
				calls++
			}
		}
		return calls
	}
}

type standingRestartForkState struct {
	id, state, runState, failure string
	occurrences                  int
	acknowledged                 bool
}

func openStandingRestartInspection(t *testing.T, backend string, store goldenStoreSelection) storetest.ReleaseProcessReadOnlyInspection {
	t.Helper()
	location := store.inspectionSQLitePath
	if backend == "postgres" {
		location = store.inspectionPostgresDSN
	}
	inspect, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := inspect.Close(); err != nil {
			t.Error(err)
		}
	})
	return inspect
}

func readStandingRestartFork(t *testing.T, ctx context.Context, inspect storetest.ReleaseProcessReadOnlyInspection, id string) (state standingRestartForkState) {
	t.Helper()
	if err := inspect.InspectSnapshot(ctx, func(scoped context.Context) error {
		snapshot, err := storetest.ReadSelectedForkApplicationStorageSnapshot(scoped, inspect)
		if err != nil {
			return err
		}
		latest := int64(0)
		for _, table := range []string{"runs", "run_fork_operations", "run_fork_selected_contract_runtime_executions"} {
			rows, err := storetest.DecodeSelectedForkSnapshotRows(snapshot[table])
			if err != nil {
				return err
			}
			for _, row := range rows {
				if table == "runs" {
					run, err := row["run_id"].Text()
					if err != nil {
						return err
					}
					if run == id {
						state.runState, err = row["status"].Text()
						if err != nil {
							return err
						}
					}
					continue
				}
				child, childErr := row["fork_run_id"].Text()
				phase, phaseErr := row["state"].Text()
				if err := errors.Join(childErr, phaseErr); err != nil {
					return err
				}
				if child != id {
					continue
				}
				if table == "run_fork_operations" {
					result := row["result_json"].Value
					state.acknowledged = phase == "activated" && len(result) != 0 && string(result) != "null"
					continue
				}
				state.occurrences++
				var generation int64
				if err := json.Unmarshal(row["generation"].Value, &generation); err != nil {
					return err
				}
				if generation > latest {
					latest = generation
					state.state = phase
					state.id, err = row["execution_id"].Text()
					if err != nil {
						return err
					}
					state.failure, err = row["failure"].Text()
					if err != nil {
						return err
					}
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return state
}

func requireStandingRestartRetryBudget(t *testing.T, inspect storetest.ReleaseProcessReadOnlyInspection, id string) {
	t.Helper()
	rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspect)["event_deliveries"])
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		delivery, err := row["delivery_id"].Text()
		if err != nil {
			t.Fatal(err)
		}
		if delivery == id && string(row["max_retries"].Value) == "1" {
			return
		}
	}
	t.Fatalf("expected one permitted retry on exact delivery %s", id)
}

func waitForStandingRestartHandoff(t *testing.T, ctx context.Context, read func(string) standingRestartForkState, id string, occurrences int) {
	t.Helper()
	var state standingRestartForkState
	if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
		state = read(id)
		if state.failure != "" || state.runState == "failed" {
			return false, fmt.Errorf("fork failed instead of handing off: %s", state.failure)
		}
		return state.runState == "live" && state.state == "closed" && state.acknowledged && state.occurrences == occurrences, nil
	}); err != nil {
		t.Fatalf("fork %s did not close its exact selected execution: %+v err=%v", id, state, err)
	}
}

func TestProviderGracefulStopAndStandbyHandoffBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []struct{ expires, selected, controls bool }{{}, {expires: true}, {selected: true}, {selected: true, controls: true}} {
			name := fmt.Sprintf("%s/expired_%t/selected_%t", backend, cut.expires, cut.selected)
			if cut.controls {
				name = backend + "/selected_takeover_controls"
			}
			t.Run(name, func(t *testing.T) {
				expires := cut.expires
				base := filepath.Join(root, name)
				entered := make(chan struct{}, 1)
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				wantCalls := 1
				if cut.selected {
					wantCalls++
				}
				var businessCalls atomic.Int32
				provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "stop-test-key", func(request llmapi.Request) (llmapi.Reply, error) {
					if reply, boot := llmapi.StartupAnswer(request); boot {
						return reply, nil
					}
					call := int(businessCalls.Add(1))
					if call == wantCalls {
						entered <- struct{}{}
						<-release
						if expires {
							return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
						}
					}
					reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "stop-model", Text: "completed",
						TextID: fmt.Sprint(request.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
					if cut.controls && call == wantCalls+2 {
						reply.Tools = []llmapi.ToolCall{{ID: "directive-proof", Name: "emit_directive_verified", Arguments: json.RawMessage(`{"text":"acknowledged"}`)}}
					}
					return reply, nil
				})
				defer unblock()
				config, env := clockReleaseConfig(t, base, backend)
				var document map[string]any
				raw, err := os.ReadFile(config)
				if err != nil {
					t.Fatal(err)
				}
				if err := yaml.Unmarshal(raw, &document); err != nil {
					t.Fatal(err)
				}
				document["workspace"] = map[string]any{"backend": "host", "allow_exec_on_host": true}
				document["llm"] = map[string]any{"backend": "openai_compatible",
					"openai_compatible": map[string]any{"base_url": provider.URL + "/v1"},
					"models":            map[string]any{"stop-model": map[string]any{"openai_compatible": "stop-model"}}}
				raw, err = yaml.Marshal(document)
				if err != nil {
					t.Fatal(err)
				}
				writeReleaseFile(t, config, string(raw))
				env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
				credential := runReleaseCommand(t, goldenStartupTimeout, base, env, "stop-test-key\n", binary,
					"--config", config, "secrets", "set", "OPENAI_COMPATIBLE_API_KEY", "--stdin")
				if credential.err != nil {
					t.Fatalf("configure provider: %v\n%s", credential.err, credential.output)
				}
				source := canonicalrouting.CopyRootIngressServedSessionCleanup(t)
				agent := `load-agent:
  role: load_agent
  intent: prompts/load-agent.md
  model: stop-model
  subscriptions: [item.agent_hold]
  tools: []
`
				if cut.controls {
					writeReleaseFile(t, filepath.Join(source, "hold", "events.yaml"), "directive.verified:\n  text: text\n")
					writeReleaseFile(t, filepath.Join(source, "hold", "nodes.yaml"), "owner:\n  item.agent_hold: {advances_to: active}\n  item.processed: {advances_to: done}\n  directive.verified: {guard: true}\n")
					agent += "  emit_events: [directive.verified]\n"
				}
				writeReleaseFile(t, filepath.Join(source, "hold", "agents.yaml"), agent)
				token := filepath.Join(base, "api-token")
				writeReleaseFile(t, token, goldenAPIToken+"\n")
				spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: source,
					Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env,
					DefaultExecutionSelection: true, ShutdownGrace: 2 * time.Second, RedactValues: []string{"stop-test-key"}}
				first := startReleaseServe(t, spec)
				ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
				defer cancel()
				if err := first.waitReady(ctx); err != nil {
					t.Fatalf("holder readiness: %v\n%s", err, first.output.String())
				}
				var seed, business struct {
					RunID   string `json:"run_id"`
					EventID string `json:"event_id"`
				}
				if err := first.rpc.call(ctx, "event.publish", map[string]any{"event_name": "item.received",
					"bundle_hash": goldenServedBundleHash(t, first.rpc, "live"), "payload": map[string]any{"item_id": "grace"}, "idempotency_key": "stop-seed"}, &seed); err != nil {
					t.Fatal(err)
				}
				if cut.selected {
					for {
						var event goldenEvent
						if err := first.rpc.call(ctx, "event.get", map[string]any{"event_id": seed.EventID}, &event); err != nil {
							t.Fatal(err)
						}
						settled := false
						for _, delivery := range event.Deliveries {
							if delivery.SubscriberType != "node" {
								continue
							}
							if delivery.Terminal && delivery.Status != "delivered" {
								t.Fatalf("source seed did not settle: %+v", delivery)
							}
							settled = delivery.Status == "delivered"
						}
						if settled {
							break
						}
						select {
						case <-ctx.Done():
							t.Fatal("source seed did not complete")
						case <-time.After(10 * time.Millisecond):
						}
					}
				}
				if err := first.rpc.call(ctx, "event.publish", map[string]any{"event_name": "item.agent_hold",
					"run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"note": "grace"}, "idempotency_key": "stop-business"}, &business); err != nil {
					t.Fatal(err)
				}
				if cut.selected {
					for {
						var event goldenEvent
						if err := first.rpc.call(ctx, "event.get", map[string]any{"event_id": business.EventID}, &event); err != nil {
							t.Fatal(err)
						}
						settled := false
						for _, delivery := range event.Deliveries {
							if delivery.SubscriberType == "agent" {
								if delivery.Terminal && delivery.Status != "delivered" {
									t.Fatalf("source provider did not settle: %+v", delivery)
								}
								settled = delivery.Status == "delivered"
							}
						}
						if settled {
							break
						}
						select {
						case <-ctx.Done():
							t.Fatal("source provider did not complete")
						case <-time.After(10 * time.Millisecond):
						}
					}
					var result any
					if err := first.rpc.call(ctx, "run.pause", map[string]any{"run_id": seed.RunID, "idempotency_key": "pause-source"}, &result); err != nil {
						t.Fatal(err)
					}
					if err := first.rpc.call(ctx, "run.fork", map[string]any{"source_run_id": seed.RunID,
						"fork_event_id": business.EventID, "idempotency_key": "selected-stop"}, &result); err != nil {
						t.Fatalf("fork did not acknowledge activation: %v\n%s", err, first.output.String())
					}
				}
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatalf("provider request was not reached\n%s", first.output.String())
				}
				if cut.selected {
					var list struct {
						Runs []struct {
							RunID  string `json:"run_id"`
							Origin struct {
								SourceRunID string `json:"source_run_id"`
							} `json:"origin"`
						} `json:"runs"`
					}
					if err := first.rpc.call(ctx, "run.list", map[string]any{}, &list); err != nil {
						t.Fatal(err)
					}
					business.RunID = ""
					for _, run := range list.Runs {
						if run.Origin.SourceRunID == seed.RunID {
							if business.RunID != "" {
								t.Fatal("more than one selected child")
							}
							business.RunID = run.RunID
						}
					}
					var listEvents struct {
						Events []goldenEvent `json:"events"`
					}
					if err := first.rpc.call(ctx, "event.list", map[string]any{"filter": map[string]any{
						"run_id": business.RunID, "event_name": "item.agent_hold"}, "limit": 100}, &listEvents); err != nil {
						t.Fatal(err)
					}
					if business.RunID == "" || len(listEvents.Events) != 1 {
						t.Fatal("selected child input is not exact")
					}
					business.EventID = listEvents.Events[0].EventID
				}
				if cut.controls {
					inspect, err := openProviderCrashInspection(t, backend, base, document, env)
					if err != nil {
						t.Fatal(err)
					}
					defer inspect.Close()
					runControl := func(args ...string) releaseCommandResult {
						return runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary,
							append(args, "--api-server", first.apiBase, "--api-token-file", token)...)
					}
					proveSelectedTakeoverControls(t, ctx, first, inspect, business.RunID, business.EventID, unblock, businessCalls.Load, runControl)
					return
				}
				status := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
				const heldPrefix = "Project owner: selected-store lease is held; "
				if status.err != nil || !strings.HasPrefix(status.output, heldPrefix) || strings.Contains(status.output, "ready") {
					t.Fatalf("held read-only store status: %v\n%s", status.err, status.output)
				}
				lastAdmitted := strings.TrimSuffix(strings.TrimPrefix(status.output, heldPrefix), "\n")
				if !strings.HasSuffix(lastAdmitted, "; interrupted: 0 provider turns to resume, 0 provider turns to dead-letter, 0 HTTP tool calls outcome unknown") {
					t.Fatalf("live unexpired work counted as interrupted: %s", lastAdmitted)
				}
				spec.APIPort = freeReleaseTCPPort(t)
				standby := startReleaseServe(t, spec)
				standbyURL := fmt.Sprintf("http://127.0.0.1:%d/readyz", spec.APIPort)
				for {
					request, err := http.NewRequestWithContext(ctx, http.MethodGet, standbyURL, nil)
					if err != nil {
						t.Fatal(err)
					}
					response, err := http.DefaultClient.Do(request)
					if err == nil {
						body, readErr := io.ReadAll(response.Body)
						closeErr := response.Body.Close()
						if response.StatusCode != http.StatusServiceUnavailable {
							t.Fatalf("standby ready before holder exit: HTTP %d", response.StatusCode)
						}
						if readErr != nil || closeErr != nil || string(body) != "waiting: store held; "+lastAdmitted+"\n" {
							t.Fatalf("standby lacks last-admitted readout: %q read=%v close=%v", body, readErr, closeErr)
						}
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("standby did not expose its read-only probe")
					case <-time.After(10 * time.Millisecond):
					}
				}
				health := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "health", "--api-server", strings.TrimSuffix(standbyURL, "/readyz"), "--api-token-file", token)
				if health.err == nil || !strings.Contains(health.output, "waiting: store held; "+lastAdmitted) {
					t.Fatalf("standby CLI health: %v\n%s", health.err, health.output)
				}
				if !strings.Contains(standby.output.String(), "waiting: store held; "+lastAdmitted) {
					t.Fatalf("standby omitted last-admitted startup line:\n%s", standby.output.String())
				}
				stopped := make(chan error, 1)
				go func() { stopped <- first.signalAndWait(syscall.SIGTERM, 5*time.Second) }()
				if !expires {
					select {
					case err := <-stopped:
						t.Fatalf("holder exited before accepted provider work completed: %v\n%s", err, first.output.String())
					case <-time.After(100 * time.Millisecond):
					}
					unblock()
				}
				stopErr := <-stopped
				if expires {
					if stopErr == nil || strings.Contains(first.output.String(), "shutdown \xc2\xb7 complete") {
						t.Fatalf("expired grace reported successful shutdown: %v\n%s", stopErr, first.output.String())
					}
					unblock()
				} else if stopErr != nil {
					t.Fatalf("within-grace shutdown: %v\n%s", stopErr, first.output.String())
				}
				if err := standby.waitReady(ctx); err != nil {
					t.Fatalf("handoff readiness: %v; provider requests=%d\nholder:\n%s\nstandby:\n%s", err, len(provider.Requests()), first.output.String(), standby.output.String())
				}
				for {
					var event goldenEvent
					if err := standby.rpc.call(ctx, "event.get", map[string]any{"event_id": business.EventID}, &event); err != nil {
						t.Fatal(err)
					}
					complete := false
					for _, delivery := range event.Deliveries {
						if delivery.SubscriberType != "agent" {
							continue
						}
						if delivery.Terminal && delivery.Status != "delivered" {
							t.Fatalf("grace/handoff lost accepted work: %+v", delivery)
						}
						if delivery.Status == "delivered" {
							wantRetry := 0
							wantTotal := wantCalls
							if expires {
								wantTotal++
								wantRetry++
							}
							if len(provider.Requests()) != wantTotal || delivery.RetryCount != wantRetry {
								t.Fatalf("unexpected provider replay: calls=%d delivery=%+v", len(provider.Requests()), delivery)
							}
							complete = true
						}
					}
					if complete {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("delivery did not complete after handoff")
					case <-time.After(10 * time.Millisecond):
					}
				}
				if cut.selected {
					var readback struct {
						Run struct {
							RunID   string         `json:"run_id"`
							Status  string         `json:"status"`
							Failure map[string]any `json:"failure"`
						} `json:"run"`
					}
					if err := standby.rpc.call(ctx, "run.get", map[string]any{"run_id": business.RunID}, &readback); err != nil {
						t.Fatal(err)
					}
					if readback.Run.RunID != business.RunID || readback.Run.Status == "failed" || readback.Run.Status == "cancelled" || readback.Run.Failure != nil {
						t.Fatalf("selected handoff did not preserve its accepted child: %+v", readback.Run)
					}
				}
				if err := standby.stopAndWait(5 * time.Second); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func proveSelectedTakeoverControls(t *testing.T, ctx context.Context, first *releaseServeProcess, inspect storetest.ReleaseProcessReadOnlyInspection, runID, eventID string, release func(), calls func() int32, runControl func(...string) releaseCommandResult) {
	t.Helper()
	call := func(method string, params map[string]any, result any) {
		t.Helper()
		if err := first.rpc.call(ctx, method, params, result); err != nil {
			t.Fatalf("%s: %v\n%s", method, err, first.output.String())
		}
	}
	var queued goldenEvent
	call("event.publish", map[string]any{"event_name": "item.agent_hold", "run_id": runID,
		"source_event_id": eventID, "payload": map[string]any{"note": "wait behind takeover"}, "idempotency_key": "wait-behind-takeover"}, &queued)
	controls := [][]string{
		{"agent", "directive", "load-agent", "Test directive", "--run-id", runID, "--idempotency-key", "refused-agent-directive"},
		{"event", "replay", eventID, "--idempotency-key", "refused-event-replay"},
		{"agent", "replay", "load-agent", "--run-id", runID, "--event-id", eventID, "--idempotency-key", "refused-agent-replay"},
		{"agent", "restart", "load-agent", "--run-id", runID, "--idempotency-key", "refused-agent-restart"},
	}
	proveSelectedControlRefusals(t, inspect, controls, runControl)
	for _, control := range []struct{ verb, message, code string }{
		{"pause", "can't be paused yet. Nothing was changed.", "SELECTED_FORK_CONTROL_UNSUPPORTED"},
		{"stop", "can't be stopped yet. Nothing was changed.", "RUN_NOT_PAUSED"},
	} {
		before := providerCrashFullRows(t, inspect)
		refused := runControl("control", control.verb, runID)
		exit, ok := refused.err.(interface{ ExitCode() int })
		if !ok || exit.ExitCode() != 3 || !strings.Contains(refused.output, control.message) || !strings.Contains(refused.output, control.code) {
			t.Fatalf("%s changed the takeover instead of refusing: %v; %s", control.verb, refused.err, refused.output)
		}
		after := providerCrashFullRows(t, inspect)
		for _, table := range []string{"runs", "run_control_state", "events", "event_receipts", "event_deliveries", "runtime_external_effect_operations"} {
			if first, present := before[table]; !present || !reflect.DeepEqual(first, after[table]) {
				t.Fatalf("%s refusal changed %s", control.verb, table)
			}
		}
		if state := readSelectedPauseState(t, ctx, inspect, runID); state.State != "running" || state.RunStatus != "live" || state.Occurrences != 1 || calls() != 2 {
			t.Fatalf("%s refusal changed selected work: %+v calls=%d", control.verb, state, calls())
		}
		waitSelectedPauseDelivery(t, ctx, first.rpc, queued.EventID, "pending")
	}
	release()
	waitSelectedPauseDelivery(t, ctx, first.rpc, eventID, "delivered")
	waitSelectedPauseDelivery(t, ctx, first.rpc, queued.EventID, "delivered")
	if state := readSelectedPauseState(t, ctx, inspect, runID); state.State != "closed" || state.RunStatus != "live" || state.Occurrences != 1 || calls() != 3 {
		t.Fatalf("refused controls interrupted the call or its ordinary handoff: %+v calls=%d", state, calls())
	}
	for _, args := range controls {
		if result := runControl(args...); result.err != nil {
			t.Fatalf("%v failed after handoff: %v; %s\n%s", args[:2], result.err, result.output, first.output.String())
		}
	}
}

func proveSelectedControlRefusals(t *testing.T, inspect storetest.ReleaseProcessReadOnlyInspection, controls [][]string, runControl func(...string) releaseCommandResult) {
	t.Helper()
	want := "This fork is still finishing the work it took over from its source run. Nothing was changed. Try again later."
	for _, args := range controls {
		before := providerCrashFullRows(t, inspect)
		refusal := runControl(args...)
		exit, ok := refusal.err.(interface{ ExitCode() int })
		if !ok || exit.ExitCode() != 3 || !strings.Contains(refusal.output, want) ||
			!strings.Contains(refusal.output, "SELECTED_FORK_CONTROL_UNSUPPORTED") {
			t.Fatalf("%v did not print the exact selected refusal: %v; %s", args[:2], refusal.err, refusal.output)
		}
		after := providerCrashFullRows(t, inspect)
		for _, name := range []string{"api_idempotency", "events", "event_receipts", "agent_directive_operations"} {
			if first, present := before[name]; !present || !reflect.DeepEqual(first, after[name]) {
				t.Fatalf("%v refusal changed %s or its evidence was unavailable", args[:2], name)
			}
		}
	}
}

func readSelectedPauseState(t *testing.T, ctx context.Context, inspect storetest.ReleaseProcessReadOnlyInspection, id string) (state storetest.SelectedExecutionStorage) {
	t.Helper()
	if err := inspect.InspectSnapshot(ctx, func(scoped context.Context) (err error) {
		state, err = storetest.ReadSelectedExecutionStorage(scoped, inspect, id)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return state
}

func waitSelectedPauseDelivery(t *testing.T, ctx context.Context, rpc *releaseRPCClient, eventID, status string) {
	t.Helper()
	for {
		var event goldenEvent
		if err := rpc.call(ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			t.Fatal(err)
		}
		for _, d := range event.Deliveries {
			if d.SubscriberType == "agent" && d.Status == status && d.RetryCount == 0 {
				return
			}
			if d.SubscriberType == "agent" && d.Terminal {
				t.Fatalf("event %s: got %+v, want %s", eventID, d, status)
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("event %s did not become %s: %+v", eventID, status, event.Deliveries)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestProviderCrashStatusMatchesNextServeBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			base := filepath.Join(root, "crash-"+backend)
			resumeEntered := make(chan struct{}, 1)
			deadEntered := make(chan struct{}, 1)
			deadRetryEntered := make(chan struct{}, 1)
			toolEntered := make(chan struct{}, 1)
			providerRelease := make(chan struct{})
			retryRelease := make(chan struct{})
			toolRelease := make(chan struct{})
			unblockProvider := sync.OnceFunc(func() { close(providerRelease) })
			unblockRetry := sync.OnceFunc(func() { close(retryRelease) })
			unblockTool := sync.OnceFunc(func() { close(toolRelease) })
			defer unblockProvider()
			defer unblockRetry()
			defer unblockTool()
			var mu sync.Mutex
			calls := make(map[string]int)
			provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "crash-test-key", func(request llmapi.Request) (llmapi.Reply, error) {
				var input struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal(request.Body, &input); err != nil {
					return llmapi.Reply{}, err
				}
				mu.Lock()
				calls[input.Model]++
				call := calls[input.Model]
				mu.Unlock()
				reply := llmapi.Reply{ID: fmt.Sprintf("%s-%d", input.Model, call), Model: input.Model,
					Text: "completed", TextID: fmt.Sprintf("%s-text-%d", input.Model, call),
					InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
				switch input.Model {
				case "resume-model":
					if call == 1 {
						resumeEntered <- struct{}{}
						<-providerRelease
						return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
					}
				case "dead-model":
					if call == 1 {
						deadEntered <- struct{}{}
						<-providerRelease
						return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
					}
					if call == 2 {
						deadRetryEntered <- struct{}{}
						<-retryRelease
						return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
					}
				case "tool-model":
					if call == 1 {
						reply.Text = ""
						reply.Tools = []llmapi.ToolCall{{ID: "crash-tool", Name: "record_marker", Arguments: json.RawMessage(`{"message":"crash"}`)}}
					}
				default:
					return llmapi.Reply{}, fmt.Errorf("unexpected crash-proof model %q", input.Model)
				}
				return reply, nil
			})
			tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/marker" {
					http.Error(w, "wrong authored tool request", http.StatusBadRequest)
					return
				}
				toolEntered <- struct{}{}
				<-toolRelease
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"receipt":"crash-tool"}`)
			}))
			defer func() {
				unblockTool()
				tool.Close()
			}()
			config, env := clockReleaseConfig(t, base, backend)
			raw, err := os.ReadFile(config)
			if err != nil {
				t.Fatal(err)
			}
			var document map[string]any
			if err := yaml.Unmarshal(raw, &document); err != nil {
				t.Fatal(err)
			}
			document["workspace"] = map[string]any{"backend": "host", "allow_exec_on_host": true}
			models := map[string]any{}
			for _, name := range []string{"resume-model", "dead-model", "tool-model"} {
				models[name] = map[string]any{"openai_compatible": name}
			}
			document["llm"] = map[string]any{"backend": "openai_compatible",
				"openai_compatible": map[string]any{"base_url": provider.URL + "/v1"}, "models": models}
			raw, err = yaml.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}
			writeReleaseFile(t, config, string(raw))
			env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
			credential := runReleaseCommand(t, goldenStartupTimeout, base, env, "crash-test-key\n", binary,
				"--config", config, "secrets", "set", "OPENAI_COMPATIBLE_API_KEY", "--stdin")
			if credential.err != nil {
				t.Fatalf("configure provider: %v\n%s", credential.err, credential.output)
			}
			source := canonicalrouting.CopyRootIngressServedSessionCleanup(t)
			writeReleaseFile(t, filepath.Join(source, "hold", "agents.yaml"), `resume-agent:
  role: load_agent
  intent: prompts/load-agent.md
  model: resume-model
  subscriptions: [item.agent_hold]
  tools: []
dead-agent:
  role: load_agent
  intent: prompts/dead-agent.md
  model: dead-model
  subscriptions: [item.agent_hold]
  tools: []
tool-agent:
  role: load_agent
  intent: prompts/tool-agent.md
  model: tool-model
  subscriptions: [item.agent_hold]
  tools: [record_marker]
`)
			writeReleaseFile(t, filepath.Join(source, "hold", "prompts", "dead-agent.md"), "Retain the interrupted retry for recovery.\n")
			writeReleaseFile(t, filepath.Join(source, "hold", "prompts", "tool-agent.md"), "Invoke the authored HTTP marker.\n")
			writeReleaseFile(t, filepath.Join(source, "hold", "tools.yaml"), fmt.Sprintf(`record_marker:
  description: Record an authored HTTP marker.
  handler_type: http
  input_schema:
    type: object
    properties: {message: {type: string}}
    required: [message]
  output_schema:
    type: object
    properties: {receipt: {type: string}}
    required: [receipt]
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    body: {message: "{{input.message}}"}
`, tool.URL+"/marker"))
			token := filepath.Join(base, "api-token")
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: source,
				Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env,
				DefaultExecutionSelection: true, ShutdownGrace: 2 * time.Second, RedactValues: []string{"crash-test-key"}}
			first := startReleaseServe(t, spec)
			ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
			defer cancel()
			if err := first.waitReady(ctx); err != nil {
				t.Fatalf("holder readiness: %v\n%s", err, first.output.String())
			}
			var seed, business struct {
				RunID   string `json:"run_id"`
				EventID string `json:"event_id"`
			}
			if err := first.rpc.call(ctx, "event.publish", map[string]any{"event_name": "item.received",
				"bundle_hash": goldenServedBundleHash(t, first.rpc, "live"), "payload": map[string]any{"item_id": "crash"},
				"idempotency_key": "crash-seed"}, &seed); err != nil {
				t.Fatal(err)
			}
			for {
				var event goldenEvent
				if err := first.rpc.call(ctx, "event.get", map[string]any{"event_id": seed.EventID}, &event); err != nil {
					t.Fatal(err)
				}
				settled := false
				for _, delivery := range event.Deliveries {
					if delivery.SubscriberType == "node" {
						if delivery.Terminal && delivery.Status != "delivered" {
							t.Fatalf("seed refused: %+v", delivery)
						}
						settled = delivery.Status == "delivered"
					}
				}
				if settled {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("seed did not settle")
				case <-time.After(10 * time.Millisecond):
				}
			}
			if err := first.rpc.call(ctx, "event.publish", map[string]any{"event_name": "item.agent_hold",
				"run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"note": "crash"},
				"idempotency_key": "crash-business"}, &business); err != nil {
				t.Fatal(err)
			}
			attemptTimer := time.NewTimer(15 * time.Second)
			defer attemptTimer.Stop()
			for name, entered := range map[string]<-chan struct{}{"resume": resumeEntered, "dead-letter": deadEntered, "http-tool": toolEntered} {
				select {
				case <-entered:
				case <-attemptTimer.C:
					var event goldenEvent
					readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
					readErr := first.rpc.call(readCtx, "event.get", map[string]any{"event_id": business.EventID}, &event)
					readCancel()
					t.Fatalf("%s did not reach its admitted attempt: calls=%d event=%+v read=%v\n%s", name, len(provider.Requests()), event.Deliveries, readErr, first.output.String())
				}
			}
			if err := first.killAndWait(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			inspection, err := openProviderCrashInspection(t, backend, base, document, env)
			if err != nil {
				t.Fatal(err)
			}
			defer inspection.Close()
			beforeStatus := providerCrashFullRows(t, inspection)
			status := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
			firstCounts, countErr := providerCrashStatusCounts(status.output)
			if status.err != nil || countErr != nil || !strings.Contains(status.output, "selected-store lease is not held") ||
				!strings.Contains(status.output, "last admitted serve") || firstCounts != [3]int{2, 0, 1} {
				t.Fatalf("public post-SIGKILL recovery counts: %v\n%s", status.err, status.output)
			}
			if !reflect.DeepEqual(beforeStatus, providerCrashFullRows(t, inspection)) {
				t.Fatal("public post-SIGKILL status changed persisted rows")
			}
			repeat := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
			if repeat.err != nil || repeat.output != status.output {
				t.Fatalf("public post-SIGKILL status read changed its observation: first=%q repeat=%q err=%v", status.output, repeat.output, repeat.err)
			}
			if !reflect.DeepEqual(beforeStatus, providerCrashFullRows(t, inspection)) {
				t.Fatal("repeated post-SIGKILL status changed persisted rows")
			}
			unblockProvider()
			unblockTool()
			second := startReleaseServe(t, spec)
			select {
			case <-deadRetryEntered:
			case <-ctx.Done():
				t.Fatalf("successor did not launch the retained provider retry\n%s", second.output.String())
			}
			if err := second.waitReady(ctx); err != nil {
				t.Fatalf("successor readiness during retained retry: %v\n%s", err, second.output.String())
			}
			for {
				var recovered goldenEvent
				if err := second.rpc.call(ctx, "event.get", map[string]any{"event_id": business.EventID}, &recovered); err != nil {
					t.Fatal(err)
				}
				settled := map[string]goldenEventDelivery{}
				for _, delivery := range recovered.Deliveries {
					if delivery.SubscriberType == "agent" {
						settled[delivery.SubscriberID] = delivery
					}
				}
				resume := settled["resume-agent"]
				tool := settled["tool-agent"]
				dead := settled["dead-agent"]
				if resume.Status == "delivered" && resume.Terminal && resume.RetryCount == 1 &&
					tool.Status == "delivered" && tool.Terminal &&
					dead.Status == "in_progress" && !dead.Terminal && dead.RetryCount == 1 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("counted resume/HTTP recovery did not settle: %+v", recovered.Deliveries)
				case <-time.After(10 * time.Millisecond):
				}
			}
			recoveredClasses := providerCrashRecoveredClasses(t, providerCrashFullRows(t, inspection))
			if recoveredClasses != [2]int{firstCounts[0], firstCounts[2]} {
				t.Fatalf("successor settled different provider/HTTP recovery classes: got=%v status=%v", recoveredClasses, firstCounts)
			}
			if err := second.killAndWait(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			beforeStatus = providerCrashFullRows(t, inspection)
			status = runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
			secondCounts, countErr := providerCrashStatusCounts(status.output)
			if status.err != nil || !strings.Contains(status.output, "selected-store lease is not held") ||
				!strings.Contains(status.output, "last admitted serve") ||
				countErr != nil || secondCounts[0] != 0 || secondCounts[1] < 1 || secondCounts[2] != 0 {
				t.Fatalf("public retry-exhausted post-SIGKILL count: %v\n%s", status.err, status.output)
			}
			if !reflect.DeepEqual(beforeStatus, providerCrashFullRows(t, inspection)) {
				t.Fatal("retry-exhausted post-SIGKILL status changed persisted rows")
			}
			repeat = runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
			if repeat.err != nil || repeat.output != status.output {
				t.Fatalf("public retry-exhausted status read changed its observation: first=%q repeat=%q err=%v", status.output, repeat.output, repeat.err)
			}
			if !reflect.DeepEqual(beforeStatus, providerCrashFullRows(t, inspection)) {
				t.Fatal("repeated retry-exhausted status changed persisted rows")
			}
			unblockRetry()
			third := startReleaseServe(t, spec)
			if err := third.waitReady(ctx); err != nil {
				t.Fatalf("final successor readiness: %v\n%s", err, third.output.String())
			}
			for {
				var recovered goldenEvent
				if err := third.rpc.call(ctx, "event.get", map[string]any{"event_id": business.EventID}, &recovered); err != nil {
					t.Fatal(err)
				}
				terminal, exhausted := 0, 0
				for _, delivery := range recovered.Deliveries {
					if delivery.SubscriberType != "agent" {
						continue
					}
					if delivery.Terminal {
						terminal++
					}
					if delivery.Status == "dead_letter" &&
						(delivery.ReasonCode == "retry_exhausted" || delivery.ReasonCode == "provider_attempt_superseded_before_launch") {
						exhausted++
					}
				}
				if terminal == 3 {
					if exhausted != secondCounts[1] {
						t.Fatalf("successor settled different interrupted dead-letter count: status=%d deliveries=%+v", secondCounts[1], recovered.Deliveries)
					}
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("successor did not settle interrupted deliveries: %+v", recovered.Deliveries)
				case <-time.After(10 * time.Millisecond):
				}
			}
			mu.Lock()
			deadCalls := calls["dead-model"]
			mu.Unlock()
			if deadCalls != 2 {
				t.Fatalf("successor changed the interrupted provider retry: calls=%d", deadCalls)
			}
			if err := third.stopAndWait(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			status = runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "store", "status", "--config", config, "--store", backend)
			settledCounts, countErr := providerCrashStatusCounts(status.output)
			if status.err != nil || countErr != nil || settledCounts != [3]int{} {
				t.Fatalf("successor left counted interrupted work: %v\n%s", status.err, status.output)
			}
		})
	}
}

func providerCrashStatusCounts(output string) ([3]int, error) {
	var counts [3]int
	index := strings.Index(output, "interrupted: ")
	if index < 0 {
		return counts, fmt.Errorf("public recovery count line is absent")
	}
	_, err := fmt.Sscanf(output[index:], "interrupted: %d provider turns to resume, %d provider turns to dead-letter, %d HTTP tool calls outcome unknown", &counts[0], &counts[1], &counts[2])
	return counts, err
}

func openProviderCrashInspection(t *testing.T, backend, base string, document map[string]any, env []string) (storetest.ReleaseProcessReadOnlyInspection, error) {
	t.Helper()
	location := filepath.Join(base, "runtime.db")
	if backend == "postgres" {
		configuration, ok := document["database"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("served PostgreSQL database selection is absent")
		}
		passwordKey, _ := configuration["password_env"].(string)
		password := ""
		for _, entry := range env {
			key, value, _ := strings.Cut(entry, "=")
			if key == passwordKey {
				password = value
			}
		}
		if passwordKey == "" || password == "" {
			return nil, fmt.Errorf("served PostgreSQL inspection credential is absent")
		}
		address := net.JoinHostPort(fmt.Sprint(configuration["host"]), fmt.Sprint(configuration["port"]))
		selection := url.URL{Scheme: "postgres", User: url.UserPassword(fmt.Sprint(configuration["user"]), password),
			Host: address, Path: "/" + fmt.Sprint(configuration["name"])}
		query := selection.Query()
		query.Set("sslmode", fmt.Sprint(configuration["sslmode"]))
		selection.RawQuery = query.Encode()
		location = selection.String()
	}
	return storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
}

func retainedSessionMessages(t *testing.T, store goldenStoreSelection) []struct{ Role, Content string } {
	t.Helper()
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(store.name, store.inspectionPostgresDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer inspection.Close()
	rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["agent_sessions"])
	if err != nil || len(rows) != 1 {
		t.Fatalf("retained sessions: %d, %v", len(rows), err)
	}
	conversation, err := rows[0]["conversation"].Text()
	if err != nil {
		t.Fatal(err)
	}
	var messages []struct{ Role, Content string }
	if err := json.Unmarshal([]byte(conversation), &messages); err != nil {
		t.Fatal(err)
	}
	return messages
}

func providerCrashFullRows(t *testing.T, selected storetest.ReleaseProcessReadOnlyInspection) map[string]storetest.SelectedForkStorageTableSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var rows map[string]storetest.SelectedForkStorageTableSnapshot
	err := selected.InspectSnapshot(ctx, func(scoped context.Context) error {
		var err error
		rows, err = storetest.ReadSelectedForkApplicationStorageSnapshot(scoped, selected)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func providerCrashRecoveredClasses(t *testing.T, snapshot map[string]storetest.SelectedForkStorageTableSnapshot) [2]int {
	t.Helper()
	operations, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["runtime_external_effect_operations"])
	if err != nil {
		t.Fatal(err)
	}
	kinds := make(map[string]string, len(operations))
	for _, operation := range operations {
		id, idErr := operation["operation_id"].Text()
		kind, kindErr := operation["effect_kind"].Text()
		if idErr != nil || kindErr != nil {
			t.Fatalf("decode recovered effect operation: id=%v kind=%v", idErr, kindErr)
		}
		kinds[id] = kind
	}
	attempts, err := storetest.DecodeSelectedForkSnapshotRows(snapshot["runtime_external_effect_attempts"])
	if err != nil {
		t.Fatal(err)
	}
	var counts [2]int
	for _, attempt := range attempts {
		state, stateErr := attempt["state"].Text()
		if stateErr != nil {
			t.Fatal(stateErr)
		}
		if state != "outcome_uncertain" {
			continue
		}
		id, idErr := attempt["operation_id"].Text()
		if idErr != nil {
			t.Fatal(idErr)
		}
		switch kinds[id] {
		case "provider_turn":
			counts[0]++
		case "http_tool_target":
			counts[1]++
		}
	}
	return counts
}

func TestOrdinaryHTTPActivityStartupRecoveryBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	cutBinary := sync.OnceValue(func() string { return buildOwnedMockLifecycleBinary(t, root) })
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"kill", "global_pause", "paused_shutdown", "unpublished_result", "recovery_kill", "publication_error", "timeout_stop", "stop_call", "stop_result",
			"changed_kill", "changed_unpublished_result", "changed_paused_kill", "changed_publication_error", "removed_handler", "result_schema_changed", "replaced_activity", "unstarted",
			"moved_open_call", "moved_stored_outcome", "moved_unstarted", "moved_removed_outcome", "moved_other_node", "removed_child_and_handler"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				proveHTTPActivityStartupRecovery(t, binary, cutBinary, backend, cut, false)
			})
		}
	}
}

func TestApprovedHTTPActivityStartupRecoveryBothStores(t *testing.T) {
	binary := buildReleaseBinary(t, goldenReleaseRoot(t))
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"kill", "shutdown", "unpublished_result", "foreign_decision",
			"changed_kill", "changed_unpublished_result", "changed_paused_kill", "unstarted"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				proveHTTPActivityStartupRecovery(t, binary, nil, backend, cut, true)
			})
		}
	}
}

func proveHTTPActivityStartupRecovery(t *testing.T, binary string, cutBinary func() string, backend, cut string, approved bool) {
	t.Helper()
	combined := cut == "removed_child_and_handler"
	joined := cut == "joined_shutdown" || cut == "joined_kill" || combined
	var nativeCutBinary string
	cut, changedSource := strings.CutPrefix(cut, "changed_")
	moved := strings.HasPrefix(cut, "moved_")
	unstarted := cut == "unstarted" || cut == "moved_unstarted"
	paused := cut == "paused_shutdown" || cut == "paused_kill"
	if cut == "recovery_kill" {
		nativeCutBinary = cutBinary()
	}
	root := goldenReleaseRoot(t)
	store := goldenSQLiteStore(root)
	location := store.inspectionSQLitePath
	if backend == "postgres" {
		dsn := os.Getenv(goldenPostgresEnv)
		if dsn == "" {
			t.Fatal("PostgreSQL recovery proof requires its test DSN")
		}
		store = goldenPostgresStore(t, dsn)
		location = store.inspectionPostgresDSN
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	wantCalls := int32(1)
	if cut == "foreign_decision" || cut == "stop_result" {
		wantCalls = 2
	}
	entered, release := make(chan struct{}, wantCalls), make(chan struct{})
	replied := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		if call > wantCalls {
			t.Error("startup recovery repeated the external request")
			http.Error(w, "unexpected retry", http.StatusBadRequest)
			return
		}
		var input struct{ Message string }
		wantInput := "exact-provider-input"
		if cut == "stop_result" && call == 2 {
			wantInput = "send"
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || r.Method != "POST" || input.Message != wantInput {
			t.Errorf("unexpected provider request: %s %+v %v", r.Method, input, err)
			http.Error(w, "wrong request", http.StatusBadRequest)
			return
		}
		entered <- struct{}{}
		if cut == "timeout_stop" {
			<-r.Context().Done()
			return
		}
		if cut == "stop_result" && call == 1 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"delivered":true}`)
			return
		}
		clientDone := r.Context().Done()
		if joined {
			// The external service finishes even after its client has gone away.
			clientDone = nil
		}
		select {
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"delivered":true}`)
			if joined {
				close(replied)
			}
		case <-clientDone:
		}
	}))
	defer func() { unblock(); provider.Close() }()

	source := filepath.Join(root, "activity")
	copyReleaseTree(t, canonicalrouting.CopyPublicationActivity(t, "root", provider.URL, approved), source)
	var removeChild func()
	if combined {
		removeChild = addActivityUpgradeChild(t, source)
	}
	if cut == "timeout_stop" {
		toolsPath := filepath.Join(source, "tools.yaml")
		tools, err := os.ReadFile(toolsPath)
		if err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, toolsPath, string(tools)+"    timeout_seconds: 5\n")
	}
	nodes := filepath.Join(source, "nodes.yaml")
	events := filepath.Join(source, "events.yaml")
	original, err := os.ReadFile(nodes)
	const failureHandler = "  send.failed:\n    guard: payload.activity_id == 'send'\n"
	if err != nil || strings.Count(string(original), failureHandler) != 1 {
		t.Fatalf("failure-handler fixture changed: %v", err)
	}
	nodeSource := strings.Replace(string(original), failureHandler, failureHandler+"    emit: {event: activity.observed}\n  activity.observed: {guard: true}\n", 1)
	if cut == "stop_result" {
		const successGuard = "    guard: payload.activity_id == 'send' && payload.result.delivered == true\n"
		if strings.Count(nodeSource, successGuard) != 1 {
			t.Fatal("success-handler fixture changed")
		}
		nodeSource = strings.Replace(nodeSource, successGuard, successGuard+`    activity:
      id: handle_result
      tool: send
      input: {message: payload.activity_id}
`, 1)
	}
	declarations, err := os.ReadFile(events)
	if err != nil {
		t.Fatal(err)
	}
	const alternateHandler = "  activity.alternate: {guard: true}\n"
	const originalActivity = "  activity.requested:\n    activity:\n      id: send\n      tool: send\n      input: {message: payload.message}\n"
	if moved {
		const successHandler = "  send.succeeded:\n    guard: payload.activity_id == 'send' && payload.result.delivered == true\n"
		schemaPath := filepath.Join(source, "schema.yaml")
		schema, err := os.ReadFile(schemaPath)
		if err != nil || strings.Count(string(schema), "  - activity.requested\n") != 1 ||
			strings.Count(nodeSource, originalActivity) != 1 || strings.Count(nodeSource, successHandler) != 1 {
			t.Fatalf("moved-activity fixture changed: %v", err)
		}
		nodeSource = strings.Replace(nodeSource, originalActivity, originalActivity+alternateHandler, 1)
		nodeSource = strings.Replace(nodeSource, successHandler, successHandler+"    emit: {event: activity.observed}\n", 1)
		writeReleaseFile(t, schemaPath, strings.Replace(string(schema), "  - activity.requested\n", "  - activity.requested\n  - activity.alternate\n", 1))
		declarations = append(declarations, "activity.alternate:\n  _key: case_id\n  case_id: text\n  message: text\n"...)
	}
	writeReleaseFile(t, nodes, nodeSource)
	writeReleaseFile(t, events, string(declarations)+"activity.observed:\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/schema.yaml"), "inputs: [inbound.probe.raw]\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/events.yaml"), "health.observed:\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/nodes.yaml"), "observer:\n  inbound.probe.raw:\n    emit: {event: health.observed}\n  health.observed: {guard: true}\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/probe/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/probe/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
	config, token := filepath.Join(root, "swarm.yaml"), filepath.Join(root, "api-token")
	writeReleaseFile(t, config, goldenRuntimeConfig(store))
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	env := append(goldenProcessEnv(t, root, store.passwordEnv, 0), "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
	const signature = "3189-local-synthetic-ingress"
	setSecret := runReleaseCommand(t, 12*time.Second, root, env, signature+"\n", binary, "--config", config, "secrets", "set", "probe.webhook_signing_secret", "--stdin")
	if setSecret.err != nil {
		t.Fatalf("configure synthetic ingress: %v", setSecret.err)
	}
	options := releaseProcessSpec{
		BinaryPath: binary, WorkingDir: root, ConfigPath: config, Source: source,
		Store: backend, Env: env, DefaultExecutionSelection: true,
		TokenFile: token, Token: goldenAPIToken, ShutdownGrace: 2 * time.Second,
		Verbose: cut == "unpublished_result" || cut == "result_schema_changed" || cut == "moved_stored_outcome",
	}
	var moveVerification releaseCommandResult
	moveActivity := func() {
		movedActivity := strings.Replace(originalActivity, "activity.requested:", "activity.alternate:", 1)
		if cut == "moved_other_node" {
			movedActivity = "alternate_producer:\n" + movedActivity
		}
		candidate := strings.Replace(nodeSource, originalActivity+alternateHandler, "  activity.requested: {guard: true}\n"+movedActivity, 1)
		if cut == "moved_removed_outcome" {
			candidate = strings.Replace(candidate, failureHandler+"    emit: {event: activity.observed}\n", "", 1)
		}
		writeReleaseFile(t, nodes, candidate)
		changedSource = true
	}
	verifyMove := func() {
		if portable := verifyActivityUpgrade(t, options, "--portable"); portable.err != nil {
			t.Fatalf("moved activity was not independently valid: %v\n%s", portable.err, portable.output)
		}
		moveVerification = verifyActivityUpgrade(t, options)
	}
	start := func() *releaseServeProcess {
		t.Helper()
		p := startReleaseServe(t, options)
		ready, done := context.WithTimeout(ctx, goldenStartupTimeout)
		defer done()
		err := p.waitReady(ready)
		if moveVerification.err != nil {
			t.Fatalf("moved activity must pass store-aware Verify and start: Verify=%v\n%s\nServe=%v\n%s",
				moveVerification.err, moveVerification.output, err, p.output.String())
		}
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := start()
	options.Verbose = false
	hash := goldenServedBundleHash(t, p.rpc, "live")
	run := waitForFullLifecycleStandingRun(t, p.rpc, hash, "").RunID
	sibling := waitForFullLifecycleStandingRun(t, p.rpc, hash, "", "healthy").RunID
	publish := func(p *releaseServeProcess, run, name, key string, payload map[string]string) string {
		t.Helper()
		var result struct {
			RunID   string `json:"run_id"`
			EventID string `json:"event_id"`
		}
		if err := p.rpc.call(ctx, "event.publish", map[string]any{
			"run_id": run, "event_name": name, "bundle_hash": hash, "idempotency_key": key, "payload": payload,
		}, &result); err != nil || result.RunID != run || result.EventID == "" {
			t.Fatalf("publish %s: %+v %v", name, result, err)
		}
		return result.EventID
	}
	eventsOf := func(p *releaseServeProcess, run, name string) []fullLifecycleEvent {
		t.Helper()
		all, err := listFullLifecycleEvents(ctx, p.rpc, run)
		if err != nil {
			select {
			case <-p.exited:
				t.Fatalf("event.list(%s) after readiness, process exited: %v; %v\n%s", name, p.waitError(), err, p.output.String())
			default:
				t.Fatalf("event.list(%s) after readiness, process not joined: %v\n%s", name, err, p.output.String())
			}
		}
		matches := []fullLifecycleEvent{}
		for _, event := range all {
			if event.EventName == name {
				matches = append(matches, event)
			}
		}
		return matches
	}
	await := func(label string, check func() (bool, error)) {
		t.Helper()
		deadline, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		if err := pollReleaseCondition(deadline, 20*time.Millisecond, check); err != nil {
			t.Fatalf("%s: %v\n%s", label, err, p.output.String())
		}
	}
	var handledID string
	assertMovedOutcome := func(p *releaseServeProcess, result fullLifecycleEvent, parent string) {
		await("moved activity's original outcome was handled once", func() (bool, error) {
			seen := eventsOf(p, run, "activity.observed")
			if len(seen) == 0 {
				return false, nil
			}
			if len(seen) != 1 || result.SourceEventID != parent || seen[0].SourceEventID != result.EventID ||
				(handledID != "" && seen[0].EventID != handledID) || calls.Load() != 1 {
				return false, fmt.Errorf("moved activity lost exact once-only handling: result=%+v markers=%+v calls=%d", result, seen, calls.Load())
			}
			handledID = seen[0].EventID
			return true, nil
		})
	}
	control := func(p *releaseServeProcess, action string) {
		t.Helper()
		if err := p.rpc.call(ctx, "run."+action, map[string]any{"run_id": run, "idempotency_key": action + "-3189"}, new(map[string]any)); err != nil {
			t.Fatalf("run.%s: %v", action, err)
		}
	}
	var approvedCardID string
	if unstarted {
		if err := storetest.SetServedActivityStartFault(ctx, backend, location, run, true); err != nil {
			t.Fatal(err)
		}
	}
	startCall := func(key string) string {
		t.Helper()
		parent := publish(p, run, "activity.requested", "activity-"+key, map[string]string{"case_id": key, "message": "exact-provider-input"})
		var cardID string
		if approved {
			card := waitForFullLifecycleCard(t, p.rpc, run, "approve_send")
			cardID = card.CardID
			done := make(chan error, 1)
			go func() {
				done <- p.rpc.call(ctx, "mailbox.decide", map[string]any{
					"card_id": card.CardID, "verdict": "approve", "fields": map[string]any{},
					"observed_content_hash": card.CardContentHash, "idempotency_key": "approve-" + key,
				}, new(map[string]any))
			}()
			t.Cleanup(func() { <-done })
		}
		if unstarted {
			await("durable request before its first attempt", func() (bool, error) {
				return len(eventsOf(p, run, "platform.activity_requested")) == 1, nil
			})
		} else {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the actual provider did not enter")
			}
		}
		if approved {
			for _, event := range eventsOf(p, run, "mailbox.card_decided") {
				if event.Payload["card_id"] == cardID {
					if key == "alpha" {
						approvedCardID = cardID
					}
					return event.EventID
				}
			}
			t.Fatal("held request has no exact stored decision")
		}
		return parent
	}
	parent := startCall("alpha")
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := inspection.Close(); err != nil {
			t.Error(err)
		}
	}()
	if cut == "stop_call" || cut == "stop_result" {
		heldEvent := parent
		if cut == "stop_result" {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the result handler did not reach its held service call")
			}
			results := eventsOf(p, run, "send.succeeded")
			if len(results) != 1 || results[0].SourceEventID == "" {
				t.Fatalf("no unique result to handle: %+v", results)
			}
			heldEvent = results[0].EventID
		}
		activityRequests := eventsOf(p, run, "platform.activity_requested")
		if len(activityRequests) != int(wantCalls) {
			t.Fatalf("held service call not bound to its exact event: %+v", activityRequests)
		}
		requestIDs := map[string]string{}
		for _, request := range activityRequests {
			requestIDs[request.SourceEventID] = request.EventID
		}
		if requestIDs[parent] == "" || requestIDs[heldEvent] == "" {
			t.Fatalf("missing original or held request: %+v", activityRequests)
		}
		readHeld := bindActivityRecoverySnapshot(inspection, requestIDs[heldEvent], storetest.ReadServedActivityAttempt)
		readCut := func() (json.RawMessage, []fullLifecycleEvent) {
			t.Helper()
			var snapshot json.RawMessage
			if err := p.rpc.call(ctx, "run.get", map[string]any{"run_id": run}, &snapshot); err != nil {
				t.Fatal(err)
			}
			events, err := listFullLifecycleEvents(ctx, p.rpc, run)
			if err != nil {
				t.Fatal(err)
			}
			return snapshot, events
		}
		control(p, "pause")
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
		before, beforeEvents := readCut()
		pending, found, err := readHeld(ctx)
		if err != nil || !found || pending.Status != "started" || pending.ResultEventID != "" || pending.ExecutionBinding.IsZero() {
			t.Fatalf("exact activity not held at stop cut: %+v, found=%v err=%v", pending, found, err)
		}
		stopParams := map[string]any{"run_id": run, "idempotency_key": "stop-held-3196"}
		if err := p.rpc.call(ctx, "run.stop", stopParams, new(map[string]any)); !isPausedStepStillWorking(err, run) {
			t.Fatalf("held event %s: want retryable RUN_STEP_STILL_WORKING, got %v", heldEvent, err)
		}
		stopCLI := func(timeout time.Duration, args ...string) releaseCommandResult {
			t.Helper()
			command := append([]string{"control", "stop"}, args...)
			command = append(command, "--config", config, "--api-server", p.apiBase, "--api-token-file", token)
			return runReleaseCommand(t, timeout, root, env, "", binary, command...)
		}
		wantText := fmt.Sprintf("Run %s is still working on a step, so it was not stopped. Nothing was changed. Try again shortly. If the step waits for an outside service, it can take until the service answers or the call times out.\nThe run stays paused.\n", run)
		assertCLIRefusal := func(result releaseCommandResult) {
			t.Helper()
			var exit *exec.ExitError
			if !errors.As(result.err, &exit) || exit.ExitCode() != 3 || !strings.HasSuffix(result.output, wantText) {
				t.Fatalf("held step CLI = %q, err=%v; want exit 3 and %q", result.output, result.err, wantText)
			}
		}
		single := stopCLI(12*time.Second, run, "--idempotency-key", "stop-held-3196")
		assertCLIRefusal(single)
		if single.output != wantText {
			t.Fatalf("single stop output = %q, want %q", single.output, wantText)
		}
		if cut == "stop_result" {
			if err := p.rpc.call(ctx, "run.pause", map[string]any{"run_id": sibling}, new(map[string]any)); err != nil {
				t.Fatal(err)
			}
			bulk := stopCLI(12*time.Second, "--all", "--yes")
			assertCLIRefusal(bulk)
			waitForFullLifecycleRunStatus(t, p.rpc, sibling, "cancelled")
		}
		after, afterEvents := readCut()
		stillHeld, found, err := readHeld(ctx)
		if err != nil || !found || string(before) != string(after) || !reflect.DeepEqual(beforeEvents, afterEvents) ||
			!reflect.DeepEqual(pending, stillHeld) || calls.Load() != wantCalls {
			t.Fatalf("stop refusal changed the held run or its events: before=%s after=%s events before=%+v after=%+v calls=%d", before, after, beforeEvents, afterEvents, calls.Load())
		}
		unblock()
		await("held step published its original result", func() (bool, error) {
			attempt, found, err := readHeld(ctx)
			if err != nil || !found || attempt.Status == "started" {
				return false, err
			}
			if attempt.Status != "succeeded" || attempt.ResultEventID == "" || attempt.ExecutionBinding != pending.ExecutionBinding {
				return false, fmt.Errorf("held step settled unexpectedly: %+v", attempt)
			}
			events, err := listFullLifecycleEvents(ctx, p.rpc, run)
			for _, event := range events {
				if event.EventID == attempt.ResultEventID {
					return true, nil
				}
			}
			return false, err
		})
		// Result publication can precede release of the foreground claim.
		stopCtx, cancelStop := context.WithTimeout(ctx, 10*time.Second)
		defer cancelStop()
		stopDeadline, _ := stopCtx.Deadline()
		stops := 0
		stopErr := pollReleaseCondition(stopCtx, 100*time.Millisecond, func() (bool, error) {
			if err := stopCtx.Err(); err != nil {
				return false, err
			}
			stops++
			stopped := stopCLI(time.Until(stopDeadline), run, "--idempotency-key", "stop-held-3196")
			if stopped.err == nil && strings.Contains(stopped.output, "control stop ok: scope=run run_id="+run) {
				return true, nil
			}
			var exit *exec.ExitError
			if errors.As(stopped.err, &exit) && exit.ExitCode() == 3 && stopped.output == wantText {
				return false, nil
			}
			return false, fmt.Errorf("stop result: %v %q", stopped.err, stopped.output)
		})
		if stopErr != nil {
			t.Fatalf("same stop after the step finished (%d requests): %v", stops, stopErr)
		}
		t.Logf("Same-key stop accepted on request %d (%d RUN_STEP_STILL_WORKING refusals)", stops, stops-1)
		waitForFullLifecycleRunStatus(t, p.rpc, run, "cancelled")
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		return
	}
	requests := eventsOf(p, run, "platform.activity_requested")
	if len(requests) != 1 || requests[0].SourceEventID != parent {
		t.Fatalf("writer did not save the exact request parent: %+v", requests)
	}
	request := requests[0]
	if approved {
		if version, ok := request.Payload["workflow_version"].(string); request.Payload["bundle_hash"] != hash || !ok || version == "" {
			t.Fatalf("approved request lost its two original pins: %+v", request)
		}
	} else if request.Payload["bundle_hash"] != nil || request.Payload["workflow_version"] != nil {
		t.Fatalf("ordinary request unexpectedly gained source pins: %+v", request)
	}
	var foreignParent string
	if cut == "foreign_decision" {
		foreignParent = startCall("beta")
		if foreignParent == parent || len(eventsOf(p, run, "platform.activity_requested")) != 2 {
			t.Fatal("foreign decision must have released its own different activity")
		}
	}
	readAttempt := bindActivityRecoverySnapshot(inspection, request.EventID, storetest.ReadServedActivityAttempt)
	started, found, err := readAttempt(ctx)
	if unstarted {
		if err != nil || found || calls.Load() != 0 {
			t.Fatalf("unstarted request acquired an attempt or called the provider: found=%t err=%v calls=%d", found, err, calls.Load())
		}
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		if err := storetest.SetServedActivityStartFault(ctx, backend, location, run, false); err != nil {
			t.Fatal(err)
		}
		readme := filepath.Join(source, "README.md")
		if moved {
			moveActivity()
			verifyMove()
		} else if approved {
			writeReleaseFile(t, readme, "Unrelated change after approval.\n")
			proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, started, readAttempt, false, approvedCardID, "restore the old files")
			if err := os.Remove(readme); err != nil {
				t.Fatal(err)
			}
		} else {
			restore := replaceActivityUpgradeFixture(t, source)
			proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, started, readAttempt, false, "send.failed", "send.succeeded")
			restore()
			proveStrandedActivityOutcomeRefusesUpgrade(t, ctx, options, inspection, run, hash, started, readAttempt, "removed_handler", false)
			writeReleaseFile(t, readme, "Unrelated change before the first call.\n")
		}
		if calls.Load() != 0 {
			t.Fatalf("refused upgrade started the held call %d times", calls.Load())
		}
		unblock()
		p = start()
		await("one newly admitted result", func() (bool, error) {
			return calls.Load() == 1 && len(eventsOf(p, run, "send.succeeded")) == 1, nil
		})
		if moved {
			current := goldenServedBundleHash(t, p.rpc, "live")
			if current == hash {
				t.Fatal("moved unstarted activity did not run under the changed source")
			}
			waitForFullLifecycleStandingRun(t, p.rpc, current, run)
			result := eventsOf(p, run, "send.succeeded")[0]
			journal, found, err := readAttempt(ctx)
			if err != nil || !found || journal.Status != "succeeded" || journal.ResultEventID != result.EventID ||
				journal.CompletedAt == nil || !journal.CompletedAt.Equal(result.CreatedAt) || !reflect.DeepEqual(journal.ResultPayload, result.Payload) {
				t.Fatalf("moved request did not publish its exact first attempt: found=%t err=%v", found, err)
			}
			assertMovedOutcome(p, result, parent)
		}
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		return
	}
	if err != nil || !found || started.Status != "started" || started.ExecutionBinding.IsZero() || started.ResultEventID != "" || calls.Load() != wantCalls {
		t.Fatalf("original journal not at its open cut: %+v found=%t err=%v", started, found, err)
	}
	if combined {
		await("the added child handled the original input", func() (bool, error) {
			for _, event := range eventsOf(p, run, "activity.requested") {
				if event.EventID == parent {
					return slices.ContainsFunc(event.Deliveries, func(d fullLifecycleEventDelivery) bool {
						return d.Target.FlowID == "extra" && d.Status == "delivered"
					}), nil
				}
			}
			return false, nil
		})
		removeChild()
		_, restore := strandActivityOutcomeFixture(t, source, "removed_handler")
		defer restore()
		wants := []string{"`extra` can't be taken out: run " + run, "Put it back at extra/schema.yaml", "send.failed: outcome handler removed"}
		report := verifyActivityUpgrade(t, options)
		requireActivityUpgradeRefusal(t, run, report.err, report.output, wants...)
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, started, readAttempt, true, wants...)
		if calls.Load() != 1 {
			t.Fatal("refused source move issued another outside call")
		}
		return
	}
	if cut == "removed_handler" {
		func() {
			_, restore := strandActivityOutcomeFixture(t, source, cut)
			defer restore()
			report := verifyActivityUpgrade(t, options)
			requireActivityUpgradeRefusal(t, run, report.err, report.output, "possible outcomes: send.succeeded and send.failed")
			stillOpen, found, err := readAttempt(ctx)
			if err != nil || !found || !reflect.DeepEqual(stillOpen, started) || calls.Load() != 1 {
				t.Fatalf("Verify did not observe the unchanged open attempt: found=%t err=%v calls=%d", found, err, calls.Load())
			}
		}()
	}
	if cut == "unpublished_result" && started.ReplyContextID != "" {
		t.Fatalf("ordinary no-answer control unexpectedly owes a reply: %+v", started)
	}
	prior := started
	resultName := "send.failed"
	if joined {
		select {
		case <-p.exited:
			t.Fatalf("serve exited before the held-activity cut: %v", p.waitError())
		default:
		}
	}
	switch cut {
	case "global_pause":
		pausedControl(t, options, p, "control", "pause", "--all")
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	case "joined_shutdown":
		stopHeldActivityProcess(t, p)
	case "paused_shutdown":
		control(p, "pause")
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
		stopHeldActivityProcess(t, p)
		if strings.Contains(p.output.String(), "Swarm stopped because of an internal failure") {
			t.Fatalf("ordinary stop reported an internal failure:\n%s", p.output.String())
		}
	case "paused_kill":
		control(p, "pause")
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	case "shutdown":
		stopHeldActivityProcess(t, p)
	case "timeout_stop":
		await("unanswered HTTP call settled as unknown", func() (bool, error) {
			attempt, found, err := readAttempt(ctx)
			if err != nil || !found || attempt.Status == "started" {
				return false, err
			}
			if attempt.Status != "uncertain" || attempt.Failure == nil || attempt.Failure.Detail.Code != "activity_provider_outcome_uncertain" ||
				attempt.CompletedAt == nil || attempt.ResultEventID == "" {
				return false, fmt.Errorf("unexpected timeout settlement: %+v", attempt)
			}
			seen := eventsOf(p, run, "activity.observed")
			return len(seen) == 1 && seen[0].SourceEventID == attempt.ResultEventID, nil
		})
		control(p, "pause")
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
		// The first Stop can refuse while the publication claim is still held
		// after settlement (#3189, comment 8014124501). Only retry that refusal.
		stopCtx, stopDeadline := context.WithTimeout(ctx, 20*time.Second)
		stops := 0
		stopErr := pollReleaseCondition(stopCtx, 100*time.Millisecond, func() (bool, error) {
			stops++
			params := map[string]any{"run_id": run, "idempotency_key": fmt.Sprintf("stop-3189-%d", stops)}
			err := p.rpc.call(stopCtx, "run.stop", params, new(map[string]any))
			if isPausedStepStillWorking(err, run) {
				return false, nil
			}
			return err == nil, err
		})
		stopDeadline()
		if stopErr != nil {
			t.Fatalf("stop after %d requests: %v", stops, stopErr)
		}
		t.Logf("Stop accepted on request %d (%d RUN_STEP_STILL_WORKING refusals)", stops, stops-1)
		waitForFullLifecycleRunStatus(t, p.rpc, run, "cancelled")
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		p = start()
		waitForFullLifecycleRunStatus(t, p.rpc, run, "cancelled")
		health := postActivityRecoverySibling(t, ctx, p.apiBase, sibling, signature, 1)
		await("healthy flow handled a message after restart", func() (bool, error) {
			seen := eventsOf(p, sibling, "healthy/health.observed")
			return len(seen) == 1 && seen[0].SourceEventID == health, nil
		})
		if calls.Load() != 1 {
			t.Fatalf("restart repeated the stopped run's activity: calls=%d", calls.Load())
		}
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		return
	case "unpublished_result", "result_schema_changed", "moved_stored_outcome":
		resultName = "send.succeeded"
		removeFault := blockActivityResultPublication(t, ctx, backend, location, run, true)
		unblock()
		await("committed success while publication is fenced by the fixture", func() (bool, error) {
			var found bool
			var err error
			prior, found, err = readAttempt(ctx)
			return err == nil && found && prior.Status == "succeeded", err
		})
		if prior.CompletedAt == nil || prior.ResultEventID == "" || prior.ResultEventType != resultName {
			t.Fatalf("original result was not an acknowledged unpublished success: %+v", prior)
		}
		joinUnpublishedActivityWriter(t, p, backend)
		requireServedResultAbsent(t, inspection, run, prior.ResultEventID, resultName)
		removeFault()
	default:
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if cut == "joined_kill" {
		status, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("serve did not end by SIGKILL: %v", p.waitError())
		}
	}
	afterShutdown, found, err := readAttempt(ctx)
	if err != nil || !found || !reflect.DeepEqual(prior, afterShutdown) || calls.Load() != wantCalls {
		t.Fatalf("shutdown changed the intended recovery cut: %+v found=%t err=%v", afterShutdown, found, err)
	}
	t.Logf("original writer cut: request=%s case=%s status=%s calls=%d", request.EventID, cut, prior.Status, calls.Load())
	unblock()
	if joined {
		select {
		case <-replied:
		case <-ctx.Done():
			t.Fatal("local service did not finish its late reply")
		}
	}

	if cut == "foreign_decision" {
		if err := storetest.ReplaceServedActivityFixtureDecision(ctx, backend, location, run, request.EventID, parent, foreignParent); err != nil {
			t.Fatalf("replace one fixture parent: %v", err)
		}
		failed := startReleaseServe(t, options)
		err := failed.waitReady(ctx)
		if err == nil || !strings.Contains(err.Error(), "activity recovery request differs from canonical construction") || calls.Load() != wantCalls {
			t.Fatalf("a different approval did not refuse startup without another call: %v calls=%d", err, calls.Load())
		}
		unchanged, found, err := readAttempt(ctx)
		if err != nil || !found || !reflect.DeepEqual(unchanged, started) {
			t.Fatalf("foreign approval altered the original attempt: %+v %v", unchanged, err)
		}
		return
	}
	if cut == "recovery_kill" {
		cutOptions := options
		cutOptions.InternalMockLifecycleBinary = nativeCutBinary
		wire, err := json.Marshal(map[string]string{
			"Backend": backend, "ConfigPath": config, "SQLitePath": store.inspectionSQLitePath, "RequestID": request.EventID,
		})
		if err != nil {
			t.Fatal(err)
		}
		cutOptions.Env = append(append([]string(nil), env...), "SWARM_TEST_INTERNAL_ACTIVITY_RECOVERY_CUT="+string(wire))
		interrupted := startReleaseServe(t, cutOptions)
		await("native recovery acknowledged the unknown result before the second kill", func() (bool, error) {
			select {
			case <-interrupted.exited:
				return false, fmt.Errorf("cut child exited: %v\n%s", interrupted.waitError(), interrupted.output.String())
			default:
				return strings.Contains(interrupted.output.String(), "recovery journal committed "+request.EventID), nil
			}
		})
		if err := interrupted.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	var intermediateHash string
	if cut == "publication_error" {
		if changedSource {
			writeReleaseFile(t, filepath.Join(source, "README.md"), "First unrelated source edit before recovery.\n")
		}
		removeFault := blockActivityResultPublication(t, ctx, backend, location, run, false)
		failed := startReleaseServe(t, options)
		ready, done := context.WithTimeout(ctx, goldenStartupTimeout)
		err := failed.waitReady(ready)
		done()
		if err == nil || !strings.Contains(err.Error(), "activity startup recovery") ||
			!strings.Contains(err.Error(), "publish recovered activity send in run "+run) {
			t.Fatalf("publication failure did not prevent readiness with its run and activity: %v", err)
		}
		select {
		case <-failed.exited:
		default:
			t.Fatal("publication refusal did not end startup")
		}
		if changedSource {
			intermediateHash = activityRecoveryStoredBundle(t, inspection, run)
			if intermediateHash == hash {
				t.Fatal("interrupted startup did not commit the first source change")
			}
		}
		removeFault()
	}
	if cut == "recovery_kill" || cut == "publication_error" {
		prior, found, err = readAttempt(ctx)
		if err != nil || !found || prior.Status != "uncertain" || prior.CompletedAt == nil || prior.ResultEventID == "" {
			t.Fatalf("interrupted startup must retain the exact unknown result: %+v %v", prior, err)
		}
		rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["events"])
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			id, err := row["event_id"].Text()
			if err != nil || id == prior.ResultEventID {
				t.Fatalf("interrupted startup must have no publication of the result: %s %v", id, err)
			}
		}
	}

	if changedSource {
		writeReleaseFile(t, filepath.Join(source, "README.md"), "Unrelated source edit after the exact activity cut.\n")
	}
	if moved {
		moveActivity()
		if cut == "moved_removed_outcome" {
			proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, prior, readAttempt, true, "send.failed: outcome handler removed")
			return
		}
		if cut == "moved_other_node" {
			proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, prior, readAttempt, true, "activity no longer stands under activity.requested on node producer")
			return
		}
		verifyMove()
	}
	if cut == "removed_handler" || cut == "result_schema_changed" || cut == "replaced_activity" {
		proveStrandedActivityOutcomeRefusesUpgrade(t, ctx, options, inspection, run, hash, prior, readAttempt, cut, true)
	}
	var recovered fullLifecycleEvent
	if cut == "global_pause" {
		p = start()
		pausedControl(t, options, p, "control", "continue", "--all")
		if actual, found, err := readAttempt(ctx); err != nil || !found || !reflect.DeepEqual(actual, started) ||
			len(eventsOf(p, run, resultName)) != 0 || calls.Load() != 1 {
			t.Fatalf("held startup recovered the activity early: %+v found=%t err=%v calls=%d", actual, found, err, calls.Load())
		}
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	restarts := 2
	if joined {
		restarts = 1
	}
	for restart := 1; restart <= restarts; restart++ {
		p = start()
		if changedSource {
			current := goldenServedBundleHash(t, p.rpc, "live")
			if current == hash || current == intermediateHash {
				t.Fatal("restart did not load the latest changed source")
			}
			waitForFullLifecycleStandingRun(t, p.rpc, current, run)
		}
		if paused && restart == 1 {
			waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
			if seen := eventsOf(p, run, "activity.observed"); len(seen) != 0 {
				t.Fatalf("paused flow handled its result before Continue: %+v", seen)
			}
		}
		result := eventsOf(p, run, resultName)
		retained, found, err := readAttempt(ctx)
		if len(result) != 1 || err != nil || !found || retained.CompletedAt == nil || retained.ResultEventID != result[0].EventID ||
			!retained.CompletedAt.Equal(result[0].CreatedAt) || !reflect.DeepEqual(retained.ResultPayload, result[0].Payload) ||
			retained.ExecutionBinding != started.ExecutionBinding || retained.StartedAt != started.StartedAt || calls.Load() != wantCalls {
			t.Fatalf("restart %d did not publish the exact journal result: %+v journal=%+v found=%t err=%v calls=%d", restart, result, retained, found, err, calls.Load())
		}
		if approved {
			if decisions := eventsOf(p, run, "mailbox.card_decided"); result[0].SourceEventID != parent || len(decisions) != 1 || decisions[0].EventID != parent {
				t.Fatalf("recovered result did not retain its single approved decision: %+v", result[0])
			}
			assertFullLifecycleCardDecided(t, p.rpc, approvedCardID)
			var pending struct {
				Items []fullLifecycleCardProjection `json:"items"`
			}
			if err := p.rpc.call(ctx, "mailbox.list", map[string]any{"run_id": run, "status": "pending", "limit": 25}, &pending); err != nil || len(pending.Items) != 0 {
				t.Fatalf("recovery asked for another decision: %+v %v", pending, err)
			}
		}
		if prior.Status != "started" {
			if !reflect.DeepEqual(retained, prior) {
				t.Fatalf("recovery rewrote original terminal evidence: %+v", retained)
			}
		}
		if cut == "unpublished_result" {
			await("published result has one pipeline receipt", func() (bool, error) {
				var count int
				err := inspection.InspectSnapshot(ctx, func(scoped context.Context) (err error) {
					count, err = storetest.CountPipelineEventReceiptStorage(scoped, inspection, retained.ResultEventID)
					return err
				})
				if count > 1 {
					return false, fmt.Errorf("result %s has %d receipts", retained.ResultEventID, count)
				}
				return count == 1, err
			})
		}
		if resultName == "send.failed" && (retained.Status != "uncertain" || retained.Failure == nil || retained.Failure.Detail.Code != "activity_provider_outcome_uncertain") {
			t.Fatalf("held request lost typed uncertainty: %+v", retained)
		}
		if restart == 1 {
			recovered = result[0]
		} else if result[0].EventID != recovered.EventID || !result[0].CreatedAt.Equal(recovered.CreatedAt) || !reflect.DeepEqual(result[0].Payload, recovered.Payload) {
			t.Fatal("second restart rewrote the recovered event")
		}
		health := postActivityRecoverySibling(t, ctx, p.apiBase, sibling, signature, restart)
		await("other flow handled new work after restart", func() (bool, error) {
			for _, event := range eventsOf(p, sibling, "healthy/health.observed") {
				if event.SourceEventID == health {
					return true, nil
				}
			}
			return false, nil
		})
		if cut == "removed_handler" && restart == 1 {
			await("outcome handled before removing its handler", func() (bool, error) {
				seen := eventsOf(p, run, "activity.observed")
				return len(seen) == 1 && seen[0].SourceEventID == recovered.EventID, nil
			})
		}
		if moved {
			assertMovedOutcome(p, recovered, parent)
		}
		if cut == "paused_kill" {
			if restart == 1 {
				if len(eventsOf(p, run, "activity.observed")) != 0 {
					t.Fatal("paused flow processed the result while the sibling progressed")
				}
				control(p, "continue")
			}
			await("Continue delivered the recovered outcome once", func() (bool, error) {
				seen := eventsOf(p, run, "activity.observed")
				return len(seen) == 1 && seen[0].SourceEventID == recovered.EventID, nil
			})
		}
		if cut == "paused_shutdown" {
			if restart == 1 {
				if len(eventsOf(p, run, "activity.observed")) != 0 {
					t.Fatal("paused flow processed the result while the sibling progressed")
				}
				control(p, "continue")
			}
		}
		if cut == "paused_shutdown" || joined {
			await("activity flow handled the recovered outcome once", func() (bool, error) {
				seen := eventsOf(p, run, "activity.observed")
				return len(seen) == 1 && seen[0].SourceEventID == recovered.EventID, nil
			})
		}
		if joined && (len(eventsOf(p, run, resultName)) != 1 || len(eventsOf(p, run, "send.succeeded")) != 0 || calls.Load() != 1) {
			t.Fatal("late reply changed the sole uncertain outcome or repeated the HTTP request")
		}
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		if cut == "removed_handler" && restart == 1 {
			_, restore := strandActivityOutcomeFixture(t, source, cut)
			t.Cleanup(restore)
			changedSource = true
		}
	}
}

func isPausedStepStillWorking(err error, runID string) bool {
	var refusal *releaseRPCRejection
	return errors.As(err, &refusal) && refusal.code >= -32099 && refusal.code <= -32000 &&
		refusal.appCode == "RUN_STEP_STILL_WORKING" &&
		refusal.retryable && refusal.runID == runID && refusal.currentStatus == "paused"
}

func proveStrandedActivityOutcomeRefusesUpgrade[T any](t *testing.T, ctx context.Context, options releaseProcessSpec, inspection storetest.ReleaseProcessReadOnlyInspection, run, hash string, prior T, readAttempt func(context.Context) (T, bool, error), cut string, wantAttempt bool) {
	t.Helper()
	if cut == "replaced_activity" {
		defer replaceActivityUpgradeFixture(t, options.Source)()
		proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, prior, readAttempt, true, "send.failed")
		return
	}
	result, restore := strandActivityOutcomeFixture(t, options.Source, cut)
	defer restore()
	if !wantAttempt {
		proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, prior, readAttempt, false, result, "outcome handler removed")
		return
	}
	proveActivityUpgradeRefusal(t, ctx, options, inspection, run, hash, prior, readAttempt, true, result)
}

func addActivityUpgradeChild(t *testing.T, source string) func() {
	t.Helper()
	schema := filepath.Join(source, "schema.yaml")
	old, err := os.ReadFile(schema)
	if err != nil {
		t.Fatal(err)
	}
	child := filepath.Join(source, "extra")
	writeReleaseFile(t, filepath.Join(child, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(child, "schema.yaml"), "stages: {waiting: {}}\ninputs: [activity.requested]\n")
	writeReleaseFile(t, filepath.Join(child, "nodes.yaml"), "observer:\n  activity.requested: {guard: true}\n")
	writeReleaseFile(t, schema, strings.Replace(string(old), "connect:\n", "connect:\n  - {event: activity.requested, from: ., to: extra}\n", 1))
	return func() {
		t.Helper()
		if err := os.Rename(child, filepath.Join(filepath.Dir(source), "retained-extra")); err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, schema, string(old))
	}
}

func strandActivityOutcomeFixture(t *testing.T, source, cut string) (string, func()) {
	t.Helper()
	file, from, to, result := "nodes.yaml", "  send.failed:\n    guard: payload.activity_id == 'send'\n    emit: {event: activity.observed}\n  activity.observed: {guard: true}\n", "", "send.failed"
	if cut == "result_schema_changed" {
		file, from, to, result = "tools.yaml", "properties: {delivered: {type: boolean}}", "properties: {delivered: {type: boolean}, receipt: {type: string}}", "send.succeeded"
	}
	path := filepath.Join(source, file)
	old, err := os.ReadFile(path)
	if err != nil || strings.Count(string(old), from) != 1 {
		t.Fatalf("cannot edit exact activity fixture: %v", err)
	}
	writeReleaseFile(t, path, strings.Replace(string(old), from, to, 1))
	restore := func() { writeReleaseFile(t, path, string(old)) }
	if cut != "removed_handler" {
		return result, restore
	}
	eventPath := filepath.Join(source, "events.yaml")
	events, err := os.ReadFile(eventPath)
	withoutMarker, found := strings.CutSuffix(string(events), "activity.observed:\n")
	if err != nil || !found {
		t.Fatalf("cannot remove the exact observer marker declaration: %v", err)
	}
	writeReleaseFile(t, eventPath, withoutMarker)
	return result, func() {
		restore()
		writeReleaseFile(t, eventPath, string(events))
	}
}

func replaceActivityUpgradeFixture(t *testing.T, source string) func() {
	t.Helper()
	var restore []func()
	for _, file := range []string{"nodes.yaml", "schema.yaml", "sink/nodes.yaml", "sink/schema.yaml"} {
		path := filepath.Join(source, file)
		old, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		rewrite := strings.NewReplacer("id: send\n", "id: replacement\n", "'send'", "'replacement'", "  send.", "  replacement.", "event: send.", "event: replacement.", "- send.", "- replacement.")
		writeReleaseFile(t, path, rewrite.Replace(string(old)))
		restore = append(restore, func() { writeReleaseFile(t, path, string(old)) })
	}
	return func() {
		for _, reset := range restore {
			reset()
		}
	}
}

func proveActivityUpgradeRefusal[T any](t *testing.T, ctx context.Context, options releaseProcessSpec, inspection storetest.ReleaseProcessReadOnlyInspection, run, hash string, prior T, readAttempt func(context.Context) (T, bool, error), wantAttempt bool, want ...string) {
	t.Helper()
	if portable := verifyActivityUpgrade(t, options, "--portable"); portable.err != nil {
		t.Fatalf("candidate is not independently valid: %v\n%s", portable.err, portable.output)
	}
	report := verifyActivityUpgrade(t, options)
	requireActivityUpgradeRefusal(t, run, report.err, report.output, want...)
	refused := startReleaseServe(t, options)
	requireActivityUpgradeRefusal(t, run, refused.waitReady(ctx), refused.output.String(), want...)
	if actual, found, err := readAttempt(ctx); err != nil || found != wantAttempt || !reflect.DeepEqual(prior, actual) {
		t.Fatalf("upgrade refusal changed the original attempt: found=%t, err=%v", found, err)
	}
	if stored := activityRecoveryStoredBundle(t, inspection, run); stored != hash {
		t.Fatalf("refusal moved run %s: %s", run, stored)
	}
}

func verifyActivityUpgrade(t *testing.T, options releaseProcessSpec, args ...string) releaseCommandResult {
	t.Helper()
	cmd := append([]string{"verify", options.Source, "--config", options.ConfigPath}, args...)
	return runReleaseCommand(t, goldenStartupTimeout, options.WorkingDir, options.Env, "", options.BinaryPath, cmd...)
}

func requireActivityUpgradeRefusal(t *testing.T, run string, err error, output string, want ...string) {
	t.Helper()
	if err == nil || !strings.Contains(output, "run "+run) || !strings.Contains(output, "activity send") || !strings.Contains(output, ".yaml:") {
		t.Fatalf("expected the exact stranded outcome and location: %v\n%s", err, output)
	}
	for _, fact := range want {
		if !strings.Contains(output, fact) {
			t.Fatalf("upgrade refusal omitted %q: %s", fact, output)
		}
	}
}

func activityRecoveryStoredBundle(t *testing.T, inspection storetest.ReleaseProcessReadOnlyInspection, run string) string {
	t.Helper()
	rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["runs"])
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		id, _ := row["run_id"].Text()
		if id == run {
			stored, err := row["bundle_hash"].Text()
			if err != nil || stored == "" {
				t.Fatalf("run %s has no stored bundle: %s (%v)", run, stored, err)
			}
			return stored
		}
	}
	t.Fatalf("no stored run %s", run)
	return ""
}

func requirePausedLandingRunUnchanged(t *testing.T, backend, location, run, hash string) {
	t.Helper()
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["runs"])
	if closeErr := inspection.Close(); err != nil || closeErr != nil {
		t.Fatalf("inspect refused run: %v / %v", err, closeErr)
	}
	for _, row := range rows {
		id, _ := row["run_id"].Text()
		stored, _ := row["bundle_hash"].Text()
		status, _ := row["status"].Text()
		if id == run && stored == hash && status == "paused" {
			return
		}
	}
	t.Fatal("refusal changed the paused landing run or its source")
}

func bindActivityRecoverySnapshot[T any](inspection storetest.ReleaseProcessReadOnlyInspection, id string, read func(context.Context, storetest.ReleaseProcessReadOnlyInspection, string) (T, bool, error)) func(context.Context) (T, bool, error) {
	return func(ctx context.Context) (value T, found bool, err error) {
		err = inspection.InspectSnapshot(ctx, func(scoped context.Context) error {
			var readErr error
			value, found, readErr = read(scoped, inspection, id)
			return readErr
		})
		return
	}
}

func joinUnpublishedActivityWriter(t *testing.T, p *releaseServeProcess, backend string) {
	t.Helper()
	const fatal = "Swarm stopped because of an internal failure: delivery continuation failed."
	if !strings.Contains(p.output.String(), fatal) {
		if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Fatal(err)
		}
	}
	select {
	case <-p.exited:
	case <-time.After(12 * time.Second):
		t.Fatal("original writer did not join at the committed result cut")
	}
	state := p.cmd.ProcessState
	if state == nil {
		t.Fatal("original writer joined without a process state")
	}
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() && status.Signal() == syscall.SIGKILL {
		t.Log("original writer joined after the planned kill")
		return
	}
	code := "SQLite result code 1811"
	if backend == "postgres" {
		code = "SQLSTATE P0001"
	}
	output := p.output.String()
	if state.ExitCode() != 1 || !strings.Contains(output, fatal) || !strings.Contains(output, code) ||
		!strings.Contains(output, "test activity result publication blocked") {
		t.Fatalf("original writer ended outside the planned kill or the injected publication failure: %v\n%s", p.waitError(), output)
	}
	t.Logf("original writer joined after the injected publication failure (%s)", code)
}

func requireServedResultAbsent(t *testing.T, inspection storetest.ReleaseProcessReadOnlyInspection, run, resultID, resultName string) {
	t.Helper()
	rows, err := storetest.DecodeSelectedForkSnapshotRows(providerCrashFullRows(t, inspection)["events"])
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		id, idErr := row["event_id"].Text()
		name, nameErr := row["event_name"].Text()
		rowRun, _ := row["run_id"].Text()
		if idErr != nil || nameErr != nil || id == resultID || (rowRun == run && name == resultName) {
			t.Fatalf("original writer must leave the acknowledged result unpublished: event=%q name=%q id_error=%v name_error=%v", id, name, idErr, nameErr)
		}
	}
}

func stopHeldActivityProcess(t *testing.T, p *releaseServeProcess) {
	t.Helper()
	if err := p.stopAndWait(12 * time.Second); err != nil {
		select {
		case <-p.exited:
		default:
			t.Fatalf("SIGINT did not join: %v", err)
		}
		state := p.cmd.ProcessState
		output := p.output.String()
		if state == nil || state.ExitCode() != 1 || (!strings.Contains(output, "activity_journal_operation_failed") &&
			!strings.Contains(output, "shutdown incomplete: grace expired before accepted work and cleanup joined")) {
			t.Fatalf("SIGINT did not join at the held activity: %v\n%s", err, p.output.String())
		}
		t.Log("SIGINT joined with exit 1 with the held activity unfinished")
	}
}

func postActivityRecoverySibling(t *testing.T, ctx context.Context, endpoint, sibling, secret string, restart int) string {
	t.Helper()
	body := fmt.Sprintf(`{"delivery_id":"healthy-%d"}`, restart)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/webhooks/activity.healthy/probe", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = io.WriteString(mac, body)
	request.Header.Set("X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var receipt struct {
		RunID    string   `json:"run_id"`
		EventIDs []string `json:"event_ids"`
	}
	if err := json.NewDecoder(response.Body).Decode(&receipt); err != nil || response.StatusCode/100 != 2 || receipt.RunID != sibling || len(receipt.EventIDs) != 1 {
		t.Fatalf("sibling input receipt: HTTP %d %+v %v", response.StatusCode, receipt, err)
	}
	return receipt.EventIDs[0]
}

// Keep exactly one result out of the event log while its real journal writer
// commits. Remove the fixture gate after the original process has joined.
func blockActivityResultPublication(t *testing.T, ctx context.Context, backend, location, run string, success bool) func() {
	t.Helper()
	if err := storetest.SetServedActivityResultPublicationFault(ctx, backend, location, run, success, true); err != nil {
		t.Fatalf("install exact activity publication cut: %v", err)
	}
	return func() {
		if err := storetest.SetServedActivityResultPublicationFault(ctx, backend, location, run, success, false); err != nil {
			t.Fatalf("remove exact activity publication cut: %v", err)
		}
	}
}
