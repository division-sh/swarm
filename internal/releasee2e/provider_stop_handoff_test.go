package releasee2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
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

func startHandedOffRestartModel(t *testing.T, holdFirstActorRequest func()) (string, func(string) int) {
	t.Helper()
	var held atomic.Bool
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(req llmapi.Request) (llmapi.Reply, error) {
		if reply, boot := llmapi.StartupAnswer(req); boot {
			return reply, nil
		}
		if held.CompareAndSwap(false, true) {
			holdFirstActorRequest()
		}
		return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "restart fixture reply", TotalTokens: 2, InputTokens: 1, OutputTokens: 1}, nil
	})
	return model.URL, func(marker string) int {
		calls := 0
		for _, req := range llmapi.ActorRequests(model.Requests()) {
			if strings.Contains(string(req.Body), marker) {
				calls++
			}
		}
		return calls
	}
}

func TestProviderGracefulStopAndStandbyHandoffBothStores(t *testing.T) {
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []struct{ expires, selected bool }{{}, {expires: true}, {selected: true}} {
			t.Run(fmt.Sprintf("%s/expired_%t/selected_%t", backend, cut.expires, cut.selected), func(t *testing.T) {
				expires := cut.expires
				base := filepath.Join(root, backend, fmt.Sprintf("%t-%t", expires, cut.selected))
				entered := make(chan struct{}, 1)
				release := make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })
				wantCalls := 1
				var forkDone chan error
				forkPending := false
				if cut.selected {
					wantCalls++
				}
				var businessCalls atomic.Int32
				provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "stop-test-key", func(request llmapi.Request) (llmapi.Reply, error) {
					if reply, boot := llmapi.StartupAnswer(request); boot {
						return reply, nil
					}
					if int(businessCalls.Add(1)) == wantCalls {
						entered <- struct{}{}
						<-release
						if expires {
							return llmapi.Reply{StatusCode: http.StatusServiceUnavailable}, nil
						}
					}
					return llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "stop-model", Text: "completed",
						TextID: fmt.Sprint(request.Number), InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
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
				writeReleaseFile(t, filepath.Join(source, "hold", "agents.yaml"), `load-agent:
  role: load_agent
  intent: prompts/load-agent.md
  model: stop-model
  subscriptions: [item.agent_hold]
  tools: []
`)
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
					forkCtx, cancelFork := context.WithCancel(ctx)
					forkDone = make(chan error, 1)
					forkPending = true
					forkEventID := business.EventID
					go func() {
						var result any
						forkDone <- first.rpc.call(forkCtx, "run.fork", map[string]any{"source_run_id": seed.RunID,
							"fork_event_id": forkEventID, "idempotency_key": "selected-stop"}, &result)
					}()
					defer func() {
						cancelFork()
						if forkPending {
							<-forkDone
						}
					}()
				}
				select {
				case <-entered:
				case forkErr := <-forkDone:
					forkPending = false
					t.Fatalf("selected fork completed before provider request: %v\n%s", forkErr, first.output.String())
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
							requests := provider.Requests()
							actorCalls := len(llmapi.ActorRequests(requests))
							if actorCalls != wantTotal || len(requests)-actorCalls != 2 || delivery.RetryCount != wantRetry {
								t.Fatalf("unexpected provider replay: actor calls=%d boot answers=%d delivery=%+v", actorCalls, len(requests)-actorCalls, delivery)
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
				if reply, boot := llmapi.StartupAnswer(request); boot {
					return reply, nil
				}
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
		for _, cut := range []string{"kill", "paused_shutdown", "unpublished_result", "recovery_kill", "publication_error", "held", "held_stopped"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				proveOrdinaryHTTPActivityStartupRecovery(t, binary, cutBinary, backend, cut)
			})
		}
	}
}

func proveOrdinaryHTTPActivityStartupRecovery(t *testing.T, binary string, cutBinary func() string, backend, cut string) {
	t.Helper()
	var nativeCutBinary string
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
	heldCut := cut == "held" || cut == "held_stopped"
	wantCalls := int32(1)
	if heldCut {
		wantCalls = 2
	}
	entered, release := make(chan struct{}, wantCalls), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) > wantCalls {
			t.Error("startup recovery repeated the external request")
			http.Error(w, "unexpected retry", http.StatusBadRequest)
			return
		}
		var input struct{ Message string }
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || r.Method != "POST" || input.Message != "exact-provider-input" {
			t.Errorf("unexpected provider request: %s %+v %v", r.Method, input, err)
			http.Error(w, "wrong request", http.StatusBadRequest)
			return
		}
		entered <- struct{}{}
		select {
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"delivered":true}`)
		case <-r.Context().Done():
		}
	}))
	defer func() { unblock(); provider.Close() }()

	source := filepath.Join(root, "activity")
	copyReleaseTree(t, canonicalrouting.CopyPublicationActivity(t, "root", provider.URL, false), source)
	nodes := filepath.Join(source, "nodes.yaml")
	events := filepath.Join(source, "events.yaml")
	original, err := os.ReadFile(nodes)
	if err != nil || !strings.HasSuffix(string(original), "  send.failed:\n    guard: payload.activity_id == 'send'\n") {
		t.Fatalf("ordinary failure-handler fixture changed: %v", err)
	}
	writeReleaseFile(t, nodes, string(original)+"    emit: {event: activity.observed}\n  activity.observed: {guard: true}\n")
	declarations, err := os.ReadFile(events)
	if err != nil {
		t.Fatal(err)
	}
	writeReleaseFile(t, events, string(declarations)+"activity.observed:\n")
	if heldCut {
		writeReleaseFile(t, filepath.Join(source, "state.yaml"), "verdict: text\n")
		writeReleaseFile(t, nodes, strings.Replace(string(original), "    activity:\n", "    data_accumulation:\n      writes: [{target_field: verdict, value: '\"fitting\"'}]\n    activity:\n", 1)+
			"    emit: {event: activity.observed}\n  activity.observed: {guard: true}\n  health.requested:\n    emit: {event: health.observed}\n")
		writeReleaseFile(t, events, string(declarations)+"activity.observed:\nhealth.requested:\nhealth.observed:\n")
		schema := filepath.Join(source, "schema.yaml")
		contents, err := os.ReadFile(schema)
		if err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, schema, strings.Replace(strings.Replace(string(contents), "inputs:\n", "inputs:\n  - health.requested\n", 1), "outputs:\n", "outputs:\n  - health.observed\n", 1))
	}
	writeReleaseFile(t, filepath.Join(source, "healthy/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/schema.yaml"), "inputs: [inbound.probe.raw]\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/events.yaml"), "health.observed:\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/nodes.yaml"), "observer:\n  inbound.probe.raw:\n    emit: {event: health.observed}\n  health.observed: {guard: true}\n")
	writeReleaseFile(t, filepath.Join(source, "healthy/probe/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\ncapabilities: {can: {emit_events: [raw], verify_secret: webhook_signing_secret}, cannot: [execute code]}\n")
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
	}
	start := func() *releaseServeProcess {
		t.Helper()
		p := startReleaseServe(t, options)
		ready, done := context.WithTimeout(ctx, goldenStartupTimeout)
		defer done()
		if err := p.waitReady(ready); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := start()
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
			t.Fatal(err)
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
	control := func(p *releaseServeProcess, action string) {
		t.Helper()
		if err := p.rpc.call(ctx, "run."+action, map[string]any{"run_id": run, "idempotency_key": action + "-3189"}, new(map[string]any)); err != nil {
			t.Fatalf("run.%s: %v", action, err)
		}
	}
	if heldCut {
		proveHeldHTTPActivityStarts(t, ctx, backend, location, cut, p, start, run, publish, eventsOf, entered, calls.Load)
		return
	}
	seed := publish(p, run, "activity.requested", "activity-seed", map[string]string{"case_id": "alpha", "message": "exact-provider-input"})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the actual provider did not enter")
	}
	requests := eventsOf(p, run, "platform.activity_requested")
	if len(requests) != 1 || requests[0].SourceEventID != seed || requests[0].Payload["bundle_hash"] != nil || requests[0].Payload["workflow_version"] != nil {
		t.Fatalf("writer did not save its ordinary unpinned request: %+v", requests)
	}
	request := requests[0]
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := inspection.Close(); err != nil {
			t.Error(err)
		}
	}()
	readAttempt := bindActivityRecoverySnapshot(inspection, request.EventID, storetest.ReadServedActivityAttempt)
	started, found, err := readAttempt(ctx)
	if err != nil || !found || started.Status != "started" || started.ExecutionBinding.IsZero() || started.ResultEventID != "" || calls.Load() != 1 {
		t.Fatalf("original journal not at its open cut: %+v found=%t err=%v", started, found, err)
	}
	prior := started
	resultName := "send.failed"
	switch cut {
	case "paused_shutdown":
		control(p, "pause")
		waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
		stopHeldActivityProcess(t, p)
	case "unpublished_result":
		resultName = "send.succeeded"
		removeFault := blockActivityResultPublication(t, ctx, backend, location, run, true)
		unblock()
		await("committed success while publication is fenced by the fixture", func() (bool, error) {
			var found bool
			var err error
			prior, found, err = readAttempt(ctx)
			return err == nil && found && prior.Status == "succeeded", err
		})
		if prior.CompletedAt == nil || prior.ResultEventID == "" || prior.ResultEventType != resultName || len(eventsOf(p, run, resultName)) != 0 {
			t.Fatalf("original result was not an acknowledged unpublished success: %+v", prior)
		}
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
		removeFault()
	default:
		if err := p.killAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
	afterShutdown, found, err := readAttempt(ctx)
	if err != nil || !found || !reflect.DeepEqual(prior, afterShutdown) || calls.Load() != 1 {
		t.Fatalf("shutdown changed the intended recovery cut: %+v found=%t err=%v", afterShutdown, found, err)
	}
	t.Logf("original writer cut: request=%s case=%s status=%s calls=%d", request.EventID, cut, prior.Status, calls.Load())
	unblock()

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
	if cut == "publication_error" {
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

	var recovered fullLifecycleEvent
	for restart := 1; restart <= 2; restart++ {
		p = start()
		if cut == "paused_shutdown" && restart == 1 {
			waitForFullLifecycleRunStatus(t, p.rpc, run, "paused")
			if seen := eventsOf(p, run, "activity.observed"); len(seen) != 0 {
				t.Fatalf("paused flow handled its result before Continue: %+v", seen)
			}
		}
		result := eventsOf(p, run, resultName)
		retained, found, err := readAttempt(ctx)
		if len(result) != 1 || err != nil || !found || retained.CompletedAt == nil || retained.ResultEventID != result[0].EventID ||
			!retained.CompletedAt.Equal(result[0].CreatedAt) || !reflect.DeepEqual(retained.ResultPayload, result[0].Payload) ||
			retained.ExecutionBinding != started.ExecutionBinding || retained.StartedAt != started.StartedAt || calls.Load() != 1 {
			t.Fatalf("restart %d did not publish the exact journal result: %+v journal=%+v found=%t err=%v calls=%d", restart, result, retained, found, err, calls.Load())
		}
		if prior.Status != "started" {
			if !reflect.DeepEqual(retained, prior) {
				t.Fatalf("recovery rewrote original terminal evidence: %+v", retained)
			}
		}
		if cut != "unpublished_result" && (retained.Status != "uncertain" || retained.Failure == nil || retained.Failure.Detail.Code != "activity_provider_outcome_uncertain") {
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
		if cut == "paused_shutdown" {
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
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
}

func proveHeldHTTPActivityStarts(t *testing.T, ctx context.Context, backend, location, cut string, p *releaseServeProcess,
	start func() *releaseServeProcess, run string,
	publish func(*releaseServeProcess, string, string, string, map[string]string) string,
	eventsOf func(*releaseServeProcess, string, string) []fullLifecycleEvent, entered <-chan struct{}, calls func() int32) {
	t.Helper()
	var fork struct {
		RunID string `json:"fork_run_id"`
	}
	if err := p.rpc.call(ctx, "run.fork", map[string]any{"source_run_id": run, "at_start": true}, &fork); err != nil || fork.RunID == "" || fork.RunID == run {
		t.Fatalf("independent ordinary neighbor: %+v %v", fork, err)
	}
	inspection, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inspection.Close() })
	open := func(id string) (fullLifecycleEvent, func(context.Context) (storetest.ServedActivityAttempt, bool, error)) {
		seed := publish(p, id, "activity.requested", id, map[string]string{"case_id": "alpha", "message": "exact-provider-input"})
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("original activity did not reach provider")
		}
		requests := eventsOf(p, id, "platform.activity_requested")
		if len(requests) != 1 || requests[0].SourceEventID != seed || requests[0].EntityID == "" {
			t.Fatalf("missing exact request for %s: %+v", id, requests)
		}
		return requests[0], bindActivityRecoverySnapshot(inspection, requests[0].EventID, storetest.ReadServedActivityAttempt)
	}
	control := func(action, id string) {
		if err := p.rpc.call(ctx, "run."+action, map[string]any{"run_id": id}, new(map[string]any)); err != nil {
			t.Fatalf("run.%s %s: %v", action, id, err)
		}
	}
	request, readHeld := open(fork.RunID)
	held, found, err := readHeld(ctx)
	if err != nil || !found || held.Status != "started" || held.ExecutionBinding.IsZero() {
		t.Fatalf("held attempt was not open: %+v found=%t err=%v", held, found, err)
	}
	control("pause", fork.RunID)
	control("continue", run)
	_, readHealthy := open(run)
	if err := p.killAndWait(12 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := storetest.SetStoppedReleaseRegistryVerdict(ctx, backend, location, fork.RunID, request.EntityID, "unfitting"); err != nil {
		t.Fatal(err)
	}
	readRows := func() map[string][]string { return heldActivityRows(t, inspection, fork.RunID) }
	before := readRows()
	check := func(id string, read func(context.Context) (storetest.ServedActivityAttempt, bool, error)) storetest.ServedActivityAttempt {
		t.Helper()
		got, found, err := read(ctx)
		outcomes := eventsOf(p, id, "send.failed")
		if err != nil || !found || got.Status != "uncertain" || got.Failure == nil || got.Failure.Detail.Code != "activity_provider_outcome_uncertain" ||
			len(outcomes) != 1 || got.ResultEventID != outcomes[0].EventID || calls() != 2 {
			t.Fatalf("restart did not publish exactly one unknown outcome for %s: %+v outcomes=%+v found=%t err=%v calls=%d", id, got, outcomes, found, err, calls())
		}
		return got
	}
	var healthy storetest.ServedActivityAttempt
	for boot := range 3 {
		p = start()
		heldAtBoot := cut == "held" || boot == 0
		holdLine := "run " + fork.RunID + " held: stored state disagrees with run history"
		if strings.Contains(p.output.String(), holdLine) != heldAtBoot {
			t.Fatalf("boot %d wrong startup hold: want=%t\n%s", boot+1, heldAtBoot, p.output.String())
		}
		got := check(run, readHealthy)
		if boot == 0 {
			healthy = got
		} else if !reflect.DeepEqual(got, healthy) {
			t.Fatal("healthy recovery was rewritten")
		}
		when := fmt.Sprintf("boot-%d", boot)
		posted := publish(p, run, "health.requested", when, map[string]string{})
		if err := pollReleaseCondition(ctx, 20*time.Millisecond, func() (bool, error) {
			for _, event := range eventsOf(p, run, "health.observed") {
				if event.SourceEventID == posted {
					return true, nil
				}
			}
			return false, nil
		}); err != nil {
			t.Fatal(err)
		}
		after := readRows()
		for table, want := range before {
			if !reflect.DeepEqual(after[table], want) {
				t.Fatalf("boot %d changed excluded run's %s rows", boot+1, table)
			}
		}
		state := "paused"
		if cut == "held_stopped" {
			if boot == 0 {
				control("stop", fork.RunID)
				before = readRows() // Stop may change its own run and delivery rows.
			}
			state = "cancelled"
		}
		waitForFullLifecycleRunStatus(t, p.rpc, fork.RunID, state)
		got, found, err := readHeld(ctx)
		if err != nil || !found || !reflect.DeepEqual(got, held) || len(eventsOf(p, fork.RunID, "send.failed")) != 0 {
			t.Fatalf("boot %d changed excluded attempt: %+v found=%t err=%v", boot+1, got, found, err)
		}
		if err := p.stopAndWait(12 * time.Second); err != nil {
			t.Fatal(err)
		}
	}
}

func heldActivityRows(t *testing.T, inspection storetest.ReleaseProcessReadOnlyInspection, id string) map[string][]string {
	t.Helper()
	all := providerCrashFullRows(t, inspection)
	out := make(map[string][]string)
	events := make(map[string]bool)
	for _, name := range []string{"events", "runs", "run_control_state", "flow_instances", "entity_state", "entity_mutations", "run_fork_revisions", "run_fork_fact_revisions", "run_fork_revision_heads", "activity_attempts", "event_deliveries", "event_receipts"} {
		table := all[name]
		rows, err := storetest.DecodeSelectedForkSnapshotRows(table)
		if err != nil {
			t.Fatalf("observe held %s rows: %v", name, err)
		}
		out[name] = []string{}
		for i, row := range rows {
			column := "run_id"
			if name == "event_receipts" {
				column = "event_id"
			}
			if row[column].Type == "<nil>" {
				continue
			}
			owner, err := row[column].Text()
			if err != nil {
				t.Fatalf("observe held %s owner: %v", name, err)
			}
			if (name == "event_receipts" && events[owner]) || (name != "event_receipts" && owner == id) {
				out[name] = append(out[name], table.Rows[i])
				if name == "events" {
					event, err := row["event_id"].Text()
					if err != nil {
						t.Fatal(err)
					}
					events[event] = true
				}
			}
		}
	}
	if len(out["runs"]) != 1 || len(out["activity_attempts"]) != 1 || len(out["entity_mutations"]) == 0 {
		t.Fatal("held snapshot lacks its exact run, attempt or mutation history")
	}
	return out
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
