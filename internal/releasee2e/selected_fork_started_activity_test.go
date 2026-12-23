package releasee2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestSelectedForkJoinsStartedActivityBothStores(t *testing.T) {
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	dsn := os.Getenv(goldenPostgresEnv)
	if dsn == "" {
		t.Fatal("runner PostgreSQL is required")
	}
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := filepath.Join(base, backend)
			store := goldenSQLiteStore(root)
			if backend == "postgres" {
				store = goldenPostgresStore(t, dsn)
			}
			proveSelectedForkJoinsStartedActivity(t, binary, root, backend, store)
		})
	}
}

func proveSelectedForkJoinsStartedActivity(t *testing.T, binary, root, backend string, store goldenStoreSelection) {
	t.Helper()
	entered, reply := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(reply) })
	notify := sync.OnceFunc(func() { close(entered) })
	var activityCalls atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/tool" {
			t.Errorf("unexpected activity request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		activityCalls.Add(1)
		notify()
		select {
		case <-reply:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer func() { unblock(); tool.Close() }()

	const modelKey = "fixture-model-key"
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", modelKey, func(req llmapi.Request) (llmapi.Reply, error) {
		return llmapi.Reply{}, fmt.Errorf("activity proof dispatched model request %d", req.Number)
	})
	flow := filepath.Join(root, "activity")
	writeReleaseFile(t, filepath.Join(flow, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(flow, "schema.yaml"), `stages: []
inputs: [task.requested, probe.fresh]
outputs: [probe.activity_answered, probe.fresh_processed]
`)
	writeReleaseFile(t, filepath.Join(flow, "events.yaml"), `task.requested:
  note: text
probe.fresh:
  note: text
probe.activity_answered:
probe.fresh_processed:
`)
	writeReleaseFile(t, filepath.Join(flow, "nodes.yaml"), `observer:
  task.requested:
    activity: {id: held, tool: probe_hold}
  held.succeeded:
    emit: {event: probe.activity_answered}
  probe.fresh:
    emit: {event: probe.fresh_processed}
`)
	writeReleaseFile(t, filepath.Join(flow, "tools.yaml"), fmt.Sprintf(`probe_hold:
  description: Test-only held activity
  handler_type: http
  output_schema: {type: object, properties: {ok: {type: boolean}}, required: [ok]}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    timeout_seconds: 45
`, tool.URL+"/tool"))
	config, token := filepath.Join(root, "swarm.yaml"), filepath.Join(root, "api-token")
	writeReleaseFile(t, config, fmt.Sprintf(`runtime:
  recovery_on_startup: true
workspace:
  backend: host
llm:
  backend: openai_compatible
  openai_compatible: {base_url: %q}
  models:
    regular: {openai_compatible: probe}
`, model.URL+"/v1")+store.configYAML)
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	env := append(goldenProcessEnv(t, root, store.passwordEnv, 0), "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credential.json"))
	if out := runReleaseCommand(t, goldenStartupTimeout, root, env, modelKey+"\n", binary, "--config", config, "secrets", "set", "OPENAI_COMPATIBLE_API_KEY", "--stdin"); out.err != nil {
		t.Fatalf("model double credential: %v\n%s", out.err, out.output)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	server := startReleaseServe(t, releaseProcessSpec{
		BinaryPath: binary, WorkingDir: root, ConfigPath: config, Source: flow, Store: backend, Env: env,
		DefaultExecutionSelection: true, TokenFile: token, Token: goldenAPIToken, ShutdownGrace: goldenShutdownGrace,
	})
	if err := server.waitReady(ctx); err != nil {
		t.Fatalf("serve readiness: %v\n%s", err, server.output.String())
	}
	hash := goldenServedBundleHash(t, server.rpc, "live")
	source := waitForFullLifecycleStandingRun(t, server.rpc, hash, "")
	publish := func(name string) string {
		t.Helper()
		var out struct {
			EventID string `json:"event_id"`
			RunID   string `json:"run_id"`
		}
		if err := server.rpc.call(ctx, "event.publish", map[string]any{
			"run_id": source.RunID, "bundle_hash": hash, "event_name": name,
			"payload": map[string]any{"note": name}, "idempotency_key": name,
		}, &out); err != nil || out.EventID == "" || out.RunID != source.RunID {
			t.Fatalf("publish %s on original: %+v %v", name, out, err)
		}
		return out.EventID
	}
	publish("task.requested")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("activity never reached the loopback service")
	}
	if activityCalls.Load() != 1 {
		t.Fatalf("expected one open activity call, got %d", activityCalls.Load())
	}

	type forkOutcome struct {
		RunID    string `json:"fork_run_id"`
		Revision int64  `json:"fork_revision"`
		Err      error  `json:"-"`
	}
	forkParams := map[string]any{"source_run_id": source.RunID, "bundle_hash": hash, "idempotency_key": "held-activity-fork"}
	forkDone := make(chan forkOutcome, 1)
	go func() {
		var result forkOutcome
		result.Err = server.rpc.call(ctx, "run.fork", forkParams, &result)
		forkDone <- result
	}()
	waitForFullLifecycleRunStatus(t, server.rpc, source.RunID, "paused")
	freshID := publish("probe.fresh")
	var fresh fullLifecycleEvent
	if err := server.rpc.call(ctx, "event.get", map[string]any{"event_id": freshID}, &fresh); err != nil {
		t.Fatalf("read stored input while fork waits: %v", err)
	}
	if len(fresh.Deliveries) != 1 || fresh.Deliveries[0].StartedAt != nil || fresh.Deliveries[0].Status != "pending" {
		t.Fatalf("new input started during the wait: run=%s delivery=%+v", fresh.RunID, fresh.Deliveries)
	}
	select {
	case result := <-forkDone:
		t.Fatalf("fork returned while activity call was still open: %+v", result)
	default:
	}
	t.Logf("source paused, fork pending, one open activity call, input %s pending in original", freshID)
	unblock()

	var result forkOutcome
	select {
	case result = <-forkDone:
	case <-ctx.Done():
		t.Fatal("fork did not return after activity response")
	}
	if result.Err != nil || result.RunID == "" || result.RunID == source.RunID || result.Revision <= 0 {
		runs, runsErr := listFullLifecycleRuns(ctx, server.rpc, hash)
		rows, rowsErr := listFullLifecycleEvents(ctx, server.rpc, source.RunID)
		var names []string
		for _, row := range rows {
			names = append(names, row.EventName)
		}
		stopErr := server.stopAndWait(goldenShutdownGrace)
		t.Logf("fork failure readback: runs=%+v err=%v events=%v err=%v activity_calls=%d model_calls=%d shutdown=%v\n%s", runs, runsErr, names, rowsErr, activityCalls.Load(), len(model.Requests()), stopErr, server.output.String())
		t.Fatalf("fork must succeed after its activity result commits: child=%q err=%v", result.RunID, result.Err)
	}
	read := func(runID string) []fullLifecycleEvent {
		t.Helper()
		rows, err := listFullLifecycleEvents(ctx, server.rpc, runID)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	count := func(rows []fullLifecycleEvent, name string) int {
		n := 0
		for _, row := range rows {
			if row.EventName == name {
				n++
			}
		}
		return n
	}
	assertActivity := func(runID string, rows []fullLifecycleEvent, wantFollow int) {
		t.Helper()
		if n, follow := count(rows, "held.succeeded"), count(rows, "probe.activity_answered"); n != 1 || follow != wantFollow {
			t.Fatalf("run %s result=%d follow-up=%d, want 1/%d", runID, n, follow, wantFollow)
		}
		for _, row := range rows {
			if row.EventName == "held.succeeded" {
				payload, _ := row.Payload["result"].(map[string]any)
				if payload["ok"] != true {
					t.Fatalf("run %s did not retain the activity reply: %v", runID, row.Payload)
				}
			}
		}
	}
	resultHandler := func(rows []fullLifecycleEvent) (status string, count int) {
		for _, row := range rows {
			if row.EventName != "held.succeeded" {
				continue
			}
			for _, delivery := range row.Deliveries {
				if delivery.SubscriberType == "node" {
					status, count = delivery.Status, count+1
				}
			}
		}
		return status, count
	}
	awaitActivityHandler := func(runID string) {
		t.Helper()
		if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
			rows, err := listFullLifecycleEvents(ctx, server.rpc, runID)
			status, handlers := resultHandler(rows)
			return count(rows, "probe.activity_answered") > 0 && handlers == 1 && status == "delivered", err
		}); err != nil {
			t.Fatalf("run %s did not handle the activity result: %v", runID, err)
		}
	}
	awaitActivityHandler(result.RunID)
	assertActivity(result.RunID, read(result.RunID), 1)
	waitForFullLifecycleRunStatus(t, server.rpc, source.RunID, "paused")
	paused := read(source.RunID)
	assertActivity(source.RunID, paused, 0)
	if status, handlers := resultHandler(paused); handlers != 1 || status != "pending" {
		t.Fatalf("paused original result handlers=%d status=%q, want one pending handler", handlers, status)
	}
	pauseFullLifecycleRun(t, server.rpc, result.RunID)
	continueFullLifecycleRun(t, server.rpc, source.RunID)
	awaitActivityHandler(source.RunID)
	assertActivity(source.RunID, read(source.RunID), 1)
	assertActivity(result.RunID, read(result.RunID), 1)
	var replay forkOutcome
	if err := server.rpc.call(ctx, "run.fork", forkParams, &replay); err != nil || replay != result {
		t.Fatalf("committed fork repeat chose a different child or point: first=%+v replay=%+v err=%v", result, replay, err)
	}
	if err := server.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatalf("shutdown after source continued: %v\n%s", err, server.output.String())
	}
	if n, models := activityCalls.Load(), len(model.Requests()); n != 1 || models != 0 {
		t.Fatalf("fork or Continue repeated provider work: activity_calls=%d model_calls=%d", n, models)
	}
}
