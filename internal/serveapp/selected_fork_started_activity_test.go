package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

func TestSelectedForkJoinsStartedActivityBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, from := range []string{"live", "paused"} {
			t.Run(backend+"/"+from, func(t *testing.T) { proveSelectedForkJoinsStartedActivity(t, backend, from == "paused") })
		}
	}
}

func proveSelectedForkJoinsStartedActivity(t *testing.T, backend string, pauseFirst bool) {
	t.Helper()
	entered, reply := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(reply) })
	var calls atomic.Int32
	tool := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/tool" {
			t.Errorf("unexpected activity request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if calls.Add(1) == 1 {
			close(entered)
		}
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
	t.Setenv("OPENAI_COMPATIBLE_API_KEY", modelKey)
	opts, start := issue2564ServeHarnessWithPosture(t, backend, writeHeldForkActivitySource(t, tool.URL+"/tool"), false, "", executionposture.Live)
	opts.SwarmDir, opts.SwarmDirSet = t.TempDir(), true
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil || !strings.Contains(string(config), "  backend: anthropic\n") {
		t.Fatalf("read base proof model configuration: %v", err)
	}
	configText := strings.Replace(string(config), "recovery_on_startup: false", "recovery_on_startup: true", 1)
	writeWorkflowValidationFixtureFile(t, opts.ConfigPath, strings.Replace(configText, "  backend: anthropic\n", fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: probe}\n", model.URL+"/v1"), 1))
	process, rt := start()
	runtime := servedTestProcessRuntime(t, process)
	readRunDeliveries := rt.persistence.deps.DeliveryStore.SummarizeRun
	const timeout = 80 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	source := requireServedBootConstructedRun(t, rt.Endpoint, rt.BundleHash, runtime)
	publish := func(name, marker string) string {
		t.Helper()
		out := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"run_id": source, "bundle_hash": rt.BundleHash,
			"event_name": name, "payload": map[string]any{"note": marker}, "idempotency_key": marker})
		if out.EventID == "" || out.RunID != source || out.NewRunCreated {
			t.Fatalf("source publication %s/%s: %+v", name, marker, out)
		}
		return out.EventID
	}
	control := func(method, runID string) {
		t.Helper()
		requireServedOKJSONRPC(t, rt.Endpoint, method, map[string]any{"run_id": runID, "idempotency_key": method + ":" + runID})
	}
	publish("task.requested", "start")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("activity never reached the loopback service")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected one open activity call, got %d", calls.Load())
	}
	waiting := make(map[string]string, 2)
	if pauseFirst {
		control("run.pause", source)
		requireServedRunStatus(t, rt.Endpoint, source, "paused")
		waiting["before"] = publish("probe.fresh", "before")
		assertForkInputStatus(t, rt.Endpoint, source, waiting["before"], "pending")
	}
	probe := func() error {
		lease, err := runtime.WorkOccurrence().BeginDispatch(correlation.WithRunID(ctx, source))
		if err != nil {
			return err
		}
		return lease.Done()
	}
	if err := probe(); err != nil {
		t.Fatalf("source work fence was already closed before run.fork: %v", err)
	}
	params := map[string]any{"source_run_id": source, "bundle_hash": rt.BundleHash, "idempotency_key": "held-activity-fork"}
	forkDone := make(chan servedJSONRPCEnvelope, 1)
	go func() { forkDone <- requestServedJSONRPCWithTimeout(t, rt.Endpoint, "run.fork", params, timeout) }()
	// An already-paused source doesn't signal entry into the fork wait by
	// changing status. Observe the actual run fence without leaving work behind.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := probe()
		if errors.Is(err, worklifetime.ErrAdmissionFenced) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case result := <-forkDone:
			t.Fatalf("fork returned before waiting for its open activity: %+v", result)
		case <-ctx.Done():
			t.Fatal("fork did not fence the source while its activity was open")
		case <-ticker.C:
		}
	}
	requireServedRunStatus(t, rt.Endpoint, source, "paused")
	waiting["during"] = publish("probe.fresh", "during")
	assertForkInputStatus(t, rt.Endpoint, source, waiting["during"], "pending")
	select {
	case result := <-forkDone:
		t.Fatalf("fork returned while activity call was still open: %+v", result)
	default:
	}
	unblock()
	var response servedJSONRPCEnvelope
	select {
	case response = <-forkDone:
	case <-ctx.Done():
		t.Fatal("fork did not return after activity response")
	}
	var result apiv1.RunForkExecutionResult
	if err := json.Unmarshal(response.Result, &result); response.Error != nil || err != nil || result.ForkRunID == "" || result.ForkRunID == source || result.ForkRevision <= 0 {
		t.Fatalf("fork must succeed after its activity result commits: result=%+v error=%+v decode=%v\n%s", result, response.Error, err, process.outputString())
	}
	child := result.ForkRunID
	waitServedRunDeliveryQuiescence(t, readRunDeliveries, child)
	assertForkActivityAndInputs(t, rt.Endpoint, child, waiting, true)
	requireServedRunStatus(t, rt.Endpoint, source, "paused")
	assertForkActivityAndInputs(t, rt.Endpoint, source, waiting, false)
	for _, id := range waiting {
		assertForkInputStatus(t, rt.Endpoint, source, id, "pending")
	}
	control("run.pause", child)
	requireServedRunStatus(t, rt.Endpoint, child, "paused")
	control("run.continue", source)
	waitServedRunDeliveryQuiescence(t, readRunDeliveries, source)
	assertForkActivityAndInputs(t, rt.Endpoint, source, waiting, true)
	for _, id := range waiting {
		assertForkInputStatus(t, rt.Endpoint, source, id, "delivered")
	}
	assertForkActivityAndInputs(t, rt.Endpoint, child, waiting, true)
	var replay apiv1.RunForkExecutionResult
	requireServedJSONRPCResult(t, rt.Endpoint, "run.fork", params, &replay)
	if replay.ForkRunID != child || replay.ForkPointKind != result.ForkPointKind || replay.ForkRevision != result.ForkRevision {
		t.Fatalf("committed fork repeat chose a different child or point: first=%+v replay=%+v", result, replay)
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("shutdown after source continued: %d\n%s", code, process.outputString())
	}
	if n, models := calls.Load(), len(model.Requests()); n != 1 || models != 0 {
		t.Fatalf("fork or Continue repeated provider work: activity_calls=%d model_calls=%d", n, models)
	}
}

func assertForkInputStatus(t *testing.T, endpoint, runID, eventID, status string) {
	t.Helper()
	var event operatorread.OperatorEventFull
	requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": eventID}, &event)
	if event.RunID != runID || event.EventID != eventID || len(event.Deliveries) != 1 || event.Deliveries[0].Status != status || (status == "pending" && event.Deliveries[0].StartedAt != nil) {
		t.Fatalf("original input is not %s: %+v", status, event)
	}
}

func assertForkActivityAndInputs(t *testing.T, endpoint, runID string, waiting map[string]string, handled bool) {
	t.Helper()
	var page operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 200}, &page)
	if page.NextCursor != "" {
		t.Fatal("unexpectedly paginated fixture history")
	}
	status := "pending"
	wants := map[string]int{"held.succeeded": 1}
	if handled {
		status = "delivered"
		wants["probe.activity_answered"] = 1
	}
	for marker := range waiting {
		wants["probe.fresh/"+marker] = 1
		if handled {
			wants["probe.fresh_processed/"+marker] = 1
		}
	}
	found := map[string]int{}
	for _, row := range page.Events {
		if row.RunID != runID || row.EventID == "" {
			t.Fatalf("invalid run history for %s: %+v", runID, row)
		}
		key := row.EventName
		switch row.EventName {
		case "held.succeeded":
			payload, _ := row.Payload["result"].(map[string]any)
			if payload["ok"] != true {
				t.Fatalf("run %s did not retain the activity reply: %v", runID, row.Payload)
			}
		case "probe.fresh", "probe.fresh_processed":
			key += fmt.Sprintf("/%v", row.Payload["note"])
		case "probe.activity_answered":
		default:
			continue
		}
		if row.EventName == "held.succeeded" || row.EventName == "probe.fresh" {
			if len(row.Deliveries) != 1 || row.Deliveries[0].SubscriberType != "node" || row.Deliveries[0].Status != status || (!handled && row.Deliveries[0].StartedAt != nil) {
				t.Fatalf("run %s %s has deliveries %+v, want one %s", runID, key, row.Deliveries, status)
			}
		}
		found[key]++
	}
	if !reflect.DeepEqual(found, wants) {
		t.Fatalf("run %s event counts: got %v, want %v", runID, found, wants)
	}
}

func writeHeldForkActivitySource(t *testing.T, url string) string {
	t.Helper()
	root := t.TempDir()
	for path, body := range map[string]string{
		"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":   "stages: []\ninputs: [task.requested, probe.fresh]\noutputs: [probe.activity_answered, probe.fresh_processed]\n",
		"events.yaml":   "task.requested:\n  note: text\nprobe.fresh:\n  note: text\nprobe.activity_answered:\nprobe.fresh_processed:\n  note: text\n",
		"nodes.yaml": `observer:
  task.requested:
    activity: {id: held, tool: probe_hold}
  held.succeeded:
    emit: {event: probe.activity_answered}
  probe.fresh:
    emit: {event: probe.fresh_processed, fields: {note: payload.note}}
`,
		"tools.yaml": fmt.Sprintf(`probe_hold:
  description: Test-only held activity
  handler_type: http
  output_schema: {type: object, properties: {ok: {type: boolean}}, required: [ok]}
  response_success: {kind: http_status_2xx}
  http:
    method: POST
    url: %q
    timeout_seconds: 45
`, url),
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), body)
	}
	return root
}
