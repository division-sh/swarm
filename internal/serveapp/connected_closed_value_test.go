package serveapp

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pythonmodule"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/google/uuid"
)

func TestServedConnectedClosedValueDeliveryBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, site := range []string{"fan_out", "compute", "constructor", "http"} {
			t.Run(backend+"/"+site, func(t *testing.T) { proveConnectedClosedValue(t, backend, site) })
		}
		t.Run(backend+"/retained_join", func(t *testing.T) { proveRetainedConnectedJoin(t, backend) })
	}
}

func proveRetainedConnectedJoin(t *testing.T, backend string) {
	old, next := t.TempDir(), t.TempDir()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	const input = "item.reported: {member: text, result: Detail}\n"
	for _, root := range []string{old, next} {
		detail := "Detail: {total: integer, note: text}\n"
		if root == next {
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "receiver/events.yaml"), input)
			detail = "Detail: {total: integer}\n"
		}
		for name, body := range map[string]string{
			"manifest.yaml": manifest, "receiver/manifest.yaml": manifest,
			"schema.yaml": "inputs: [batch.started, item.reported]\noutputs: [batch.started, item.reported]\nconnect:\n  - {event: batch.started, from: ., to: receiver}\n  - {event: item.reported, from: ., to: receiver}\n",
			"events.yaml": "batch.started:\n" + input, "types.yaml": "Detail: {total: integer, note: text}\n",
			"receiver/schema.yaml": "stages: {ready: {}, collecting: {}, done: {final: true}}\ninputs: [batch.started, item.reported]\n",
			"receiver/types.yaml":  detail, "receiver/state.yaml": "results: [Detail]\n",
			"receiver/nodes.yaml": `starter:
  batch.started: {advances_to: collecting}
collector:
  item.reported:
    join:
      stage: collecting
      members: {count: 2, by: payload.member}
      output: payload.result
      deadline: {after: 1h, from: stage_entry}
      on_complete:
        advances_to: done
        data_accumulation: {writes: [{target_field: results, value: join.results}]}
      on_deadline: {advances_to: done}
`,
		} {
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
		}
	}
	_, start := issue2564ServeHarness(t, backend, old, false)
	process, rt := start()
	defer func() {
		if code := process.stop(); code != 0 {
			t.Errorf("serve exit=%d: %s", code, process.outputString())
		}
	}()
	run := requireServedLiveLandingRunID(t, rt.Endpoint, rt.BundleHash, ".")
	arrive := func(run, member, note string, total int) operatorread.OperatorEventFull {
		return publishClosedProofEvent(t, rt, run, "item.reported", map[string]any{"member": member, "result": map[string]any{"total": float64(total), "note": note}})
	}
	read := func(run string, event operatorread.OperatorEventFull) (operatorread.OperatorEntityFull, joinruntime.Activation) {
		var raw json.RawMessage
		var entity operatorread.OperatorEntityFull
		requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": run, "entity_id": event.Deliveries[0].Target.EntityID}, &raw)
		if err := canonicaljson.DecodePreservingNumberLexemes(raw, &entity); err != nil {
			t.Fatal(err)
		}
		carrier, err := engine.StateCarrierFromPersisted(entity.Fields, entity.Bookkeeping, entity.Accumulated)
		if err != nil {
			t.Fatal(err)
		}
		joins, err := joinruntime.List(carrier.StateBuckets)
		if err != nil || len(joins) != 1 {
			t.Fatalf("join readback: %+v / %v", joins, err)
		}
		return entity, joins[0]
	}
	requireClosedProofDelivery(t, publishClosedProofEvent(t, rt, run, "batch.started", map[string]any{}))
	first := arrive(run, "a", "old", 12)
	requireClosedProofDelivery(t, first)
	_, before := read(run, first)
	fact, err := prepareServeSourceArtifact(servedRuntimeProofAuthorActivityContext(t, servedTestProcessRuntime(t, process), rt.BundleHash), rt.persistence.sourceWriter, loadWorkflowValidationBundleAt(t, next))
	if err != nil || fact.BundleHash() == rt.BundleHash {
		t.Fatalf("changed source: %v", err)
	}
	fork := requireSelectedForkExecutionRPCResult(t, rt.Endpoint, map[string]any{"source_run_id": run, "bundle_hash": fact.BundleHash(), "idempotency_key": "retained-join"})
	if fork.ForkRunStatus != "live" || fork.BundleHash != fact.BundleHash() {
		t.Fatalf("changed fork: %+v", fork)
	}
	for _, note := range []string{"old", "removed field differs"} {
		repeat := arrive(fork.ForkRunID, "a", note, 12)
		requireClosedProofDelivery(t, repeat)
		_, retained := read(fork.ForkRunID, repeat)
		if !reflect.DeepEqual(retained.Outputs, before.Outputs) {
			t.Fatalf("repeat rewrote the old member: %+v", retained.Outputs)
		}
	}
	conflict := arrive(fork.ForkRunID, "a", "old", 13)
	if len(conflict.Deliveries) != 1 || conflict.Deliveries[0].Failure == nil || conflict.Deliveries[0].Failure.Detail.Code != "join_member_conflicting_duplicate" {
		t.Fatalf("changed described field: %+v", conflict.Deliveries)
	}
	last := arrive(fork.ForkRunID, "b", "new", 13)
	requireClosedProofDelivery(t, last)
	entity, retained := read(fork.ForkRunID, last)
	want := []any{map[string]any{"total": json.Number("12")}, map[string]any{"total": json.Number("13")}}
	if !reflect.DeepEqual(retained.Outputs["a"], before.Outputs["a"]) || retained.Completed() != 2 || !retained.OutcomeFired || !reflect.DeepEqual(entity.Fields["results"], want) {
		t.Fatalf("completion did not project results without rewriting history: %+v; results=%#v", retained, entity.Fields["results"])
	}
}

func proveConnectedClosedValue(t *testing.T, backend, site string) {
	t.Helper()
	root := t.TempDir()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	const input = "order.placed: {order_id: text, detail: Detail}\n"
	const forward = "order.forwarded: {detail: Detail, raw: json}\n"
	const collect = "collector:\n  order.placed:\n"
	files := map[string]string{
		"manifest.yaml": manifest, "receiver/manifest.yaml": manifest,
		"schema.yaml":          "inputs: [order.placed]\noutputs: [order.placed]\nconnect:\n  - {event: order.placed, from: ., to: receiver}\n",
		"events.yaml":          strings.ReplaceAll(input, "Detail", "FullDetail"),
		"types.yaml":           "FullDetail: {total: integer, private_note: text}\n",
		"receiver/schema.yaml": "stages: {ready: {}}\ninputs: [order.placed]\n",
		"receiver/types.yaml":  "Detail: {total: integer}\n",
		"receiver/events.yaml": input + forward,
	}
	raw := map[string]any{"total": float64(12), "private_note": "producer-only"}
	closed := map[string]any{"total": float64(12)}
	payload := map[string]any{"order_id": "a", "detail": raw}
	want := map[string]any{"detail": closed, "raw": raw}
	captured := make(chan map[string]any, 1)
	switch site {
	case "fan_out":
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], "to: receiver}", "to: receiver, resolution: create, key_from: generated.uuid}", 1)
		files["receiver/schema.yaml"] = "instance: receiver_id\n" + files["receiver/schema.yaml"]
		files["receiver/state.yaml"] = "receiver_id: uuid\n"
		files["events.yaml"] = "order.placed: {order_id: text, detail: FullDetail, rows: [FullDetail]}\n"
		files["receiver/events.yaml"] = "order.placed: {order_id: text, receiver_id: uuid, detail: Detail, rows: [Detail]}\norder.forwarded: {detail: Detail, raw: json, binding: json, id: integer, receiver_id: uuid}\n"
		files["receiver/nodes.yaml"] = collect + "    fan_out:\n      items_from: payload.rows\n      as: line\n      identity: line.total\n      emit:\n        event: order.forwarded\n        fields: {detail: payload.detail, raw: payload.detail, binding: line, id: line.total, receiver_id: payload.receiver_id}\n"
		payload["rows"] = []any{raw}
		// The collection plan already permits the producer's full item here.
		want["binding"] = raw
		want["id"] = float64(12)
	case "compute":
		const module = "def handle(input):\n    return {\"detail\": input[\"closed\"], \"raw\": input[\"open\"]}\n"
		files["receiver/modules/echo.py"] = module
		files["receiver/tools.yaml"] = fmt.Sprintf(`echo:
  handler_type: python
  path: receiver/modules/echo.py
  abi: %s
  entry: handle
  digest: sha256:%x
  input_schema:
    type: object
    required: [closed, open]
    additionalProperties: false
    properties:
      closed: {type: object, required: [total], additionalProperties: false, properties: {total: {type: integer}}}
      open: {type: object}
  output_schema: {type: object, required: [detail, raw], properties: {detail: {type: object}, raw: {type: object}}}
  limits: {gas: 2500000000, memory_pages: 8192, output_bytes: 4096}
`, pythonmodule.ABI, sha256.Sum256([]byte(module)))
		files["receiver/nodes.yaml"] = collect + `    rules:
      - compute_module:
          module: echo
          input: {closed: payload.detail, open: payload.detail}
          into: computed.echo
      - emit:
          event: order.forwarded
          fields: {detail: computed.echo.detail, raw: computed.echo.raw}
`
	case "constructor":
		files["schema.yaml"] = "inputs: [order.placed]\noutputs: [order.placed]\nconnect:\n  - {event: order.placed, from: ., to: receiver, resolution: create, key_from: generated.uuid}\n"
		files["receiver/schema.yaml"] = "instance: receiver_id\n" + files["receiver/schema.yaml"]
		files["receiver/state.yaml"] = "receiver_id: uuid\n"
		files["receiver/events.yaml"] = input + "order.forwarded: {detail: Order, raw: json}\n"
		files["receiver/types.yaml"] += "Order: {order_id: text, detail: Detail}\n"
		files["receiver/nodes.yaml"] = collect + "    emit: {event: order.forwarded, fields: {detail: payload, raw: payload}}\n"
	case "http":
		files["receiver/events.yaml"] = input
		provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			select {
			case captured <- body:
			default:
				t.Error("HTTP activity dispatched twice")
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"ok":true}`)
		}))
		defer provider.Close()
		files["receiver/tools.yaml"] = fmt.Sprintf(`forward:
  description: Test record forwarding.
  handler_type: http
  input_schema: {type: object, required: [detail], properties: {detail: {type: object}}}
  output_schema: {type: object, properties: {ok: {type: boolean}}}
  http: {method: POST, url: %q, body: '{{input.detail}}'}
  response_success: {kind: http_status_2xx}
`, provider.URL)
		files["receiver/nodes.yaml"] = collect + "    activity: {id: forward, tool: forward, input: {detail: payload.detail}}\n"
	}
	if site != "http" {
		files["receiver/nodes.yaml"] += "readback:\n  order.forwarded: {}\n"
	}
	for path, body := range files {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), body)
	}
	requireA2PortfolioVerification(t, root)
	var held <-chan pipeline.FanOutChunkCommand
	runner := runFrom
	if site == "fan_out" {
		cut := make(chan pipeline.FanOutChunkCommand, 1)
		held = cut
		first := true
		runner = func(ctx context.Context, repo string, opts cliapp.ServeOptions) int {
			if first {
				first = false
				ctx = startupownership.WithFanOutChunkObserverForTest(ctx, func(ctx context.Context, chunk pipeline.FanOutChunkCommand) {
					select {
					case cut <- chunk:
					default:
					}
					<-ctx.Done()
				})
			}
			return runFrom(ctx, repo, opts)
		}
	}
	opts, _ := issue2564ServeHarness(t, backend, root, false)
	var persistence serveRuntimePersistence
	captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { persistence = p })
	start := func() (*serveRuntimeTestProcess, issue2564ServedFixture) {
		process := startRuntimeTestProcessWithRunner(t, repoRootForTest(), *opts, runner)
		process.waitForReadyLine()
		return process, issue2564ServedFixture{Endpoint: "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc", BundleHash: servedEventPublishFixtureBundleHash(t, root), persistence: persistence}
	}
	if held != nil {
		opts.ShutdownGrace = 2 * time.Second
	}
	process, rt := start()
	defer func() {
		if code := process.stop(); code != 0 {
			t.Errorf("serve exit=%d: %s", code, process.outputString())
		}
	}()
	runID := requireServedLiveLandingRunID(t, rt.Endpoint, rt.BundleHash, ".")
	incoming := publishClosedProofEvent(t, rt, runID, "order.placed", payload)
	requireClosedProofDelivery(t, incoming)
	if held != nil {
		select {
		case chunk := <-held:
			if chunk.Claim.Key.TriggeringDeliveryID != incoming.Deliveries[0].DeliveryID {
				t.Fatalf("held a different fan-out: %+v", chunk.Claim)
			}
		case <-time.After(servedProofPollDeadline):
			t.Fatal("fan-out never reached its native pre-commit cut")
		}
		var entity operatorread.OperatorEntityFull
		requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": incoming.Deliveries[0].Target.EntityID}, &entity)
		key, _ := entity.Fields["receiver_id"].(string)
		if _, err := uuid.Parse(key); err != nil {
			t.Fatalf("missing delivery-owned key: %#v", entity.Fields)
		}
		want["receiver_id"] = key
		if code := process.stop(); code == 0 {
			t.Fatal("held fan-out unexpectedly drained during the predecessor stop")
		}
		opts.ShutdownGrace = 0
		process, rt = start()
	}
	if site == "http" {
		select {
		case body := <-captured:
			if !reflect.DeepEqual(body, raw) {
				t.Fatalf("HTTP tool did not receive the whole record: %#v", body)
			}
		case <-time.After(servedProofPollDeadline):
			t.Fatal("HTTP tool did not execute")
		}
		return
	}
	proveClosedProofOutput(t, rt, runID, site, want)
	if held != nil {
		var page fanoutobligation.ListPage
		requireServedJSONRPCResult(t, rt.Endpoint, "run.fan_out.list", map[string]any{"run_id": runID, "limit": 10}, &page)
		if len(page.Intents) != 1 || page.Intents[0].Key.TriggeringDeliveryID != incoming.Deliveries[0].DeliveryID ||
			page.Intents[0].Status != fanoutobligation.StatusClosed || page.Intents[0].Cardinality != 1 || page.Intents[0].Cursor != 1 {
			t.Fatalf("reopened intent did not settle its one original ordinal: %+v", page)
		}
	}
}

func requireClosedProofDelivery(t *testing.T, event operatorread.OperatorEventFull) {
	t.Helper()
	if len(event.Deliveries) != 1 || event.Deliveries[0].Status != "delivered" || !event.Deliveries[0].Terminal {
		t.Fatalf("%s delivery=%+v", event.EventName, event.Deliveries)
	}
}

func publishClosedProofEvent(t *testing.T, rt issue2564ServedFixture, runID, name string, payload map[string]any) operatorread.OperatorEventFull {
	t.Helper()
	pub := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"run_id": runID, "event_name": name, "payload": payload, "idempotency_key": uuid.NewString()})
	waitServedRunDeliveryQuiescence(t, rt.persistence.deps.DeliveryStore.SummarizeRun, runID)
	var event operatorread.OperatorEventFull
	requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": pub.EventID}, &event)
	if event.EventID != pub.EventID || event.RunID != runID || event.EventName != name || !reflect.DeepEqual(event.Payload, payload) {
		t.Fatalf("stored event changed: %s %s %#v", event.EventID, event.EventName, event.Payload)
	}
	return event
}

func proveClosedProofOutput(t *testing.T, rt issue2564ServedFixture, runID, site string, want map[string]any) {
	t.Helper()
	deadline := time.Now().Add(servedProofPollDeadline)
	var page operatorread.OperatorEventListResult
	for len(page.Events) == 0 && time.Now().Before(deadline) {
		requireServedJSONRPCResult(t, rt.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 50}, &page)
		page.Events = slices.DeleteFunc(page.Events, func(event operatorread.OperatorEventFull) bool {
			return !strings.HasSuffix(event.EventName, "/order.forwarded")
		})
		time.Sleep(10 * time.Millisecond)
	}
	if len(page.Events) != 1 {
		t.Fatalf("%s published %d outputs, want one", site, len(page.Events))
	}
	got := page.Events[0].Payload
	if site == "constructor" {
		raw, _ := got["raw"].(map[string]any)
		key, _ := raw["receiver_id"].(string)
		if _, err := uuid.Parse(key); err != nil {
			t.Fatalf("open output did not retain the minted key: %+v", got)
		}
		want = map[string]any{"detail": map[string]any{"order_id": "a", "detail": want["detail"]},
			"raw": map[string]any{"order_id": "a", "detail": want["raw"], "receiver_id": key}}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s output=%#v, want %#v", site, got, want)
	}
}
