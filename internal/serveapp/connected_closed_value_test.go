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
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/fanoutobligation"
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
	opts, start := lifecycleRestartHarnessWithRunner(t, backend, root, runner)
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
	send := func(name string, payload map[string]any) operatorread.OperatorEventFull {
		t.Helper()
		publication := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"run_id": runID, "event_name": name, "payload": payload, "idempotency_key": uuid.NewString()})
		waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, runID)
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": publication.EventID}, &event)
		if event.EventID != publication.EventID || event.RunID != runID || event.EventName != name || !reflect.DeepEqual(event.Payload, payload) {
			t.Fatalf("stored event changed: %s %s %#v", event.EventID, event.EventName, event.Payload)
		}
		return event
	}
	incoming := send("order.placed", payload)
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

func proveClosedProofOutput(t *testing.T, rt servedControlProofRuntime, runID, site string, want map[string]any) {
	t.Helper()
	deadline := time.Now().Add(servedProofPollDeadline)
	for {
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, rt.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": runID}, "limit": 50}, &page)
		found := 0
		for _, event := range page.Events {
			if !strings.HasSuffix(event.EventName, "/order.forwarded") {
				continue
			}
			if site == "constructor" {
				raw := event.Payload["raw"].(map[string]any)
				key, _ := raw["receiver_id"].(string)
				if _, err := uuid.Parse(key); err != nil {
					t.Fatalf("open output did not retain the minted key: %+v", event.Payload)
				}
				want = map[string]any{"detail": map[string]any{"order_id": "a", "detail": want["detail"]},
					"raw": map[string]any{"order_id": "a", "detail": want["raw"], "receiver_id": key}}
			}
			if !reflect.DeepEqual(event.Payload, want) {
				t.Fatalf("%s output=%#v, want %#v", site, event.Payload, want)
			}
			found++
		}
		if found > 1 {
			t.Fatalf("%s published %d outputs, want one", site, found)
		}
		if found == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s output did not publish: %+v", site, page)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
