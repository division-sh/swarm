package serveapp

import (
	"bytes"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/servedparity"
)

func TestServedConnectedReceiverTypedRecordsBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			root := t.TempDir()
			const manifest = "version: 1.0.0\nplatform_version: '*'\n"
			for file, body := range map[string]string{
				"manifest.yaml":          manifest,
				"schema.yaml":            "inputs: [order.placed]\noutputs: [order.placed]\nconnect:\n  - {event: order.placed, from: ., to: receiver}\n",
				"events.yaml":            "order.placed:\n  order_id: text\n  detail: FullDetail\n  details: map[text]FullDetail\n  customer_id: text\n",
				"types.yaml":             "FullDetail:\n  total: integer\n  internal_note: text\n",
				"receiver/manifest.yaml": manifest,
				"receiver/schema.yaml":   "stages:\n  collecting: {}\ninputs: [order.placed]\n",
				"receiver/events.yaml":   "order.placed:\n  _embed: [Order]\n",
				"receiver/types.yaml":    "Order:\n  order_id: text\n  detail: Detail\n  details: map[text]Detail\nDetail:\n  total: integer\n",
				"receiver/state.yaml":    "items: [Order]\nrecord: Order?\npart: Detail?\nparts: map[text]Detail\nraw: json?\nraw_details: json?\n",
				"receiver/nodes.yaml": `collector:
  order.placed:
    accumulate: {target: items, key: order_id}
    data_accumulation:
      writes:
        - {target_field: record, value: payload}
        - {target_field: part, value: payload.detail}
        - {op: set, target: state.parts, key: payload.order_id, value: payload.detail}
        - {target_field: raw, value: payload.detail}
        - {target_field: raw_details, value: payload.details}
`,
			} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, file), body)
			}
			if backend == servedparity.BackendDefaultSQLite {
				config := filepath.Join(t.TempDir(), "swarm.yaml")
				writeWorkflowValidationFixtureFile(t, config, "llm: {backend: anthropic}\n")
				for _, location := range []string{filepath.Join(root, "receiver"), root} {
					var out, diagnostics bytes.Buffer
					if code := executeCLIFrom(t.Context(), location, []string{"verify", ".", "--config", config, "--portable", "--json"}, &out, &diagnostics, nil); code != 0 {
						t.Fatalf("portable verify of %s: exit=%d, %s / %s", filepath.Base(location), code, &out, &diagnostics)
					}
				}
				t.Log("standalone and composed portable verify accepted the typed map")
			}
			part := map[string]any{"total": float64(12)}
			record := map[string]any{"order_id": "same-order", "detail": part, "details": map[string]any{"first": part}}
			t.Run("standalone", func(t *testing.T) {
				var deliveries servedRunDeliveryReader
				captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { deliveries = p.deps.DeliveryStore.SummarizeRun })
				rt := startWorkspaceLiveGatewayProofRuntime(t, backend, filepath.Join(root, "receiver"), "", nil, "127.0.0.1:0")
				result := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
					"event_name": "order.placed", "bundle_hash": rt.BundleHash,
					"payload": record, "idempotency_key": "receiver-standalone",
				})
				waitServedRunDeliveryQuiescence(t, deliveries, result.RunID)
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": result.RunID, "entity_id": result.RunID}, &entity)
				requireReceiverRecordFields(t, entity, record, part, part)
				if !reflect.DeepEqual(entity.Fields["raw_details"], record["details"]) {
					t.Fatalf("standalone JSON details: %#v", entity.Fields["raw_details"])
				}
			})
			var deliveries servedRunDeliveryReader
			captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { deliveries = p.deps.DeliveryStore.SummarizeRun })
			rt := startWorkspaceLiveGatewayProofRuntime(t, backend, root, "", nil, "127.0.0.1:0")
			var runID string
			for i, extra := range []string{"original", "changed"} {
				params := map[string]any{
					"event_name": "order.placed", "bundle_hash": rt.BundleHash,
					"idempotency_key": fmt.Sprintf("receiver-record-%d", i),
					"payload": map[string]any{"order_id": "same-order", "customer_id": extra,
						"detail":  map[string]any{"total": 12, "internal_note": extra},
						"details": map[string]any{"first": map[string]any{"total": 12, "internal_note": extra}}},
				}
				if runID != "" {
					params["run_id"] = runID
				}
				result := requireServedEventPublishRPCResult(t, rt.Endpoint, params)
				if runID != "" && result.RunID != runID {
					t.Fatal("duplicate did not reuse the run")
				}
				runID = result.RunID
				waitServedRunDeliveryQuiescence(t, deliveries, runID)
				var stored operatorread.OperatorEventFull
				requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": result.EventID}, &stored)
				detail, _ := stored.Payload["detail"].(map[string]any)
				details, _ := stored.Payload["details"].(map[string]any)
				if len(stored.Deliveries) == 1 && stored.Deliveries[0].Failure != nil {
					t.Fatalf("event %d delivery failed: %+v", i, *stored.Deliveries[0].Failure)
				}
				if stored.Payload["customer_id"] != extra || detail["internal_note"] != extra ||
					!reflect.DeepEqual(details["first"], map[string]any{"total": float64(12), "internal_note": extra}) ||
					len(stored.Deliveries) != 1 || stored.Deliveries[0].Status != "delivered" {
					t.Fatalf("event %d lost payload or exact successful delivery: %+v", i, stored)
				}
			}
			var entity operatorread.OperatorEntityFull
			requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": flowidentity.EntityID("receiver")}, &entity)
			raw := map[string]any{"total": float64(12), "internal_note": "original"}
			requireReceiverRecordFields(t, entity, record, part, raw)
			if want := (map[string]any{"first": raw}); !reflect.DeepEqual(entity.Fields["raw_details"], want) {
				t.Fatalf("JSON details = %#v, want %#v", entity.Fields["raw_details"], want)
			}
		})
	}
}

func requireReceiverRecordFields(t *testing.T, entity operatorread.OperatorEntityFull, record, part, raw map[string]any) {
	t.Helper()
	for field, want := range map[string]any{
		"items": []any{record}, "record": record, "part": part,
		"parts": map[string]any{"same-order": part}, "raw": raw,
	} {
		if !reflect.DeepEqual(entity.Fields[field], want) {
			t.Fatalf("stored %s = %#v, want %#v", field, entity.Fields[field], want)
		}
	}
}
