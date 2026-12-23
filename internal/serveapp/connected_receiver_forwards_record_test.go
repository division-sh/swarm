package serveapp

import (
	"bytes"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/servedparity"
)

func TestServedConnectedReceiverForwardsTypedRecordBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			for _, extra := range []bool{false, true} {
				name, detailType := "equal", "{total: integer}"
				if extra {
					name, detailType = "extra", "{total: integer, internal_note: text}"
				}
				t.Run(name, func(t *testing.T) {
					isolateCLIAPIConfigEnv(t)
					root := t.TempDir()
					const manifest = "version: 1.0.0\nplatform_version: '*'\n"
					for file, body := range map[string]string{
						"manifest.yaml":          manifest,
						"schema.yaml":            "inputs: [order.placed]\noutputs: [order.placed]\nconnect:\n  - {event: order.placed, from: ., to: receiver}\n",
						"events.yaml":            "order.placed:\n  order_id: text\n  detail: FullDetail\n",
						"types.yaml":             "FullDetail: " + detailType + "\n",
						"receiver/manifest.yaml": manifest,
						"receiver/schema.yaml":   "stages:\n  collecting: {}\ninputs: [order.placed]\n",
						"receiver/events.yaml":   "order.placed:\n  order_id: text\n  detail: Detail\norder.forwarded:\n  detail: Detail\n  raw: json\n",
						"receiver/types.yaml":    "Detail:\n  total: integer\n",
						"receiver/state.yaml":    "part: Detail?\n",
						"receiver/nodes.yaml": `collector:
  order.placed:
    emit:
      event: order.forwarded
      fields:
        detail: payload.detail
        raw: payload.detail
sink:
  order.forwarded:
    data_accumulation:
      writes:
        - {target_field: part, value: payload.detail}
`,
					} {
						writeWorkflowValidationFixtureFile(t, filepath.Join(root, file), body)
					}
					config := filepath.Join(t.TempDir(), "swarm.yaml")
					writeWorkflowValidationFixtureFile(t, config, "llm: {backend: anthropic}\n")
					var out, diagnostics bytes.Buffer
					if code := executeCLIFrom(t.Context(), root, []string{"verify", ".", "--config", config, "--portable", "--json"}, &out, &diagnostics, nil); code != 0 {
						t.Fatalf("portable verify: exit=%d, %s / %s", code, &out, &diagnostics)
					}
					t.Log("portable verify accepted the forwarded record")

					var deliveries servedRunDeliveryReader
					captureSelectedRuntimePersistence(t, func(p serveRuntimePersistence) { deliveries = p.deps.DeliveryStore.SummarizeRun })
					rt := startWorkspaceLiveGatewayProofRuntime(t, backend, root, "", nil, "127.0.0.1:0")
					detail := map[string]any{"total": float64(12)}
					if extra {
						detail["internal_note"] = "producer-only"
					}
					payload := map[string]any{"order_id": "a", "detail": detail}
					result := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{
						"event_name": "order.placed", "bundle_hash": rt.BundleHash, "idempotency_key": "forward",
						"payload": payload,
					})
					waitServedRunDeliveryQuiescence(t, deliveries, result.RunID)
					var stored operatorread.OperatorEventFull
					requireServedJSONRPCResult(t, rt.Endpoint, "event.get", map[string]any{"event_id": result.EventID}, &stored)
					if !reflect.DeepEqual(stored.Payload, payload) {
						t.Fatalf("stored source payload = %#v, want %#v", stored.Payload, payload)
					}
					if len(stored.Deliveries) == 1 && stored.Deliveries[0].Failure != nil {
						t.Fatalf("verified input delivery failed: %+v", *stored.Deliveries[0].Failure)
					}
					if len(stored.Deliveries) != 1 || stored.Deliveries[0].Status != "delivered" || len(stored.DeadLetters) != 0 {
						t.Fatalf("verified input did not settle once without dead letters: %+v", stored)
					}
					var forwarded operatorread.OperatorEventListResult
					requireServedJSONRPCResult(t, rt.Endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": result.RunID}, "limit": 10}, &forwarded)
					collector, err := identity.ParseExecutableNode("receiver", "collector")
					if err != nil {
						t.Fatal(err)
					}
					want := map[string]any{"total": float64(12)}
					count := 0
					for _, event := range forwarded.Events {
						if event.SourceEventID == result.EventID && event.Source == collector.Key() {
							count++
							if !reflect.DeepEqual(event.Payload, map[string]any{"detail": want, "raw": detail}) {
								t.Fatalf("forwarded payload = %#v, want detail %#v", event.Payload, want)
							}
						}
					}
					if count != 1 || forwarded.NextCursor != "" {
						t.Fatalf("exact forwarded events = %d, want 1: %+v", count, forwarded)
					}
					var entity operatorread.OperatorEntityFull
					requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": result.RunID, "entity_id": flowidentity.EntityID("receiver")}, &entity)
					if !reflect.DeepEqual(entity.Fields["part"], want) {
						t.Fatalf("forwarded consumer part = %#v, want %#v", entity.Fields["part"], want)
					}
				})
			}
		})
	}
}
