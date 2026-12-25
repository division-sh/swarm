package serveapp

import (
	"bytes"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

// A nil value leaves the fixture's file out.
func writeForwardedRecordProject(t *testing.T, change map[string]*string) string {
	t.Helper()
	root := t.TempDir()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	files := map[string]string{
		"manifest.yaml":          manifest,
		"schema.yaml":            "inputs: [order.placed]\noutputs: [order.placed]\nconnect:\n  - {event: order.placed, from: ., to: receiver}\n",
		"events.yaml":            "order.placed:\n  order_id: text\n  detail: FullDetail\n",
		"types.yaml":             "FullDetail: {total: integer}\n",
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
	}
	for file, body := range change {
		if delete(files, file); body != nil {
			files[file] = *body
		}
	}
	for file, body := range files {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, file), body)
	}
	return root
}

func TestServedConnectedReceiverForwardsTypedRecordBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		t.Run(string(backend), func(t *testing.T) {
			extraType := "FullDetail: {total: integer, internal_note: text}\n"
			for _, row := range []struct {
				name   string
				change map[string]*string
			}{
				{"equal", nil},
				{"extra", map[string]*string{"types.yaml": &extraType}},
				{"silent_sender", map[string]*string{"events.yaml": nil, "types.yaml": nil}},
			} {
				t.Run(row.name, func(t *testing.T) {
					isolateCLIAPIConfigEnv(t)
					root := writeForwardedRecordProject(t, row.change)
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
					if row.name == "extra" {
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

func TestPortableVerifyRefusesUnfitConnectedEvent(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	wrongType, optional := "FullDetail: {total: text}\n", "FullDetail: {total: 'integer?'}\n"
	undescribed := "order.forwarded:\n  detail: Detail\n  raw: json\n"
	const mismatch = "connected event field payload.detail.total from order.placed (events.yaml) does not satisfy receiver receiver/order.placed (receiver/events.yaml)"
	for name, row := range map[string]struct {
		change map[string]*string
		want   string
	}{
		"wrong_type":                {map[string]*string{"types.yaml": &wrongType}, mismatch},
		"optional_sender":           {map[string]*string{"types.yaml": &optional}, mismatch},
		"neither_side_describes_it": {map[string]*string{"events.yaml": nil, "types.yaml": nil, "receiver/events.yaml": &undescribed}, "refers to an undeclared event; declare the event in this flow"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			code := executeCLIFrom(t.Context(), writeForwardedRecordProject(t, row.change), []string{"verify", "--portable"}, &out, &out, nil)
			if code != 2 || !strings.Contains(out.String(), row.want) {
				t.Fatalf("verify exit=%d, want 2 with %q:\n%s", code, row.want, &out)
			}
		})
	}
}

func TestServedConnectedAgentReceivesWholeMessageBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			types := "FullDetail: {total: integer, internal_note: text}\n"
			agents := "reader:\n  role: reader\n  model: regular\n  subscriptions: [order.placed]\n  intent: {inline: 'Read the order.'}\n"
			root := writeForwardedRecordProject(t, map[string]*string{"types.yaml": &types, "receiver/agents.yaml": &agents})
			shown := make(chan string, 1)
			model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "synthetic-reader-key", func(request llmapi.Request) (llmapi.Reply, error) {
				select {
				case shown <- string(request.Body):
				default:
				}
				return llmapi.Reply{ID: "read", Model: "deepseek-flash", Text: "Read.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
			})
			setDoctorProviderSecret(t, "OPENAI_COMPATIBLE_API_KEY", "synthetic-reader-key")
			opts, start := clockDeploymentHarness(t, backend, root)
			configureProviderJourneyLLM(t, opts.ConfigPath, "openai_compatible", model.URL, "deepseek-flash")
			_, served := start()
			requireServedEventPublishRPCResult(t, served.Endpoint, map[string]any{
				"event_name": "order.placed", "bundle_hash": served.BundleHash, "idempotency_key": "whole",
				"payload": map[string]any{"order_id": "a", "detail": map[string]any{"total": 12, "internal_note": "producer-only"}},
			})
			select {
			case request := <-shown:
				if !strings.Contains(request, "internal_note") || !strings.Contains(request, "producer-only") {
					t.Fatalf("the agent did not get the undescribed field: %s", request)
				}
			case <-time.After(servedProofPollDeadline):
				t.Fatal("the connected agent was never called")
			}
		})
	}
}
