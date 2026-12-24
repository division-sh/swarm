package serveapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
)

func servedForkWebhook(t *testing.T) (string, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "flow")
	writeForkWebhookSource(t, root)
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	store, err := credentials.NewFileStore(credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "settled-fork-fixture"
	if err := store.Set(t.Context(), "simple.webhook_signing_secret", secret); err != nil {
		t.Fatal(err)
	}
	return root, secret
}

func writeForkWebhookSource(t *testing.T, root string) {
	t.Helper()
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	for name, body := range map[string]string{
		"manifest.yaml": manifest, "state.yaml": "seen: 0\n",
		"schema.yaml":          "stages: []\ninputs: [inbound.simple.raw]\noutputs: [message.seen]\n",
		"events.yaml":          "message.seen:\n",
		"simple/manifest.yaml": manifest,
		"simple/trigger.yaml":  "transport: webhook\npayload_object_required: true\nsecret: {required: true}\nsignature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}\ndelivery_id: {json_path: $.delivery_id, required: true}\nevent_type: {literal: update, required: true}\nevent_name: {literal: raw}\n",
		"nodes.yaml":           "observer:\n  inbound.simple.raw:\n    data_accumulation:\n      writes: [{target_field: seen, value: state.seen + 1}]\n    emit: {event: message.seen}\n",
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), body)
	}
}

func proveServedSettledNamedFork(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root, secret := servedForkWebhook(t)
			_, start := clockDeploymentHarness(t, backend, root)
			process, rt := start()
			defer func() {
				if code := process.stop(); code != 0 {
					t.Errorf("serve exit=%d: %s", code, process.outputString())
				}
			}()
			post := func(key string) (string, string) {
				url := strings.TrimSuffix(rt.Endpoint, "/v1/rpc") + "/webhooks/flow/simple"
				status, body := a9PostSignedRawIngress(t, url, secret, fmt.Sprintf(`{"delivery_id":%q}`, key))
				var receipt struct {
					RunID string   `json:"run_id"`
					IDs   []string `json:"event_ids"`
				}
				if err := json.Unmarshal(body, &receipt); err != nil || status != http.StatusAccepted || len(receipt.IDs) != 1 {
					t.Fatalf("webhook %s=%d %s: %v", key, status, body, err)
				}
				for deadline := time.Now().Add(servedProofPollDeadline); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
					raw := servedClockEvents(t, rt.Endpoint, receipt.RunID, "inbound.simple.raw")
					for _, out := range servedClockEvents(t, rt.Endpoint, receipt.RunID, "message.seen") {
						for _, in := range raw {
							if in.EventID == receipt.IDs[0] && out.SourceEventID == in.EventID && len(in.Deliveries) == 1 &&
								in.Deliveries[0].Terminal && in.Deliveries[0].Status == "delivered" && len(out.Deliveries) == 0 {
								return receipt.RunID, out.EventID
							}
						}
					}
				}
				t.Fatalf("webhook %s did not settle with its reply", key)
				return "", ""
			}
			count := func(runID string) any {
				var entity operatorread.OperatorEntityFull
				requireServedJSONRPCResult(t, rt.Endpoint, "entity.get", map[string]any{"run_id": runID, "entity_id": runID}, &entity)
				return entity.Fields["seen"]
			}
			source, point := post("first")
			if later, _ := post("later"); later != source || count(source) != float64(2) {
				t.Fatal("later message did not update only the source")
			}
			out, diagnostics, code := runServedCLICommand(t, rt.Endpoint, []string{"run", "fork", source, "--at-event", point, "--json"})
			var fork apiv1.RunForkExecutionResult
			if code != 0 || json.Unmarshal([]byte(out), &fork) != nil || fork.ForkEventID != point ||
				fork.SourceRunStatus != "paused" || fork.ForkRunStatus != "live" || fork.SourceFrozen {
				t.Fatalf("settled named fork: exit %d: %s / %s", code, out, diagnostics)
			}
			if got := count(fork.ForkRunID); got != float64(1) || len(servedClockEvents(t, rt.Endpoint, fork.ForkRunID, "message.seen")) != 0 {
				t.Fatalf("fork did not conserve the cut without replay: seen=%v", got)
			}
			if _, errOut, code := runServedCLICommand(t, rt.Endpoint, []string{"run", "fork", fork.ForkRunID, "--at-event", point}); code != 5 || !strings.HasPrefix(errOut, apiv1.EventNotFoundCode+":") {
				t.Fatalf("foreign point was not refused: exit %d: %s", code, errOut)
			}
			landed, foreign := post("after")
			if landed != fork.ForkRunID || count(landed) != float64(2) || count(source) != float64(2) {
				t.Fatal("foreign point affected the live fork, or post-cut delivery changed the parked source")
			}
			out, diagnostics, code = runServedCLICommand(t, rt.Endpoint, []string{"run", "fork", source, "--at-event", foreign})
			if code != 5 || out != "" || !strings.HasPrefix(diagnostics, apiv1.EventNotFoundCode+":") ||
				!strings.HasSuffix(diagnostics, "Run "+landed+" was not paused by this command.\n") || strings.Contains(diagnostics, "Run "+source+" was") {
				t.Fatalf("older-source refusal did not report the message landing: exit=%d, stdout=%q, stderr=%q", code, out, diagnostics)
			}
		})
	}
}
