package serveapp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
)

func TestServedUnusedInboundBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "unused")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), `stages: []
inputs: [inbound.github.issue_opened, inbound.github.issue_comment_created, inbound.slack.app_mention, inbound.stripe.raw, inbound.dynamic.taken, inbound.fixed.taken]
outputs: [issue.received]
`)
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "events.yaml"), "issue.received:\n  title: text\n")
			writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), `receiver:
  inbound.github.issue_opened:
    emit: {event: issue.received, fields: {title: payload.title}}
  issue.received: {guard: true}
  inbound.github.issue_comment_created: {guard: true}
  inbound.slack.app_mention: {guard: true}
  inbound.dynamic.taken: {guard: true}
  inbound.fixed.taken: {guard: true}
`)
			for name, declaration := range map[string]string{"dynamic": "template: '{event_type}'", "fixed": "literal: raw"} {
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, name, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
				trigger := `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {json_path: $.type, required: true}
event_name: {` + declaration + "}\n"
				if name == "fixed" {
					trigger += `normalized_events:
  - event: taken
    fields:
      delivery_id: {from: delivery_id, schema: {type: string}}
    when: {one_of: {type: [taken]}}
`
				}
				writeWorkflowValidationFixtureFile(t, filepath.Join(root, name, "trigger.yaml"), trigger)
			}
			const secret = "unused-inbound-fixture"
			path := filepath.Join(t.TempDir(), "credentials.json")
			t.Setenv("SWARM_CREDENTIALS_FILE", path)
			file, err := credentials.NewFileStore(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"github", "slack", "stripe", "fixed", "dynamic"} {
				if name != "fixed" && name != "dynamic" {
					if _, err := packartifact.ImportEmbeddedPack(root, name, packfixture.EmbeddedBase(t)); err != nil {
						t.Fatal(err)
					}
				}
				if err := file.Set(t.Context(), name+".webhook_signing_secret", secret); err != nil {
					t.Fatal(err)
				}
			}
			opts, start := clockDeploymentHarness(t, backend, root)
			// #3333: hold the committed issue at dispatch, not at authentication or storage.
			dispatchDone := make(chan string, 1)
			opts.TestLifecycleProbe = issue2564H2CompletionObserver(func(ctx context.Context, signal lifecycleprobe.Signal) {
				if signal.Kind != lifecycleprobe.PostCommitDispatchStarted || signal.EventType != "inbound.github.issue_opened" {
					return
				}
				timer := time.NewTimer(15 * time.Second)
				defer timer.Stop()
				select {
				case <-timer.C:
					dispatchDone <- signal.EventID
				case <-ctx.Done():
					t.Error("acknowledgement canceled the committed issue")
				}
			})
			var inbound inboundpublication.Runner
			fault := &a9InboundCommitResponseFault{mode: "before_commit"}
			previous := projectRuntimePersistenceForServe
			projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
				p := previous(owner)
				inbound = p.deps.InboundStore
				fault.Runner = inbound
				p.deps.InboundStore = fault
				return p
			}
			t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
			process, served := start()
			t.Cleanup(func() {
				if code := process.stop(); code != 0 {
					t.Errorf("serve shutdown %d", code)
				}
			})
			run := requireServedLandingRun(t, servedTestProcessRuntime(t, process), ".").RunID
			base := strings.TrimSuffix(served.Endpoint, "/v1/rpc")
			markers := map[string]bool{}
			const issue = `"repository":{"owner":{"login":"example"},"name":"demo"},"issue":{"number":7,"title":"hello"}`
			const opened = `"action":"opened",` + issue
			const comment = `"action":"created","comment":{"body":"hello","user":{"type":"User"}},"sender":{"type":"User"},` + issue
			const app = `"installation":{"id":12},`
			for _, item := range []struct{ provider, id, kind, body, raw, taken string }{
				{"github", "gh-ping", "ping", `{"zen":"hello"}`, "raw.ping", ""},
				{"stripe", "evt_unused", "", `{"id":"evt_unused","type":"test.unused"}`, "raw", ""},
				{"github", "gh-push", "push", `{"ref":"refs/heads/main"}`, "raw.push", ""},
				{"github", "gh-closed", "issues", `{"action":"closed"}`, "raw.issues", ""},
				{"github", "gh-labeled", "issues", `{"action":"labeled"}`, "raw.issues", ""},
				{"github", "gh-issue", "issues", "{" + app + opened + "}", "raw.issues", "issue_opened"},
				{"github", "gh-comment", "issue_comment", "{" + app + comment + "}", "raw.issue_comment", "issue_comment_created"},
				{"github", "repo-issue", "issues", "{" + opened + "}", "raw.issues", ""},
				{"github", "repo-comment", "issue_comment", "{" + comment + "}", "raw.issue_comment", ""},
				{"slack", "sl-message", "", `{"type":"event_callback","event_id":"sl-message","event":{"type":"message","text":"hello"}}`, "message", ""},
				{"slack", "sl-reaction", "", `{"type":"event_callback","event_id":"sl-reaction","event":{"type":"reaction_added"}}`, "reaction_added", ""},
				{"slack", "sl-mention", "", `{"type":"event_callback","event_id":"sl-mention","event":{"type":"app_mention","text":"hello"}}`, "app_mention", "app_mention"},
				{"dynamic", "dynamic-1", "", `{"delivery_id":"dynamic-1","type":"other"}`, "other", ""},
				{"dynamic", "dynamic-2", "", `{"delivery_id":"dynamic-2","type":"taken"}`, "taken", "taken"},
				{"fixed", "fixed-1", "", `{"delivery_id":"fixed-1","type":"other"}`, "raw", ""},
				{"fixed", "fixed-2", "", `{"delivery_id":"fixed-2","type":"taken"}`, "raw", "taken"},
			} {
				headers := map[string]string{}
				mac := hmac.New(sha256.New, []byte(secret))
				switch item.provider {
				case "github":
					_, _ = mac.Write([]byte(item.body))
					headers["X-GitHub-Delivery"], headers["X-GitHub-Event"] = item.id, item.kind
					headers["X-Hub-Signature-256"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
				case "slack":
					ts := strconv.FormatInt(time.Now().Unix(), 10)
					headers["X-Slack-Request-Timestamp"] = ts
					if item.id == "sl-message" {
						_, _ = mac.Write([]byte("v0:" + ts + ":{"))
						headers["X-Slack-Signature"] = "v0=" + hex.EncodeToString(mac.Sum(nil))
						if status, _ := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte("{"), headers); status != http.StatusBadRequest {
							t.Errorf("invalid JSON status=%d", status)
						}
						mac.Reset()
					}
					_, _ = mac.Write([]byte("v0:" + ts + ":" + item.body))
					headers["X-Slack-Signature"] = "v0=" + hex.EncodeToString(mac.Sum(nil))
				case "stripe":
					headers = signedInboundAdmissionProviderHeaders(t, item.provider, secret, base, []byte(item.body), headers)
				default:
					_, _ = mac.Write([]byte(item.body))
					headers["X-Signature"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
				}
				if item.id == "gh-ping" {
					signature := headers["X-Hub-Signature-256"]
					headers["X-Hub-Signature-256"] = "sha256=invalid"
					if status, _ := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte(item.body), headers); status < 400 || status >= 500 {
						t.Errorf("wrong signature status=%d", status)
					}
					headers["X-Hub-Signature-256"] = signature
					delete(headers, "X-GitHub-Delivery")
					if status, _ := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte(item.body), headers); status != http.StatusBadRequest {
						t.Errorf("missing ID status=%d", status)
					}
					headers["X-GitHub-Delivery"] = item.id
					if status, _ := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte(item.body), headers); status != http.StatusServiceUnavailable || !fault.fired.Load() {
						t.Errorf("failed commit status=%d", status)
					}
				}
				started := time.Now()
				status, body := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte(item.body), headers)
				if elapsed := time.Since(started); item.id == "gh-issue" && elapsed >= 2*time.Second {
					t.Errorf("GitHub acknowledgement took %s, want under 2s", elapsed)
				}
				record, found, err := inbound.LoadInboundPublicationByIdentity(t.Context(), inboundpublication.Identity{RunID: run, Provider: item.provider, ProviderEventID: item.id})
				if err != nil {
					t.Fatal(err)
				}
				if status != http.StatusAccepted || !found {
					t.Errorf("%s status=%d receipt=%t: %s", item.id, status, found, body)
					continue
				}
				markers[record.MarkerEventID] = true
				duplicate, repeat := sendInboundAdmissionSupportedRequest(t, base, "unused", item.provider, []byte(item.body), headers)
				if duplicate != http.StatusOK || !strings.Contains(repeat, record.PublicationID) || !strings.Contains(repeat, `"status":"duplicate"`) {
					t.Errorf("%s repeat=%d %s", item.id, duplicate, repeat)
				}
				want := []string{item.raw}
				if item.taken != "" && item.raw != item.taken {
					want = append(want, item.taken)
				}
				if len(record.Events) != len(want) {
					t.Errorf("%s output names %v, want %v", item.id, record.EventNames(), want)
					continue
				}
				for i, child := range record.Events {
					name := fmt.Sprintf("inbound.%s.%s", item.provider, want[i])
					if name == "inbound.github.issue_opened" {
						select {
						case held := <-dispatchDone:
							if held != child.EventID {
								t.Errorf("held %s, want %s", held, child.EventID)
							}
						case <-time.After(20 * time.Second):
							t.Fatal("missing held GitHub dispatch")
						}
					}
					if want[i] == item.taken {
						a9RequireRootIngressSettlement(t, served.Endpoint, run, child.EventID)
					}
					var matches int
					for _, evt := range servedClockEvents(t, served.Endpoint, run, name) {
						if evt.EventID != child.EventID {
							continue
						}
						matches++
						if len(evt.DeadLetters) != 0 || child.RecipientCount != len(evt.Deliveries) || (want[i] == item.taken && len(evt.Deliveries) != 1) ||
							(want[i] != item.taken && (len(evt.Deliveries) != 0 || evt.NoDelivery == nil || evt.NoDelivery.Reason != "no_subscriber_by_design")) {
							t.Errorf("%s unexpected settlement: %+v", item.id, evt)
						}
					}
					if matches != 1 || child.EventName != name {
						t.Errorf("%s expected one %s, got %d", item.id, name, matches)
					}
				}
			}
			results := servedClockEvents(t, served.Endpoint, run, "issue.received")
			if len(results) != 1 || results[0].Payload["title"] != "hello" {
				t.Errorf("expected exactly one GitHub outcome: %+v", results)
			}
			for _, marker := range servedClockEvents(t, served.Endpoint, run, "platform.inbound_recorded") {
				if !markers[marker.EventID] {
					t.Errorf("unexpected or repeated inbound marker: %s", marker.EventID)
				}
				delete(markers, marker.EventID)
			}
			if len(markers) != 0 {
				t.Errorf("missing inbound markers: %v", markers)
			}
			var logs operatorread.OperatorRuntimeLogListResult
			requireServedJSONRPCResult(t, served.Endpoint, "runtime.logs", map[string]any{"component": "inbound-gateway", "limit": 100}, &logs)
			omissions := map[string]int{}
			for _, row := range logs.Logs {
				detail := row.CanonicalDetail
				if row.Action == "normalized_required_field_missing" && detail["provider"] == "github" && detail["field"] == "installation_id" {
					omissions[fmt.Sprint(detail["event"])]++
				}
			}
			if omissions["inbound.github.issue_opened"] != 1 || omissions["inbound.github.issue_comment_created"] != 1 {
				t.Errorf("missing required-field logs: %v", omissions)
			}
			output := issue2394SurfaceCLI(t, servedControlProofRuntime{Endpoint: served.Endpoint}, "logs", "--component", "inbound-gateway", "--level", "warn", "--limit", "100")
			for _, name := range []string{"inbound.github.issue_opened", "inbound.github.issue_comment_created"} {
				if strings.Count(output, "github: "+name+" omitted: missing installation_id") != 1 {
					t.Errorf("swarm logs lost %s or its missing field: %s", name, output)
				}
			}
		})
	}
}
