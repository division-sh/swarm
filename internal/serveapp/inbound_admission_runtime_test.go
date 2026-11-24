package serveapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
)

func TestInboundAdmissionSupportedSurfacePolicyMatrixSQLiteAndPostgres(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runInboundAdmissionSupportedSurfacePolicyMatrix(t, backend)
		})
	}
}

func TestInboundShopifyProviderBodyEventPathVerifiesThroughCLI(t *testing.T) {
	verifyShopifyMappingThroughCLI(t, []string{"order_received"}, `
normalized_events:
  - event: order_received
    fields:
      order_id: {from: event.id, schema: {type: integer}}
`, "")
}

func TestInboundShopifyDisjointValueRulesVerifyThroughCLI(t *testing.T) {
	for _, tc := range []struct {
		name, paid, other string
	}{
		{"equals_equals", "equals: {status: paid}", "equals: {status: pending}"},
		{"equals_one_of", "equals: {status: paid}", "one_of: {status: [pending, cancelled]}"},
		{"one_of_one_of", "one_of: {status: [paid, refunded]}", "one_of: {status: [pending, cancelled]}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verifyShopifyMappingThroughCLI(t, []string{"order_paid", "order_pending"}, fmt.Sprintf(`
normalized_events:
  - event: order_paid
    fields: {order_id: {from: id, schema: {type: integer}}}
    when: {%s}
  - event: order_pending
    fields: {order_id: {from: id, schema: {type: integer}}}
    when: {%s}
`, tc.paid, tc.other), "")
		})
	}
}

func TestInboundShopifyHeaderEventTypeRulesVerifyThroughCLI(t *testing.T) {
	for _, tc := range []struct {
		name, first, second, wantError string
	}{
		{"noncanonical", "event_type: orders/create", "event_type: orders_updated", `stored form "orders_create"`},
		{"distinct", "event_type: orders_create", "event_type: orders_updated", ""},
		{"same", "event_type: orders_create", "event_type: orders_create", "can match the same payload"},
		{"omitted", "event_type: orders_create", "exists: [id]", "can match the same payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verifyShopifyMappingThroughCLI(t, []string{"order_created", "order_updated"}, fmt.Sprintf(`
normalized_events:
  - event: order_created
    fields: {order_id: {from: id, schema: {type: integer}}}
    when: {%s}
  - event: order_updated
    fields: {order_id: {from: id, schema: {type: integer}}}
    when: {%s}
`, tc.first, tc.second), tc.wantError)
		})
	}
}

func verifyShopifyMappingThroughCLI(t *testing.T, events []string, mapping, wantError string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	root := filepath.Join(t.TempDir(), "shopify-mapping")
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	var inputs, nodes strings.Builder
	inputs.WriteString("stages: []\ninputs:\n  - inbound.shopify.raw\n")
	nodes.WriteString("receiver:\n")
	for _, event := range events {
		fmt.Fprintf(&inputs, "  - inbound.shopify.%s\n", event)
		fmt.Fprintf(&nodes, "  inbound.shopify.%s: {}\n", event)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "schema.yaml"), inputs.String())
	writeWorkflowValidationFixtureFile(t, filepath.Join(root, "nodes.yaml"), nodes.String())
	if _, err := packartifact.ImportEmbeddedPack(root, "shopify", packfixture.EmbeddedBase(t)); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(root, "shopify", "manifest.yaml")
	body, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, manifest, strings.Replace(string(body), "emit_events: [raw]", "emit_events: [raw, "+strings.Join(events, ", ")+"]", 1))
	trigger := filepath.Join(root, "shopify", "trigger.yaml")
	body, err = os.ReadFile(trigger)
	if err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, trigger, string(body)+mapping)
	var stdout, stderr bytes.Buffer
	code := executeCLIFrom(t.Context(), repoRootForTest(), []string{"verify", root, "--portable"}, &stdout, &stderr, nil)
	if wantError != "" {
		if code == 0 || !strings.Contains(stdout.String()+stderr.String(), wantError) {
			t.Fatalf("Shopify mapping verify exit=%d, want refusal naming %q: %s%s", code, wantError, &stdout, &stderr)
		}
	} else if code != 0 {
		t.Fatalf("Shopify provider-body mapping verify exit=%d: %s%s", code, &stdout, &stderr)
	}
}

func TestPrivateScenarioProviderPublicationResolvesTemplatedRawName(t *testing.T) {
	ctx, err := scenarioexecution.WithPrivateHostScope(t.Context(), "ab983bda-f736-434a-9766-ab923b69d8f8")
	if err != nil {
		t.Fatal(err)
	}
	const eventName = "inbound.github.issue_opened"
	payload := map[string]any{"installation_id": 1, "repository_owner": "example", "repository_name": "demo", "issue_number": 2, "title": "Synthetic issue"}
	delivery, _, handled, err := packfixture.TriggerCatalog(t).IssuePrivateTestPublication(ctx, "bundle-v2:sha256:"+strings.Repeat("a", 64),
		".", "fixture-receipt", eventName, "", payload, time.Now())
	if !handled || err != nil {
		t.Fatalf("private GitHub issue_opened publication handled=%t: %v", handled, err)
	}
	if len(delivery.Events) != 2 || delivery.Events[0].Name != "inbound.github.raw.issue_opened" ||
		string(delivery.Events[1].Name) != eventName || delivery.Events[1].Payload["title"] != payload["title"] {
		t.Fatalf("private GitHub publication lost its exact raw/typed pair: %+v", delivery.Events)
	}
}

func TestInboundAdmissionSupportedSurfaceStartupFailuresSQLiteAndPostgres(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			isolateCLIAPIConfigEnv(t)
			var postgresStore *store.PostgresStore
			var postgresDSN string
			if backend == "postgres" {
				dsn, _, cleanup := testutil.StartPostgres(t)
				recordServePostgresFixture(t, dsn)
				postgresDSN = dsn
				t.Cleanup(cleanup)
				oldBuildStores := buildStoresForServe
				oldWorkspace := cliapp.ConfiguredWorkspaceLifecycleForServe
				buildStoresForServe = func(ctx context.Context, selection storebackend.Selection, cfg *config.Config, bootCheck ...*selectedStoreBootCheck) (*selectedStoreOwner, error) {
					if firstBootCheckInput(bootCheck) != nil {
						// Return the authored refusal through serve's ordinary error path.
						return buildStores(ctx, selection, cfg, bootCheck...)
					}
					owner := openSelectedPostgresOwner(t, postgresDSN, storetest.DatabaseForTest(postgresStore), cfg, bootCheck...)
					storetest.BootstrapPostgresRuntimeStore(t, postgresStore)
					return owner, nil
				}
				cliapp.ConfiguredWorkspaceLifecycleForServe = func(*config.Config, *sourceartifact.RuntimeProjection, semanticview.Source, cliapp.WorkspaceMountSources, cliapp.WorkspaceBackendSelection) (cliapp.ServeWorkspaceLifecycle, error) {
					return serveRuntimeWorkspaceStub{}, nil
				}
				t.Cleanup(func() {
					buildStoresForServe = oldBuildStores
					cliapp.ConfiguredWorkspaceLifecycleForServe = oldWorkspace
				})
			}

			for _, tc := range []struct {
				name       string
				mutateBody func(string) string
				want       string
			}{
				{
					name: "authored default acknowledgement",
					mutateBody: func(body string) string {
						return strings.Replace(body, "mode: durable_before_dispatch", "mode: after_publish", 1)
					},
					want: "want one of durable_before_dispatch",
				},
				{
					name: "whitespace-distinct predicate paths",
					mutateBody: func(body string) string {
						return strings.Replace(body, "    when:\n", "    when:\n      equals: {kind: alpha, ' kind ': beta}\n", 1)
					},
					want: `relative dotted path " kind " is not canonical`,
				},
				{
					name: "invalid generic pattern",
					mutateBody: func(body string) string {
						return strings.Replace(body, "pattern: '^/(?P<reference>[A-Za-z0-9_]{1,32})(?:@(?P<address>[A-Za-z0-9_]{5,32}))?$'", "pattern: '['", 1)
					},
					want: "invalid pattern",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					sourceRoot := canonicalrouting.CopyKeyedRootTelegramIngress(t)
					path := filepath.Join(sourceRoot, "telegram", "trigger.yaml")
					body, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					changed := tc.mutateBody(string(body))
					if changed == string(body) {
						t.Fatal("startup proof did not mutate its admitted source")
					}
					if err := os.WriteFile(path, []byte(changed), 0o600); err != nil {
						t.Fatal(err)
					}
					if backend == "postgres" {
						postgresStore, err = store.NewPostgresStore(postgresDSN)
						if err != nil {
							t.Fatal(err)
						}
					}
					configPath := writeInboundAdmissionRuntimeConfig(t, backend, filepath.Join(t.TempDir(), "failure.sqlite"))
					process := startServeRuntimeTestProcess(t, cliapp.ServeOptions{
						ConfigPath: configPath, SourceRoot: sourceRoot, StoreMode: backend, StoreModeSet: true, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
						SelfCheck: true, Dev: true, LocalRun: true, Verbose: true,
					})
					code, exited := process.waitForExit(15 * time.Second)
					if !exited {
						process.cleanup()
						t.Fatal("invalid admission candidate reached a live served runtime")
					}
					process.recordStopped(code)
					output := process.outputString()
					if code == 0 || strings.Contains(output, "swarm runtime ready") || !strings.Contains(output, tc.want) || !strings.Contains(output, "backend="+backend) {
						t.Fatalf("exit=%d want=%q\n%s", code, tc.want, output)
					}
				})
			}
		})
	}
}

func runInboundAdmissionSupportedSurfacePolicyMatrix(t *testing.T, backend string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	sourceRoot := writeInboundAdmissionPolicyMatrixFixture(t)
	importProjectTelegramTrigger(t, sourceRoot)
	_, bundle, err := cliapp.NewSwarmWorkflowModule(repoRootForTest(), sourceRoot)
	if err != nil {
		t.Fatal(err)
	}
	alias, found := bundle.FlowIngressAlias("matrix")
	if !found {
		t.Fatal("captured matrix holder has no webhook alias")
	}
	dataRoot := t.TempDir()
	credentialPath := filepath.Join(dataRoot, "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	credentialStore, err := runtimecredentials.NewFileStore(credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{
		"telegram.telegram_bot_token":         "matrix-bot-token",
		"telegram.webhook_signing_secret":     "telegram-secret",
		"intercom.webhook_signing_secret":     "intercom-secret",
		"stripe.webhook_signing_secret":       "stripe-secret",
		"twilio.webhook_signing_secret":       "twilio-secret",
		"shopify.webhook_signing_secret":      "shopify-secret",
		"typeform.webhook_signing_secret":     "typeform-secret",
		"partner_auth.webhook_signing_secret": "partner-secret",
	} {
		if err := credentialStore.Set(context.Background(), key, value); err != nil {
			t.Fatalf("set credential %s: %v", key, err)
		}
	}

	var sqliteStore *store.SQLiteRuntimeStore
	var postgresStore *store.PostgresStore
	var postgresDSN string
	configPath := ""
	if backend == "sqlite" {
		sqlitePath := filepath.Join(dataRoot, "admission.sqlite")
		configPath = writeInboundAdmissionRuntimeConfig(t, backend, sqlitePath)
	} else {
		dsn, _, cleanup := testutil.StartPostgres(t)
		recordServePostgresFixture(t, dsn)
		postgresDSN = dsn
		t.Cleanup(cleanup)
		postgresStore, err = store.NewPostgresStore(dsn)
		if err != nil {
			t.Fatal(err)
		}
		oldBuildStores := buildStoresForServe
		oldWorkspace := cliapp.ConfiguredWorkspaceLifecycleForServe
		buildStoresForServe = func(ctx context.Context, _ storebackend.Selection, cfg *config.Config, bootCheck ...*selectedStoreBootCheck) (*selectedStoreOwner, error) {
			openDSN, err := checkedPostgresFixtureDSN(ctx, cfg, dsn, true, bootCheck)
			if err != nil {
				return nil, err
			}
			owner := openSelectedPostgresOwner(t, openDSN, storetest.DatabaseForTest(postgresStore), cfg, bootCheck...)
			storetest.BootstrapPostgresRuntimeStore(t, postgresStore)
			return owner, nil
		}
		cliapp.ConfiguredWorkspaceLifecycleForServe = func(*config.Config, *sourceartifact.RuntimeProjection, semanticview.Source, cliapp.WorkspaceMountSources, cliapp.WorkspaceBackendSelection) (cliapp.ServeWorkspaceLifecycle, error) {
			return serveRuntimeWorkspaceStub{}, nil
		}
		t.Cleanup(func() {
			buildStoresForServe = oldBuildStores
			cliapp.ConfiguredWorkspaceLifecycleForServe = oldWorkspace
		})
		configPath = writeInboundAdmissionRuntimeConfig(t, backend, "")
	}

	opts := cliapp.ServeOptions{
		ConfigPath: configPath, SourceRoot: sourceRoot, StoreMode: backend, StoreModeSet: true, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0",
		SelfCheck: true, Verbose: true,
		TestOutboxSweeperConfig: servedEventPublishProofOutboxSweeperConfig(),
	}
	process := startServeRuntimeTestProcess(t, opts)
	process.waitForReadyLine()
	waitForInboundAdmissionServeOutput(t, process, "[WARN] inbound_unsigned_webhook")
	serveOutput := process.outputString()
	wantInventory := fmt.Sprintf("packs                      embedded · %d packs", len(packfixture.EmbeddedInventory(t).Entries()))
	for _, want := range []string{wantInventory, "effective sha256:", "telegram webhook", "TOKEN_EQUALITY"} {
		if !strings.Contains(serveOutput, want) {
			t.Fatalf("serve readback omitted imported Telegram inventory fact %q:\n%s", want, serveOutput)
		}
	}
	unsignedWarnings := make(map[string]bool)
	for _, line := range strings.Split(serveOutput, "\n") {
		if strings.Contains(line, "[WARN] inbound_unsigned_webhook") {
			for _, provider := range []string{"acme_public", "partner_open", "partner_ack"} {
				if strings.Contains(line, `provider "`+provider+`" accepts unsigned webhooks`) {
					if unsignedWarnings[provider] {
						t.Fatalf("serve emitted duplicate unsigned warning for %s:\n%s", provider, serveOutput)
					}
					unsignedWarnings[provider] = true
				}
			}
		}
	}
	if len(unsignedWarnings) != 3 || !strings.Contains(serveOutput, "remediation: configure secret: in the trigger BODY") {
		t.Fatalf("serve unsigned warnings=%v\noutput:\n%s", unsignedWarnings, serveOutput)
	}
	for _, provider := range []string{"partner_open", "partner_ack"} {
		found := false
		for _, line := range strings.Split(serveOutput, "\n") {
			if strings.Contains(line, provider+" webhook") {
				found = true
				break
			}
		}
		for _, forbidden := range []string{"request_authentication=", "catalog_generation=", "manifest_hash=", "policy_source=", "provenance=", "source_path=", "standing ingress admitted:"} {
			if strings.Contains(serveOutput, forbidden) {
				t.Fatalf("serve output leaked diagnostic field %q:\n%s", forbidden, serveOutput)
			}
		}
		if !found {
			t.Fatalf("serve readback omitted %s UNAUTHENTICATED truth:\n%s", provider, serveOutput)
		}
	}
	baseURL := "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString())

	t.Run("typed_form", func(t *testing.T) {
		const text = "hello + goodbye & thanks"
		body := []byte(url.Values{"MessageSid": {"SM_matrix_typed"}, "Body": {text}, "Mode": {"typed"}, "Masked": {"fixture-redaction"}}.Encode())
		headers := signedInboundAdmissionProviderHeaders(t, "twilio", "twilio-secret", baseURL+"/webhooks/"+alias+"/twilio", body,
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
		status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, "twilio", body, headers)
		if status != http.StatusAccepted {
			t.Fatalf("signed form status=%d response=%s, want 202", status, response)
		}
		accepted := decodeInboundAdmissionPublicationResponse(t, response)
		if !slices.Equal(accepted.EventNames, []string{"inbound.twilio.raw", "inbound.twilio.message"}) || len(accepted.EventIDs) != 2 {
			t.Fatalf("signed form returned 202 with events=%v, want raw and typed", accepted.EventNames)
		}
		var raw, typed struct {
			Payload map[string]any `json:"payload"`
		}
		requireServedJSONRPCResult(t, baseURL+"/v1/rpc", "event.get", map[string]any{"event_id": accepted.EventIDs[0]}, &raw)
		requireServedJSONRPCResult(t, baseURL+"/v1/rpc", "event.get", map[string]any{"event_id": accepted.EventIDs[1]}, &typed)
		form, ok := raw.Payload["payload"].(map[string]any)
		if !ok || form["Body"] != text || typed.Payload["text"] != text {
			t.Fatalf("accepted raw and typed events disagree on decoded form text: raw=%v typed=%v", raw.Payload, typed.Payload)
		}
		if form["Masked"] != "[redacted]" || typed.Payload["masked"] != form["Masked"] {
			t.Fatal("typed form projection did not preserve the raw body's redaction")
		}
	})
	t.Run("shopify_literal_and_disjoint_values", func(t *testing.T) {
		for i, tc := range []struct {
			status, topic, typed string
			id                   int
		}{
			{"paid", "orders/create", "inbound.shopify.order_paid", 41},
			{"paid", "orders/updated", "", 41},
			{"pending", "orders/updated", "inbound.shopify.order_pending", 42},
			{"unknown", "orders/create", "", 43},
		} {
			body := []byte(fmt.Sprintf(`{"id":999,"status":"opposite","event_type":"body_label","event":{"id":%d,"status":%q}}`, tc.id, tc.status))
			headers := signedInboundAdmissionProviderHeaders(t, "shopify", "shopify-secret", baseURL+"/webhooks/"+alias+"/shopify", body,
				map[string]string{"X-Shopify-Webhook-Id": "shopify-typed-" + strconv.Itoa(i), "X-Shopify-Topic": tc.topic})
			status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, "shopify", body, headers)
			if status != http.StatusAccepted {
				t.Fatalf("Shopify %s status=%d response=%s, want 202", tc.status, status, response)
			}
			accepted := decodeInboundAdmissionPublicationResponse(t, response)
			want := []string{"inbound.shopify.raw"}
			if tc.typed != "" {
				want = append(want, tc.typed)
			}
			if !slices.Equal(accepted.EventNames, want) || len(accepted.EventIDs) != len(want) {
				t.Fatalf("Shopify %s/%s published %v, want %v", tc.status, tc.topic, accepted.EventNames, want)
			}
			if tc.typed != "" {
				var typed struct {
					Payload map[string]any `json:"payload"`
				}
				requireServedJSONRPCResult(t, baseURL+"/v1/rpc", "event.get", map[string]any{"event_id": accepted.EventIDs[1]}, &typed)
				if got := typed.Payload["order_id"]; got != float64(tc.id) {
					t.Fatalf("Shopify %s order_id=%v, want event.id=%d", tc.status, got, tc.id)
				}
			}
		}
	})
	bundleHash := servedEventPublishFixtureBundleHash(t, sourceRoot)
	t.Run("missing_required_field", func(t *testing.T) {
		const canary = "synthetic-webhook-value-must-not-be-logged"
		body := []byte(`{"update_id":903,"message":{"message_id":903,"from":{"id":7},"chat":{"id":42,"type":"private"}},"unmapped":"` + canary + `"}`)
		headers := map[string]string{"X-Telegram-Bot-Api-Secret-Token": "telegram-secret"}
		status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, "telegram", body, headers)
		if status != http.StatusAccepted {
			t.Fatalf("missing required field status=%d response=%s, want 202", status, response)
		}
		accepted := decodeInboundAdmissionPublicationResponse(t, response)
		if !slices.Equal(accepted.EventNames, []string{"inbound.telegram.raw"}) || len(accepted.EventIDs) != 1 {
			t.Fatalf("missing required field published %v, want raw only", accepted.EventNames)
		}
		status, response = sendInboundAdmissionSupportedRequest(t, baseURL, alias, "telegram", body, headers)
		if status != http.StatusOK || !slices.Equal(decodeInboundAdmissionPublicationResponse(t, response).EventIDs, accepted.EventIDs) {
			t.Fatalf("missing-field replay changed acceptance: status=%d response=%s", status, response)
		}
		var logs operatorread.OperatorRuntimeLogListResult
		requireServedJSONRPCResult(t, baseURL+"/v1/rpc", "runtime.logs", map[string]any{
			"bundle_hash": bundleHash, "component": "inbound-gateway", "limit": 100,
		}, &logs)
		rawLogs, err := json.Marshal(logs)
		if err != nil || bytes.Contains(rawLogs, []byte(canary)) || strings.Contains(process.outputString(), canary) {
			t.Fatal("gateway log failed encoding or exposed a request value")
		}
		matches := 0
		for _, row := range logs.Logs {
			if row.Level == "warn" && row.Action == "normalized_required_field_missing" && row.CanonicalDetail["provider"] == "telegram" &&
				row.CanonicalDetail["event"] == "inbound.telegram.text_message" && row.CanonicalDetail["field"] == "text" {
				matches++
			}
		}
		if matches != 1 {
			t.Fatalf("raw-only 202 produced %d warnings identifying the provider, typed event and missing text field, want one", matches)
		}
	})

	tests := []struct {
		provider      string
		body          []byte
		headers       map[string]string
		eventNames    []string
		signingSecret string
		deliveryID    string
		eventType     string
	}{
		{provider: "telegram", body: []byte(`{"update_id":901,"message":{"message_id":901,"from":{"id":7},"chat":{"id":42,"type":"private"},"text":"hello"}}`), headers: map[string]string{"X-Telegram-Bot-Api-Secret-Token": "telegram-secret"}, eventNames: []string{"inbound.telegram.raw", "inbound.telegram.text_message"}},
		{provider: "intercom", body: []byte(`{"id":"platform-unsigned-1","topic":"contact.created"}`), eventNames: []string{"inbound.intercom.raw"}},
		{
			provider: "stripe", body: []byte(`{"id":"evt_matrix_1","type":"payment_intent.succeeded","data":{"object":{"id":"pi_matrix_1"}}}`),
			eventNames: []string{"inbound.stripe.raw"}, signingSecret: "stripe-secret", deliveryID: "evt_matrix_1", eventType: "payment_intent_succeeded",
		},
		{
			provider: "twilio", body: []byte(url.Values{"MessageSid": {"SM_matrix_1"}, "From": {"+15550000001"}, "To": {"+15550000002"}, "Body": {"hello + goodbye & thanks"}}.Encode()),
			headers:    map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
			eventNames: []string{"inbound.twilio.raw"}, signingSecret: "twilio-secret", deliveryID: "SM_matrix_1", eventType: "message_received",
		},
		{
			provider: "shopify", body: []byte(`{"id":4201,"email":"customer@example.invalid"}`),
			headers:    map[string]string{"X-Shopify-Webhook-Id": "shopify-matrix-1", "X-Shopify-Topic": "orders/create"},
			eventNames: []string{"inbound.shopify.raw"}, signingSecret: "shopify-secret", deliveryID: "shopify-matrix-1", eventType: "orders_create",
		},
		{
			provider: "typeform", body: []byte(`{"event_id":"typeform-matrix-1","event_type":"form_response","form_response":{"token":"matrix-response"}}`),
			eventNames: []string{"inbound.typeform.raw"}, signingSecret: "typeform-secret", deliveryID: "typeform-matrix-1", eventType: "form_response",
		},
		{provider: "acme_public", body: []byte(`{"id":"external-unsigned-1"}`), eventNames: []string{"inbound.acme_public.raw"}},
		{provider: "partner_auth", body: []byte(`{"value":1}`), headers: map[string]string{"X-Partner-Delivery": "partner-auth-1"}, eventNames: []string{"inbound.partner_auth.raw"}},
		{provider: "partner_open", body: []byte(`{"delivery":{"id":"partner-open-1"},"value":2}`), eventNames: []string{"inbound.partner_open.raw"}},
		{provider: "partner_ack", body: []byte("raw-open-body"), headers: map[string]string{"X-Partner-Delivery": "partner-raw-1"}, eventNames: []string{"inbound.partner_ack.raw"}},
	}
	for i := range tests {
		test := &tests[i]
		if test.headers == nil {
			test.headers = map[string]string{}
		}
		if test.provider == "intercom" {
			mac := hmac.New(sha1.New, []byte("intercom-secret"))
			_, _ = mac.Write(test.body)
			test.headers["X-Hub-Signature"] = "sha1=" + hex.EncodeToString(mac.Sum(nil))
		}
		if test.provider == "partner_auth" {
			mac := hmac.New(sha256.New, []byte("partner-secret"))
			_, _ = mac.Write(test.body)
			test.headers["X-Partner-Signature"] = hex.EncodeToString(mac.Sum(nil))
		}
		if test.signingSecret != "" {
			requestURL := baseURL + "/webhooks/" + alias + "/" + test.provider
			invalidHeaders := signedInboundAdmissionProviderHeaders(t, test.provider, test.signingSecret+"-wrong", requestURL, test.body, test.headers)
			status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, test.provider, test.body, invalidHeaders)
			if status != http.StatusUnauthorized {
				t.Fatalf("%s invalid signature status=%d response=%s, want 401", test.provider, status, response)
			}
			test.headers = signedInboundAdmissionProviderHeaders(t, test.provider, test.signingSecret, requestURL, test.body, test.headers)
		}
		status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, test.provider, test.body, test.headers)
		if status != http.StatusAccepted {
			t.Fatalf("%s status=%d response=%s\nserve output:\n%s", test.provider, status, response, process.outputString())
		}
		accepted := decodeInboundAdmissionPublicationResponse(t, response)
		if strings.Join(accepted.EventNames, "\x00") != strings.Join(test.eventNames, "\x00") || len(accepted.EventIDs) != len(test.eventNames) {
			t.Fatalf("%s accepted ordered children ids=%v names=%v, want names=%v", test.provider, accepted.EventIDs, accepted.EventNames, test.eventNames)
		}
		status, response = sendInboundAdmissionSupportedRequest(t, baseURL, alias, test.provider, test.body, test.headers)
		if status != http.StatusOK {
			t.Fatalf("%s duplicate status=%d response=%s", test.provider, status, response)
		}
		duplicate := decodeInboundAdmissionPublicationResponse(t, response)
		if duplicate.Status != "duplicate" || strings.Join(duplicate.EventIDs, "\x00") != strings.Join(accepted.EventIDs, "\x00") || strings.Join(duplicate.EventNames, "\x00") != strings.Join(accepted.EventNames, "\x00") {
			t.Fatalf("%s duplicate readback=%#v, want original %#v", test.provider, duplicate, accepted)
		}
		for index, eventID := range accepted.EventIDs {
			var public struct {
				EventName string         `json:"event_name"`
				Payload   map[string]any `json:"payload"`
			}
			requireServedJSONRPCResult(t, baseURL+"/v1/rpc", "event.get", map[string]any{"event_id": eventID}, &public)
			if public.EventName != test.eventNames[index] {
				t.Fatalf("public provider readback changed event identity: %+v", public)
			}
			if test.signingSecret != "" && (public.Payload["provider"] != test.provider || public.Payload["provider_event_id"] != test.deliveryID || public.Payload["provider_event_type"] != test.eventType) {
				t.Fatalf("%s public provider identity changed: %#v", test.provider, public.Payload)
			}
			if test.provider == "telegram" && index == 1 {
				if public.Payload["text"] != "hello" || public.Payload["command_invocation"] != nil {
					t.Fatalf("public text readback changed admitted projection: %#v", public.Payload)
				}
			}
		}
	}
	status, _ := sendInboundAdmissionSupportedRequest(t, baseURL, alias, "partner_auth", []byte(`{"value":1}`), map[string]string{
		"X-Partner-Delivery":  "partner-auth-invalid",
		"X-Partner-Signature": "invalid",
	})
	if status != http.StatusUnauthorized {
		t.Fatalf("invalid authenticated raw status=%d, want 401", status)
	}
	status, response := sendInboundAdmissionSupportedRequest(t, baseURL, alias, "telegram", []byte(`[]`), map[string]string{
		"X-Telegram-Bot-Api-Secret-Token": "telegram-secret",
	})
	if status != http.StatusBadRequest || !strings.Contains(response, "project telegram update object is required") {
		t.Fatalf("project Telegram invalid-payload status=%d response=%s", status, response)
	}
	if code := process.stop(); code != 0 {
		t.Fatalf("serve exit=%d\n%s", code, process.outputString())
	}
	if err := os.RemoveAll(sourceRoot); err != nil {
		t.Fatal(err)
	}
	var artifacts sourceArtifactReader
	if backend == "postgres" {
		postgresStore, err = store.NewPostgresStore(postgresDSN)
		if err != nil {
			t.Fatal(err)
		}
		storetest.BootstrapPostgresRuntimeStore(t, postgresStore)
		artifacts = postgresStore
	} else {
		sqliteStore, err = store.NewSQLiteRuntimeStore(inboundAdmissionSQLitePathFromConfig(t, configPath))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := initializeServePlatformStateStores(context.Background(), sqliteStore); err != nil {
			t.Fatal(err)
		}
		artifacts = sqliteStore
	}
	record, err := artifacts.GetSourceArtifact(context.Background(), bundleHash)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := record.Decode()
	if err != nil {
		t.Fatal(err)
	}
	originalRoot, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	restoredRoot, restoredDirectory := sourceartifactfixture.Rooted(t, originalRoot.Admission().RootDirectory(), artifact)
	if restoredRoot.Admission().Reference() != originalRoot.Admission().Reference() {
		t.Fatal("persisted matrix source changed its exact root")
	}
	opts.SourceRoot = restoredDirectory
	if sqliteStore != nil {
		if err := sqliteStore.Close(); err != nil {
			t.Fatal(err)
		}
	}
	restarted := startServeRuntimeTestProcess(t, opts)
	restarted.waitForReadyLine()
	restartURL := "http://" + serveRuntimeAPIListenerFromOutput(t, restarted.outputString())
	status, response = sendInboundAdmissionSupportedRequest(t, restartURL, alias, "telegram", []byte(`{"update_id":902,"message":{"message_id":902,"from":{"id":7},"chat":{"id":42,"type":"private"},"text":"after restart"}}`), map[string]string{
		"X-Telegram-Bot-Api-Secret-Token": "telegram-secret",
	})
	if status != http.StatusAccepted {
		t.Fatalf("project Telegram after restart status=%d response=%s\nserve output:\n%s", status, response, restarted.outputString())
	}
	restored := decodeInboundAdmissionPublicationResponse(t, response)
	if len(restored.EventIDs) != 2 {
		t.Fatalf("retained policy lost its event batch: %+v", restored)
	}
	var public struct {
		Payload map[string]any `json:"payload"`
	}
	requireServedJSONRPCResult(t, restartURL+"/v1/rpc", "event.get", map[string]any{"event_id": restored.EventIDs[1]}, &public)
	if public.Payload["text"] != "after restart" || public.Payload["command_invocation"] != nil {
		t.Fatalf("source-deleted restart changed admitted projection: %#v", public.Payload)
	}
	if code := restarted.stop(); code != 0 {
		t.Fatalf("restarted serve exit=%d\n%s", code, restarted.outputString())
	}

	if backend == "sqlite" {
		sqlitePath := inboundAdmissionSQLitePathFromConfig(t, configPath)
		sqliteStore, err = store.NewSQLiteRuntimeStore(sqlitePath)
		if err != nil {
			t.Fatal(err)
		}
		defer sqliteStore.Close()
	} else {
		postgresStore, err = store.NewPostgresStore(postgresDSN)
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range tests {
		for _, eventName := range test.eventNames {
			var count int
			if backend == "sqlite" {
				err = storetest.DatabaseForTest(sqliteStore).QueryRow(`SELECT COUNT(*) FROM events WHERE event_name = ?`, eventName).Scan(&count)
			} else {
				err = storetest.DatabaseForTest(postgresStore).QueryRow(`SELECT COUNT(*) FROM events WHERE event_name = $1`, eventName).Scan(&count)
			}
			want := 1
			if test.provider == "telegram" {
				want = 2
				if eventName == "inbound.telegram.raw" {
					want++
				}
			} else if test.provider == "twilio" {
				want++
			} else if test.provider == "shopify" {
				want += 4
			}
			if err != nil || count != want {
				t.Fatalf("%s persisted count=%d err=%v, want %d", eventName, count, err, want)
			}
		}
	}
}

func signedInboundAdmissionProviderHeaders(t testing.TB, provider, secret, requestURL string, body []byte, headers map[string]string) map[string]string {
	t.Helper()
	headers = maps.Clone(headers)
	if headers == nil {
		headers = make(map[string]string)
	}
	switch provider {
	case "stripe":
		timestamp := strconv.FormatInt(time.Now().Unix(), 10)
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(timestamp + "."))
		_, _ = mac.Write(body)
		headers["Stripe-Signature"] = "t=" + timestamp + ",v1=" + hex.EncodeToString(mac.Sum(nil))
	case "twilio":
		form, err := url.ParseQuery(string(body))
		if err != nil {
			t.Fatal(err)
		}
		keys := make([]string, 0, len(form))
		for key := range form {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		mac := hmac.New(sha1.New, []byte(secret))
		_, _ = mac.Write([]byte(requestURL))
		for _, key := range keys {
			for _, value := range form[key] {
				_, _ = mac.Write([]byte(key + value))
			}
		}
		headers["X-Twilio-Signature"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	case "shopify":
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		headers["X-Shopify-Hmac-Sha256"] = base64.StdEncoding.EncodeToString(mac.Sum(nil))
	case "typeform":
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		headers["Typeform-Signature"] = "sha256=" + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	default:
		t.Fatalf("no public-journey signer for %s", provider)
	}
	return headers
}

func importProjectTelegramTrigger(t testing.TB, sourceRoot string) {
	t.Helper()
	sourceRoot = filepath.Join(sourceRoot, "matrix")
	base := packfixture.EmbeddedBase(t)
	if changed, err := packartifact.ImportEmbeddedPack(sourceRoot, "telegram", base); err != nil {
		t.Fatalf("import project Telegram trigger changed=%t: %v", changed, err)
	}
	// This matrix admits signed HTTP bodies, not a connected bot or HITL inbox.
	if err := os.Remove(filepath.Join(sourceRoot, "telegram", "channel.yaml")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(sourceRoot, "telegram", "trigger.yaml")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	edited := strings.Replace(string(body), "telegram update object is required", "project telegram update object is required", 1)
	if edited == string(body) {
		t.Fatal("project Telegram trigger edit found no canonical validation message")
	}
	if err := os.WriteFile(path, []byte(edited), 0o644); err != nil {
		t.Fatal(err)
	}
}

func waitForInboundAdmissionServeOutput(t *testing.T, process *serveRuntimeTestProcess, evidence string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatalf("timed out waiting for serve output %q:\n%s", evidence, process.outputString())
		case <-ticker.C:
			if strings.Contains(process.outputString(), evidence) {
				return
			}
		}
	}
}

type inboundAdmissionPublicationResponse struct {
	Status     string   `json:"status"`
	EventIDs   []string `json:"event_ids"`
	EventNames []string `json:"event_names"`
}

func decodeInboundAdmissionPublicationResponse(t testing.TB, raw string) inboundAdmissionPublicationResponse {
	t.Helper()
	var response inboundAdmissionPublicationResponse
	if err := json.Unmarshal([]byte(raw), &response); err != nil {
		t.Fatalf("decode inbound publication response: %v body=%s", err, raw)
	}
	return response
}

func sendInboundAdmissionSupportedRequest(t testing.TB, baseURL, alias, provider string, body []byte, headers map[string]string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(baseURL, "/")+"/webhooks/"+alias+"/"+provider, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	response := new(bytes.Buffer)
	_, _ = response.ReadFrom(resp.Body)
	return resp.StatusCode, response.String()
}

func writeInboundAdmissionPolicyMatrixFixture(t testing.TB) string {
	t.Helper()
	return canonicalrouting.CopyInboundAdmissionPolicyMatrix(t)
}

func writeInboundAdmissionRuntimeConfig(t *testing.T, backend, sqlitePath string) string {
	t.Helper()
	lines := []string{"runtime:", "  recovery_on_startup: true"}
	if backend == "sqlite" {
		lines = append(lines, "store:", "  backend: sqlite", "  sqlite:", "    path: "+sqlitePath)
	}
	lines = append(lines, "llm:", "  backend: anthropic")
	path := filepath.Join(t.TempDir(), "swarm.yaml")
	body := withInstalledServePostgresConfig(t, strings.Join(lines, "\n")+"\n", backend)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func inboundAdmissionSQLitePathFromConfig(t testing.TB, configPath string) string {
	t.Helper()
	body, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "path: ") {
			return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "path: "))
		}
	}
	t.Fatal("SQLite path missing from test config")
	return ""
}
