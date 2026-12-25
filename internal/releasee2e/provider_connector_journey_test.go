package releasee2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/connectorapi"
	"gopkg.in/yaml.v3"
)

func TestEmbeddedConnectorPublicJourneysBothStores(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
	if dsn == "" {
		t.Fatalf("%s required", goldenPostgresEnv)
	}
	root := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, root)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			started := time.Now()
			base := filepath.Join(root, backend)
			slack := connectorapi.NewSlack(t)
			notion := connectorapi.NewNotion(t)
			graph := connectorapi.NewMicrosoftGraph(t)
			github := connectorapi.NewGitHub(t, filepath.Join(releaseE2ERepoRoot(t), "internal/providerconnectors/catalog/conformance/github/issues-create.yaml"))
			t.Cleanup(slack.Server.Close)
			t.Cleanup(notion.Server.Close)
			t.Cleanup(graph.Server.Close)
			t.Cleanup(github.Server.Close)
			gate := &renewalGate{refused: make(chan struct{}, 8)}
			notionURL, graphURL, githubURL := gate.front(t, notion.Server.URL), gate.front(t, graph.Server.URL), gate.front(t, github.Server.URL)
			endpoints := map[string]string{"slack": slack.Server.URL, "notion": notionURL, "microsoft_graph": graphURL, "github": githubURL}
			source := filepath.Join(base, "connectors")
			store := goldenSQLiteStore(base)
			if backend == "postgres" {
				store = goldenPostgresStore(t, dsn)
			}
			config := filepath.Join(base, "swarm.yaml")
			writeReleaseFile(t, config, goldenRuntimeConfig(store))
			token := filepath.Join(base, "api-token")
			writeReleaseFile(t, token, goldenAPIToken+"\n")
			env := append(goldenProcessEnv(t, base, store.passwordEnv, 0),
				"SWARM_MANAGED_CREDENTIALS_FILE="+filepath.Join(base, "managed-credentials.json"),
				"SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
			secrets := []string{connectorapi.SlackBotToken, "notion-secret", "graph-client-secret", "fresh-token", "after-401-token", "graph-fresh-token", "graph-after-401-token", "refresh-secret", "rotated-refresh", "after-401-refresh", "fixture-github-installation-token", "connector-webhook-secret", "slack-webhook-secret", github.PrivateKey}
			command := func(input string, args ...string) string {
				t.Helper()
				result := runReleaseCommand(t, goldenStartupTimeout, base, env, input, binary, append([]string{"--config", config}, args...)...)
				requireConnectorSecretsAbsent(t, result.output, secrets)
				if result.err != nil {
					t.Fatalf("public command %s: %v\n%s", args[0], result.err, result.output)
				}
				return result.output
			}
			writeConnectorPublicSource(t, source, endpoints, github.Fixture.Input, command)
			connectPublicConnectorCode(t, command, "notion.notion_oauth", "notion", notionURL+"/v1/oauth/token", "notion-client", "notion-secret", "--grant-model", "workspace_grant", "--token-client-auth", "basic", "--token-body", "json", "--token-header", "Notion-Version=2026-03-11")
			command("graph-client-secret\n", "connections", "connect", "microsoft_graph.microsoft_graph_app", "--grant", "client_credentials", "--provider", "microsoft_graph", "--token-url", graphURL+"/tenant/oauth2/v2.0/token", "--client-id", "graph-client", "--client-secret-stdin", "--scope", "https://graph.microsoft.com/.default", "--json")
			command(github.PrivateKey, "connections", "connect", "github.github_app", "--grant", "github_app_installation", "--provider", "github", "--api-base-url", githubURL, "--client-id", "github-app-client-id", "--installation-id", "1001", "--private-key-stdin", "--json")
			command("connector-webhook-secret\n", "secrets", "set", "github.webhook_signing_secret", "--stdin")
			command("slack-webhook-secret\n", "secrets", "set", "slack.webhook_signing_secret", "--stdin")
			for _, key := range []string{"notion.notion_oauth", "microsoft_graph.microsoft_graph_app", "github.github_app"} {
				var status struct {
					Connections []struct {
						Key, Status string
						Present     bool
					}
				}
				if err := json.Unmarshal([]byte(command("", "connections", "status", key, "--json")), &status); err != nil || len(status.Connections) != 1 || status.Connections[0].Key != key || status.Connections[0].Status != "connected" || !status.Connections[0].Present {
					t.Fatalf("public connection did not establish %s: %#v %v", key, status, err)
				}
			}
			verify := command("", "verify", source, "--portable", "--json")
			assertFullLifecycleVerifySuccess(t, releaseCommandResult{output: verify})
			publicListen := fmt.Sprintf("127.0.0.1:%d", freeReleaseTCPPort(t))
			publicTarget, err := url.Parse("http://" + publicListen)
			if err != nil {
				t.Fatal(err)
			}
			publicOrigin := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(publicTarget))
			t.Cleanup(publicOrigin.Close)
			certificate := filepath.Join(base, "public-ca.pem")
			writeReleaseFile(t, certificate, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: publicOrigin.Certificate().Raw})))
			env = append(env, "SSL_CERT_FILE="+certificate)
			spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, Source: source, ConfigPath: config, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env,
				PublicWebhookBaseURL: publicOrigin.URL, PublicWebhookListen: publicListen, RedactValues: secrets}
			missingToken := "swarm secrets set -- 'slack.bot_token'"
			missing := runReleaseCommand(t, goldenStartupTimeout, base, env, "", binary, "--config", config, "verify", source, "--json")
			requireConnectorSecretsAbsent(t, missing.output, secrets)
			if !strings.Contains(missing.output, missingToken) {
				t.Fatalf("deployment verify did not teach the missing bot token: %s", missing.output)
			}
			refused := startReleaseServe(t, spec)
			refusalCtx, cancelRefusal := context.WithTimeout(t.Context(), goldenStartupTimeout)
			readyErr := refused.waitReady(refusalCtx)
			cancelRefusal()
			select {
			case <-refused.exited:
				if readyErr == nil || refused.waitError() == nil || !strings.Contains(refused.output.String(), missingToken) {
					t.Fatalf("serve did not refuse the missing bot token: %v", readyErr)
				}
			default:
				t.Fatal("serve did not exit on missing Slack bot token")
			}
			if slack.Calls.Load() != 0 || slack.TokenCalls.Load() != 0 {
				t.Fatal("presence checks contacted Slack")
			}
			command(connectorapi.SlackBotToken+"\n", "secrets", "set", "slack.bot_token", "--stdin")
			if verified := command("", "verify", source, "--json"); strings.Contains(verified, missingToken) {
				t.Fatal("deployment verify still reports missing Slack bot token")
			}
			process := startReleaseServe(t, spec)
			ctx, cancel := context.WithTimeout(t.Context(), goldenStartupTimeout)
			defer cancel()
			if err := process.waitReady(ctx); err != nil {
				t.Fatalf("public serve: %v\n%s", err, process.output.String())
			}
			hash := goldenServedBundleHash(t, process.rpc, "live")
			runID := ""
			var listed struct {
				Runs []struct {
					RunID      string `json:"run_id"`
					BundleHash string `json:"bundle_hash"`
					FlowPath   string `json:"flow_path"`
					Status     string `json:"status"`
				} `json:"runs"`
			}
			if err := process.rpc.call(ctx, "run.list", map[string]any{"bundle_hash": hash, "limit": 100}, &listed); err != nil {
				t.Fatal(err)
			}
			for _, run := range listed.Runs {
				if run.BundleHash == hash && run.FlowPath == "." && run.Status == "live" {
					if runID != "" {
						t.Fatal("more than one current root holder")
					}
					runID = run.RunID
				}
			}
			if runID == "" {
				t.Fatal("public ingress has no current root holder")
			}
			request := func(t *testing.T, provider, text string) {
				t.Helper()
				params := map[string]any{"bundle_hash": hash, "event_name": provider + ".requested", "payload": map[string]any{"text": text}, "idempotency_key": provider + "-" + text}
				if runID != "" {
					params["run_id"] = runID
				}
				var result struct {
					RunID   string `json:"run_id"`
					EventID string `json:"event_id"`
				}
				if err := process.rpc.call(ctx, "event.publish", params, &result); err != nil || result.RunID == "" || result.EventID == "" {
					t.Fatalf("public %s input: %#v %v", provider, result, err)
				}
				if runID != "" && runID != result.RunID {
					t.Fatal("connector publication changed the selected run")
				}
				runID = result.RunID
			}
			publish := func(t *testing.T, provider, text, outcome string, count int) goldenEvent {
				t.Helper()
				request(t, provider, text)
				return waitConnectorPublicResult(t, process, runID, "send_"+provider+"."+outcome, count, secrets)
			}
			t.Run("slack", func(t *testing.T) {
				publish(t, "slack", "hello from telegram", "succeeded", 1)
				requireConnectorCall(t, slack.SideEffects, "POST", "/api/chat.postMessage", "Bearer "+connectorapi.SlackBotToken, map[string]any{"channel": "C123", "text": "hello from telegram"})
				publish(t, "slack", "provider 401", "failed", 1)
				publish(t, "slack", "provider ok false", "failed", 2)
				if slack.Calls.Load() != 3 || slack.TokenCalls.Load() != 0 || len(slack.SideEffects) != 0 {
					t.Fatalf("Slack HTTP calls=%d token exchanges=%d extra effects=%d, want 3/0/0", slack.Calls.Load(), slack.TokenCalls.Load(), len(slack.SideEffects))
				}
				postConnectorSlackWebhook(t, process, publicOrigin.URL, publicOrigin.Client(), runID, slack, secrets)
			})
			t.Run("notion", func(t *testing.T) {
				publish(t, "notion", "first block", "succeeded", 1)
				want := map[string]any{"children": []any{map[string]any{"object": "block", "type": "paragraph", "paragraph": map[string]any{"rich_text": []any{map[string]any{"type": "text", "text": map[string]any{"content": "hello from swarm"}}}}}}}
				requireConnectorCall(t, notion.SideEffects, "PATCH", "/v1/blocks/block-123/children", "Bearer fresh-token", want)
				publish(t, "notion", "needs 401 refresh", "succeeded", 2)
				requireConnectorCall(t, notion.SideEffects, "PATCH", "/v1/blocks/block-123/children", "Bearer after-401-token", want)
				publish(t, "notion", "provider 429 fixture", "failed", 1)
				if notion.Calls.Load() != 4 || notion.TokenCalls.Load() != 2 || len(notion.SideEffects) != 0 {
					t.Fatal("Notion lost exact success/401-refresh/provider-error accounting")
				}
			})
			t.Run("microsoft_graph", func(t *testing.T) {
				for i, text := range []string{"send first mail", "needs 401 refresh"} {
					publish(t, "microsoft_graph", text, "succeeded", i+1)
					auth := "Bearer graph-fresh-token"
					if i == 1 {
						auth = "Bearer graph-after-401-token"
					}
					requireConnectorCall(t, graph.SideEffects, "POST", "/v1.0/users/user@example.com/sendMail", auth, map[string]any{"message": map[string]any{"subject": text, "body": map[string]any{"contentType": "Text", "content": text}, "toRecipients": []any{map[string]any{"emailAddress": map[string]any{"address": "recipient@example.com"}}}}})
				}
				publish(t, "microsoft_graph", "provider 429 fixture", "failed", 1)
				if graph.Calls.Load() != 4 || graph.TokenCalls.Load() != 2 || len(graph.RefreshTokens) != 0 || len(graph.SideEffects) != 0 {
					t.Fatal("Graph lost exact client-credentials/401/provider-error accounting")
				}
			})
			t.Run("github", func(t *testing.T) {
				publish(t, "github", "direct catalog issue", "succeeded", 1)
				requireConnectorCall(t, github.SideEffects, github.Fixture.Expected.Method, "/repos/octocat/hello-world/issues", github.Fixture.Expected.Headers["Authorization"], github.Fixture.Expected.Body)
				postConnectorGitHubWebhook(t, process, publicOrigin.URL, publicOrigin.Client(), runID, github)
				if github.Calls.Load() != 2 || github.TokenCalls.Load() != 1 || len(github.SideEffects) != 0 {
					t.Fatal("GitHub duplicate or hostile delivery changed provider effects")
				}
			})
			ctx, cancelRenewals := context.WithTimeout(t.Context(), 4*goldenStartupTimeout)
			defer cancelRenewals()
			restart := func() {
				process = startReleaseServe(t, spec)
				if err := process.waitReady(ctx); err != nil {
					t.Fatalf("%v\n%s", err, process.output.String())
				}
			}
			t.Run("renewal", func(t *testing.T) {
				renewals := time.Now()
				seen := map[string]int{"microsoft_graph.succeeded": 2, "microsoft_graph.failed": 1, "notion.succeeded": 2, "notion.failed": 1, "github.succeeded": 1}
				effects := map[string]chan connectorapi.Call{"microsoft_graph": graph.SideEffects, "notion": notion.SideEffects, "github": github.SideEffects}
				logins := map[string]string{"microsoft_graph": "microsoft_graph.microsoft_graph_app", "notion": "notion.notion_oauth", "github": "github.github_app"}
				send := func(t *testing.T, provider, text, outcome, class string) {
					t.Helper()
					seen[provider+"."+outcome]++
					if result := joinedJSON(publish(t, provider, text, outcome, seen[provider+"."+outcome])); !strings.Contains(result, class) {
						t.Fatalf("%s: %s", text, result)
					}
					if outcome == "succeeded" {
						<-effects[provider]
					}
				}
				status := func(t *testing.T, provider string, want ...string) {
					t.Helper()
					shown := command("", "connections", "status", logins[provider])
					for _, text := range want {
						if !strings.Contains(shown, text) {
							t.Fatalf("connections status does not show %q:\n%s", text, shown)
						}
					}
				}
				drop := func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }
				t.Run("valid token is used", func(t *testing.T) {
					gate.next(1, answerRenewal(200, "", "", `{"access_token":"graph-after-401-token","expires_in":30}`))
					send(t, "microsoft_graph", "first mail", "succeeded", "")
					gate.next(0, drop)
					send(t, "microsoft_graph", "second mail, connection dropped", "succeeded", "")
					status(t, "microsoft_graph", "connected", "EOF")
					before := gate.count()
					send(t, "microsoft_graph", "third mail", "succeeded", "")
					if gate.count() != before+1 {
						t.Fatal("the third mail did not renew the login")
					}
				})
				unavailable := "platform.dependency_unavailable"
				for _, reason := range []struct {
					provider, name, class, shown string
					answer                       http.HandlerFunc
				}{
					{"microsoft_graph", "dropped", unavailable, "EOF", drop},
					{"microsoft_graph", "500 without JSON", unavailable, "invalid character", answerRenewal(500, "", "", "<html>broken</html>")},
					{"microsoft_graph", "503", unavailable, "unavailable", answerRenewal(503, "", "", `{"error":"unavailable"}`)},
					{"microsoft_graph", "429", unavailable, "slow_down", answerRenewal(429, "", "", `{"error":"slow_down"}`)},
					{"microsoft_graph", "200 without JSON", unavailable, "invalid character", answerRenewal(200, "", "", "<html>log in</html>")},
					{"microsoft_graph", "unknown error", "provider_response_rejected", "invalid_request", answerRenewal(400, "", "", `{"error":"invalid_request"}`)},
					{"notion", "dropped", unavailable, "EOF", drop},
					{"github", "dropped", unavailable, "EOF", drop},
					{"github", "403 rate limit", unavailable, "rate limit", answerRenewal(403, "X-RateLimit-Remaining", "0", `{"message":"API rate limit exceeded"}`)},
				} {
					t.Run(reason.provider+" "+reason.name, func(t *testing.T) {
						gate.next(1, reason.answer)
						before := gate.count()
						send(t, reason.provider, reason.name, "failed", reason.class)
						if gate.count() != before+1 {
							t.Fatal("the call did not try the renewal again")
						}
						status(t, reason.provider, "connected", reason.shown)
					})
				}
				t.Run("approved call", func(t *testing.T) {
					for i, answer := range []http.HandlerFunc{
						answerRenewal(503, "", "", `{"error":"unavailable"}`),
						answerRenewal(400, "", "", `{"error":"invalid_request"}`),
					} {
						gate.next(1, answer)
						before := gate.count()
						request(t, "microsoft_graph_approved", fmt.Sprintf("approved %d", i))
						var list struct {
							Items []struct {
								Card struct {
									ID string `json:"card_id"`
								} `json:"decision_card"`
							}
						}
						if err := pollReleaseCondition(ctx, 75*time.Millisecond, func() (bool, error) {
							err := process.rpc.call(ctx, "mailbox.list", map[string]any{"run_id": runID, "status": "pending"}, &list)
							return len(list.Items) == 1, err
						}); err != nil {
							t.Fatal(err)
						}
						card, server := list.Items[0].Card.ID, []string{"--api-server", process.apiBase, "--api-token-file", token}
						command("", append([]string{"mailbox", "decide", card, "approve"}, server...)...)
						waitConnectorPublicResult(t, process, runID, "send_microsoft_graph_approved.failed", i+1, secrets)
						if shown := command("", append([]string{"mailbox", "view", card}, server...)...); !strings.Contains(shown, "\nFailed: the login for this tool couldn't be renewed, so the call wasn't carried out.\n") {
							t.Fatalf("the card doesn't name the login:\n%s", shown)
						}
						// The gate refused the only call, and the provider got none.
						if len(gate.refused) != 1 || len(graph.SideEffects) != 0 || gate.count() != before+1 {
							t.Fatalf("refused %d, carried out %d, renewals %d", len(gate.refused), len(graph.SideEffects), gate.count()-before)
						}
					}
				})
				for provider := range logins {
					t.Run(provider+" works again", func(t *testing.T) {
						gate.next(1, nil)
						before := gate.count()
						send(t, provider, "after the passing reasons", "succeeded", "")
						if gate.count() != before+1 {
							t.Fatal("the next call did not renew the login")
						}
					})
				}
				t.Run("two calls at the same moment", func(t *testing.T) {
					before, release := gate.count(), make(chan struct{})
					gate.next(2, func(w http.ResponseWriter, r *http.Request) {
						<-release
						answerRenewal(200, "", "", `{"access_token":"graph-fresh-token","expires_in":3600}`)(w, r)
					})
					request(t, "microsoft_graph", "same moment one")
					request(t, "microsoft_graph_second", "same moment two")
					for range 2 {
						select {
						case <-gate.refused:
						case <-time.After(10 * time.Second):
							close(release)
							t.Fatal("the two calls did not overlap")
						}
					}
					close(release)
					seen["microsoft_graph.succeeded"]++
					waitConnectorPublicResult(t, process, runID, "send_microsoft_graph.succeeded", seen["microsoft_graph.succeeded"], secrets)
					waitConnectorPublicResult(t, process, runID, "send_microsoft_graph_second.succeeded", 1, secrets)
					<-graph.SideEffects
					<-graph.SideEffects
					if gate.count() != before+1 {
						t.Fatalf("two calls made %d renewals, want one", gate.count()-before)
					}
				})
				t.Run("server stops", func(t *testing.T) {
					arrived := make(chan struct{})
					gate.next(1, func(_ http.ResponseWriter, r *http.Request) {
						_, _ = io.Copy(io.Discard, r.Body)
						close(arrived)
						<-r.Context().Done()
					})
					request(t, "notion", "server stops")
					select {
					case <-arrived:
					case <-time.After(15 * time.Second):
						t.Fatal("the call did not try the renewal")
					}
					if err := process.stopAndWait(10 * time.Second); err != nil {
						t.Fatal(err)
					}
					status(t, "notion", "connected")
					restart()
					seen["notion.failed"]++
					waitConnectorPublicResult(t, process, runID, "send_notion.failed", seen["notion.failed"], secrets)
					gate.next(1, nil)
					send(t, "notion", "after the stop", "succeeded", "")
				})
				for provider, refusal := range map[string]http.HandlerFunc{
					"microsoft_graph": answerRenewal(401, "", "", `{"error":"invalid_client"}`),
					"notion":          answerRenewal(400, "", "", `{"error":"invalid_grant"}`),
					"github":          answerRenewal(404, "", "", `{"message":"Not Found"}`),
				} {
					t.Run(provider+" refusal", func(t *testing.T) {
						gate.next(1, refusal)
						send(t, provider, "refused", "failed", "platform.authentication_required")
						status(t, provider, "refresh_failed")
						before := gate.count()
						send(t, provider, "after the refusal", "failed", "platform.authentication_required")
						if gate.count() != before {
							t.Fatal("a refused login was renewed again")
						}
					})
				}
				t.Logf("renewals: %s", time.Since(renewals))
			})
			var diagnosis goldenDiagnosis
			if err := process.rpc.call(ctx, "run.diagnose", map[string]any{"run_id": runID}, &diagnosis); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(diagnosis)
			if err != nil {
				t.Fatal(err)
			}
			requireConnectorSecretsAbsent(t, string(raw), secrets)
			if err := process.stopAndWait(10 * time.Second); err != nil {
				t.Fatal(err)
			}
			requireConnectorSecretsAbsent(t, process.output.String(), secrets)
			t.Logf("real binary serve/CLI/HTTP; backend=%s; four providers; one serve; elapsed=%s (binary build excluded)", backend, time.Since(started))
		})
	}
}

func connectPublicConnectorCode(t *testing.T, command func(string, ...string) string, key, provider, tokenURL, clientID, secret string, extra ...string) {
	t.Helper()
	args := []string{"connections", "connect", key, "--grant", "authorization_code", "--provider", provider, "--auth-url", strings.TrimSuffix(tokenURL, "/token") + "/authorize", "--token-url", tokenURL, "--client-id", clientID, "--client-secret-stdin", "--redirect-url", "http://127.0.0.1/callback", "--json"}
	var begun struct{ State string }
	if err := json.Unmarshal([]byte(command(secret+"\n", append(args, extra...)...)), &begun); err != nil || begun.State == "" {
		t.Fatalf("public auth-code begin: %v", err)
	}
	command("fixture-code\n", "connections", "callback", key, "--state", begun.State, "--code-stdin", "--json")
}

func requireConnectorSecretsAbsent(t testing.TB, text string, secrets []string) {
	t.Helper()
	for _, secret := range secrets {
		if secret != "" && strings.Contains(text, secret) {
			t.Fatal("public output exposed a fixture credential (output withheld)")
		}
	}
}

func requireConnectorCall(t *testing.T, calls <-chan connectorapi.Call, method, path, auth string, body map[string]any) {
	t.Helper()
	select {
	case got := <-calls:
		if got.Method != method || got.Path != path || got.Auth != auth || !reflect.DeepEqual(got.Body, body) {
			t.Fatalf("provider request mismatch: method=%s path=%s body=%s; credential withheld", got.Method, got.Path, got.Raw)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("successful public result has no provider HTTP effect")
	}
}

func waitConnectorPublicResult(t *testing.T, process *releaseServeProcess, runID, name string, count int, secrets []string) goldenEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var found goldenEvent
	err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		var page struct {
			Events []goldenEvent `json:"events"`
		}
		if err := process.rpc.call(ctx, "event.list", map[string]any{"filter": map[string]any{"run_id": runID, "event_name": name}}, &page); err != nil {
			return false, err
		}
		seen := len(page.Events)
		for _, event := range page.Events {
			if event.CreatedAt.After(found.CreatedAt) {
				found = event
			}
		}
		if seen > count {
			return false, fmt.Errorf("public %s has %d receipts, want %d", name, seen, count)
		}
		return seen == count, nil
	})
	if err != nil {
		t.Fatalf("wait for public terminal activity %s: %v\n%s", name, err, process.output.String())
	}
	if found.EventID == "" || found.ExecutionMode != "live" {
		t.Fatalf("activity did not execute through live dispatch: %#v", found)
	}
	raw, err := json.Marshal(found)
	if err != nil {
		t.Fatal(err)
	}
	requireConnectorSecretsAbsent(t, string(raw), secrets)
	return found
}

func postConnectorGitHubWebhook(t *testing.T, process *releaseServeProcess, origin string, client *http.Client, runID string, github *connectorapi.GitHub) {
	t.Helper()
	client.Timeout = 5 * time.Second
	body := []byte(`{"action":"opened","installation":{"id":1001},"repository":{"owner":{"login":"octocat"},"name":"hello-world"},"issue":{"number":7,"title":"Generated issue"}}`)
	post := func(delivery, secret string) (int, string) {
		t.Helper()
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write(body)
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/webhooks/connectors/github", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("X-GitHub-Delivery", delivery)
		request.Header.Set("X-GitHub-Event", "issues")
		request.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, string(raw)
	}
	before, err := listGoldenEvents(t.Context(), process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := post("hostile-delivery", "wrong-signing-key"); status != http.StatusUnauthorized {
		t.Fatalf("hostile GitHub signature HTTP=%d", status)
	}
	after, err := listGoldenEvents(t.Context(), process.rpc, runID)
	if err != nil {
		t.Fatalf("hostile GitHub delivery event read failed: %v", err)
	}
	beforeIDs, afterIDs := connectorPublishedEventIDs(before), connectorPublishedEventIDs(after)
	if !reflect.DeepEqual(beforeIDs, afterIDs) {
		t.Fatalf("hostile GitHub delivery changed event IDs: before=%v after=%v", beforeIDs, afterIDs)
	}
	if calls := github.Calls.Load(); calls != 1 {
		t.Fatalf("hostile GitHub delivery changed provider call count: got=%d want=1", calls)
	}
	if status, response := post("catalog-delivery", "connector-webhook-secret"); status != http.StatusAccepted {
		var logs struct {
			Logs []goldenRuntimeLog `json:"logs"`
		}
		if err := process.rpc.call(t.Context(), "runtime.logs", map[string]any{"component": "inbound-gateway", "limit": 20, "order": "desc"}, &logs); err == nil {
			raw, err := json.Marshal(logs)
			if err == nil {
				requireConnectorSecretsAbsent(t, string(raw), []string{"connector-webhook-secret", "fixture-github-installation-token"})
				t.Logf("public inbound failure readback: %s", raw)
			}
		}
		t.Logf("served failure output: %s", process.output.String())
		t.Fatalf("signed GitHub delivery HTTP=%d: %s", status, response)
	}
	waitConnectorPublicResult(t, process, runID, "send_github_webhook.succeeded", 1, []string{"connector-webhook-secret", "fixture-github-installation-token"})
	requireConnectorCall(t, github.SideEffects, github.Fixture.Expected.Method, "/repos/octocat/hello-world/issues", github.Fixture.Expected.Headers["Authorization"], github.Fixture.Expected.Body)
	before, err = listGoldenEvents(t.Context(), process.rpc, runID)
	if err != nil {
		t.Fatal(err)
	}
	if status, response := post("catalog-delivery", "connector-webhook-secret"); status != http.StatusOK || !strings.Contains(response, "duplicate") {
		t.Fatalf("duplicate GitHub delivery HTTP=%d: %s", status, response)
	}
	after, err = listGoldenEvents(t.Context(), process.rpc, runID)
	if err != nil || !reflect.DeepEqual(connectorPublishedEventIDs(before), connectorPublishedEventIDs(after)) || github.Calls.Load() != 2 {
		t.Fatal("duplicate GitHub delivery repeated publication or provider effect")
	}
}

func postConnectorSlackWebhook(t *testing.T, process *releaseServeProcess, origin string, client *http.Client, runID string, slack *connectorapi.Slack, secrets []string) {
	t.Helper()
	client.Timeout = 5 * time.Second
	post := func(body []byte, timestamp time.Time, secret string) (int, string, string) {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, origin+"/webhooks/connectors/slack", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		stamp := fmt.Sprint(timestamp.Unix())
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "slack-signed-journey")
		request.Header.Set("X-Slack-Request-Timestamp", stamp)
		if secret != "" {
			mac := hmac.New(sha256.New, []byte(secret))
			_, _ = mac.Write([]byte("v0:" + stamp + ":"))
			_, _ = mac.Write(body)
			request.Header.Set("X-Slack-Signature", "v0="+hex.EncodeToString(mac.Sum(nil)))
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		requireConnectorSecretsAbsent(t, string(raw), secrets)
		return response.StatusCode, string(raw), response.Header.Get("Content-Type")
	}
	snapshot := func() []goldenEvent {
		t.Helper()
		events, err := listGoldenEvents(t.Context(), process.rpc, runID)
		if err != nil {
			t.Fatal(err)
		}
		return events
	}
	unchanged := func(before []goldenEvent, calls int64) {
		t.Helper()
		beforeIDs, afterIDs := connectorPublishedEventIDs(before), connectorPublishedEventIDs(snapshot())
		if !reflect.DeepEqual(beforeIDs, afterIDs) {
			t.Fatalf("Slack control changed publication IDs: before=%v after=%v", beforeIDs, afterIDs)
		}
		if got := slack.Calls.Load(); got != calls {
			t.Fatalf("Slack control changed provider call count: got=%d want=%d", got, calls)
		}
		if slack.TokenCalls.Load() != 0 || len(slack.SideEffects) != 0 {
			t.Fatal("Slack control changed token exchanges or left an extra effect")
		}
	}
	before := snapshot()
	challenge := []byte(`{"type":"url_verification","challenge":"signed-slack-challenge"}`)
	if status, body, contentType := post(challenge, time.Now(), "slack-webhook-secret"); status != http.StatusOK || body != "signed-slack-challenge" || contentType != "text/plain; charset=utf-8" {
		t.Fatalf("Slack challenge HTTP=%d content-type=%q body=%q", status, contentType, body)
	}
	unchanged(before, 3)
	body := []byte(`{"type":"event_callback","event_id":"signed-slack-delivery","token":"redacted-slack-token","event":{"type":"app_mention","channel":"C-INBOUND","text":"<@U-BOT> signed Slack callback","user":"U-SYNTHETIC"}}`)
	for _, control := range []struct {
		name, secret string
		timestamp    time.Time
	}{
		{"missing-signature", "", time.Now()},
		{"bad-signature", "wrong-signing-key", time.Now()},
		{"stale-timestamp", "slack-webhook-secret", time.Now().Add(-10 * time.Minute)},
	} {
		if status, response, _ := post(body, control.timestamp, control.secret); status != http.StatusUnauthorized {
			t.Fatalf("Slack %s HTTP=%d: %s", control.name, status, response)
		}
		unchanged(before, 3)
	}
	type slackPublicationReceipt struct {
		Status          string   `json:"status"`
		RunID           string   `json:"run_id"`
		FlowPath        string   `json:"flow_path"`
		Provider        string   `json:"provider"`
		ProviderEventID string   `json:"provider_event_id"`
		ProviderType    string   `json:"provider_event_type"`
		PublicationID   string   `json:"publication_id"`
		EventIDs        []string `json:"event_ids"`
		EventNames      []string `json:"event_names"`
	}
	var receipt slackPublicationReceipt
	status, response, _ := post(body, time.Now(), "slack-webhook-secret")
	if status != http.StatusAccepted || json.Unmarshal([]byte(response), &receipt) != nil || receipt.Status != "accepted" || receipt.RunID != runID || receipt.FlowPath != "." || receipt.Provider != "slack" || receipt.ProviderEventID != "signed-slack-delivery" || receipt.ProviderType != "app_mention" || receipt.PublicationID == "" || len(receipt.EventIDs) != 1 || receipt.EventIDs[0] == "" || !reflect.DeepEqual(receipt.EventNames, []string{"inbound.slack.app_mention"}) {
		t.Fatalf("Slack signed callback HTTP=%d receipt=%s", status, response)
	}
	result := waitConnectorPublicResult(t, process, runID, "send_slack_webhook.succeeded", 1, append(secrets, "redacted-slack-token"))
	requireConnectorCall(t, slack.SideEffects, "POST", "/api/chat.postMessage", "Bearer "+connectorapi.SlackBotToken, map[string]any{"channel": "C-INBOUND", "text": "signed-slack-delivery"})
	var published []goldenEvent
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		events, err := listGoldenEvents(ctx, process.rpc, runID)
		published = nil
		for _, event := range events {
			if event.EventName == "inbound.slack.app_mention" {
				published = append(published, event)
			}
		}
		return len(published) == 1 && len(published[0].Deliveries) == 1 && published[0].Deliveries[0].Terminal, err
	}); err != nil {
		t.Fatalf("Slack callback delivery did not settle: %v publications=%+v", err, published)
	}
	if len(published) != 1 || published[0].EventID != receipt.EventIDs[0] || published[0].RunID != runID || result.SourceEventID != published[0].EventID {
		t.Fatalf("Slack publication/result identity mismatch: publications=%+v result=%+v", published, result)
	}
	input := published[0]
	wantBody := map[string]any{"type": "event_callback", "event_id": "signed-slack-delivery", "token": "[redacted]", "event": map[string]any{"type": "app_mention", "channel": "C-INBOUND", "text": "<@U-BOT> signed Slack callback", "user": "U-SYNTHETIC"}}
	wantHeaders := map[string]any{"slack_event_id": "signed-slack-delivery", "slack_event_type": "app_mention", "user_agent": "slack-signed-journey"}
	delivery := input.Deliveries[0]
	if input.Source != "inbound-gateway" || input.ProducerType != "external" || input.ExecutionMode != "live" || input.Payload["provider"] != "slack" || input.Payload["provider_event_id"] != "signed-slack-delivery" || input.Payload["provider_delivery_id"] != "signed-slack-delivery" || input.Payload["provider_event_type"] != "app_mention" || input.Payload["event_type"] != "app_mention" || !reflect.DeepEqual(input.Payload["payload"], wantBody) || !reflect.DeepEqual(input.Payload["headers"], wantHeaders) {
		t.Fatalf("Slack admitted payload/route mismatch: %+v", input)
	}
	if delivery.SubscriberType != "node" || delivery.SubscriberID != "Lg.c2xhY2std2ViaG9vay13b3JrZXI" || delivery.Status != "delivered" || delivery.Target.Kind != "existing_entity" || delivery.Target.FlowID != "." || delivery.Target.FlowInstance != runID || delivery.Target.EntityID != input.EntityID || input.NoDelivery != nil || len(input.DeadLetters) != 0 {
		t.Fatalf("Slack callback lost its exact subscribed route/settlement: %+v", input)
	}
	before = snapshot()
	status, response, _ = post(body, time.Now(), "slack-webhook-secret")
	var duplicate slackPublicationReceipt
	if status != http.StatusOK || json.Unmarshal([]byte(response), &duplicate) != nil || duplicate.Status != "duplicate" {
		t.Fatalf("Slack replay HTTP=%d receipt=%s", status, response)
	}
	receipt.Status = "duplicate"
	if !reflect.DeepEqual(receipt, duplicate) {
		t.Fatalf("Slack replay changed original receipt: original=%+v replay=%+v", receipt, duplicate)
	}
	unchanged(before, 4)
}

func connectorPublishedEventIDs(events []goldenEvent) []string {
	ids := make([]string, 0, len(events))
	for _, event := range events {
		// Diagnostic persistence can finish after its legitimate activity result.
		if event.EventName == "platform.runtime_log" {
			continue
		}
		ids = append(ids, event.EventID)
	}
	slices.Sort(ids)
	return ids
}

func TestEmbeddedConnectorPublicationSnapshotRetainsEveryNonDiagnosticEvent(t *testing.T) {
	events := []goldenEvent{
		{EventID: "diagnostic", EventName: "platform.runtime_log"},
		{EventID: "raw", EventName: "inbound.github.raw.issues"},
		{EventID: "normalized", EventName: "inbound.github.issue_opened"},
		{EventID: "activity", EventName: "platform.activity_requested"},
		{EventID: "business", EventName: "send_github.succeeded"},
		{EventID: "similar-name", EventName: "platform.runtime_log.unexpected"},
	}
	want := []string{"activity", "business", "normalized", "raw", "similar-name"}
	if got := connectorPublishedEventIDs(events); !reflect.DeepEqual(got, want) {
		t.Fatalf("publication IDs=%v, want %v", got, want)
	}
	if got := connectorPublishedEventIDs(append(events, goldenEvent{EventID: "hostile", EventName: "inbound.github.raw.issues"})); reflect.DeepEqual(got, want) {
		t.Fatal("snapshot comparison hid an additional raw publication")
	}
}

// renewalGate stands in front of the providers. It can refuse the next calls
// with 401 and answer the next renewal in their place.
type renewalGate struct {
	refused chan struct{}

	mu       sync.Mutex
	refuse   int
	answer   http.HandlerFunc
	renewals int
}

func (g *renewalGate) front(t *testing.T, target string) string {
	address, err := url.Parse(target)
	if err != nil {
		t.Fatal(err)
	}
	provider := httputil.NewSingleHostReverseProxy(address)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		answer := http.HandlerFunc(provider.ServeHTTP)
		if strings.HasSuffix(r.URL.Path, "/token") || strings.HasSuffix(r.URL.Path, "/access_tokens") {
			g.renewals++
			if g.answer != nil {
				answer, g.answer = g.answer, nil
			}
		} else if g.refuse > 0 {
			g.refuse--
			answer = func(w http.ResponseWriter, r *http.Request) {
				answerRenewal(401, "", "", `{"message":"token expired"}`)(w, r)
				g.refused <- struct{}{}
			}
		}
		g.mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func (g *renewalGate) next(refuse int, answer http.HandlerFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for len(g.refused) > 0 {
		<-g.refused
	}
	g.refuse, g.answer = refuse, answer
}

func (g *renewalGate) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.renewals
}

func answerRenewal(status int, header, value, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if header != "" {
			w.Header().Set(header, value)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func writeConnectorPublicSource(t *testing.T, root string, endpoints map[string]string, githubInput map[string]any, command func(string, ...string) string) {
	t.Helper()
	writeReleaseFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [slack.requested, notion.requested, microsoft_graph.requested, microsoft_graph_second.requested, microsoft_graph_approved.requested, github.requested, inbound.github.issue_opened, inbound.slack.app_mention]\n")
	inputs := map[string]any{}
	nodes := map[string]any{}
	literal := func(value any) *yaml.Node {
		node := &yaml.Node{}
		if err := node.Encode(value); err != nil {
			t.Fatal(err)
		}
		if node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
			node.Style = yaml.DoubleQuotedStyle
		}
		return node
	}
	githubValues := map[string]any{}
	for key, value := range githubInput {
		githubValues[key] = literal(value)
	}
	activities := map[string]struct {
		tool  string
		input map[string]any
	}{
		"slack":           {"post_message", map[string]any{"channel": literal("C123"), "text": "payload.text"}},
		"notion":          {"append_block_children", map[string]any{"block_id": literal("block-123"), "children": []any{map[string]any{"object": literal("block"), "type": literal("paragraph"), "paragraph": map[string]any{"rich_text": []any{map[string]any{"type": literal("text"), "text": map[string]any{"content": literal("hello from swarm")}}}}}}}},
		"microsoft_graph": {"send_mail", map[string]any{"user_id": literal("user@example.com"), "to_recipients": []any{map[string]any{"emailAddress": map[string]any{"address": literal("recipient@example.com")}}}, "subject": "payload.text", "content": "payload.text"}},
		"github":          {"create_issue", githubValues},
	}
	origins := map[string]string{"slack": "https://slack.com", "notion": "https://api.notion.com", "microsoft_graph": "https://graph.microsoft.com", "github": "https://api.github.com"}
	for provider, activity := range activities {
		inputs[provider+".requested"] = map[string]any{"text": "text"}
		nodes[provider+"-worker"] = map[string]any{provider + ".requested": map[string]any{"activity": map[string]any{"id": "send_" + provider, "tool": provider + "." + activity.tool, "input": activity.input}}}
		command("", "import", provider, "--flow", root, "--json")
		path := filepath.Join(root, provider, "connector.yaml")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if err := yaml.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		for _, entry := range body["tools"].(map[string]any) {
			httpBody := entry.(map[string]any)["http"].(map[string]any)
			url := httpBody["url"].(string)
			if !strings.HasPrefix(url, origins[provider]+"/") {
				t.Fatal("embedded connector changed its exact provider origin")
			}
			httpBody["url"] = endpoints[provider] + strings.TrimPrefix(url, origins[provider])
		}
		raw, err = yaml.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, path, string(raw))
	}
	inputs["microsoft_graph_second.requested"] = map[string]any{"text": "text"}
	nodes["microsoft_graph-second-worker"] = map[string]any{"microsoft_graph_second.requested": map[string]any{"activity": map[string]any{"id": "send_microsoft_graph_second", "tool": "microsoft_graph.send_mail", "input": activities["microsoft_graph"].input}}}
	inputs["microsoft_graph_approved.requested"] = map[string]any{"text": "text"}
	nodes["microsoft_graph-approved-worker"] = map[string]any{
		"microsoft_graph_approved.requested":               map[string]any{"activity": map[string]any{"id": "send_microsoft_graph_approved", "tool": "microsoft_graph.send_mail", "input": activities["microsoft_graph"].input, "approval": map[string]any{"decision": "send_mail"}}},
		"send_microsoft_graph_approved.revision_requested": map[string]any{"guard": true},
	}
	nodes["github-webhook-worker"] = map[string]any{"inbound.github.issue_opened": map[string]any{"activity": map[string]any{"id": "send_github_webhook", "tool": "github.create_issue", "input": githubValues}}}
	// The shipped raw body is opaque JSON; acknowledge its typed delivery ID without selecting body members.
	nodes["slack-webhook-worker"] = map[string]any{"inbound.slack.app_mention": map[string]any{"activity": map[string]any{"id": "send_slack_webhook", "tool": "slack.post_message", "input": map[string]any{"channel": literal("C-INBOUND"), "text": "payload.provider_event_id"}}}}
	for path, document := range map[string]any{"events.yaml": inputs, "nodes.yaml": nodes} {
		raw, err := yaml.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		writeReleaseFile(t, filepath.Join(root, path), string(raw))
	}
}
