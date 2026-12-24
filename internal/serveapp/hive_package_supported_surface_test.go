package serveapp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/tests/support/testutil"
	"gopkg.in/yaml.v3"
)

func TestHivePackageCommandsUseCapturedBytesAndServe(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) { proveHivePackageCommands(t, backend) })
	}
}

func proveHivePackageCommands(t *testing.T, backend string) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	t.Setenv("SWARM_MANAGED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "managed.json"))
	work := t.TempDir()
	parent := filepath.Join(work, "parent")
	example := filepath.Join(repoRootForTest(), "examples/routing/root-ingress")
	copyReleaseFixtureTree(t, example, parent)
	manifest := "version: 1.0.0\nplatform_version: '*'\n"
	read := func(root, label string) string {
		t.Helper()
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(label)))
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	flow := map[string]string{}
	for _, file := range []string{"manifest.yaml", "schema.yaml", "events.yaml", "nodes.yaml", "tests/visible-smoke.yaml"} {
		flow[file] = read(example, file)
	}
	provider := filepath.Join(repoRootForTest(), "packs/providers/twilio")
	notion := filepath.Join(repoRootForTest(), "packs/providers/notion")
	const commit = "0123456789abcdef0123456789abcdef01234567"
	raw := "https://raw.githubusercontent.com/division-sh/hive/" + commit + "/"
	ref := commit + " refs/heads/main\n"
	responses := map[string]string{
		"https://github.com/division-sh/hive.git/info/refs?service=git-upload-pack": fmt.Sprintf("001e# service=git-upload-pack\n0000%04x%s0000", len(ref)+4, ref),
	}
	entries := make([]map[string]any, 0)
	add := func(category, name, kind, version string, files map[string]string) {
		path := category + "/" + name
		entries = append(entries, map[string]any{"name": name, "type": kind, "version": version, "path": path, "description": "Synthetic entry", "files": slices.Sorted(maps.Keys(files))})
		for file, body := range files {
			responses[raw+path+"/"+file] = body
		}
	}
	add("automation", "tiny-flow", "flow", "1.0.0", flow)
	nested := map[string]string{
		"manifest.yaml": manifest, "schema.yaml": "stages: []\n", "data/example.txt": "captured resource\n",
		"tools.yaml": `lookup:
  handler_type: http
  credentials: [lookup_key]
  http:
    method: GET
    url: https://example.invalid/lookup
    headers: {X-Token: '{{credentials.lookup_key}}'}
`,
	}
	for _, child := range []string{"alpha", "beta"} {
		nested[child+"/manifest.yaml"] = manifest
		nested[child+"/schema.yaml"] = "stages: []\n"
		nested[child+"/twilio/manifest.yaml"] = read(provider, "manifest.yaml")
		nested[child+"/twilio/trigger.yaml"] = read(provider, "trigger.yaml")
		nested[child+"/notion/manifest.yaml"] = read(notion, "manifest.yaml")
		nested[child+"/notion/connector.yaml"] = read(notion, "connector.yaml")
	}
	add("automation", "tiny-child", "flow", "1.0.0", nested)
	add("messaging", "sms-demo", "provider", "0.1.0", map[string]string{
		"manifest.yaml": read(provider, "manifest.yaml"), "trigger.yaml": read(provider, "trigger.yaml"),
	})
	telegram := filepath.Join(repoRootForTest(), "packs/providers/telegram")
	chatMembers := map[string]string{
		"manifest.yaml": strings.Replace(read(telegram, "manifest.yaml"), "call_provider_actions: [", "call_provider_actions: [credential_probe, ", 1),
		"trigger.yaml":  read(telegram, "trigger.yaml"),
		"channel.yaml":  read(telegram, "channel.yaml"),
		"connector.yaml": read(telegram, "connector.yaml") + `
  credential_probe:
    category: provider_connector
    handler_type: http
    credentials: [extra_key]
    response_success: {kind: http_status_2xx}
    http:
      method: GET
      url: https://example.invalid/probe
      headers: {X-Token: '{{credentials.extra_key}}'}
`,
	}
	add("messaging", "chat-demo", "provider", "0.1.0", chatMembers)
	chatStarter := map[string]string{"manifest.yaml": manifest, "schema.yaml": "stages: []\n"}
	for file, body := range chatMembers {
		chatStarter["chat-demo/"+file] = body
	}
	add("automation", "chat-starter", "flow", "1.0.0", chatStarter)
	index, err := yaml.Marshal(map[string]any{"entries": entries})
	if err != nil {
		t.Fatal(err)
	}
	responses[raw+"index.yaml"] = string(index)
	oldTransport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = oldTransport })
	var acquisition atomic.Bool
	http.DefaultTransport = servePublicIngressRoundTripper(func(req *http.Request) (*http.Response, error) {
		if req.URL.Hostname() == "127.0.0.1" {
			return oldTransport.RoundTrip(req)
		}
		body, found := responses[req.URL.String()]
		if !acquisition.Load() || !found || req.Method != http.MethodGet {
			return nil, fmt.Errorf("unexpected non-local request during Hive proof: %s %s", req.Method, req.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	run := func(dir, want string, args ...string) string {
		t.Helper()
		var out, errOut bytes.Buffer
		if code := executeCLIFrom(t.Context(), dir, args, &out, &errOut, nil); code != 0 || !strings.Contains(out.String(), want) {
			t.Fatalf("swarm %v exit=%d, want %q\n%s\n%s", args, code, want, out.String(), errOut.String())
		}
		return out.String()
	}
	checkLines := func(output string, want ...string) {
		t.Helper()
		if !strings.HasSuffix(output, "swarm serve names whatever is still missing when it starts.\n") {
			t.Fatalf("missing final serve guidance:\n%s", output)
		}
		var got []string
		for _, line := range strings.Split(output, "\n") {
			if strings.HasPrefix(line, "Events: ") || strings.HasPrefix(line, "Tools: ") || strings.HasPrefix(line, "Credential: ") ||
				strings.HasPrefix(line, "  swarm secrets set ") || strings.HasPrefix(line, "  swarm connections connect ") || strings.HasPrefix(line, "  swarm channel connect ") {
				got = append(got, line)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("teaching lines = %q, want %q\nfull output:\n%s", got, want, output)
		}
	}
	checkChat := func(output, prefix, suffix string) {
		t.Helper()
		var got []string
		for _, line := range strings.Split(output, "\n") {
			if strings.HasPrefix(line, prefix+"channel connect ") || strings.HasPrefix(line, prefix+"secrets set ") || strings.HasPrefix(line, prefix+"connections connect ") {
				got = append(got, line)
			}
		}
		want := []string{prefix + "channel connect chat-demo" + suffix, prefix + "secrets set -- 'chat-demo.extra_key'" + suffix}
		if !slices.Equal(got, want) || !strings.HasSuffix(output, "swarm serve names whatever is still missing when it starts.\n") {
			t.Fatalf("connection setup = %q, want %q and final serve guidance:\n%s", got, want, output)
		}
	}
	serve := func(dir, emission string) {
		t.Helper()
		args := []string{"serve", "--workspace-backend", "host", "--swarm-dir", t.TempDir(), "--api-listen-addr", "127.0.0.1:0", "--mcp-listen-addr", "127.0.0.1:0"}
		if backend == "postgres" {
			args = append(args, "--store", "postgres", "--config", writeChannelOnboardingPostgresRuntimeConfig(t, testutil.StartPostgresDSN(t)))
		} else {
			// The new project has its own token; use the RPC client's fixture token.
			tokenFile := filepath.Join(t.TempDir(), "api-token")
			if err := os.WriteFile(tokenFile, []byte(apiv1.DefaultLoopbackAPIToken), 0o600); err != nil {
				t.Fatal(err)
			}
			args = append(args, "--dev", "--no-feed", "--api-token-file", tokenFile)
		}
		process := startRuntimeTestProcessWithRunner(t, dir, cliapp.ServeOptions{}, func(ctx context.Context, root string, opts cliapp.ServeOptions) int {
			return executeCLIFrom(ctx, root, args, opts.Output, opts.ErrorOutput, Run)
		})
		process.waitForReadyLine()
		output := process.outputString()
		if !strings.Contains(output, "store                      "+backend+" ·") {
			t.Fatalf("expected %s serve store:\n%s", backend, output)
		}
		if emission != "" {
			endpoint := "http://" + serveRuntimeAPIListenerFromOutput(t, output) + "/v1/rpc"
			payload := map[string]any{"item_id": "same-flow"}
			if emission != "item.processed" {
				payload["parent_note"] = "extra-field"
			}
			seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"event_name": "item.received", "bundle_hash": servedEventPublishFixtureBundleHash(t, dir), "payload": payload, "idempotency_key": "hive-routing"})
			a9RequireIngressDeliveries(t, endpoint, seed.EventID, 1)
			event := r7ObserverPublicEmission(t, endpoint, seed.RunID, seed.EventID, emission)
			a9RequireIngressDeliveries(t, endpoint, event.EventID, 1)
			if event.Payload["item_id"] != "same-flow" {
				t.Fatalf("imported handler changed the input: %+v", event)
			}
		}
		if code := process.stop(); code != 0 {
			t.Fatalf("serve did not join: exit=%d\n%s", code, process.outputString())
		}
	}
	acquisition.Store(true)
	checkLines(run(work, "Created tiny-flow", "new", "tiny-flow"),
		"Events: item.received")
	var out, errOut bytes.Buffer
	if code := executeCLIFrom(t.Context(), parent, []string{"import", "sms-dem"}, &out, &errOut, nil); code == 0 || !strings.Contains(errOut.String(), `Did you mean "sms-demo"?`) {
		t.Fatalf("unknown Hive name not distinguished: exit=%d\n%s\n%s", code, out.String(), errOut.String())
	}
	acquisition.Store(false)
	newProject := filepath.Join(work, "tiny-flow")
	for file, want := range flow {
		if got := read(newProject, file); got != want {
			t.Fatalf("new altered captured member %s", file)
		}
	}
	run(newProject, "verify ok", "verify", "--portable")
	run(newProject, "swarm test ok: scenarios=1", "test")
	serve(newProject, "item.processed")
	connected := filepath.Join(work, "connected")
	for label, body := range map[string]string{
		"manifest.yaml": manifest,
		"schema.yaml":   "inputs: [item.received]\nconnect:\n  - {event: item.received, from: ., to: tiny-flow}\n",
		"events.yaml":   "item.received:\n  item_id: text\n  parent_note: text\n",
		"tests/connected.yaml": `name: parent feeds imported child
steps:
  - publish: item.received
    payload: {item_id: same-flow, parent_note: extra-field}
expect:
  events:
    include: [tiny-flow/item.processed]
`,
	} {
		writeWorkflowValidationFixtureFile(t, filepath.Join(connected, label), body)
	}
	acquisition.Store(true)
	checkLines(run(work, "Imported tiny-flow", "import", "tiny-flow", "--flow", "connected"),
		"Events: tiny-flow/item.received")
	acquisition.Store(false)
	for file := range flow {
		if standalone, imported := read(newProject, file), read(filepath.Join(connected, "tiny-flow"), file); standalone != imported {
			t.Fatalf("standalone and child bytes differ for %s", file)
		}
	}
	run(connected, "verify ok", "verify", "--portable")
	run(connected, "swarm test ok: scenarios=1", "test")
	serve(connected, "tiny-flow/item.processed")
	acquisition.Store(true)
	checkLines(run(work, "Created tiny-child", "new", "tiny-child"),
		"Events: alpha/inbound.twilio.raw, beta/inbound.twilio.raw",
		"Tools: alpha/notion.append_block_children, beta/notion.append_block_children, lookup",
		"  swarm connections connect notion.notion_oauth # for alpha/notion",
		"  swarm connections connect notion.notion_oauth # for beta/notion",
		"  swarm secrets set -- 'lookup_key'",
		"  swarm secrets set -- 'twilio.webhook_signing_secret' # for alpha/twilio",
		"  swarm secrets set -- 'twilio.webhook_signing_secret' # for beta/twilio")
	checkChat(run(work, "Created chat-starter", "new", "chat-starter"), "  swarm ", " # for chat-demo")
	acquisition.Store(false)
	for _, name := range []string{"tiny-child", "chat-starter"} {
		project := filepath.Join(work, name)
		run(project, "verify ok", "verify", "--portable")
		serve(project, "")
	}
	for _, name := range []string{"sms-demo", "tiny-child"} {
		acquisition.Store(true)
		output := run(work, "Imported "+name, "import", name, "--flow", "parent")
		if name == "sms-demo" {
			checkLines(output, "Events: inbound.sms-demo.raw", "Credential: swarm secrets set -- 'sms-demo.webhook_signing_secret'")
		} else {
			checkLines(output,
				"Events: tiny-child/alpha/inbound.twilio.raw, tiny-child/beta/inbound.twilio.raw",
				"Tools: tiny-child/alpha/notion.append_block_children, tiny-child/beta/notion.append_block_children, tiny-child/lookup",
				"Credential: swarm connections connect notion.notion_oauth # for tiny-child/alpha/notion",
				"Credential: swarm connections connect notion.notion_oauth # for tiny-child/beta/notion",
				"Credential: swarm secrets set -- 'lookup_key' # for tiny-child",
				"Credential: swarm secrets set -- 'twilio.webhook_signing_secret' # for tiny-child/alpha/twilio",
				"Credential: swarm secrets set -- 'twilio.webhook_signing_secret' # for tiny-child/beta/twilio")
		}
		run(parent, "(unchanged)", "import", name)
		acquisition.Store(false)
		run(parent, "verify ok", "verify", "--portable")
		serve(parent, "")
	}
	acquisition.Store(true)
	checkChat(run(parent, "Imported chat-demo", "import", "chat-demo"), "Credential: swarm ", "")
	acquisition.Store(false)
	run(parent, "verify ok", "verify", "--portable")
	serve(parent, "")
	run(parent, "sms-demo", "describe", "pack", "sms-demo")
}
