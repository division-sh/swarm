package cliapp

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/packartifact"
)

type hiveIndexTransport func(*http.Request) (*http.Response, error)

func (f hiveIndexTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestGeneratedHiveIndexSharesDeclarationOwners(t *testing.T) {
	root := t.TempDir()
	copyFixture := func(destination, source string) {
		t.Helper()
		if err := os.CopyFS(filepath.Join(root, destination), os.DirFS(filepath.Join("..", "..", source))); err != nil {
			t.Fatal(err)
		}
	}
	copyFixture("automations/tiny-flow", "examples/routing/root-ingress")
	copyFixture("automations/tiny-flow/twilio", "packs/providers/twilio")
	copyFixture("messaging/sms-demo", "packs/providers/twilio")
	writeFixture := func(file, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, file), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	schema, err := os.ReadFile(filepath.Join(root, "automations/tiny-flow/schema.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeFixture("automations/tiny-flow/schema.yaml", string(schema)+"\noutputs: [item.processed]\n")
	writeFixture("automations/tiny-flow/tools.yaml", `lookup:
  handler_type: http
  credentials: [lookup_key]
  http:
    method: GET
    url: https://example.invalid/lookup
    headers: {X-Token: '{{credentials.lookup_key}}'}
`)
	const descriptions = `entries:
  tiny-flow: {description: "Processes a received item"}
  sms-demo: {description: "Receives signed SMS events"}
`
	var index, repeat bytes.Buffer
	for _, output := range []*bytes.Buffer{&index, &repeat} {
		if err := GenerateHiveIndex(root, strings.NewReader(descriptions), output); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(index.Bytes(), repeat.Bytes()) || strings.Contains(index.String(), "category:") {
		t.Fatalf("index varied or declared a category:\n%s\n%s", &index, &repeat)
	}
	const commit = "0123456789abcdef0123456789abcdef01234567"
	ref := commit + " refs/heads/main\n"
	refs := "https://github.com/division-sh/hive.git/info/refs?service=git-upload-pack"
	bodyURL := "https://raw.githubusercontent.com/division-sh/hive/" + commit + "/index.yaml"
	var requests []string
	originalTransport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = originalTransport })
	http.DefaultTransport = hiveIndexTransport(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req.URL.String())
		var body string
		switch req.URL.String() {
		case refs:
			body = fmt.Sprintf("001e# service=git-upload-pack\n0000%04x%s0000", len(ref)+4, ref)
		case bodyURL:
			body = index.String()
		default:
			return nil, fmt.Errorf("unexpected member read: %s", req.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	catalog, err := packartifact.ReadHiveCatalog(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	entries, err := catalog.BrowseEntries()
	if err != nil || len(entries) != 2 || !reflect.DeepEqual(requests, []string{refs, bodyURL}) {
		t.Fatalf("browse: got %+v, %v; requests %v", entries, err, requests)
	}
	flow, provider := entries[0], entries[1]
	if flow.Category() != "automations" || flow.Name != "tiny-flow" || len(flow.Providers) != 1 ||
		flow.Providers[0].Path != "twilio" || !reflect.DeepEqual(flow.Tools, []string{"lookup"}) ||
		!reflect.DeepEqual(flow.Secrets, []packartifact.PackageRequirement{
			{Kind: packartifact.PackageSecret, Name: "lookup_key", Path: "."},
			{Kind: packartifact.PackageSecret, Name: "twilio.webhook_signing_secret", Path: "twilio"},
		}) {
		t.Fatalf("wrong flow facts: %+v", flow.PackageFacts)
	}
	var pins []packartifact.PackageEvent
	for _, event := range flow.Events {
		if event.Provider == "" {
			pins = append(pins, event)
		}
	}
	wantPins := []packartifact.PackageEvent{
		{Name: "item.received", Flow: ".", Direction: "input", Fields: []packartifact.PackageEventField{{Name: "item_id", Type: "text", Required: true}}},
		{Name: "item.processed", Flow: ".", Direction: "output", Fields: []packartifact.PackageEventField{{Name: "item_id", Type: "text"}}},
	}
	if !reflect.DeepEqual(pins, wantPins) || provider.Name != "sms-demo" || provider.Category() != "messaging" || len(provider.Events) == 0 || provider.Events[0].Direction != "output" {
		t.Fatalf("wrong directional facts: flow=%+v provider=%+v", pins, provider.Events)
	}

	if err := os.Mkdir(filepath.Join(root, "built-in"), 0o755); err != nil {
		t.Fatal(err)
	}
	var rejected bytes.Buffer
	if err := GenerateHiveIndex(root, strings.NewReader(descriptions), &rejected); err == nil || !strings.Contains(err.Error(), "reserved built-in") || rejected.Len() != 0 {
		t.Fatalf("reserved group accepted or wrote partial output: %v %q", err, &rejected)
	}
}
