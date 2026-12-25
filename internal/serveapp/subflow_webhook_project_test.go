package serveapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/workspace"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

const (
	subFlowForkManifest = "version: 1.0.0\nplatform_version: '*'\n"
	subFlowForkSecret   = "sub-flow-fork-fixture"
)

// A project whose sub-flows each take messages by a webhook of their own.
type subFlowForkProject struct {
	t        *testing.T
	root     string
	opts     *cliapp.ServeOptions
	boot     func() (*serveRuntimeTestProcess, clockPublicRuntime)
	process  *serveRuntimeTestProcess
	endpoint string
	mu       sync.Mutex // for posted and messages
	posted   int
	messages []subFlowForkMessage
}

type subFlowForkMessage struct{ run, event string }

func newSubFlowForkProjectWithModel(t *testing.T, backend string, files map[string]string, model *llmapi.Server) *subFlowForkProject {
	t.Helper()
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	store, err := credentials.NewFileStore(credentialPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Set(t.Context(), "simple.webhook_signing_secret", subFlowForkSecret); err != nil {
		t.Fatal(err)
	}
	p := &subFlowForkProject{t: t, root: filepath.Join(t.TempDir(), "shop")}
	p.write(files)
	opts, boot := clockDeploymentHarness(t, backend, p.root)
	setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
	if model != nil {
		configureHostWorkspaceProofLifecycle(t)
		opts.WorkspaceBackend, opts.WorkspaceBackendSet = workspace.BackendHost, true
		if err := store.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", subFlowForkSecret); err != nil {
			t.Fatal(err)
		}
		config, err := os.ReadFile(opts.ConfigPath)
		if err != nil || !strings.Contains(string(config), "  backend: anthropic\n") {
			t.Fatalf("read the test's configuration: %v", err)
		}
		writeWorkflowValidationFixtureFile(t, opts.ConfigPath, strings.Replace(string(config), "  backend: anthropic\n",
			fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", model.URL+"/v1"), 1))
	}
	p.boot, p.opts = boot, opts
	p.start()
	return p
}

func subFlowForkFiles(flows ...string) map[string]string {
	files := map[string]string{"manifest.yaml": subFlowForkManifest, "schema.yaml": "stages: []\n"}
	for _, flow := range flows {
		addSubFlowForkWebhook(files, flow+"/")
		addSubFlowForkAnswer(files, flow+"/", "stages: []\ninputs: [inbound.simple.message]\n")
	}
	return files
}

func addSubFlowForkWebhook(files map[string]string, dir string) {
	files[dir+"simple/manifest.yaml"] = subFlowForkManifest
	files[dir+"simple/trigger.yaml"] = `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
normalized_events:
  - event: message
    fields:
      customer: {from: customer, schema: {type: string}}
`
}

func addSubFlowForkAnswer(files map[string]string, dir, schema string) {
	files[dir+"manifest.yaml"] = subFlowForkManifest
	files[dir+"schema.yaml"] = schema
	files[dir+"events.yaml"] = "message.answered:\n"
	files[dir+"state.yaml"] = "seen: 0\n"
	files[dir+"nodes.yaml"] = `helper:
  inbound.simple.message:
    data_accumulation:
      writes: [{target_field: seen, value: state.seen + 1}]
    emit: {event: message.answered}
watcher:
  message.answered: {}
`
}

func (p *subFlowForkProject) write(files map[string]string) {
	p.t.Helper()
	if err := os.RemoveAll(p.root); err != nil {
		p.t.Fatal(err)
	}
	for name, body := range files {
		writeWorkflowValidationFixtureFile(p.t, filepath.Join(p.root, name), body)
	}
}

func (p *subFlowForkProject) start() {
	p.t.Helper()
	process, rt := p.boot()
	p.process, p.endpoint = process, rt.Endpoint
}

func (p *subFlowForkProject) stop() {
	p.t.Helper()
	if code := p.process.stop(); code != 0 {
		p.t.Fatalf("serve exit=%d: %s", code, p.process.outputString())
	}
}

func (p *subFlowForkProject) command(args ...string) string {
	p.t.Helper()
	out, diagnostics, code := runServedCLICommand(p.t, p.endpoint, args)
	if code != 0 {
		p.t.Fatalf("%v: exit %d: %s / %s", args, code, out, diagnostics)
	}
	return out
}

// post sends one message and says whether the server took it.
func (p *subFlowForkProject) post(flow, customer string) (subFlowForkMessage, error) {
	p.mu.Lock()
	p.posted++
	number := p.posted
	p.mu.Unlock()
	url := strings.TrimSuffix(p.endpoint, "/v1/rpc") + "/webhooks/" + flow + "/simple"
	status, body, err := a9SignedRawIngress(p.t.Context(), url, subFlowForkSecret, fmt.Sprintf(`{"delivery_id":"m%d","customer":%q}`, number, customer))
	if err != nil {
		return subFlowForkMessage{}, err
	}
	var receipt struct {
		RunID string   `json:"run_id"`
		IDs   []string `json:"event_ids"`
	}
	if status != http.StatusAccepted {
		return subFlowForkMessage{}, fmt.Errorf("webhook %s: %d %s", flow, status, body)
	}
	if err := json.Unmarshal(body, &receipt); err != nil || len(receipt.IDs) != 2 {
		return subFlowForkMessage{}, fmt.Errorf("webhook %s: %s: %v", flow, body, err)
	}
	message := subFlowForkMessage{receipt.RunID, receipt.IDs[1]}
	p.mu.Lock()
	p.messages = append(p.messages, message)
	p.mu.Unlock()
	return message, nil
}

// send expects that the message lands in run and is answered there.
func (p *subFlowForkProject) send(flow, customer, run string) subFlowForkMessage {
	p.t.Helper()
	message, err := p.post(flow, customer)
	if err != nil {
		p.t.Fatal(err)
	}
	if run != "" && message.run != run {
		p.t.Fatalf("the message landed in run %s, want %s", message.run, run)
	}
	p.answered(message)
	return message
}

func (p *subFlowForkProject) answered(message subFlowForkMessage) {
	p.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); p.answers(message.run)[message.event] == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			p.t.Fatalf("a message that got 202 has no answer in run %s", message.run)
		}
	}
}

// answers counts a run's answers by the message they belong to.
func (p *subFlowForkProject) answers(run string) map[string]int {
	p.t.Helper()
	counts := map[string]int{}
	request := map[string]any{"filter": map[string]any{"run_id": run}, "limit": 100}
	for {
		var page operatorread.OperatorEventListResult
		requireServedJSONRPCResult(p.t, p.endpoint, "event.list", request, &page)
		for _, event := range page.Events {
			if strings.HasSuffix(event.EventName, "message.answered") { // a sub-flow's name comes before it
				counts[event.SourceEventID]++
			}
		}
		if page.NextCursor == "" {
			return counts
		}
		request["cursor"] = page.NextCursor
	}
}

// eachAnsweredOnce checks every message of the test, once nothing is under way.
func (p *subFlowForkProject) eachAnsweredOnce() {
	p.t.Helper()
	time.Sleep(500 * time.Millisecond)
	answers := map[string]map[string]int{}
	for _, message := range p.messages {
		if answers[message.run] == nil {
			answers[message.run] = p.answers(message.run)
		}
		if got := answers[message.run][message.event]; got != 1 {
			p.t.Fatalf("a message in run %s was answered %d times", message.run, got)
		}
	}
}

func (p *subFlowForkProject) instances(run, flow string, want int) []operatorread.OperatorEntitySummary {
	p.t.Helper()
	var list struct {
		Entities []operatorread.OperatorEntitySummary `json:"entities"`
	}
	requireServedJSONRPCResult(p.t, p.endpoint, "entity.list", map[string]any{"run_id": run, "flow": flow, "limit": 10}, &list)
	if len(list.Entities) != want {
		p.t.Fatalf("run %s has %d instances of %s, want %d: %+v", run, len(list.Entities), flow, want, list.Entities)
	}
	return list.Entities
}

func forBothStores(t *testing.T, prove func(t *testing.T, backend string)) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) { prove(t, backend) })
	}
}
