package releasee2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/telegramapi"
	"github.com/division-sh/swarm/tests/support/testutil/testprocess"
)

func writeJoinedRetainedSource(t *testing.T, root string) string {
	t.Helper()
	source := filepath.Join(root, "contracts")
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), numericScatterSource), source)
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "internal/releasee2e/testdata/full_lifecycle/standing_telegram/telegram"), filepath.Join(source, "telegram"))
	writeReleaseFile(t, filepath.Join(source, "schema.yaml"), `stages: {waiting: {}}
schedules:
  continuity-clock: {every: 24h, emit: continuity.tick}
inputs: [item.registered, control.seed, control.review, control.finish, control.join, control.arrived, work.requested, retry.requested, dead.requested]
outputs: [continuity.tick]
connect:
  - {event: item.registered, from: ., to: registry, resolution: select-or-create}
  - {event: control.seed, from: ., to: control, resolution: select-or-create}
  - {event: control.review, from: ., to: control, resolution: select}
  - {event: control.finish, from: ., to: control, resolution: select}
  - {event: control.join, from: ., to: control, resolution: select}
  - {event: control.arrived, from: ., to: control, resolution: select}
  - {event: work.requested, from: ., to: control, resolution: select}
  - {event: retry.requested, from: ., to: control, resolution: select}
  - {event: dead.requested, from: ., to: control, resolution: select}
`)
	rootEvents := filepath.Join(source, "events.yaml")
	raw, err := os.ReadFile(rootEvents)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"control.seed", "control.review", "control.finish", "control.join", "control.arrived", "work.requested", "retry.requested", "dead.requested"} {
		raw = append(raw, []byte(name+":\n  _key: key\n  key: text\n")...)
		if name == "work.requested" {
			raw = append(raw, []byte("  note: text\n")...)
		} else if name == "control.join" {
			raw = append(raw, []byte("  members: [text]\n")...)
		} else if name == "control.arrived" {
			raw = append(raw, []byte("  member: text\n  value: text\n")...)
		}
	}
	writeReleaseFile(t, rootEvents, string(raw)+"continuity.tick:\n")
	writeReleaseFile(t, filepath.Join(source, "policy.yaml"), "handler_retry_base_seconds: 3600\n")
	for path, body := range map[string]string{
		"control/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"control/schema.yaml": `instance: key
stages:
  waiting:
    timers:
      - {after: 2160h, advances_to: done}
  review:
    gate:
      decision: continuity
      outcomes:
        approve: {advances_to: done}
        reject: {advances_to: done}
  joining: {}
  done: {final: true}
inputs: [control.seed, control.review, control.finish, control.join, control.arrived, work.requested, retry.requested, dead.requested]
`,
		"control/state.yaml":  "key: text\nreply: text\nmembers: [text]\n",
		"control/events.yaml": "memory.replied:\n  key: text\n  text: text\n",
		"control/nodes.yaml": `owner:
  control.seed:
    data_accumulation:
      writes: [{source_field: key, target_field: key}]
  control.review: {advances_to: review}
  control.finish: {advances_to: done}
  control.join:
    data_accumulation:
      writes: [{source_field: members, target_field: members}]
    advances_to: joining
  control.arrived:
    join:
      stage: joining
      members: {from: state.members, by: payload.member}
      output: payload.value
      deadline: {after: 1h, from: stage_entry}
      on_complete: {advances_to: done}
      on_deadline: {advances_to: waiting}
  memory.replied:
    data_accumulation:
      writes: [{source_field: text, target_field: reply}]
`,
		"control/agents.yaml": `worker:
  role: continuity_worker
  intent: prompts/worker.md
  model: memory
  memory: true
  emit_events: [memory.replied]
  subscriptions: [work.requested]
retry-worker:
  role: retry_worker
  intent: prompts/retry-worker.md
  model: retry
  tools: []
  subscriptions: [retry.requested]
dead-worker:
  role: dead_worker
  intent: prompts/dead-worker.md
  model: dead
  tools: []
  subscriptions: [dead.requested]
`,
		"control/prompts/worker.md":       joinedMemoryPrompt,
		"control/prompts/retry-worker.md": "Handle the synthetic retry request.\n",
		"control/prompts/dead-worker.md":  "Handle the synthetic refused request.\n",
	} {
		writeReleaseFile(t, filepath.Join(source, path), body)
	}
	return source
}

const joinedForkSigningSecret = "synthetic-joined-fork-signing"

func writeJoinedStandingFork(t *testing.T, source string) {
	t.Helper()
	root := filepath.Join(source, "standing-fork")
	writeReleaseFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [inbound.simple.raw]\n")
	writeReleaseFile(t, filepath.Join(root, "events.yaml"), "fork.answered:\n  key: text\n")
	writeReleaseFile(t, filepath.Join(root, "nodes.yaml"), "answer-reader:\n  fork.answered: {}\n")
	writeReleaseFile(t, filepath.Join(root, "simple/manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(root, "simple/trigger.yaml"), `transport: webhook
payload_object_required: true
secret: {required: true}
signature: {type: hmac_sha256, header: X-Signature, prefix: 'sha256=', signed_payload: raw_body}
delivery_id: {json_path: $.delivery_id, required: true}
event_type: {literal: update, required: true}
event_name: {literal: raw}
`)
	writeReleaseFile(t, filepath.Join(root, "agents.yaml"), `fork-worker:
  role: standing_fork_probe
  intent: prompts/fork-worker.md
  model: standing-fork
  emit_events: [fork.answered]
  subscriptions: [inbound.simple.raw]
`)
	writeReleaseFile(t, filepath.Join(root, "prompts/fork-worker.md"), "Answer the waiting fixture message by calling emit_fork_answered once.\n")
}

const joinedMemoryPrompt = "Remember the synthetic marker supplied in the first event. Recall it on later turns. Call emit_memory_replied once per input.\n"
const joinedUpgradedMemoryPrompt = joinedMemoryPrompt + "After the upgrade, use the same reply and tool call.\n"

func writeJoinedRetainedUpgrade(t *testing.T, source string) {
	t.Helper()
	for _, edit := range []struct {
		path, old, replacement string
	}{
		{"control/schema.yaml", "  done: {final: true}\n", "  done: {final: true}\n  archive: {final: true}\n"},
		{"control/nodes.yaml", "  control.finish: {advances_to: done}\n", "  control.finish: {advances_to: archive}\n"},
		{"control/nodes.yaml", "writes: [{source_field: text, target_field: reply}]", "writes: [{target_field: reply, value: payload.text}]"},
		{"control/prompts/worker.md", joinedMemoryPrompt, joinedUpgradedMemoryPrompt},
		{"policy.yaml", "handler_retry_base_seconds: 3600\n", "handler_retry_base_seconds: 3700\n"},
	} {
		path := filepath.Join(source, edit.path)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(string(raw), edit.old) != 1 {
			t.Fatalf("expected one old fixture value in %s", edit.path)
		}
		writeReleaseFile(t, path, strings.Replace(string(raw), edit.old, edit.replacement, 1))
	}
}

func assertJoinedUpgradeRejectsRemovedHandler(t *testing.T, s *joinedRetainedScenario) {
	t.Helper()
	path := filepath.Join(s.spec.Source, "control/nodes.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	handler := "  memory.replied:\n    data_accumulation:\n      writes: [{source_field: text, target_field: reply}]\n"
	if strings.Count(string(raw), handler) != 1 {
		t.Fatal("expected one memory.replied handler to remove from owner")
	}
	// Keep a valid consumer, but not the exact node owned by the waiting delivery.
	writeReleaseFile(t, path, strings.Replace(string(raw), handler, "replacement:\n"+handler, 1))
	verified := runReleaseCommand(t, goldenStartupTimeout, s.spec.WorkingDir, s.spec.Env, "", s.binary,
		"verify", s.spec.Source, "--config", s.spec.ConfigPath, "--json")
	var verifyExit *exec.ExitError
	if !errors.As(verified.err, &verifyExit) || verifyExit.ExitCode() != 6 ||
		!strings.Contains(verified.output, "delivery_target_removed") || !strings.Contains(verified.output, "/memory.replied") {
		t.Fatalf("configured verify must refuse the missing retained handler: %v\n%s", verified.err, verified.output)
	}
	process := startReleaseServe(t, s.spec)
	err = process.waitReady(s.ctx)
	var serveExit *exec.ExitError
	if err == nil || !errors.As(process.waitError(), &serveExit) || serveExit.ExitCode() != 3 ||
		!strings.Contains(process.output.String(), "delivery_target_removed") || !strings.Contains(process.output.String(), "/memory.replied") {
		t.Fatalf("serve must refuse the missing retained handler: %v\n%s", err, process.output.String())
	}
	writeReleaseFile(t, path, string(raw))
}

// Ordinary TLS trust and CONNECT proxy configuration reach the existing double
// from unmodified child binaries. Only the one synthetic host is routed.
func joinedTelegramTransport(t *testing.T, root string, provider *telegramapi.Double) []string {
	return syntheticTLSTransport(t, root, "api.telegram.org", provider)
}

func syntheticTLSTransport(t *testing.T, root, host string, provider http.Handler) []string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certificate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "synthetic " + host},
		DNSNames: []string{host}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewUnstartedServer(provider)
	upstream.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	upstream.StartTLS()
	t.Cleanup(upstream.Close)
	ca := filepath.Join(root, "synthetic-ca.pem")
	writeReleaseFile(t, ca, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	var mu sync.Mutex
	connections := map[net.Conn]bool{}
	var joined sync.WaitGroup
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != host+":443" {
			http.Error(w, "fixture proxy refuses other traffic", http.StatusForbidden)
			return
		}
		remote, err := net.Dial("tcp", upstream.Listener.Addr().String())
		if err != nil {
			http.Error(w, "fixture endpoint unavailable", http.StatusBadGateway)
			return
		}
		client, buffered, err := w.(http.Hijacker).Hijack()
		if err != nil {
			remote.Close()
			return
		}
		mu.Lock()
		connections[client], connections[remote] = true, true
		mu.Unlock()
		joined.Add(1)
		defer joined.Done()
		defer func() {
			client.Close()
			remote.Close()
			mu.Lock()
			delete(connections, client)
			delete(connections, remote)
			mu.Unlock()
		}()
		if _, err := buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		if err := buffered.Flush(); err != nil {
			return
		}
		copied := make(chan struct{})
		go func() { io.Copy(remote, buffered); remote.Close(); close(copied) }()
		io.Copy(client, remote)
		client.Close()
		<-copied
	}))
	t.Cleanup(func() {
		proxy.Close()
		mu.Lock()
		for connection := range connections {
			connection.Close()
		}
		mu.Unlock()
		joined.Wait()
	})
	return []string{"HTTPS_PROXY=" + proxy.URL, "HTTP_PROXY=" + proxy.URL, "NO_PROXY=127.0.0.1,localhost", "SSL_CERT_FILE=" + ca}
}

func joinedRegisterTelegram(t *testing.T, s *joinedRetainedScenario) {
	t.Helper()
	output := &releaseProcessOutput{secrets: []string{"joined-bot-token"}}
	cmd := exec.CommandContext(s.ctx, s.binary, "--config", s.spec.ConfigPath, "channel", "connect", "telegram", "--yes",
		"--api-server", s.process.apiBase, "--api-token-file", "api-token", "--no-color")
	cmd.Dir, cmd.Env = s.spec.WorkingDir, s.spec.Env
	cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader("joined-bot-token\n"), output, output
	if err := testprocess.Start(cmd); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	complete := false
	defer func() {
		if !complete {
			cmd.Process.Kill()
			<-done
		}
	}()
	code := regexp.MustCompile(`Send the code ([^ ]+) to @SwarmTestBot before `)
	if err := pollReleaseCondition(s.ctx, 10*time.Millisecond, func() (bool, error) {
		if match := code.FindStringSubmatch(output.String()); len(match) == 2 {
			if s.sendCode != nil {
				return true, s.sendCode(match[1])
			}
			s.telegram.QueueUpdate("joined-bot-token", map[string]any{"update_id": 1, "message": map[string]any{
				"message_id": 1, "date": time.Now().Unix(), "text": match[1], "from": map[string]any{"id": 73001, "is_bot": false, "first_name": "Synthetic"},
				"chat": map[string]any{"id": 73001, "type": "private"}}})
			return true, nil
		}
		select {
		case err := <-done:
			complete = true
			return false, fmt.Errorf("connect ended before authenticated claim: %v\n%s", err, output.String())
		default:
			return false, nil
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		complete = true
		if err != nil {
			t.Fatalf("public deployment registration: %v\n%s", err, output.String())
		}
	case <-s.ctx.Done():
		t.Fatal("public deployment registration did not complete")
	}
	joinedChannelReadback(t, s)
}

func joinedChannelReadback(t *testing.T, s *joinedRetainedScenario) string {
	t.Helper()
	result := runReleaseCommand(t, goldenStartupTimeout, s.spec.WorkingDir, s.spec.Env, "", s.binary,
		"--config", s.spec.ConfigPath, "channel", "list", "--json", "--api-server", s.process.apiBase, "--api-token-file", "api-token")
	var page struct {
		Accounts []struct {
			Operation struct {
				OperationID      string `json:"operation_id"`
				AccountReference string `json:"operator_account"`
				AccountConfirmed bool   `json:"account_confirmed"`
				Phase            string `json:"phase"`
			} `json:"operation"`
			Binding map[string]any `json:"binding"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal([]byte(result.output), &page); result.err != nil || err != nil || len(page.Accounts) != 1 {
		t.Fatalf("registered-channel public readback: command=%v decode=%v\n%s", result.err, err, result.output)
	}
	account := page.Accounts[0]
	if account.Operation.OperationID == "" || account.Operation.AccountReference != "420079" || !account.Operation.AccountConfirmed || account.Operation.Phase != "succeeded" || account.Binding == nil {
		t.Fatalf("registered-channel identity/binding absent: %s", result.output)
	}
	return joinedJSON(account)
}
