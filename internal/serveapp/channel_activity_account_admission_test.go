package serveapp

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/cliapp"
)

func TestChannelOnboardingAdmittedTelegramActivityAccount(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	unsetStoreSelectorEnv(t)
	stubServeRuntimeWorkspaceLifecycle(t)
	work := t.TempDir()
	root, whatsapp := filepath.Join(work, "telegram-flow"), filepath.Join(work, "whatsapp-flow")
	repo := repoRootForTest()
	starter := filepath.Join(repo, "internal/cliapp/archetypes/zero-agent-automation")
	copyReleaseFixtureTree(t, starter, root)
	copyReleaseFixtureTree(t, filepath.Join(repo, "internal/serveapp/testdata/whatsapp-session-reply"), whatsapp)
	write := func(root, path, body string) {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, path), body)
	}
	check := func(root, want string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		code := executeCLIFrom(t.Context(), root, args, &out, &out, nil)
		if (code == 0) != (want == "") || !strings.Contains(out.String(), want) {
			t.Errorf("%v exit=%d, want %q (empty means success):\n%s", args, code, want, out.String())
		}
	}
	const diagnostic = `"telegram.send_message" requires activity.input.account; map it to the connected bot ID (for example, account: policy.operator_account)`
	check(root, "", "verify", "--portable")
	check(root, "", "test")
	copyReleaseFixtureTree(t, filepath.Join(repo, "packs/providers/telegram"), filepath.Join(root, "telegram"))
	write(root, "policy.yaml", "operator_account: '420079'\n")
	check(root, diagnostic, "verify", "--portable")
	check(root, diagnostic, "test")
	configureStandingLifecycleCredentials(t)
	start := func() *serveRuntimeTestProcess {
		t.Helper()
		cfg := writeStoreBackendRuntimeConfigWithWorkspaceFields(t, "sqlite", filepath.Join(t.TempDir(), "serve.sqlite"), channelOnboardingHostWorkspaceFields())
		return startServeRuntimeTestProcessAtRepo(t, root, cliapp.ServeOptions{ConfigPath: cfg, APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0"})
	}
	if !t.Failed() {
		p := start()
		if code, ok := p.waitForExit(serveRuntimeStopTimeout); !ok || code == 0 || !strings.Contains(p.outputString(), diagnostic) {
			t.Errorf("missing-account serve exit=%d complete=%v:\n%s", code, ok, p.outputString())
		}
	}
	const rule = "send-notification:\n  automation.requested:\n    rules:\n      - when: true\n        activity: {id: send_notification, tool: telegram.send_message, input: {chat_id: payload.chat_id, text: payload.text}}\n"
	write(root, "nodes.yaml", rule)
	check(root, diagnostic, "verify", "--portable")
	mapped := strings.Replace(rule, "input: {", "input: {account: policy.operator_account, ", 1)
	write(root, "nodes.yaml", mapped)
	check(root, "", "verify", "--portable")
	check(root, "", "test")
	if !t.Failed() {
		p := start()
		p.waitForReadyLine()
		if code := p.stop(); code != 0 {
			t.Errorf("mapped-account serve exit=%d:\n%s", code, p.outputString())
		}
	}
	child := filepath.Join(root, "plain")
	copyReleaseFixtureTree(t, starter, child)
	write(root, "events.yaml", "automation.requested: {chat_id: text, text: text}\nchild.requested: {chat_id: text, text: text}\n")
	write(root, "schema.yaml", "stages: []\ninputs: [automation.requested, child.requested]\noutputs: [automation.requested]\nconnect: [{event: automation.requested, from: ., to: plain}]\n")
	write(root, "nodes.yaml", mapped+"forward:\n  child.requested:\n    emit: {event: automation.requested, fields: {chat_id: payload.chat_id, text: payload.text}}\n")
	for _, dir := range []string{root, child} {
		if err := os.RemoveAll(filepath.Join(dir, "tests")); err != nil {
			t.Fatal(err)
		}
	}
	check(root, "", "verify", "--portable")
	waNodes, err := os.ReadFile(filepath.Join(whatsapp, "nodes.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	write(whatsapp, "nodes.yaml", strings.Replace(string(waNodes), "        account: policy.operator_account\n", "", 1))
	check(whatsapp, "session activity input requires account: state.operator_account (or policy.operator_account for a fixed number)", "verify", "--portable")
}
