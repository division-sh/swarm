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
	copyPlainStarter := func(dir string) {
		t.Helper()
		copyReleaseFixtureTree(t, starter, dir)
		path := filepath.Join(dir, "nodes.yaml")
		nodes, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		before, after, found := strings.Cut(string(nodes), "        account: policy.operator_account\n")
		if !found {
			t.Fatal("starter no longer declares the account mapping")
		}
		writeWorkflowValidationFixtureFile(t, path, before+after)
	}
	copyPlainStarter(root)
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
	copyPlainStarter(child)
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

func TestChannelOnboardingAdmittedActivityAccountNote(t *testing.T) {
	isolateCLIAPIConfigEnv(t)
	repo := repoRootForTest()
	const child = "telegram-chat/"
	const rootPolicy = "operator_account: '420079'\nsales_bot: '420080'\n"
	const receive = "inbound.telegram.text_message"
	const send = "reply:\n  EVENT:\n    activity:\n      id: send_reply\n      tool: telegram.send_message\n      input:\n        account: ACCOUNT\n        chat_id: payload.CHAT\n        text: payload.text\n"
	const note = "This send reads its account from another line than the flow that receives (policy.yaml:1); the two can differ."
	const advice = "Remove telegram-chat/policy.yaml:1 to use the receiving flow's declaration."
	for _, row := range []struct{ name, flow, account, shadow, want string }{
		{"direct-other", "", "policy.sales_bot", "", "nodes.yaml:7: " + note},
		{"direct-same", "", "policy.operator_account", "", ""},
		{"child-other", child, "policy.sales_bot", "", child + "nodes.yaml:7: " + note},
		{"child-inherits", child, `policy["operator_account"]`, "", ""},
		{"shadow-different", child, "policy.operator_account", "420080", child + "nodes.yaml:7: " + note + " " + advice},
		{"shadow-same-value", child, "policy.operator_account", "420079", child + "nodes.yaml:7: " + note + " " + advice},
		{"event-account", child, "payload.operator_account", "", ""},
		{"state-account", "notify/", "state.operator_account", "", ""},
		{"notify-alone", "", "policy.sales_bot", "", ""},
		{"notify-under-receiver", "notify/", "policy.sales_bot", "", ""},
		{"whatsapp-under-telegram", "whatsapp-flow/", "", "", ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			root := t.TempDir()
			fixture := filepath.Join(repo, "examples/integrations/telegram-agent")
			copyReleaseFixtureTree(t, fixture, root)
			if err := os.RemoveAll(filepath.Join(root, "tests")); err != nil {
				t.Fatal(err)
			}
			write := func(file, body string) { writeWorkflowValidationFixtureFile(t, filepath.Join(root, file), body) }
			write("policy.yaml", rootPolicy)
			if row.shadow != "" {
				write(child+"policy.yaml", "operator_account: '"+row.shadow+"'\n")
			}
			event, chat := receive, "conversation_reference"
			if row.flow == child {
				event, chat = "telegram.reply_requested", "chat_id"
			}
			switch row.name {
			case "event-account":
				write(child+"events.yaml", "telegram.reply_requested: {chat_id: text, text: text, operator_account: text}\n")
			case "state-account", "notify-alone", "notify-under-receiver":
				if err := os.RemoveAll(filepath.Join(root, child)); err != nil {
					t.Fatal(err)
				}
				event = "notification.requested"
				write(row.flow+"schema.yaml", "stages: []\ninputs: ["+event+"]\n")
				write("events.yaml", event+": {conversation_reference: text, text: text}\n")
				if row.flow != "" {
					write(row.flow+"manifest.yaml", "version: 1.0.0\nplatform_version: '>=0.7.0 <0.8.0'\n")
					if row.name == "state-account" {
						write(row.flow+"state.yaml", "operator_account: '420079'\n")
					} else {
						copyReleaseFixtureTree(t, filepath.Join(fixture, "telegram"), filepath.Join(root, row.flow, "telegram"))
					}
					write("schema.yaml", "stages: []\ninputs: ["+receive+"]\noutputs: ["+event+"]\nconnect: [{event: "+event+", from: ., to: notify}]\n")
					write("nodes.yaml", "forward:\n  "+receive+":\n    emit: {event: "+event+", fields: {conversation_reference: payload.conversation_reference, text: payload.text}}\n")
				}
			case "whatsapp-under-telegram":
				copyReleaseFixtureTree(t, filepath.Join(repo, "internal/serveapp/testdata/whatsapp-session-reply"), filepath.Join(root, row.flow))
			}
			if row.account != "" {
				write(row.flow+"nodes.yaml", strings.NewReplacer("EVENT", event, "ACCOUNT", row.account, "CHAT", chat).Replace(send))
			}
			var out bytes.Buffer
			code := executeCLIFrom(t.Context(), root, []string{"verify", "--portable"}, &out, &out, nil)
			got := out.String()
			const prefix = "[INFO] activity_account_declaration @ "
			if code != 0 || !strings.Contains(got, "verify ok") || (row.want != "") != strings.Contains(got, prefix) || row.want != "" && !strings.Contains(got, prefix+row.want+"\n") {
				t.Fatalf("verify exit=%d, want note %q:\n%s", code, row.want, got)
			}
		})
	}
}
