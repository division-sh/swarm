package cliapp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestHiveEntryPage(t *testing.T) {
	row := strings.NewReplacer("events: []", `events:
    - {name: received, flow: '.', direction: input, fields: [{name: parcel, type: text, required: true}]}
    - {name: sent, flow: '.', direction: output, fields: []}
    - {name: private.arrival, flow: child, provider: child/sender, direction: output, fields: []}`,
		"tools: []", "tools: [child/send_note]",
		"secrets: []", "secrets: [{kind: secret, name: send_key, path: child/sender}]",
		"providers: []", "providers: [{name: sender, path: child/sender, version: 1.0.0}]").Replace(hiveListIndexRow)
	index := "entries:\n" + fmt.Sprintf(row, "deliver", "flow", "automation", "['*']") +
		fmt.Sprintf(hiveListIndexRow, "sender", "provider", "messaging", "['*']")
	for _, test := range []struct {
		args  []string
		want  []string
		omit  string
		reads int
	}{
		{[]string{"deliver"}, []string{"Takes: received\n  parcel: text (required)", "Sends: sent", "Tools: child/send_note", "Brings: sender 1.0.0 at child/sender", "Setup: swarm secrets set -- 'send_key' # for child/sender", "Copy: swarm import deliver", "Copy: swarm new deliver", "GitHub: https://github.com/division-sh/hive/tree/0123456789abcdef0123456789abcdef01234567/automation/deliver"}, "private.arrival", 2},
		{[]string{"--category", "messaging", "sender"}, []string{"Brought by: deliver", "Copy: swarm import sender"}, "swarm new", 2},
		{[]string{"stripe"}, []string{"Copy: swarm import stripe"}, "GitHub:", 0},
		{[]string{"zero-agent-automation"}, []string{"Takes: automation.requested", "chat_id: text (required)", "Copy: swarm new zero-agent-automation"}, "swarm import", 0},
		{[]string{"webhook-responder"}, []string{"Takes: inbound.telegram.text_message", "conversation_reference: text (required)"}, "GitHub:", 0},
		{[]string{"whatsapp-receptionist"}, []string{"Takes: inbound.whatsapp.message", "text: text (required)"}, "GitHub:", 0},
	} {
		t.Run(strings.Join(test.args, " "), func(t *testing.T) {
			reads := stubHiveList(t, index, http.StatusOK)
			code, out, errOut := runPacksCommand(t, t.TempDir(), append([]string{"hive"}, test.args...)...)
			if code != 0 || errOut != "" || *reads != test.reads || strings.Contains(out, test.omit) {
				t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
			}
			for _, want := range test.want {
				if !strings.Contains(out, want+"\n") {
					t.Errorf("missing %q in %q", want, out)
				}
			}
		})
	}
	reads := stubHiveList(t, index, http.StatusOK)
	code, out, errOut := runPacksCommand(t, t.TempDir(), "hive", "deliver", "--json")
	var page hiveEntryPage
	if err := json.Unmarshal([]byte(out), &page); err != nil || code != 0 || errOut != "" || *reads != 2 || page.Name != "deliver" ||
		len(page.Inputs) != 1 || len(page.Inputs[0].Fields) != 1 || page.Inputs[0].Fields[0].Name != "parcel" || !page.Inputs[0].Fields[0].Required ||
		len(page.Outputs) != 1 || len(page.Setup) != 1 || len(page.Providers) != 1 || len(page.Commands) != 2 || page.GitHub == "" {
		t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q decode=%v", code, *reads, out, errOut, err)
	}
}
