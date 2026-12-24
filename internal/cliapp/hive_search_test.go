package cliapp

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestHiveSearch(t *testing.T) {
	row := strings.NewReplacer("events: []", "events: [{name: parcel.arrived, flow: child, direction: input, fields: []}]",
		"tools: []", "tools: [child/send_note]").Replace(hiveListIndexRow)
	index := "entries:\n" + fmt.Sprintf(row, "notify-extra", "flow", "messaging", "['*']") +
		fmt.Sprintf(row, "notify", "flow", "automation", "['*']")
	for _, test := range []struct {
		args  []string
		out   string
		reads int
	}{
		{[]string{"--quiet", "INVOICES", "child/parcel.arrived", "send_note"}, "notify\nnotify-extra\n", 2},
		{[]string{"--quiet", "arrived child/send_note messaging"}, "notify-extra\n", 2},
		{[]string{"--quiet", "notify"}, "notify\n", 2},
		{[]string{"--quiet", "--category", "messaging", "notify"}, "notify-extra\n", 2},
		{[]string{"NOTIFY", "missing"}, "Nothing matches \"NOTIFY missing\". See everything: swarm hive\n", 2},
		{[]string{"--quiet", "--category", "built-in", "append_block_children"}, "notion\n", 0},
	} {
		t.Run(strings.Join(test.args, " "), func(t *testing.T) {
			reads := stubHiveList(t, index, http.StatusOK)
			code, out, errOut := runPacksCommand(t, t.TempDir(), append([]string{"hive"}, test.args...)...)
			if code != 0 || out != test.out || errOut != "" || *reads != test.reads {
				t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
			}
		})
	}
}

func TestHiveSearchUnavailableAndHints(t *testing.T) {
	reads := stubHiveList(t, "", http.StatusServiceUnavailable)
	code, out, errOut := runPacksCommand(t, t.TempDir(), "hive", "notify")
	if code != CLIExitValidation || *reads != 2 || errOut != "" || out != "No built-in entry matches \"notify\", and the Hive could not be reached (HTTP 503).\n" {
		t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
	}
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"search", "x"}, "Unknown command \"search\". To look for flows and providers: swarm hive x\n"},
		{[]string{"import"}, "Name what to copy: swarm import <name>. See what exists: swarm hive\n"},
		{[]string{"packs", "list"}, "unknown command \"packs\" for \"swarm\"\n"},
	} {
		code, out, errOut := runPacksCommand(t, t.TempDir(), test.args...)
		if code != CLIExitValidation || *reads != 2 || out != "" || errOut != test.want {
			t.Fatalf("%v: exit=%d reads=%d stdout=%q stderr=%q", test.args, code, *reads, out, errOut)
		}
	}
}
