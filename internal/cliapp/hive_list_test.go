package cliapp

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

const hiveListIndexRow = `- name: %[1]s
  type: %[2]s
  path: %[3]s/%[1]s
  version: 1.0.0
  description: Processes invoices
  files: [manifest.yaml]
  platform_versions: %[4]s
  events: []
  tools: []
  secrets: []
  providers: []
`

func TestHiveListPublishedAndBuiltIn(t *testing.T) {
	index := "entries:\n" + fmt.Sprintf(hiveListIndexRow, "z-new", "flow", "automation", "['*', '>=999.0.0']") +
		fmt.Sprintf(hiveListIndexRow, "a-ordinary", "provider", "automation", "['*']")
	for _, test := range []struct {
		name   string
		args   []string
		reads  int
		stdout string
		stderr string
	}{
		{"text", []string{"--no-color"}, 2, "z-new  flow  1.0.0  Processes invoices (needs Swarm platform >=999.0.0)", ""},
		{"quiet category order", []string{"--category", "automation", "--quiet"}, 2, "a-ordinary\nz-new\n", ""},
		{"built-in offline", []string{"--category", "built-in"}, 0, "stripe  provider  0.1.0  Receive Stripe payment events", ""},
		{"bad category", []string{"--category", "money"}, 2, "", "No category \"money\". Categories: automation, built-in\n"},
		{"flag validation before remote", []string{"--quiet", "--json"}, 0, "", "--json and --quiet are mutually exclusive\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			reads := stubHiveList(t, index, http.StatusOK)
			code, out, errOut := runPacksCommand(t, t.TempDir(), append([]string{"hive"}, test.args...)...)
			if (code != 0) != (test.stderr != "") || errOut != test.stderr || !strings.Contains(out, test.stdout) || *reads != test.reads {
				t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
			}
			if test.reads == 0 && test.stderr == "" {
				if strings.Contains(out, "z-new") || !strings.Contains(out, "zero-agent-automation  flow") {
					t.Fatalf("built-in entries: %q", out)
				}
				for _, line := range strings.Split(out, "\n") {
					if cliDisplayWidth(line) > 80 {
						t.Fatalf("built-in row exceeds 80 columns: %q", line)
					}
				}
			}
		})
	}
	reads := stubHiveList(t, index, http.StatusOK)
	code, out, errOut := runPacksCommand(t, t.TempDir(), "hive", "--category", "automation", "--json")
	var got hiveList
	want := hiveList{Complete: true, Entries: []hiveListRow{
		{Name: "a-ordinary", Type: "provider", Version: "1.0.0", Category: "automation", Description: "Processes invoices"},
		{Name: "z-new", Type: "flow", Version: "1.0.0", Category: "automation", Description: "Processes invoices", Needs: []string{">=999.0.0"}},
	}}
	if err := json.Unmarshal([]byte(out), &got); err != nil || code != 0 || errOut != "" || *reads != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q decode=%v", code, *reads, out, errOut, err)
	}
}

func TestHiveListUnreachableAndBroken(t *testing.T) {
	const warning = "The Hive could not be reached (HTTP 503). Only built-in entries are shown.\n"
	for _, mode := range []string{"", "--json", "--quiet"} {
		t.Run(mode, func(t *testing.T) {
			reads := stubHiveList(t, "", http.StatusServiceUnavailable)
			args := []string{"hive"}
			if mode != "" {
				args = append(args, mode)
			}
			code, out, errOut := runPacksCommand(t, t.TempDir(), args...)
			if code != CLIExitValidation || *reads != 2 {
				t.Fatalf("exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
			}
			switch mode {
			case "--json":
				var list hiveList
				if err := json.Unmarshal([]byte(out), &list); err != nil || list.Complete || len(list.Entries) != len(admittedArchetypes)+len(hiveBuiltInProviderDescriptions) || list.Warning+"\n" != warning || errOut != warning {
					t.Fatalf("incomplete JSON: %q, %q, %v", out, errOut, err)
				}
			case "--quiet":
				if errOut != warning || !strings.Contains(out, "\nstripe\n") || strings.Contains(out, "stripe  provider") {
					t.Fatalf("incomplete quiet: %q, %q", out, errOut)
				}
			default:
				if errOut != "" || !strings.HasSuffix(out, warning) || !strings.Contains(out, "built-in:\n") {
					t.Fatalf("incomplete text: %q, %q", out, errOut)
				}
			}
		})
	}
	valid := fmt.Sprintf(hiveListIndexRow, "a-valid", "flow", "automation", "['*']")
	for _, bad := range []string{
		fmt.Sprintf(hiveListIndexRow, "broken", "flwo", "automation", "['*']"),
		fmt.Sprintf(hiveListIndexRow, "a-valid", "flow", "other", "['*']"),
		fmt.Sprintf(hiveListIndexRow, "stripe", "provider", "other", "['*']"),
	} {
		t.Run(bad[:strings.IndexByte(bad, '\n')], func(t *testing.T) {
			reads := stubHiveList(t, "entries:\n"+valid+bad, http.StatusOK)
			code, out, errOut := runPacksCommand(t, t.TempDir(), "hive", "--json")
			if code != CLIExitValidation || out != "" || errOut == "" || *reads != 2 {
				t.Fatalf("broken index: exit=%d reads=%d stdout=%q stderr=%q", code, *reads, out, errOut)
			}
		})
	}
}

func stubHiveList(t *testing.T, index string, status int) *int {
	t.Helper()
	const commit = "0123456789abcdef0123456789abcdef01234567"
	reads := new(int)
	transport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = transport })
	http.DefaultTransport = hiveIndexTransport(func(req *http.Request) (*http.Response, error) {
		(*reads)++
		switch req.Method + " " + req.URL.String() {
		case "GET https://github.com/division-sh/hive.git/info/refs?service=git-upload-pack":
			ref := commit + " refs/heads/main\n"
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(fmt.Sprintf("001e# service=git-upload-pack\n0000%04x%s0000", len(ref)+4, ref)))}, nil
		case "GET https://raw.githubusercontent.com/division-sh/hive/" + commit + "/index.yaml":
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(index))}, nil
		default:
			t.Errorf("unexpected Hive request: %s %s", req.Method, req.URL)
			return nil, fmt.Errorf("unexpected Hive request")
		}
	})
	return reads
}
