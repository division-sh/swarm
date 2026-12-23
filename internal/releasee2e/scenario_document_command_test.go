package releasee2e

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPublicScenarioDocumentCommandAdmissionAndMaterialization(t *testing.T) {
	releaseRoot := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, releaseRoot)
	source := filepath.Join(t.TempDir(), "bundle")
	copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "examples", "routing", "parent-connect"), source)
	writeReleaseFile(t, filepath.Join(source, "tests", "fixture.json"), `{"work_id":"${vars.marker}"}`)
	writeReleaseFile(t, filepath.Join(source, "tests", "canonical.yaml"), `
name: release scenario
seed: recorded
vars: {marker: "${'${1 + 1}'}"}
steps:
  - publish: work.requested
    payload: {work_id: "${vars.marker}"}
  - publish: work.requested
    payload: {from: fixture.json}
  - publish: work.requested
    payload: "${{'work_id': vars.marker}}"
invalid:
  base: {publish: work.requested, payload: {work_id: valid}}
  cases: [{name: wrong-type, set: {work_id: 7}}]
expect: {events: [work.requested], no_dead_letters: true}
`)
	env := goldenProcessEnv(t, releaseRoot, "", 0)
	assertGoldenProcessHasNoExternalExecutables(t, env)
	result := runReleaseCommand(t, 30*time.Second, releaseE2ERepoRoot(t), env, "", binary, "test", source, "tests/canonical.yaml", "--timeout", "10s", "--poll-interval", "25ms")
	if result.err != nil || !strings.Contains(result.output, "swarm test ok: scenarios=1") {
		t.Fatalf("public command: %v\n%s", result.err, result.output)
	}
	fromCWD := runReleaseCommand(t, 30*time.Second, source, env, "", binary, "test", "tests/canonical.yaml", "--timeout", "10s", "--poll-interval", "25ms")
	if fromCWD.err != nil || !strings.Contains(fromCWD.output, "swarm test ok: scenarios=1") {
		t.Fatalf("public cwd scenario: %v\n%s", fromCWD.err, fromCWD.output)
	}
	for _, row := range []struct{ name, body, teaching string }{
		{"version", "version: 1\nsteps: [{publish: work.requested, payload: {work_id: valid}}]\n", "remove `version`; the scenario format has one version"},
		{"invalid-expect", "steps: [{publish: work.requested, payload: {work_id: valid}}]\ninvalid: {base: {publish: work.requested, payload: {work_id: valid}}, cases: [{expect: reject}]}\n", "remove `expect`"},
		{"invalid-base", "steps: [{publish: work.requested, payload: {work_id: valid}}]\ninvalid: {base: {publish: missing, payload: {}}, cases: [{set: {work_id: 7}}]}\n", "invalid.base must be valid"},
		{"empty-exact", "steps: [{publish: work.requested, payload: {work_id: valid}}]\nexpect: {events: {exact: []}}\n", "event exact expectation mismatch"},
		{"non-text-keys", "vars: {choice: \"${{1:'number','1':'text'}}\"}\nsteps: [{publish: work.requested, payload: {work_id: \"${vars.choice['1']}\"}}]\n", "object keys must be text"},
		{"unsupported-bytes", "steps: [{publish: work.requested, payload: {work_id: \"${b'abc'}\"}}]\n", "is not a semantic number"},
	} {
		label := filepath.Join("tests", row.name+".yaml")
		writeReleaseFile(t, filepath.Join(source, label), row.body)
		got := runReleaseCommand(t, 30*time.Second, releaseE2ERepoRoot(t), env, "", binary, "test", source, label, "--timeout", "10s", "--poll-interval", "25ms")
		if got.err == nil || !strings.Contains(got.output, row.teaching) {
			t.Fatalf("%s: %v\n%s", row.name, got.err, got.output)
		}
		if err := os.Remove(filepath.Join(source, label)); err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []struct{ provider, event, account, other, message, missing string }{
		{"telegram", "text_message", "420079", "420080", "provider_message_reference: 73", "requires its authenticated receiving account"},
		{"whatsapp", "message", "+15550100", "+15550200", "provider_message_reference: 'case-73', provider_timestamp_ms: 1766500000000, ephemeral: false", "operator_account"},
	} {
		t.Run(row.provider+"_account_instance", func(t *testing.T) {
			source := filepath.Join(t.TempDir(), "account")
			inbound := "inbound." + row.provider + "." + row.event
			writeReleaseFile(t, filepath.Join(source, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
			writeReleaseFile(t, filepath.Join(source, "schema.yaml"), "instance: operator_account\nstages: []\ninputs: [account.created, "+inbound+"]\noutputs: [account.handled]\n")
			writeReleaseFile(t, filepath.Join(source, "state.yaml"), "operator_account: text\n")
			writeReleaseFile(t, filepath.Join(source, "events.yaml"), "account.created:\n  operator_account: text\naccount.handled:\n  text: text\n")
			writeReleaseFile(t, filepath.Join(source, "nodes.yaml"), "observer:\n  account.created: {}\n  "+inbound+":\n    emit:\n      event: account.handled\n      fields:\n        text: payload.text\n")
			copyReleaseTree(t, filepath.Join(releaseE2ERepoRoot(t), "packs/providers", row.provider), filepath.Join(source, row.provider))
			for _, cell := range []struct{ name, setup, account, event, refusal string }{
				{"named", "", row.account, "account.handled", ""},
				{"mismatch", "  - publish: account.created\n    payload: {operator_account: " + fmt.Sprintf("%q", row.account) + "}\n", row.other, inbound, "requested_target_detail:account_unclaimed"},
				{"missing", "", "", inbound, row.missing},
			} {
				t.Run(cell.name, func(t *testing.T) {
					accountField := ""
					if cell.account != "" {
						accountField = fmt.Sprintf("operator_account: %q, ", cell.account)
					}
					doc := "steps:\n" + cell.setup + "  - publish: " + inbound + "\n    payload: {" + accountField +
						"text: hello, external_account: '84001', conversation_reference: '84001', conversation_scope: direct, " + row.message +
						"}\nexpect: {events: [" + cell.event + "], no_dead_letters: true}\n"
					path := filepath.Join("tests", cell.name+".yaml")
					writeReleaseFile(t, filepath.Join(source, path), doc)
					got := runReleaseCommand(t, 30*time.Second, source, env, "", binary, "test", path, "--timeout", "10s", "--poll-interval", "25ms")
					if cell.refusal == "" {
						if got.err != nil || !strings.Contains(got.output, "swarm test ok: scenarios=1") {
							t.Fatalf("private account scenario: %v\n%s", got.err, got.output)
						}
					} else if got.err == nil || !strings.Contains(got.output, cell.refusal) {
						t.Fatalf("expected %q: %v\n%s", cell.refusal, got.err, got.output)
					}
				})
			}
		})
	}
}
