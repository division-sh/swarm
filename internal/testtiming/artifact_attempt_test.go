package testtiming

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const planProducerAttempt = "${{ github.event_name != 'pull_request' && github.run_attempt || needs.ci-plan.outputs.producer_attempt }}"

func TestCIArtifactTransportCensusIsCurrentAttemptAndLossless(t *testing.T) {
	w := loadAdmissionWorkflow(t)
	plans, proofs, nativeUploads, nativeDownloads := 0, 0, 0, 0
	for jobID, job := range w.Jobs {
		for _, step := range job.Steps {
			if !strings.Contains(step.Uses, "actions/upload-artifact@") && !strings.Contains(step.Uses, "actions/download-artifact@") {
				continue
			}
			name, _ := step.With["name"].(string)
			pattern, _ := step.With["pattern"].(string)
			switch {
			case strings.HasPrefix(name, "ci-plan"):
				attempt := "${{ github.run_attempt }}"
				if jobID == "required-tests" || jobID == "ci-tier" {
					attempt = planProducerAttempt
				}
				if name != "ci-plan-${{ github.run_id }}-"+attempt {
					t.Fatalf("A03/A04 %s uses an unbound plan %q", jobID, name)
				}
				if strings.Contains(step.Uses, "download-artifact") {
					plans++
				}
			case strings.HasPrefix(name, "proof-"):
				if jobID != "proof-unit" || name != "proof-${{ github.run_id }}-${{ github.run_attempt }}-${{ matrix.unit }}-timing" || step.If != "always()" || step.With["if-no-files-found"] != "error" {
					t.Fatal("A05/A10 physical-batch publication or failure retention changed")
				}
			case strings.HasPrefix(pattern, "proof-"):
				if pattern != "proof-${{ github.run_id }}-${{ github.run_attempt }}-*-timing" || step.With["merge-multiple"] != false || step.With["path"] != "test-results/evidence" {
					t.Fatalf("A07/A14 %s erases attempt or duplicate identity", jobID)
				}
				proofs++
			case strings.HasPrefix(name, "unused-"):
				if name != "unused-linux-${{ github.run_id }}-${{ github.run_attempt }}" && name != "unused-darwin-${{ github.run_id }}-${{ github.run_attempt }}" {
					t.Fatalf("U01/U02 non-current native product %q", name)
				}
				if strings.Contains(step.Uses, "upload-artifact") {
					nativeUploads++
				} else {
					nativeDownloads++
				}
			default:
				continue // Compilation inputs and observational outputs are not execution credit.
			}
			if step.With["run-id"] != nil || step.With["repository"] != nil || step.With["overwrite"] != nil {
				t.Fatalf("%s retains cross-run acquisition or mutable publication", jobID)
			}
		}
	}
	if plans != 5 || proofs != 2 || nativeUploads != 2 || nativeDownloads != 2 {
		t.Fatalf("consumer census changed: plans=%d proofs=%d native=%d/%d", plans, proofs, nativeUploads, nativeDownloads)
	}
	step := findWorkflowStep(w.Jobs["publish-timing-model"].Steps, "Generate and publish model-only PR")
	if step == nil || step.Env["SOURCE_RUN_ID"] != "github-actions-${{ github.run_id }}-${{ github.run_attempt }}" {
		t.Fatal("A17 publisher provenance omits attempt")
	}
}

func TestCIArtifactNamespaceIgnoresStaleNeedsAndRetainedSuccess(t *testing.T) {
	w := loadAdmissionWorkflow(t)
	for _, job := range []string{"proof-unit", "timing-budget", "publish-timing-model"} {
		t.Run(job, func(t *testing.T) {
			var download *ciWorkflowStep
			for i := range w.Jobs[job].Steps {
				step := w.Jobs[job].Steps[i]
				if strings.Contains(step.Uses, "download-artifact") && strings.HasPrefix(fmt.Sprint(step.With["name"]), "ci-plan") {
					download = &step
				}
			}
			if download == nil {
				t.Fatal("missing plan consumer")
			}
			name := strings.NewReplacer("${{ github.run_id }}", "123", "${{ github.run_attempt }}", "2").Replace(fmt.Sprint(download.With["name"]))
			retained := map[string]bool{"ci-plan": true, "ci-plan-123-1": true, "ci-plan-124-2": true}
			if retained[name] || name != "ci-plan-123-2" {
				t.Fatalf("A04/A11/A24 stale needs can borrow %s", name)
			}
			retained["ci-plan-123-2"] = true
			if !retained[name] {
				t.Fatal("A23 complete current plan cannot be acquired")
			}
		})
	}
	for _, job := range []string{"timing-budget", "publish-timing-model"} {
		t.Run(job+"_proofs", func(t *testing.T) {
			for _, step := range w.Jobs[job].Steps {
				pattern, _ := step.With["pattern"].(string)
				if !strings.HasPrefix(pattern, "proof-") {
					continue
				}
				pattern = strings.NewReplacer("${{ github.run_id }}", "123", "${{ github.run_attempt }}", "2").Replace(pattern)
				for name, expected := range map[string]bool{
					"proof-123-1-store-timing": false, "proof-124-2-store-timing": false,
					"proof-store-timing": false, "proof-123-2-store-timing": true,
					"proof-123-2-timer-timing": true,
				} {
					matches, err := filepath.Match(pattern, name)
					if err != nil || matches != expected {
						t.Fatalf("A01/A02/A06/A14 retained acquisition %s: %t %v", name, matches, err)
					}
				}
			}
		})
	}
}

func TestMacOSRecoveryRequiresExactUnstartedJobAndUpstreamEvidence(t *testing.T) {
	script, err := filepath.Abs("../../.github/scripts/check-macos-recovery.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, fault := range []string{"", "third", "runner", "step", "null", "omitted", "mac_red", "prior_red", "missing", "foreign", "duplicate", "other_rerun", "third_rerun", "copy_null", "copy_empty", "copy_invalid_timestamp", "third_mistyped", "producer", "wrong_report", "incomplete_page", "retry_page", "exhaust_page", "bad_second_count",
		"skip_rewritten", "skip_required", "skip_unknown", "skip_executed", "skip_failed", "skip_runner", "skip_no_runner", "skip_steps", "skip_no_steps", "skip_bad_time",
		"nightly_cancelled", "absent_producer", "absent_producer_runner"} {
		t.Run(fault, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name string, raw []byte) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), raw, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.MkdirAll(filepath.Join(dir, "test-results", "plan"), 0700); err != nil {
				t.Fatal(err)
			}
			write("test-results/plan/proof-plan.json", []byte(`{"head_sha":"execution","digest":"plan","profile":"lifecycle","batches":[{"id":"batch"}]}`))
			report := map[string]any{"version": 1, "execution_sha": "execution", "plan_digest": "plan", "selection_digest": "report", "check_name": "tier", "tier": "lifecycle", "extra_units": []any{}, "workflow_run_id": 42, "workflow_attempt": 1}
			producer := 1
			if strings.HasPrefix(fault, "absent_producer") {
				producer = 2
				report["workflow_attempt"] = producer
			}
			if fault == "wrong_report" {
				report["workflow_attempt"] = 2
			}
			raw, _ := json.Marshal(report)
			write("test-results/plan/ci-selection.json", raw)
			job := func(id, attempt int, name, result string) map[string]any {
				return map[string]any{"id": id, "name": name, "run_id": 42, "run_attempt": attempt, "head_sha": "head", "status": "completed", "conclusion": result,
					"started_at": "2026-12-13T11:02:01Z", "completed_at": "2026-12-13T11:02:17Z", "runner_id": 6}
			}
			old := job(1, 1, "macOS SQLite possession", "cancelled")
			old["runner_id"], old["runner_name"], old["runner_group_id"], old["runner_group_name"], old["steps"] = 0, "", 0, "", []any{}
			now := job(99, 2, "macOS SQLite possession", "success")
			now["runner_id"], now["runner_name"], now["steps"] = 7, "runner", []any{map[string]string{"name": "proof"}}
			prior := []map[string]any{old}
			for i, name := range []string{"Go proof batch", "CI plan", "CI timing budget", "Exact-head local preflight admission", "Independently measured complexity ratchet", "Static checks", "SQLite local smoke", "Semantic smoke proofs", "Native Linux unused analysis", "Native Darwin unused analysis", "Native union unused checks"} {
				result := "success"
				if strings.HasPrefix(name, "Native ") {
					result = "skipped"
				}
				prior = append(prior, job(i+2, 1, name, result))
				if result == "skipped" {
					prior[len(prior)-1]["runner_id"], prior[len(prior)-1]["steps"] = nil, []any{}
				}
			}
			if fault == "nightly_cancelled" {
				nightly := job(29, 1, "Master nightly proof", "cancelled")
				nightly["runner_id"], nightly["runner_name"], nightly["runner_group_id"], nightly["runner_group_name"] = nil, nil, nil, nil
				nightly["steps"], nightly["completed_at"] = []any{}, nightly["started_at"]
				prior = append(prior, nightly)
			}
			budget, attempt := fmt.Sprint(producer), 2
			if producer == 2 {
				attempt = 4
			}
			switch fault {
			case "runner":
				old["runner_id"] = 7
			case "step":
				old["steps"] = now["steps"]
			case "null":
				old["steps"] = nil
			case "omitted":
				delete(old, "runner_group_id")
			case "mac_red":
				old["conclusion"] = "failure"
			case "prior_red":
				prior[1]["conclusion"] = "failure"
			case "missing":
				prior = append(prior[:1], prior[2:]...)
			case "foreign":
				now["head_sha"] = "other"
			case "duplicate":
				prior = append(prior, old)
			case "copy_null":
				prior[1]["runner_id"] = nil
			case "copy_empty":
				prior[1]["started_at"] = ""
			case "copy_invalid_timestamp":
				prior[1]["completed_at"] = "2026-02-31T11:02:17Z"
			case "third_mistyped":
				prior[1]["runner_id"], attempt = "6", 3
			case "third", "third_rerun":
				attempt = 3
			case "producer":
				budget = "2"
			case "skip_unknown":
				row := maps.Clone(prior[len(prior)-1])
				row["id"], row["name"] = 29, "Unknown skipped job"
				prior = append(prior, row)
			case "skip_required":
				prior[1]["conclusion"], prior[1]["runner_id"], prior[1]["steps"] = "skipped", nil, []any{}
			case "retry_page", "exhaust_page", "bad_second_count":
				for i := range 19 {
					prior = append(prior, job(30+i, 1, fmt.Sprintf("Other proof %d", i), "success"))
				}
			}
			if strings.HasPrefix(fault, "skip_") {
				attempt = 3
			}
			attempts := [][]map[string]any{prior}
			for n := 2; n <= attempt; n++ {
				mac := now
				if n < attempt {
					mac = maps.Clone(old)
					mac["id"] = 100*n + 1
				}
				mac["run_attempt"] = n
				rows := []map[string]any{mac}
				for _, row := range prior {
					if row["name"] == mac["name"] {
						continue
					}
					copy := maps.Clone(row)
					copy["id"], copy["run_attempt"] = 100*n+row["id"].(int), n
					if fault == "nightly_cancelled" && row["id"] == 29 {
						copy["conclusion"] = "skipped"
					}
					if strings.HasPrefix(fault, "skip_") && row["conclusion"] == "skipped" {
						copy["started_at"], copy["completed_at"] = "2026-12-13T11:42:22Z", "2026-12-13T11:10:56Z"
						if n == 2 && row["name"] == "Native Linux unused analysis" {
							for k, v := range (map[string]map[string]any{
								"skip_executed": {"conclusion": "success", "runner_id": 6}, "skip_failed": {"conclusion": "failure", "runner_id": 6},
								"skip_runner": {"runner_id": 6}, "skip_no_runner": {"runner_id": nil}, "skip_bad_time": {"started_at": ""},
								"skip_steps": {"steps": []any{map[string]string{"name": "Unexpected work"}}}, "skip_no_steps": {"steps": nil},
							})[fault] {
								if v == nil {
									delete(copy, k)
								} else {
									copy[k] = v
								}
							}
						}
					}
					if row["name"] == "Go proof batch" && n == 2 && (fault == "other_rerun" || fault == "third_rerun") {
						copy["started_at"], copy["completed_at"], copy["runner_id"] = "2026-12-13T11:39:57Z", "2026-12-13T11:40:13Z", 8
					}
					rows = append(rows, copy)
				}
				if producer == 2 && n > producer {
					for i, name := range []string{"Publish generated timing model", "Publish protected-master immutable debt analysis", "Master nightly proof"} {
						skipped := job(100*n+30+i, n, name, "skipped")
						skipped["runner_id"], skipped["steps"] = nil, []any{}
						if n == 4 && i < 2 {
							skipped["started_at"], skipped["completed_at"] = "2026-12-13T10:39:49Z", "2026-12-13T10:39:48Z"
						}
						if fault == "absent_producer_runner" && n == 3 && i == 0 {
							skipped["runner_name"] = "unexpected runner"
						}
						rows = append(rows, skipped)
					}
				}
				attempts = append(attempts, rows)
			}
			if producer == 2 {
				attempts[0] = prior[:1]
			}
			for i, rows := range attempts {
				for start := 0; start < len(rows); start += 30 {
					total := len(rows)
					if fault == "incomplete_page" || fault == "bad_second_count" && i == 1 && start == 30 {
						total++
					}
					raw, _ := json.Marshal(map[string]any{"total_count": total, "jobs": rows[start:min(start+30, len(rows))]})
					write(fmt.Sprintf("attempt-%d-page-%d.json", i+1, 1+start/30), raw)
				}
			}
			write("gh", []byte(`#!/bin/bash
[[ $* =~ attempts/([1234])/jobs\?per_page=30\&page=([0-9]+)$ ]] || exit 2
page="attempt-${BASH_REMATCH[1]}-page-${BASH_REMATCH[2]}"
cat "$page.json" || exit 2
if [[ $page == attempt-2-page-2 && -n $MOCK_PAGE_FAILURES ]]; then
  count=0
  if [[ -f page-tries ]]; then read -r count < page-tries; fi
  count=$((count+1)); printf '%s\n' "$count" > page-tries
  if (( count <= MOCK_PAGE_FAILURES )); then exit 1; fi
fi
`))
			write("sleep", []byte("#!/bin/sh\ntest \"$1\" != 3\n"))
			failures := map[string]string{"retry_page": "3", "exhaust_page": "4"}[fault]
			cmd := exec.Command("bash", script)
			cmd.Dir = dir
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "GITHUB_REPOSITORY=division-sh/swarm", "GITHUB_RUN_ID=42", fmt.Sprintf("GITHUB_RUN_ATTEMPT=%d", attempt), "PLAN_ATTEMPT=1", "BUDGET_ATTEMPT="+budget, "EXECUTION_SHA=execution", "WORKFLOW_HEAD_SHA=head", "PLAN_DIGEST=plan", "SELECTION_CHECK=tier", "SELECTION_DIGEST=report", "GITHUB_STEP_SUMMARY=summary")
			cmd.Env = append(cmd.Env, "MOCK_PAGE_FAILURES="+failures)
			if producer == 2 {
				cmd.Env = append(cmd.Env, "PLAN_ATTEMPT=2")
			}
			output, err := cmd.CombinedOutput()
			success := fault == "" || fault == "third" || fault == "retry_page" || fault == "skip_rewritten" || fault == "nightly_cancelled" || fault == "absent_producer"
			if (err == nil) != success || (err == nil && !strings.Contains(string(output), fmt.Sprintf("macOS proof and summary: attempt %d. CI plan, selection, proof jobs and timing budget: attempt %d.", attempt, producer))) {
				t.Fatalf("unexpected recovery result: %v\n%s", err, output)
			}
			if failures != "" {
				tries, readErr := os.ReadFile(filepath.Join(dir, "page-tries"))
				if readErr != nil || string(tries) != "4\n" {
					t.Fatalf("page retry count = %q, want 4: %v", tries, readErr)
				}
			}
			const identity = "Run 42, workflow head head, execution SHA execution"
			want := map[string]string{
				"":          "Runnerless macOS attempts: 1.",
				"third":     "Runnerless macOS attempts: 1, 2.",
				"prior_red": "Go proof batch (job 2, attempt 1, completed/failure)",
				"mac_red":   "macOS SQLite possession (job 1, attempt 1, completed/failure)",
				"missing":   "missing required job evidence in producer attempt 1: Go proof batch",
				"null":      "runnerless evidence is incomplete: macOS SQLite possession (job 1, attempt 1, completed/cancelled)",
			}[fault]
			switch fault {
			case "other_rerun", "third_rerun", "copy_null", "copy_empty", "copy_invalid_timestamp", "third_mistyped":
				want = "Go proof batch (job 202, attempt 2, completed/success)"
			case "skip_required", "skip_unknown", "absent_producer_runner":
				want = "jobs without matching producer execution"
			case "bad_second_count":
				want = "invalid, duplicate or incomplete jobs for attempt 2"
			}
			if want != "" {
				summary, readErr := os.ReadFile(filepath.Join(dir, "summary"))
				if readErr != nil || !strings.Contains(string(summary), identity) || !strings.Contains(string(summary), want) {
					t.Fatalf("summary omitted provenance %q or %q: %v\n%s", identity, want, readErr, summary)
				}
			}
		})
	}
}
