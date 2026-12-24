#!/usr/bin/env bash
set -euo pipefail

[[ "$GITHUB_RUN_ATTEMPT" =~ ^[1-9][0-9]*$ && "$PLAN_ATTEMPT" =~ ^[1-9][0-9]*$ ]]
(( PLAN_ATTEMPT < GITHUB_RUN_ATTEMPT ))
test "$PLAN_ATTEMPT" = "$BUDGET_ATTEMPT"
plan=test-results/plan/proof-plan.json
jq -e --slurpfile selection test-results/plan/ci-selection.json --arg sha "$EXECUTION_SHA" \
  --arg digest "$PLAN_DIGEST" --arg check "$SELECTION_CHECK" --arg report "$SELECTION_DIGEST" \
  --argjson run "$GITHUB_RUN_ID" --argjson attempt "$PLAN_ATTEMPT" '
  .head_sha == $sha and .digest == $digest and ($selection|length) == 1 and
  (. as $plan | $selection[0] | .version == 1 and .execution_sha == $sha and
   .plan_digest == $digest and .selection_digest == $report and .check_name == $check and
   .tier == $plan.profile and .extra_units == ($plan.extra_units // []) and
   .workflow_run_id == $run and .workflow_attempt == $attempt)
' "$plan" >/dev/null

fetch_job_page() {
  local route=$1 reply try
  for (( try=1; try<=4; try++ )); do
    if reply=$(gh api "$route"); then
      printf '%s\n' "$reply"
      return 0
    fi
    if (( try < 4 )); then sleep 1; fi
  done
  printf 'Job page unavailable after 4 tries: %s\n' "$route" >&2
  return 1
}

read_attempt() {
  local route="repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/attempts/$1/jobs?per_page=30"
  local reply total page=1 pages=()
  while :; do
    reply=$(fetch_job_page "$route&page=$page") || return 1
    pages+=("$reply")
    if (( page == 1 )); then
      total=$(jq -er '.total_count | select(type == "number" and . >= 0 and . == floor)' <<<"$reply") || return 1
    fi
    if (( page * 30 >= total )); then break; fi
    (( page+=1 ))
  done
  printf '%s\n' "${pages[@]}" | jq -s .
}

attempt_jobs() {
  local deadline=$(( SECONDS + 90 )) pages
  while (( SECONDS < deadline )) && pages=$(read_attempt "$1"); do
    if jq -e 'all(.[]; (.jobs | type) == "array") and ((map(.jobs) | add) as $jobs |
       all(.[]; .total_count == ($jobs | length)) and ($jobs | length) == ([$jobs[].name] | unique | length))' <<<"$pages" >/dev/null; then printf '%s\n' "$pages"; return 0; fi
    sleep 3 || break
  done
  printf 'Run %s, workflow head %s, execution SHA %s: invalid, duplicate or incomplete jobs for attempt %s\n' \
    "$GITHUB_RUN_ID" "$WORKFLOW_HEAD_SHA" "$EXECUTION_SHA" "$1" | tee -a "$GITHUB_STEP_SUMMARY" >&2
  return 1
}

for (( attempt=1; attempt<=GITHUB_RUN_ATTEMPT; attempt++ )); do
  attempt_jobs "$attempt" || exit 1
done | jq -ser --slurpfile plan "$plan" --arg head "$WORKFLOW_HEAD_SHA" --arg execution "$EXECUTION_SHA" --arg check "$SELECTION_CHECK" \
  --argjson run "$GITHUB_RUN_ID" --argjson current "$GITHUB_RUN_ATTEMPT" --argjson producer "$PLAN_ATTEMPT" '
  def provenance: "Run \($run), workflow head \($head), execution SHA \($execution)";
  def blocker($why): error("\(provenance), summary attempt \($current): \($why)");
  def job_refs: map("\(.name) (job \(.id), attempt \(.run_attempt), \(.status)/\(.conclusion))") | join("; ");
  def complete($result): .status == "completed" and .conclusion == $result;
  def runnerless: complete("cancelled") and .runner_id == 0 and .runner_name == "" and
    .runner_group_id == 0 and .runner_group_name == "" and .steps == [];
  def timestamp: type == "string" and ((try (fromdateiso8601 | todateiso8601) catch null) == .);
  def skipped_without_execution: complete("skipped") and has("runner_id") and .runner_id == null and
    .steps == [] and (.started_at | timestamp) and (.completed_at | timestamp);
  def cancelled_nightly_without_execution: .name == "Master nightly proof" and complete("cancelled") and
    has("runner_id") and has("runner_name") and has("runner_group_id") and has("runner_group_name") and
    ([.runner_id, .runner_name, .runner_group_id, .runner_group_name] | all(. == null)) and
    .steps == [] and (.started_at | timestamp) and .started_at == .completed_at;
  # GitHub can stamp completion before the start of a skipped job. Neither
  # timestamp represents execution when there was no runner or step.
  def unstarted_pr_skip: skipped_without_execution and
    ([.runner_name, .runner_group_id, .runner_group_name] | all(. == null));
  def execution:
    if .status == "completed" and (.conclusion | type == "string" and length > 0) and
       (.started_at | timestamp) and (.completed_at | timestamp) and .completed_at >= .started_at and
       ((.runner_id | type == "number" and . > 0 and . == floor) or
        (complete("skipped") and has("runner_id") and .runner_id == null))
    then [.started_at, .completed_at, .runner_id, .status, .conclusion] else null end;
  def names: map(.name) | unique;
  "macOS SQLite possession" as $mac |
  (["CI plan", "CI timing budget", "Exact-head local preflight admission",
    "Independently measured complexity ratchet", "Static checks", "SQLite local smoke", "Semantic smoke proofs"]
    + [$plan[0].batches[].id | "Go proof " + .]) as $required |
  ["Native Linux unused analysis", "Native Darwin unused analysis", "Native union unused checks"] as $skips |
  ["Publish generated timing model", "Publish protected-master immutable debt analysis", "Master nightly proof"] as $pr_only_skips |
  ($skips + ["Private workspace base setup (not qualification)"] + $pr_only_skips) as $nonexecution_names |
  if length != $current then blocker("missing attempt history") else . end |
  [to_entries[] | (.key + 1) as $a | .value |
    if type != "array" or length == 0 or any(.[]; (.jobs | type) != "array") then blocker("missing jobs pages for attempt \($a)") else . end |
    (map(.jobs) | add) as $jobs |
    if any(.[]; .total_count != ($jobs|length)) or ($jobs|length) != ($jobs|names|length) or
       any($jobs[]; .run_id != $run or .head_sha != $head or .run_attempt != $a or (.id|type) != "number" or .id <= 0 or (.name|type) != "string")
    then blocker("invalid, duplicate or incomplete jobs for attempt \($a)") else $jobs[] end] as $jobs |
  if ($jobs|length) != ([$jobs[].id]|unique|length) then blocker("duplicate job IDs: \($jobs | group_by(.id) | map(select(length > 1)) | add | job_refs)") else . end |
  [$jobs[] | select(.run_attempt == $producer)] as $source |
  [$jobs[] | select(.run_attempt == $current)] as $now |
  [$jobs[] | select(.run_attempt < $current and .name == $mac)] as $oldMac |
  ($source | map({key: .name, value: .}) | from_entries) as $original |
  [$jobs[] | select(.run_attempt > $producer and .name != $mac and .name != "Required test summary" and .name != $check) |
   .name as $name | $original[$name] as $prior |
   select(if $prior == null and ($pr_only_skips | index($name)) != null
          then unstarted_pr_skip | not
          elif ($prior | cancelled_nightly_without_execution)
          then unstarted_pr_skip | not
          elif ($nonexecution_names | index($name)) != null and (.conclusion == "skipped" or $prior.conclusion == "skipped")
          then (skipped_without_execution and ($prior | skipped_without_execution)) | not
          else execution as $observed | $observed == null or ($prior | execution) != $observed end)] as $rerun |
  if ($rerun|length) != 0 then blocker("not a successful macOS-only retry; jobs without matching producer execution: \($rerun | job_refs)") else . end |
  if ([$now[] | select(.name == $mac and complete("success") and .runner_id > 0 and
        (.runner_id|type) == "number" and (.runner_name|type) == "string" and .runner_name != "" and
        (.steps|type) == "array" and (.steps|length) > 0)] | length) != 1
  then blocker("not a successful macOS-only retry; observed jobs: \($now | job_refs)") else . end |
  if ($oldMac|length) == 0 then blocker("missing earlier macOS job") else . end |
  [$oldMac[] | select(runnerless|not)] as $blockedMac |
  if ($blockedMac|length) != 0
  then blocker("prior macOS job started or runnerless evidence is incomplete: \($blockedMac | job_refs)") else . end |
  [$jobs[] | select(.run_attempt < $current and
       (.name as $n | if ($skips|index($n)) != null then complete("skipped")|not
        elif $n == "Go proof ${{ matrix.unit }}" then complete("skipped")|not
        elif ($required|index($n)) != null or ($n|startswith("Go proof ")) then complete("success")|not
        else false end))] as $priorRed |
  if ($priorRed|length) != 0 then blocker("prior required job is not green: \($priorRed | job_refs)") else . end |
  ([$required[] | . as $n | select(all($source[]; .name != $n or (complete("success")|not)))] +
   [$skips[] | . as $n | select(all($source[]; .name != $n or (complete("skipped")|not)))]) as $missing |
  if ($missing|length) != 0
  then blocker("missing required job evidence in producer attempt \($producer): \($missing | join(", "))") else . end |
  "\(provenance). macOS proof and summary: attempt \($current). CI plan, selection, proof jobs and timing budget: attempt \($producer). Runnerless macOS attempts: \([$oldMac[].run_attempt] | join(", "))."
' 2>&1 | tee -a "$GITHUB_STEP_SUMMARY"
