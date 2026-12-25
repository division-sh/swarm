package serveapp

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/google/uuid"
)

func TestForkHumanTaskChangedSourceBothStores(t *testing.T) {
	for _, backend := range servedparity.RequiredBackends {
		for _, scenario := range []string{"absent", "answered", "earlier_in_progress", "earlier_in_progress_absent", "earlier_absent", "earlier_trigger", "earlier_answered", "changed_instructions", "rows", "rows_source"} {
			t.Run(string(backend)+"/"+scenario, func(t *testing.T) {
				proveForkHumanTaskChangedSource(t, backend, scenario)
			})
		}
	}
}

func proveForkHumanTaskChangedSource(t *testing.T, backend servedparity.Backend, scenario string) {
	t.Helper()
	var selected *selectedStoreOwner
	previous := projectRuntimePersistenceForServe
	projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
		selected = owner
		return previous(owner)
	}
	t.Cleanup(func() { projectRuntimePersistenceForServe = previous })
	configureHostWorkspaceProofLifecycle(t)
	const key = "fork-requester-proof"
	rows := strings.HasPrefix(scenario, "rows")
	provider := llmapi.New(t, llmapi.Anthropic, "/v1/messages", key, func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprintf("requester-proof-%d", request.Number), Model: "claude-test", Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if request.Number == 1 || rows && request.Number == 4 {
			reply.Text = ""
			title := "Review the work"
			if request.Number == 4 {
				title = "Later task"
			}
			reply.Tools = []llmapi.ToolCall{{ID: fmt.Sprintf("request-%d", request.Number), Name: "ask_human", Arguments: json.RawMessage(fmt.Sprintf(`{"scope":"global","category":"review","description":%q}`, title))}}
		} else if request.Number == 2 && strings.HasPrefix(scenario, "earlier_in_progress") {
			reply.Text = ""
			reply.Tools = []llmapi.ToolCall{{ID: "marker", Name: "emit_turn_marker", Arguments: json.RawMessage(`{}`)}}
		}
		return reply, nil
	})
	redirectExternalHosts(t, map[string]string{"api.anthropic.com": provider.URL})
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	credentials, err := cliapp.CredentialFileStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := credentials.Set(t.Context(), "ANTHROPIC_API_KEY", key); err != nil {
		t.Fatal(err)
	}
	kept := scenario == "changed_instructions" || rows
	answered := scenario == "answered" || scenario == "earlier_answered" || rows
	source, target := writeForkRequesterSource(t, "Review the work."), writeForkRequesterSource(t, "")
	if kept || scenario == "earlier_in_progress" || scenario == "earlier_trigger" || scenario == "earlier_answered" {
		target = writeForkRequesterSource(t, "Use the revised instructions.")
	}
	opts := cliapp.ServeOptions{APIListenAddr: "127.0.0.1:0", MCPListenAddr: "127.0.0.1:0", SelfCheck: true, Verbose: true}
	switch backend {
	case servedparity.BackendDefaultSQLite:
		unsetStoreSelectorEnv(t)
		opts.ConfigPath = writeStoreBackendRuntimeConfig(t, "sqlite", filepath.Join(t.TempDir(), "runtime.db"))
	case servedparity.BackendExplicitPostgres:
		opts.ConfigPath = writeChannelOnboardingPostgresRuntimeConfig(t, testutil.StartEmptyPostgresDSN(t))
		opts.StoreMode, opts.StoreModeSet = "postgres", true
	default:
		t.Fatalf("unexpected store %s", backend)
	}
	enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
	var process *serveRuntimeTestProcess
	var endpoint string
	start := func(root string) {
		t.Helper()
		opts.SourceRoot = root
		process = startServeRuntimeTestProcess(t, opts)
		process.waitForReadyLine()
		endpoint = "http://" + serveRuntimeAPIListenerFromOutput(t, process.outputString()) + "/v1/rpc"
	}
	stop := func() {
		t.Helper()
		if code := process.stop(); code != 0 {
			t.Fatalf("ordinary stop exit=%d: %s", code, process.outputString())
		}
	}
	cli := func(args ...string) string {
		t.Helper()
		out, diag, code := runServedCLICommand(t, endpoint, args)
		if code != 0 {
			t.Fatalf("%v: exit %d: %s %s", args, code, out, diag)
		}
		return out
	}
	start(source)
	rt := servedTestProcessRuntime(t, process)
	parent := requireServedLandingRun(t, rt, ".").RunID
	// Only artifact admission is private setup; all fork and card operations are public.
	fact, err := prepareServeSourceArtifact(servedRuntimeProofAuthorActivityContext(t, rt, rt.Options.SourceArtifactFact.BundleHash()), selected.SourceArtifactWriter(), loadWorkflowValidationBundleAt(t, target))
	if err != nil || fact.BundleHash() == rt.Options.SourceArtifactFact.BundleHash() {
		t.Fatalf("admit distinct target: %v", err)
	}
	publish := func(run, name string) string {
		t.Helper()
		event := requireServedEventPublishRPCResult(t, endpoint, map[string]any{"run_id": run, "event_name": name, "payload": map[string]any{}})
		return event.EventID
	}
	cards := func(run, status string) []string {
		t.Helper()
		var mailbox struct {
			Items []struct {
				Card *struct {
					ID    string `json:"card_id"`
					Title string `json:"title"`
				} `json:"decision_card"`
			}
		}
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"run_id": run, "status": status}, &mailbox)
		var ids []string
		for _, item := range mailbox.Items {
			if item.Card != nil {
				if run != parent && item.Card.Title != "Review the work" {
					t.Fatalf("fork carried the wrong task: %+v", item.Card)
				}
				ids = append(ids, item.Card.ID)
			}
		}
		return ids
	}
	onlyEvent := func(run, name string) string {
		t.Helper()
		var page struct {
			Events []struct {
				ID string `json:"event_id"`
			}
		}
		// The server writes the event of a row after it has accepted the rows.
		for deadline := time.Now().Add(standingMemoryAsyncProofTimeout); ; time.Sleep(10 * time.Millisecond) {
			requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": name}}, &page)
			if len(page.Events) != 0 || !time.Now().Before(deadline) {
				break
			}
		}
		if len(page.Events) != 1 {
			t.Fatalf("want exactly one %s in %s: %+v", name, run, page)
		}
		return page.Events[0].ID
	}
	approve := func(run, id string) {
		t.Helper()
		cli("mailbox", "decide", id, "approve")
		requireProviderMemoryDelivery(t, endpoint, []string{onlyEvent(run, "human_task.approved")})
	}
	args := []string{"run", "fork", parent, "--source", target}
	const requester = "only if the agent that asked is still in the fork's files"
	const atPoint = "Tasks for a person and approvals came along only if Swarm could tell that they were open at that point"
	sentence := "Tasks for a person came along " + requester
	trigger := publish(parent, "review.requested")
	requireProviderMemoryDelivery(t, endpoint, []string{trigger})
	if scenario == "earlier_trigger" {
		args = append(args, "--at-event", trigger)
	}
	if strings.HasPrefix(scenario, "earlier_in_progress") {
		// The emitting turn itself is the admitted in-progress lineage case.
		args = append(args, "--at-event", onlyEvent(parent, "turn.marker"))
	}
	if strings.HasPrefix(scenario, "earlier_") {
		sentence = atPoint + "; tasks also " + requester
	}
	original := cards(parent, "pending")
	if len(original) != 1 || original[0] == "" {
		t.Fatalf("missing source task: %v", original)
	}
	if rows {
		var receipt struct {
			ID string `json:"publication_id"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.start", map[string]any{
			"run_id": parent, "bundle_hash": rt.Options.SourceArtifactFact.BundleHash(), "idempotency_key": uuid.NewString(),
			"data": map[string]any{"imports": []any{map[string]any{
				"source_invocation_id": uuid.NewString(), "declaration": map[string]any{"flow_path": ".", "event": "row.received"},
				"expected_head": map[string]any{"state": "absent"},
				"input":         map[string]any{"format": "jsonl", "content_base64": base64.StdEncoding.EncodeToString([]byte("{\"item\":\"one\"}\n"))},
			}}, "pins": []any{}},
		}, &receipt)
		if receipt.ID == "" {
			t.Fatal("no rows publication")
		}
		sentence = atPoint + "; tasks also " + requester
		if scenario == "rows" {
			target = source
			args = []string{"run", "fork", parent}
			sentence = atPoint
		}
		args = append(args, "--publication", receipt.ID)
	}
	if answered {
		approve(parent, original[0])
	}
	if rows {
		requireProviderMemoryDelivery(t, endpoint, []string{publish(parent, "review.requested")})
		if later := cards(parent, "pending"); len(later) != 1 || later[0] == original[0] {
			t.Fatalf("missing later task: %v", later)
		}
		// A fork at a named point is refused while a step of the original is still working.
		rowEvent, deadline := onlyEvent(parent, "row.received"), time.Now().Add(standingMemoryAsyncProofTimeout)
		for settled := false; !settled; {
			var event operatorread.OperatorEventFull
			requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": rowEvent}, &event)
			settled = len(event.Deliveries) > 0
			for _, delivery := range event.Deliveries {
				settled = settled && delivery.Status == "delivered"
			}
			if !settled && !time.Now().Before(deadline) {
				t.Fatalf("the row's step did not finish: %+v", event.Deliveries)
			}
			if !settled {
				time.Sleep(10 * time.Millisecond)
			}
		}
	}
	if scenario == "earlier_absent" || scenario == "earlier_answered" {
		marker := publish(parent, "work.tick")
		requireProviderMemoryDelivery(t, endpoint, []string{marker})
		args = append(args, "--at-event", marker)
	}
	if scenario == "earlier_in_progress_absent" {
		// An unrouteable delivery fails before task selection, not because of the card.
		out, diag, code := runServedCLICommand(t, endpoint, args)
		if code != 3 || !strings.Contains(diag, "waiting work has no matching route in the selected files") || strings.Contains(out, "Tasks for a person") {
			t.Fatalf("missing frontier recipient: exit %d: %s %s", code, out, diag)
		}
		requireServedRunStatus(t, endpoint, parent, "live")
		approve(parent, original[0])
		stop()
		return
	}
	out := cli(args...)
	notice := sentence + ". To see all cards of the original: swarm mailbox list --all --run-id " + parent + "\n"
	match := regexp.MustCompile(`fork_run_id=([0-9a-f-]{36})`).FindStringSubmatch(out)
	if len(match) != 2 || !strings.HasSuffix(out, notice) || strings.Count(out, "Tasks for a person") != 1 {
		t.Fatalf("fork output: %s", out)
	}
	child := match[1]
	requireServedRunStatus(t, endpoint, child, "live")
	copied := cards(child, "pending")
	if kept {
		if len(copied) != 1 || copied[0] == original[0] {
			t.Fatalf("changed instructions lost or shared the card: %v", copied)
		}
		approve(child, copied[0])
	} else if len(copied) != 0 {
		t.Fatalf("unexpected task in the fork: %v", copied)
	}
	requireProviderMemoryDelivery(t, endpoint, []string{publish(child, "work.tick")})
	status := "pending"
	if answered {
		status = "decided"
	}
	for i := 0; i < 2; i++ {
		stop()
		start(target)
		requireServedRunStatus(t, endpoint, child, "live")
		if ids := cards(parent, status); len(ids) != 1 || ids[0] != original[0] {
			t.Fatalf("restart changed original %s task: %v", status, ids)
		}
		ids := cards(child, "decided")
		if len(cards(child, "pending")) != 0 || len(ids) != len(copied) || kept && ids[0] != copied[0] {
			t.Fatalf("restart changed fork tasks: %v", ids)
		}
	}
	if !answered {
		cli("control", "pause", child)
		cli("control", "continue", parent)
		requireServedRunStatus(t, endpoint, parent, "live")
		// Continue acknowledges the transition before the source is loaded.
		deadline := time.Now().Add(servedProofPollDeadline)
		for {
			var result struct {
				Readiness *apiv1.RunRuntimeReadiness `json:"runtime_readiness"`
			}
			requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": parent}, &result)
			if result.Readiness != nil && result.Readiness.Ready {
				break
			}
			if time.Now().After(deadline) || result.Readiness != nil && result.Readiness.Reason == "runtime_failed" {
				t.Fatalf("original not ready after continue: %+v", result.Readiness)
			}
			time.Sleep(20 * time.Millisecond)
		}
		approve(parent, original[0])
	}
	stop()
}

func writeForkRequesterSource(t *testing.T, instructions string) string {
	t.Helper()
	root := t.TempDir()
	eventSchema := "review.requested:\nwork.tick:\n"
	agents := "survivor:\n  role: survivor\n  model: regular\n  intent: {inline: 'Observe the tick.'}\n  subscriptions: [work.tick"
	if instructions != "" {
		eventSchema += "turn.marker:\n"
		agents += ", turn.marker]\nasker:\n  role: review\n  model: regular\n  intent: {inline: '" + instructions + "'}\n" +
			"  permissions: [ask_human]\n  emit_events: [turn.marker]\n  subscriptions: [review.requested, human_task.approved]\n"
	} else {
		agents += "]\n"
	}
	for name, contents := range map[string]string{
		"manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml":   "stages: []\ninputs: [review.requested, work.tick, row.received]\n",
		"events.yaml":   eventSchema + "row.received:\n  item: text\n",
		"nodes.yaml":    "record:\n  row.received: {guard: true}\n",
		"agents.yaml":   agents,
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}
