package releasee2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestPresentHumanTaskFollowsPublicForkBothStores(t *testing.T) {
	proveHumanTaskForkBothStores(t, "now")
}

func TestHistoricalHumanTaskFollowsPublicForkBothStores(t *testing.T) {
	proveHumanTaskForkBothStores(t, "historical")
}

func TestOverdueHumanTaskFollowsHistoricalForkBothStores(t *testing.T) {
	proveHumanTaskForkBothStores(t, "overdue")
}

func TestForkAsksAgainForTaskAnswerWithoutEffectBothStores(t *testing.T) {
	proveHumanTaskForkBothStores(t, "answered")
}

func proveHumanTaskForkBothStores(t *testing.T, scenario string) {
	t.Helper()
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveHumanTaskFork(t, binary, backend, filepath.Join(base, backend), scenario)
		})
	}
}

func proveHumanTaskFork(t *testing.T, binary, backend, base, scenario string) {
	t.Helper()
	const key = "mock-human-task-fork"
	const reviewTitle, expiryTitle, laterTitle = "Review the branch", "Review before the deadline", "Review it later"
	deadlines := make(chan time.Time, 1)
	model := startReleaseModel(t, key, func(req releaseModelRequest) (releaseModelReply, error) {
		var input struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(req.Body, &input); err != nil || len(input.Messages) == 0 {
			return releaseModelReply{}, fmt.Errorf("decode mock prompt: %v", err)
		}
		last := input.Messages[len(input.Messages)-1]
		reply := releaseModelReply{ID: fmt.Sprint(req.Number), Model: "fixture", Text: "Observed.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		if last.Role == "user" && strings.Contains(last.Content, "review.requested") {
			reply.Text = ""
			reply.Tools = []releaseModelToolCall{{ID: "ask-review", Name: "ask_human",
				Arguments: json.RawMessage(`{"scope":"global","category":"review","description":"Review the branch"}`)}}
		} else if last.Role == "user" && strings.Contains(last.Content, "expiry.requested") {
			duration := map[string]time.Duration{"overdue": 5 * time.Second, "answered": time.Hour}[scenario]
			if duration == 0 {
				duration = 25 * time.Second
			}
			deadline := time.Now().UTC().Add(duration)
			select {
			case deadlines <- deadline:
			default:
			}
			reply.Text = ""
			reply.Tools = []releaseModelToolCall{{ID: "ask-expiry", Name: "ask_human",
				Arguments: json.RawMessage(fmt.Sprintf(`{"scope":"flow","category":"review","description":%q,"deadline_at":%q}`, expiryTitle, deadline.Format(time.RFC3339Nano)))}}
		} else if last.Role == "user" && strings.Contains(last.Content, "later.requested") {
			reply.Text = ""
			reply.Tools = []releaseModelToolCall{{ID: "ask-later", Name: "ask_human",
				Arguments: json.RawMessage(`{"scope":"global","category":"review","description":"Review it later"}`)}}
		}
		return reply, nil
	})
	config, env := clockReleaseConfig(t, base, backend)
	raw, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	llm := fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    regular: {openai_compatible: fixture}\n", model.URL+"/v1")
	writeReleaseFile(t, config, strings.Replace(string(raw), "  backend: claude_cli\n", llm, 1))
	root, token := filepath.Join(base, "source"), filepath.Join(base, "api-token")
	writeReleaseFile(t, token, goldenAPIToken+"\n")
	writeReleaseFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeReleaseFile(t, filepath.Join(root, "schema.yaml"), "stages: []\ninputs: [review.requested, expiry.requested, later.requested, cut.marker]\n")
	writeReleaseFile(t, filepath.Join(root, "events.yaml"), "review.requested:\nexpiry.requested:\nlater.requested:\ncut.marker:\n")
	writeReleaseFile(t, filepath.Join(root, "agents.yaml"), `reviewer:
  role: reviewer
  intent: {inline: 'Observe the human-task return.'}
  model: regular
  permissions: [ask_human]
  subscriptions: [review.requested, expiry.requested, later.requested, cut.marker, human_task.approved, human_task.rejected, human_task.expired, human_task.deferred]
  content: event.type
`)
	env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(base, "credentials.json"))
	if result := runReleaseCommand(t, goldenStartupTimeout, base, env, key+"\n", binary, "--config", config, "secrets", "set", "OPENAI_COMPATIBLE_API_KEY", "--stdin"); result.err != nil {
		t.Fatalf("fixture credential setup: %v", result.err)
	}
	spec := releaseProcessSpec{BinaryPath: binary, WorkingDir: base, ConfigPath: config, Source: root, Store: backend, TokenFile: token, Token: goldenAPIToken, Env: env, DefaultExecutionSelection: true, RedactValues: []string{key}, ShutdownGrace: goldenShutdownGrace}
	p := startReleaseServe(t, spec)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	if err := p.waitReady(ctx); err != nil {
		t.Fatalf("serve: %v\n%s", err, p.output.String())
	}
	cli := func(args ...string) string {
		result := runReleaseCommand(t, 45*time.Second, base, env, "", binary, append(args, "--config", config, "--api-server", p.apiBase, "--api-token-file", token)...)
		if result.err != nil {
			t.Fatalf("%v: %v\n%s\n%s", args, result.err, result.output, p.output.String())
		}
		return result.output
	}
	bundle := goldenServedBundleHash(t, p.rpc, "live")
	parent := waitForFullLifecycleStandingRun(t, p.rpc, bundle, "").RunID
	awaitDelivery := func(id string) {
		t.Helper()
		if err := pollReleaseCondition(ctx, 75*time.Millisecond, func() (bool, error) {
			var details handedOffRestartEvent
			err := p.rpc.call(ctx, "event.get", map[string]any{"event_id": id}, &details)
			return len(details.Deliveries) == 1 && details.Deliveries[0].Status == "delivered", err
		}); err != nil {
			t.Fatalf("delivery of %s did not settle: %v\n%s", id, err, p.output.String())
		}
	}
	requests := []string{"review.requested", "expiry.requested"}
	if scenario == "answered" {
		requests = append(requests, "later.requested")
	}
	for _, eventName := range requests {
		var trigger struct {
			ID string `json:"event_id"`
		}
		if err := p.rpc.call(ctx, "event.publish", map[string]any{"event_name": eventName, "run_id": parent, "payload": map[string]any{}}, &trigger); err != nil {
			t.Fatal(err)
		}
		awaitDelivery(trigger.ID)
	}
	var deadline time.Time
	select {
	case deadline = <-deadlines:
	default:
		t.Fatal("mock did not admit a deadline")
	}
	cardInState := func(run, title, status string) string {
		t.Helper()
		var result struct {
			Items []struct {
				Card *struct {
					ID            string `json:"card_id"`
					Title, Status string
				} `json:"decision_card"`
			}
		}
		if err := p.rpc.call(ctx, "mailbox.list", map[string]any{"run_id": run, "status": status}, &result); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, item := range result.Items {
			if item.Card != nil && item.Card.Title == title {
				ids = append(ids, item.Card.ID)
			}
		}
		if len(ids) != 1 {
			t.Fatalf("want one %s task %q in %s, got %v", status, title, run, ids)
		}
		return ids[0]
	}
	assertOutcome := func(run, eventName string, want int) {
		t.Helper()
		var result struct {
			Events []struct {
				ID string `json:"event_id"`
			}
		}
		if err := pollReleaseCondition(ctx, 75*time.Millisecond, func() (bool, error) {
			result.Events = nil
			err := p.rpc.call(ctx, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": eventName}}, &result)
			if len(result.Events) > want {
				return false, fmt.Errorf("got %d %s events, want %d", len(result.Events), eventName, want)
			}
			return len(result.Events) == want, err
		}); err != nil {
			t.Fatalf("run %s: %v\n%s", run, err, p.output.String())
		}
		if want == 1 {
			awaitDelivery(result.Events[0].ID)
		}
	}
	parentCard := cardInState(parent, reviewTitle, "pending")
	parentExpiryCard := cardInState(parent, expiryTitle, "pending")
	if scenario == "answered" {
		fork := func(args ...string) string {
			t.Helper()
			out := cli(append([]string{"run", "fork", parent}, args...)...)
			match := regexp.MustCompile(`fork_run_id=([0-9a-f-]{36})`).FindStringSubmatch(out)
			if len(match) != 2 {
				t.Fatalf("no completed fork: %s", out)
			}
			return match[1]
		}
		later := cardInState(parent, laterTitle, "pending")
		cli("control", "pause", parent)
		cli("mailbox", "decide", parentCard, "approve")
		cli("mailbox", "decide", parentExpiryCard, "reject", "--input", "reason=original")
		cli("mailbox", "defer", later, "--until", time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano))
		child := fork()
		review, expiry, deferred := cardInState(child, reviewTitle, "pending"), cardInState(child, expiryTitle, "pending"), cardInState(child, laterTitle, "pending")
		assertOutcome(parent, "human_task.approved", 0)
		assertOutcome(parent, "human_task.rejected", 0)
		cli("mailbox", "decide", review, "reject", "--input", "reason=fork")
		assertOutcome(child, "human_task.rejected", 1)
		cli("mailbox", "decide", expiry, "approve")
		assertOutcome(child, "human_task.approved", 1)
		cli("mailbox", "decide", deferred, "approve")
		assertOutcome(child, "human_task.approved", 2)
		cli("control", "pause", child)
		// The answer is in this cut, but its way to the agent isn't.
		var decided struct {
			Card struct {
				EventID string `json:"decision_event_id"`
			} `json:"decision_card"`
		}
		if err := p.rpc.call(ctx, "mailbox.get", map[string]any{"mailbox_id": parentCard}, &decided); err != nil || decided.Card.EventID == "" {
			t.Fatalf("original's answer has no event: %v", err)
		}
		earlier := fork("--at-event", decided.Card.EventID)
		cardInState(earlier, reviewTitle, "pending")
		cli("control", "pause", earlier)
		cli("control", "continue", parent)
		assertOutcome(parent, "human_task.approved", 1)
		assertOutcome(parent, "human_task.rejected", 1)
		if cardInState(parent, laterTitle, "deferred") != later {
			t.Fatal("the fork answered the original's deferred task")
		}
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
		return
	}
	cli("mailbox", "defer", parentCard, "--until", time.Now().UTC().Add(5*time.Minute).Format(time.RFC3339Nano))
	assertOutcome(parent, "human_task.deferred", 1)
	forkArgs := []string{"run", "fork", parent}
	point, notices := "state_revision@", 0
	if scenario != "now" {
		var cut struct {
			ID string `json:"event_id"`
		}
		if err := p.rpc.call(ctx, "event.publish", map[string]any{"event_name": "cut.marker", "run_id": parent, "payload": map[string]any{}}, &cut); err != nil {
			t.Fatal(err)
		}
		awaitDelivery(cut.ID)
		forkArgs = append(forkArgs, "--at-event", cut.ID)
		point, notices = "event@", 1
	}
	if scenario == "overdue" {
		// The parent closes both tasks AFTER the cut. The child must use
		// the earlier open state, not the current decision or a new clock.
		cli("mailbox", "decide", parentCard, "approve")
		assertOutcome(parent, "human_task.approved", 1)
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
		select {
		case <-time.After(time.Until(deadline)):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		p = startReleaseServe(t, spec)
		if err := p.waitReady(ctx); err != nil {
			t.Fatalf("restart after deadline: %v\n%s", err, p.output.String())
		}
		assertOutcome(parent, "human_task.expired", 1)
	}
	forked := cli(forkArgs...)
	match := regexp.MustCompile(`fork_run_id=([0-9a-f-]{36})`).FindStringSubmatch(forked)
	if len(match) != 2 || !strings.Contains(forked, "Fork created") || !strings.Contains(forked, "fork_point="+point) {
		t.Fatalf("no completed fork at %s: %s", point, forked)
	}
	notice := approvalForkNotice + parent
	if strings.Count(forked, notice) != notices {
		t.Fatalf("wrong historical notice for %s: %s", point, forked)
	}
	if scenario != "now" {
		listed := cli("mailbox", "list", "--all", "--run-id", parent)
		found := false
		for _, row := range strings.Split(listed, "\n") {
			fields := strings.Fields(row)
			if len(fields) >= 3 && strings.HasPrefix(parentCard, fields[0]) && fields[1] == "decision_card" {
				found = true
			}
		}
		if !found {
			t.Fatalf("original deferred task absent from the notice's command: %s", listed)
		}
	}
	child := match[1]
	childCard := cardInState(child, reviewTitle, "pending")
	if scenario == "overdue" {
		// A live fork must not need the next minute-long maintenance tick.
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		assertOutcome(child, "human_task.expired", 1)
		childExpiryCard := cardInState(child, expiryTitle, "expired")
		if childCard == parentCard || childExpiryCard == parentExpiryCard ||
			cardInState(parent, reviewTitle, "decided") != parentCard || cardInState(parent, expiryTitle, "expired") != parentExpiryCard {
			t.Fatal("historical fork shared identities or changed its original")
		}
		assertOutcome(child, "human_task.approved", 0)
		if err := p.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatal(err)
		}
		return
	}
	childExpiryCard := cardInState(child, expiryTitle, "pending")
	if childCard == parentCard || childExpiryCard == parentExpiryCard || cardInState(parent, reviewTitle, "deferred") != parentCard {
		t.Fatal("fork shared, reopened or replaced an original task")
	}
	cli("mailbox", "decide", childCard, "approve")
	assertOutcome(child, "human_task.approved", 1)
	cli("mailbox", "decide", childExpiryCard, "reject", "--input", "reason=before deadline")
	assertOutcome(child, "human_task.rejected", 1)
	if !time.Now().Before(deadline) {
		t.Fatal("child outcome did not reach its requester before the source deadline")
	}
	if cardInState(parent, reviewTitle, "deferred") != parentCard || cardInState(parent, expiryTitle, "pending") != parentExpiryCard {
		t.Fatal("answering the child closed or replaced the original task")
	}
	cli("control", "pause", child)
	cli("control", "continue", parent)
	waitForFullLifecycleRunStatus(t, p.rpc, parent, "live")
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
	select {
	case <-time.After(time.Until(deadline)):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	p = startReleaseServe(t, spec)
	if err := p.waitReady(ctx); err != nil {
		t.Fatalf("restart: %v\n%s", err, p.output.String())
	}
	if cardInState(parent, reviewTitle, "deferred") != parentCard || cardInState(child, reviewTitle, "decided") != childCard || cardInState(child, expiryTitle, "decided") != childExpiryCard {
		t.Fatal("restart changed either branch's task identity or decision state")
	}
	cli("mailbox", "decide", parentCard, "reject", "--input", "reason=original branch")
	assertOutcome(child, "human_task.approved", 1)
	assertOutcome(child, "human_task.rejected", 1)
	assertOutcome(parent, "human_task.rejected", 1)
	assertOutcome(parent, "human_task.expired", 1)
	assertOutcome(child, "human_task.expired", 0)
	assertOutcome(parent, "human_task.approved", 0)
	if cardInState(parent, expiryTitle, "expired") != parentExpiryCard {
		t.Fatal("deadline did not expire the original task")
	}
	if err := p.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatal(err)
	}
}
