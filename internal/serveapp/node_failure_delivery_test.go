package serveapp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
)

type nodeFailureReadFault struct {
	pipeline.WorkflowPersistenceOwner
}

func (f nodeFailureReadFault) QueryWorkflowEntityCollection(context.Context, pipeline.WorkflowEntityCollectionOwner) ([]pipeline.WorkflowEntityStatePersistenceRecord, error) {
	fmt.Fprintln(os.Stdout, "collection reader fault reached")
	return nil, errors.New("collection store read failed")
}

func TestNodeFailureServeProcessHelper(t *testing.T) {
	config := os.Getenv("SWARM_TEST_NODE_FAILURE_CONFIG")
	if config == "" {
		t.Skip("parent-owned serve proof")
	}
	opts := cliapp.DefaultServeOptions()
	opts.ConfigPath = config
	opts.SourceRoot = os.Getenv("SWARM_TEST_NODE_FAILURE_SOURCE")
	opts.StoreMode, opts.StoreModeSet = os.Getenv("SWARM_TEST_NODE_FAILURE_STORE"), true
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = "host", true
	opts.APIListenAddr, opts.MCPListenAddr = "127.0.0.1:0", "127.0.0.1:0"
	opts.SelfCheck, opts.Verbose = true, true
	opts.Output, opts.ErrorOutput = os.Stdout, os.Stderr
	cut := os.Getenv("SWARM_TEST_NODE_FAILURE_CUT")
	opts.TestLifecycleProbe = issue2564H2CompletionObserver(func(ctx context.Context, s lifecycleprobe.Signal) {
		if s.Kind == lifecycleprobe.HandlerStarted {
			fmt.Fprintln(os.Stdout, "attempt:", s.EventID, s.SubscriberID)
		}
		if s.Kind == lifecycleprobe.DeliveryStatusChanged && s.SubscriberType == "node" {
			fmt.Fprintln(os.Stdout, "node end:", s.EventID, s.Status)
			if cut == "kill" && s.Status == "dead_letter" {
				fmt.Fprintln(os.Stdout, "terminal node before publication receipt:", s.EventID)
				<-ctx.Done()
			}
		}
	})
	switch cut {
	case "read":
		previous := projectRuntimePersistenceForServe
		projectRuntimePersistenceForServe = func(owner *selectedStoreOwner) serveRuntimePersistence {
			p := previous(owner)
			p.deps.WorkflowPersistence = pipeline.NewWorkflowPersistence(nodeFailureReadFault{p.deps.EventStore.(pipeline.WorkflowPersistenceOwner)})
			return p
		}
		defer func() { projectRuntimePersistenceForServe = previous }()
	case "retry":
		// The production retry policy, clock and durable attempts are unchanged.
		opts.TestWorkflowNodeHandlerStartHook = func(_ context.Context, _ string, e events.Event) error {
			if e.Type() == "work.requested" {
				return failures.New(failures.ClassDependencyUnavailable, "test_node_unavailable", "test", "execute_handler", nil)
			}
			return nil
		}
	}
	ctx, stop := signal.NotifyContext(t.Context(), os.Interrupt)
	defer stop()
	if code := runFrom(ctx, repoRootForTest(), opts); code != 0 {
		t.Fatalf("serve exit=%d", code)
	}
}

func nodeFailureSource(t *testing.T, cell string) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "shop")
	write := func(name, content string) {
		writeWorkflowValidationFixtureFile(t, filepath.Join(root, name), content)
	}
	const manifest = "version: 1.0.0\nplatform_version: '*'\n"
	const failure = "    emit: {event: work.sized, fields: {size: 10 / payload.count}}\n"
	const success = "    emit: {event: work.sized, fields: {size: 2}}\n"
	const input = "work.requested"
	event := input
	if cell == "item" {
		write("manifest.yaml", manifest)
		write("schema.yaml", `stages: []
inputs: [account.asked, account.recorded]
outputs: [account.report, account.recorded]
connect:
  - {event: account.report, from: ., to: account, resolution: select-or-create}
  - {event: account.recorded, from: ., to: account, resolution: select-or-create}
`)
		write("events.yaml", "account.asked: {account_id: text}\naccount.report: {_key: account_id, account_id: text}\naccount.recorded: {_key: account_id, account_id: text, outcome: text}\n")
		write("nodes.yaml", "keeper:\n  account.asked:\n    emit: {event: account.report, fields: {account_id: payload.account_id}}\n")
		write("account/manifest.yaml", manifest)
		write("account/schema.yaml", "instance: account_id\nstages: []\ninputs: [account.report, account.recorded]\n")
		write("account/state.yaml", "account_id: text\noutcome: text\n")
		write("account/nodes.yaml", `account-node:
  account.recorded:
    data_accumulation:
      writes: [{target_field: outcome, value: payload.outcome}]
  account.report:
    query: {entities: state, group_by: outcome, store_as: computed.leads}
`)
		write("account/agents.yaml", "clerk:\n  role: clerk\n  intent: prompts/clerk.md\n  model: resume-model\n  subscriptions: [account.report]\n  tools: []\n")
		write("account/prompts/clerk.md", "Answer the customer.\n")
		return root
	}
	if cell == "webhook" {
		root = canonicalrouting.CopyKeyedRootRawIngress(t)
		event = "inbound.partner.raw"
		write("nodes.yaml", "receiver:\n  inbound.partner.raw:\n    data_accumulation:\n      writes: [{target_field: processed_count, value: 10 / state.processed_count}]\n")
	} else {
		write("manifest.yaml", manifest)
		write("schema.yaml", "stages: []\ninputs: [work.requested]\noutputs: [work.sized]\n")
		const request = "work.requested:\n  count: integer\n  candidate: json\n"
		write("events.yaml", request+"work.sized: {size: integer}\n")
		body := failure
		switch cell {
		case "fork-output":
			body = "    emit: {event: work.sized, fields: {size: payload.count}}\n  work.sized:\n    emit: {event: work.finished, fields: {size: 10 / payload.size}}\n  work.finished: {guard: true}\n"
			write("schema.yaml", "stages: []\ninputs: [work.requested]\noutputs: [work.sized, work.finished]\n")
			write("events.yaml", request+"work.sized: {size: integer}\nwork.finished: {size: integer}\n")
		case "write":
			write("state.yaml", "seen: false\n")
			body = "    data_accumulation:\n      writes: [{target_field: seen, value: payload.candidate}]\n"
		case "emit":
			body = "    emit: {event: work.sized, fields: {size: payload.candidate}}\n"
			write("events.yaml", request+"work.sized: {size: text}\n")
		case "read":
			write("state.yaml", "total: 0\n")
			body = "    query: {entities: state, count: true}\n"
		case "first", "last":
			event = "work.ready"
			write("schema.yaml", "stages: []\ninputs: [work.requested]\noutputs: [work.ready, work.sized]\nconnect: [{event: work.ready, from: ., to: desk}]\n")
			write("events.yaml", request+"work.ready: {count: integer}\nwork.sized: {size: integer}\n")
			write("desk/manifest.yaml", manifest)
			write("desk/schema.yaml", "stages: []\ninputs: [work.ready]\n")
			write("desk/events.yaml", "desk.sized: {size: integer}\n")
			desk := success
			if cell == "first" {
				body, desk = success, failure
			}
			write("desk/nodes.yaml", "desk-node:\n  work.ready:\n"+strings.ReplaceAll(desk, "work.sized", "desk.sized")+"  desk.sized: {guard: true}\n")
			body = "    emit: {event: work.ready, fields: {count: payload.count}}\n  work.ready:\n" + body
		}
		write("nodes.yaml", "keeper:\n  work.requested:\n"+body)
	}
	write("agents.yaml", "clerk:\n  role: clerk\n  intent: prompts/clerk.md\n  model: resume-model\n  subscriptions: ["+event+"]\n  tools: []\n")
	write("prompts/clerk.md", "Answer the customer.\n")
	if cell == "retry" {
		write("policy.yaml", "handler_retry_base_seconds: 1\n")
	}
	return root
}

func TestServedNodeFailureKeepsSiblingDeliveriesBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cell := range []string{"ordinary", "first", "last", "item", "emit", "write", "read", "webhook", "retry", "kill", "fork-owed", "fork-output"} {
			t.Run(backend+"/"+cell, func(t *testing.T) {
				isolateCLIAPIConfigEnv(t)
				unsetStoreSelectorEnv(t)
				root := nodeFailureSource(t, cell)
				provider := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "starter-key", func(req llmapi.Request) (llmapi.Reply, error) {
					if reply, boot := llmapi.StartupAnswer(req); boot {
						return reply, nil
					}
					return llmapi.Reply{ID: fmt.Sprint(req.Number), Model: "resume-model", Text: "received", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
				})
				config := writeProviderResumeConfig(t, backend, "openai_compatible", t.TempDir(), provider.URL)
				t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
				secrets, err := credentials.NewFileStore(os.Getenv("SWARM_CREDENTIALS_FILE"))
				if err != nil {
					t.Fatal(err)
				}
				for key, value := range map[string]string{"OPENAI_COMPATIBLE_API_KEY": "starter-key", "partner.webhook_signing_secret": "fixture-secret"} {
					if err := secrets.Set(t.Context(), key, value); err != nil {
						t.Fatal(err)
					}
				}
				start := func(cut string) (*channelOnboardingCrashServeProcess, string) {
					p := startServedCrashProcess(t, "TestNodeFailureServeProcessHelper", []string{
						"SWARM_TEST_NODE_FAILURE_CONFIG=" + config, "SWARM_TEST_NODE_FAILURE_SOURCE=" + root,
						"SWARM_TEST_NODE_FAILURE_STORE=" + backend, "SWARM_TEST_NODE_FAILURE_CUT=" + cut,
					})
					return p, p.endpoint(t) + "/v1/rpc"
				}
				p, endpoint := start(cell)
				if cell == "fork-owed" || cell == "fork-output" {
					requireOwedNodeFailure(t, p, endpoint, provider, cell == "fork-output")
					return
				}
				var before string
				var run, id string
				if cell == "webhook" {
					code, raw := a9PostSignedRawIngress(t, strings.TrimSuffix(endpoint, "/v1/rpc")+"/webhooks/keyed-shop/partner", "fixture-secret", `{"delivery_id":"customer-1"}`)
					if code != http.StatusAccepted {
						t.Fatalf("webhook: %d %s", code, raw)
					}
					receipt := a9AliasReceipt(t, raw)
					run, id = receipt["run_id"].(string), receipt["event_ids"].([]any)[0].(string)
				} else {
					params := map[string]any{"bundle_hash": channelAnchorBundleHash(t, endpoint), "event_name": "work.requested",
						"payload": map[string]any{"count": 0, "candidate": 7}, "idempotency_key": "node-failure"}
					if cell == "item" {
						params["event_name"] = "account.asked"
						params["payload"] = map[string]any{"account_id": "customer-1"}
					}
					if cell == "kill" {
						done := make(chan struct{})
						go func() {
							defer close(done)
							_, _, _ = mailboxTransportRequest(t.Context(), endpoint, "http", apiv1.DefaultLoopbackAPIToken, "event.publish", params)
						}()
						id = waitForNodeFailureCut(t, p)
						if err := p.kill(); err != nil {
							t.Fatal(err)
						}
						<-done
						before = p.output.String()
						p, endpoint = start("")
						var event operatorread.OperatorEventFull
						requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": id}, &event)
						run = event.RunID
					} else {
						result := requireServedEventPublishRPCResult(t, endpoint, params)
						run, id = result.RunID, result.EventID
					}
				}
				if cell == "first" || cell == "last" || cell == "item" {
					name := "work.ready"
					if cell == "item" {
						name = "account.report"
					}
					var result operatorread.OperatorEventListResult
					for deadline := time.Now().Add(10 * time.Second); len(result.Events) == 0 && time.Now().Before(deadline); {
						requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": name}, "limit": 2}, &result)
						time.Sleep(20 * time.Millisecond)
					}
					if len(result.Events) != 1 {
						t.Fatalf("%s count: %d", name, len(result.Events))
					}
					id = result.Events[0].EventID
				}
				wantCalls := requireNodeFailureRound(t, endpoint, run, id, cell, provider)
				if err := p.stop(); err != nil {
					t.Fatal(err)
				}
				if calls := len(provider.Requests()); calls != wantCalls {
					t.Fatalf("after server stop: provider calls=%d, want %d", calls, wantCalls)
				}
				checkNodeFailureAttempts(t, before+p.output.String(), id, cell)
			})
		}
	}
}

func requireOwedNodeFailure(t *testing.T, p *channelOnboardingCrashServeProcess, endpoint string, provider *llmapi.Server, output bool) {
	t.Helper()
	publish := func(run, key string, count int) string {
		result := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
			"run_id": run, "event_name": "work.requested", "payload": map[string]any{"count": count, "candidate": 7}, "idempotency_key": key,
		})
		if result.RunID != run || len(result.Deliveries) != 2 {
			t.Fatalf("missing node or agent: %+v", result)
		}
		return result.EventID
	}
	seed := requireServedEventPublishRPCResult(t, endpoint, map[string]any{
		"bundle_hash": channelAnchorBundleHash(t, endpoint), "event_name": "work.requested",
		"payload": map[string]any{"count": 1, "candidate": 7}, "idempotency_key": "seed",
	})
	for deadline := time.Now().Add(servedProofPollDeadline); ; {
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": seed.EventID}, &event)
		if len(event.Deliveries) == 2 && event.Deliveries[0].Status == "delivered" && event.Deliveries[1].Status == "delivered" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("seed not settled: %+v", event)
		}
		time.Sleep(10 * time.Millisecond)
	}
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": seed.RunID, "idempotency_key": "pause"})
	first := publish(seed.RunID, "first", 0)
	if !output {
		publish(seed.RunID, "second", 1)
	}
	before := len(llmapi.ActorRequests(provider.Requests()))
	if before != 1 {
		t.Fatalf("expected one source call before fork, got %d", before)
	}
	child := requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{"source_run_id": seed.RunID, "idempotency_key": "fork"})
	var status struct {
		Run operatorread.RunHeader `json:"run"`
	}
	for deadline := time.Now().Add(servedProofPollDeadline); ; {
		requireServedJSONRPCResult(t, endpoint, "run.get", map[string]any{"run_id": child.ForkRunID}, &status)
		if status.Run.Status == "failed" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fork did not retain the node failure: %+v, calls before=%d after=%d, server=%s", status, before, len(llmapi.ActorRequests(provider.Requests())), p.output.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	var list operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": child.ForkRunID}, "limit": 100}, &list)
	firstID := activityidentity.ForkLineageEventID(child.ForkRunID, first)
	var failed, untouched, second bool
	for _, row := range list.Events {
		if row.EventName != "work.requested" && row.EventName != "work.sized" {
			continue
		}
		var event operatorread.OperatorEventFull
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": row.EventID}, &event)
		for _, d := range event.Deliveries {
			switch {
			case d.SubscriberType == "node" && d.Status == "dead_letter" && d.ReasonCode != "run_failed":
				failed = d.Failure != nil && reflect.DeepEqual(d.Failure, status.Run.Failure) && ((!output && row.EventID == firstID) || (output && row.EventName == "work.sized" && event.SourceEventID == firstID))
			case !output && row.EventID == firstID && d.SubscriberType == "agent":
				untouched = d.StartedAt == nil
			case !output && row.EventName == "work.requested" && row.EventID != firstID && d.SubscriberType == "node":
				second = d.StartedAt == nil && !strings.Contains(p.output.String(), "attempt: "+row.EventID+" ")
			}
		}
	}
	err := p.stop()
	t.Logf("serve exit after live fork failure: %d", p.cmd.ProcessState.ExitCode())
	if err != nil {
		t.Fatal(err)
	}
	if !failed || (!output && (!untouched || !second || len(llmapi.ActorRequests(provider.Requests())) != before)) {
		t.Fatalf("wrong owed disposition: failed=%t agent untouched=%t second unstarted=%t before=%d after=%d run=%+v", failed, untouched, second, before, len(llmapi.ActorRequests(provider.Requests())), status.Run)
	}
}

func checkNodeFailureAttempts(t *testing.T, log, id, cell string) {
	t.Helper()
	want := 1
	switch cell {
	case "read":
		if strings.Count(log, "collection reader fault reached") != 1 {
			t.Fatal("the injected collection read did not fail exactly once")
		}
	case "retry":
		want = 4
	case "first", "last":
		want = 2
		first, last := "dead_letter", "delivered"
		if cell == "last" {
			first, last = last, first
		}
		start, end := strings.Index(log, "node end: "+id+" "+first), strings.Index(log, "node end: "+id+" "+last)
		if start < 0 || end <= start {
			t.Fatalf("wrong node order in %s: %d / %d", cell, start, end)
		}
	}
	if count := strings.Count(log, "attempt: "+id+" "); count != want {
		t.Fatalf("handler attempts=%d, want %d", count, want)
	}
}

func waitForNodeFailureCut(t *testing.T, p *channelOnboardingCrashServeProcess) string {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		if _, after, ok := strings.Cut(p.output.String(), "terminal node before publication receipt: "); ok {
			if id, _, complete := strings.Cut(after, "\n"); complete {
				return id
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("missing terminal cut: %s", p.output.String())
	return ""
}

func requireNodeFailureRound(t *testing.T, endpoint, run, id, cell string, provider *llmapi.Server) int {
	t.Helper()
	wantCalls, wantNodes := 1, 0
	if cell == "read" {
		wantCalls = 0
	}
	if cell == "first" || cell == "last" {
		wantNodes = 1
	}
	var event operatorread.OperatorEventFull
	var retried bool
	for deadline := time.Now().Add(25 * time.Second); ; {
		requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": id}, &event)
		var failed, nodes, agents int
		var untouched, scheduled bool
		for _, d := range event.Deliveries {
			switch {
			case d.SubscriberType == "agent" && d.Status == "pending":
				untouched = d.SubscriberID == "clerk" && d.StartedAt == nil && d.RetryCount == 0 && !d.RetryScheduled && d.Failure == nil
			case d.SubscriberType == "node" && d.Status == "failed":
				scheduled = d.RetryScheduled && d.RetryCount > 0
			case d.SubscriberType == "agent" && d.Status == "delivered":
				agents++
			case d.SubscriberType == "node" && d.Status == "delivered":
				nodes++
			case d.SubscriberType == "node" && d.Status == "dead_letter" && d.Failure != nil:
				failed++
			}
		}
		if cell == "retry" && agents == 1 && scheduled && len(provider.Requests()) == 1 {
			retried = true
		}
		if agents == wantCalls && nodes == wantNodes && failed == 1 && len(provider.Requests()) == wantCalls &&
			len(event.Deliveries) == wantNodes+2 && (cell != "read" || untouched) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("failed=%d delivered nodes=%d agents=%d requests=%d", failed, nodes, agents, len(provider.Requests()))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if cell == "retry" && !retried {
		t.Fatal("agent did not finish during retry delay")
	}
	out, diagnostic, code := runServedCLICommand(t, endpoint, []string{"run", "status", run})
	reason := "handler_terminal_failure"
	if cell == "retry" {
		reason = "retry_exhausted"
	}
	if code != 0 || !strings.Contains(out, "failed deliveries") || !strings.Contains(out, id) || !strings.Contains(out, reason) {
		t.Fatalf("status exit=%d: %s %s", code, out, diagnostic)
	}
	return wantCalls
}
