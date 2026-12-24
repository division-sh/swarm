//go:build linux || darwin

package serveapp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
)

func TestIssue3214ChatDecisionSurvivesTakeoverBothStores(t *testing.T) {
	for _, mode := range []string{"telegram", "whatsapp", "ordered_restart", "command_wins", "abrupt_restart", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "whatsapp" {
				testRunServeWhatsAppSignedPairing(t, servedNativeJourneyProof{issue3214Takeover: true})
				return
			}
			for _, backend := range []string{"sqlite", "postgres"} {
				t.Run(backend, func(t *testing.T) {
					switch mode {
					case "expiry":
						proveIssue3214Expiry(t, backend)
					case "telegram":
						runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:issue3214")
					default:
						runChannelDeliveryInboundDispositionE2E(t, backend, "deployment:issue3214_"+mode)
					}
				})
			}
		})
	}
}

type issue3214Takeover struct {
	entered       <-chan struct{}
	release       func()
	waitTransfer  func(string)
	beforeRelease func()
	afterRelease  func()
	restart       func(issue3214Card) string
	crash         *channelOnboardingCrashServeProcess
}

func installIssue3214Takeover(t *testing.T) *issue3214Takeover {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	enter := sync.OnceFunc(func() { close(entered) })
	unblock := sync.OnceFunc(func() { close(release) })
	takeover := &issue3214Takeover{entered: entered, release: unblock}
	prior := buildSelectedAPICapabilities
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		caps, err := prior(owner, req)
		if executor, ok := caps.RunFork.(apiv1.SelectedContractRunForkExecutor); err == nil && ok {
			takeover.waitTransfer = func(run string) { a9WaitForForkHandoff(t, owner.RuntimeDeps().EventStore, run) }
			executor.AgentRuntime.AgentManagerOptions.TestLifecycleProbe = issue2564H2CompletionObserver(func(ctx context.Context, signal lifecycleprobe.Signal) {
				if signal.Kind != lifecycleprobe.SelectedForkTransferReady {
					return
				}
				enter()
				select {
				case <-release:
					if takeover.afterRelease != nil {
						takeover.afterRelease()
					}
				case <-ctx.Done():
				}
			})
			caps.RunFork = executor
		}
		return caps, err
	}
	t.Cleanup(func() {
		unblock()
		buildSelectedAPICapabilities = prior
	})
	return takeover
}

type issue3214Card struct {
	CardID          string `json:"card_id"`
	RunID           string `json:"run_id"`
	Status          string `json:"status"`
	Verdict         string `json:"verdict"`
	DecisionEventID string `json:"decision_event_id"`
}

const issue3214Handled = "proof.decision_handled"

func addIssue3214HandledOutcome(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, "schema.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	schema := string(raw)
	if !strings.Contains(schema, "          advances_to: done\n") || !strings.Contains(schema, "outputs:\n") {
		t.Fatal("decision fixture lacks the expected gate outcomes or output declaration")
	}
	schema = strings.ReplaceAll(schema, "          advances_to: done\n", "          advances_to: done\n          emit: {event: "+issue3214Handled+"}\n")
	writeStandingCandidateFile(t, path, strings.Replace(schema, "outputs:\n", "outputs:\n  - "+issue3214Handled+"\n", 1))
	writeStandingCandidateFile(t, filepath.Join(root, "events.yaml"), issue3214Handled+":\n")
}

func startIssue3214Crash(t *testing.T, opts cliapp.ServeOptions, telegram string) *issue3214Takeover {
	t.Setenv(issue3214CrashEnv, "1")
	process := startChannelOnboardingCrashServeProcess(t, opts, telegram)
	t.Setenv(issue3214CrashEnv, "")
	entered := make(chan struct{})
	go func() {
		for !strings.Contains(process.output.String(), issue3214CrashEnv+" reached") {
			select {
			case <-t.Context().Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
		close(entered)
	}()
	return &issue3214Takeover{entered: entered, release: func() { _ = process.kill() }, crash: process}
}

func awaitIssue3214NativeReceipt(t *testing.T, reader storetest.ChannelObservation, cardID, messageID string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		plans, err := reader.ListCurrentChannelDeliveryPlans(t.Context(), "", 200)
		if err != nil {
			t.Fatal(err)
		}
		for _, plan := range plans {
			if plan.SourceKind != "card" || plan.SourceID != cardID || plan.State != "sent" {
				continue
			}
			receipt, ok, err := reader.GetCurrentChannelSentReceipt(t.Context(), plan.DeliveryID, plan.CurrentReceiptID)
			if err != nil {
				t.Fatal(err)
			}
			if ok && receipt.DeliveryReference == messageID && receipt.RenderID == plan.CurrentRenderID {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("native mock message had no exact persisted receipt")
}

func observeIssue3214Takeover(t *testing.T, takeover *issue3214Takeover, endpoint, original string, reader storetest.ChannelObservation, input func(issue3214Card) string) issue3214Card {
	t.Helper()
	// The fork answers at activation; hold only the later ordinary transfer.
	requireServedOKJSONRPC(t, endpoint, "run.pause", map[string]any{"run_id": original, "idempotency_key": "issue3214-pause"})
	requireServedRunStatus(t, endpoint, original, "paused")
	defer takeover.release()
	result := requireSelectedForkExecutionRPCResult(t, endpoint, map[string]any{
		"source_run_id": original, "idempotency_key": "issue3214-fork",
	})
	if result.ForkRunStatus != "live" || result.SourceRunStatus != "paused" {
		t.Fatalf("fork did not acknowledge a live takeover: %+v", result)
	}
	select {
	case <-takeover.entered:
	case <-time.After(25 * time.Second):
		t.Fatal("fork did not reach ordinary handoff barrier")
	}
	var cards struct {
		Items []struct {
			Card issue3214Card `json:"decision_card"`
		} `json:"items"`
	}
	var selected issue3214Card
	for deadline := time.Now().Add(10 * time.Second); selected.CardID == ""; {
		cards.Items = nil
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"status": "pending", "limit": 200}, &cards)
		for _, item := range cards.Items {
			if item.Card.RunID == result.ForkRunID && item.Card.Status == "pending" {
				if selected.CardID != "" {
					t.Fatalf("takeover fixture has ambiguous child cards: %+v", cards)
				}
				selected = item.Card
			}
		}
		if selected.CardID == "" && time.Now().After(deadline) {
			t.Fatalf("no real child card before ordinary handoff: %+v", cards)
		}
		if selected.CardID == "" {
			time.Sleep(20 * time.Millisecond)
		}
	}
	var held struct {
		Card issue3214Card `json:"decision_card"`
	}
	during := input(selected)
	if during != "pending" {
		t.Fatalf("the original chat input was not held across transfer: %s", during)
	}
	requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": selected.CardID}, &held)
	if held.Card != selected {
		t.Fatalf("card changed while ordinary handoff was held: before=%+v after=%+v", selected, held.Card)
	}
	if takeover.beforeRelease != nil {
		takeover.beforeRelease()
	}
	takeover.release()
	if takeover.crash != nil {
		if err := takeover.crash.waitError(); err == nil || !strings.Contains(err.Error(), "signal: killed") {
			t.Fatalf("serve did not end abruptly during takeover: %v", err)
		}
	} else {
		takeover.waitTransfer(selected.RunID)
	}
	if takeover.restart != nil {
		endpoint = takeover.restart(selected)
	}
	var outcomes operatorread.OperatorEventListResult
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": selected.CardID}, &held)
		if held.Card.Status == "decided" {
			requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": selected.RunID, "event_name": issue3214Handled}, "limit": 2}, &outcomes)
		}
		if len(outcomes.Events) > 0 || time.Now().After(deadline) {
			break
		}
	}
	count, err := reader.EventCardinality(t.Context(), selected.RunID, "mailbox.card_decided")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("handoff complete for same child: first action=%s card=%s decisions=%d", during, held.Card.Status, count)
	if held.Card.Status != "decided" || count != 1 || len(outcomes.Events) != 1 || outcomes.NextCursor != "" || held.Card.DecisionEventID == "" || outcomes.Events[0].SourceEventID != held.Card.DecisionEventID {
		t.Fatalf("want one decision and its handled gate outcome: card=%+v decisions=%d outcomes=%+v", held.Card, count, outcomes)
	}
	return held.Card
}

func proveIssue3214Expiry(t *testing.T, backend string) {
	mode := servedparity.BackendDefaultSQLite
	if backend == "postgres" {
		mode = servedparity.BackendExplicitPostgres
	}
	var manager *runtimepkg.RuntimeContextManager
	h, hash := startChannelAnchorPublicJourney(t, mode, "issue3214-expiry", false, 0, func(opts *cliapp.ServeOptions) {
		opts.TestRuntimeContextsReadyHook = func(m *runtimepkg.RuntimeContextManager) { manager = m }
	})
	reader := openChannelAnchorObservation(t, h)
	run := requireServedLiveLandingRunID(t, h.rpcEndpoint(), hash, ".")
	seed := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{"event_name": "work.requested", "bundle_hash": hash, "run_id": run, "payload": map[string]any{"seed": true}, "idempotency_key": "issue3214-expiry-seed"})
	due := time.Now().Add(12 * time.Second)
	requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{"event_name": "observer.requested", "run_id": seed.RunID, "source_event_id": seed.EventID, "payload": map[string]any{"seed": true, "deadline_at": due.Format(time.RFC3339Nano)}, "idempotency_key": "issue3214-expiry-task"})
	cardID := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindHumanTask, "chat/observers")
	message := waitChannelAnchorObservedReceipt(t, reader, cardID)
	token, ok := telegramCallbackToken(h.provider.Delivery(message-1), "Approve")
	if !ok {
		t.Fatal("human task has no Approve button")
	}
	if err := manager.SealInboundExecution(t.Context()); err != nil {
		t.Fatal(err)
	}
	callback, signing, _ := h.provider.Registration()
	postChannelTelegramOperatorUpdate(t, callback, signing, map[string]any{"update_id": 32140003, "callback_query": map[string]any{"id": "issue3214-expiry", "data": token, "from": map[string]any{"id": 7000}, "message": map[string]any{"message_id": message, "chat": map[string]any{"id": 1001, "type": "private"}}}})
	event := channelFixtureProviderEventID(t, "32140003")
	if n, state, _, err := reader.ProviderActionDisposition(t.Context(), event); err != nil || n != 1 || state != "pending" || !time.Now().Before(due) {
		t.Fatalf("human-task press was not held before deadline: count=%d state=%s err=%v", n, state, err)
	}
	h.stop(t)
	if n, state, _, err := reader.ProviderActionDisposition(t.Context(), event); err != nil || n != 1 || state != "pending" {
		t.Fatalf("queued press did not survive the stop: count=%d state=%s err=%v", n, state, err)
	}
	time.Sleep(time.Until(due))
	h.start(t)
	for until := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		card := readRegisteredChannelCard(t, h, cardID)
		expired, err := reader.EventCardinality(t.Context(), seed.RunID, "human_task.expired")
		if err != nil || expired > 1 || card.DecisionEventID != "" || time.Now().After(until) {
			t.Fatalf("human task did not expire exactly once without decision: %s expiry=%d err=%v", card.Status, expired, err)
		}
		if card.Status == decisioncard.StatusExpired && expired == 1 {
			break
		}
	}
	if got := observeIssue3214Action(t, reader, event); got != "stale" && got != "rejected" {
		t.Fatalf("expired task input settled as %s", got)
	}
	if n, err := reader.EventCardinality(t.Context(), seed.RunID, "mailbox.card_decided"); err != nil || n != 0 {
		t.Fatalf("expired task emitted a decision: %d %v", n, err)
	}
}

func observeIssue3214Action(t *testing.T, reader storetest.ChannelObservation, event string) string {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; {
		count, state, disposition, err := reader.ProviderActionDisposition(t.Context(), event)
		if err != nil || count > 1 {
			t.Fatalf("exact provider action readback: count=%d state=%s disposition=%s err=%v", count, state, disposition, err)
		}
		if count == 1 && state == "settled" {
			return disposition
		}
		if time.Now().After(deadline) {
			if count == 1 && state == "pending" {
				return "pending"
			}
			t.Fatal("provider did not record the exact original action")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
