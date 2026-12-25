package releasee2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/division-sh/swarm/tests/support/testutil/telegramapi"
)

// The partial-feed cut is deliberately observable, not scheduler-controlled.
// A missed cut fails this arm; it never retries the scenario or changes timing.
// Restart during a running fan_out is not covered end to end: no public command
// can hold a partly issued fan_out. TestFanOutProcessSIGKILLRecoveryBothStores
// covers that restart in the native store harness.
func TestCompiledProcessFullLifecycleRetainedStateSQLite(t *testing.T) {
	binary := proveJoinedRetainedState(t, "sqlite", "graceful", "kill", "changed_files")
	proveJoinedOpenActivity(t, binary, "sqlite")
}

func TestCompiledProcessFullLifecycleRetainedStatePostgres(t *testing.T) {
	binary := proveJoinedRetainedState(t, "postgres", "graceful", "kill")
	proveJoinedOpenActivity(t, binary, "postgres")
}

// Apart from the other arms, so that no part of the hosted run takes too long.
func TestCompiledProcessFullLifecycleRetainedStatePostgresChangedFiles(t *testing.T) {
	proveJoinedRetainedState(t, "postgres", "changed_files")
}

// proveJoinedRetainedState compares each arm with an uninterrupted run and
// returns the binary it ran.
func proveJoinedRetainedState(t *testing.T, backend string, arms ...string) string {
	t.Helper()
	if profile, full := goldenContinuousProofProfile(t); !full {
		t.Skipf("joined retained-state comparison requires full profile, got %q", profile)
	}
	dsn := strings.TrimSpace(os.Getenv(goldenPostgresEnv))
	if dsn == "" {
		t.Fatalf("%s is required", goldenPostgresEnv)
	}
	base := goldenReleaseRoot(t)
	binary := buildReleaseBinary(t, base)
	var reference []string
	for _, arm := range append([]string{"uninterrupted"}, arms...) {
		if !t.Run(arm, func(t *testing.T) {
			store := goldenSQLiteStore(filepath.Join(base, backend, arm))
			if backend == "postgres" {
				store = goldenPostgresStore(t, dsn)
			}
			result := runJoinedRetainedState(t, binary, filepath.Join(base, backend, arm), store, arm)
			if arm == "uninterrupted" {
				reference = result
			} else if reference == nil {
				t.Fatal("uninterrupted reference did not complete; no equivalence credit")
			} else if !reflect.DeepEqual(reference, result) {
				t.Fatalf("retained semantic result differs\nreference=%s\n%s=%s", reference, arm, result)
			}
		}) {
			t.Log("remaining arms not run: this store has no completed comparison control")
			break
		}
	}
	return binary
}

// Open HTTP activities have a different recovery rule from model calls.
func proveJoinedOpenActivity(t *testing.T, binary, backend string) {
	t.Helper()
	t.Run("open-activity", func(t *testing.T) {
		for _, cut := range []string{"shutdown", "kill"} {
			t.Run(cut, func(t *testing.T) {
				proveHTTPActivityStartupRecovery(t, binary, nil, backend, "joined_"+cut, false)
			})
		}
	})
}

func startReplayModel(t *testing.T, failCustomer string) *llmapi.Server {
	t.Helper()
	var failed atomic.Bool
	return llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "restart-model-key", func(request llmapi.Request) (llmapi.Reply, error) {
		reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: "fixture", Text: "Answered.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
		var body struct {
			Messages []struct{ Role, Content string }
		}
		if err := json.Unmarshal(request.Body, &body); err != nil {
			return reply, err
		}
		for _, message := range body.Messages {
			if message.Role == "tool" {
				return reply, nil
			}
		}
		for _, message := range body.Messages {
			if message.Role != "user" {
				continue
			}
			var data map[string]string
			if err := json.Unmarshal([]byte(message.Content), &data); err != nil || data["account_id"] == "" {
				return reply, fmt.Errorf("customer input missing: %q: %v", message.Content, err)
			}
			if data["account_id"] == failCustomer && failed.CompareAndSwap(false, true) {
				return llmapi.Reply{StatusCode: http.StatusInternalServerError, ErrorBody: `{"error":{"message":"fixture refused first request"}}`}, nil
			}
			args, err := json.Marshal(data)
			reply.Tools = []llmapi.ToolCall{{ID: "answer-" + reply.ID, Name: "emit_account_answered", Arguments: args}}
			return reply, err
		}
		return reply, fmt.Errorf("missing customer message")
	})
}

type joinedRetainedScenario struct {
	t          *testing.T
	ctx        context.Context
	process    *releaseServeProcess
	spec       releaseProcessSpec
	binary     string
	runID      string
	seedID     string
	card       fullLifecycleCard
	session    goldenConversation
	firstTurn  goldenTurn
	events     map[string]string
	memoryFlow string
	timerDue   time.Time
	model      *llmapi.Server
	telegram   *telegramapi.Double
	sendCode   func(string) error // through the webhook; without one the server fetches it
	unblock    func()
	entered    <-chan []byte
	upgraded   bool
}

func runJoinedRetainedState(t *testing.T, binary, root string, store goldenStoreSelection, arm string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	held := make(chan []byte, 1)
	forkHeld := make(chan struct{}, 1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var mu sync.Mutex
	counts := map[string]int{}
	var interruptedBody []byte
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", "joined-model-key", func(request llmapi.Request) (llmapi.Reply, error) {
		var body struct {
			Model string `json:"model"`
		}
		if err := json.Unmarshal(request.Body, &body); err != nil {
			return llmapi.Reply{}, err
		}
		mu.Lock()
		counts[body.Model]++
		ordinal := counts[body.Model]
		if body.Model == "memory" && ordinal == 2 {
			interruptedBody = append([]byte(nil), request.Body...)
		}
		priorBody := interruptedBody
		mu.Unlock()
		switch body.Model {
		case "retry":
			return llmapi.Reply{StatusCode: 429, ErrorBody: `{"error":{"message":"synthetic rate limit before generation"}}`}, nil
		case "dead":
			return llmapi.Reply{StatusCode: 403, ErrorBody: `{"error":{"message":"synthetic model access refused"}}`}, nil
		case "standing-fork":
			reply := llmapi.Reply{ID: fmt.Sprint(request.Number), Model: body.Model, Text: "Fork message handled.", InputTokens: 4, OutputTokens: 4, TotalTokens: 8}
			if ordinal == 1 {
				forkHeld <- struct{}{}
				<-release
			} else {
				reply.Tools = []llmapi.ToolCall{{ID: "waiting-fork-reply", Name: "emit_fork_answered", Arguments: []byte(`{"key":"waiting"}`)}}
			}
			return reply, nil
		case "memory":
			if ordinal == 2 {
				held <- priorBody
				<-release
			} else if ordinal == 3 && arm == "kill" && !bytes.Equal(priorBody, request.Body) {
				return llmapi.Reply{}, fmt.Errorf("interrupted read-only request changed on reissue")
			}
			if arm == "kill" && ordinal >= 3 {
				ordinal--
			}
		default:
			return llmapi.Reply{}, fmt.Errorf("unexpected model %q", body.Model)
		}
		arguments, _ := json.Marshal(map[string]string{"key": "memory", "text": "Remembered cedar-731."})
		return llmapi.Reply{ID: fmt.Sprint(request.Number), Model: body.Model, Text: "Remembered cedar-731.", InputTokens: 4, OutputTokens: 4, TotalTokens: 8,
			Tools: []llmapi.ToolCall{{ID: fmt.Sprintf("memory-reply-%d", ordinal), Name: "emit_memory_replied", Arguments: arguments}}}, nil
	})
	telegram := &telegramapi.Double{}
	proxyEnv := joinedTelegramTransport(t, root, telegram)
	source := writeJoinedRetainedSource(t, root)
	writeJoinedStandingFork(t, source)
	config := filepath.Join(root, ".swarm", "swarm.yaml")
	writeReleaseFile(t, config, strings.Replace(goldenRuntimeConfig(store), "  backend: claude_cli\n",
		fmt.Sprintf("  backend: openai_compatible\n  openai_compatible: {base_url: %q}\n  models:\n    memory: {openai_compatible: memory}\n    retry: {openai_compatible: retry}\n    dead: {openai_compatible: dead}\n    regular: {openai_compatible: unused-investigator}\n    standing-fork: {openai_compatible: standing-fork}\n", model.URL+"/v1"), 1)+
		"connection:\n  api_token_file: api-token\nchannels:\n  hitl: {provider: telegram, account: '420079'}\n")
	writeReleaseFile(t, filepath.Join(root, "api-token"), goldenAPIToken+"\n")
	env := append(goldenProcessEnv(t, root, store.passwordEnv, 0), proxyEnv...)
	env = append(env, "SWARM_CREDENTIALS_FILE="+filepath.Join(root, "credentials.json"))
	for name, value := range map[string]string{"OPENAI_COMPATIBLE_API_KEY": "joined-model-key", "telegram.telegram_bot_token": "joined-bot-token", "telegram.webhook_signing_secret": "joined-signing-secret", "simple.webhook_signing_secret": joinedForkSigningSecret} {
		set := runReleaseCommand(t, goldenStartupTimeout, root, env, value+"\n", binary, "--config", config, "secrets", "set", name, "--stdin")
		if set.err != nil {
			t.Fatalf("synthetic credential setup: %v\n%s", set.err, set.output)
		}
	}
	s := &joinedRetainedScenario{t: t, ctx: ctx, binary: binary, telegram: telegram, model: model, unblock: unblock, entered: held, events: map[string]string{}}
	s.spec = releaseProcessSpec{BinaryPath: binary, WorkingDir: root, ConfigPath: config, Source: source, Store: store.name,
		TokenFile: "api-token", Token: goldenAPIToken, Env: env, DefaultExecutionSelection: true, ShutdownGrace: goldenShutdownGrace,
		RedactValues: []string{"joined-model-key", "joined-bot-token", "joined-signing-secret", joinedForkSigningSecret}}
	verified := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "verify", source, "--config", config, "--portable", "--json")
	assertFullLifecycleVerifySuccess(t, verified)
	s.start()
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("joined process evidence:\n%s", s.process.output.String())
		}
	})
	joinedRegisterTelegram(t, s)
	// Registered Telegram pickup is common setup, before business work or an arm.
	if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatalf("registration setup shutdown: %v", err)
	}
	s.start()
	s.runID = waitForFullLifecycleStandingRun(t, s.process.rpc, "", "").RunID
	var forkRun, waitingEvent, waitingDelivery string
	if arm == "graceful" {
		forkRun = s.forkStandingIngress()
	}
	owner := base64.RawURLEncoding.EncodeToString([]byte("control")) + "." + base64.RawURLEncoding.EncodeToString([]byte("owner"))
	s.seedID = s.publish("control.seed", "memory", "seed")
	s.waitReceiver(s.seedID, owner, "node", "delivered")
	reviewSeed := s.publish("control.seed", "review", "seed-review")
	s.waitReceiver(reviewSeed, owner, "node", "delivered")
	s.publish("control.review", "review", "open-card")
	finishedSeed := s.publish("control.seed", "finished", "seed-finished")
	s.waitReceiver(finishedSeed, owner, "node", "delivered")
	finished := s.publish("control.finish", "finished", "finish")
	s.waitReceiver(finished, owner, "node", "delivered")
	s.waitReceiver(s.publish("control.seed", "join", "seed-join"), owner, "node", "delivered")
	joinEntry := s.publish("control.join", "join", "open-join")
	joinEntity := s.waitReceiver(joinEntry, owner, "node", "delivered").Target.EntityID
	s.waitReceiver(s.publish("control.arrived", "a", "join-first-member"), owner, "node", "delivered")
	s.card = waitForFullLifecycleCard(t, s.process.rpc, s.runID, "continuity")
	first := s.publish("work.requested", "memory", "memory-first")
	s.waitDelivery(first, "worker", "delivered")
	s.session = s.memorySession(1)
	initialTurns := s.memoryTurns()
	if len(initialTurns) != 1 || initialTurns[0].TriggerEventID != first || !initialTurns[0].ParseOK {
		t.Fatalf("initial memory turn not committed: %+v", initialTurns)
	}
	s.firstTurn = initialTurns[0]
	retry := s.publish("retry.requested", "memory", "retry")
	s.waitDelivery(retry, "retry-worker", "failed")
	dead := s.publish("dead.requested", "memory", "dead")
	s.waitDelivery(dead, "dead-worker", "dead_letter")
	second := s.publish("work.requested", "memory", "memory-second")
	select {
	case <-s.entered:
	case <-ctx.Done():
		t.Fatal("provider request boundary not reached")
	}
	imported := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "run", "start", "--connect", s.process.apiBase,
		"--run-id", s.runID, "--idempotency-key", "joined-feed", "--data", "item.registered="+filepath.Join(source, "data/items.jsonl"), "--no-follow")
	if imported.err != nil {
		t.Fatalf("public feed import: %v\n%s", imported.err, imported.output)
	}
	if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		feed, err := readNumericFeed(ctx, s.process.rpc, s.runID)
		if err != nil {
			return false, err
		}
		if arm == "changed_files" {
			return feed.Status == "closed" && feed.Cursor == 100 && feed.Owed == 0, nil
		}
		if feed.Cursor >= feed.Cardinality {
			return false, fmt.Errorf("cut not reached: feed completed before partial observation: %+v", feed)
		}
		return feed.Cursor > 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Only the changed-source arm must finish the join and feed before the cut.
	if arm == "changed_files" {
		_, partial := s.readRetainedJoin(joinEntity)
		s.waitReceiver(s.publish("control.arrived", "b", "join-second-member"), owner, "node", "delivered")
		s.requireRetainedJoinComplete(joinEntity, owner, partial)
	}
	pauseFullLifecycleRun(t, s.process.rpc, s.runID)
	feed, err := readNumericFeed(ctx, s.process.rpc, s.runID)
	if err != nil || feed.Cardinality != 100 {
		t.Fatalf("feed was not retained: %+v, %v", feed, err)
	}
	if arm == "changed_files" {
		if feed.Status != "closed" || feed.Cursor != feed.Cardinality || feed.Owed != 0 {
			t.Fatalf("the old source must complete its feed before upgrading: %+v", feed)
		}
	} else if feed.Status != "open" || feed.Cursor <= 0 || feed.Cursor >= feed.Cardinality || feed.Owed <= 0 {
		t.Fatalf("cut not reached: post-pause feed must be partial with work owed: %+v, %v", feed, err)
	} else if feed.Runtime.Reason != "run_paused" || feed.Runtime.Eligible == nil || *feed.Runtime.Eligible {
		t.Fatalf("partial feed is not parked by exact run control: %+v", feed)
	}
	t.Logf("feed cut before %s: cursor=%d/%d owed=%d status=%s", arm, feed.Cursor, feed.Cardinality, feed.Owed, feed.Status)
	before := s.checkpoint(retry, dead, second)
	joinStage, joinBefore := s.readRetainedJoin(joinEntity)
	if arm != "changed_files" && (joinStage != "joining" || joinBefore.Status != "open" || joinBefore.EntryEvent != joinEntry || joinBefore.OutcomeFired ||
		!reflect.DeepEqual(joinBefore.Members, []string{"a", "b"}) || len(joinBefore.Outputs) != 1 || joinBefore.Outputs["a"].Value != "a-reply" ||
		joinBefore.DeadlineAt.Sub(joinBefore.ArmedAt) != time.Hour) {
		t.Fatalf("want one of two join members at the cut: stage=%s join=%s", joinStage, joinBefore.Raw)
	}
	t.Logf("retained populations witnessed before %s: cursor=%d/100 owed=%d run=%s card=%s session=%s", arm, feed.Cursor, feed.Owed, s.runID, s.card.CardID, s.session.SessionID)
	var oldBundle string
	var retainedEvents []goldenEvent
	if arm == "changed_files" {
		oldBundle = goldenServedBundleHash(t, s.process.rpc, "live")
		s.assertPausedBundle(oldBundle)
		retainedEvents, err = listGoldenEvents(ctx, s.process.rpc, s.runID)
		if err != nil {
			t.Fatal(err)
		}
	}
	switch arm {
	case "uninterrupted":
		unblock()
	case "graceful", "changed_files":
		var verifiedBundle string
		if arm == "graceful" {
			blocker := s.publishForkMessage(forkRun, "blocker")
			select {
			case <-forkHeld:
			case <-ctx.Done():
				t.Fatal("fork worker never entered its blocking turn")
			}
			s.forkDelivery(forkRun, blocker, "in_progress")
			waitingEvent = s.publishForkMessage(forkRun, "waiting")
			waitingDelivery = s.forkDelivery(forkRun, waitingEvent, "pending").DeliveryID
		}
		stopped := make(chan error, 1)
		go func() { stopped <- s.process.signalAndWait(syscall.SIGTERM, goldenShutdownGrace+5*time.Second) }()
		if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.process.apiBase+"/readyz", nil)
			if err != nil {
				return false, err
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				return false, err
			}
			defer response.Body.Close()
			return response.StatusCode == http.StatusServiceUnavailable, nil
		}); err != nil {
			t.Fatalf("shutdown readiness boundary not reached: %v", err)
		}
		unblock()
		if err := <-stopped; err != nil {
			t.Fatalf("accepted provider work failed graceful drain: %v\n%s", err, s.process.output.String())
		}
		if arm == "graceful" {
			mu.Lock()
			forkCalls := counts["standing-fork"]
			mu.Unlock()
			if forkCalls != 1 {
				t.Fatalf("the waiting message ran on the old serve: fork provider requests=%d", forkCalls)
			}
		} else {
			assertJoinedUpgradeRejectsRemovedHandler(t, s)
			writeJoinedRetainedUpgrade(t, source)
			verified := runReleaseCommand(t, goldenStartupTimeout, root, env, "", binary, "verify", source, "--config", config, "--json")
			var report struct {
				OK         bool   `json:"ok"`
				Scope      string `json:"validation_scope"`
				BundleHash string `json:"bundle_hash"`
			}
			if err := json.Unmarshal([]byte(verified.output), &report); verified.err != nil || err != nil ||
				!report.OK || report.Scope != "deployment" || report.BundleHash == "" || report.BundleHash == oldBundle {
				t.Fatalf("configured verify did not admit the changed bundle: %v\n%s", verified.err, verified.output)
			}
			verifiedBundle = report.BundleHash
		}
		s.start()
		if arm == "changed_files" {
			newBundle := goldenServedBundleHash(t, s.process.rpc, "live")
			if newBundle != verifiedBundle {
				t.Fatalf("edited project serves %s, want the verified bundle %s (old %s)", newBundle, verifiedBundle, oldBundle)
			}
			s.assertPausedBundle(newBundle)
			t.Logf("same paused run %s bound to changed bundle: %s -> %s", s.runID, oldBundle, newBundle)
			s.upgraded = true
		}
	case "kill":
		if err := s.process.killAndWait(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		unblock()
		s.start()
	}
	assertParked := func() {
		after, err := readNumericFeed(ctx, s.process.rpc, s.runID)
		if err != nil || after.Key != feed.Key || after.Cursor != feed.Cursor || after.Owed != feed.Owed || after.BundleHash != feed.BundleHash || after.Status != feed.Status {
			t.Fatalf("interruption changed parked feed: before=%+v after=%+v err=%v", feed, after, err)
		}
		if got := s.stableCheckpoint(retry, dead); !reflect.DeepEqual(before, got) {
			t.Fatalf("retained identities/state changed while paused:\nbefore=%s\nafter=%s", before, got)
		}
		if stage, got := s.readRetainedJoin(joinEntity); stage != joinStage || got.Bucket != joinBefore.Bucket || got.Key != joinBefore.Key || !bytes.Equal(joinBefore.Raw, got.Raw) {
			t.Fatalf("half-full join changed while paused: before=%s after=%s stage=%s", joinBefore.Raw, got.Raw, stage)
		}
	}
	assertParked()
	if forkRun != "" {
		s.requireStandingForkStatus(forkRun, "live")
		s.waitDelivery(waitingEvent, "fork-worker", "delivered")
		answerID := s.requireForkAnswer(forkRun, waitingEvent, waitingDelivery)
		pauseFullLifecycleRun(t, s.process.rpc, forkRun)
		if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
			t.Fatalf("stop with paused fork: %v\n%s", err, s.process.output.String())
		}
		s.start()
		s.requireStandingForkStatus(forkRun, "paused")
		assertParked()
		continueFullLifecycleRun(t, s.process.rpc, forkRun)
		s.requireStandingForkStatus(forkRun, "live")
		if got := s.requireForkAnswer(forkRun, waitingEvent, waitingDelivery); got != answerID {
			t.Fatalf("paused restart or Continue replaced the fork answer: before=%s after=%s", answerID, got)
		}
	}
	continueFullLifecycleRun(t, s.process.rpc, s.runID)
	if !s.upgraded {
		s.waitReceiver(s.publish("control.arrived", "b", "join-second-member"), owner, "node", "delivered")
	}
	s.requireRetainedJoinComplete(joinEntity, owner, joinBefore)
	s.waitDelivery(second, "worker", "delivered")
	s.memorySession(2)
	decideFullLifecycleCard(t, s.process.rpc, s.card, "joined-decision")
	assertFullLifecycleCardDecided(t, s.process.rpc, s.card.CardID)
	third := s.publish("work.requested", "memory", "memory-third")
	s.waitDelivery(third, "worker", "delivered")
	if current := s.memorySession(3); current.SessionID != s.session.SessionID {
		t.Fatal("restart replaced the retained memory session")
	}
	turns := s.memoryTurns()
	triggers := []string{first, second, third}
	if arm == "kill" {
		triggers = []string{first, second, second, third}
	}
	if len(turns) != len(triggers) || turns[0] != s.firstTurn {
		t.Fatalf("memory turn history differs: %s", joinedJSON(turns))
	}
	for i, eventID := range triggers {
		turn := turns[i]
		if turn.Ordinal != i+1 || turn.TriggerEventID != eventID || turn.TriggerEventType != "work.requested" {
			t.Fatalf("memory turn %d lost exact trigger/ordinal: %s", i, joinedJSON(turn))
		}
		if arm == "kill" && i == 1 {
			f := turn.Failure
			if turn.ParseOK || f == nil || f.SchemaVersion != "platform.failure/v1" || f.Class != "platform.outcome_uncertain" ||
				f.Component != "external-effects" || f.Operation != "startup_reconcile" || f.Detail.Code != "effect_recovery_outcome_unconfirmed" {
				t.Fatalf("interrupted turn lost its exact recovery history: %s", joinedJSON(turn))
			}
		} else if !turn.ParseOK || turn.Failure != nil {
			t.Fatalf("business turn failed: %s", joinedJSON(turn))
		}
	}
	emissions := map[string]int{}
	events, err := listGoldenEvents(ctx, s.process.rpc, s.runID)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.EventName == s.memoryFlow+"/memory.replied" {
			emissions[event.SourceEventID]++
		}
	}
	if !reflect.DeepEqual(emissions, map[string]int{first: 1, second: 1, third: 1}) {
		t.Fatalf("accepted memory emissions missing/repeated: %v", emissions)
	}
	if err := pollReleaseCondition(ctx, 10*time.Millisecond, func() (bool, error) {
		current, err := readNumericFeed(ctx, s.process.rpc, s.runID)
		if err != nil || current.Cursor != 100 || current.Owed != 0 {
			return false, err
		}
		entities, err := readGoldenEntities(ctx, s.process.rpc, s.runID)
		registry := 0
		for _, entity := range entities {
			if strings.HasPrefix(entity.FlowInstance, "registry/") {
				registry++
			}
		}
		if err != nil || registry != 100 {
			return false, err
		}
		events, err := listGoldenEvents(ctx, s.process.rpc, s.runID)
		for _, event := range events {
			if event.EventID == retry || event.EventID == dead || strings.HasPrefix(event.EventName, "platform.") {
				continue
			}
			for _, delivery := range event.Deliveries {
				if !delivery.Terminal {
					return false, nil
				}
				if delivery.Status != "delivered" {
					return false, fmt.Errorf("business delivery failed: %+v", delivery)
				}
			}
		}
		return true, err
	}); err != nil {
		t.Fatal(err)
	}
	var paused map[string]any
	if err := s.process.rpc.call(ctx, "run.pause", map[string]any{"run_id": s.runID, "idempotency_key": "joined-final-pause"}, &paused); err != nil {
		t.Fatal(err)
	}
	waitForFullLifecycleRunStatus(t, s.process.rpc, s.runID, "paused")
	if s.upgraded {
		s.assertUpgradeRetainedEvents(retainedEvents, feed)
	}
	result := s.semanticResult(retry, dead)
	mu.Lock()
	want := 3
	if arm == "kill" {
		want++
	}
	if counts["memory"] != want {
		t.Errorf("provider requests=%d, want %d including only exact interrupted reissue", counts["memory"], want)
	}
	if forkRun != "" && counts["standing-fork"] != 2 {
		t.Errorf("fork provider requests=%d, want only the blocker and the waiting message", counts["standing-fork"])
	}
	mu.Unlock()
	if err := s.process.stopAndWait(goldenShutdownGrace); err != nil {
		t.Fatalf("final process join: %v\n%s", err, s.process.output.String())
	}
	return result
}

func (s *joinedRetainedScenario) forkStandingIngress() string {
	s.t.Helper()
	bundle := goldenServedBundleHash(s.t, s.process.rpc, "live")
	source := waitForFullLifecycleStandingRun(s.t, s.process.rpc, bundle, "", "standing-fork")
	var result struct {
		RunID  string `json:"fork_run_id"`
		Source string `json:"source_run_id"`
	}
	if err := s.process.rpc.call(s.ctx, "run.fork", map[string]any{
		"source_run_id": source.RunID, "bundle_hash": bundle, "idempotency_key": "joined-standing-fork",
	}, &result); err != nil || result.RunID == "" || result.RunID == source.RunID || result.Source != source.RunID {
		s.t.Fatalf("fork standing ingress: %+v err=%v\n%s", result, err, s.process.output.String())
	}
	s.requireStandingForkStatus(result.RunID, "live")
	return result.RunID
}

func (s *joinedRetainedScenario) requireStandingForkStatus(runID, status string) {
	s.t.Helper()
	run := waitForFullLifecycleRunStatus(s.t, s.process.rpc, runID, status)
	if run.RunID != runID || run.FlowPath != "standing-fork" {
		s.t.Fatalf("run %s lost its exact standing flow: %+v", runID, run)
	}
}

func (s *joinedRetainedScenario) publishForkMessage(runID, key string) string {
	s.t.Helper()
	body := fmt.Sprintf(`{"delivery_id":%q,"note":%q}`, key, key)
	route := "/webhooks/" + filepath.Base(s.spec.Source) + ".standing-fork/simple"
	req, err := http.NewRequestWithContext(s.ctx, http.MethodPost, s.process.apiBase+route, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	mac := hmac.New(sha256.New, []byte(joinedForkSigningSecret))
	_, _ = mac.Write([]byte(body))
	req.Header.Set("X-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	req.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusAccepted {
		raw, readErr := io.ReadAll(io.LimitReader(response.Body, 512))
		s.t.Fatalf("fork message %s: status=%d body=%q read=%v", key, response.StatusCode, raw, readErr)
	}
	var result struct {
		RunID    string   `json:"run_id"`
		FlowPath string   `json:"flow_path"`
		IDs      []string `json:"event_ids"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil || result.RunID != runID || result.FlowPath != "standing-fork" || len(result.IDs) != 1 || result.IDs[0] == "" {
		s.t.Fatalf("fork message %s: status=%d receipt=%+v err=%v", key, response.StatusCode, result, err)
	}
	return result.IDs[0]
}

func (s *joinedRetainedScenario) forkDelivery(runID, eventID, status string) goldenEventDelivery {
	s.t.Helper()
	var event goldenEvent
	if err := s.process.rpc.call(s.ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil ||
		event.RunID != runID || event.EventID != eventID || len(event.Deliveries) != 1 || len(event.DeadLetters) != 0 {
		s.t.Fatalf("fork message %s ownership: %+v, %v", eventID, event, err)
	}
	delivery := event.Deliveries[0]
	if delivery.DeliveryID == "" || delivery.SubscriberType != "agent" || delivery.SubscriberID != "fork-worker" ||
		delivery.Status != status || delivery.RetryCount != 0 || delivery.Terminal != (status == "delivered") {
		s.t.Fatalf("fork message %s want %s: %+v", eventID, status, delivery)
	}
	return delivery
}

func (s *joinedRetainedScenario) requireForkAnswer(runID, eventID, deliveryID string) string {
	s.t.Helper()
	if got := s.forkDelivery(runID, eventID, "delivered"); got.DeliveryID != deliveryID {
		s.t.Fatalf("fork message delivery was replaced: before=%s after=%s", deliveryID, got.DeliveryID)
	}
	events, err := listGoldenEvents(s.ctx, s.process.rpc, runID)
	if err != nil {
		s.t.Fatal(err)
	}
	answer := goldenSingleNamedEvent(s.t, events, "standing-fork/fork.answered")
	if answer.EventID == "" || answer.RunID != runID || answer.SourceEventID != eventID || answer.Payload["key"] != "waiting" {
		s.t.Fatalf("fork reply lost its exact waiting input: %+v", answer)
	}
	return answer.EventID
}

func (s *joinedRetainedScenario) start() {
	s.process = startReleaseServe(s.t, s.spec)
	if err := s.process.waitReady(s.ctx); err != nil {
		s.t.Fatalf("joined scenario readiness: %v\n%s", err, s.process.output.String())
	}
}

func (s *joinedRetainedScenario) assertPausedBundle(want string) {
	s.t.Helper()
	var result struct {
		Run struct {
			RunID      string `json:"run_id"`
			Status     string `json:"status"`
			BundleHash string `json:"bundle_hash"`
		} `json:"run"`
	}
	if err := s.process.rpc.call(s.ctx, "run.get", map[string]any{"run_id": s.runID}, &result); err != nil {
		s.t.Fatal(err)
	}
	if result.Run.RunID != s.runID || result.Run.Status != "paused" || result.Run.BundleHash != want {
		s.t.Fatalf("run before Continue = %+v, want the same paused run %s on served bundle %s", result.Run, s.runID, want)
	}
}

func (s *joinedRetainedScenario) assertUpgradeRetainedEvents(before []goldenEvent, parked numericFeedReadback) {
	s.t.Helper()
	feed, err := readNumericFeed(s.ctx, s.process.rpc, s.runID)
	if err != nil || feed.Key != parked.Key || feed.BundleHash != parked.BundleHash || feed.Status != "closed" ||
		feed.Cardinality != parked.Cardinality || feed.Cursor != parked.Cardinality || feed.Owed != 0 {
		s.t.Fatalf("upgraded run did not close the original feed: parked=%+v final=%+v err=%v", parked, feed, err)
	}
	events, err := listGoldenEvents(s.ctx, s.process.rpc, s.runID)
	if err != nil {
		s.t.Fatal(err)
	}
	byID := make(map[string]goldenEvent, len(events))
	items := make(map[string]bool, parked.Cardinality)
	for _, event := range events {
		byID[event.EventID] = event
		if event.EventName == "item.registered" {
			item, _ := event.Payload["item_id"].(string)
			if item == "" || items[item] || len(event.Deliveries) != 1 ||
				event.Deliveries[0].Status != "delivered" || !event.Deliveries[0].Terminal {
				s.t.Fatalf("feed row was not delivered exactly once after upgrade: %+v", event)
			}
			items[item] = true
		}
	}
	if len(items) != parked.Cardinality {
		s.t.Fatalf("upgraded run has %d delivered feed items, want %d", len(items), parked.Cardinality)
	}
	for _, prior := range before {
		if strings.HasPrefix(prior.EventName, "platform.") {
			continue
		}
		current, found := byID[prior.EventID]
		if !found || prior.EventName != current.EventName || prior.SourceEventID != current.SourceEventID ||
			prior.EntityID != current.EntityID || !reflect.DeepEqual(prior.Payload, current.Payload) {
			s.t.Fatalf("pre-stop event changed: before=%+v after=%+v", prior, current)
		}
		for _, delivery := range prior.Deliveries {
			if !delivery.Terminal {
				continue
			}
			matches := 0
			for _, after := range current.Deliveries {
				if after == delivery {
					matches++
				}
			}
			if matches != 1 {
				s.t.Fatalf("pre-stop terminal delivery changed/repeated for %s: before=%+v after=%+v", prior.EventID, delivery, current.Deliveries)
			}
		}
	}
}

func (s *joinedRetainedScenario) publish(name, key, identity string) string {
	s.t.Helper()
	var result struct {
		EventID string `json:"event_id"`
	}
	params := map[string]any{"event_name": name, "run_id": s.runID, "payload": map[string]any{"key": key}, "idempotency_key": identity}
	if name == "work.requested" {
		note := "Recall the marker from the previous conversation."
		if identity == "memory-first" {
			note = "Remember cedar-731."
		}
		params["payload"] = map[string]any{"key": key, "note": note}
	} else if name == "control.join" {
		params["payload"] = map[string]any{"key": key, "members": []string{"a", "b"}}
	} else if name == "control.arrived" {
		params["payload"] = map[string]any{"key": "join", "member": key, "value": key + "-reply"}
	}
	if s.seedID != "" {
		params["source_event_id"] = s.seedID
	}
	if err := s.process.rpc.call(s.ctx, "event.publish", params, &result); err != nil || result.EventID == "" {
		s.t.Fatalf("publish %s: %v\n%s", name, err, s.process.output.String())
	}
	s.events[result.EventID] = identity
	return result.EventID
}

func (s *joinedRetainedScenario) memoryTurns() []goldenTurn {
	s.t.Helper()
	var all []goldenTurn
	cursor := ""
	seen := map[string]bool{}
	for {
		var page struct {
			Turns      []goldenTurn `json:"turns"`
			NextCursor string       `json:"next_cursor"`
		}
		params := map[string]any{"session_id": s.session.SessionID, "limit": 1}
		if cursor != "" {
			params["cursor"] = cursor
		}
		if err := s.process.rpc.call(s.ctx, "conversation.list_turns", params, &page); err != nil {
			s.t.Fatal(err)
		}
		all = append(all, page.Turns...)
		if page.NextCursor == "" {
			break
		}
		if seen[page.NextCursor] {
			s.t.Fatal("memory turn pagination repeated its cursor")
		}
		seen[page.NextCursor], cursor = true, page.NextCursor
	}
	sort.Slice(all, func(i, j int) bool { return all[i].Ordinal < all[j].Ordinal })
	return all
}

func (s *joinedRetainedScenario) waitDelivery(eventID, subscriber, status string) {
	s.waitReceiver(eventID, subscriber, "agent", status)
}

func (s *joinedRetainedScenario) waitReceiver(eventID, subscriber, kind, status string) goldenEventDelivery {
	s.t.Helper()
	var last goldenEvent
	var matched goldenEventDelivery
	if err := pollReleaseCondition(s.ctx, 10*time.Millisecond, func() (bool, error) {
		var event goldenEvent
		if err := s.process.rpc.call(s.ctx, "event.get", map[string]any{"event_id": eventID}, &event); err != nil {
			return false, err
		}
		last = event
		for _, delivery := range event.Deliveries {
			if delivery.SubscriberID == subscriber && delivery.SubscriberType == kind {
				if delivery.Terminal && delivery.Status != status {
					return false, fmt.Errorf("unexpected terminal delivery: %+v", delivery)
				}
				matched = delivery
				return delivery.Status == status, nil
			}
		}
		return false, nil
	}); err != nil {
		s.t.Fatalf("delivery %s/%s/%s: %v; last=%+v\n%s", eventID, subscriber, status, err, last, s.process.output.String())
	}
	return matched
}

type joinedActivationReadback struct {
	TimerHandle             struct{ Join json.RawMessage } `json:"timer_handle"`
	Members                 []string                       `json:"members"`
	MemberCount             *int                           `json:"member_count"`
	Outputs                 map[string]struct{ Hash, Value string }
	Status                  string
	ArmedAt                 time.Time       `json:"armed_at"`
	DeadlineAt              time.Time       `json:"deadline_at"`
	CloseReason             string          `json:"close_reason"`
	OutcomeFired            bool            `json:"outcome_fired"`
	Bucket, Key, EntryEvent string          `json:"-"`
	Raw                     json.RawMessage `json:"-"`
}

func (s *joinedRetainedScenario) readRetainedJoin(entityID string) (string, joinedActivationReadback) {
	s.t.Helper()
	var entity struct {
		Entity struct {
			RunID        string  `json:"run_id"`
			EntityID     string  `json:"entity_id"`
			CurrentState *string `json:"current_state"`
		}
		Accumulated map[string]json.RawMessage
	}
	if err := s.process.rpc.call(s.ctx, "entity.get", map[string]any{"run_id": s.runID, "entity_id": entityID}, &entity); err != nil ||
		entity.Entity.RunID != s.runID || entityID == "" || entity.Entity.EntityID != entityID || entity.Entity.CurrentState == nil {
		s.t.Fatalf("join entity %s: %+v err=%v", entityID, entity.Entity, err)
	}
	var result joinedActivationReadback
	for bucket, raw := range entity.Accumulated {
		if !strings.HasPrefix(bucket, "handler_joins:") {
			continue
		}
		var node struct {
			Joins map[string]json.RawMessage `json:"handler_joins"`
		}
		if err := json.Unmarshal(raw, &node); err != nil || node.Joins == nil {
			s.t.Fatalf("join bucket %q: %s err=%v", bucket, raw, err)
		}
		for key, activation := range node.Joins {
			if result.Raw != nil || key == "" {
				s.t.Fatalf("want one identified activation at %s: %v", entityID, entity.Accumulated)
			}
			if err := json.Unmarshal(activation, &result); err != nil {
				s.t.Fatalf("join activation: %s err=%v", activation, err)
			}
			result.Bucket, result.Key, result.Raw = bucket, key, activation
		}
	}
	var ref struct {
		StageEntry struct {
			RunID    string `json:"run_id"`
			EntityID string `json:"entity_id"`
			EventID  string `json:"event_id"`
		} `json:"stage_entry"`
	}
	if err := json.Unmarshal(result.TimerHandle.Join, &ref); err != nil || ref.StageEntry.RunID != s.runID || ref.StageEntry.EntityID != entityID ||
		ref.StageEntry.EventID == "" || result.MemberCount != nil || result.Outputs == nil {
		s.t.Fatalf("join reference or activation missing: %s err=%v", result.Raw, err)
	}
	for member, output := range result.Outputs {
		if output.Hash == "" || !slices.Contains(result.Members, member) {
			s.t.Fatalf("join output has no identified member or hash: %s", result.Raw)
		}
	}
	result.EntryEvent = ref.StageEntry.EventID
	return *entity.Entity.CurrentState, result
}

func (s *joinedRetainedScenario) requireRetainedJoinComplete(entityID, subscriber string, before joinedActivationReadback) {
	s.t.Helper()
	if err := pollReleaseCondition(s.ctx, 10*time.Millisecond, func() (bool, error) {
		stage, after := s.readRetainedJoin(entityID)
		if after.Bucket != before.Bucket || after.Key != before.Key || !bytes.Equal(after.TimerHandle.Join, before.TimerHandle.Join) || !after.DeadlineAt.Equal(before.DeadlineAt) {
			return false, fmt.Errorf("original join replaced: before=%s after=%s", before.Raw, after.Raw)
		}
		if !after.OutcomeFired {
			return false, nil
		}
		if stage != "done" || after.Status != "closed" || after.CloseReason != "complete" || !reflect.DeepEqual(after.Members, before.Members) ||
			len(after.Outputs) != 2 || after.Outputs["a"] != before.Outputs["a"] || after.Outputs["b"].Value != "b-reply" {
			return false, fmt.Errorf("want one completed two-member join: stage=%s join=%s", stage, after.Raw)
		}
		return true, nil
	}); err != nil {
		s.t.Fatal(err)
	}
	events, err := listGoldenEvents(s.ctx, s.process.rpc, s.runID)
	if err != nil {
		s.t.Fatal(err)
	}
	completion := goldenSingleNamedEvent(s.t, events, "platform.join_complete")
	if got := s.waitReceiver(completion.EventID, subscriber, "node", "delivered"); got.Target.EntityID != entityID || got.RetryCount != 0 {
		s.t.Fatalf("join completion did not settle once on the same entity: %+v", got)
	}
}

func (s *joinedRetainedScenario) memorySession(turns int) goldenConversation {
	s.t.Helper()
	var result goldenConversation
	if err := pollReleaseCondition(s.ctx, 10*time.Millisecond, func() (bool, error) {
		for _, session := range listGoldenConversations(s.t, s.ctx, s.process.rpc, s.runID) {
			if session.AgentID == "worker" && session.TurnCount == turns {
				result = session
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		s.t.Fatalf("memory session with %d turns: %v", turns, err)
	}
	return result
}

func (s *joinedRetainedScenario) checkpoint(retry, dead, held string) []string {
	s.t.Helper()
	card := waitForFullLifecycleCard(s.t, s.process.rpc, s.runID, "continuity")
	if card.CardID != s.card.CardID || card.CardContentHash != s.card.CardContentHash || card.Status != "pending" {
		s.t.Fatal("pending card identity/content changed before cut")
	}
	s.memorySession(1)
	var event goldenEvent
	if err := s.process.rpc.call(s.ctx, "event.get", map[string]any{"event_id": held}, &event); err != nil {
		s.t.Fatal(err)
	}
	live := false
	for _, d := range event.Deliveries {
		live = live || d.SubscriberID == "worker" && !d.Terminal && d.Status == "in_progress"
	}
	if !live {
		s.t.Fatalf("held provider delivery is not in flight while paused: %+v", event)
	}
	return s.stableCheckpoint(retry, dead)
}

func (s *joinedRetainedScenario) stableCheckpoint(retry, dead string) []string {
	s.t.Helper()
	var rows []string
	header := readPublicClockRun(s.t, s.process, s.runID)
	if header.Status != "paused" || len(header.ClockSchedules) != 1 || header.ClockSchedules[0]["status"] != "active" {
		s.t.Fatalf("paused run/armed recurring clock missing: %+v", header)
	}
	rows = append(rows, joinedJSON(header))
	card := waitForFullLifecycleCard(s.t, s.process.rpc, s.runID, "continuity")
	rows = append(rows, joinedJSON(card))
	turns := s.memoryTurns()
	if len(turns) == 0 || turns[0] != s.firstTurn {
		s.t.Fatalf("paused read lost the exact initial memory turn: %+v", turns)
	}
	rows = append(rows, joinedJSON(turns[0]))
	stages := map[string]bool{}
	for _, entity := range listGoldenEntities(s.t, s.ctx, s.process.rpc, s.runID) {
		if strings.HasPrefix(entity.FlowInstance, "control/") {
			var detail struct {
				Fields struct {
					Key string `json:"key"`
				} `json:"fields"`
			}
			if err := s.process.rpc.call(s.ctx, "entity.get", map[string]any{"entity_id": entity.EntityID, "run_id": s.runID}, &detail); err != nil {
				s.t.Fatal(err)
			}
			if detail.Fields.Key == "memory" {
				s.memoryFlow = entity.FlowInstance
			}
			stages[entity.CurrentState] = true
			rows = append(rows, joinedJSON(entity))
		}
	}
	if !stages["waiting"] || !stages["review"] || !stages["done"] {
		s.t.Fatalf("several stages including finished are not retained: %v", stages)
	}
	rows = append(rows, joinedJSON(s.memoryTimer()))
	for _, id := range []string{retry, dead} {
		var event goldenEvent
		if err := s.process.rpc.call(s.ctx, "event.get", map[string]any{"event_id": id}, &event); err != nil {
			s.t.Fatal(err)
		}
		for _, delivery := range event.Deliveries {
			if delivery.SubscriberType != "agent" {
				continue
			}
			if id == retry && (delivery.Status != "failed" || delivery.Terminal || !delivery.RetryScheduled) || id == dead && (delivery.Status != "dead_letter" || !delivery.Terminal || len(event.DeadLetters) == 0) {
				s.t.Fatalf("retry/dead-letter checkpoint missing: %+v", event)
			}
			rows = append(rows, joinedJSON(delivery))
		}
	}
	rows = append(rows, joinedChannelReadback(s.t, s))
	sort.Strings(rows)
	return rows
}

func (s *joinedRetainedScenario) semanticResult(retry, dead string) []string {
	s.t.Helper()
	rows := []string{joinedJSON([]any{"memory", s.memoryTranscript()}), "clock:24h:active", "run:paused", "card:continuity:approve"}
	identities := map[string]string{s.runID: "run", s.card.CardID: "card:continuity", s.session.SessionID: "memory-session"}
	entities := listGoldenEntities(s.t, s.ctx, s.process.rpc, s.runID)
	fields := map[string]any{}
	reviewEntity, reviewFlow := "", ""
	for _, entity := range entities {
		var detail struct {
			Fields json.RawMessage `json:"fields"`
		}
		if err := s.process.rpc.call(s.ctx, "entity.get", map[string]any{"entity_id": entity.EntityID, "run_id": s.runID}, &detail); err != nil {
			s.t.Fatal(err)
		}
		fieldValues := joinedDecode(s.t, detail.Fields)
		fields[entity.EntityID] = fieldValues
		label := "root"
		if object, ok := fieldValues.(map[string]any); ok {
			if key, ok := object["item_id"].(string); ok {
				label = "registry:" + key
			} else if key, ok := object["key"].(string); ok {
				label = "control:" + key
				if key == "review" {
					reviewEntity, reviewFlow = entity.EntityID, entity.FlowInstance
				}
			}
		}
		identities[entity.EntityID] = "entity:" + label
		identities[entity.FlowInstance] = "path:" + label
	}
	for _, entity := range entities {
		rows = append(rows, joinedJSON(joinedNormalize([]any{entity.EntityType, entity.FlowInstance, entity.CurrentState, fields[entity.EntityID]}, identities)))
	}
	var card struct {
		DecisionCard struct {
			Anchor   map[string]any  `json:"anchor"`
			Snapshot json.RawMessage `json:"snapshot"`
		} `json:"decision_card"`
	}
	if err := s.process.rpc.call(s.ctx, "mailbox.get", map[string]any{"mailbox_id": s.card.CardID}, &card); err != nil {
		s.t.Fatal(err)
	}
	anchor := card.DecisionCard.Anchor
	if reviewEntity == "" || anchor["entity_id"] != reviewEntity || anchor["flow_instance"] != reviewFlow || anchor["stage"] != "review" {
		s.t.Fatalf("card is not anchored to the exact review instance: %v", anchor)
	}
	for _, field := range []string{"flow_instance_id", "stage_activation_id"} {
		id, _ := anchor[field].(string)
		if id == "" {
			s.t.Fatalf("card lost %s", field)
		}
		identities[id] = "card-anchor:" + field
	}
	identities[s.card.CardContentHash] = "frozen-card-content"
	rows = append(rows, joinedJSON(joinedNormalize(joinedDecode(s.t, card.DecisionCard.Snapshot), identities)))
	events, err := listGoldenEvents(s.ctx, s.process.rpc, s.runID)
	if err != nil {
		s.t.Fatal(err)
	}
	for _, event := range events {
		label := s.events[event.EventID]
		if label == "" {
			label = event.EventName + ":" + identities[event.EntityID]
			if item, ok := event.Payload["item_id"].(string); ok {
				label += ":" + item
			}
		}
		identities[event.EventID] = "event:" + label
	}
	for _, event := range events {
		if strings.HasPrefix(event.EventName, "platform.") {
			continue
		}
		if event.SourceEventID != "" && identities[event.SourceEventID] == "" {
			s.t.Fatalf("event has an unobserved causal predecessor: %+v", event)
		}
		var exact struct {
			Payload                  json.RawMessage `json:"payload"`
			OperatorReferenceEventID string          `json:"operator_reference_event_id"`
		}
		if err := s.process.rpc.call(s.ctx, "event.get", map[string]any{"event_id": event.EventID}, &exact); err != nil {
			s.t.Fatal(err)
		}
		if exact.OperatorReferenceEventID != "" && identities[exact.OperatorReferenceEventID] == "" {
			s.t.Fatalf("event has an unobserved operator reference: %s", event.EventID)
		}
		payload := joinedNormalize(joinedDecode(s.t, exact.Payload), identities)
		rows = append(rows, joinedJSON([]any{"event", identities[event.EventID], event.EventName, payload, identities[event.SourceEventID], identities[exact.OperatorReferenceEventID], event.NoDelivery}))
		for _, delivery := range event.Deliveries {
			reason := ""
			if event.EventID == retry && (delivery.Status != "failed" || !delivery.RetryScheduled) || event.EventID == dead && delivery.Status != "dead_letter" {
				s.t.Fatalf("retained failure changed at comparison: %+v", event)
			}
			if event.EventID == retry || event.EventID == dead {
				reason = delivery.ReasonCode
			}
			rows = append(rows, joinedJSON(joinedNormalize([]any{identities[event.EventID], event.EventName, payload, identities[event.SourceEventID], delivery.SubscriberType, delivery.SubscriberID, delivery.Target.FlowInstance, delivery.Status, delivery.Terminal, reason}, identities)))
		}
	}
	header := readPublicClockRun(s.t, s.process, s.runID)
	if header.Status != "paused" || len(header.ClockSchedules) != 1 || header.ClockSchedules[0]["every"] != "24h0m0s" || header.ClockSchedules[0]["status"] != "active" {
		s.t.Fatalf("final recurring-clock/run state changed: %+v", header)
	}
	timer := s.memoryTimer()
	due := timer.NextWakeAt.UTC().Format(time.RFC3339Nano)
	identities[due] = "memory-workflow-original-due"
	rows = append(rows, joinedJSON(joinedNormalize([]any{"workflow_timer", timer.FlowInstance, timer.Stage, timer.Work.Timers, timer.Work.DueTimers, due}, identities)))
	_, sends := s.telegram.Counts()
	acknowledgements := 0
	for i := 0; i < sends; i++ {
		if s.telegram.Delivery(i)["text"] == "Swarm operator successfully connected" {
			acknowledgements++
		}
	}
	if acknowledgements != 1 {
		s.t.Fatalf("registered channel acknowledgement sends=%d, want 1 without restart resend", acknowledgements)
	}
	rows = append(rows, fmt.Sprintf("channel:telegram:420079:registered:ack=1:other_sends=%d", sends-acknowledgements))
	sort.Strings(rows)
	return rows
}

type joinedMemoryTimer struct {
	FlowInstance string `json:"flow_instance"`
	Stage        string `json:"stage"`
	Work         struct {
		Timers    int `json:"timers"`
		DueTimers int `json:"due_timers"`
	} `json:"work"`
	NextWakeAt *time.Time `json:"next_wake_at"`
}

func (s *joinedRetainedScenario) memoryTimer() joinedMemoryTimer {
	s.t.Helper()
	var diagnosis struct {
		Instances []joinedMemoryTimer `json:"instances"`
	}
	if err := s.process.rpc.call(s.ctx, "run.diagnose", map[string]any{"run_id": s.runID}, &diagnosis); err != nil {
		s.t.Fatal(err)
	}
	for _, timer := range diagnosis.Instances {
		if s.memoryFlow == "" || timer.FlowInstance != s.memoryFlow {
			continue
		}
		if timer.Stage != "waiting" || timer.Work.Timers != 1 || timer.Work.DueTimers != 0 || timer.NextWakeAt == nil || !timer.NextWakeAt.After(time.Now()) {
			s.t.Fatalf("memory-instance workflow timer changed: %+v", timer)
		}
		if s.timerDue.IsZero() {
			s.timerDue = *timer.NextWakeAt
		}
		if !s.timerDue.Equal(*timer.NextWakeAt) {
			s.t.Fatalf("memory workflow due changed: before=%s after=%s", s.timerDue, *timer.NextWakeAt)
		}
		return timer
	}
	s.t.Fatal("armed memory-instance workflow-timer witness unavailable while paused")
	return joinedMemoryTimer{}
}

func (s *joinedRetainedScenario) memoryTranscript() []any {
	s.t.Helper()
	var transcript []any
	var recorded [][]any
	for _, request := range s.model.Requests() {
		body := joinedDecode(s.t, request.Body).(map[string]any)
		if body["model"] == "memory" {
			recorded = append(recorded, body["messages"].([]any))
		}
	}
	turns := s.memoryTurns()
	if len(recorded) != len(turns) {
		s.t.Fatalf("recorded memory requests=%d, turns=%d", len(recorded), len(turns))
	}
	history := []any{map[string]any{"role": "system", "content": joinedMemoryPrompt}}
	for i, turn := range turns {
		if !turn.ParseOK {
			continue
		} // The caller separately asserts the exact kill-only failed attempt.
		if s.upgraded && i == 2 {
			// Requests 0 and 1 belong to the stopped server, including its drained turn.
			history[0] = map[string]any{"role": "system", "content": joinedUpgradedMemoryPrompt}
		}
		var detail struct {
			Turn struct {
				TurnID  string `json:"turn_id"`
				Ordinal int    `json:"ordinal"`
				Output  string `json:"assistant_visible_output"`
			} `json:"turn"`
			Rendering struct {
				Status string          `json:"status"`
				Source string          `json:"source"`
				Input  json.RawMessage `json:"input"`
			} `json:"provider_rendering"`
		}
		if err := s.process.rpc.call(s.ctx, "conversation.get_turn", map[string]any{"session_id": s.session.SessionID, "turn_id": turn.TurnID}, &detail); err != nil {
			s.t.Fatal(err)
		}
		if detail.Turn.TurnID != turn.TurnID || detail.Turn.Ordinal != turn.Ordinal || detail.Turn.Output != "Remembered cedar-731." || detail.Rendering.Status != "recorded" || detail.Rendering.Source != "recorded_provider_request" {
			s.t.Fatalf("public logical transcript missing/changed: %s", joinedJSON(detail))
		}
		note := "Recall the marker from the previous conversation."
		if len(transcript) == 0 {
			note = "Remember cedar-731."
		}
		input := map[string]any{"key": "memory", "note": note}
		history = append(history, map[string]any{"role": "user", "content": joinedJSON(input)})
		publicStart := len(history) - 1
		if len(transcript) > 0 {
			publicStart-- // The public suffix includes the preceding accepted tool result.
		}
		if !reflect.DeepEqual(recorded[i], history) || !reflect.DeepEqual(joinedDecode(s.t, detail.Rendering.Input), history[publicStart:]) {
			s.t.Fatalf("recorded/public memory transcript changed: wire=%s public=%s want=%s", joinedJSON(recorded[i]), detail.Rendering.Input, joinedJSON(history))
		}
		callID := fmt.Sprintf("memory-reply-%d", len(transcript)+1)
		arguments := joinedJSON(map[string]any{"key": "memory", "text": detail.Turn.Output})
		history = append(history, map[string]any{"role": "assistant", "content": detail.Turn.Output, "tool_calls": []any{map[string]any{"id": callID, "type": "function", "function": map[string]any{"name": "emit_memory_replied", "arguments": arguments}}}},
			map[string]any{"role": "tool", "tool_call_id": callID, "content": "ok"})
		transcript = append(transcript, []any{len(transcript) + 1, s.events[turn.TriggerEventID], "user", input, "assistant", detail.Turn.Output})
	}
	if len(transcript) != 3 {
		s.t.Fatalf("logical transcript length=%d, want 3", len(transcript))
	}
	return transcript
}

func joinedDecode(t *testing.T, raw json.RawMessage) any {
	t.Helper()
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("canonical public JSON: %v", err)
	}
	return value
}

func joinedNormalize(value any, identities map[string]string) any {
	switch v := value.(type) {
	case string:
		if identity, found := identities[v]; found {
			return identity
		}
	case []any:
		for i := range v {
			v[i] = joinedNormalize(v[i], identities)
		}
	case map[string]any:
		for key, field := range v {
			v[key] = joinedNormalize(field, identities)
		}
	}
	return value
}

func joinedJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return string(encoded)
}
