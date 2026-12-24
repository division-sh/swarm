package serveapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
)

func TestSelectedForkPreactivationFailureEndsOperationBothStores(t *testing.T) {
	for _, backend := range []servedparity.Backend{servedparity.BackendDefaultSQLite, servedparity.BackendExplicitPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			for _, successor := range []bool{false, true} {
				t.Run(fmt.Sprintf("successor_%t", successor), func(t *testing.T) {
					proveSelectedForkPreactivationFailure(t, backend, successor, false)
				})
			}
			t.Run("claim_refused", func(t *testing.T) { proveSelectedForkPreactivationFailure(t, backend, false, true) })
		})
	}
}

func proveSelectedForkPreactivationFailure(t *testing.T, backend servedparity.Backend, successor, claimRefused bool) {
	t.Helper()
	prior := buildSelectedAPICapabilities
	type seat struct {
		store any
		keys  apiv1.RunForkOperationReader
	}
	var ready atomic.Pointer[seat]
	attempts := make(chan forkFailureAttempt, 2)
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		caps, err := prior(owner, req)
		if err == nil {
			native := &seat{owner.RuntimeDeps().EventStore, caps.RunForkOperations}
			ready.Store(native)
			caps.RunFork = forkFailureProbe{RunForkExecutor: caps.RunFork, attempts: attempts, store: native.store, keys: native.keys}
		}
		return caps, err
	}
	t.Cleanup(func() { buildSelectedAPICapabilities = prior })
	h, hash := startChannelAnchorPublicJourney(t, backend, "source-lifecycle-token", false, 0, nil)
	native := ready.Load()
	observation := openChannelFixtureObservation(t, string(h.backend), h.storeDSN)
	waitNativeInboxCommand(t, h.provider, "chat", "1001", "")
	seed := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
		"event_name": "work.requested", "bundle_hash": hash, "payload": map[string]any{"seed": true}, "idempotency_key": "fork-failure-seed",
	})
	card := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindStageGate, "chat/reviews")
	waitObservedChannelReceipt(t, observation, card)
	waitObservedChannelSendsSettled(t, observation)
	frontier := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
		"event_name": "work.requested", "run_id": seed.RunID, "source_event_id": seed.EventID,
		"payload": map[string]any{"seed": true}, "idempotency_key": "fork-failure-frontier",
	})
	failedArgs := []string{"run", "fork", seed.RunID, "--at-event", frontier.EventID, "--idempotency-key", "faulted-fork"}
	var stderr string
	var exit int
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	err := storetest.WithForkPublicationFailure(ctx, native.store, claimRefused, func() {
		_, stderr, exit = runServedCLICommand(t, h.endpoint, failedArgs)
	})
	if err != nil {
		t.Fatal(err)
	}
	var failed forkFailureAttempt
	select {
	case failed = <-attempts:
	default:
		t.Fatalf("fork never reached the execution owner: exit=%d, %q", exit, stderr)
	}
	witness := "test selected fork write refused"
	if backend == servedparity.BackendExplicitPostgres && !claimRefused {
		witness = "could not serialize access due to concurrent update"
	}
	if failed.err == nil || !strings.Contains(failed.err.Error(), witness) {
		t.Fatalf("fork did not reach the native fault %q: %v", witness, failed.err)
	}
	record, found, err := native.keys.LoadForkOperationByID(t.Context(), failed.id)
	if err != nil || !found || record.Status != runfork.ForkOperationFailed || record.Failure == nil {
		t.Fatalf("failed fork answered without its durable end: %+v, found=%v err=%v, reply=%q (exit %d)", record, found, err, stderr, exit)
	}
	reason, _ := record.Failure.PreactivationReason()
	if backend == servedparity.BackendExplicitPostgres && !claimRefused && !strings.Contains(reason, "another write got in first") {
		t.Fatalf("durable explanation lost the write clash: %q", reason)
	}
	if strings.Contains(reason, "earlier work was still stopping") {
		t.Fatalf("retirement obscured the confirmed fault: %q", reason)
	}
	want := certainForkEndText(reason, seed.RunID)
	if exit != 3 || reason == "" || !strings.HasPrefix(stderr, want) || strings.Contains(stderr, witness) {
		t.Fatalf("failed fork exit=%d, stderr=%q, want prefix %q", exit, stderr, want)
	}
	if _, got, code := runServedCLICommand(t, h.endpoint, failedArgs); code != exit || got != stderr {
		t.Fatalf("same key gave another answer: exit=%d, %q", code, got)
	}
	reply := requireServedJSONRPCError(t, h.rpcEndpoint(), "run.fork", map[string]any{
		"source_run_id": seed.RunID, "fork_event_id": frontier.EventID, "idempotency_key": "faulted-fork",
	})
	if endedForkNotice(t, reply) != strings.TrimSpace(stderr) {
		t.Fatal("same key changed the confirmed answer")
	}
	requireServedRunStatus(t, h.rpcEndpoint(), record.ForkRunID, "cancelled")
	readExecutor := func(child string) storetest.SelectedExecutionStorage {
		execution, err := storetest.ReadSelectedExecutionStorage(t.Context(), native.store, child)
		if err != nil || execution.State != "closed" || !execution.LeaseAbsent || execution.ExecutionID == "" || execution.TerminalAt == "" || execution.Occurrences != 1 {
			t.Fatalf("fork's issued executor was not closed exactly once: %+v, %v", execution, err)
		}
		return execution
	}
	priorExecutor := readExecutor(record.ForkRunID)
	if failed.beforeReplyErr != nil || failed.beforeReply != priorExecutor {
		t.Fatalf("executor was not closed and lease-free before the reply: %+v, %v", failed.beforeReply, failed.beforeReplyErr)
	}
	if _, got, code := runServedCLICommand(t, h.endpoint, []string{"control", "continue", seed.RunID}); code != 0 {
		t.Fatalf("original did not continue: exit=%d, %q", code, got)
	}
	checkMessage := func(run, eventID string) []storetest.CausalDeliveryStatusCount {
		t.Helper()
		deadline := time.Now().Add(servedProofPollDeadline)
		for {
			rows, err := storetest.ReadCausalDeliveryStatusCounts(t.Context(), native.store, run, eventID)
			if err != nil || time.Now().After(deadline) {
				t.Fatalf("input %s failed to settle on %s: %+v, err=%v", eventID, run, rows, err)
			}
			var done []storetest.CausalDeliveryStatusCount
			for _, row := range rows {
				if row.Status == "dead_letter" {
					t.Fatalf("input on %s was dead-lettered: %+v", run, rows)
				}
				if row.Class == "node" && row.Status == "delivered" {
					if row.Count != 1 {
						t.Fatalf("input on %s reached the same node twice: %+v", run, rows)
					}
					done = append(done, row)
				}
			}
			if len(done) != 0 {
				return done
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	input := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
		"event_name": "observer.requested", "run_id": seed.RunID, "source_event_id": seed.EventID,
		"payload": map[string]any{"seed": true}, "idempotency_key": "fork-failure-original-input",
	})
	handled := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindHumanTask, "chat/observers")
	priorDelivery := checkMessage(seed.RunID, input.EventID)
	live := seed.RunID
	var fresh forkFailureAttempt
	var continuedEvent string
	var originalTask registeredChannelCard
	if successor {
		out, got, code := runServedCLICommand(t, h.endpoint, []string{"run", "fork", seed.RunID, "--at-event", frontier.EventID, "--idempotency-key", "fresh-fork", "--json"})
		select {
		case fresh = <-attempts:
		default:
			t.Fatalf("fresh fork never reached execution: exit=%d, %q", code, got)
		}
		op := fresh.operation
		if fresh.beforeReplyErr != nil || op.Request.OperationID != fresh.id || op.Request.IdempotencyKey != "fresh-fork" ||
			op.Request.SourceRunID != seed.RunID || op.Request.ForkEventID != frontier.EventID || op.ForkRunID == "" ||
			op.ForkRunID == seed.RunID || op.ForkRunID == record.ForkRunID || readExecutor(op.ForkRunID) != fresh.beforeReply {
			t.Fatalf("fresh fork lacks exact pre-reply operation/executor: op=%+v executor=%+v err=%v reply=%q", op, fresh.beforeReply, fresh.beforeReplyErr, got)
		}
		requireServedRunStatus(t, h.rpcEndpoint(), seed.RunID, "paused")
		switch op.Status {
		case runfork.ForkOperationActivated:
			var fork apiv1.RunForkExecutionResult
			if code != 0 || json.Unmarshal([]byte(out), &fork) != nil || fresh.err != nil || op.Failure != nil || op.Result == nil ||
				op.Result.ForkRunID != op.ForkRunID || op.Result.ForkRunStatus != "live" || op.Result.SourceRunStatus != "paused" ||
				fork.ForkRunID != op.ForkRunID || fork.SourceRunID != seed.RunID || fork.ForkEventID != frontier.EventID ||
				fork.ForkRunStatus != "live" || fork.SourceRunStatus != "paused" || fresh.beforeReply.RunStatus != "live" {
				t.Fatalf("fresh activation disagrees with durable outcome: exit=%d, stdout=%q, stderr=%q, op=%+v", code, out, got, op)
			}
			live = op.ForkRunID
		case runfork.ForkOperationFailed:
			var publication *failures.RunForkPublicationConflict
			var sqlState interface{ SQLState() string }
			if backend != servedparity.BackendExplicitPostgres || code != 3 || out != "" || op.Failure == nil || op.Result != nil ||
				fresh.beforeReply.RunStatus != "cancelled" || !errors.As(fresh.err, &publication) ||
				!strings.Contains(publication.Error(), "lock author activity order:") || !errors.As(publication, &sqlState) || sqlState.SQLState() != "40001" {
				t.Fatalf("fresh fork is not a certain publication-clash end: exit=%d op=%+v native=%v reply=%q", code, op, fresh.err, got)
			}
			reason, _ := op.Failure.PreactivationReason()
			if !strings.Contains(reason, "another write got in first") || !strings.HasPrefix(got, certainForkEndText(reason, seed.RunID)) {
				t.Fatalf("fresh fork did not report its stored end: %q, reason=%q", got, reason)
			}
			if _, msg, exit := runServedCLICommand(t, h.endpoint, []string{"control", "continue", seed.RunID}); exit != 0 {
				t.Fatalf("original did not continue after fresh fork ended: exit=%d, %q", exit, msg)
			}
			originalTask = readRegisteredChannelCard(t, h, handled)
			continued := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
				"event_name": "observer.requested", "run_id": live, "source_event_id": seed.EventID,
				"payload": map[string]any{"seed": true}, "idempotency_key": "fork-failure-after-continue",
			})
			continuedEvent = continued.EventID
			checkMessage(live, continuedEvent)
		default:
			t.Fatalf("fresh fork did not settle: state=%s exit=%d native=%v reply=%q", op.Status, code, fresh.err, got)
		}
	}
	for restart := range 2 {
		h.stop(t)
		listener := reserveChannelOnboardingListener(t)
		h.opts.PublicWebhookListen, h.opts.PublicWebhookListener = listener.Addr().String(), listener
		redirectExternalHosts(t, map[string]string{
			"hooks.channel-onboarding.test": "http://" + h.opts.PublicWebhookListen, "api.telegram.org": h.telegram.URL,
		})
		h.start(t)
		native = ready.Load()
		if got := readExecutor(record.ForkRunID); got != priorExecutor {
			t.Fatalf("restart %d changed failed executor: got %+v, want %+v", restart+1, got, priorExecutor)
		}
		requireServedRunStatus(t, h.rpcEndpoint(), live, "live")
		requireServedRunStatus(t, h.rpcEndpoint(), record.ForkRunID, "cancelled")
		if successor {
			op, found, err := native.keys.LoadForkOperationByID(t.Context(), fresh.id)
			if err != nil || !found || !reflect.DeepEqual(op, fresh.operation) || readExecutor(op.ForkRunID) != fresh.beforeReply {
				t.Fatalf("restart %d changed the fresh fork outcome: op=%+v err=%v", restart+1, op, err)
			}
			if continuedEvent != "" {
				checkMessage(seed.RunID, continuedEvent)
			} else {
				requireServedRunStatus(t, h.rpcEndpoint(), seed.RunID, "paused")
			}
		}
		if got := checkMessage(seed.RunID, input.EventID); !slices.Equal(got, priorDelivery) {
			t.Fatalf("restart %d changed the original delivery: %+v, want %+v", restart+1, got, priorDelivery)
		}
		if continuedEvent != "" {
			if got := readRegisteredChannelCard(t, h, handled); got.Status != "pending" || !reflect.DeepEqual(got, originalTask) {
				t.Fatalf("restart %d changed the exact original human task", restart+1)
			}
		} else if got := waitChannelPublicCard(t, h, seed.RunID, decisioncard.AnchorKindHumanTask, "chat/observers"); got != handled {
			t.Fatalf("restart %d changed the original human task", restart+1)
		}
		persisted, found, err := native.keys.LoadForkOperationByID(t.Context(), failed.id)
		if err != nil || !found || persisted.Status != runfork.ForkOperationFailed || persisted.Failure == nil ||
			*persisted.Failure != *record.Failure || persisted.ForkRunID != record.ForkRunID {
			t.Fatalf("restart %d changed failed key: %+v, found=%v err=%v", restart+1, persisted, found, err)
		}
		if _, got, code := runServedCLICommand(t, h.endpoint, failedArgs); code != exit ||
			!strings.HasPrefix(got, "The fork failed: "+reason+". It was ended and won't start again.") {
			t.Fatalf("restart %d same-key replay: exit=%d %q", restart+1, code, got)
		}
	}
	newInput := requireServedEventPublishRPCResult(t, h.rpcEndpoint(), map[string]any{
		"event_name": "observer.requested", "run_id": live,
		"payload": map[string]any{"seed": true}, "idempotency_key": "fork-failure-after-restart",
	})
	checkMessage(live, newInput.EventID)
}

func certainForkEndText(reason, original string) string {
	return fmt.Sprintf("The fork failed: %s. It was ended and won't start again.\nRun %s is now paused and answers nobody. Start it again with `swarm control continue %s`. Stored messages are then handled.", reason, original, original)
}

type forkFailureAttempt struct {
	id             string
	err            error
	operation      runfork.ForkOperationRecord
	beforeReply    storetest.SelectedExecutionStorage
	beforeReplyErr error
}

type forkFailureProbe struct {
	apiv1.RunForkExecutor
	attempts chan<- forkFailureAttempt
	store    any
	keys     apiv1.RunForkOperationReader
	observe  *atomic.Pointer[string]
}

func (p forkFailureProbe) ExecuteRunFork(ctx context.Context, req apiv1.RunForkExecutionRequest) (apiv1.RunForkExecutionResult, error) {
	result, err := p.RunForkExecutor.ExecuteRunFork(ctx, req)
	attempt := forkFailureAttempt{id: req.ForkOperation.OperationID, err: err}
	withhold := p.observe == nil && req.ForkOperation.IdempotencyKey == "fresh-fork"
	fresh := withhold
	if p.observe != nil {
		key := p.observe.Load()
		if key == nil || *key != req.ForkOperation.IdempotencyKey {
			return result, err
		}
		fresh = true
	}
	if fresh {
		key := req.ForkOperation
		op, found, readErr := p.keys.LoadForkOperation(ctx, key.Actor, key.IdempotencyKey, key.TransportHash)
		attempt.operation = op
		if readErr != nil || !found || op.ForkRunID != result.ForkRunID {
			attempt.beforeReplyErr = fmt.Errorf("fresh key readback: found=%v child=%q result=%q: %v", found, op.ForkRunID, result.ForkRunID, readErr)
		}
	}
	if attempt.beforeReplyErr == nil && (fresh || err != nil) && result.ForkRunID != "" {
		attempt.beforeReply, attempt.beforeReplyErr = storetest.ReadSelectedExecutionStorage(ctx, p.store, result.ForkRunID)
	}
	p.attempts <- attempt
	if err == nil && withhold {
		return apiv1.RunForkExecutionResult{}, errors.New("fixture withheld the activation acknowledgement")
	}
	return result, err
}
