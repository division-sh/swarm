package serveapp

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/google/uuid"
)

// Only these PostgreSQL journeys need to get past a confirmed publication
// conflict to exercise the live child. Never repeat an unanswered request.
type forkJourney struct {
	key      atomic.Pointer[string]
	attempts chan forkFailureAttempt
}

func observeForkJourney(t *testing.T, postgres bool) *forkJourney {
	if !postgres {
		return nil
	}
	j := &forkJourney{attempts: make(chan forkFailureAttempt, 2)}
	previous := buildSelectedAPICapabilities
	buildSelectedAPICapabilities = func(owner *selectedStoreOwner, req selectedAPICapabilityRequest) (selectedAPICapabilities, error) {
		caps, err := previous(owner, req)
		if err == nil && caps.RunFork != nil {
			caps.RunFork = forkFailureProbe{RunForkExecutor: caps.RunFork, attempts: j.attempts,
				store: owner.RuntimeDeps().EventStore, keys: caps.RunForkOperations, observe: &j.key}
		}
		return caps, err
	}
	t.Cleanup(func() { buildSelectedAPICapabilities = previous })
	return j
}

func (j *forkJourney) check(t *testing.T, endpoint, source, event, key string, result []byte, refusal string) bool {
	t.Helper()
	var attempt forkFailureAttempt
	select {
	case attempt = <-j.attempts:
	default:
		t.Fatal("no pre-reply fork receipt")
	}
	op, execution := attempt.operation, attempt.beforeReply
	if attempt.beforeReplyErr != nil || op.Validate() != nil || op.Request.OperationID != attempt.id ||
		op.Request.IdempotencyKey != key || op.Request.SourceRunID != source || op.Request.ForkEventID != event ||
		op.ForkRunID == source || execution.Occurrences != 1 || execution.ExecutionID == "" {
		t.Fatalf("missing exact durable fork receipt: %+v %+v %v", op, execution, attempt.beforeReplyErr)
	}
	requireServedRunStatus(t, endpoint, source, "paused")
	switch op.Status {
	case runfork.ForkOperationActivated:
		var fork apiv1.RunForkExecutionResult
		r := op.Result
		if attempt.err != nil || refusal != "" || json.Unmarshal(result, &fork) != nil ||
			execution.RunStatus != "live" || r.ForkRunStatus != "live" || r.SourceRunStatus != "paused" ||
			fork.ForkRunID != op.ForkRunID || fork.SourceRunID != source || fork.ForkEventID != event ||
			fork.ForkRunStatus != "live" || fork.SourceRunStatus != "paused" || fork.SourceFrozen ||
			fork.BundleHash != r.BundleHash || fork.ForkRevision != r.ForkPoint.Revision || fork.ForkPointKind != string(r.ForkPoint.Kind) {
			t.Fatalf("live fork disagrees with durable activation: %+v %+v", op, fork)
		}
		return true
	case runfork.ForkOperationFailed:
		var publication *failures.RunForkPublicationConflict
		var sqlState interface{ SQLState() string }
		if execution.RunStatus != "cancelled" || execution.State != "closed" || !execution.LeaseAbsent || execution.TerminalAt == "" ||
			!errors.As(attempt.err, &publication) || !strings.Contains(publication.Error(), "lock author activity order:") ||
			!errors.As(publication, &sqlState) || sqlState.SQLState() != "40001" || len(result) != 0 {
			t.Fatalf("not a confirmed publication end: %+v %v", op, attempt.err)
		}
		reason, _ := op.Failure.PreactivationReason()
		if !strings.Contains(reason, "another write got in first") || !strings.HasPrefix(refusal, certainForkEndText(reason, source)) {
			t.Fatalf("reply did not name the stored end: %q, %q", refusal, reason)
		}
		t.Logf("confirmed PostgreSQL publication conflict; child ended and key failed: %s", reason)
		return false
	default:
		t.Fatalf("fork did not settle: %s", op.Status)
		return false
	}
}

func (j *forkJourney) channel(t *testing.T, h *channelOnboardingE2EHarness, params map[string]any) servedJSONRPCEnvelope {
	t.Helper()
	if j == nil {
		return requestChannelSourceFork(t, h, params)
	}
	for n := range 2 {
		key := params["idempotency_key"].(string)
		j.key.Store(&key)
		reply := requestChannelSourceFork(t, h, params)
		j.key.Store(nil)
		var notice string
		if reply.Error != nil {
			notice = endedForkNotice(t, reply.Error)
		}
		if j.check(t, h.rpcEndpoint(), params["source_run_id"].(string), params["fork_event_id"].(string), key, reply.Result, notice) {
			return reply
		}
		if n == 0 {
			t.Log("issuing one new fork with a fresh key for the live-child journey")
			params["idempotency_key"] = uuid.NewString()
		}
	}
	t.Fatal("both forks ended; no live child for the journey")
	return servedJSONRPCEnvelope{}
}

func endedForkNotice(t *testing.T, reply *servedJSONRPCError) string {
	t.Helper()
	details, _ := reply.Data["details"].(map[string]any)
	notice, _ := details["remediation"].(string)
	failure, _ := details["failure"].(map[string]any)
	detail, _ := failure["detail"].(map[string]any)
	if reply.Code != -32603 || notice == "" || !reflect.DeepEqual(details["reasons"], []any{"selected_execution_failed"}) ||
		detail["code"] != "run_fork_failed" || failure["retryable"] != false {
		t.Fatalf("not a confirmed fork failure: %+v", reply)
	}
	return notice
}

func (j *forkJourney) cli(t *testing.T, endpoint, source, event string, args []string) (string, string, int, int) {
	t.Helper()
	if j == nil {
		out, stderr, code := runServedCLICommand(t, endpoint, args)
		return out, stderr, code, 1
	}
	index := slices.Index(args, "--idempotency-key") + 1
	if index == 0 || index >= len(args) {
		t.Fatal("fork journey lacks its own key")
	}
	for n := range 2 {
		key := args[index]
		j.key.Store(&key)
		out, stderr, code := runServedCLICommand(t, endpoint, args)
		j.key.Store(nil)
		if code != 0 && code != 3 || (code == 0) != (stderr == "") {
			t.Fatalf("unexpected fork exit %d: %s", code, stderr)
		}
		if j.check(t, endpoint, source, event, key, []byte(out), stderr) {
			return out, stderr, code, n + 1
		}
		if n == 0 {
			t.Log("issuing one new fork with a fresh key for the live-child journey")
			args[index] = uuid.NewString()
		}
	}
	t.Fatal("both forks ended; no live child for the journey")
	return "", "", 0, 0
}
