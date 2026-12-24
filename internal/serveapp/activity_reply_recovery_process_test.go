//go:build linux || darwin

package serveapp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/testprocess"
)

func TestActivityReplyRecoveryAfterProcessDeathBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, tc := range []struct {
			name, outcome string
			approve       bool
		}{
			{"direct_reply", "succeeded", false}, {"approved_reply", "succeeded", true},
			{"failed", "failed", false}, {"uncertain", "uncertain", false},
			{"started", "started", false}, {"published", "published", false},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) { proveActivityReplyRecoveryProcess(t, backend, tc.outcome, tc.approve) })
		}
	}
}

func proveActivityReplyRecoveryProcess(t *testing.T, backend, outcome string, approve bool) {
	t.Helper()
	var calls atomic.Int32
	started := make(chan struct{})
	releaseProvider := make(chan struct{})
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		w.Header().Set("Content-Type", "application/json")
		switch outcome {
		case "started":
			select {
			case <-r.Context().Done():
			case <-releaseProvider:
			}
			return
		case "failed":
			w.WriteHeader(http.StatusBadGateway)
		case "uncertain":
			w.Header().Set("Content-Length", "300") // Truncated response after the effect reached the service.
		}
		_, _ = io.WriteString(w, `{"account_id":"ordinary-account","request_id":"ordinary-request","result":"complete"}`)
	}))
	t.Cleanup(func() { close(releaseProvider); provider.Close() })
	root := canonicalrouting.CopyNestedRecordedActivityReply(t, provider.URL)
	payload := map[string]string{"account_id": "ordinary-account", "request_id": "ordinary-request"}
	if !approve {
		path := filepath.Join(root, "t/nodes.yaml")
		raw, err := os.ReadFile(path)
		const approval = "      approval: {decision: approve_compute}\n"
		withoutDecisions, changed := strings.CutSuffix(string(raw), "  compute.revision_requested:\n    guard: payload.activity_id == 'compute'\n  compute.rejected:\n    guard: payload.activity_id == 'compute'\n")
		if err != nil || !changed || strings.Count(withoutDecisions, approval) != 1 {
			t.Fatalf("expected one fixture approval: %v", err)
		}
		writeWorkflowValidationFixtureFile(t, path, strings.Replace(withoutDecisions, approval, "", 1))
	}
	cut := "activity_journal_terminal"
	switch outcome {
	case "started":
		cut = "activity_start:"
	case "published":
		cut = "activity_start:t/compute.succeeded"
	}
	start, location, config, ready := startActivityReplyRecoveryProcess(t, backend, root, cut)
	first, endpoint := start(true)
	reader, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	params := map[string]any{"event_name": "request.started", "bundle_hash": servedEventPublishFixtureBundleHash(t, root), "payload": payload, "idempotency_key": "activity-recovery-seed"}
	method := "event.publish"
	if approve {
		seed := requireServedEventPublishRPCResult(t, endpoint, params)
		waitServedRunDeliveryQuiescence(t, servedInspectionDeliveryReader(t, reader), seed.RunID)
		var pending cursorMailboxPage
		requireServedJSONRPCResult(t, endpoint, "mailbox.list", map[string]any{"run_id": seed.RunID, "status": "pending", "anchor_kind": "proposed_effect"}, &pending)
		if len(pending.Items) != 1 || pending.Items[0].Card.RunID != seed.RunID || pending.Items[0].Card.CardID == "" {
			t.Fatalf("expected the original run's one pending effect: %+v", pending)
		}
		cardID := pending.Items[0].Card.CardID
		var detail struct {
			Card struct {
				Hash string `json:"card_content_hash"`
			} `json:"decision_card"`
		}
		requireServedJSONRPCResult(t, endpoint, "mailbox.get", map[string]any{"mailbox_id": cardID}, &detail)
		method = "mailbox.decide"
		params = map[string]any{"card_id": cardID, "observed_content_hash": detail.Card.Hash, "verdict": "approve", "idempotency_key": "activity-recovery-approve"}
	}
	ctx, cancel := context.WithCancel(t.Context())
	joined := make(chan struct{})
	go func() { defer close(joined); _ = interruptedPublicationHTTP(ctx, endpoint, method, params) }()
	defer func() { cancel(); _ = first.kill(); <-joined }()
	cutReader := bufio.NewReader(ready)
	line, err := cutReader.ReadString('\n')
	if err != nil || strings.TrimSpace(line) == "" {
		t.Fatalf("activity never reached its journal cut: %v\n%s", err, first.output.String())
	}
	requestID := strings.TrimSpace(line)
	if outcome == "published" {
		if signal, err := cutReader.ReadByte(); err != nil || signal != 1 {
			t.Fatalf("result handler did not hold before receipt: %d %v", signal, err)
		}
	}
	if outcome == "started" {
		select {
		case <-started:
		case <-time.After(20 * time.Second):
			t.Fatal("activity never reached the local service")
		}
	}
	read := func(wantReceipt int) pipeline.ActivityAttemptRecord {
		t.Helper()
		var record pipeline.ActivityAttemptRecord
		if err := reader.InspectSnapshot(t.Context(), func(ctx context.Context) error {
			var found bool
			var err error
			record, found, err = storetest.ReadServedActivityAttempt(ctx, reader, requestID)
			if err != nil || !found || record.ReplyContextID == "" || calls.Load() != 1 {
				return fmt.Errorf("activity attempt=%+v found=%t calls=%d err=%v", record, found, calls.Load(), err)
			}
			if wantReceipt == 0 && record.Status == "started" {
				return nil
			}
			result, present, err := storetest.ReadCanonicalEventRecord(ctx, reader, record.ResultEventID)
			receipts, receiptErr := storetest.CountPipelineEventReceiptStorage(ctx, reader, record.ResultEventID)
			if err != nil || receiptErr != nil || present != (wantReceipt == 1 || outcome == "published") || receipts != wantReceipt {
				return fmt.Errorf("result=%t receipt=%d, want receipt=%d, result error=%v receipt error=%v", present, receipts, wantReceipt, err, receiptErr)
			}
			if present {
				actual, actualErr := canonicaljson.Canonicalize(result.Payload())
				expected, expectedErr := canonicaljson.Bytes(record.ResultPayload)
				if actualErr != nil || expectedErr != nil || !bytes.Equal(actual, expected) || result.ID() != record.ResultEventID || string(result.Type()) != record.ResultEventType || record.CompletedAt == nil || !result.CreatedAt().Equal(*record.CompletedAt) {
					return fmt.Errorf("result changed across recovery: event=%s attempt=%+v", result.ID(), record)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return record
	}
	before := read(0)
	if want := map[bool]string{true: "succeeded", false: outcome}[outcome == "published"]; string(before.Status) != want {
		t.Fatalf("cut reached %s, want %s", before.Status, want)
	}
	if err := first.kill(); err != nil {
		t.Fatal(err)
	}
	<-joined
	// This opt-in proof uses an independently built unpatched master binary.
	if oldBinary := os.Getenv("SWARM_TEST_3226_MASTER_BINARY"); oldBinary != "" && outcome == "succeeded" && !approve {
		requireStrandedActivityStore(t, oldBinary, backend, root, config)
		if unchanged := read(0); !reflect.DeepEqual(before, unchanged) {
			t.Fatalf("refused start changed the stranded record: before=%+v after=%+v", before, unchanged)
		}
	}
	var answerID string
	for range 2 {
		p, endpoint := start(false)
		waitServedRunDeliveryQuiescence(t, servedInspectionDeliveryReader(t, reader), before.RunID)
		after := read(1)
		if before.Status == "started" {
			if err := pipeline.ValidateActivityAttemptExecutionIdentity(after, before); err != nil || after.StartedAt != before.StartedAt ||
				after.Status != "uncertain" || after.Failure == nil || after.Failure.Detail.Code != "activity_provider_outcome_uncertain" {
				t.Fatalf("running attempt did not retain identity and settle once as uncertain: before=%+v after=%+v err=%v", before, after, err)
			}
			before = after
		} else if !reflect.DeepEqual(before, after) {
			t.Fatalf("startup changed the retained attempt: before=%+v after=%+v", before, after)
		}
		if after.Status == "succeeded" {
			var finished operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": before.RunID, "event_name": "request.finished"}, "limit": 2}, &finished)
			if len(finished.Events) != 1 || finished.Events[0].EventID == "" || finished.Events[0].Payload["result"] != "complete" ||
				finished.Events[0].Payload["request_id"] != payload["request_id"] || finished.NextCursor != "" ||
				(answerID != "" && answerID != finished.Events[0].EventID) {
				t.Fatalf("expected one requester answer: %+v", finished)
			}
			answerID = finished.Events[0].EventID
		}
		if err := p.stop(); err != nil {
			t.Fatal(err)
		}
	}
}

func requireStrandedActivityStore(t *testing.T, binary, backend, root, config string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var output bytes.Buffer
	cmd := exec.CommandContext(ctx, binary, "serve", root, "--config", config, "--store", backend, "--workspace-backend", "host",
		"--api-listen-addr", "127.0.0.1:0", "--mcp-listen-addr", "127.0.0.1:0", "--no-color")
	cmd.Dir, cmd.Stdout, cmd.Stderr = repoRootForTest(), &output, &output
	cmd.Env = append(releaseProviderTriggerProcessEnv(), "PGPASSWORD="+os.Getenv("PGPASSWORD"))
	if err := testprocess.Start(cmd); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 ||
		!strings.Contains(output.String(), "activity_execution_identity_conflict") || serveOutputIsReady(output.String()) {
		t.Fatalf("unpatched server did not refuse the stranded activity: %v\n%s", err, output.String())
	}
	t.Log("Unpatched server refused startup with activity_execution_identity_conflict")
}

func startActivityReplyRecoveryProcess(t *testing.T, backend, root, cut string) (func(bool) (*channelOnboardingCrashServeProcess, string), string, string, *os.File) {
	t.Helper()
	unsetStoreSelectorEnv(t)
	opts, location := servedNativeProcessOptions(t, backend)
	setServeRuntimeRecovery(t, opts.ConfigPath, false, true)
	pipe := func() (*os.File, *os.File) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Close(); _ = w.Close() })
		return r, w
	}
	ready, readyW := pipe()
	release, _ := pipe()
	if err := ready.SetReadDeadline(time.Now().Add(50 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return func(hold bool) (*channelOnboardingCrashServeProcess, string) {
		raw, err := json.Marshal(mailboxCompletionChild{Source: root, Config: opts.ConfigPath, Store: backend, Barrier: hold, SelectionCut: cut})
		if err != nil {
			t.Fatal(err)
		}
		p := startServedCrashProcess(t, "TestMailboxCompletionServeProcessHelper", []string{"SWARM_TEST_MAILBOX_COMPLETION_CHILD=" + string(raw)}, readyW, release)
		return p, p.endpoint(t) + "/v1/rpc"
	}, location, opts.ConfigPath, ready
}
