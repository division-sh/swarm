package serveapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
)

type mailboxCompletionChild struct {
	Source, Config, Store string
	Barrier               bool
	SelectionCut          string
}

type mailboxPersistedCut struct {
	event       string
	ready, wait *os.File
}

func (c mailboxPersistedCut) NotifyLifecycle(_ context.Context, signal lifecycleprobe.Signal) {
	persisted := signal.Kind == lifecycleprobe.EventPersisted && signal.EventType == c.event
	begun := c.event == "agent_begun" && signal.Kind == lifecycleprobe.DeliveryStatusChanged &&
		signal.EventType == "mailbox.card_decided" && signal.SubscriberType == "agent" && signal.Status == "in_progress"
	if persisted || begun {
		if _, err := c.ready.Write([]byte{1}); err != nil {
			panic(err)
		}
		var release [1]byte
		if _, err := io.ReadFull(c.wait, release[:]); err != nil {
			panic(err)
		}
	}
}

type activityRecoveryJournalCut struct {
	pipeline.ActivityAttemptJournal
	ready, release *os.File
	observeStart   bool
}

func (c activityRecoveryJournalCut) ClaimActivityAttemptForLoopGeneration(ctx context.Context, want pipeline.ActivityAttemptRecord) (pipeline.ActivityAttemptRecord, bool, error) {
	record, committed, err := c.ActivityAttemptJournal.ClaimActivityAttemptForLoopGeneration(ctx, want)
	if c.observeStart && committed && err == nil {
		_, err = fmt.Fprintln(c.ready, record.RequestEventID)
	}
	return record, committed, err
}

func (c activityRecoveryJournalCut) CompleteActivityAttempt(ctx context.Context, want pipeline.ActivityAttemptRecord) (pipeline.ActivityAttemptRecord, bool, error) {
	return c.afterTerminal(c.ActivityAttemptJournal.CompleteActivityAttempt(ctx, want))
}

func (c activityRecoveryJournalCut) MarkActivityAttemptUncertain(ctx context.Context, want pipeline.ActivityAttemptRecord) (pipeline.ActivityAttemptRecord, bool, error) {
	return c.afterTerminal(c.ActivityAttemptJournal.MarkActivityAttemptUncertain(ctx, want))
}

func (c activityRecoveryJournalCut) afterTerminal(record pipeline.ActivityAttemptRecord, committed bool, err error) (pipeline.ActivityAttemptRecord, bool, error) {
	if !c.observeStart && committed && err == nil {
		if _, err = fmt.Fprintln(c.ready, record.RequestEventID); err == nil {
			_, err = io.ReadFull(c.release, make([]byte, 1))
		}
	}
	return record, committed, err
}

func TestMailboxCompletionServeProcessHelper(t *testing.T) {
	raw := os.Getenv("SWARM_TEST_MAILBOX_COMPLETION_CHILD")
	if raw == "" {
		t.Skip("parent-owned process proof")
	}
	var request mailboxCompletionChild
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		t.Fatal(err)
	}
	opts := cliapp.DefaultServeOptions()
	opts.SourceRoot, opts.ConfigPath, opts.StoreMode = request.Source, request.Config, request.Store
	opts.StoreModeSet = true
	opts.APIListenAddr, opts.MCPListenAddr = "127.0.0.1:0", "127.0.0.1:0"
	opts.WorkspaceBackend, opts.WorkspaceBackendSet = "host", true
	opts.SelfCheck, opts.Verbose = true, true
	opts.Output, opts.ErrorOutput = os.Stdout, os.Stderr
	observeStart := strings.HasPrefix(request.SelectionCut, "activity_start:")
	if request.Barrier && (observeStart || request.SelectionCut == "activity_journal_terminal") {
		ready, release := os.NewFile(3, "activity-journaled"), os.NewFile(4, "activity-release")
		defer ready.Close()
		defer release.Close()
		opts.TestRuntimeReadyHook = func(rt *runtime.Runtime) {
			grant, err := rt.CurrentStartupGrant()
			if err != nil {
				t.Fatal(err)
			}
			evidence, err := grant.Evidence()
			if err != nil {
				t.Fatal(err)
			}
			journal, err := startupownership.CaptureActivityJournal(t.Context(), grant, evidence)
			if err != nil {
				t.Fatal(err)
			}
			if err := rt.Pipeline.InstallActivityJournal(activityRecoveryJournalCut{journal, ready, release, observeStart}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if request.Barrier && request.SelectionCut == "customer_stored" {
		configureHostWorkspaceProofLifecycle(t)
		opts.TestLLMRuntime = servedNoopLLMRuntime{}
		stored, hold := os.NewFile(3, "customer-stored"), holdNewCustomersAttachment(t)
		defer stored.Close()
		go func() {
			<-hold.committed
			_, _ = stored.Write([]byte{1})
		}()
	} else if request.Barrier && (request.SelectionCut == "retry_decision" || request.SelectionCut == "retry_activity") {
		installDecisionNodeMissingPin(t, &opts, request.SelectionCut)
	} else if request.Barrier && (request.SelectionCut == "mailbox.card_decided" || request.SelectionCut == "platform.activity_requested" || request.SelectionCut == "t/compute.rejected" || request.SelectionCut == "agent_begun") {
		ready, release := os.NewFile(3, "mailbox-committed"), os.NewFile(4, "mailbox-release")
		defer ready.Close()
		defer release.Close()
		opts.TestLifecycleProbe = mailboxPersistedCut{request.SelectionCut, ready, release}
	} else if request.Barrier && request.SelectionCut != "activity_journal_terminal" && request.SelectionCut != "activity_start:" {
		ready, release := os.NewFile(3, "mailbox-committed"), os.NewFile(4, "mailbox-release")
		defer ready.Close()
		defer release.Close()
		opts.TestWorkflowNodeHandlerStartHook = func(_ context.Context, _ string, event events.Event) error {
			if request.SelectionCut != "" {
				if string(event.Type()) != strings.TrimPrefix(request.SelectionCut, "activity_start:") {
					return nil
				}
			} else {
				if event.Type() != "work.completed" {
					return nil
				}
				payload, err := canonicaljson.Decode(event.Payload())
				if err != nil {
					return err
				}
				value, _ := payload.Lookup("result")
				result, _ := value.String()
				if result != "approved" {
					return nil
				}
			}
			if _, err := ready.Write([]byte{1}); err != nil {
				return err
			}
			var signal [1]byte
			_, err := io.ReadFull(release, signal[:])
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if code := runFrom(ctx, repoRootForTest(), opts); code != 0 {
		t.Fatalf("serve exit=%d", code)
	}
}

func TestServedMailboxCompletionProcessBoundariesBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, cut := range []string{"released_graceful_drain", "abrupt_process_death"} {
			t.Run(backend+"/"+cut, func(t *testing.T) {
				root := canonicalrouting.CopyGateCompletionDiagnostic(t)
				start, readyR, releaseW := mailboxCompletionProcessHarness(t, backend, root)
				first, rt := start(true)
				db := rt.DB
				seed := requireServedEventPublishRPCResult(t, rt.Endpoint, map[string]any{"event_name": "work.requested", "bundle_hash": rt.BundleHash, "payload": map[string]any{"seed": true}, "idempotency_key": "seed"})
				entityID := requireServedEventPublishEntityState(t, db, backend, seed.RunID, "", "review")
				waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, seed.RunID)
				var id, hash string
				if err := db.QueryRow(`SELECT card_id,card_content_hash FROM decision_cards WHERE run_id=$1 AND status='pending'`, seed.RunID).Scan(&id, &hash); err != nil {
					t.Fatal(err)
				}
				params := map[string]any{"card_id": id, "observed_content_hash": hash, "verdict": "approve", "idempotency_key": "process-cut"}
				domain := gateCompletionRequestDomain(t, db, params)
				response := make(chan gateCompletionHTTPResult, 1)
				go func() { response <- gateCompletionHTTP(context.Background(), rt.Endpoint, params) }()
				reached := make(chan error, 1)
				go func() { var b [1]byte; _, err := io.ReadFull(readyR, b[:]); reached <- err }()
				select {
				case err := <-reached:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(20 * time.Second):
					t.Fatalf("commit barrier not reached\n%s", first.output.String())
				}
				committed := gateCompletionRead(t, rt, "committed_before_handler_release", seed.RunID, id, domain)
				if len(committed.API) != 1 || committed.DecisionEvents != 1 || committed.OutcomeEvents != 2 {
					t.Fatalf("missing atomic commit at cut: %+v", committed)
				}
				if cut == "abrupt_process_death" {
					if err := first.kill(); err != nil {
						t.Fatal(err)
					}
					if first.waitError() == nil {
						t.Fatal("killed process reported graceful exit")
					}
					if lost := <-response; lost.Err == nil {
						t.Fatalf("expected transport loss, got %+v", lost)
					}
				} else {
					if _, err := releaseW.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					gateCompletionAssertResponse(t, <-response, committed, false)
					requireServedEventPublishEntityState(t, db, backend, seed.RunID, entityID, "done")
					waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, seed.RunID)
					if err := first.stop(); err != nil {
						t.Fatalf("graceful stop: %v\n%s", err, first.output.String())
					}
				}
				second, rt := start(false)
				requireServedEventPublishEntityState(t, db, backend, seed.RunID, entityID, "done")
				waitServedRunDeliveryQuiescence(t, rt.ReadRunDeliveries, seed.RunID)
				replay := gateCompletionHTTP(context.Background(), rt.Endpoint, params)
				after := gateCompletionRead(t, rt, "retained_restart_exact_replay", seed.RunID, id, domain)
				gateCompletionAssertResponse(t, replay, after, true)
				if after.DecisionEventID != committed.DecisionEventID || after.DecisionEvents != 1 || after.OutcomeEvents != 2 || fmt.Sprint(after.Changes) != fmt.Sprint(committed.Changes) || fmt.Sprint(after.API) != fmt.Sprint(committed.API) {
					t.Fatal("process interruption or replay changed committed decision facts")
				}
				if err := second.stop(); err != nil {
					t.Fatalf("restart stop: %v\n%s", err, second.output.String())
				}
			})
		}
	}
}

func mailboxCompletionProcessHarness(t *testing.T, backend, root string) (func(bool) (*channelOnboardingCrashServeProcess, servedControlProofRuntime), *os.File, *os.File) {
	return mailboxCompletionProcessHarnessWithSelectionCut(t, backend, root, "")
}

func mailboxCompletionProcessHarnessWithSelectionCut(t *testing.T, backend, root, cut string) (func(bool) (*channelOnboardingCrashServeProcess, servedControlProofRuntime), *os.File, *os.File) {
	t.Helper()
	if _, err := packartifact.ImportEmbeddedPack(root, "telegram", packfixture.EmbeddedBase(t)); err != nil {
		t.Fatal(err)
	}
	credentialPath := filepath.Join(t.TempDir(), "credentials.json")
	t.Setenv("SWARM_CREDENTIALS_FILE", credentialPath)
	writeChannelOnboardingLiveToolCredentials(t, credentialPath)
	unsetStoreSelectorEnv(t)
	var db *sql.DB
	var config string
	var location string
	if backend == "postgres" {
		dsn, connection, cleanup := testutil.StartPostgres(t)
		t.Cleanup(cleanup)
		db = connection
		location = dsn
		config = writeChannelOnboardingPostgresRuntimeConfig(t, dsn)
	} else {
		path := filepath.Join(t.TempDir(), "mailbox.sqlite")
		location = path
		config = writeStoreBackendRuntimeConfigWithWorkspaceFields(t, backend, path, channelOnboardingHostWorkspaceFields())
		var err error
		db, err = sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
	}
	setServeRuntimeRecovery(t, config, false, true)
	readyR, readyW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	releaseR, releaseW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range []*os.File{readyR, readyW, releaseR, releaseW} {
		t.Cleanup(func() { _ = f.Close() })
	}
	start := func(barrier bool) (*channelOnboardingCrashServeProcess, servedControlProofRuntime) {
		raw, err := json.Marshal(mailboxCompletionChild{Source: root, Config: config, Store: backend, Barrier: barrier, SelectionCut: cut})
		if err != nil {
			t.Fatal(err)
		}
		p := startServedCrashProcess(t, "TestMailboxCompletionServeProcessHelper", []string{"SWARM_TEST_MAILBOX_COMPLETION_CHILD=" + string(raw)}, readyW, releaseR)
		endpoint := p.endpoint(t) + "/v1/rpc"
		observer, err := storetest.OpenReleaseProcessReadOnlyInspection(backend, location)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := observer.Close(); err != nil {
				t.Errorf("close mailbox process inspection: %v", err)
			}
		})
		return p, servedControlProofRuntime{ReadRunDeliveries: servedInspectionDeliveryReader(t, observer), Endpoint: endpoint, DB: db, Backend: backend, BundleHash: servedEventPublishFixtureBundleHash(t, root), ReceiverStateReader: requireReceiverProofStateReader(t, observer)}
	}
	return start, readyR, releaseW
}
