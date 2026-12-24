package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimemanagedcredentials "github.com/division-sh/swarm/internal/runtime/managedcredentials"
	managedcredentialmodel "github.com/division-sh/swarm/internal/runtime/managedcredentials/model"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/connectorapi"
)

func TestNotionManagedCredentialConnectorPackRoundTripThroughActivityJournal(t *testing.T) {
	t.Run("postgres", func(t *testing.T) {
		_, db, cleanup := testutil.StartPostgres(t)
		t.Cleanup(cleanup)

		const flowInstance = boundedProviderFlowID
		runID, entityID := boundedInboundTestCoordinates()
		ctx := runtimecorrelation.WithRunID(testAuthorActivityContext(context.Background()), runID)
		pg := storetest.AdmitPostgresRuntimeStore(t, db)

		runNotionManagedCredentialConnectorSurface(t, slackManagedConnectorBackend{
			name:          "postgres",
			ctx:           ctx,
			db:            db,
			eventStore:    pg,
			deliveryStore: pg,
			inboundStore:  pg,
			persistence:   runtimepipeline.NewWorkflowPersistence(pg),
			runLifecycle:  pg,
			obligations:   pg.PipelineObligations(),
			runID:         runID,
			entityID:      entityID,
			flowInstance:  flowInstance,
			sqlite:        false,
		})
	})

	t.Run("sqlite", func(t *testing.T) {
		const flowInstance = boundedProviderFlowID
		runID, entityID := boundedInboundTestCoordinates()
		ctx := runtimecorrelation.WithRunID(testAuthorActivityContext(context.Background()), runID)
		sqliteStore := storetest.StartSQLiteRuntimeStoreWithContext(t, ctx)

		runNotionManagedCredentialConnectorSurface(t, slackManagedConnectorBackend{
			name:          "sqlite",
			ctx:           ctx,
			db:            storetest.Database(sqliteStore),
			eventStore:    sqliteStore,
			deliveryStore: sqliteStore,
			inboundStore:  sqliteStore,
			persistence:   runtimepipeline.NewWorkflowPersistence(sqliteStore),
			runLifecycle:  sqliteStore,
			obligations:   sqliteStore.PipelineObligations(),
			runID:         runID,
			entityID:      entityID,
			flowInstance:  flowInstance,
			sqlite:        true,
		})
	})
}

type notionManagedConnectorCall = connectorapi.Call

func runNotionManagedCredentialConnectorSurface(t *testing.T, backend slackManagedConnectorBackend) {
	t.Helper()
	fake := newFakeNotionManagedConnectorServer(t)
	defer fake.Server.Close()

	managedStore := runtimemanagedcredentials.NewMemoryStore(runtimemanagedcredentials.Record{
		Key:          "notion.notion_oauth",
		Provider:     "notion",
		GrantType:    runtimemanagedcredentials.GrantAuthorizationCode,
		TokenURL:     fake.Server.URL + "/v1/oauth/token",
		ClientID:     "notion-client",
		ClientSecret: "notion-secret",
		GrantModel:   managedcredentialmodel.GrantModelWorkspace,
		TokenRequest: managedcredentialmodel.TokenRequestProfile{
			ClientAuth: managedcredentialmodel.TokenClientAuthBasic,
			Body:       managedcredentialmodel.TokenBodyJSON,
			StaticHeaders: map[string]string{
				"Notion-Version": "2026-03-11",
			},
		},
		AccessToken:  "expired-token",
		RefreshToken: "refresh-secret",
		Status:       runtimemanagedcredentials.StatusConnected,
		ExpiresAt:    time.Now().Add(-time.Hour),
	})
	source := notionManagedConnectorSource(t, fake.Server.URL, backend.flowInstance)
	backend.source = source
	backend.ctx, backend.inboundTarget = seedCapturedProviderTarget(t, backend.ctx, backend.inboundStore, source, backend.runID, backend.entityID, backend.flowInstance, "customer-a", "telegram", "telegram-secret", "notion-managed-credential-observer")
	bus, pc := startSlackManagedConnectorBusAndCoordinator(t, backend, source, managedStore)
	backend.activityAttempts = pc
	gateway := newCapturedProviderGateway(t, bus, source, backend.inboundStore)
	webhookPath := fmt.Sprintf("/webhooks/%s/telegram", backend.entityID)

	publishTelegramMessageToSlack(t, backend, bus, gateway, webhookPath, "223456789", "append first block")
	firstInboundEventID := loadSlackManagedConnectorInboundEventID(t, backend, "223456789")
	firstAttempt := waitForNotionManagedConnectorTerminalActivityAttempt(t, backend, firstInboundEventID)
	if firstAttempt.Status != runtimepipeline.ActivityAttemptStatusSucceeded {
		t.Fatalf("%s first activity attempt status = %q failure=%#v, want succeeded", backend.name, firstAttempt.Status, firstAttempt.Failure)
	}
	firstCall := fake.requireSideEffectCall(t, backend.name, "refresh-before-use")
	if firstCall.Auth != "Bearer fresh-token" {
		t.Fatalf("%s first Notion auth = %q, want Bearer fresh-token", backend.name, firstCall.Auth)
	}
	if got := notionManagedConnectorString(firstCall.Body["children"]); !strings.Contains(got, "hello from swarm") {
		t.Fatalf("%s first Notion children = %#v, want static block body", backend.name, firstCall.Body["children"])
	}
	requireSlackManagedConnectorResultEventEventually(t, backend, firstAttempt.ResultEventID, firstAttempt.ResultEventType)
	if got := fake.refreshCount(); got != 1 {
		t.Fatalf("%s refresh-before-use token refreshes = %d, want 1", backend.name, got)
	}

	publishTelegramMessageToSlack(t, backend, bus, gateway, webhookPath, "223456790", "needs 401 refresh")
	secondInboundEventID := loadSlackManagedConnectorInboundEventID(t, backend, "223456790")
	secondAttempt := waitForNotionManagedConnectorTerminalActivityAttempt(t, backend, secondInboundEventID)
	if secondAttempt.Status != runtimepipeline.ActivityAttemptStatusSucceeded {
		t.Fatalf("%s second activity attempt status = %q failure=%#v, want succeeded", backend.name, secondAttempt.Status, secondAttempt.Failure)
	}
	secondCall := fake.requireSideEffectCall(t, backend.name, "refresh-on-401")
	if secondCall.Auth != "Bearer after-401-token" {
		t.Fatalf("%s second Notion auth = %q, want Bearer after-401-token", backend.name, secondCall.Auth)
	}
	if got := fake.refreshCount(); got != 2 {
		t.Fatalf("%s token refreshes after 401 = %d, want 2", backend.name, got)
	}
	if got := fake.providerHTTPRequestCount(); got != 3 {
		t.Fatalf("%s Notion HTTP requests = %d, want 3 (success, 401, retry success)", backend.name, got)
	}

	requestEvent := loadSlackManagedConnectorActivityRequestEvent(t, backend, secondAttempt.RequestEventID)
	if err := bus.EngineDispatcher().DispatchPostCommit(backend.ctx, []runtimeengine.EmitIntent{{Event: requestEvent}}); err != nil {
		t.Fatalf("%s duplicate activity request dispatch: %v", backend.name, err)
	}
	waitForInboundBusQuiescence(t, bus)
	fake.requireNoSideEffectCall(t, backend.name, "duplicate activity request")
	if got := fake.refreshCount(); got != 2 {
		t.Fatalf("%s token refreshes after duplicate = %d, want still 2", backend.name, got)
	}
	if got := countNotionManagedConnectorActivityAttempts(t, backend); got != 2 {
		t.Fatalf("%s activity attempts after duplicate = %d, want 2", backend.name, got)
	}

	publishTelegramMessageToSlack(t, backend, bus, gateway, webhookPath, "223456791", "provider 429 fixture")
	rateLimitInboundEventID := loadSlackManagedConnectorInboundEventID(t, backend, "223456791")
	rateLimitAttempt := waitForNotionManagedConnectorTerminalActivityAttempt(t, backend, rateLimitInboundEventID)
	fake.requireNoSideEffectCall(t, backend.name, "429 fixture")
	if rateLimitAttempt.Status != runtimepipeline.ActivityAttemptStatusFailed {
		t.Fatalf("%s 429 activity attempt status = %q, want failed", backend.name, rateLimitAttempt.Status)
	}
	if rateLimitAttempt.Failure == nil || rateLimitAttempt.Failure.Detail.Code != "provider_http_status" || fmt.Sprint(rateLimitAttempt.Failure.Detail.Attributes["status"]) != "429" {
		t.Fatalf("%s 429 attempt failure = %#v, want provider_http_status/429", backend.name, rateLimitAttempt.Failure)
	}
	requireSlackManagedConnectorResultEventEventually(t, backend, rateLimitAttempt.ResultEventID, rateLimitAttempt.ResultEventType)
	if got := countNotionManagedConnectorFailureEventsForSource(t, backend, rateLimitInboundEventID); got != 1 {
		t.Fatalf("%s 429 failure events = %d, want 1", backend.name, got)
	}

	assertNotionManagedConnectorTerminal401(t, backend, fake, bus, gateway, webhookPath)
	assertNotionManagedConnectorMissingCredential(t, backend, fake.Server.URL)
	_ = pc
	for _, secret := range []string{"expired-token", "fresh-token", "after-401-token", "terminal-refresh-token", "refresh-secret", "rotated-refresh", "after-401-refresh", "notion-secret"} {
		assertSlackManagedConnectorNoStoredSecret(t, backend, secret)
	}
}

func assertNotionManagedConnectorTerminal401(t *testing.T, backend slackManagedConnectorBackend, fake *fakeNotionManagedConnectorServer, bus *runtimebus.EventBus, gateway *runtimepkg.InboundGateway, webhookPath string) {
	t.Helper()
	beforeCalls, beforeRefreshes := fake.providerHTTPRequestCount(), fake.refreshCount()
	fake.RefuseSends.Store(true)
	defer fake.RefuseSends.Store(false)
	const updateID = "223456793"
	publishTelegramMessageToSlack(t, backend, bus, gateway, webhookPath, updateID, "always unauthorized")
	source := loadSlackManagedConnectorInboundEventID(t, backend, updateID)
	attempt := waitForNotionManagedConnectorTerminalActivityAttempt(t, backend, source)
	if attempt.Status != runtimepipeline.ActivityAttemptStatusFailed || attempt.Failure == nil || attempt.Failure.Detail.Code != "provider_unauthorized" {
		t.Fatal("second 401 must fail the managed activity with provider_unauthorized")
	}
	requireSlackManagedConnectorResultEventEventually(t, backend, attempt.ResultEventID, attempt.ResultEventType)
	waitForInboundBusQuiescence(t, bus)
	fake.requireNoSideEffectCall(t, backend.name, "second 401")
	if got := countNotionManagedConnectorActivityAttemptsForSource(t, backend, source); got != 1 {
		t.Fatalf("second 401 journal rows = %d, want 1", got)
	}
	if requests, refreshes := fake.providerHTTPRequestCount()-beforeCalls, fake.refreshCount()-beforeRefreshes; requests != 2 || refreshes != 1 || len(fake.RefusedAuth) != 2 {
		t.Fatalf("second 401 target requests=%d refreshes=%d recorded headers=%d, want 2/1/2", requests, refreshes, len(fake.RefusedAuth))
	}
	if first, second := <-fake.RefusedAuth, <-fake.RefusedAuth; first != "Bearer after-401-token" || second != "Bearer terminal-refresh-token" {
		t.Fatal("second 401 did not use the refreshed credential on the second request")
	}
}

type fakeNotionManagedConnectorServer struct{ *connectorapi.Notion }

func newFakeNotionManagedConnectorServer(t *testing.T) *fakeNotionManagedConnectorServer {
	t.Helper()
	return &fakeNotionManagedConnectorServer{connectorapi.NewNotion(t)}
}

func (f *fakeNotionManagedConnectorServer) requireSideEffectCall(t *testing.T, backend, context string) notionManagedConnectorCall {
	t.Helper()
	select {
	case call := <-f.SideEffects:
		return call
	case <-time.After(connectorSupportedSurfaceAsyncTimeout):
		t.Fatalf("%s %s: timed out waiting for fake Notion side effect", backend, context)
		return notionManagedConnectorCall{}
	}
}

func (f *fakeNotionManagedConnectorServer) requireNoSideEffectCall(t *testing.T, backend, context string) {
	t.Helper()
	select {
	case call := <-f.SideEffects:
		t.Fatalf("%s %s: unexpected fake Notion side effect: auth=%s body=%s", backend, context, call.Auth, call.Raw)
	default:
	}
}

func (f *fakeNotionManagedConnectorServer) refreshCount() int {
	return int(f.TokenCalls.Load())
}

func (f *fakeNotionManagedConnectorServer) providerHTTPRequestCount() int {
	return int(f.Calls.Load())
}

func assertNotionManagedConnectorMissingCredential(t *testing.T, backend slackManagedConnectorBackend, baseURL string) {
	t.Helper()
	source := backend.source
	bus, pc := startSlackManagedConnectorBusAndCoordinator(t, backend, source, runtimemanagedcredentials.NewMemoryStore())
	backend.activityAttempts = pc
	gateway := newCapturedProviderGateway(t, bus, source, backend.inboundStore)
	webhookPath := fmt.Sprintf("/webhooks/%s/telegram", backend.entityID)
	publishTelegramMessageToSlack(t, backend, bus, gateway, webhookPath, "223456792", "missing credential")
	inboundEventID := loadSlackManagedConnectorInboundEventID(t, backend, "223456792")
	if attempt := waitForNotionManagedConnectorTerminalActivityAttempt(t, backend, inboundEventID); attempt.Status != runtimepipeline.ActivityAttemptStatusFailed {
		t.Fatalf("%s missing managed credential activity status = %q, want failed", backend.name, attempt.Status)
	}
	if got := countNotionManagedConnectorActivityAttemptsForSource(t, backend, inboundEventID); got != 1 {
		t.Fatalf("%s missing managed credential activity attempts = %d, want one failed claim", backend.name, got)
	}
	requireManagedConnectorFailureEventCountEventually(t, backend, "missing managed credential", inboundEventID, countNotionManagedConnectorFailureEventsForSource)
}

func waitForNotionManagedConnectorTerminalActivityAttempt(t *testing.T, backend slackManagedConnectorBackend, sourceEventID string) runtimepipeline.ActivityAttemptRecord {
	t.Helper()
	deadline := time.Now().Add(connectorSupportedSurfaceAsyncTimeout)
	var last runtimepipeline.ActivityAttemptRecord
	var saw bool
	for {
		rec, ok, err := tryLoadNotionManagedConnectorActivityAttempt(backend, sourceEventID)
		if err != nil {
			t.Fatalf("%s load activity attempt while waiting: %v", backend.name, err)
		}
		if ok {
			last = rec
			saw = true
			if rec.Status != runtimepipeline.ActivityAttemptStatusStarted {
				return rec
			}
		}
		if time.Now().After(deadline) {
			if saw {
				t.Fatalf("%s activity attempt did not reach terminal status; last=%q", backend.name, last.Status)
			}
			t.Fatalf("%s activity attempt for source event %s was not created", backend.name, sourceEventID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func tryLoadNotionManagedConnectorActivityAttempt(backend slackManagedConnectorBackend, sourceEventID string) (runtimepipeline.ActivityAttemptRecord, bool, error) {
	rows, err := runtimeConnectorActivityRowsForSource(backend.ctx, backend.eventStore, backend.runID, "notion.append_block_children", sourceEventID)
	if err != nil {
		return runtimepipeline.ActivityAttemptRecord{}, false, err
	}
	if len(rows) == 0 {
		return runtimepipeline.ActivityAttemptRecord{}, false, nil
	}
	return backend.activityAttempts.LoadActivityAttempt(backend.ctx, rows[0].RequestEventID)
}

func countNotionManagedConnectorActivityAttempts(t *testing.T, backend slackManagedConnectorBackend) int {
	t.Helper()
	rows, err := runtimeConnectorActivityRows(backend.ctx, backend.eventStore, backend.runID, "notion.append_block_children")
	if err != nil {
		t.Fatalf("%s read exact activity storage: %v", backend.name, err)
	}
	return len(rows)
}

func countNotionManagedConnectorActivityAttemptsForSource(t *testing.T, backend slackManagedConnectorBackend, sourceEventID string) int {
	t.Helper()
	rows, err := runtimeConnectorActivityRowsForSource(backend.ctx, backend.eventStore, backend.runID, "notion.append_block_children", sourceEventID)
	if err != nil {
		t.Fatalf("%s read exact activity storage: %v", backend.name, err)
	}
	return len(rows)
}

func countNotionManagedConnectorFailureEventsForSource(t *testing.T, backend slackManagedConnectorBackend, sourceEventID string) int {
	t.Helper()
	failureEventType := boundedProviderFlowID + "/notion_append_block_children.failed"
	var count int
	var err error
	if backend.sqlite {
		err = backend.db.QueryRowContext(backend.ctx, `
			SELECT COUNT(*)
			FROM events
			WHERE run_id = ?
			  AND event_name = ?
			  AND source_event_id = ?
		`, backend.runID, failureEventType, sourceEventID).Scan(&count)
	} else {
		err = backend.db.QueryRowContext(backend.ctx, `
			SELECT COUNT(*)
			FROM events
			WHERE run_id = $1::uuid
			  AND event_name = $2
			  AND source_event_id = $3::uuid
		`, backend.runID, failureEventType, sourceEventID).Scan(&count)
	}
	if err != nil {
		t.Fatalf("%s count failure events for source event %s: %v", backend.name, sourceEventID, err)
	}
	return count
}

func notionManagedConnectorString(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(raw)
}
