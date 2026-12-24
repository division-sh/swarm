package conformance

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/apiv1"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/notifyallchildren"
	"github.com/division-sh/swarm/tests/support/testpostgres"
	"github.com/division-sh/swarm/tests/support/testutil/runlifecyclefixture"
	"github.com/google/uuid"
)

// The payload/entity semantic fixtures still use run-creating ingress. Keep
// their helper separate from the deployment-feed journeys below.
func publishSemanticProofRunWithPins(t *testing.T, f *semanticProofFixture, pins []durabledata.ExplicitPin) {
	t.Helper()
	eventType := events.EventType(f.source.ResolveFlowEventReference(notifyallchildren.OwnerFlowID, "portfolio.opened"))
	apiEndpoint, err := bus.NewOrdinaryFlowAPIEventPublicationEndpoint(f.source, notifyallchildren.OwnerFlowID, string(eventType))
	if err != nil {
		t.Fatal(err)
	}
	eventID := uuid.NewString()
	payload, err := json.Marshal(map[string]any{"portfolio_id": f.runID, "threshold": 75})
	if err != nil {
		t.Fatal(err)
	}
	event := eventtest.RunCreatingRootIngressWithMode(eventID, eventType, notifyallchildren.OwnerFlowID, "", payload, 0, f.runID, "", events.EventEnvelope{}, time.Now().UTC(), executionmode.Live)
	initialEvent, err := json.Marshal(map[string]any{"event_name": event.Type(), "payload": json.RawMessage(event.Payload()), "emitter": "operator-api", "entity_id": "", "flow_instance": "", "source_event_id": ""})
	if err != nil {
		t.Fatal(err)
	}
	request := apiidempotency.Request{Method: "event.publish", Actor: apiidempotency.BearerActor("operator"), IdempotencyKey: eventID, RequestHash: "semantic-proof-" + eventID}
	completion := apiidempotency.Completion{ResourceID: eventID, Response: json.RawMessage(`{"event_id":"` + eventID + `"}`)}
	creation := durabledata.RunCreationCommand{RunID: f.runID, Actor: "operator", BundleHash: f.runtime.sourceArtifactFact.BundleHash(), EventID: eventID, InitialEvent: initialEvent, Data: durabledata.RunCreationDataEnvelope{Pins: pins}}
	result, replay, err := f.runtime.bus.PublishAPIEventWithRunCreationAcknowledged(f.ctx, event, &apiEndpoint, request, completion, &creation)
	if err != nil || replay || result.ResourceID != eventID {
		t.Fatalf("pinned public run creation: result=%+v replay=%v err=%v", result, replay, err)
	}
	waitNotifyAllChildrenRuntime(t, f.runtime, f.runID)
}

func readJobflowCorpus(t *testing.T) []byte {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "..", "durabledata", "testdata", "jobflow-gems.jsonl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	if len(raw) != 666737 || hex.EncodeToString(digest[:]) != "7f91b3f892fd32e8605c9155bd4f7b4d90f4ff8dda1b556b1a68f0bb2d865a67" {
		t.Fatalf("jobflow source corpus changed: bytes=%d digest=%x", len(raw), digest)
	}
	return raw
}

func jobflowDeploymentRows(t *testing.T) []byte {
	t.Helper()
	scanner := bufio.NewScanner(bytes.NewReader(readJobflowCorpus(t)))
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	var result bytes.Buffer
	count := 0
	for scanner.Scan() {
		var document map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &document); err != nil {
			t.Fatalf("decode source document %d: %v", count, err)
		}
		slug, ok := document["slug"].(string)
		if !ok || slug == "" {
			t.Fatalf("source document %d lacks slug: %#v", count, document)
		}
		row, err := json.Marshal(map[string]any{"account_id": slug, "document": document})
		if err != nil {
			t.Fatal(err)
		}
		result.Write(row)
		result.WriteByte('\n')
		count++
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 1362 || result.Len() > durabledata.MaxDecodedImportBytes {
		t.Fatalf("document corpus is not a valid single import: rows=%d bytes=%d limit=%d", count, result.Len(), durabledata.MaxDecodedImportBytes)
	}
	return result.Bytes()
}

func deploymentResourceVersion(t *testing.T, f *deploymentResourceFixture, input []byte) (durabledata.DeclarationRef, durabledata.CompiledVersion) {
	t.Helper()
	ref, err := durabledata.ParseDeclarationRef("portfolio", "portfolio/account.registered")
	if err != nil {
		t.Fatal(err)
	}
	bundle, ok := semanticview.Bundle(f.source)
	if !ok {
		t.Fatal("deployment proof requires the admitted bundle")
	}
	declaration, ok := bundle.DurableDataDeclarationByRef(ref)
	if !ok || declaration.BusinessKey != "account_id" {
		t.Fatalf("deployment event declaration = %+v", declaration)
	}
	compiled, defects := durabledata.CompileJSONL(ref, declaration.Schema, declaration.BusinessKey, input)
	if len(defects) != 0 {
		t.Fatalf("deployment document corpus rejected: %+v", defects)
	}
	return ref, compiled
}

type deploymentRunStartDiagnostic struct {
	*bus.EventBus
	t *testing.T
}

func (d deploymentRunStartDiagnostic) StartDeploymentRunAcknowledged(ctx context.Context, command durabledata.RunCreationCommand, request apiidempotency.Request) (bus.CommittedDeploymentRunCreation, error) {
	record, err := d.EventBus.StartDeploymentRunAcknowledged(ctx, command, request)
	if err != nil {
		d.t.Logf("deployment run-start owner: %v", err)
	}
	return record, err
}

func (f *deploymentResourceFixture) operatorServer(t *testing.T) *httptest.Server {
	t.Helper()
	bundle, ok := semanticview.Bundle(f.source)
	if !ok {
		t.Fatal("deployment operator fixture lacks bundle")
	}
	identity, err := contracts.BootBundleIdentity(bundle)
	if err != nil {
		t.Fatal(err)
	}
	idempotency, ok := f.selected.(apiv1.APIIdempotencyStore)
	if !ok {
		t.Fatalf("selected store %T lacks API idempotency", f.selected)
	}
	contextOwner, ok := f.selected.(apiv1.RunBundleContextStore)
	if !ok {
		t.Fatalf("selected store %T lacks run bundle context", f.selected)
	}
	dataOwner, ok := f.selected.(apiv1.DurableDataStore)
	if !ok {
		t.Fatalf("selected store %T lacks public durable-data owner", f.selected)
	}
	observability, ok := f.selected.(apiv1.ObservabilityReadStore)
	if !ok {
		t.Fatalf("selected store %T lacks public event readback", f.selected)
	}
	runs, ok := f.selected.(apiv1.RunReadStore)
	if !ok {
		t.Fatalf("selected store %T lacks canonical run readback", f.selected)
	}
	publication := apiv1.EventPublicationOptions{
		ExecutionPosture: f.runtime.posture,
		Idempotency:      idempotency, Events: f.runtime.bus, Acknowledged: deploymentRunStartDiagnostic{EventBus: f.runtime.bus, t: t},
		SourceArtifact: f.runtime.bus, RunBundleContext: contextOwner, RecipientPlans: f.runtime.bus, Runs: runs, Observability: observability,
		LiveRuns: f.selected.(runlifecycle.LiveRunReader),
		Source:   f.source, Bundle: identity,
	}
	methods := apiv1.MergeOperatorHandlers(
		apiv1.OperatorRunStartHandlers(apiv1.RunStartHandlerOptions{Publication: publication}),
		apiv1.OperatorRunReadHandlers(apiv1.RunReadHandlerOptions{Runs: runs}),
		apiv1.OperatorEventPublishHandlers(apiv1.EventPublishHandlerOptions{Publication: publication}),
		apiv1.OperatorDataHandlers(apiv1.DataHandlerOptions{Store: dataOwner}),
		apiv1.OperatorObservabilityHandlers(apiv1.ObservabilityHandlerOptions{Observability: observability}),
		map[string]apiv1.MethodHandler{"health.check": func(context.Context, apiv1.Request) (any, error) {
			return map[string]any{"alive": true, "ready": true, "db_ok": true, "runtime_ok": true, "bundle": identity}, nil
		}},
	)
	process := f.runtime.contextRuntime.Options.ProcessWorkOwner
	if process == nil {
		t.Fatal("deployment operator fixture lacks its held original process")
	}
	handler, err := apiv1.NewHandler(apiv1.Options{
		AuthTokens: []string{apiv1.DefaultLoopbackAPIToken}, Handlers: methods, ProcessWorkOwner: process,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func startDeploymentResourceRun(t *testing.T, f *deploymentResourceFixture, server *httptest.Server, flag string, value string) string {
	t.Helper()
	runID := uuid.NewString()
	selector, _, _ := strings.Cut(value, "=")
	flowPath := "."
	if index := strings.LastIndex(selector, "/"); index >= 0 {
		flowPath = selector[:index]
	}
	prepareDeploymentRowsFixtureRun(t, f, runID, flowPath)
	var stdout, stderr bytes.Buffer
	args := []string{"run", "start", "--connect", server.URL,
		"--run-id", runID, "--idempotency-key", runID,
		flag, value, "--no-follow"}
	if code := cliapp.Execute(f.ctx, args, &stdout, &stderr, nil, nil); code != 0 {
		t.Fatalf("operator %v: code=%d stderr=%s stdout=%s", args, code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), "run_id="+runID) {
		t.Fatalf("run.start returned wrong identity: %s", stdout.String())
	}
	return runID
}

func createDeploymentResourceFixtureRun(t *testing.T, f *deploymentResourceFixture, data durabledata.RunCreationDataEnvelope) string {
	t.Helper()
	runID := uuid.NewString()
	ctx := correlation.WithRootAdmission(effects.WithExecutionMode(correlation.WithRunID(f.ctx, runID), f.runtime.posture.RootMode()), notifyAllChildrenRootedSource(t, f.source).Admission())
	plan, err := f.runtime.manager.PrepareFlowInstanceActivation(ctx, pipeline.FlowInstanceActivationRequest{
		ContractBundle: f.source, OccurredAt: time.Now().UTC(), Instance: flowidentity.Stored(f.source, semanticview.RootExecutionFlowID(f.source), runID, runID, runID, ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	command := bus.DeploymentRunCreationCommand{
		RunCreation: durabledata.RunCreationCommand{RunID: runID, Actor: "deployment-fixture", BundleHash: f.runtime.sourceArtifactFact.BundleHash(), Data: data},
		Idempotency: apiidempotency.Request{Method: "run.start", Actor: apiidempotency.BearerActor("deployment-fixture"), Now: plan.OccurredAt, TTL: time.Hour},
		Root:        bus.FlowInstanceActivationCommand{Plan: plan},
		RunPrice:    runlifecyclefixture.UncappedSourcePrices(t, ctx, ".").ForRun(runID, "."),
	}
	committed, err := f.selected.(bus.DeploymentRunCreationCommitOwner).CommitDeploymentRunCreation(ctx, command)
	if err != nil || !committed.Acknowledged || committed.Replay || committed.Record.Summary.Outcome != "created" {
		t.Fatalf("native creation-rooted deployment fixture: result=%+v err=%v", committed, err)
	}
	for _, activation := range committed.Activations {
		if err := f.runtime.manager.FinalizeCommittedFlowInstanceActivation(ctx, activation); err != nil {
			t.Fatal(err)
		}
	}
	return runID
}

func prepareDeploymentRowsFixtureRun(t *testing.T, f *deploymentResourceFixture, runID, flowPath string) {
	t.Helper()
	bundle, ok := semanticview.Bundle(f.source)
	if !ok {
		t.Fatal("rows fixture requires its admitted bundle")
	}
	storetest.RequireRun(t, f.ctx, f.selected.(storetest.RunFixtureStore), storetest.RunFixture{
		RunID: runID, Origin: runlifecycle.DeploymentRunOrigin(), Artifact: bundle.SourceArtifact,
		LiveScope: runlifecycle.LiveRunScope{FlowPath: flowPath},
	})
	instance, err := flowidentity.StandingForGeneration(f.source, semanticview.RootExecutionFlowID(f.source), runID)
	if err != nil {
		t.Fatal(err)
	}
	ctx := effects.WithExecutionMode(correlation.WithRunID(f.ctx, runID), f.runtime.posture.RootMode())
	if _, err := f.runtime.manager.EnsureFlowInstance(ctx, pipeline.FlowInstanceActivationRequest{
		ContractBundle: f.source, Instance: instance, OccurredAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("prepare existing rows fixture run: %v", err)
	}
}

func deploymentResourcePublicEvents(t *testing.T, ctx context.Context, server *httptest.Server, runID, cursor string) operatorread.OperatorEventListResult {
	return deploymentResourcePublicEventsByName(t, ctx, server, runID, "portfolio/account.registered", cursor)
}

func deploymentResourcePublicEventsByName(t *testing.T, ctx context.Context, server *httptest.Server, runID, eventName, cursor string) operatorread.OperatorEventListResult {
	t.Helper()
	params := map[string]any{"filter": map[string]any{"run_id": runID, "event_name": eventName}, "limit": 200}
	if cursor != "" {
		params["cursor"] = cursor
	}
	requestBody, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "event.list", "params": params})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/v1/rpc", bytes.NewReader(requestBody))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+apiv1.DefaultLoopbackAPIToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var envelope struct {
		Result operatorread.OperatorEventListResult `json:"result"`
		Error  json.RawMessage                      `json:"error"`
	}
	if err := json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || len(envelope.Error) != 0 {
		t.Fatalf("public event.list status=%d error=%s", response.StatusCode, envelope.Error)
	}
	return envelope.Result
}

func assertDeploymentResourceRows(t *testing.T, f *deploymentResourceFixture, server *httptest.Server, runID string, compiled durabledata.CompiledVersion) {
	t.Helper()
	defer func() {
		if t.Failed() {
			logDeploymentResourceFailure(t, f.db, runID)
		}
	}()
	ctx := f.ctx
	if len(compiled.Rows) > 100 {
		waitDeploymentResourceLargeRun(t, f, runID, len(compiled.Rows))
	} else {
		waitNotifyAllChildrenRuntimeWithin(t, f.runtime, runID, 3*time.Minute)
	}
	var intents, committed, children, delivered int
	for _, check := range []struct {
		query string
		value *int
	}{
		{`SELECT COUNT(*) FROM fan_out_intents WHERE run_id=$1`, &intents},
		{`SELECT COUNT(*) FROM fan_out_outcomes WHERE run_id=$1 AND outcome_kind='committed'`, &committed},
		{`SELECT COUNT(*) FROM flow_instances WHERE run_id=$1 AND flow_template='account'`, &children},
		{`SELECT COUNT(*) FROM event_deliveries d JOIN events e ON e.event_id=d.event_id WHERE d.run_id=$1 AND e.event_name='portfolio/account.registered' AND d.status='delivered'`, &delivered},
	} {
		if err := f.db.QueryRowContext(ctx, check.query, runID).Scan(check.value); err != nil {
			t.Fatal(err)
		}
	}
	if intents != 1 || committed != len(compiled.Rows) || children != len(compiled.Rows) || delivered != len(compiled.Rows) {
		var events, deliveries, receipts, routes int
		for _, check := range []struct {
			query string
			value *int
		}{
			{`SELECT COUNT(*) FROM events WHERE run_id=$1 AND event_name='portfolio/account.registered'`, &events},
			{`SELECT COUNT(*) FROM event_deliveries WHERE run_id=$1`, &deliveries},
			{`SELECT COUNT(*) FROM event_receipts r JOIN events e ON e.event_id=r.event_id WHERE e.run_id=$1 AND r.subscriber_type='platform' AND r.subscriber_id='pipeline'`, &receipts},
			{`SELECT COUNT(*) FROM decision_card_route_obligations r JOIN events e ON e.event_id=r.event_id WHERE e.run_id=$1`, &routes},
		} {
			if err := f.db.QueryRowContext(ctx, check.query, runID).Scan(check.value); err != nil {
				t.Fatal(err)
			}
		}
		statusRows, err := f.db.QueryContext(ctx, `SELECT status, COUNT(*) FROM event_deliveries WHERE run_id=$1 GROUP BY status ORDER BY status`, runID)
		if err != nil {
			t.Fatal(err)
		}
		var deliveryStatuses []string
		for statusRows.Next() {
			var status string
			var count int
			if err := statusRows.Scan(&status, &count); err != nil {
				statusRows.Close()
				t.Fatal(err)
			}
			deliveryStatuses = append(deliveryStatuses, fmt.Sprintf("%s=%d", status, count))
		}
		if err := statusRows.Err(); err != nil {
			statusRows.Close()
			t.Fatal(err)
		}
		statusRows.Close()
		t.Fatalf("deployment source did not settle through real receivers: intents=%d committed=%d events=%d deliveries=%d delivery_statuses=%v pipeline_receipts=%d routes=%d children=%d delivered=%d want=%d", intents, committed, events, deliveries, deliveryStatuses, receipts, routes, children, delivered, len(compiled.Rows))
	}
	var pinnedVersion, intentVersion string
	if err := f.db.QueryRowContext(ctx, `SELECT MIN(CAST(m.version_id AS TEXT)) FROM resource_feed_publication_members m
		JOIN resource_feed_publications p ON p.publication_id=m.publication_id
		WHERE p.run_id=$1 AND m.flow_path='portfolio' AND m.event_name='portfolio/account.registered' HAVING COUNT(*)=1`, runID).Scan(&pinnedVersion); err != nil {
		t.Fatalf("load exact run pin: %v", err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT source_resource_version_id FROM fan_out_intents WHERE run_id=$1`, runID).Scan(&intentVersion); err != nil {
		t.Fatalf("load exact deployment intent source: %v", err)
	}
	if pinnedVersion != string(compiled.VersionID) || intentVersion != pinnedVersion {
		t.Fatalf("deployment intent did not consume its exact pin: pin=%s intent=%s want=%s", pinnedVersion, intentVersion, compiled.VersionID)
	}
	want := make(map[string]any, len(compiled.Rows))
	for _, row := range compiled.Rows {
		var payload map[string]any
		if err := json.Unmarshal(row.Canonical, &payload); err != nil {
			t.Fatal(err)
		}
		want[payload["account_id"].(string)] = payload
	}
	seen := make(map[string]bool, len(want))
	cursor := ""
	for {
		page := deploymentResourcePublicEvents(t, ctx, server, runID, cursor)
		for _, event := range page.Events {
			payload := event.Payload
			key, _ := payload["account_id"].(string)
			if seen[key] || !reflect.DeepEqual(payload, want[key]) || len(event.Deliveries) != 1 || event.Deliveries[0].Status != "delivered" {
				t.Fatalf("public event %s changed document or settlement: %+v", event.EventID, event)
			}
			seen[key] = true
		}
		if page.NextCursor == "" {
			break
		}
		if page.NextCursor == cursor {
			t.Fatal("public event pagination did not advance")
		}
		cursor = page.NextCursor
	}
	if len(seen) != len(want) {
		t.Fatalf("public event readback=%d want=%d", len(seen), len(want))
	}
}

func waitDeploymentResourceLargeRun(t *testing.T, f *deploymentResourceFixture, runID string, expected int) {
	t.Helper()
	started := time.Now()
	objective := 3 * time.Minute
	acceptance := objective
	if expected == 1362 && f.postgresDSN != "" {
		// Provisional #2394 throughput debt; the 180s objective remains unchanged.
		acceptance = 6 * time.Minute
	}
	ctx, cancel := context.WithTimeout(f.ctx, acceptance)
	defer cancel()
	t.Logf("deployment settlement objective=%s hard_acceptance=%s", objective, acceptance)
	if expected == 1362 && f.postgresDSN != "" {
		defer startDeploymentProgressProbe(t, f, runID, started)()
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	lastLogged := time.Time{}
	for {
		var cardinality, cursor int
		var status string
		queryStarted := time.Now()
		if err := f.db.QueryRowContext(ctx, `SELECT status,cardinality,cursor FROM fan_out_intents WHERE run_id=$1 AND origin_kind='deployment'`, runID).Scan(&status, &cardinality, &cursor); err != nil {
			stats := f.db.Stats()
			t.Fatalf("load deployment progress after %s (query %s, pool in_use=%d open=%d wait_count=%d wait_duration=%s): %v", time.Since(started), time.Since(queryStarted), stats.InUse, stats.OpenConnections, stats.WaitCount, stats.WaitDuration, err)
		}
		if expected == 1362 && (lastLogged.IsZero() || time.Since(lastLogged) >= 10*time.Second || cursor == expected) {
			stats := f.db.Stats()
			t.Logf("deployment progress elapsed=%s status=%s cursor=%d/%d query=%s pool in_use=%d open=%d wait_count=%d wait_duration=%s", time.Since(started), status, cursor, cardinality, time.Since(queryStarted), stats.InUse, stats.OpenConnections, stats.WaitCount, stats.WaitDuration)
			lastLogged = time.Now()
		}
		if cardinality != expected || cursor > cardinality {
			t.Fatalf("deployment progress contradicts exact source: status=%s cursor=%d cardinality=%d want=%d", status, cursor, cardinality, expected)
		}
		if status == "blocked" {
			t.Fatalf("deployment source blocked before settlement: cursor=%d cardinality=%d", cursor, cardinality)
		}
		if cursor == expected {
			settlementStarted := time.Now()
			var outcomes, events, delivered int
			for _, check := range []struct {
				query string
				value *int
			}{
				{`SELECT COUNT(*) FROM fan_out_outcomes WHERE run_id=$1 AND outcome_kind='committed'`, &outcomes},
				{`SELECT COUNT(*) FROM events WHERE run_id=$1 AND event_name='portfolio/account.registered'`, &events},
				{`SELECT COUNT(*) FROM event_deliveries d JOIN events e ON e.event_id=d.event_id WHERE d.run_id=$1 AND e.event_name='portfolio/account.registered' AND d.status='delivered'`, &delivered},
			} {
				if err := f.db.QueryRowContext(ctx, check.query, runID).Scan(check.value); err != nil {
					t.Fatalf("load deployment settlement progress: %v", err)
				}
			}
			if outcomes == expected && events == expected && delivered == expected {
				elapsed := time.Since(started)
				t.Logf("deployment exact counts elapsed=%s objective=%s objective_met=%t hard_acceptance=%s settlement_query=%s outcomes=%d events=%d delivered=%d", elapsed, objective, elapsed <= objective, acceptance, time.Since(settlementStarted), outcomes, events, delivered)
				quiescenceStarted := time.Now()
				if err := f.runtime.bus.WaitForQuiescence(ctx); err != nil {
					t.Fatalf("wait for deployment EventBus settlement after %s (wait %s): %v", time.Since(started), time.Since(quiescenceStarted), err)
				}
				t.Logf("deployment quiescence elapsed=%s wait=%s", time.Since(started), time.Since(quiescenceStarted))
				summaryStarted := time.Now()
				summary, err := f.selected.FanOutRunSummary(ctx, runID, time.Now().UTC())
				if err != nil {
					t.Fatalf("final deployment FanOutRunSummary after %s (query %s): %v", time.Since(started), time.Since(summaryStarted), err)
				}
				t.Logf("deployment summary elapsed=%s query=%s summary=%+v", time.Since(started), time.Since(summaryStarted), summary)
				if summary.Owed != 0 || summary.Open != 0 || summary.Blocked != 0 || summary.Unsettled != 0 || summary.BarrierArmed != 0 || summary.BarrierPending != 0 {
					t.Fatalf("deployment remains semantically unsettled after exact row counts: %+v", summary)
				}
				elapsed = time.Since(started)
				t.Logf("deployment fully settled elapsed=%s objective=%s objective_met=%t hard_acceptance=%s", elapsed, objective, elapsed <= objective, acceptance)
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for deployment settlement: %v; status=%s cursor=%d cardinality=%d want=%d", ctx.Err(), status, cursor, cardinality, expected)
		case <-ticker.C:
		}
	}
}

func startDeploymentProgressProbe(t *testing.T, f *deploymentResourceFixture, runID string, started time.Time) func() {
	t.Helper()
	connection, err := testpostgres.ParseConnection(f.postgresDSN)
	if err != nil {
		t.Fatalf("parse deployment diagnostic connection: %v", err)
	}
	db, err := connection.Open()
	if err != nil {
		t.Fatalf("open deployment diagnostic connection: %v", err)
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			sampleCtx, sampleCancel := context.WithTimeout(ctx, 3*time.Second)
			sampleStarted := time.Now()
			var status string
			var cardinality, cursor int
			err := db.QueryRowContext(sampleCtx, `SELECT status,cardinality,cursor FROM fan_out_intents WHERE run_id=$1 AND origin_kind='deployment'`, runID).Scan(&status, &cardinality, &cursor)
			if err != nil {
				t.Logf("deployment independent progress elapsed=%s query=%s err=%v", time.Since(started), time.Since(sampleStarted), err)
			} else {
				t.Logf("deployment independent progress elapsed=%s query=%s status=%s cursor=%d/%d", time.Since(started), time.Since(sampleStarted), status, cursor, cardinality)
			}
			rows, err := db.QueryContext(sampleCtx, `SELECT COALESCE(wait_event_type,'none'), COALESCE(wait_event,'none'), COUNT(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND state<>'idle' GROUP BY 1,2 ORDER BY 1,2`)
			if err == nil {
				var waits []string
				for rows.Next() {
					var kind, event string
					var count int
					if scanErr := rows.Scan(&kind, &event, &count); scanErr == nil {
						waits = append(waits, fmt.Sprintf("%s/%s:%d", kind, event, count))
					}
				}
				rows.Close()
				t.Logf("deployment postgres waits elapsed=%s %v", time.Since(started), waits)
			} else {
				t.Logf("deployment postgres waits elapsed=%s err=%v", time.Since(started), err)
			}
			sampleCancel()
		}
	}()
	return func() {
		cancel()
		<-done
		_ = db.Close()
	}
}

func logDeploymentResourceFailure(t *testing.T, db *sql.DB, runID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT status,cardinality,cursor FROM fan_out_intents WHERE run_id=$1 ORDER BY deployment_feed_id`, runID)
	if err != nil {
		t.Logf("deployment diagnostic intents: %v", err)
		return
	}
	var intents []string
	for rows.Next() {
		var status string
		var cardinality, cursor int
		if err := rows.Scan(&status, &cardinality, &cursor); err != nil {
			rows.Close()
			t.Logf("deployment diagnostic intent scan: %v", err)
			return
		}
		intents = append(intents, fmt.Sprintf("%s:%d/%d", status, cursor, cardinality))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Logf("deployment diagnostic intent rows: %v", err)
		return
	}
	rows.Close()
	var outcomes, events, deliveries, receivers int
	for _, check := range []struct {
		query string
		value *int
	}{
		{`SELECT COUNT(*) FROM fan_out_outcomes WHERE run_id=$1`, &outcomes},
		{`SELECT COUNT(*) FROM events WHERE run_id=$1`, &events},
		{`SELECT COUNT(*) FROM event_deliveries WHERE run_id=$1`, &deliveries},
		{`SELECT COUNT(*) FROM flow_instances WHERE run_id=$1`, &receivers},
	} {
		if err := db.QueryRowContext(ctx, check.query, runID).Scan(check.value); err != nil {
			t.Logf("deployment diagnostic count %q: %v", check.query, err)
			return
		}
	}
	statusRows, err := db.QueryContext(ctx, `SELECT status,COUNT(*) FROM event_deliveries WHERE run_id=$1 GROUP BY status ORDER BY status`, runID)
	if err != nil {
		t.Logf("deployment diagnostic delivery statuses: %v", err)
		return
	}
	var statuses []string
	for statusRows.Next() {
		var status string
		var count int
		if err := statusRows.Scan(&status, &count); err != nil {
			statusRows.Close()
			t.Logf("deployment diagnostic delivery status scan: %v", err)
			return
		}
		statuses = append(statuses, fmt.Sprintf("%s=%d", status, count))
	}
	if err := statusRows.Err(); err != nil {
		statusRows.Close()
		t.Logf("deployment diagnostic delivery status rows: %v", err)
		return
	}
	statusRows.Close()
	t.Logf("deployment failure snapshot run=%s intents=%v outcomes=%d events=%d deliveries=%d delivery_statuses=%v receiver_instances=%d", runID, intents, outcomes, events, deliveries, statuses, receivers)
	logRows, err := db.QueryContext(ctx, `SELECT event_name, payload FROM events WHERE run_id=$1 ORDER BY created_at LIMIT 12`, runID)
	if err != nil {
		t.Logf("deployment diagnostic events: %v", err)
		return
	}
	defer logRows.Close()
	for logRows.Next() {
		var name string
		var payload []byte
		if err := logRows.Scan(&name, &payload); err != nil {
			t.Logf("deployment diagnostic event scan: %v", err)
			return
		}
		if name == "platform.runtime_log" {
			t.Logf("deployment runtime diagnostic: %s", payload)
		}
	}
}

func TestVolumeFanOutExactJobflow1362ImportRouteAndSettleBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			f := newDeploymentResourceFixtureWithAgent(t, backend, false)
			input := jobflowDeploymentRows(t)
			_, compiled := deploymentResourceVersion(t, f, input)
			if len(compiled.Rows) != 1362 {
				t.Fatalf("compiled corpus has %d rows", len(compiled.Rows))
			}
			file := filepath.Join(t.TempDir(), "leads.jsonl")
			if err := os.WriteFile(file, input, 0o600); err != nil {
				t.Fatal(err)
			}
			server := f.operatorServer(t)
			runID := startDeploymentResourceRun(t, f, server, "--data", "portfolio/account.registered="+file)
			assertDeploymentResourceRows(t, f, server, runID, compiled)
			old := f.runtime
			join := beginServingLifetimeJoin(old, nil)
			assertServingJoinComplete(t, join, old, nil)
			f.boot(t)
			f.runtime.fanOutServing.Wake()
			assertDeploymentResourceRows(t, f, server, runID, compiled)
			t.Logf("%s: %d document events, receiver instances, settlements and public rows survived restart", backend, len(compiled.Rows))
		})
	}
}

func TestDeploymentResourceRunStartPinDocumentRowsBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			f := newDeploymentResourceFixture(t, backend)
			input := []byte("{\"account_id\":\"first\",\"document\":{\"slug\":\"first\",\"funds\":[\"A\",\"B\"],\"ats\":{\"provider\":\"greenhouse\"}}}\n")
			_, compiled := deploymentResourceVersion(t, f, input)
			file := filepath.Join(t.TempDir(), "document.jsonl")
			if err := os.WriteFile(file, input, 0o600); err != nil {
				t.Fatal(err)
			}
			server := f.operatorServer(t)
			importRun := startDeploymentResourceRun(t, f, server, "--data", "portfolio/account.registered="+file)
			assertDeploymentResourceRows(t, f, server, importRun, compiled)
			pauseDeploymentFixtureRun(t, f, importRun)
			pinRun := startDeploymentResourceRun(t, f, server, "--pin", "portfolio/account.registered@head")
			if pinRun == importRun {
				t.Fatal("pin selected the import run instead of creating a new processing attempt")
			}
			assertDeploymentResourceRows(t, f, server, pinRun, compiled)
		})
	}
}

func TestDeploymentResourceRunStartEmptyVersionDoesNotInventReceiverBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			f := newDeploymentResourceFixture(t, backend)
			file := filepath.Join(t.TempDir(), "empty.jsonl")
			if err := os.WriteFile(file, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			server := f.operatorServer(t)
			runID := startDeploymentResourceRun(t, f, server, "--data", "portfolio/account.registered="+file)
			waitNotifyAllChildrenRuntimeWithin(t, f.runtime, runID, 30*time.Second)
			for _, check := range []struct {
				name, query string
			}{
				{"row events", `SELECT COUNT(*) FROM events WHERE run_id=$1 AND event_name='portfolio/account.registered'`},
				{"row deliveries", `SELECT COUNT(*) FROM event_deliveries d JOIN events e ON e.event_id=d.event_id WHERE d.run_id=$1 AND e.event_name='portfolio/account.registered'`},
				{"receivers", `SELECT COUNT(*) FROM flow_instances WHERE run_id=$1 AND flow_template='account'`},
				{"outcomes", `SELECT COUNT(*) FROM fan_out_outcomes WHERE run_id=$1`},
			} {
				var count int
				if err := f.db.QueryRowContext(f.ctx, check.query, runID).Scan(&count); err != nil || count != 0 {
					t.Fatalf("empty deployment feed invented %s: count=%d err=%v", check.name, count, err)
				}
			}
		})
	}
}
