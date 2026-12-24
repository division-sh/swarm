package runforkexecution

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/packartifact"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"

	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	"github.com/google/uuid"
)

func TestExecuteSelectedContractRunForkExecutesOrReusesLoopActivityThroughRuntimeContainer(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			runSelectedContractActivityForkCases(t, newActivityForkFixture(t, backend))
		})
	}
}

func runSelectedContractActivityForkCases(t *testing.T, fixture activityForkFixture) {
	selected := fixture.owner.ports.fork
	ctx := runForkTestContext(t)
	ctx, bindErr := startupownership.WithProcessMutationAuthority(ctx, fixture.owner.ports.contexts.capability)
	if bindErr != nil {
		t.Fatal(bindErr)
	}

	var connectorCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		connectorCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":"fork-result"}`))
	}))
	t.Cleanup(server.Close)

	tests := []selectedContractActivityForkCase{
		{
			name:            "owed HTTP without settled source evidence refuses before a child call",
			method:          http.MethodPost,
			resultEventType: "flow_a/connector.succeeded",
			wantError:       "has no recorded attempt evidence for fork reuse",
		},
		{
			name:                  "recorded GET returns its exact result without a child call",
			method:                http.MethodGet,
			sourceAttemptStatus:   "succeeded",
			resultEventType:       "flow_a/connector.succeeded",
			wantForkAttemptStatus: "succeeded",
		},
		{
			name:                  "succeeded write publishes recorded result",
			method:                http.MethodPost,
			sourceAttemptStatus:   "succeeded",
			resultEventType:       "flow_a/connector.succeeded",
			wantForkAttemptStatus: "succeeded",
		},
		{
			name:                  "failed write publishes recorded typed failure",
			method:                http.MethodPost,
			sourceAttemptStatus:   "failed",
			resultEventType:       "flow_a/connector.failed",
			failureClass:          string(runtimefailures.ClassDependencyUnavailable),
			failureCode:           "provider_unavailable",
			wantForkAttemptStatus: "failed",
		},
		{
			name:                  "uncertain write stays uncertain and publishes outcome-uncertain failure",
			method:                http.MethodPost,
			sourceAttemptStatus:   "uncertain",
			resultEventType:       "flow_a/connector.failed",
			failureClass:          string(runtimefailures.ClassOutcomeUncertain),
			failureCode:           "activity_provider_outcome_uncertain",
			wantForkAttemptStatus: "uncertain",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			selection := runfork.RunForkContractSelection{Mode: "selected_contracts"}
			loaded := selectedContractActivityDeclaredSource(t, server.URL, tt.method, selection)
			activityNode := mustRunForkNode("flow_a", "test-node")
			beforeCalls := connectorCalls.Load()
			sourceRunID := uuid.NewString()
			entityID := flowidentity.EntityID("flow_a")
			initiatingEventID := uuid.NewString()
			at := time.Now().UTC().Truncate(time.Microsecond)
			activation, err := loopruntime.New(sourceRunID, entityID, "flow_a", "revision", "revision_id", uuid.NewString(), "review", 3, at.Add(-time.Minute))
			if err != nil {
				t.Fatalf("create source loop activation: %v", err)
			}
			sourceGeneration := activation.Generation()
			sourceFact := activityidentity.Fact{
				RunID: sourceRunID, SourceEventID: initiatingEventID, EntityID: entityID,
				Owner: activityidentity.MustNodeOwner(activityNode), ExecutionFlowID: "flow_a", HandlerEventKey: "review.requested",
				ActivityID: "connector", Tool: "provider.connector", Attempt: 1,
				RevisionID: sourceGeneration.RevisionID,
			}
			sourceRequestEventID := activityidentity.RequestEventID(sourceFact)
			routingSource := eventtest.StaticFlowRoutingSource("flow_a", "flow_a", entityID)
			activityRoute := events.DeliveryRoute{
				Recipient: events.MustNodeDeliveryRecipient(activityNode),
				Target:    events.MustExistingEntityTarget(events.RouteIdentity{FlowID: "flow_a", FlowInstance: "flow_a", EntityID: entityID}),
			}
			requestPayload := selectedContractActivityRequestPayload{
				ActivityID: "connector", Tool: "provider.connector", Input: map[string]any{"value": "x"},
				SuccessEvent: "flow_a/connector.succeeded", FailureEvent: "flow_a/connector.failed",
				EntityID: entityID, FlowInstance: "flow_a",
				NodeID: activityidentity.MustNodeOwner(activityNode).Key(), FlowID: "flow_a", HandlerEventKey: "review.requested",
				SourceEventID: initiatingEventID, SourceRunID: sourceRunID,
				Generation: sourceGeneration, LoopStage: "review",
			}
			sourceEvent := fixture.seedSource(t, ctx, loaded, sourceRunID, entityID, sourceRequestEventID, at, activityRoute, routingSource, requestPayload)
			seedSelectedContractActivityLoop(t, ctx, fixture, loaded, sourceEvent, entityID, activation, at)
			fixture.capture(t, ctx, sourceRunID)
			if tt.sourceAttemptStatus != "" {
				seedSelectedContractActivityAttempt(t, ctx, selected, sourceFact, sourceGeneration, tt.sourceAttemptStatus, tt.resultEventType, tt.failureClass, tt.failureCode, at)
			}
			sourceBefore := readActivityForkSourceEvidence(t, selected, sourceRunID, entityID, sourceRequestEventID)
			if sourceBefore.AttemptStatus != tt.sourceAttemptStatus {
				t.Fatalf("source journal observation status=%q want=%q", sourceBefore.AttemptStatus, tt.sourceAttemptStatus)
			}
			var refusedBefore map[string]int
			if tt.wantError != "" {
				refusedBefore, err = storetest.ReadSelectedSourceRefusalStorage(ctx, selected, sourceRunID, sourceRequestEventID)
				if err != nil {
					t.Fatalf("read pre-fork rollback evidence: %v", err)
				}
				for name, count := range refusedBefore {
					if count != 0 {
						t.Fatalf("source already has %s=%d before refused fork", name, count)
					}
				}
			}

			descriptors, err := runtimepkg.AuthorActivityEventDescriptors(loaded.Source)
			if err != nil {
				t.Fatalf("project activity event descriptors: %v", err)
			}
			if !selectedContractActivityDescriptorExists(descriptors, tt.resultEventType) {
				t.Fatalf("selected activity source has no descriptor for %s: %#v", tt.resultEventType, descriptors)
			}
			loader := &fakeSelectedContractSourceLoader{loaded: loaded}
			request := SelectedContractExecutionRequest{
				SourceRunID: sourceRunID, At: sourceRequestEventID, Owner: fixture.owner,
				SourceLoader: loader, ContractSelection: selection,
				AgentRuntime: SelectedContractAgentRuntimeOptions{ProcessCapability: fixture.owner.ports.contexts.capability},
			}
			var result SelectedContractExecutionResult
			if tt.wantError != "" {
				result, err = executeLiveSelectedContractRunFork(ctx, request)
			} else {
				result, err = q1ExecuteSelectedPhaseComponent(t, ctx, request)
			}
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) || connectorCalls.Load() != beforeCalls || result.Activation.Activated {
					t.Fatalf("unsupported root executed: calls=%d result=%+v err=%v", connectorCalls.Load()-beforeCalls, result, err)
				}
				if after := readActivityForkSourceEvidence(t, selected, sourceRunID, entityID, sourceRequestEventID); !reflect.DeepEqual(sourceBefore, after) {
					t.Fatal("refused fork changed source state, request or activity evidence")
				}
				refusedAfter, err := storetest.ReadSelectedSourceRefusalStorage(ctx, selected, sourceRunID, sourceRequestEventID)
				if err != nil {
					t.Fatalf("read refused fork storage: %v", err)
				}
				// Failure retains the materialized run/binding tombstone, but no
				// executable child input or source mutation may survive cleanup.
				for name, before := range refusedBefore {
					want := before
					if name == "fork_runs" || name == "selected_contract_bindings" {
						want++
					}
					if refusedAfter[name] != want {
						t.Fatalf("refused fork %s=%d want=%d; before=%#v after=%#v", name, refusedAfter[name], want, refusedBefore, refusedAfter)
					}
				}
				if sourceStatus, err := storetest.ReadRunStatusStorage(ctx, selected, sourceRunID); err != nil || sourceStatus != "running" {
					t.Fatalf("refused fork changed source run: status=%q err=%v", sourceStatus, err)
				}
				child, err := storetest.ReadSelectedForkExecutableCardinality(ctx, selected, result.Materialization.ForkRunID)
				if err != nil || child["run_status"] != "cancelled" {
					t.Fatalf("refused fork did not retain its cancelled tombstone: child=%#v err=%v", child, err)
				}
				for _, name := range []string{"events", "entity_state", "timers", "readiness", "execution_lineage", "deliveries"} {
					if child[name] != "0" {
						t.Fatalf("refused fork retained executable %s=%s: %#v", name, child[name], child)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("ExecuteSelectedContractRunFork: %v", err)
			}
			if got := connectorCalls.Load() - beforeCalls; got != tt.wantConnectorCalls {
				t.Fatalf("connector calls = %d, want %d", got, tt.wantConnectorCalls)
			}
			forkEventID := waitSelectedContractActivityInputAccounting(t, ctx, fixture, result, sourceEvent.ID())
			forkRequest := loadSelectedContractActivityRequest(t, selected, result.Materialization.ForkRunID, forkEventID)
			wantGeneration, err := loopruntime.ForkGeneration(sourceGeneration, result.Materialization.ForkRunID, entityID)
			if err != nil || !forkRequest.Generation.Equal(wantGeneration) {
				t.Fatalf("full child generation=%#v want=%#v err=%v", forkRequest.Generation, wantGeneration, err)
			}
			if forkRequest.SourceRunID != result.Materialization.ForkRunID || forkRequest.SourceEventID != forkEventID || !forkRequest.Generation.Valid() || forkRequest.Generation.RevisionID == sourceGeneration.RevisionID {
				t.Fatalf("fork request identity = %#v, source generation = %#v", forkRequest, sourceGeneration)
			}
			forkFact := activityidentity.Fact{
				RunID: result.Materialization.ForkRunID, SourceEventID: forkRequest.SourceEventID,
				ParentEventID: forkRequest.ParentEventID, EntityID: entityID,
				Owner: activityidentity.MustNodeOwner(activityNode), ExecutionFlowID: "flow_a",
				HandlerEventKey: "review.requested", ActivityID: "connector",
				Tool: "provider.connector", Attempt: 1, RevisionID: forkRequest.Generation.RevisionID,
			}
			forkRequestEventID := activityidentity.RequestEventID(forkFact)
			forkResultEventID := activityidentity.ResultEventID(forkFact, tt.resultEventType)
			if forkRequestEventID == sourceRequestEventID || forkResultEventID == activityidentity.ResultEventID(sourceFact, tt.resultEventType) {
				t.Fatalf("fork activity reused source identity: request=%s result=%s", forkRequestEventID, forkResultEventID)
			}

			forkAttemptCount, err := storetest.CountActivityForkAttemptStorage(ctx, selected, forkRequestEventID)
			if err != nil {
				t.Fatalf("count fork attempts: %v", err)
			}
			if forkAttemptCount != 1 {
				t.Fatalf("fork activity attempts = %d, want 1", forkAttemptCount)
			}
			assertSelectedContractForkActivityAttempt(t, selected, forkRequestEventID, result.Materialization.ForkRunID, forkResultEventID, forkRequest.Generation, tt)

			published := loadSelectedContractActivityResult(t, selected, result.Materialization.ForkRunID, forkResultEventID, tt.resultEventType)
			if count, err := storetest.CountRunNamedEventStorage(ctx, selected, result.Materialization.ForkRunID, tt.resultEventType); err != nil || count != 1 {
				t.Fatalf("child result publication count=%d want=1 err=%v", count, err)
			}
			if published["revision_id"] != forkRequest.Generation.RevisionID {
				t.Fatalf("published revision_id = %#v, want %s", published["revision_id"], forkRequest.Generation.RevisionID)
			}
			if tt.failureClass != "" {
				failure, _ := published["failure"].(map[string]any)
				detail, _ := failure["detail"].(map[string]any)
				if failure["class"] != tt.failureClass || detail["code"] != tt.failureCode {
					t.Fatalf("published failure = %#v, want class=%s code=%s", failure, tt.failureClass, tt.failureCode)
				}
			} else if output, ok := published["result"].(map[string]any); !ok || output["value"] != "recorded-result" {
				t.Fatalf("child did not return the recorded business result: %#v", published)
			}
			original, err := semanticview.CompileOriginalLoopCarriage(loaded.Source)
			if err != nil {
				t.Fatal(err)
			}
			sourcePlan, err := fixture.owner.ports.fork.PlanRunFork(ctx, runfork.RunForkPlanRequest{SourceRunID: sourceRunID, At: sourceRequestEventID})
			if err != nil {
				t.Fatal(err)
			}
			original, err = retainOriginalActivityHistory(ctx, loader, original, sourcePlan)
			if err != nil {
				t.Fatal(err)
			}
			reloaded, err := fixture.owner.ports.replay.LoadRunForkSelectedContractSourceEvents(ctx, sourceRunID, result.Materialization.ForkRunID, []string{sourceRequestEventID}, original, loaded.RootedSource.Admission())
			if err != nil || len(reloaded) != 1 || reloaded[0].SourceEventID != sourceRequestEventID {
				t.Fatalf("exact child lost bound source preparation: count=%d err=%v", len(reloaded), err)
			}
			rejected, refusal := fixture.owner.ports.replay.LoadRunForkSelectedContractSourceEvents(ctx, sourceRunID, sourceRunID, []string{sourceRequestEventID}, original, loaded.RootedSource.Admission())
			if !errors.Is(refusal, sql.ErrNoRows) || len(rejected) != 0 {
				t.Fatalf("original source gained the selected child's binding: count=%d refusal=%v", len(rejected), refusal)
			}
			repeated := loadSelectedContractActivityRequest(t, selected, result.Materialization.ForkRunID, forkEventID)
			if !reflect.DeepEqual(forkRequest, repeated) {
				t.Fatalf("repeat persisted request read changed correspondence: %#v want=%#v", repeated, forkRequest)
			}
			if after := readActivityForkSourceEvidence(t, selected, sourceRunID, entityID, sourceRequestEventID); !reflect.DeepEqual(sourceBefore, after) {
				t.Fatalf("child execution/preparation changed source evidence\nbefore=%#v\nafter=%#v", sourceBefore, after)
			}
			repeatedAttempts, err := storetest.CountActivityForkAttemptStorage(ctx, selected, forkRequestEventID)
			if err != nil || repeatedAttempts != forkAttemptCount || connectorCalls.Load()-beforeCalls != tt.wantConnectorCalls {
				t.Fatalf("repeat preparation duplicated activity effects: attempts=%d calls=%d err=%v", repeatedAttempts, connectorCalls.Load()-beforeCalls, err)
			}
		})
	}
}

// The source state and activity journal are explicit fixtures. Fork admission,
// materialization, runtime execution, connector calls and final publication are real.
type activityForkFixture struct {
	owner       SelectedContractExecutionOwner
	live        bool
	freshInput  bool
	prepareRoot func(context.Context, pipeline.FlowInstanceActivationRequest) (pipeline.FlowInstanceActivationPlan, error)
}

type activityForkSourceEvidence = storetest.ActivityForkSourceStorage

func readActivityForkSourceEvidence(t *testing.T, selected any, runID, entityID, requestID string) activityForkSourceEvidence {
	t.Helper()
	out, err := storetest.ReadActivityForkSourceStorage(context.Background(), selected, runID, entityID, requestID)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func newActivityForkFixture(t *testing.T, backend string) activityForkFixture {
	t.Helper()
	switch backend {
	case "sqlite":
		selected := storetest.StartSQLiteRuntimeStore(t)
		return activityForkFixture{owner: selectedContractSQLiteExecutionOwnerForTest(t, selected)}
	case "postgres":
		selected := storetest.StartPostgresRuntimeStore(t)
		return activityForkFixture{owner: selectedContractExecutionOwnerForTest(t, selected)}
	default:
		t.Fatalf("unknown activity proof backend %q", backend)
		return activityForkFixture{}
	}
}

func (f activityForkFixture) seedSource(t *testing.T, ctx context.Context, loaded LoadedSelectedContractSource, runID, entityID, eventID string, at time.Time, route events.DeliveryRoute, source events.RoutingSource, request selectedContractActivityRequestPayload) events.Event {
	t.Helper()
	envelope := events.EnvelopeForSourceRoute(events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, entityID), "flow_a"), source.Route())
	ctx = runtimecorrelation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact)
	ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(runForkTestRuntimeInstanceID, loaded.SourceArtifactFact.BundleHash()))
	artifact := selectedExecutionSourceArtifact(t, loaded.SourceArtifactFact.BundleHash())
	ctx = originalSelectedFixtureContext(t, ctx, any(f.owner.ports.fork).(startupownership.Store))
	run := storetest.RunFixture{
		Origin: storetest.ScenarioSetupOrigin(), RunID: runID, StartedAt: at.Add(-time.Minute), BundleHash: loaded.SourceArtifactFact.BundleHash(), Artifact: artifact,
	}
	if f.live {
		run.Origin, run.LiveScope = runlifecycle.DeploymentRunOrigin(), runlifecycle.LiveRunScope{FlowPath: "."}
	}
	storetest.RequireRun(t, ctx, f.owner.ports.fork.(storetest.RunFixtureStore), run)
	payload, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	selected := f.owner.ports.fork
	admitter := runtimepkg.NewRuntimePayloadAdmitter(nil, loaded.Source, loaded.SourceArtifactFact)
	parentPayload, err := json.Marshal(map[string]any{"revision_id": request.Generation.RevisionID})
	if err != nil {
		t.Fatal(err)
	}
	parent := eventtest.ExistingRunRootIngressWithRoutingSource(request.SourceEventID, "flow_a/review.requested", "source-runtime", "", parentPayload, 0, runID, envelope, source, at.Add(-time.Microsecond))
	parentAdmission, err := admitter(ctx, parent, events.EventPayloadProducer(parent, "flow_a"))
	if err != nil {
		t.Fatalf("admit source activity cause: %v", err)
	}
	parent, err = events.ApplyPayloadAdmission(parent, parentAdmission)
	if err != nil {
		t.Fatal(err)
	}
	var parentRoutes []events.DeliveryRoute
	if f.freshInput {
		parentRoutes = []events.DeliveryRoute{route}
	}
	storetest.CommitSemanticEventWithRoutes(t, ctx, selected, parent, parentRoutes, pipelineobligation.ScopeSubscribed)
	root := flowidentity.Stored(loaded.Source, semanticview.RootExecutionFlowID(loaded.Source), runID, runID, runID, "")
	child, err := flowidentity.KeylessChild(loaded.Source, root, "flow_a")
	if err != nil || child.EntityID != entityID {
		t.Fatalf("activity fixture child identity: %+v err=%v", child, err)
	}
	ctx = effects.WithExecutionMode(runtimecorrelation.WithRunID(ctx, runID), executionmode.Live)
	command := selectedExecutionSourceFlowCommand(t, ctx, loaded, parent, root)
	childCommand := selectedExecutionSourceFlowCommand(t, ctx, loaded, parent, child)
	if f.prepareRoot != nil {
		plan, err := f.prepareRoot(ctx, pipeline.FlowInstanceActivationRequest{ContractBundle: loaded.Source, Instance: root, TriggerEvent: parent, OccurredAt: parent.CreatedAt()})
		if err != nil {
			t.Fatalf("prepare authored agent topology: %v", err)
		}
		if f.freshInput {
			// The root needs its real gate. The child is seeded separately with
			// a loop already in review, not a pending construction entry.
			command.Plan = plan
			childCommand.Plan.CreatingInput = plan.Children[0].CreatingInput
			command.Plan.Children = nil
		} else {
			command.Plan.Readiness = plan.Readiness
			command.Plan.Instance.RuntimeReadiness = &command.Plan.Readiness
		}
	}
	command.Plan.Children = append(command.Plan.Children, childCommand.Plan)
	committed, err := selected.(runtimebus.FlowInstanceActivationCommitOwner).CommitFlowInstanceActivation(ctx, command)
	if err != nil || !committed.Acknowledged || !committed.Created || len(committed.Children) != 1 || !committed.Children[0].Created || !committed.Children[0].Acknowledged {
		t.Fatalf("construct activity source tree: committed=%+v err=%v", committed, err)
	}
	if f.freshInput {
		return parent
	}
	producer, err := events.NewProducerIdentity(events.EventProducerPlatform, "workflow-runtime")
	if err != nil {
		t.Fatal(err)
	}
	event := eventtest.ChildForProducerWithRoutingSource(eventID, "platform.activity_requested", producer, "", payload, request.ChainDepth+1,
		events.EventLineage{RunID: runID, ParentEventID: parent.ID(), ExecutionMode: executionmode.Live}, envelope, source, at)
	admission, err := admitter(ctx, event, events.EventPayloadProducer(event, "flow_a"))
	if err != nil {
		t.Fatalf("admit source activity request: %v", err)
	}
	event, err = events.ApplyPayloadAdmission(event, admission)
	if err != nil {
		t.Fatal(err)
	}
	storetest.CommitSemanticEventWithRoutes(t, ctx, selected, event, []events.DeliveryRoute{route}, pipelineobligation.ScopeSubscribed)
	return event
}

func (f activityForkFixture) capture(t *testing.T, ctx context.Context, runID string) {
	t.Helper()
	ctx, err := startupownership.WithProcessMutationAuthority(ctx, f.owner.ports.contexts.capability)
	if err != nil {
		t.Fatal(err)
	}
	captureSelectedExecutionSourceRevision(t, ctx, f.owner.ports.fork, runID)
}

func waitSelectedContractActivityInputAccounting(t *testing.T, ctx context.Context, fixture activityForkFixture, result SelectedContractExecutionResult, sourceRequestID string) string {
	t.Helper()
	if result.Materialization.ForkRunID == "" || result.SelectedContractExecutionAdmission == nil || result.ForkLocalRuntimeContainer == nil {
		t.Fatalf("selected input lacks its exact native child and execution admission: %+v", result)
	}
	id := activityidentity.ForkLineageEventID(result.Materialization.ForkRunID, sourceRequestID)
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	reader, ok := fixture.owner.ports.fork.(runtimebus.PreparedPublishEventReader)
	if !ok {
		t.Fatal("activity fixture lost its original native publication reader")
	}
	var last storetest.LatestPipelineReceiptStorage
	for {
		var err error
		last, err = storetest.ReadLatestPlatformPipelineReceiptStorage(wait, fixture.owner.ports.fork, id)
		if err != nil {
			t.Fatalf("read exact child input receipt: %+v/%v", last, err)
		}
		if last.Found {
			if last.Outcome != "success" || (len(last.Failure) != 0 && string(last.Failure) != "null") {
				t.Fatalf("child activity accounting did not succeed: %+v", last)
			}
			prepared, found, err := reader.LoadPreparedPublishEvent(wait, id)
			if err != nil || !found || prepared.Event.Event().RunID() != result.Materialization.ForkRunID || len(prepared.DeliveryRoutes) != 0 {
				t.Fatalf("committed platform-consumed input disappeared or gained receiver routes: found=%t routes=%d error=%v", found, len(prepared.DeliveryRoutes), err)
			}
			lineage, bound := prepared.Event.Event().SelectedForkLineage()
			if !bound || lineage.SourceEventID() != sourceRequestID {
				t.Fatalf("committed child input has wrong source lineage: %+v", lineage)
			}
			if count, err := storetest.ReadLifecycleEventCardinality(wait, fixture.owner.ports.fork, result.Materialization.ForkRunID, "platform.activity_requested"); err != nil || count != 1 {
				t.Fatalf("child executed input cardinality=%d want=1 error=%v", count, err)
			}
			return id
		}
		select {
		case <-wait.Done():
			t.Fatalf("real child input never settled: last=%+v cause=%v", last, context.Cause(wait))
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func selectedContractActivityDescriptorExists(descriptors []runtimeauthoractivity.EventDescriptor, eventType string) bool {
	for _, descriptor := range descriptors {
		if descriptor.EventType == eventType {
			return true
		}
	}
	return false
}

type selectedContractActivityForkCase struct {
	name                  string
	method                string
	sourceAttemptStatus   string
	resultEventType       string
	failureClass          string
	failureCode           string
	wantConnectorCalls    int64
	wantForkAttemptStatus string
	wantError             string
}

type selectedContractActivityRequestPayload struct {
	ActivityID      string                       `json:"activity_id"`
	Tool            string                       `json:"tool"`
	Input           map[string]any               `json:"input"`
	SuccessEvent    string                       `json:"success_event"`
	FailureEvent    string                       `json:"failure_event"`
	EntityID        string                       `json:"entity_id"`
	NodeID          string                       `json:"node_id"`
	FlowID          string                       `json:"flow_id"`
	FlowInstance    string                       `json:"flow_instance"`
	HandlerEventKey string                       `json:"handler_event_key"`
	SourceEventID   string                       `json:"source_event_id"`
	SourceRunID     string                       `json:"source_run_id"`
	SourceTaskID    string                       `json:"source_task_id"`
	ParentEventID   string                       `json:"parent_event_id"`
	ChainDepth      int                          `json:"chain_depth"`
	Generation      attemptgeneration.Generation `json:"loop_generation,omitempty"`
	LoopStage       string                       `json:"loop_stage,omitempty"`
}

func selectedContractActivitySource(serverURL string, effectClass runtimecontracts.ActivityEffectClass) semanticview.Source {
	return selectedContractActivitySourceWithMode(serverURL, effectClass, runtimecontracts.FlowModeStatic)
}

func selectedContractActivityDeclaredSource(t *testing.T, serverURL, method string, selection runfork.RunForkContractSelection) LoadedSelectedContractSource {
	return selectedContractActivityDeclaredSourceWithResultConsumer(t, serverURL, method, selection, false)
}

func selectedContractActivityDeclaredSourceWithResultConsumer(t *testing.T, serverURL, method string, selection runfork.RunForkContractSelection, consumeResult bool, variants ...string) LoadedSelectedContractSource {
	t.Helper()
	root := t.TempDir()
	files := map[string]string{
		"manifest.yaml":        "version: 1.0.0\nplatform_version: '*'\n",
		"flow_a/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
		"schema.yaml": `stages:
  pending: {}
inputs: [review.start, review.requested, review.retry, review.close]
connect:
  - {event: review.start, from: ., to: flow_a}
  - {event: review.requested, from: ., to: flow_a}
  - {event: review.retry, from: ., to: flow_a}
  - {event: review.close, from: ., to: flow_a}
`,
		"events.yaml": "review.requested:\n  revision_id: text\nreview.start:\nreview.retry:\n  revision_id: text\nreview.close:\n  revision_id: text\n",
		"flow_a/schema.yaml": `stages:
  pending: {}
  review: {}
  closed: {final: true}
  exhausted: {final: true}
loops:
  revision:
    revision_field: revision_id
    max_attempts: 3
    escape: {advances_to: exhausted}
inputs: [review.start, review.requested, review.retry, review.close]
`,

		"flow_a/state.yaml": "name: \"activity-fork-proof\"\n",
		"flow_a/nodes.yaml": `test-node:
  review.start:
    loop: {start: revision, from: pending}
    advances_to: review
  review.requested:
    loop: {admit: revision, from: review}
    advances_to: review
    activity: {id: connector, tool: provider.connector}
  review.retry:
    loop: {repeat: revision, from: review}
    advances_to: review
  review.close:
    loop: {close: revision, from: review}
    advances_to: closed
`,
		"tools.yaml": fmt.Sprintf(`provider.connector:
  handler_type: http
  http: {method: %s, url: %q}
`, method, serverURL),
	}
	if consumeResult {
		files["flow_a/nodes.yaml"] += `
  connector.succeeded:
    loop: {repeat: revision, from: review}
    advances_to: review
`
	}
	if slices.Contains(variants, "long-call") {
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], "  pending: {}", `  pending:
    gate:
      decision: review
      outcomes:
        approve: {advances_to: done}
  done: {final: true}`, 1)
	}
	if slices.Contains(variants, "outside") {
		for _, path := range []string{"schema.yaml", "flow_a/schema.yaml"} {
			files[path] = strings.Replace(files[path], "review.retry,", "review.outside, review.retry,", 1)
		}
		files["schema.yaml"] += "  - {event: review.outside, from: ., to: flow_a}\n"
		files["events.yaml"] += "review.outside:\n  revision_id: text\n"
		files["flow_a/nodes.yaml"] = strings.Replace(files["flow_a/nodes.yaml"], "connector.succeeded:\n    loop: {repeat:", "connector.succeeded:\n    loop: {admit:", 1)
		files["flow_a/nodes.yaml"] += "  review.outside:\n    loop: {admit: revision, from: review}\n    advances_to: review\n"
	}
	if slices.Contains(variants, "agent") {
		files["agents.yaml"] = "park-observer:\n  model: regular\n  intent: prompts/park-observer.md\n  subscriptions: [park.agent]\n"
		files["prompts/park-observer.md"] = "Acknowledge this completed activity.\n"
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], "inputs: [", "inputs: [park.agent, ", 1) + "  - {event: connector.succeeded, rename: park.agent, from: flow_a, to: .}\n"
		files["events.yaml"] += "park.agent:\n  activity_id: text\n  tool: text\n  revision_id: text\n  result: json\n"
		files["flow_a/schema.yaml"] += "outputs: [connector.succeeded]\n"
	}
	if slices.Contains(variants, "chain") {
		files["flow_a/events.yaml"] = "review.forwarded:\n  revision_id: text\n"
		files["flow_a/nodes.yaml"] += `    emit:
      event: review.forwarded
      fields: {revision_id: loop.revision_id}
  review.forwarded:
    loop: {admit: revision, from: review}
    advances_to: review
`
	}
	if slices.Contains(variants, "fail-alone") {
		files["flow_a/state.yaml"] += "amount: integer\n"
		files["flow_a/nodes.yaml"] += `    data_accumulation:
      writes:
        - target_field: amount
          value: 1 / (payload.revision_id.size() - payload.revision_id.size())
`
	}
	if slices.ContainsFunc(variants, func(variant string) bool { return strings.HasPrefix(variant, "feed") }) {
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], "connect:", "outputs: [park.feed]\nconnect:", 1)
		files["schema.yaml"] = strings.Replace(files["schema.yaml"], "inputs: [", "inputs: [park.feed, ", 1)
		files["events.yaml"] += "park.feed:\n  account_id: text\n"
		if slices.Contains(variants, "feed-unstamped") {
			files["nodes.yaml"] = "park-feed-reader:\n  park.feed: {}\n"
		}
	}
	for path, contents := range files {
		writeSelectedContractFixtureFile(t, filepath.Join(root, path), contents)
	}
	if slices.Contains(variants, "long-call") {
		if _, err := packartifact.ImportEmbeddedPack(root, "telegram", packfixture.EmbeddedBase(t)); err != nil {
			t.Fatal(err)
		}
	}
	repoRoot := runForkExecutionRepoRoot(t)
	loaded, err := (admittedFixtureSelectedContractSourceLoader{RepoRoot: repoRoot, SourceRoot: root}).LoadRunForkSelectedContractSource(context.Background(), selection)
	if err != nil {
		t.Fatalf("load declared activity producer fixture: %v", err)
	}
	bundle, ok := semanticview.Bundle(loaded.Source)
	if !ok {
		t.Fatal("activity fixture requires its admitted source bundle")
	}
	entityType, _, ok := bundle.FlowPrimaryEntityContract("flow_a")
	if !ok || entityType != "state" {
		t.Fatalf("activity fixture must declare its producer entity in flow_a: %q, present=%v", entityType, ok)
	}
	return loaded
}

func selectedContractActivitySourceWithMode(serverURL string, effectClass runtimecontracts.ActivityEffectClass, mode string) semanticview.Source {
	handler := runtimecontracts.SystemNodeEventHandler{
		Activity: runtimecontracts.ActivitySpec{ID: "connector", Tool: "provider.connector"},
		Loop:     &runtimecontracts.LoopOperationSpec{Admit: "revision", From: "pending"},
	}
	node := runtimecontracts.SystemNodeContract{

		EventHandlers: map[string]runtimecontracts.SystemNodeEventHandler{"review.requested": handler},
	}
	flow := runtimecontracts.FlowContractView{
		Paths:  runtimecontracts.FlowContractPaths{FlowPath: "flow_a"},
		Schema: runtimecontracts.FlowSchemaDocument{Name: "flow_a", StageDeclarations: runtimecontracts.FlowStageDeclarations{Declared: true, Entries: []runtimecontracts.FlowStageDeclaration{{ID: "pending"}}}},
		Nodes:  map[string]runtimecontracts.SystemNodeContract{"test-node": node},
		Events: map[string]runtimecontracts.EventCatalogEntry{"review.requested": {}}, Path: "flow_a",
	}
	bundle := &runtimecontracts.WorkflowContractBundle{
		RootEntities: runtimecontracts.EntityContractsDocument{"test_entity": {}},
		Semantics: runtimecontracts.WorkflowSemanticView{
			Name: "activity-fork-proof", Version: "v1",
			StageTopologies: map[string]runtimecontracts.WorkflowStageTopology{
				".":      runtimecontracts.BuildWorkflowStageTopology(".", "", nil, nil, nil, nil, nil),
				"flow_a": runtimecontracts.BuildWorkflowStageTopology("flow_a", "pending", []string{"pending"}, nil, nil, nil, nil),
			},
			Loops: []runtimecontracts.WorkflowLoopPlan{{
				FlowID: "flow_a", ID: "revision", RevisionField: "revision_id", MaxAttempts: runtimecontracts.LoopAttemptLimit{Literal: 3},
				Escape: runtimecontracts.LoopEscapeSpec{AdvancesTo: "pending"},
			}},
			NodeHandlers: map[string]map[string]runtimecontracts.SystemNodeEventHandler{
				"test-node": {"review.requested": handler},
			},
			EffectiveNodes: map[string]runtimecontracts.SystemNodeEffectiveSemantics{
				"test-node": {
					ID: "test-node", ExecutionType: runtimecontracts.SystemNodeExecutionType,
					Produces: []string{"flow_a/connector.succeeded", "flow_a/connector.failed"},
				},
			},
		},
		FlowTree:    runtimecontracts.FlowTree{Root: &flow, ByPath: map[string]*runtimecontracts.FlowContractView{"flow_a": &flow}, ByID: map[string]*runtimecontracts.FlowContractView{"flow_a": &flow}},
		FlowSchemas: map[string]runtimecontracts.FlowSchemaDocument{"flow_a": flow.Schema},
		Tools: map[string]runtimecontracts.ToolSchemaEntry{
			"provider.connector": runtimecontracts.MustToolSchemaEntry(runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("http")), runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object")), runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object"))), runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "POST", URL: strings.TrimRight(serverURL, "/")})),
		},
	}
	return semanticview.Wrap(bundle)
}

func seedSelectedContractActivityLoop(t *testing.T, ctx context.Context, fixture activityForkFixture, loaded LoadedSelectedContractSource, sourceEvent events.Event, entityID string, activation loopruntime.Activation, at time.Time) {
	t.Helper()
	buckets := map[string]map[string]any{}
	if err := loopruntime.Store(buckets, activation); err != nil {
		t.Fatalf("store source loop activation: %v", err)
	}
	runID := sourceEvent.RunID()
	ctx = effects.WithExecutionMode(runtimecorrelation.WithInboundEvent(runtimecorrelation.WithRunID(runtimecorrelation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact), runID), sourceEvent), executionmode.Live)
	owner, err := flowidentity.NewRunScopedFlowInstance(runID, flowidentity.StoredRoute("flow_a", "flow_a", "flow_a"))
	if err != nil {
		t.Fatal(err)
	}
	selected := fixture.owner.ports.fork.(pipeline.WorkflowPersistenceOwner)
	before, err := selected.LoadWorkflowTargetPersistence(ctx, owner, identity.NormalizeEntityID(entityID))
	if err != nil {
		t.Fatal(err)
	}
	instance, err := before.DecodeComplete(owner.Route, identity.NormalizeEntityID(entityID))
	if err != nil {
		t.Fatalf("load exact source loop header: %v", err)
	}
	state := pipeline.WorkflowEngineStateRecord{
		Identity: owner, EntityID: entityID, ParentInstance: instance.ParentFlowInstance, InstanceKey: instance.InstanceKey,
		WorkflowName: instance.WorkflowName, WorkflowVersion: instance.WorkflowVersion, Mode: instance.Mode, Status: instance.Status,
		CurrentState: activation.CurrentStage, StageDefined: true, Life: instance.Life, EntityType: instance.EntityType, Slug: instance.Slug, Name: instance.Name,
		Fields: before.State.Fields, Bookkeeping: before.Lifecycle.State.Bookkeeping,
		Accumulator: json.RawMessage(selectedContractActivityJSON(t, buckets)), Config: before.Lifecycle.Config,
		InitialFields:  json.RawMessage(selectedContractActivityJSON(t, instance.InitialFieldValues)),
		EnteredStageAt: at, CreatedAt: instance.CreatedAt, UpdatedAt: at,
		ExpectedState: instance.CurrentState, ExpectedRevision: instance.Revision, Transition: pipeline.WorkflowEngineStateTransitionUpdateStateAndCompanion,
	}
	committed, err := selected.CommitWorkflowEngineMutation(ctx, pipeline.WorkflowEngineMutationCommand{State: state})
	if err != nil || !committed.Committed {
		t.Fatalf("commit atomic source loop projection/history: committed=%v err=%v", committed.Committed, err)
	}
	after, found, err := selected.LoadWorkflowInstance(ctx, owner)
	if err != nil || !found || after.Revision != instance.Revision+1 || !after.StageDefined || after.CurrentState != activation.CurrentStage || selectedContractActivityJSON(t, after.StateBuckets) != selectedContractActivityJSON(t, buckets) {
		t.Fatalf("source loop exact header/readback: found=%v instance=%+v err=%v", found, after, err)
	}
}

func seedSelectedContractActivityAttempt(t *testing.T, ctx context.Context, selected any, fact activityidentity.Fact, generation attemptgeneration.Generation, status, resultEventType, failureClass, failureCode string, at time.Time) {
	t.Helper()
	resultPayload := map[string]any{
		"activity_id": "connector", "tool": "provider.connector", "revision_id": generation.RevisionID,
	}
	var failure *runtimefailures.Envelope
	if failureClass == "" {
		resultPayload["result"] = map[string]any{"value": "recorded-result"}
	} else {
		typed, ok := runtimefailures.EnvelopeFromError(runtimefailures.New(runtimefailures.Class(failureClass), failureCode, "activity-runtime", "execute_non_idempotent_http", map[string]any{"tool": "provider.connector"}))
		if !ok {
			t.Fatalf("construct source activity failure %s/%s", failureClass, failureCode)
		}
		failure = &typed
		resultPayload["failure"] = failure
	}
	requestEventID := activityidentity.RequestEventID(fact)
	resultEventID := activityidentity.ResultEventID(fact, resultEventType)
	inputHash := sha256.Sum256([]byte(`{"value":"x"}`))
	ctx = nativeRunForkTestContext(t, ctx, selected)
	if err := storetest.SeedHistoricalActivityForkAttempt(ctx, selected, pipeline.ActivityAttemptRecord{
		RequestEventID: requestEventID, RunID: fact.RunID, ExecutionMode: executionmode.Live,
		SourceEventID: fact.SourceEventID, EntityID: fact.EntityID, FlowInstance: "flow_a", NodeID: fact.Owner.Key(), HandlerEventKey: "review.requested",
		ActivityID: "connector", Tool: "provider.connector", Attempt: 1, Status: status,
		SuccessEvent: "flow_a/connector.succeeded", FailureEvent: "flow_a/connector.failed",
		ResultEventID: resultEventID, ResultEventType: resultEventType, ResultPayload: resultPayload, Failure: failure,
		InputHash: fmt.Sprintf("sha256:%x", inputHash[:]), Generation: generation, LoopStage: "review",
		StartedAt: at, CompletedAt: &at, UpdatedAt: at,
	}); err != nil {
		t.Fatalf("seed source activity attempt: %v", err)
	}
}

func loadSelectedContractActivityRequest(t *testing.T, selected any, runID, eventID string) selectedContractActivityRequestPayload {
	t.Helper()
	raw, err := storetest.ReadActivityForkRequestPayloadStorage(context.Background(), selected, runID, eventID)
	if err != nil {
		t.Fatalf("load fork activity request: %v", err)
	}
	var payload selectedContractActivityRequestPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode fork activity request: %v", err)
	}
	return payload
}

func assertSelectedContractForkActivityAttempt(t *testing.T, selected any, requestEventID, forkRunID, resultEventID string, generation attemptgeneration.Generation, tt selectedContractActivityForkCase) {
	t.Helper()
	row, err := storetest.ReadActivityForkAttemptStorage(context.Background(), selected, requestEventID)
	if err != nil {
		t.Fatalf("load fork activity attempt: %v", err)
	}
	gotRunID, gotStatus, gotResultID := row.RunID, row.Status, row.ResultID
	rawGeneration, rawFailure := row.Generation, row.Failure
	var gotGeneration attemptgeneration.Generation
	if err := json.Unmarshal(rawGeneration, &gotGeneration); err != nil {
		t.Fatalf("decode fork activity generation: %v", err)
	}
	if gotRunID != forkRunID || gotStatus != tt.wantForkAttemptStatus || gotResultID != resultEventID || !gotGeneration.Equal(generation) {
		t.Fatalf("fork attempt = run:%s status:%s result:%s generation:%#v", gotRunID, gotStatus, gotResultID, gotGeneration)
	}
	if tt.failureClass != "" {
		var failure map[string]any
		if err := json.Unmarshal(rawFailure, &failure); err != nil {
			t.Fatalf("decode fork activity failure: %v", err)
		}
		detail, _ := failure["detail"].(map[string]any)
		if failure["class"] != tt.failureClass || detail["code"] != tt.failureCode {
			t.Fatalf("fork attempt failure = %#v, want class=%s code=%s", failure, tt.failureClass, tt.failureCode)
		}
	}
}

func loadSelectedContractActivityResult(t *testing.T, selected any, runID, eventID, eventType string) map[string]any {
	t.Helper()
	row, err := storetest.ReadActivityForkResultStorage(context.Background(), selected, runID, eventID)
	if err != nil {
		t.Fatalf("load fork activity result %s/%s: %v", eventID, eventType, err)
	}
	gotType, raw := row.EventName, row.Payload
	if gotType != eventType {
		t.Fatalf("fork result event type = %s, want %s", gotType, eventType)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode fork activity result: %v", err)
	}
	return payload
}

func selectedContractActivityJSON(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal activity proof value: %v", err)
	}
	return string(raw)
}
