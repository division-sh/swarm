package apiv1

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/tools"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/runlifecyclefixture"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

type scenarioSetupAckSelectedStore interface {
	TestSetupStore
	APIIdempotencyStore
	RunBundleContextStore
	sourceartifactfixture.Writer
	sourceartifactfixture.RootedWriter
	EntityReadStore
	LoadEntityState(context.Context, tools.EntityIdentity) (map[string]any, bool, error)
	runtimepipeline.WorkflowInstancePersistenceReader
}

type scenarioSetupPriceStore interface {
	scenarioSetupAckSelectedStore
	runtimebus.EventStore
	runtimebus.ScenarioSetupCommitOwner
}

func TestOperatorScenarioSetupPriceAdmissionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var selected scenarioSetupPriceStore
			if backend == "sqlite" {
				selected = storetest.StartSQLiteRuntimeStoreWithContext(t, context.Background())
			} else {
				selected = storetest.StartPostgresRuntimeStore(t)
			}
			bundle := testSetupValidationBundle(t)
			source := semanticview.Wrap(bundle)
			rooted, err := bundle.RootedSource()
			if err != nil {
				t.Fatal(err)
			}
			ctx := admittedAPICompiledSourceContext(t, context.Background(), selected, source)
			var priceGap = runlifecycle.MissingModelPrice{Flow: "operating", Model: "unlisted", Provider: "openai", Cap: "budget.system_monthly_cap"}
			handler := func(posture executionposture.Posture, gaps ...runlifecycle.MissingModelPrice) *Handler {
				t.Helper()
				prices, err := runlifecycle.NewSourcePriceFact(rooted.Admission().Reference(), map[string][]runlifecycle.MissingModelPrice{".": gaps, "operating": nil})
				if err != nil {
					t.Fatal(err)
				}
				bus, err := newScopedAPITestEventBus(t, selected, runtimebus.EventBusOptions{
					ContractBundle: source, SourceArtifactFact: sourceartifactfixture.FactFor(rooted.Artifact()),
					ExecutionPosture: posture, SourcePrices: prices, Durable: runtimebus.DurableDependencies{ScenarioSetup: selected},
				})
				if err != nil {
					t.Fatal(err)
				}
				return testHandlerWithOriginalContext(t, Options{AuthTokens: []string{testToken}, Handlers: OperatorTestSetupHandlers(TestSetupHandlerOptions{
					Idempotency: selected, RunBundleContext: selected, SourceArtifact: bus, Source: source, ExecutionPosture: posture,
				})}, ctx)
			}
			unpriced := handler(executionposture.Live, priceGap)
			run, entity := uuid.NewString(), uuid.NewString()
			body := testSetupBody(bundle.SourceArtifact.BundleHash(), run, entity, "pending", "priced-retry")
			refusal := rpcCall(t, unpriced, body)
			if refusal.Error == nil {
				t.Fatal("new live setup took its entity scope instead of the unpriced root")
			}
			data := asMap(t, refusal.Error.Data)
			details := asMap(t, data["details"])
			if data["code"] != WorkflowRunModelPriceMissingCode || data["retryable"] != false || details["model"] != priceGap.Model ||
				!reflect.DeepEqual(details["caps"], []any{priceGap.Cap}) || details["setting"] != "budget.model_prices.openai.unlisted" {
				t.Fatalf("operator did not receive the price refusal: %+v", refusal.Error)
			}
			if header, err := selected.LoadRunBundleAvailability(ctx, run); !errors.Is(err, runbundle.ErrRunNotFound) || countAPIIdempotencyRows(t, selected) != 0 {
				t.Fatalf("refusal left a run or accepted API answer: %+v (%v)", header, err)
			}
			priced := handler(executionposture.Live)
			accepted := rpcCall(t, priced, body)
			if accepted.Error != nil {
				t.Fatalf("same key after a priced source occurrence: %+v", accepted.Error)
			}
			assertScenarioSetupAckRows(t, selected, run, entity)
			replay := rpcCall(t, unpriced, body)
			if replay.Error != nil || !reflect.DeepEqual(replay.Result, accepted.Result) {
				t.Fatalf("accepted answer changed with price: %+v", replay)
			}
			another := uuid.NewString()
			request := testSetupBody(bundle.SourceArtifact.BundleHash(), run, another, "still accepted", "")
			if result := rpcCall(t, unpriced, request); result.Error != nil {
				t.Fatalf("existing run could not seed another entity: %+v", result.Error)
			}
			assertTestSetupImportedEntity(t, selected, run, another, "still accepted")
			mock := handler(executionposture.MockOnly, priceGap)
			if result := rpcCall(t, mock, testSetupBody(bundle.SourceArtifact.BundleHash(), uuid.NewString(), uuid.NewString(), "mock", "")); result.Error != nil {
				t.Fatalf("mock setup took the live price gate: %+v", result.Error)
			}
		})
	}
}

type scenarioSetupPostCommitFaultStore struct {
	TestSetupStore
	fault error
	calls int
}

// API acknowledgement controls intentionally exercise field-only import, not
// supported runtime construction. The public served path uses the selected bus.
type scenarioSetupImportPublisher struct {
	bundleScopedFailingEventPublisher
	TestSetupStore
	t *testing.T
}

func (s scenarioSetupImportPublisher) SetupScenarioEntities(ctx context.Context, req runtimepipeline.ScenarioSetupRequest) (runtimepipeline.ScenarioSetupResult, error) {
	return s.TestSetupStore.SetupScenarioEntities(runlifecyclefixture.WithUncappedSource(s.t, ctx, "."), req)
}

func (s *scenarioSetupPostCommitFaultStore) SetupScenarioEntities(ctx context.Context, req runtimepipeline.ScenarioSetupRequest) (runtimepipeline.ScenarioSetupResult, error) {
	s.calls++
	result, err := s.TestSetupStore.SetupScenarioEntities(ctx, req)
	if err != nil {
		return result, err
	}
	return result, s.fault
}

func TestOperatorTestSetupAcknowledgedCleanupErrorCompletesIdempotencyBothStores(t *testing.T) {
	for _, backend := range []struct {
		name string
		open func(*testing.T) scenarioSetupAckSelectedStore
	}{
		{
			name: "sqlite",
			open: func(t *testing.T) scenarioSetupAckSelectedStore {
				return storetest.StartSQLiteRuntimeStoreWithContext(t, context.Background())
			},
		},
		{
			name: "postgres",
			open: func(t *testing.T) scenarioSetupAckSelectedStore {
				return storetest.StartPostgresRuntimeStore(t)
			},
		},
	} {
		t.Run(backend.name, func(t *testing.T) {
			selected := backend.open(t)
			bundle := testSetupValidationBundle(t)
			source := semanticview.Wrap(bundle)
			ctx := apiTestOriginalProcessContext(t, context.Background(), selected)
			fact := sourceartifactfixture.RequireArtifact(t, ctx, selected, bundle.SourceArtifact)
			rooted, err := bundle.RootedSource()
			if err != nil {
				t.Fatal(err)
			}
			ctx = originalAPIFixtureContext(t, testAuthorActivityContextForSource(ctx, fact), selected)
			ctx = correlation.WithRootAdmission(ctx, rooted.Admission())
			if _, err := selected.EnsureRootedSource(ctx, rooted); err != nil {
				t.Fatal(err)
			}
			fault := errors.New("scenario setup postcommit cleanup failed")
			setup := &scenarioSetupPostCommitFaultStore{TestSetupStore: selected, fault: fault}
			now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
			opts := TestSetupHandlerOptions{
				Idempotency:      selected,
				RunBundleContext: selected,
				SourceArtifact: scenarioSetupImportPublisher{
					bundleScopedFailingEventPublisher: bundleScopedFailingEventPublisher{fact: fact, root: rooted.Admission()},
					TestSetupStore:                    setup,
					t:                                 t,
				},
				Source: source,
			}
			runID, entityID := uuid.NewString(), uuid.NewString()
			req := Request{
				Method:       testSetupEntitiesMethod,
				ActorTokenID: "setup-ack-test",
				RequestHash:  "setup-ack-request-hash",
				Params: map[string]any{
					"bundle_hash":     bundle.SourceArtifact.BundleHash(),
					"run_id":          runID,
					"idempotency_key": "setup-ack-key",
					"entities":        []any{validTestSetupEntity(entityID, "seeded")},
				},
			}

			first, err := executeTestSetupEntities(ctx, req, opts, now)
			if !errors.Is(err, fault) {
				t.Fatalf("first setup error = %v, want postcommit diagnostic", err)
			}
			committed, ok := first.(testSetupEntitiesResult)
			if !ok || committed.RunID != runID || len(committed.Entities) != 1 || committed.Entities[0].EntityID != entityID || committed.Entities[0].CurrentState != nil {
				t.Fatalf("acknowledged setup result = %#v, want committed run/entity", first)
			}
			assertScenarioSetupAckRows(t, selected, runID, entityID)
			assertTestSetupImportedEntity(t, selected, runID, entityID, "seeded")
			if setup.calls != 1 {
				t.Fatalf("setup calls after acknowledged fault = %d, want 1", setup.calls)
			}

			replayed, err := executeTestSetupEntities(ctx, req, opts, now)
			if err != nil {
				t.Fatalf("idempotent replay error = %v", err)
			}
			got, ok := replayed.(testSetupEntitiesResult)
			if !ok || got.RunID != committed.RunID || len(got.Entities) != 1 || got.Entities[0] != committed.Entities[0] {
				t.Fatalf("idempotent replay result = %#v, want %#v", replayed, committed)
			}
			if setup.calls != 1 {
				t.Fatalf("setup calls after replay = %d, want no duplicate domain write", setup.calls)
			}
			assertScenarioSetupAckRows(t, selected, runID, entityID)
			assertTestSetupImportedEntity(t, selected, runID, entityID, "seeded")
		})
	}
}

func assertScenarioSetupAckRows(t *testing.T, selected any, runID, entityID string) {
	t.Helper()
	observed, err := storetest.ReadScenarioSetupAckStorage(context.Background(), selected, runID, entityID)
	if err != nil {
		t.Fatalf("read exact scenario setup acknowledgment: %v", err)
	}
	for _, check := range []struct {
		name string
		got  int
		want int
	}{
		{"run", observed.Runs, 1},
		{"entity", observed.Entities, 1},
		{"entity mutations", observed.SetupMutations, 1},
		{"idempotency completion", observed.Completions, 1},
	} {
		if check.got != check.want {
			t.Fatalf("%s rows = %d, want %d", check.name, check.got, check.want)
		}
	}
	var completed testSetupEntitiesResult
	projection, err := storetest.ReadTrackedEntityMutationProjectionStorage(context.Background(), selected, runID, entityID)
	if err != nil || len(projection.Mutations) != 1 {
		t.Fatalf("setup authored mutation projection = %+v, err=%v", projection, err)
	}
	mutation := projection.Mutations[0]
	if mutation.Domain != "authored_field" || mutation.Path != "note" || mutation.WriterType != "platform" || mutation.WriterID != "test.setup_entities" {
		t.Fatalf("setup mutation = %+v, want one platform/test.setup_entities authored note", mutation)
	}
	if err := json.Unmarshal(observed.Response, &completed); err != nil {
		t.Fatalf("decode idempotency completion: %v", err)
	}
	if completed.RunID != runID || len(completed.Entities) != 1 || completed.Entities[0].EntityID != entityID || completed.Entities[0].CurrentState != nil {
		t.Fatalf("stored idempotency completion = %#v, want committed run/entity", completed)
	}
	var wire struct {
		Entities []map[string]json.RawMessage `json:"entities"`
	}
	if err := json.Unmarshal(observed.Response, &wire); err != nil {
		t.Fatalf("decode idempotency completion wire shape: %v", err)
	}
	if len(wire.Entities) != 1 || string(wire.Entities[0]["current_state"]) != "null" {
		t.Fatalf("stored idempotency completion must retain explicit null current_state: %s", observed.Response)
	}
}
