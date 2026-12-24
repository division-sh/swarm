package runtimepersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/tests/support/store/testutil/agentfixture"
	"github.com/division-sh/swarm/tests/support/testutil/runlifecyclefixture"
	"github.com/google/uuid"
)

type receiverConfigActivationFixture struct {
	ctx             context.Context
	db              *sql.DB
	store           agentFixtureFlowStore
	manager         *manager.AgentManager
	workflows       *pipeline.PipelineCoordinator
	bus             *sqliteFlowActivationBus
	bundle          *contracts.WorkflowContractBundle
	grant           startupownership.LiveGenerationGrant
	rootConstructed bool
}

func newReceiverConfigActivationFixture(t *testing.T, backend string) receiverConfigActivationFixture {
	t.Helper()
	return newReceiverConfigActivationFixtureWithAgents(t, backend, true)
}

func newReceiverConfigActivationFixtureWithAgents(t *testing.T, backend string, withAgents bool) receiverConfigActivationFixture {
	t.Helper()
	return newReceiverConfigActivationFixtureWithOptions(t, backend, withAgents, false)
}

func newReceiverConfigActivationFixtureWithOptions(t *testing.T, backend string, withAgents, autoEmit bool) receiverConfigActivationFixture {
	return newReceiverConfigActivationFixtureWithCommitter(t, backend, withAgents, autoEmit, nil)
}

func newReceiverConfigActivationFixtureWithCommitter(t *testing.T, backend string, withAgents, autoEmit bool, decorate func(manager.FlowInstanceActivationCommitter) manager.FlowInstanceActivationCommitter) receiverConfigActivationFixture {
	t.Helper()
	return newReceiverConfigActivationFixtureWithTimerAndCommitter(t, backend, withAgents, autoEmit, false, false, decorate)
}

func newReceiverConfigActivationFixtureWithTimer(t *testing.T, backend string, withAgents, autoEmit, withTimer, recurring bool) receiverConfigActivationFixture {
	t.Helper()
	return newReceiverConfigActivationFixtureWithTimerAndCommitter(t, backend, withAgents, autoEmit, withTimer, recurring, nil)
}

func newReceiverConfigActivationFixtureWithTimerAndCommitter(t *testing.T, backend string, withAgents, autoEmit, withTimer, recurring bool, decorate func(manager.FlowInstanceActivationCommitter) manager.FlowInstanceActivationCommitter) receiverConfigActivationFixture {
	t.Helper()
	files := map[string]string{
		"schema.yaml": "stages: []\n",
		"review/schema.yaml": `instance: request_id
stages:
  pending: {}
inputs:
  - task.create
`,

		"review/state.yaml":  "request_id: text\nlabel: text\nnested: json\nenabled: true\n",
		"review/events.yaml": "task.create:\n  request_id: text\n  label: text\n  nested: json\ntask.started:\n", "manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n", "review/manifest.yaml": "version: 1.0.0\nplatform_version: '*'\n",
	}
	if autoEmit {
		files["events.yaml"] = "request.started:\n  request_id: string\n  label: string\n  nested: json\n"
		files["review/schema.yaml"] += "auto_emit_on_create: {event: task.started}\n"
		files["review/events.yaml"] = "task.create:\n  request_id: text\n  label: text\n  nested: json\ntask.started:\n  request_id: string\n  label: string\n  enabled: boolean\n  nested: json\n"
	}
	if withTimer {
		files["review/schema.yaml"] = strings.Replace(files["review/schema.yaml"], "  pending: {}", "  pending:\n    timers:\n      - {after: 1h, emit: timer.elapsed}", 1)
		files["review/events.yaml"] += "timer.elapsed:\n"
	}
	return newReceiverConfigActivationFixtureWithDocuments(t, backend, withAgents, files, decorate, func(options *manager.AgentManagerOptions) {
		if withTimer && recurring {
			bundle, ok := semanticview.Bundle(options.SemanticSource)
			if !ok || len(bundle.Semantics.Timers) != 1 {
				t.Fatal("recurring timer control requires its exact compiled timer")
			}
			bundle.Semantics.Timers[0].Recurring = true
		}
	})
}

func newReceiverConfigActivationFixtureWithDocuments(t *testing.T, backend string, withAgents bool, files map[string]string, decorate func(manager.FlowInstanceActivationCommitter) manager.FlowInstanceActivationCommitter, configure ...func(*manager.AgentManagerOptions)) receiverConfigActivationFixture {
	t.Helper()
	return newReceiverConfigActivationFixtureWithOwnership(t, backend, withAgents, files, decorate, ownStoreTestAgentManager, nil, configure...)
}

func newReceiverConfigActivationFixtureWithOwnership(t *testing.T, backend string, withAgents bool, files map[string]string, decorate func(manager.FlowInstanceActivationCommitter) manager.FlowInstanceActivationCommitter, own func(*testing.T, *manager.AgentManager) *manager.AgentManager, configureLifecycle func(*pipeline.PipelineCoordinatorOptions), configure ...func(*manager.AgentManagerOptions)) receiverConfigActivationFixture {
	t.Helper()
	_, selected := newAgentFixtureAuthorityStore(t, backend)
	return newReceiverConfigActivationFixtureForStore(t, selected, withAgents, files, decorate, own, configureLifecycle, configure...)
}

func newReceiverConfigActivationFixtureForStore(t *testing.T, selected agentFixtureFlowStore, withAgents bool, files map[string]string, decorate func(manager.FlowInstanceActivationCommitter) manager.FlowInstanceActivationCommitter, own func(*testing.T, *manager.AgentManager) *manager.AgentManager, configureLifecycle func(*pipeline.PipelineCoordinatorOptions), configure ...func(*manager.AgentManagerOptions)) receiverConfigActivationFixture {
	t.Helper()
	if withAgents {
		files = maps.Clone(files)
		files["review/agents.yaml"] = "reviewer:\n  model: regular\n  intent: {inline: Review the task.}\n  subscriptions: [task.started]\n"
	}
	bundle := loadLifecyclePersistenceFixtureForTest(t, files)
	fact := mustStoreTestSourceArtifactFact(bundle.SourceArtifact.BundleHash())
	rooted, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	ctx := correlation.WithRunID(storeTestWorkContext(t, testAuthorActivityContextForBundle(fact.BundleHash())), uuid.NewString())
	ctx = correlation.WithRootAdmission(ctx, rooted.Admission())
	ctx = runlifecyclefixture.WithUncappedSource(t, ctx, ".")
	ctx = originalStoreFixtureContext(t, ctx, selected)
	ctx = requireRunFixtureForTest(t, ctx, selected, semanticRunFixture{Origin: semanticScenarioSetupRunOriginForTest(), RunID: correlation.RunIDFromContext(ctx), Artifact: bundle.SourceArtifact, BundleHash: fact.BundleHash(), RootAdmission: rooted.Admission()})
	bus := &sqliteFlowActivationBus{}
	workflows := configureAgentFixtureFlowLifecycle(t, selected, bus, bundle, configureLifecycle)
	coordinate, err := agenttopology.NewSourceCoordinate(rooted.Admission())
	if err != nil {
		t.Fatal(err)
	}
	sourceSet, err := agenttopology.NewSourceSetPlan([]agenttopology.SourceCoordinate{coordinate}, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := agentfixture.AdmitGeneration(t, ctx, selected, sourceSet, coordinate)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := grant.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	ctx = correlation.WithRuntimeInstanceID(ctx, evidence.RuntimeInstanceID)
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(evidence.RuntimeInstanceID, fact.BundleHash()))
	ctx, err = startupownership.WithRuntimeMutationAuthority(ctx, grant)
	if err != nil {
		t.Fatal(err)
	}
	requireRunFixtureForTest(t, ctx, selected, semanticRunFixture{Origin: semanticScenarioSetupRunOriginForTest(), RunID: correlation.RunIDFromContext(ctx), Artifact: bundle.SourceArtifact, BundleHash: fact.BundleHash()})
	var committer manager.FlowInstanceActivationCommitter = agentFixtureFlowActivationCommitter{store: selected}
	if decorate != nil {
		committer = decorate(committer)
	}
	options := manager.AgentManagerOptions{
		ExecutionPosture: executionposture.Live, BaseContext: ctx, SourceArtifactFact: fact,
		SemanticSource: semanticview.Wrap(bundle), WorkflowInstances: workflows, LLMBackend: "anthropic",
		DeliveryStore: selected, WorkOwner: storeTestWorkOwner(t),
		PersistenceRoles: manager.PersistenceRoles{
			LifecycleState: selected, LifecycleOutcome: selected,
			AgentRoutes: bus, FlowActivation: committer}, ReceiverExecution: eventreceiver.NormalExecution(),
	}
	for _, apply := range configure {
		apply(&options)
	}
	am := own(t, manager.NewAgentManagerWithOptions(bus, nil, options, selected))
	admission, err := agenttopology.StaticAdmission(sourceSet.Revision, fact.BundleHash(), agenttopology.LifetimeDurableManaged)
	if err != nil {
		t.Fatal(err)
	}
	if err := am.InstallStartupTopology(grant, admission, sourceSet); err != nil {
		t.Fatal(err)
	}
	admitReceiverConfigFixtureGrant(t, ctx, grant)
	var db *sql.DB
	switch store := selected.(type) {
	case *SQLiteRuntimeStore:
		db = store.backend.ConstructionHandle()
	case *PostgresStore:
		db = store.backend.ConstructionHandle()
		db.SetMaxOpenConns(12)
	}
	return receiverConfigActivationFixture{ctx: ctx, db: db, store: selected, manager: am, workflows: workflows, bus: bus, bundle: bundle, grant: grant}
}

func admitReceiverConfigFixtureGrant(t *testing.T, ctx context.Context, grant startupownership.LiveGenerationGrant) {
	t.Helper()
	evidence, err := grant.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	switch evidence.State {
	case startupownership.GrantPrepared:
		if _, err := grant.MarkProbesSettled(ctx, nil); err != nil {
			t.Fatal(err)
		}
		fallthrough
	case startupownership.GrantProbeSettled:
		if _, err := grant.AdmitExecution(ctx); err != nil {
			t.Fatal(err)
		}
	case startupownership.GrantAdmitted:
	default:
		t.Fatalf("receiver fixture grant is not executable: %s", evidence.State)
	}
}

func (f receiverConfigActivationFixture) newRuntimeEventBus(t *testing.T, options bus.EventBusOptions) *bus.EventBus {
	t.Helper()
	evidence, err := f.grant.Evidence()
	if err != nil {
		t.Fatal(err)
	}
	options.ContractBundle = semanticview.Wrap(f.bundle)
	options.SourceArtifactFact = mustStoreTestSourceArtifactFact(f.bundle.SourceArtifact.BundleHash())
	options.RuntimeInstanceID = evidence.RuntimeInstanceID
	if options.MutationContext == nil {
		options.MutationContext = func(ctx context.Context) (context.Context, error) {
			return startupownership.FreezeMutationAuthority(startupownership.CarryMutationAuthority(ctx, f.ctx))
		}
	}
	options.DeliveryAuthority, err = deliverylifecycle.NewNormalExecutionAuthority(options.SourceArtifactFact, evidence.GrantID, evidence.RuntimeGeneration)
	if err != nil {
		t.Fatal(err)
	}
	publisher, err := newStoreTestEventBus(t, f.store.(storeTestDurableEventBusStore), options)
	if err != nil {
		t.Fatal(err)
	}
	return publisher
}

func (f *receiverConfigActivationFixture) constructKeylessRoot(t *testing.T) {
	t.Helper()
	runID := correlation.RunIDFromContext(f.ctx)
	request := sqliteFlowActivationRequest(f.bundle, ".", runID, "", runID)
	request.Instance = flowidentity.Stored(request.ContractBundle, ".", runID, runID, runID, "")
	plan, err := f.manager.PrepareFlowInstanceActivation(f.ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.ConstructionPlans()) != 1 || len(plan.Instance.Fields) != 0 {
		t.Fatal("attachment fixture requires one entityless keyless root")
	}
	committed, err := (agentFixtureFlowActivationCommitter{store: f.store}).CommitFlowInstanceActivation(f.ctx, plan)
	if err != nil || !committed.Acknowledged || !committed.Created {
		t.Fatalf("construct attachment parent: %+v %v", committed, err)
	}
	f.rootConstructed = true
}

func (f receiverConfigActivationFixture) request(key, instanceID, label string) pipeline.FlowInstanceActivationRequest {
	req := sqliteFlowActivationRequest(f.bundle, "review", instanceID, "", "review/"+instanceID)
	runID := correlation.RunIDFromContext(f.ctx)
	parent := flowidentity.Stored(req.ContractBundle, ".", runID, runID, "", "")
	instance, err := flowidentity.KeyedChild(req.ContractBundle, parent, "review", instanceID)
	if err != nil {
		panic(err)
	}
	req.Instance = instance
	pins := semanticview.Wrap(f.bundle).FlowInputEventPins("review")
	if len(pins) != 1 {
		panic("receiver fixture requires one exact creating input")
	}
	req.ConstructorInput = pins[0].EventType()
	schema, ok := pins[0].ReceiverEventSchema()
	if !ok {
		panic("receiver fixture requires its admitted creating-input schema")
	}
	fields := map[string]any{}
	if _, supplied := schema.StructuralField("request_id"); supplied {
		fields["request_id"] = key
	}
	if req.ConstructorInput == "task.create" {
		fields["label"], fields["nested"] = label, []any{int64(7), float64(7), nil}
	}
	payload, err := canonicaljson.MarshalPreservingNumberKinds(fields)
	if err != nil {
		panic(err)
	}
	req.ResolvedKey = key
	req.TriggerEvent = eventtest.ExistingRunRootIngress(uuid.NewString(), events.EventType(req.ConstructorInput), "constructor-fixture", "", payload, 0, correlation.RunIDFromContext(f.ctx), events.EventEnvelope{}, req.OccurredAt)
	return req
}

func TestReceiverConfigActivationRaceAndRollbackBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, scenario := range []string{"exact", "same_key", "numeric_kind_only", "numeric_kind_no_agents", "different_keys", "rollback_first"} {
			t.Run(backend+"/"+scenario, func(t *testing.T) {
				// Register the SQLite blocking function before opening connections.
				barrier := newForkContentionBarrier(t, backend, scenario == "rollback_first")
				agentCount := 1
				if scenario == "numeric_kind_no_agents" {
					agentCount = 0
				}
				f := newReceiverConfigActivationFixtureWithAgents(t, backend, agentCount != 0)
				f.constructKeylessRoot(t)
				ctx, cancel := context.WithTimeout(f.ctx, 25*time.Second)
				defer cancel()
				requests := []pipeline.FlowInstanceActivationRequest{f.request("business-key", "ti-receiver-one", "first"), f.request("business-key", "ti-receiver-one", "second")}
				if scenario == "exact" {
					requests[1] = requests[0]
				}
				if strings.HasPrefix(scenario, "numeric_kind_") {
					fields := receiverSuppliedPayload(t, requests[1])
					fields["label"] = "first"
					fields["nested"].([]any)[1] = int64(7)
					setReceiverSuppliedPayload(t, &requests[1], fields)
				}
				if scenario == "different_keys" {
					requests[1] = f.request("other-business-key", "ti-receiver-two", "second")
				}
				plans := make([]pipeline.FlowInstanceActivationPlan, 2)
				for i, req := range requests {
					var err error
					plans[i], err = f.manager.PrepareFlowInstanceActivation(ctx, req)
					if err != nil {
						t.Fatal(err)
					}
					if plans[i].Instance.Fields["enabled"] != true || len(plans[i].Readiness.Agents) != agentCount {
						t.Fatal("typed preparation omitted defaults or agent plan")
					}
				}
				if agentCount != 0 && scenario != "different_keys" && plans[0].Readiness.Agents[0].ConfigRevision != plans[1].Readiness.Agents[0].ConfigRevision {
					t.Fatal("instance business state changed actor configuration authority")
				}
				f.requireCounts(t, 0)
				secondStore := f.store
				observer := f.db
				secondCtx := ctx
				if backend == "sqlite" {
					var sequence int
					var name, path string
					if err := f.db.QueryRow(`PRAGMA database_list`).Scan(&sequence, &name, &path); err != nil {
						t.Fatal(err)
					}
					secondStore = barrier.observeSQLiteStore(t, path)
					var err error
					observer, err = sql.Open("sqlite", path)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = observer.Close() })
					secondCtx = context.WithValue(ctx, forkContentionContextKey{}, barrier)
				}
				barrier.install(t, f.db, correlation.RunIDFromContext(ctx), "", "writer")
				committed := make([]pipeline.CommittedFlowInstanceActivation, 2)
				done := []chan forkContentionResult{make(chan forkContentionResult, 1), make(chan forkContentionResult, 1)}
				finished := []chan struct{}{make(chan struct{}), make(chan struct{})}
				startedSecond := false
				t.Cleanup(func() {
					cancel()
					barrier.release()
					barrier.resume()
					for i, joined := range finished {
						if i == 1 && !startedSecond {
							continue
						}
						select {
						case <-joined:
						case <-time.After(5 * time.Second):
							t.Error("activation contender did not join")
						}
					}
				})
				invoke := func(i int, ctx context.Context, selected agentFixtureFlowStore) {
					defer close(finished[i])
					var err error
					committed[i], err = (agentFixtureFlowActivationCommitter{store: selected}).CommitFlowInstanceActivation(ctx, plans[i])
					done[i] <- forkContentionResult{err: err}
				}
				go invoke(0, ctx, f.store)
				pid := barrier.awaitWinner(t, ctx, observer, done[0])
				startedSecond = true
				go invoke(1, secondCtx, secondStore)
				barrier.awaitContender(t, ctx, observer, pid, &forkContentionGate{}, done[1])
				barrier.release()
				first := awaitForkContentionResult(t, ctx, done[0])
				if scenario == "rollback_first" {
					if first.err == nil || !strings.Contains(first.err.Error(), "h18_requested_rollback") {
						t.Fatalf("injected rollback: %v", first.err)
					}
					if backend == "sqlite" {
						f.requireCounts(t, 0)
					}
				} else if first.err != nil || !committed[0].Acknowledged || !committed[0].Created {
					t.Fatalf("first activation failed: %v", first.err)
				}
				barrier.resume()
				second := awaitForkContentionResult(t, ctx, done[1])
				winner := 0
				if scenario == "exact" {
					if second.err != nil || !committed[1].Acknowledged || committed[1].Created {
						t.Fatalf("exact contender did not consume the winner: %+v %v", committed[1], second.err)
					}
					lifecycle := committed[1].Lifecycle
					if len(lifecycle.Wakeups)+len(lifecycle.Cancellations)+len(lifecycle.GenericScheduleActivations)+len(lifecycle.GenericScheduleCancellations) != 0 {
						t.Fatalf("exact contender repeated initial lifecycle: %+v", lifecycle)
					}
				} else if scenario == "same_key" || strings.HasPrefix(scenario, "numeric_kind_") {
					failure, ok := failures.As(second.err)
					if !ok || failure.Failure.Class != failures.ClassConflictingDuplicate || committed[1].Created {
						t.Fatalf("losing preparation accepted: created=%v fields=%#v err=%v", committed[1].Created, committed[1].Plan.Instance.Fields, second.err)
					}
				} else if second.err != nil || !committed[1].Created {
					t.Fatalf("second activation: %v", second.err)
				}
				if scenario == "rollback_first" {
					winner = 1
				}
				count := 1
				if scenario == "different_keys" {
					count = 2
				}
				f.requireCounts(t, count)
				if agents, err := f.store.LoadAgents(ctx); err != nil || len(agents) != 0 || len(f.bus.routePaths()) != 0 {
					t.Fatalf("pre-commit consumer leaked agent/topology: %#v %v", agents, err)
				}
				f.requireConfig(t, plans[winner])
				// A retry goes through Ensure, not a second creation command: even
				// the losing request must consume the committed config and plan.
				if created, err := f.manager.EnsureFlowInstance(ctx, requests[1-winner]); err != nil || created {
					t.Fatalf("retry did not reuse winner: created=%v err=%v", created, err)
				}
				f.requireConfig(t, plans[winner])
				if scenario == "different_keys" {
					if created, err := f.manager.EnsureFlowInstance(ctx, requests[0]); err != nil || created {
						t.Fatalf("first key reuse: %v %v", created, err)
					}
					f.requireConfig(t, plans[1])
				}
				agents, err := f.store.LoadAgents(ctx)
				if err != nil || len(agents) != count*agentCount {
					t.Fatalf("winner agent count = %d: %v", len(agents), err)
				}
				for _, agent := range agents {
					want := plans[winner]
					if scenario == "different_keys" && agent.Config.Identity.FlowInstance() == plans[1].Identity.InstancePath {
						want = plans[1]
					}
					f.requireConfig(t, want)
					requireNativeReceiverAgentCarrier(t, agent.Config)
				}
			})
		}
	}
}

func (f receiverConfigActivationFixture) requireCounts(t *testing.T, want int) {
	t.Helper()
	for _, table := range []string{"flow_instances", "entity_state", "workflow_instance_initial_materializations", "flow_instance_runtime_readiness"} {
		wantRows := want
		if f.rootConstructed && table != "entity_state" {
			wantRows++
		}
		var got int
		if err := f.db.QueryRowContext(f.ctx, `SELECT COUNT(*) FROM `+table+` WHERE run_id=$1`, correlation.RunIDFromContext(f.ctx)).Scan(&got); err != nil || got != wantRows {
			t.Fatalf("%s rows=%d want=%d: %v", table, got, wantRows, err)
		}
	}
}

func (f receiverConfigActivationFixture) requireConfig(t *testing.T, want pipeline.FlowInstanceActivationPlan) {
	t.Helper()
	identity := flowidentity.RunScopedFlowInstance{RunID: want.Readiness.RunID, Route: want.Identity.Route()}
	instance, found, err := f.workflows.Load(f.ctx, identity)
	if err != nil || !found {
		t.Fatalf("load committed instance: %v %v", found, err)
	}
	a, err := canonicaljson.MarshalPreservingNumberKinds(instance.Fields)
	if err != nil {
		t.Fatal(err)
	}
	b, err := canonicaljson.MarshalPreservingNumberKinds(want.Instance.Fields)
	if err != nil || string(a) != string(b) {
		t.Fatalf("committed config=%s want=%s: %v", a, b, err)
	}
	readiness, found, err := f.store.LoadDynamicFlowRuntimeReadiness(f.ctx, identity.RunID, identity.Route)
	if err != nil || !found {
		t.Fatalf("load committed readiness: %v %v", found, err)
	}
	a, err = canonicaljson.MarshalPreservingNumberKinds(readiness.Plan)
	if err != nil {
		t.Fatal(err)
	}
	b, err = canonicaljson.MarshalPreservingNumberKinds(want.Readiness)
	if err != nil || string(a) != string(b) {
		t.Fatalf("committed readiness=%s want=%s: %v", a, b, err)
	}
}

func receiverSuppliedPayload(t testing.TB, req pipeline.FlowInstanceActivationRequest) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := canonicaljson.DecodePreservingNumberLexemes(req.TriggerEvent.Payload(), &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

func setReceiverSuppliedPayload(t testing.TB, req *pipeline.FlowInstanceActivationRequest, payload map[string]any) {
	t.Helper()
	raw, err := canonicaljson.MarshalPreservingNumberKinds(payload)
	if err != nil {
		t.Fatal(err)
	}
	event := req.TriggerEvent
	req.TriggerEvent = eventtest.ExistingRunRootIngress(event.ID(), event.Type(), event.SourceAgent(), event.TaskID(), json.RawMessage(raw), event.ChainDepth(), event.RunID(), event.Envelope(), event.CreatedAt())
}
