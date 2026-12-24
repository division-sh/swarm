package apiv1

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	runtimepkg "github.com/division-sh/swarm/internal/runtime"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedeliverycontinuation "github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/manager"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	runtimereplycontext "github.com/division-sh/swarm/internal/runtime/replycontext"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/tests/support/store/testutil/agentfixture"
	"github.com/division-sh/swarm/tests/support/testutil/runlifecyclefixture"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
)

const authorActivityTestRuntimeInstanceID = "11111111-1111-1111-1111-111111111111"

var authorActivityTestSourceArtifact = sourceartifactfixture.Artifact()
var authorActivityTestSourceArtifactFact = sourceartifactfixture.Fact()

func originalAPIFixtureContext(t testing.TB, ctx context.Context, selected any) context.Context {
	t.Helper()
	if startupownership.HasMutationAuthority(ctx) {
		if _, err := startupownership.CaptureMutationAuthority(ctx); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, found := runtimecorrelation.RuntimeInstanceIDFromContext(ctx); !found {
			runtimeID := authorActivityTestRuntimeInstanceID
			if scope, present := runtimeauthoractivity.ScopeFromContext(ctx); present {
				runtimeID = scope.RuntimeInstanceID
			}
			ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeID)
		}
		owner, ok := selected.(agentfixture.Store)
		if !ok {
			t.Fatalf("native API fixture lacks its original process owner: %T", selected)
		}
		var err error
		ctx, err = agentfixture.ProcessContext(t, ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
	}
	original, err := startupownership.CaptureMutationAuthority(ctx)
	if err != nil {
		t.Fatal(err)
	}
	process, found := worklifetime.ProcessFromContext(ctx)
	if !found {
		process = worklifetime.NewProcess()
		ctx = worklifetime.WithProcess(ctx, process)
		t.Cleanup(func() {
			process.Retire()
			wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := process.Join(wait); err != nil {
				t.Error(err)
			}
		})
	}
	if err := process.BindOriginalProcess(original.ProcessAuthority().LeaseStamp()); err != nil {
		t.Fatal(err)
	}
	return ctx
}

func testHandlerWithOriginalContext(t *testing.T, opts Options, original context.Context) *Handler {
	t.Helper()
	for name, handler := range opts.Handlers {
		opts.Handlers[name] = func(ctx context.Context, req Request) (any, error) {
			if startupownership.HasMutationAuthority(ctx) {
				return handler(ctx, req)
			}
			return handler(startupownership.CarryMutationAuthority(ctx, original), req)
		}
	}
	return testHandler(t, opts)
}

func mustAPITestSourceArtifactFact(bundleHash string) runtimecorrelation.SourceArtifactFact {
	fact, err := runtimecorrelation.NewSourceArtifactFact(bundleHash)
	if err != nil {
		panic(err)
	}
	return fact
}

func mustAPITestPersistedSourceArtifactFact(bundleHash string) runtimecorrelation.SourceArtifactFact {
	fact, err := runtimecorrelation.NewSourceArtifactFact(bundleHash)
	if err != nil {
		panic(err)
	}
	return fact
}

var authorActivityTestDifferentEventTypes = strings.Fields(`
bootstrap.requested filler.event mailbox.card_decided mailbox.review_requested platform.activity_requested review.requested
scan.followup scan.requested thing.created trace.visible triage.requested
`)

type authorActivityTestCatalogRegistrar interface {
	RegisterAuthorActivityEventCatalog(runtimeauthoractivity.Scope, []runtimeauthoractivity.EventDescriptor) (*runtimeauthoractivity.EventCatalogLease, error)
}

type apiTestBundleDataCatalogRegistrar interface {
	EnsureSourceArtifactWithData(context.Context, *sourceartifact.AdmittedSourceArtifact, durabledata.Catalog) (sourceartifact.EnsureResult, error)
}

type apiTestRuntimeMutationOwner interface {
	runtimepipeline.WorkflowPersistenceOwner
}

type apiTestDurableEventStore interface {
	runtimepipeline.FlowInstanceIndexReader
	runtimepipeline.FlowConstructionPublicationReader
	runtimebus.EventStore
	runtimereplycontext.Store
	runtimerunlifecycle.OperationOwner
	runtimedelivery.Store
	runtimebus.ActiveAgentDescriptorLister
	runtimepipeline.WorkflowInstancePersistenceReader
	runtimebus.PreparedPublishEventReader
	runtimebus.TargetFailureDeadLetterRecorder
	runtimebus.RunOriginReader
}

func testAuthorActivityRuntimeContext(ctx context.Context) context.Context {
	return runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.RuntimeScope(authorActivityTestRuntimeInstanceID))
}

func apiTestOriginalProcessContext(t testing.TB, ctx context.Context, selected any) context.Context {
	t.Helper()
	return originalAPIFixtureContext(t, ctx, selected)
}

func bindAPITestHandlerOriginalProcess(t testing.TB, handler *Handler, ctx context.Context) {
	t.Helper()
	for name, method := range handler.handlers {
		handler.handlers[name] = func(requestCtx context.Context, request Request) (any, error) {
			if !startupownership.HasMutationAuthority(requestCtx) {
				requestCtx = startupownership.CarryMutationAuthority(requestCtx, ctx)
			}
			return method(requestCtx, request)
		}
	}
	original, err := startupownership.CaptureMutationAuthority(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.workOwner.BindOriginalProcess(original.ProcessAuthority().LeaseStamp()); err != nil {
		t.Fatal(err)
	}
}

func testAuthorActivityContext(ctx context.Context) context.Context {
	return testAuthorActivityContextForSource(ctx, authorActivityTestSourceArtifactFact)
}

func testAuthorActivityContextForSource(ctx context.Context, fact runtimecorrelation.SourceArtifactFact) context.Context {
	return testAuthorActivityContextForRuntime(ctx, authorActivityTestRuntimeInstanceID, fact)
}

func testAuthorActivityContextForRuntime(ctx context.Context, runtimeID string, fact runtimecorrelation.SourceArtifactFact) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := fact.Validate(); err != nil {
		panic(err)
	}
	ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeID)
	ctx = runtimecorrelation.WithSourceArtifactFact(ctx, fact)
	return runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(
		runtimeID, fact.BundleHash(),
	))
}

func testAuthorActivityRequest(req *http.Request) *http.Request {
	if req == nil {
		return nil
	}
	return req.WithContext(testAuthorActivityRuntimeContext(req.Context()))
}

func newScopedAPITestEventBus(t *testing.T, eventStore runtimebus.EventStore, options ...runtimebus.EventBusOptions) (*runtimebus.EventBus, error) {
	return newScopedAPITestEventBusWithDataCatalog(t, eventStore, nil, options...)
}

func admittedAPITestBusContext(t testing.TB, ctx context.Context, bus *runtimebus.EventBus) context.Context {
	t.Helper()
	admitted, err := bus.AdmitSourceArtifactFact(ctx)
	if err != nil {
		t.Fatalf("admit API fixture source context: %v", err)
	}
	return admitted
}

func admittedAPICompiledSourceContext(t *testing.T, ctx context.Context, selected runtimebus.EventStore, source semanticview.Source) context.Context {
	t.Helper()
	ctx = originalAPIFixtureContext(t, ctx, selected)
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		t.Fatal("API fixture requires its compiled captured source")
	}
	if err := retainAPITestCompiledRoot(ctx, selected, bundle); err != nil {
		t.Fatal(err)
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	if err := runtimecorrelation.CheckRootAdmissionContext(ctx, rooted.Admission().Reference()); err != nil {
		t.Fatal(err)
	}
	fact := sourceartifactfixture.FactFor(rooted.Artifact())
	if prior, ok := runtimecorrelation.SourceArtifactFactFromContext(ctx); ok && !prior.Matches(fact) {
		t.Fatal("API fixture source fact conflicts with its captured root")
	}
	return runtimecorrelation.WithRootAdmission(testAuthorActivityContextForSource(ctx, fact), rooted.Admission())
}

func retainAPITestCompiledRoot(ctx context.Context, selected runtimebus.EventStore, bundle *runtimecontracts.WorkflowContractBundle) error {
	rooted, err := bundle.RootedSource()
	if err != nil {
		return fmt.Errorf("API test source requires captured rooted compilation: %w", err)
	}
	owner, ok := selected.(sourceartifactfixture.RootedWriter)
	if !ok {
		return fmt.Errorf("API test store %T lacks compiled root retention", selected)
	}
	if _, err := owner.EnsureRootedSource(ctx, rooted); err != nil {
		return fmt.Errorf("retain exact API test compiled root: %w", err)
	}
	return nil
}

func newScopedAPITestEventBusWithDataCatalog(t *testing.T, eventStore runtimebus.EventStore, exactCatalog *durabledata.Catalog, options ...runtimebus.EventBusOptions) (*runtimebus.EventBus, error) {
	t.Helper()
	opts := runtimebus.EventBusOptions{}
	if len(options) > 0 {
		opts = options[0]
	}
	if !opts.ExecutionPosture.Valid() {
		opts.ExecutionPosture = executionposture.Live
	}
	if strings.TrimSpace(opts.RuntimeInstanceID) == "" {
		opts.RuntimeInstanceID = authorActivityTestRuntimeInstanceID
	}
	if opts.SourceArtifactFact.BundleHash() == "" {
		opts.SourceArtifactFact = authorActivityTestSourceArtifactFact
	}
	registrationContext := context.Background()
	if _, native := eventStore.(agentfixture.Store); native {
		registrationContext = testAuthorActivityContextForRuntime(registrationContext, opts.RuntimeInstanceID, opts.SourceArtifactFact)
		if opts.MutationContext == nil {
			registrationContext = originalAPIFixtureContext(t, registrationContext, eventStore)
			opts.MutationContext = func(ctx context.Context) (context.Context, error) {
				if startupownership.HasMutationAuthority(ctx) {
					return startupownership.FreezeMutationAuthority(ctx)
				}
				return startupownership.FreezeMutationAuthority(startupownership.CarryMutationAuthority(ctx, registrationContext))
			}
		} else {
			var err error
			registrationContext, err = opts.MutationContext(registrationContext)
			if err != nil {
				return nil, err
			}
		}
	}
	if opts.CarryMutationContext == nil {
		opts.CarryMutationContext = startupownership.CarryMutationAuthority
	}
	if opts.PayloadAdmitter == nil && opts.ContractBundle != nil {
		opts.PayloadAdmitter = runtimepkg.NewRuntimePayloadAdmitter(nil, opts.ContractBundle, opts.SourceArtifactFact)
	}
	if opts.PayloadAdmitter == nil {
		opts.PayloadAdmitter = func(_ context.Context, event events.Event, payloadProducer events.PayloadProducer) (events.PayloadAdmission, error) {
			flowID := payloadProducer.FlowID()
			return eventtest.PayloadAdmission(event, flowID, string(event.Type()))
		}
	}
	if binder, ok := eventStore.(runtimepkg.EventPayloadAdmissionBinder); ok {
		binder.SetEventPayloadAdmitter(opts.PayloadAdmitter)
	}
	if opts.WorkOwner == nil {
		opts.WorkOwner = newAPITestRuntimeWorkOccurrence(t, opts.RuntimeInstanceID, opts.SourceArtifactFact.BundleHash())
	}
	setup, setupErr := opts.WorkOwner.Begin(registrationContext)
	if setupErr != nil {
		return nil, setupErr
	}
	defer func() {
		if err := setup.Done(); err != nil {
			t.Error(err)
		}
	}()
	setupCtx := setup.Context()
	if selected, native := eventStore.(agentfixture.Store); native {
		setupCtx, setupErr = agentfixture.ProcessContext(t, setupCtx, selected)
		if setupErr != nil {
			return nil, setupErr
		}
	}
	if registrar, ok := eventStore.(apiTestBundleDataCatalogRegistrar); ok {
		catalog := durabledata.Catalog{BundleHash: opts.SourceArtifactFact.BundleHash()}
		if exactCatalog != nil {
			catalog = *exactCatalog
			if catalog.BundleHash != opts.SourceArtifactFact.BundleHash() {
				return nil, fmt.Errorf("API test data catalog %s does not match selected source %s", catalog.BundleHash, opts.SourceArtifactFact.BundleHash())
			}
		}
		artifact := authorActivityTestSourceArtifact
		if bundle, ok := semanticview.Bundle(opts.ContractBundle); ok && bundle.SourceArtifact != nil {
			if err := retainAPITestCompiledRoot(setupCtx, eventStore, bundle); err != nil {
				return nil, err
			}
			if opts.SourcePrices == nil {
				rooted, err := bundle.RootedSource()
				if err != nil {
					return nil, err
				}
				priceCtx := runtimecorrelation.WithRootAdmission(setupCtx, rooted.Admission())
				opts.SourcePrices = runlifecyclefixture.UncappedSourcePrices(t, priceCtx, ".")
			}
			if exactCatalog == nil {
				var err error
				catalog, err = runtimecontracts.BuildDurableDataCatalog(bundle)
				if err != nil {
					return nil, fmt.Errorf("build API test bundle data catalog: %w", err)
				}
			}
			artifact = bundle.SourceArtifact
		} else if opts.ContractBundle != nil && len(opts.ContractBundle.DurableDataDeclarations()) != 0 {
			return nil, fmt.Errorf("API test data declarations require an admitted compiled bundle")
		}
		if artifact.BundleHash() != opts.SourceArtifactFact.BundleHash() {
			return nil, fmt.Errorf("API test source artifact %s does not match selected source %s", artifact.BundleHash(), opts.SourceArtifactFact.BundleHash())
		}
		register := true
		if reader, ok := eventStore.(interface {
			ListDataDeclarationSummaries(context.Context, string) ([]durabledata.DeclarationSummary, error)
		}); ok {
			existing, err := reader.ListDataDeclarationSummaries(setupCtx, catalog.BundleHash)
			if err != nil {
				return nil, fmt.Errorf("read API test source artifact/data catalog: %w", err)
			}
			register = len(existing) == 0
		}
		if register {
			if _, err := registrar.EnsureSourceArtifactWithData(registrationContext, artifact, catalog); err != nil {
				return nil, fmt.Errorf("ensure API test source artifact/data catalog: %w", err)
			}
		}
	}
	if !opts.ReceiverExecution.Configured() {
		opts.ReceiverExecution = eventreceiver.NormalExecution()
	}
	if opts.PipelineObligations == nil {
		if provider, ok := eventStore.(interface {
			PipelineObligations() runtimepipelineobligation.Store
		}); ok {
			opts.PipelineObligations = provider.PipelineObligations()
		}
	}
	if opts.PipelineObligations != nil {
		durable, ok := eventStore.(apiTestDurableEventStore)
		if !ok {
			return nil, fmt.Errorf("API durable event-store fixture %T lacks exact durable roles", eventStore)
		}
		opts.Durable = runtimebus.DurableDependencies{
			ScenarioSetup:            opts.Durable.ScenarioSetup,
			Instances:                durable,
			ConstructionPublications: durable,
			ReplyContext:             durable,
			RunLifecycle:             durable,
			DeliveryLifecycle:        durable,

			ActiveAgents: durable,

			PreparedEvents:        durable,
			TargetFailureRecorder: durable,
		}
	}
	deliveryStore, hasDeliveryStore := eventStore.(runtimedelivery.Store)
	if hasDeliveryStore && opts.PipelineObligations != nil && opts.DeliveryAuthority.Kind() == "" {
		authority, err := runtimedelivery.NewNormalExecutionAuthority(
			opts.SourceArtifactFact,
			opts.RuntimeInstanceID,
			1,
		)
		if err != nil {
			return nil, err
		}
		if err := deliveryStore.ActivateDeliveryAuthority(
			registrationContext,
			authority,
		); err != nil {
			return nil, err
		}
		opts.DeliveryAuthority = authority
	}
	if registrar, ok := eventStore.(authorActivityTestCatalogRegistrar); ok {
		descriptors, err := authorActivityTestDescriptors(opts.ContractBundle)
		if err != nil {
			return nil, err
		}
		lease, err := registrar.RegisterAuthorActivityEventCatalog(
			runtimeauthoractivity.BundleScope(opts.RuntimeInstanceID, opts.SourceArtifactFact.BundleHash()), descriptors,
		)
		if err != nil {
			return nil, err
		}
		t.Cleanup(lease.Release)
	}
	var bus *runtimebus.EventBus
	var err error
	var constructor *manager.AgentManager
	if opts.PipelineObligations != nil && opts.ContractBundle != nil {
		if opts.TemplateInstancePlanner != nil || opts.FlowActivationFinalizer != nil {
			return nil, fmt.Errorf("API durable fixture owns its canonical construction composition")
		}
		opts.TemplateInstancePlanner = runtimepipeline.FlowInstanceActivationPlannerFunc(func(ctx context.Context, request runtimepipeline.FlowInstanceActivationRequest) (runtimepipeline.FlowInstanceActivationPlan, error) {
			return constructor.PrepareFlowInstanceActivation(ctx, request)
		})
		// Component API proofs acknowledge construction; served qualification
		// separately proves executable topology and attachment readiness.
		opts.FlowActivationFinalizer = runtimepipeline.CommittedFlowInstanceActivationFinalizerFunc(func(_ context.Context, committed runtimepipeline.CommittedFlowInstanceActivation) error {
			if !committed.Acknowledged {
				return fmt.Errorf("component construction was not acknowledged")
			}
			return committed.Validate()
		})
	}
	if opts.PipelineObligations == nil {
		bus, err = runtimebus.NewEphemeralEventBusWithOptions(eventStore, opts)
	} else {
		bus, err = runtimebus.NewEventBusWithOptions(eventStore, opts)
	}
	if err != nil {
		return nil, err
	}
	if opts.TemplateInstancePlanner != nil {
		constructor, err = newAPITestFlowConstructor(t, eventStore, bus, opts)
		if err != nil {
			return nil, err
		}
	}
	bus.SetCommittedAgentReadinessFinalizer(runtimebus.CommittedAgentReadinessFinalizerFunc(func(_ context.Context, event events.Event, routes []events.DeliveryRoute) error {
		for _, route := range routes {
			if route.Recipient.IsAgent() && route.AgentIdentity.RunID != event.RunID() {
				return fmt.Errorf("API test agent route run %s does not match event run %s", route.AgentIdentity.RunID, event.RunID())
			}
		}
		return nil
	}))
	t.Cleanup(func() {
		if err := bus.ResetInMemoryState(); err != nil {
			t.Errorf("retire API test EventBus queues: %v", err)
		}
	})
	if hasDeliveryStore && opts.PipelineObligations != nil {
		coordinator, err := runtimedeliverycontinuation.New(
			deliveryStore,

			opts.DeliveryAuthority,
			opts.WorkOwner,
			bus,
			func(_ context.Context, reportErr error) {
				t.Errorf("API test delivery continuation failed: %v", reportErr)
			})

		if err != nil {
			return nil, err
		}
		if err := bus.SetDeliveryContinuationOwner(coordinator); err != nil {
			return nil, err
		}
		if err := coordinator.Start(registrationContext); err != nil {
			return nil, err
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(registrationContext), 5*time.Second)
			defer cancel()
			if err := coordinator.Retire(ctx); err != nil {
				t.Errorf("retire API test delivery continuation: %v", err)
			}
		})
	}
	return bus, nil
}

func newAPITestFlowConstructor(t *testing.T, selected runtimebus.EventStore, bus *runtimebus.EventBus, opts runtimebus.EventBusOptions) (*manager.AgentManager, error) {
	t.Helper()
	persistence, ok := selected.(runtimepipeline.WorkflowPersistenceOwner)
	if !ok {
		return nil, fmt.Errorf("API constructor fixture lacks workflow persistence")
	}
	coordinator := runtimepipeline.NewPipelineCoordinatorWithOptions(bus, completeAPITestDurableWorkflowOptions(t, selected, bus, runtimepipeline.PipelineCoordinatorOptions{
		Module: newRunCompletionSystemNodeModule(t, opts.ContractBundle), Persistence: runtimepipeline.NewWorkflowPersistence(persistence),
		SourceArtifactFact: opts.SourceArtifactFact,
	}))
	return manager.NewAgentManagerWithOptions(bus, nil, manager.AgentManagerOptions{
		ExecutionPosture: executionposture.Live, ReceiverExecution: eventreceiver.NormalExecution(),
		MutationContext: opts.MutationContext, CarryMutationContext: opts.CarryMutationContext,
		SemanticSource: opts.ContractBundle, SourceArtifactFact: opts.SourceArtifactFact, WorkflowInstances: coordinator,
	}), nil
}
func mustAPITestSourceArtifactNamed(name string) *sourceartifact.AdmittedSourceArtifact {
	artifact, err := sourceartifact.AdmitMembers(map[string][]byte{
		"manifest.yaml": []byte("version: 1.0.0\nplatform_version: '*'\n"),
		"schema.yaml":   []byte("# " + name + "\nstages: []\n"),
	})
	if err != nil {
		panic(err)
	}
	return artifact
}

func newAPITestRuntimeWorkOccurrence(t *testing.T, runtimeInstanceID, bundleHash string) *worklifetime.RuntimeOccurrence {
	t.Helper()
	process := worklifetime.NewProcess()
	occurrence, err := process.NewRuntime(context.Background(), worklifetime.RuntimeIdentity{
		RuntimeInstanceID: strings.TrimSpace(runtimeInstanceID),
		BundleHash:        strings.TrimSpace(bundleHash),
	})
	if err != nil {
		t.Fatalf("create API test runtime work occurrence: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := occurrence.RetireAndWait(ctx); err != nil {
			t.Errorf("retire API test runtime work: %v", err)
		}
		process.Retire()
		if _, err := process.Join(ctx); err != nil {
			t.Errorf("join API test process work: %v", err)
		}
	})
	return occurrence
}

func registerScopedAPITestCatalog(t *testing.T, target authorActivityTestCatalogRegistrar, source semanticview.Source) {
	t.Helper()
	descriptors, err := authorActivityTestDescriptors(source)
	if err != nil {
		t.Fatalf("project API test author activity catalog: %v", err)
	}
	lease, err := target.RegisterAuthorActivityEventCatalog(
		runtimeauthoractivity.BundleScope(authorActivityTestRuntimeInstanceID, authorActivityTestSourceArtifactFact.BundleHash()), descriptors,
	)
	if err != nil {
		t.Fatalf("register API test author activity catalog: %v", err)
	}
	t.Cleanup(lease.Release)
}

func authorActivityTestDescriptors(source semanticview.Source) ([]runtimeauthoractivity.EventDescriptor, error) {
	descriptors, err := runtimepkg.AuthorActivityEventDescriptors(source)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]runtimeauthoractivity.EventDescriptor, len(authorActivityTestDifferentEventTypes)+len(descriptors))
	for _, name := range authorActivityTestDifferentEventTypes {
		byName[name] = runtimeauthoractivity.EventDescriptor{EventType: name, Disposition: runtimeauthoractivity.StoryDifferent}
	}
	for _, descriptor := range descriptors {
		byName[descriptor.EventType] = descriptor
	}
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	descriptors = descriptors[:0]
	for _, name := range names {
		descriptors = append(descriptors, byName[name])
	}
	return descriptors, nil
}
