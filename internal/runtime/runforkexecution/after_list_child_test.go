package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	rootruntime "github.com/division-sh/swarm/internal/runtime"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/loopruntime"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

type afterListOwedRead struct {
	SelectedContractForkLifecycle
	read       chan<- []string
	afterRead  func()
	checkpoint func(runfork.SelectedLiveOwedCut, bool)
}

func (s afterListOwedRead) ReadSelectedOwedAnchors(ctx context.Context, authority effects.Authority, cut runfork.SelectedLiveOwedCut) ([]string, error) {
	ids, err := s.SelectedContractForkLifecycle.ReadSelectedOwedAnchors(ctx, authority, cut)
	if err == nil {
		if s.afterRead != nil {
			s.afterRead()
		}
		select {
		case s.read <- slices.Clone(ids):
		default:
		}
	}
	return ids, err
}

func (s afterListOwedRead) FinishActivatedSelectedFork(ctx context.Context, authority effects.Authority, grant startupownership.GenerationGrant, cut runfork.SelectedLiveOwedCut, source semanticview.Source) (bool, error) {
	if s.checkpoint != nil {
		s.checkpoint(cut, false)
	}
	committed, err := s.SelectedContractForkLifecycle.FinishActivatedSelectedFork(ctx, authority, grant, cut, source)
	if committed && err == nil && s.checkpoint != nil {
		s.checkpoint(cut, true)
	}
	return committed, err
}

func TestSelectedSweepFollowOnSurvivesHandoffBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedSweepFollowOn(t, runForkTestContext(t), newActivityForkFixture(t, backend), "")
		})
	}
}

func TestSelectedLastSweepCallOutlastsQuietWindowBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedSweepFollowOn(t, runForkTestContext(t), newActivityForkFixture(t, backend), "long-call")
		})
	}
}

type lateSweepRequestCut struct {
	pipeline.WorkflowPersistenceOwner
	queued  atomic.Bool
	request chan string
}

func (c *lateSweepRequestCut) QueueableRunDispatchBlocked(context.Context, string) (bool, error) {
	return c.queued.Load(), nil
}

func (*lateSweepRequestCut) QueueableRunDispatchParked(context.Context, string) (bool, error) {
	return false, nil
}

func (c *lateSweepRequestCut) CommitWorkflowEngineMutation(ctx context.Context, cmd pipeline.WorkflowEngineMutationCommand) (pipeline.CommittedWorkflowEngineMutation, error) {
	result, err := c.WorkflowPersistenceOwner.CommitWorkflowEngineMutation(ctx, cmd)
	if err == nil && result.Committed {
		for _, publication := range result.Publications {
			if event := publication.CommittedDurablePublicationIntent().Event; event.Type() == "platform.activity_requested" {
				c.queued.Store(true)
				select {
				case c.request <- event.ID():
				default:
				}
			}
		}
	}
	return result, err
}

func refusePressDuringLastService(t *testing.T, ctx context.Context, owner SelectedContractExecutionOwner, contexts *rootruntime.RuntimeContextManager, run string) func() {
	t.Helper()
	store := owner.ports.fork.(pendingReplyExecutionStore)
	card := requirePendingReplyCard(t, ctx, store, run)
	principal, err := store.EnsureOperatorPrincipal(ctx, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	request, mutation := branchCardDecision(card, principal.ID, "approve")
	decision, _ := mutation.Decision()
	_, replayed, selected, err := owner.CommitSelectedDecisionCardMutation(ctx, run, request, mutation)
	var pending *runfork.SelectedForkDecisionTakeoverPending
	stored, cardErr := store.GetDecisionCard(ctx, card.CardID)
	_, found, eventErr := storetest.ReadCanonicalEventRecord(ctx, owner.ports.fork, decision.DecisionEventID)
	if !errors.As(err, &pending) || !selected || replayed || stored.Status != "pending" || found || errors.Join(cardErr, eventErr) != nil {
		t.Fatalf("last-sweep press changed the card or refused incorrectly: selected=%t replay=%t card=%s found=%t err=%v", selected, replayed, stored.Status, found, errors.Join(err, cardErr, eventErr))
	}
	return func() {
		if _, _, selected, err := owner.CommitSelectedDecisionCardMutation(ctx, run, request, mutation); err != nil || selected {
			t.Fatalf("post-transfer control did not select the ordinary owner: selected=%t err=%v", selected, err)
		}
		use, _, _, err := contexts.AcquireRun(ctx, run)
		if err != nil || use == nil {
			t.Fatalf("ordinary fork custody: %v", err)
		}
		owned := correlation.WithRunID(correlation.WithSourceArtifactFact(use.WorkContext(), use.Context.SourceArtifactFact), run)
		owned = authoractivity.WithScope(owned, authoractivity.BundleScope(use.Runtime().Options.RuntimeInstanceID, use.Context.SourceArtifactFact.BundleHash()))
		_, replayed, err := use.Runtime().Pipeline.CommitDecisionCardMutation(owned, request, mutation)
		if err := errors.Join(err, use.Done()); err != nil || replayed {
			t.Fatalf("ordinary press after transfer: replay=%t err=%v", replayed, err)
		}
		stored, err := store.GetDecisionCard(ctx, card.CardID)
		if err != nil || stored.DecisionEventID != decision.DecisionEventID || stored.Verdict != "approve" {
			t.Fatalf("ordinary press not stored once: card=%+v err=%v", stored, err)
		}
	}
}

func TestSelectedSweepParkedScopeBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, mode := range []string{"receiverless", "outside", "agent", "chain", "fail-alone", "feed", "feed-unstamped", "feed-ordinal", "begun", "foreign", "fault"} {
				t.Run(mode, func(t *testing.T) {
					proveSelectedSweepFollowOn(t, runForkTestContext(t), newActivityForkFixture(t, backend), mode)
				})
			}
		})
	}
}

func proveSelectedSweepFollowOn(t *testing.T, ctx context.Context, fixture activityForkFixture, mode string) {
	t.Helper()
	fixture.live = true
	owner, native := fixture.owner, fixture.owner.ports.fork
	ingressCtx := ctx
	ctx = originalSelectedFixtureContext(t, ctx, native.(startupownership.Store))
	var calls atomic.Int32
	const window = 300 * time.Millisecond
	lateCall := mode == "long-call"
	serviceEntered, serviceRelease := make(chan struct{}), make(chan struct{})
	finishService := sync.OnceFunc(func() { close(serviceRelease) })
	var lastRead atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if lateCall {
			if !lastRead.Load() {
				t.Error("authored service call entered before the last owed read")
			}
			if n == 1 {
				close(serviceEntered)
			}
			select {
			case <-serviceRelease:
			case <-r.Context().Done():
				t.Error("last-sweep service call was canceled")
				return
			}
		}
		_, _ = w.Write([]byte(`{"value":"unexpected repeat"}`))
	}))
	t.Cleanup(func() { finishService(); server.Close() })
	selection := runfork.RunForkContractSelection{Mode: "selected_contracts"}
	loaded := selectedContractActivityDeclaredSourceWithResultConsumer(t, server.URL, http.MethodPost, selection, mode != "receiverless", mode)
	source, original, entity := uuid.NewString(), uuid.NewString(), flowidentity.EntityID("flow_a")
	at := time.Now().UTC().Truncate(time.Microsecond)
	activation, err := loopruntime.New(source, entity, "flow_a", "revision", "revision_id", uuid.NewString(), "review", 3, at.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	node := mustRunForkNode("flow_a", "test-node")
	fact := activityidentity.Fact{RunID: source, SourceEventID: original, EntityID: entity, Owner: activityidentity.MustNodeOwner(node),
		ExecutionFlowID: "flow_a", HandlerEventKey: "review.requested", ActivityID: "connector", Tool: "provider.connector", Attempt: 1, RevisionID: activation.RevisionID}
	requestID := activityidentity.RequestEventID(fact)
	resultType := "flow_a/connector.succeeded"
	route := events.DeliveryRoute{Recipient: events.MustNodeDeliveryRecipient(node), Target: events.MustExistingEntityTarget(events.RouteIdentity{FlowID: "flow_a", FlowInstance: "flow_a", EntityID: entity})}
	options := SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.Live, ProcessCapability: owner.ports.contexts.capability,
		FailureDiagnostic: func(observed SelectedForkFailureDiagnostic) { t.Logf("selected failure: %v", observed.Cause) }}
	var activityCut *lateSweepRequestCut
	if lateCall {
		options.QuiescenceTimeout = window
		fixture.freshInput = true
		planner, _ := q1BranchPointSourceConstructor(t, ctx, owner, loaded)
		fixture.prepareRoot = planner.PrepareFlowInstanceActivation
		activityCut = &lateSweepRequestCut{WorkflowPersistenceOwner: native.(pipeline.WorkflowPersistenceOwner), request: make(chan string, 2)}
	}
	refusals := make(chan error, 1)
	negative := map[string]string{"feed-unstamped": "unfinished receiver delivery", "feed-ordinal": "not untouched or is a deployment ordinal",
		"begun": "is started or foreign", "foreign": "is started or foreign", "fault": "not untouched or is a deployment ordinal"}[mode]
	if negative != "" {
		options.FailureDiagnostic = func(observed SelectedForkFailureDiagnostic) { refusals <- observed.Cause }
	}
	var modelCalls atomic.Int32
	var runtime *rootruntime.Runtime
	var contexts *rootruntime.RuntimeContextManager
	if mode == "agent" {
		provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			modelCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"model":"request-A","choices":[{"message":{"role":"assistant","content":"accepted"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
		}))
		t.Cleanup(provider.Close)
		options.Config = selectedForkAPIProviderConfig(llmselection.BackendOpenAICompatible, "request-A", provider.URL)
		var err error
		options.ProviderCredentials, err = credentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := options.ProviderCredentials.Set(ctx, llmselection.OpenAICompatibleCredentialEnv, "test-key"); err != nil {
			t.Fatal(err)
		}
		runtime, contexts = ordinaryForkRuntimeFixture(t, ctx, native, owner, loaded, executionposture.Live, options)
		fixture.prepareRoot = func(ctx context.Context, req pipeline.FlowInstanceActivationRequest) (pipeline.FlowInstanceActivationPlan, error) {
			ctx = correlation.WithRootAdmission(ctx, loaded.RootedSource.Admission())
			req.ContractBundle = runtime.Options.WorkflowModule.SemanticSource()
			return runtime.Manager.PrepareFlowInstanceActivation(ctx, req)
		}
	}
	parent := fixture.seedSource(t, ctx, loaded, source, entity, requestID, at, route, eventtest.StaticFlowRoutingSource("flow_a", "flow_a", entity), selectedContractActivityRequestPayload{
		ActivityID: fact.ActivityID, Tool: fact.Tool, Input: map[string]any{"value": "x"}, SuccessEvent: resultType, FailureEvent: "flow_a/connector.failed",
		EntityID: entity, FlowInstance: "flow_a", NodeID: fact.Owner.Key(), FlowID: "flow_a", HandlerEventKey: fact.HandlerEventKey,
		SourceEventID: original, SourceRunID: source, Generation: activation.Generation(), LoopStage: "review",
	})
	seedSelectedContractActivityLoop(t, ctx, fixture, loaded, parent, entity, activation, at)
	fixture.capture(t, ctx, source)
	if lateCall {
		requestID = parent.ID()
	} else {
		seedSelectedContractActivityAttempt(t, ctx, native, fact, activation.Generation(), "succeeded", resultType, "", "", at)
	}
	if runtime == nil {
		runtime, contexts = liveForkRuntimeFixture(t, ctx, native, owner, loaded, source, executionposture.Live, options)
	} else {
		control := authoractivity.WithScope(ctx, authoractivity.BundleScope(runForkTestRuntimeInstanceID, loaded.SourceArtifactFact.BundleHash()))
		outcome, err := native.(runcontrol.Store).PauseRunControlOutcome(control, runcontrol.TransitionRequest{RunID: source, Reason: "retained fork source", ControlledBy: "native fixture", Now: time.Now().UTC()})
		if err != nil || !outcome.Acknowledged || outcome.State.Status != "paused" {
			t.Fatalf("park ordinary source: %+v err=%v", outcome, err)
		}
	}

	read := make(chan []string, 1)
	committed := make(chan events.Event, 1)
	claimResult := make(chan error, 1)
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	observe := func(ctx context.Context, event events.Event) {
		if event.RunID() == source || string(event.Type()) != resultType {
			return
		}
		if mode == "begun" {
			reader := native.(interface {
				DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
			})
			snapshots, err := reader.DeliverySnapshotsForEvent(ctx, event.ID())
			if err != nil || len(snapshots) != 1 {
				claimResult <- fmt.Errorf("load exact claim: rows=%d err=%v", len(snapshots), err)
				return
			}
			claim, err := owner.ports.busDurable.DeliveryLifecycle.ClaimDelivery(ctx, snapshots[0].Authority, event, snapshots[0].Route)
			if err != nil || !claim.Acknowledged || claim.Disposition != deliverylifecycle.ClaimAcquired || claim.Snapshot.ClaimVersion != 1 {
				claimResult <- fmt.Errorf("claim exact begun control: disposition=%s version=%d err=%v", claim.Disposition, claim.Snapshot.ClaimVersion, err)
				return
			}
			claimResult <- nil
		}
		select {
		case committed <- event:
		case <-ctx.Done():
			return
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	switch native := native.(type) {
	case *store.SQLiteRuntimeStore:
		owner.ports.events = selectedActivityCrashSQLitePublication{native, observe}
	case *store.PostgresStore:
		owner.ports.events = selectedActivityCrashPostgresPublication{native, observe}
	default:
		t.Fatalf("expected the original native store: %T", native)
	}
	request := SelectedContractExecutionRequest{SourceRunID: source, At: requestID, Owner: owner,
		LiveRuntime: runtime, LiveContexts: contexts, LiveRuns: native.(runlifecycle.LiveRunReader),
		SourceLoader: &fakeSelectedContractSourceLoader{loaded: loaded}, ContractSelection: selection,
		AgentRuntime:  options,
		ForkOperation: selectedForkFixtureOperation(t, loaded, source, requestID),
	}
	if lateCall {
		owner.ports.workflow = pipeline.NewWorkflowPersistence(activityCut)
	}
	if strings.HasPrefix(mode, "feed") {
		data := native.(interface {
			ExecuteDataSourceOperation(context.Context, durabledata.SourceCommand) (durabledata.SourceOperationResult, error)
		})
		ref := durabledata.DeclarationRef{FlowPath: ".", EventName: "park.feed"}
		version, err := data.ExecuteDataSourceOperation(ctx, durabledata.SourceCommand{Operation: "import", SourceInvocationID: uuid.NewString(), Actor: "park-proof",
			BundleHash: loaded.SourceArtifactFact.BundleHash(), Declaration: ref, ExpectedHead: durabledata.AbsentHead(), InputFormat: "jsonl", Input: []byte("{\"account_id\":\"only-row\"}\n")})
		if err != nil || version.Candidate.VersionID == "" {
			t.Fatalf("import exact feed: %+v err=%v", version, err)
		}
		request.DataPinOverrides = []durabledata.ExplicitPin{{Declaration: ref, VersionID: version.Candidate.VersionID}}
		request.ForkOperation.DataPinOverrides = slices.Clone(request.DataPinOverrides)
	}
	staged := q1StageBranchPointComponent(t, ctx, request)
	t.Cleanup(resume)
	c := staged.container
	p := staged.prepared
	out, err := c.activateLiveHandoff(p, request, SelectedContractExecutionResult{Materialization: staged.materialized})
	if err != nil || !out.Activation.Activated {
		t.Fatalf("activate live fork: %+v %v", out.Activation, err)
	}
	ack, found, err := native.LoadForkOperationByID(ctx, p.forkOperation.OperationID)
	if err != nil || !found || ack.Status != runfork.ForkOperationActivated {
		t.Fatalf("read live ACK: found=%t status=%s err=%v", found, ack.Status, err)
	}
	// Leave a real, committed input for recovery rather than sending it on the
	// foreground publication path. No receipts, routes or outcomes are injected.
	var parentID string
	if lateCall {
		c.attachment.runtime.bus.SetRunDispatchGate(activityCut)
	} else {
		inputs, err := c.commitSelectedInputs()
		if err != nil || len(inputs) != 1 {
			t.Fatalf("stage one selected input: inputs=%d err=%v", len(inputs), err)
		}
		input := inputs[0]
		if err := c.attachment.runtime.bus.AbandonPreparedPublish(input.ctx, input.prepared); err != nil {
			t.Fatal(err)
		}
		parentID = input.prepared.Event.ID()
		c.attachment.selectedForkEventInputs = nil
	}
	ports := *c.ports
	probe := afterListOwedRead{SelectedContractForkLifecycle: native, read: read, afterRead: func() {
		lastRead.Store(true)
		if activityCut != nil {
			activityCut.queued.Store(false)
		}
	}}
	if mode == "foreign" || mode == "fault" || mode == "feed-ordinal" {
		probe.checkpoint = func(cut runfork.SelectedLiveOwedCut, committed bool) {
			if committed || len(cut.Parked) != 1 {
				return
			}
			switch mode {
			case "foreign":
				id, err := deliverylifecycle.DeliveryID(requestID, route)
				if err != nil {
					t.Error(err)
					return
				}
				cut.Parked[0].DeliveryIDs[0] = id
			case "fault":
				if err := storetest.DeleteCommittedReplayScope(ctx, native, cut.Parked[0].EventID); err != nil {
					t.Error(err)
				}
			case "feed-ordinal":
				outcomes, err := storetest.ReadFanOutPublishedOutcomeStorage(ctx, native, staged.materialized.ForkRunID)
				if err != nil || len(outcomes) != 1 {
					t.Errorf("no exact feed ordinal to cross: %+v err=%v", outcomes, err)
					return
				}
				cut.Parked[0].EventID = outcomes[0].EventID
				cut.Parked[0].DeliveryIDs = nil
			}
		}
	}
	if strings.HasPrefix(mode, "retained_sweep_") {
		probe.checkpoint = func(cut runfork.SelectedLiveOwedCut, committed bool) {
			if committed != (mode == selectedSweepAfterCommit) || len(cut.Parked) != 1 || len(cut.Parked[0].DeliveryIDs) != 1 {
				return
			}
			pipe := os.NewFile(3, "selected-sweep-checkpoint")
			if err := json.NewEncoder(pipe).Encode(selectedForkCrashCheckpoint{SourceRun: source, ForkRun: staged.materialized.ForkRunID, Parked: &cut.Parked[0]}); err != nil {
				t.Error(err)
			}
			_ = pipe.Close()
			var wake [1]byte
			_, _ = os.Stdin.Read(wake[:])
		}
	}
	ports.fork = probe
	c.ports = &ports
	c.RetainActivated(p, nil)
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var owed []string
	select {
	case owed = <-read:
	case <-wait.Done():
		t.Fatal("selected sweep did not read owed membership")
	}
	runID := staged.materialized.ForkRunID
	var afterTransfer func()
	if lateCall {
		defer finishService()
		select {
		case parentID = <-activityCut.request:
		case <-wait.Done():
			t.Fatal("no fresh committed request for this sweep")
		}
		select {
		case <-serviceEntered:
		case <-wait.Done():
			t.Fatal("last-sweep service was not called")
		}
		afterTransfer = refusePressDuringLastService(t, wait, owner, contexts, runID)
		select {
		case <-time.After(3 * window):
		case <-wait.Done():
			t.Fatal(wait.Err())
		}
		finishService()
	}
	var child events.Event
	select {
	case child = <-committed:
	case err := <-claimResult:
		if err != nil {
			t.Fatal(err)
		}
		child = <-committed
	case <-wait.Done():
		t.Fatal("selected sweep did not commit a follow-on activity result")
	}
	// A fresh activity result shares the request's authored parent. The
	// request itself is the owed publication whose receipt we check below.
	physicalParent := parentID
	if lateCall {
		request, found, err := storetest.ReadCanonicalEventRecord(wait, native, parentID)
		physicalParent = request.ParentEventID()
		if err != nil || !found || request.RunID() != runID || request.Type() != "platform.activity_requested" || physicalParent == "" || !slices.Contains(owed, physicalParent) {
			t.Fatalf("missing exact activity request and cause: found=%t parent=%s err=%v", found, physicalParent, err)
		}
	}
	if !slices.Contains(owed, parentID) || slices.Contains(owed, child.ID()) || child.RunID() != runID || child.ParentEventID() != physicalParent {
		t.Fatalf("not the after-list child: owed=%v parent=%s child=%s child_parent=%s run=%s", owed, parentID, child.ID(), child.ParentEventID(), child.RunID())
	}
	state, err := storetest.ReadSelectedExecutionStorage(wait, native, runID)
	rows, rowErr := storetest.ReadEventDeliveryDiagnosticRows(wait, native, child.ID())
	wantReceivers := 1
	if mode == "receiverless" {
		wantReceivers = 0
	}
	if mode == "agent" {
		wantReceivers = 2
	}
	if err != nil || rowErr != nil || state.State != "running" || state.RunStatus != "live" || len(rows) != wantReceivers {
		t.Fatalf("held native commit: run=%+v rows=%+v errors=%v / %v", state, rows, err, rowErr)
	}
	var deliveryID, outside string
	if wantReceivers > 0 {
		deliveryID, err = deliverylifecycle.DeliveryID(child.ID(), route)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := owner.ports.busDurable.DeliveryLifecycle.Snapshot(wait, deliveryID)
		status, version := deliverylifecycle.StatusPending, int64(0)
		if mode == "begun" {
			status, version = deliverylifecycle.StatusInProgress, 1
		}
		if err != nil || snapshot.Status != status || snapshot.ClaimVersion != version {
			t.Fatalf("held child was not durably unstarted: row=%+v err=%v", snapshot, err)
		}
		if mode == "agent" {
			snapshots, err := selectedSweepReceivers(wait, native, child.ID())
			if err != nil || len(snapshots) != 2 || modelCalls.Load() != 0 || slices.ContainsFunc(snapshots, func(row deliverylifecycle.Snapshot) bool {
				return row.ClaimVersion != 0 || row.Status != deliverylifecycle.StatusPending || !row.ContinuationHandoffAt.IsZero()
			}) {
				t.Fatalf("agent receiver was not parked: rows=%+v calls=%d", rows, modelCalls.Load())
			}
		}
	}
	if mode == "outside" {
		generation, err := loopruntime.ForkGeneration(activation.Generation(), runID, entity)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(map[string]string{"revision_id": generation.RevisionID})
		if err != nil {
			t.Fatal(err)
		}
		fresh := eventtest.ExistingRunRootIngressWithRoutingSource(uuid.NewString(), "flow_a/review.outside", "operator", "", payload, 0, runID, child.Envelope(), child.RoutingSource(), time.Now().UTC())
		ordinaryScope := authoractivity.BundleScope(runForkTestRuntimeInstanceID, loaded.SourceArtifactFact.BundleHash())
		ordinary, cancelOrdinary := context.WithTimeout(correlation.WithRunID(authoractivity.WithScope(ingressCtx, ordinaryScope), runID), 5*time.Second)
		defer cancelOrdinary()
		if err := runtime.Bus.PublishAcknowledged(ordinary, fresh); err != nil {
			t.Fatal(err)
		}
		outside = requireOrdinaryChildClaimParked(t, wait, native, owner.ports.busDurable.DeliveryLifecycle, fresh)[0].DeliveryID
	}
	if strings.HasPrefix(mode, "feed") {
		outcomes, err := storetest.ReadFanOutPublishedOutcomeStorage(wait, native, runID)
		if err != nil || len(outcomes) != 1 {
			t.Fatalf("feed did not retain exactly one ordinal: %+v err=%v", outcomes, err)
		}
		reader := native.(interface {
			DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
		})
		id := outcomes[0].EventID
		receipt := storetest.ObservePipelineReceipt(t, wait, native, id)
		snapshots, err := reader.DeliverySnapshotsForEvent(wait, id)
		if err != nil || receipt.Count != 1 || receipt.Outcome != "success" {
			t.Fatalf("feed did not settle its exact ordinal pipeline: %s %+v err=%v", id, receipt, err)
		}
		if mode == "feed-unstamped" && (len(snapshots) != 1 || snapshots[0].Status != deliverylifecycle.StatusDelivered || !snapshots[0].ContinuationHandoffAt.IsZero()) {
			t.Fatalf("feed must retain its delivered, unstamped receiver: %+v", snapshots)
		}
	}
	t.Logf("after-list native commit: parent=%s child=%s owed=%v run=%+v child_deliveries=%+v", parentID, child.ID(), owed, state, rows)
	resume()
	if strings.HasPrefix(mode, "retained_sweep_") {
		<-wait.Done()
		t.Fatal("parked handoff did not reach the process-death checkpoint")
	}
	if negative != "" {
		select {
		case err := <-refusals:
			if err == nil || !strings.Contains(err.Error(), negative) {
				t.Fatalf("handoff did not refuse at %q: %v", negative, err)
			}
			t.Logf("handoff refused as required: %v", err)
		case <-wait.Done():
			t.Fatal("handoff did not refuse")
		}
		state, err := storetest.ReadSelectedExecutionStorage(wait, native, runID)
		if err != nil || state.State != "closed" || state.RunStatus != "failed" {
			t.Fatalf("refusal was not committed to this fork: %+v err=%v", state, err)
		}
		return
	}
	wantCalls := &calls
	if lateCall {
		if calls.Load() != 1 {
			t.Fatalf("last-sweep authored call was made %d times", calls.Load())
		}
		wantCalls = nil
	}
	proveSelectedSweepFollowOnOutcome(t, wait, native, runID, parentID, child.ID(), deliveryID, wantCalls, mode)
	if afterTransfer != nil {
		afterTransfer()
	}
	if mode == "agent" {
		snapshots, err := selectedSweepReceivers(wait, native, child.ID())
		if err != nil || len(snapshots) != 2 || modelCalls.Load() != 1 || !slices.ContainsFunc(snapshots, func(row deliverylifecycle.Snapshot) bool {
			return row.SubscriberClass == deliverylifecycle.SubscriberAgent
		}) {
			t.Fatalf("combined parked receivers did not survive: %+v calls=%d err=%v", snapshots, modelCalls.Load(), err)
		}
		for _, row := range snapshots {
			attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(wait, native, row.DeliveryID)
			if err != nil || row.ClaimVersion != 1 || row.Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime || len(attempts) != 1 {
				t.Fatalf("parked receiver %s did not run once under ordinary custody: row=%+v attempts=%+v err=%v", row.SubscriberClass, row, attempts, err)
			}
		}
	}
	if mode == "chain" {
		count, err := storetest.CountRunNamedEventStorage(wait, native, runID, "flow_a/review.forwarded")
		if err != nil || count != 1 {
			t.Fatalf("ordinary follow-on count=%d err=%v", count, err)
		}
	}
	if mode == "feed" {
		outcomes, err := storetest.ReadFanOutPublishedOutcomeStorage(wait, native, runID)
		if err != nil || len(outcomes) != 1 {
			t.Fatalf("feed did not retain exactly one ordinal: %+v err=%v", outcomes, err)
		}
	}
	if outside != "" {
		for {
			row, err := owner.ports.busDurable.DeliveryLifecycle.Snapshot(wait, outside)
			if err != nil || row.Status.Terminal() {
				if err != nil || row.Status != deliverylifecycle.StatusDelivered || row.ClaimVersion != 1 {
					t.Fatalf("parallel ordinary message did not deliver once: %+v err=%v", row, err)
				}
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if lateCall && calls.Load() != 1 {
		t.Errorf("last-sweep service calls after transfer: %d", calls.Load())
	}
	if event, found, err := storetest.ReadCanonicalEventRecord(wait, native, child.ID()); err != nil || !found || event.ParentEventID() != physicalParent {
		t.Errorf("follow-on no longer retained: found=%t parent=%s err=%v", found, event.ParentEventID(), err)
	}
	if after, found, err := native.LoadForkOperationByID(wait, p.forkOperation.OperationID); err != nil || !found || !reflect.DeepEqual(after, ack) {
		t.Errorf("follow-on changed the original ACK: found=%t status=%s err=%v", found, after.Status, err)
	}
}

func selectedSweepReceivers(ctx context.Context, native any, eventID string) ([]deliverylifecycle.Snapshot, error) {
	return native.(interface {
		DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
	}).DeliverySnapshotsForEvent(ctx, eventID)
}

func proveSelectedSweepFollowOnOutcome(t *testing.T, ctx context.Context, native any, runID, parent, child, deliveryID string, calls *atomic.Int32, variants ...string) {
	t.Helper()
	for {
		state, err := storetest.ReadSelectedExecutionStorage(ctx, native, runID)
		rows, rowErr := storetest.ReadEventDeliveryDiagnosticRows(ctx, native, child)
		if err != nil || rowErr != nil {
			t.Fatalf("read follow-on result: %v / %v", err, rowErr)
		}
		if state.State == "closed" && deliveryID == "" {
			p, c := storetest.ObservePipelineReceipt(t, ctx, native, parent), storetest.ObservePipelineReceipt(t, ctx, native, child)
			if state.RunStatus != "live" || len(rows) != 0 || p.Count != 1 || p.Outcome != "success" {
				t.Fatalf("receiver-less follow-on lost its handoff: run=%+v parent=%+v child=%+v rows=%+v", state, p, c, rows)
			}
			if c.Count == 1 && c.Outcome == "success" {
				return
			}
		}
		if state.State == "closed" && len(rows) > 0 && !slices.ContainsFunc(rows, func(row storetest.EventDeliveryDiagnosticRow) bool {
			return row.Status != "delivered" && row.Status != "dead_letter"
		}) {
			p := storetest.ObservePipelineReceipt(t, ctx, native, parent)
			c := storetest.ObservePipelineReceipt(t, ctx, native, child)
			attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, native, deliveryID)
			if err != nil {
				t.Fatal(err)
			}
			want := "delivered"
			if slices.Contains(variants, "fail-alone") {
				want = "dead_letter"
			}
			if state.RunStatus != "live" || slices.ContainsFunc(rows, func(row storetest.EventDeliveryDiagnosticRow) bool {
				return row.Status != want || want == "dead_letter" && row.Reason != "handler_terminal_failure"
			}) || len(attempts) != 1 || p.Count != 1 || p.Outcome != "success" || c.Count != 1 || c.Outcome != "success" || calls != nil && calls.Load() != 0 {
				t.Errorf("follow-on did not survive takeover: run=%+v delivery=%+v attempts=%+v parent_receipt=%+v child_receipt=%+v", state, rows[0], attempts, p, c)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("follow-on never settled: run=%+v deliveries=%+v", state, rows)
		case <-time.After(10 * time.Millisecond):
		}
	}
}
