package runforkexecution

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/deliverycontinuation"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkadmission"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/google/uuid"
)

type pendingDecisionCut struct {
	pipeline.WorkflowPersistenceOwner
	returnClaim func(context.Context, []engine.DurablePublicationPlan) error
	committed   chan pipeline.CommittedDecisionCardMutation
	err         chan error
	dispatch    <-chan struct{}
}

func (s *pendingDecisionCut) AcquireDecisionCardMutation(ctx context.Context, req apiidempotency.Request, mutation pipeline.DecisionCardMutation) (pipeline.DecisionCardMutationLease, error) {
	lease, err := s.WorkflowPersistenceOwner.AcquireDecisionCardMutation(ctx, req, mutation)
	if err != nil {
		return nil, err
	}
	return pendingDecisionCutLease{lease, s}, nil
}

type pendingDecisionCutLease struct {
	pipeline.DecisionCardMutationLease
	cut *pendingDecisionCut
}

func (l pendingDecisionCutLease) Commit(ctx context.Context, cmd pipeline.DecisionCardMutationCommand) (pipeline.CommittedDecisionCardMutation, error) {
	result, err := l.DecisionCardMutationLease.Commit(ctx, cmd)
	if err != nil || !result.Acknowledged || !result.HasPublication {
		return result, err
	}
	if l.cut.dispatch != nil {
		l.cut.committed <- result
		select {
		case <-l.cut.dispatch:
		case <-ctx.Done():
			return result, ctx.Err()
		}
		return result, nil
	}
	if err := l.cut.returnClaim(ctx, []engine.DurablePublicationPlan{cmd.Publication}); err != nil {
		l.cut.err <- err
	} else {
		l.cut.committed <- result
	}
	// Exit the foreground turn after its native ACK and release, before dispatch.
	runtime.Goexit()
	return result, err
}

func TestPendingDecisionEitherSideOfSelectedHandoffBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, cut := range []string{"before_last_read", "after_seal", "after_transfer"} {
				t.Run(cut, func(t *testing.T) { provePendingDecisionHandoffCut(t, backend, cut) })
			}
		})
	}
}

func TestBegunDecisionAtSelectedQuietCutBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, cut := range []string{"before_look", "after_look_before_seal", "slow_call"} {
				t.Run(cut, func(t *testing.T) { provePendingDecisionHandoffCut(t, backend, cut) })
			}
		})
	}
}

type decisionQuietProbe struct {
	worklifetime.Occurrence
	observe func(context.Context) error
}

func (p decisionQuietProbe) WaitForQuiescence(ctx context.Context) error { return p.observe(ctx) }

const decisionTestQuietLimit = 200 * time.Millisecond

type decisionTestService struct {
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int32
	once    sync.Once
}

func (s *decisionTestService) finish() { s.once.Do(func() { close(s.release) }) }

func (s *decisionTestService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.calls.Add(1) == 1 {
		close(s.entered)
	}
	select {
	case <-r.Context().Done():
		return
	case <-s.release:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"account_id":"handoff-account","request_id":"handoff-request","result":"approved"}`))
	}
}

func proveBegunDecisionHandoff(t *testing.T, wait context.Context, c selectedContractForkLocalRuntimeContainer, p *PreparedSelectedFork,
	continuations *deliverycontinuation.Coordinator, failures <-chan error, store pendingReplyExecutionStore,
	probe *pendingDecisionCut, request apiidempotency.Request, mutation pipeline.DecisionCardMutation, parent, outcome, cut string, service *decisionTestService,
) {
	t.Helper()
	native, run := c.ports.fork, c.req.ForkRunID
	release := make(chan struct{})
	probe.dispatch = release
	released := false
	finishPress := func() {
		if !released {
			close(release)
			released = true
		}
	}
	defer finishPress()
	pressed := make(chan error, 1)
	startPress := func() error {
		go func() {
			_, replayed, selected, err := p.owner.CommitSelectedDecisionCardMutation(wait, run, request, mutation)
			if !selected || replayed {
				err = errors.Join(err, fmt.Errorf("press selected=%t replayed=%t", selected, replayed))
			}
			pressed <- err
		}()
		select {
		case commit := <-probe.committed:
			status, err := storetest.ReadDecisionRouteStatusStorage(wait, native, parent)
			_, found, readErr := storetest.ReadCanonicalEventRecord(wait, native, outcome)
			if err != nil || readErr != nil || commit.Outcome.Card.DecisionEventID != parent || status != "pending" || found {
				return fmt.Errorf("not the exact held press: decision=%s route=%s outcome=%t err=%v", commit.Outcome.Card.DecisionEventID, status, found, errors.Join(err, readErr))
			}
			t.Logf("%s: native press acknowledged, decision=%s route=pending; foreground dispatch and claim still held", cut, parent)
			return nil
		case err := <-pressed:
			return fmt.Errorf("press returned before native ACK hold: %v", err)
		case <-wait.Done():
			return wait.Err()
		}
	}
	if cut != "after_look_before_seal" {
		if err := startPress(); err != nil {
			t.Fatal(err)
		}
		finishPress()
	}
	if service != nil {
		select {
		case <-service.entered:
		case err := <-pressed:
			t.Fatalf("admitted press did not enter HTTP: %v", err)
		case <-wait.Done():
			t.Fatal(wait.Err())
		}
		timer := time.AfterFunc(3*decisionTestQuietLimit, service.finish)
		defer timer.Stop()
		defer service.finish()
	}
	originalBus := c.attachment.runtime.bus
	observer, err := runtimebus.NewEventBusWithOptions(c.ports.events, runtimebus.EventBusOptions{
		ExecutionPosture: executionposture.Live, ReceiverExecution: eventreceiver.NormalExecution(),
		ContractBundle:     c.req.LoadedSource.Source,
		SourceArtifactFact: c.req.LoadedSource.SourceArtifactFact, Durable: c.ports.busDurable, PipelineObligations: c.ports.pipelineObligations,
		WorkOwner: decisionQuietProbe{p.operation.selected, func(ctx context.Context) error {
			// Only the quiet observation goes through this bus. Publication,
			// continuation dispatch and the sweep keep their real selected bus.
			c.attachment.runtime.bus = originalBus
			err := originalBus.WaitForQuiescence(ctx)
			if err == nil && cut == "after_look_before_seal" {
				err = startPress()
				if err == nil && ctx.Err() == context.Canceled {
					// The admitted press invalidated this look; the next look
					// must join its dispatch rather than retire the coordinator.
					finishPress()
				}
			}
			return err
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	c.attachment.runtime.bus = observer
	var retired, transferred bool
	transferErr := c.transferSettledLiveAttachment(c.attachment.ctx, continuations, failures, &retired, &transferred)
	c.attachment.runtime.bus = originalBus
	finishPress()
	var pressErr error
	select {
	case pressErr = <-pressed:
	case <-wait.Done():
		t.Fatal("press did not return after release")
	}
	if !transferred && transferErr != nil {
		p.retainExecutionFailure(c, transferErr)
	}
	closeErr := p.Close()
	state, stateErr := storetest.ReadSelectedExecutionStorage(wait, native, run)
	status, routeErr := storetest.ReadDecisionRouteStatusStorage(wait, native, parent)
	decided, cardErr := store.GetDecisionCard(wait, mutationCardID(mutation))
	result, resultFound, resultErr := storetest.ReadCanonicalEventRecord(wait, native, outcome)
	receiptCount, receiptErr := storetest.CountPipelineEventReceiptStorage(wait, native, outcome)
	if service != nil {
		page, err := store.ListOperatorEvents(wait, operatorread.OperatorEventListOptions{Filter: operatorread.OperatorEventListFilter{RunID: run, EventName: "t/compute.succeeded"}, Limit: 2})
		if err != nil || len(page.Events) != 1 || service.calls.Load() != 1 {
			t.Fatalf("slow decision did not finish one service call: results=%d calls=%d transferred=%t state=%+v press=%v err=%v", len(page.Events), service.calls.Load(), transferred, state, pressErr, errors.Join(err, transferErr, closeErr, stateErr))
		}
		receiptCount, receiptErr = storetest.CountPipelineEventReceiptStorage(wait, native, page.Events[0].EventID)
		resultFound = true
	}
	rows, rowsErr := storetest.ReadEventDeliveryDiagnosticRows(wait, native, parent)
	t.Logf("after release: transferred=%t retired=%t press=%v transfer=%v close=%v run=%s executor=%s route=%s outcome=%t receipts=%d receiver=%+v",
		transferred, retired, pressErr, transferErr, closeErr, state.RunStatus, state.State, status, resultFound, receiptCount, rows)
	if !transferred || pressErr != nil || state.RunStatus != "live" || state.State != "closed" || status != "completed" ||
		decided.DecisionEventID != parent || !resultFound || (service == nil && result.ParentEventID() != parent) || receiptCount != 1 ||
		len(rows) != 1 || rows[0].Status != "delivered" ||
		errors.Join(transferErr, closeErr, stateErr, routeErr, cardErr, resultErr, receiptErr, rowsErr) != nil {
		t.Errorf("begun press did not finish exactly once through handoff: errors=%v", errors.Join(transferErr, pressErr, closeErr, stateErr, routeErr, cardErr, resultErr, receiptErr, rowsErr))
	}
}

func mutationCardID(mutation pipeline.DecisionCardMutation) string {
	decision, _ := mutation.Decision()
	return decision.CardID
}

func provePendingDecisionHandoffCut(t *testing.T, backend, cut string) {
	t.Helper()
	before := cut == "before_last_read"
	slow := cut == "slow_call"
	overlap := cut == "after_look_before_seal" || cut == "before_look" || slow
	owner := newActivityForkFixture(t, backend).owner
	native := owner.ports.fork
	store := native.(pendingReplyExecutionStore)
	ctx := originalSelectedFixtureContext(t, runForkTestContext(t), native.(startupownership.Store))
	verdict, serviceURL := "reject", "http://127.0.0.1:1"
	var service *decisionTestService
	if slow {
		service = &decisionTestService{entered: make(chan struct{}), release: make(chan struct{})}
		server := httptest.NewServer(service)
		t.Cleanup(func() { service.finish(); server.Close() })
		verdict, serviceURL = "approve", server.URL
	}
	root := canonicalrouting.CopyNestedPendingActivityReply(t, serviceURL)
	path := filepath.Join(root, "t", "nodes.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	nodes := strings.Replace(string(raw), "  compute.failed:\n", "  mailbox.card_decided:\n    guard: payload.verdict == '"+verdict+"'\n  compute.failed:\n", 1)
	if nodes == string(raw) {
		t.Fatal("fixture did not install its decision node")
	}
	writeSelectedContractFixtureFile(t, path, nodes)
	loader := admittedFixtureSelectedContractSourceLoader{RepoRoot: runForkExecutionRepoRoot(t), SourceRoot: root}
	loaded, err := loader.LoadRunForkSelectedContractSource(ctx, runfork.RunForkContractSelection{Mode: "selected_contracts"})
	if err != nil {
		t.Fatal(err)
	}
	source, now := uuid.NewString(), time.Now().UTC()
	ctx = correlation.WithRootAdmission(correlation.WithRunID(correlation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact), source), loaded.RootedSource.Admission())
	ctx = effects.WithExecutionMode(ctx, executionmode.Live)
	ctx = authoractivity.WithScope(ctx, authoractivity.BundleScope(runForkTestRuntimeInstanceID, loaded.SourceArtifactFact.BundleHash()))
	bundle, _ := semanticview.Bundle(loaded.Source)
	storetest.RequireRun(t, ctx, native.(storetest.RunFixtureStore), storetest.RunFixture{RunID: source, Origin: runlifecycle.DeploymentRunOrigin(),
		RootAdmission: loaded.RootedSource.Admission(), Artifact: bundle.SourceArtifact, BundleHash: loaded.SourceArtifactFact.BundleHash(),
		StartedAt: now, LiveScope: runlifecycle.LiveRunScope{FlowPath: "."}})
	ordinary, contexts := ordinaryForkRuntimeFixture(t, ctx, native, owner, loaded, executionposture.Live)
	ctx = worklifetime.WithOccurrence(ctx, ordinary.WorkOccurrence())
	sourceModule := ordinary.Options.WorkflowModule.SemanticSource()
	if created, err := ordinary.Manager.EnsureFlowInstance(ctx, pipeline.FlowInstanceActivationRequest{ContractBundle: sourceModule,
		Instance: flowidentity.Stored(sourceModule, ".", source, source, "", ""), OccurredAt: now}); err != nil || !created {
		t.Fatalf("construct source: %t %v", created, err)
	}
	publishPendingReplyInput(t, ctx, ordinary.Bus, source, "request.started", []byte(`{"account_id":"handoff-account","request_id":"handoff-request"}`))
	original := requirePendingReplyCard(t, ctx, store, source)
	publishPendingReplyInput(t, ctx, ordinary.Bus, source, "request.note", []byte(`{"note":"open card"}`))
	notes, err := store.ListOperatorEvents(ctx, operatorread.OperatorEventListOptions{Filter: operatorread.OperatorEventListFilter{RunID: source, EventName: "request.noted"}, Limit: 2})
	if err != nil || len(notes.Events) != 1 {
		t.Fatalf("original cut: %+v %v", notes, err)
	}
	selection := runforkadmission.SelectedContractSelection(loaded.Source)
	options := SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.Live, ProcessCapability: owner.ports.contexts.capability}
	if slow {
		options.QuiescenceTimeout = decisionTestQuietLimit
	}
	p, err := owner.Prepare(ctx, SelectedContractExecutionRequest{SourceRunID: source, At: notes.Events[0].EventID, Owner: owner, SourceLoader: loader, ContractSelection: selection, AgentRuntime: options})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	materialize, err := p.MaterializationRequest()
	if err != nil {
		t.Fatal(err)
	}
	staged, err := native.MaterializeRunForkForSelectedContractExecution(ctx, materialize)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	probe := pendingDecisionCut{WorkflowPersistenceOwner: native.(pipeline.WorkflowPersistenceOwner), committed: make(chan pipeline.CommittedDecisionCardMutation, 1), err: make(chan error, 1)}
	if before || overlap {
		owner.ports.workflow = pipeline.NewWorkflowPersistence(&probe)
	}
	req := SelectedContractExecutionRequest{SourceRunID: staged.ForkRunID, AtStart: true, Owner: owner, LiveRuntime: ordinary,
		LiveContexts: contexts, LiveRuns: native.(runlifecycle.LiveRunReader), SourceLoader: loader, ContractSelection: selection,
		AgentRuntime: options, ForkOperation: pendingDecisionStartInvocation(staged.ForkRunID, loaded, selection)}
	part := q1StageBranchPointComponent(t, ctx, req)
	c, prepared := part.container, part.prepared
	activation, err := c.activateLiveHandoff(prepared, req, SelectedContractExecutionResult{Materialization: part.materialized})
	if err != nil || !activation.Activation.Activated {
		t.Fatalf("activate fork: %+v %v", activation.Activation, err)
	}
	run := part.materialized.ForkRunID
	bounded, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	card := requirePendingReplyCard(t, bounded, store, run)
	principal, err := store.EnsureOperatorPrincipal(bounded, now)
	if err != nil {
		t.Fatal(err)
	}
	request, mutation := branchCardDecision(card, principal.ID, verdict)
	decision, _ := mutation.Decision()
	const comment = "reject after reviewing this branch"
	if verdict == "reject" {
		value, _ := semanticvalue.String(comment)
		decision.Fields, err = semanticvalue.ObjectFromMap(map[string]semanticvalue.Value{"reason": value})
		if err != nil {
			t.Fatal(err)
		}
		mutation = pipeline.NewDecisionCardDecision(decision)
	}
	if before {
		// Configure the probe before publishing readiness or admitting any control.
		probe.returnClaim = c.attachment.runtime.bus.ReleaseEnginePublications
	}
	runCtx := c.attachment.ctx
	if err := owner.retainPrepared(prepared); err != nil {
		t.Fatal(err)
	}
	if err := c.attachment.runtime.startExecution(runCtx, c.attachment.pipeline, c.diagnostics, false); err != nil {
		t.Fatal(err)
	}
	continuations, failures, err := c.bindSelectedDeliveryContinuations()
	if err != nil {
		t.Fatal(err)
	}
	if inputs, err := c.commitSelectedInputs(); err != nil || len(inputs) != 0 {
		t.Fatalf("expected at-start cut without explicit input: inputs=%d err=%v", len(inputs), err)
	}
	if err := continuations.Start(runCtx); err != nil {
		t.Fatal(err)
	}
	defer continuations.Retire(context.WithoutCancel(runCtx))
	if err := c.restoreSelectedServing(runCtx, continuations); err != nil {
		t.Fatal(err)
	}
	parent, outcome := decision.DecisionEventID, decisioncard.ProposedEffectOutcomeEventID(card.CardID, decision.DecisionEventID, verdict)
	if overlap {
		proveBegunDecisionHandoff(t, bounded, c, prepared, continuations, failures, store, &probe, request, mutation, parent, outcome, cut, service)
		return
	}
	if before {
		joined := make(chan struct{})
		go func() {
			defer close(joined)
			_, _, _, err := owner.CommitSelectedDecisionCardMutation(bounded, run, request, mutation)
			probe.err <- fmt.Errorf("foreground did not stop at native ACK: %v", err)
		}()
		select {
		case <-joined:
		case <-bounded.Done():
			t.Fatal(bounded.Err())
		}
		select {
		case commit := <-probe.committed:
			if commit.Outcome.Card.DecisionEventID != parent {
				t.Fatalf("wrong pending decision: %+v", commit.Outcome.Card)
			}
		case err := <-probe.err:
			t.Fatal(err)
		default:
			t.Fatal("native acknowledgment was not observed")
		}
		status, err := storetest.ReadDecisionRouteStatusStorage(bounded, native, parent)
		rows, rowsErr := selectedSweepReceivers(bounded, native, parent)
		_, found, eventErr := storetest.ReadCanonicalEventRecord(bounded, native, outcome)
		if err != nil || rowsErr != nil || eventErr != nil || status != "pending" || found || len(rows) != 1 ||
			rows[0].ClaimVersion != 0 || !rows[0].ContinuationHandoffAt.IsZero() {
			t.Fatalf("decision is not untouched before last read: route=%s rows=%+v outcome=%t err=%v", status, rows, found, errors.Join(err, rowsErr, eventErr))
		}
		ports := *c.ports
		ports.fork = afterListOwedRead{SelectedContractForkLifecycle: native, checkpoint: func(_ runfork.SelectedLiveOwedCut, committed bool) {
			if committed {
				return
			}
			status, err := storetest.ReadDecisionRouteStatusStorage(bounded, native, parent)
			receipts, receiptErr := storetest.CountPipelineEventReceiptStorage(bounded, native, parent)
			rows, rowsErr := selectedSweepReceivers(bounded, native, parent)
			if err := errors.Join(err, receiptErr, rowsErr); err != nil || status != "pending" || receipts != 0 ||
				len(rows) != 1 || rows[0].ClaimVersion != 0 || !rows[0].ContinuationHandoffAt.IsZero() {
				t.Errorf("last pass did not leave the decision untouched: route=%s receipts=%d rows=%d err=%v", status, receipts, len(rows), err)
			}
		}}
		c.ports = &ports
	}
	if cut == "after_seal" {
		ports := *c.ports
		ports.fork = afterListOwedRead{SelectedContractForkLifecycle: native, checkpoint: func(_ runfork.SelectedLiveOwedCut, committed bool) {
			if committed {
				return
			}
			for range 3 {
				_, replayed, selected, err := owner.CommitSelectedDecisionCardMutation(bounded, run, request, mutation)
				var refused *runfork.SelectedForkDecisionTakeoverPending
				if !errors.As(err, &refused) || !selected || replayed {
					t.Fatalf("press at sealed cut: selected=%t replayed=%t err=%v", selected, replayed, err)
				}
			}
			stored, cardErr := store.GetDecisionCard(bounded, card.CardID)
			_, found, eventErr := storetest.ReadCanonicalEventRecord(bounded, native, parent)
			if stored.Status != "pending" || stored.DecisionEventID != "" || found || errors.Join(cardErr, eventErr) != nil {
				t.Fatalf("refused press changed the card or stored a decision: card=%+v event=%t err=%v", stored, found, errors.Join(cardErr, eventErr))
			}
		}}
		c.ports = &ports
	}
	var retired, transferred bool
	if err := c.transferSettledLiveAttachment(runCtx, continuations, failures, &retired, &transferred); err != nil || !transferred {
		t.Fatalf("native live transfer: acknowledged=%t err=%v", transferred, err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	if !before {
		if _, _, selected, err := owner.CommitSelectedDecisionCardMutation(bounded, run, request, mutation); err != nil || selected {
			t.Fatalf("post-transfer control did not select the ordinary owner: selected=%t err=%v", selected, err)
		}
		use, _, _, err := contexts.AcquireRun(bounded, run)
		if err != nil || use == nil {
			t.Fatalf("ordinary owner: %v", err)
		}
		_, replayed, err := use.Runtime().Pipeline.CommitDecisionCardMutation(use.WorkContext(), request, mutation)
		if err := errors.Join(err, use.Done()); err != nil || replayed {
			t.Fatalf("ordinary decision: replayed=%t err=%v", replayed, err)
		}
	}
	for {
		event, found, err := storetest.ReadCanonicalEventRecord(bounded, native, outcome)
		count, countErr := storetest.CountPipelineEventReceiptStorage(bounded, native, outcome)
		rows, rowsErr := selectedSweepReceivers(bounded, native, parent)
		if err := errors.Join(err, countErr, rowsErr); err != nil {
			t.Fatal(err)
		}
		if found && count == 1 && len(rows) == 1 && rows[0].Status == deliverylifecycle.StatusDelivered {
			saved, err := store.GetDecisionCard(bounded, original.CardID)
			if err != nil || saved.Status != "pending" || event.ParentEventID() != parent || !strings.Contains(string(event.Payload()), comment) ||
				rows[0].ClaimVersion != 1 || rows[0].Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime {
				t.Fatalf("ordinary outcome or custody differs: event=%s row=%+v original=%s err=%v", event.Payload(), rows[0], saved.Status, err)
			}
			return
		}
		select {
		case <-bounded.Done():
			t.Fatalf("decision did not settle by itself: outcome=%t receipts=%d rows=%+v", found, count, rows)
		case <-time.After(15 * time.Millisecond):
		}
	}
}
