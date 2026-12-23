package runforkexecution

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"
	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/google/uuid"
)

type retainedExecutionOrderProbe struct {
	SelectedContractForkLifecycle
	SelectedContractReplayPersistence
	mu                 sync.Mutex
	activated          bool
	violation          bool
	started            chan struct{}
	release            chan struct{}
	cleanup            error
	publicationError   error
	publicationPanic   bool
	startFailure       bool
	startedOnce        sync.Once
	publicationContext context.Context
	eventID            string
	firstPublication   bus.CommitSelectedForkEventRequest
	ordinaryOpen       func(context.Context) error
	transferCleanup    error
}

func (p *retainedExecutionOrderProbe) FinishActivatedSelectedFork(ctx context.Context, authority effects.Authority, grant startupownership.GenerationGrant, cut runfork.SelectedLiveOwedCut, source semanticview.Source) (bool, error) {
	if p.ordinaryOpen != nil {
		if err := p.ordinaryOpen(ctx); err != nil {
			return false, err
		}
	}
	acknowledged, err := p.SelectedContractForkLifecycle.FinishActivatedSelectedFork(ctx, authority, grant, cut, source)
	if acknowledged {
		err = errors.Join(err, p.transferCleanup)
	}
	return acknowledged, err
}

func (p *retainedExecutionOrderProbe) awaitFailure(ctx context.Context) error {
	p.startedOnce.Do(func() { close(p.started) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.release:
		return errors.New("injected post-acknowledgment startup failure")
	}
}

type retainedStartupProbe struct {
	runlifecycle.OperationOwner
	probe *retainedExecutionOrderProbe
}

func (p retainedStartupProbe) RequireActiveRunSource(ctx context.Context, runID string) (correlation.SourceArtifactFact, error) {
	p.probe.mu.Lock()
	fail := p.probe.startFailure
	p.probe.mu.Unlock()
	if fail {
		return correlation.SourceArtifactFact{}, p.probe.awaitFailure(ctx)
	}
	return p.OperationOwner.RequireActiveRunSource(ctx, runID)
}

type retainedFailureSettlementProbe struct {
	SelectedContractRuntimeExecutionLifecycle
	mu                  sync.Mutex
	calls               int
	refuseOnce          bool
	staleOnce           bool
	staleRefused        bool
	selected            any
	cleanup             error
	acknowledgedFailure json.RawMessage
}

type retainedContinuationProbe struct {
	deliverylifecycle.Store
	probe *retainedExecutionOrderProbe
}

func (p retainedContinuationProbe) ScanDeliveryContinuations(ctx context.Context, authority deliverylifecycle.ExecutionAuthority, cursor deliverylifecycle.ContinuationCursor, limit int) (deliverylifecycle.ContinuationPage, error) {
	return deliverylifecycle.ContinuationPage{}, p.probe.awaitFailure(ctx)
}

func (p *retainedFailureSettlementProbe) FailActivatedRunForkSelectedContractRuntimeExecution(ctx context.Context, authority effects.Authority, raw json.RawMessage) (bool, error) {
	p.mu.Lock()
	p.calls++
	refuse := p.refuseOnce && p.calls == 1
	stale := p.staleOnce && p.calls == 1
	p.mu.Unlock()
	if stale {
		before, err := storetest.ReadSelectedForkSourceDomain(ctx, p.selected, authority.SelectedFork.ForkRunID)
		if err != nil {
			return false, err
		}
		wrong := authority
		wrong.FenceGeneration++
		acknowledged, rejection := p.SelectedContractRuntimeExecutionLifecycle.FailActivatedRunForkSelectedContractRuntimeExecution(ctx, wrong, raw)
		after, err := storetest.ReadSelectedForkSourceDomain(ctx, p.selected, authority.SelectedFork.ForkRunID)
		refused := !acknowledged && rejection != nil && err == nil && reflect.DeepEqual(before, after)
		p.mu.Lock()
		p.staleRefused = refused
		p.mu.Unlock()
		return false, errors.Join(errors.New("injected stale failure-disposition fence"), rejection, err)
	}
	if refuse {
		return false, errors.New("injected unacknowledged failure disposition")
	}
	acknowledged, err := p.SelectedContractRuntimeExecutionLifecycle.FailActivatedRunForkSelectedContractRuntimeExecution(ctx, authority, raw)
	if acknowledged {
		p.mu.Lock()
		p.acknowledgedFailure = append(json.RawMessage(nil), raw...)
		p.mu.Unlock()
		err = errors.Join(err, p.cleanup)
	}
	return acknowledged, err
}

func (p *retainedExecutionOrderProbe) ActivateRunForkForSelectedContractExecution(ctx context.Context, request runfork.RunForkSelectedContractExecutionActivateRequest) (runfork.RunForkActivation, error) {
	activation, err := p.SelectedContractForkLifecycle.ActivateRunForkForSelectedContractExecution(ctx, request)
	if activation.Activated {
		p.mu.Lock()
		p.activated = true
		p.mu.Unlock()
		return activation, errors.Join(err, p.cleanup)
	}
	return activation, err
}

func (p *retainedExecutionOrderProbe) CommitSelectedForkEvent(ctx context.Context, request bus.CommitSelectedForkEventRequest) (bus.CommittedSelectedForkEvent, error) {
	p.mu.Lock()
	p.publicationContext = context.WithoutCancel(ctx)
	p.eventID = request.Commit.Event.ID()
	if p.firstPublication.Commit.Event.ID() == "" {
		p.firstPublication = request
	}
	p.violation = !p.activated
	p.startedOnce.Do(func() { close(p.started) })
	p.mu.Unlock()
	select {
	case <-ctx.Done():
		return bus.CommittedSelectedForkEvent{}, ctx.Err()
	case <-p.release:
		if p.publicationPanic {
			panic("injected post-acknowledgment publication panic")
		}
		if p.publicationError != nil {
			return bus.CommittedSelectedForkEvent{}, p.publicationError
		}
		return p.SelectedContractReplayPersistence.CommitSelectedForkEvent(ctx, request)
	}
}

func TestSelectedForkAcknowledgmentPrecedesBusinessDrainBothStores(t *testing.T) {
	// The live ACK precedes publication, but selected custody survives it.
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			fixture := newActivityForkFixture(t, backend)
			owner, selected := fixture.owner, fixture.owner.ports.fork
			ctx, request, _ := q1GateComponentSource(t, owner, false, true, true)
			var nativeStarted chan struct{}
			var nativeEntries chan time.Time
			var releaseNative func()
			if backend == "postgres" {
				cutCtx, cancelCut := context.WithTimeout(ctx, 15*time.Second)
				defer cancelCut()
				nativeStarted, nativeEntries = make(chan struct{}), make(chan time.Time, 3)
				allow := make(chan struct{})
				releaseNative = sync.OnceFunc(func() { close(allow) })
				defer releaseNative()
				if err := storetest.ObserveSelectedPublicationCut(cutCtx, selected, nativeStarted, allow, nativeEntries); err != nil {
					t.Fatal(err)
				}
			}
			loaded, err := request.SourceLoader.LoadRunForkSelectedContractSourceForRequest(ctx, SelectedContractSourceLoadRequest{
				Responsibility: OriginalRunSource(request.SourceRunID), Selection: request.ContractSelection,
			})
			if err != nil {
				t.Fatal(err)
			}
			credentials, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
			if err != nil {
				t.Fatal(err)
			}
			for key, value := range map[string]string{"telegram.telegram_bot_token": "retained-order-bot", "telegram.webhook_signing_secret": "retained-order-signing"} {
				if err := credentials.Set(ctx, key, value); err != nil {
					t.Fatal(err)
				}
			}
			ordinary, contexts := liveForkRuntimeFixture(t, ctx, selected, owner, loaded, request.SourceRunID, executionposture.Live,
				SelectedContractAgentRuntimeOptions{Credentials: credentials})
			probe := &retainedExecutionOrderProbe{SelectedContractForkLifecycle: owner.ports.fork, SelectedContractReplayPersistence: owner.ports.replay,
				started: make(chan struct{}), release: make(chan struct{}), transferCleanup: errors.New("test cleanup error after committed transfer")}
			settlement := &retainedFailureSettlementProbe{SelectedContractRuntimeExecutionLifecycle: owner.ports.runtimeExecution, selected: selected}
			owner.ports.runtimeExecution = settlement
			owner.ports.fork, owner.ports.replay = probe, probe
			request.Owner, request.LiveRuntime, request.LiveContexts, request.LiveRuns = owner, ordinary, contexts, selected.(runlifecycle.LiveRunReader)
			callerCtx, cancelCaller := context.WithCancel(ctx)
			defer cancelCaller()
			type outcome struct {
				result SelectedContractExecutionResult
				err    error
			}
			done := make(chan outcome, 1)
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(probe.release) }) }
			joined := false
			defer func() {
				release()
				if !joined {
					select {
					case result := <-done:
						if result.err != nil {
							t.Error(result.err)
						}
					case <-time.After(5 * time.Second):
						t.Error("selected publication did not join")
					}
				}
			}()
			go func() {
				result, err := ExecuteSelectedContractRunFork(callerCtx, request)
				done <- outcome{result, err}
			}()
			select {
			case result := <-done:
				joined = true
				if result.err != nil || !result.result.Activation.Activated || result.result.ExecutedEventCount != 0 || len(result.result.ForkEvents) != 0 {
					t.Fatalf("live ACK claimed unsettled work or lost activation: %+v err=%v", result.result, result.err)
				}
				cancelCaller()
			case <-time.After(5 * time.Second):
				t.Fatal("live ACK waited for its first business publication")
			}
			select {
			case <-probe.started:
			case <-time.After(5 * time.Second):
				t.Fatal("retained selected publication never reached its native cut")
			}
			operation := request.ForkOperation
			beforeACK, found, err := selected.LoadForkOperationByID(ctx, operation.OperationID)
			if err != nil || !found || beforeACK.Status != runfork.ForkOperationActivated || beforeACK.Result == nil || beforeACK.ForkRunID == "" {
				t.Fatalf("unsettled business publication lost its immutable live ACK: %+v err=%v", beforeACK, err)
			}
			storage, err := storetest.ReadSelectedExecutionStorage(ctx, selected, beforeACK.ForkRunID)
			if err != nil || storage.State != "running" || storage.RunStatus != "live" || storage.Occurrences != 1 {
				t.Fatalf("unsettled publication lost its exact retained selected executor: %+v err=%v", storage, err)
			}
			sourceBefore, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, request.SourceRunID)
			if err != nil {
				t.Fatal(err)
			}
			freshID := uuid.NewString()
			childID := beforeACK.ForkRunID
			fresh := eventtest.ExistingRunRootIngress(freshID, "item.received", "operator", "", []byte(`{}`), 0, childID,
				events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, childID), childID), time.Now().UTC())
			ingressCtx, cancelIngress := context.WithTimeout(correlation.WithRunID(ctx, childID), 5*time.Second)
			defer cancelIngress()
			if err := ordinary.Bus.PublishAcknowledged(ingressCtx, fresh); err != nil {
				t.Fatalf("fresh child ingress was not durably admitted during selected serving: %v", err)
			}
			admitted := storetest.LoadCanonicalEventRecord(t, ctx, selected, freshID)
			if admitted.RunID() != childID || admitted.ID() != freshID {
				t.Fatalf("fresh child ingress changed durable identity: run=%s event=%s", admitted.RunID(), admitted.ID())
			}
			rows, err := storetest.ReadEventDeliveryDiagnosticRows(ctx, selected, freshID)
			if err != nil || len(rows) != 1 || rows[0].SubscriberType != "node" || rows[0].Status != "pending" {
				t.Fatalf("fresh child ingress escaped its single queued delivery: rows=%+v err=%v", rows, err)
			}
			delivery := owner.ports.busDurable.DeliveryLifecycle
			pending := requireOrdinaryChildClaimParked(t, ingressCtx, selected, delivery, admitted)
			openEvent := eventtest.ExistingRunRootIngress(uuid.NewString(), "item.received", "operator", "", []byte("{}"), 0, childID, fresh.Envelope(), time.Now().UTC())
			openRoutes := []events.DeliveryRoute{pending[0].Route}
			openEvent, _, err = bus.ResolvePreparedPublishEventTargetProjection(openEvent, openRoutes)
			if err != nil {
				t.Fatal(err)
			}
			storetest.CommitNativeDeliveryPublication(t, ingressCtx, selected, owner.ports.pipelineObligations,
				storetest.AdmitNativeDeliveryEvent(t, openEvent), openRoutes, pending[0].Authority, nil)
			pending = append(pending, requireOrdinaryChildClaimParked(t, ingressCtx, selected, delivery, openEvent)...)
			probe.ordinaryOpen = func(ctx context.Context) error {
				open, err := storetest.ObserveSemanticEventFixtureEvidence(ctx, selected, childID, openEvent.ID())
				if err != nil {
					return err
				}
				if !open.RecordFound || !open.CommittedScopeFound || open.CommittedScope != string(pipelineobligation.ScopeSubscribed) || open.PipelineReceiptCount != 0 {
					return errors.New("selected sweep consumed the ordinary open pipeline scope")
				}
				return nil
			}
			if err := probe.ordinaryOpen(ctx); err != nil {
				t.Fatal(err)
			}
			release()
			if nativeStarted != nil {
				snapshot := forceOrdinaryChildWritesDuringSelectedAttempt(t, ingressCtx, selected, delivery, ordinary.Bus, admitted, nativeStarted, releaseNative)
				defer func() {
					if n := len(nativeEntries); n != 2 {
						t.Errorf("selected publication should enter two native attempts, got %d", n)
					} else {
						first, second := <-nativeEntries, <-nativeEntries
						t.Logf("forced selected native entries: first=%s second=%s", first.UTC().Format(time.RFC3339Nano), second.UTC().Format(time.RFC3339Nano))
					}
				}()
				pending = append(pending, snapshot...)
			}
			probe.mu.Lock()
			eventID, violation, selectedRequest := probe.eventID, probe.violation, probe.firstPublication
			probe.mu.Unlock()
			if eventID == "" || violation {
				t.Fatalf("publication lost its selected event or preceded live ACK: event=%q violation=%v", eventID, violation)
			}
			deadline := time.After(5 * time.Second)
			for {
				storage, err = storetest.ReadSelectedExecutionStorage(ctx, selected, beforeACK.ForkRunID)
				owner.ports.contexts.mu.Lock()
				retained := len(owner.ports.contexts.entries)
				owner.ports.contexts.mu.Unlock()
				receipt := storetest.ObservePipelineReceipt(t, ctx, selected, eventID)
				openReceipt := storetest.ObservePipelineReceipt(t, ctx, selected, openEvent.ID())
				rows, rowsErr := storetest.ReadEventDeliveryDiagnosticRows(ctx, selected, freshID)
				if rowsErr != nil || len(rows) != 1 || rows[0].SubscriberType != "node" || (rows[0].Status != "pending" && rows[0].Status != "in_progress" && rows[0].Status != "delivered") {
					t.Fatalf("fresh child ingress changed its single delivery: rows=%+v err=%v", rows, rowsErr)
				}
				if err == nil && storage.State == "closed" && storage.RunStatus == "live" && retained == 0 && receipt.Count == 1 && receipt.Outcome == "success" && rows[0].Status == "delivered" &&
					openReceipt.Count == 1 && openReceipt.Outcome == "success" && ordinaryChildDeliveriesSettled(t, ctx, delivery, pending) {
					break
				}
				if err == nil && storage.State == "failed" {
					t.Fatalf("selected execution failed instead of handing off the open ordinary scope: storage=%+v", storage)
				}
				select {
				case <-deadline:
					t.Fatalf("settled publication or fresh ingress did not transfer ownership: storage=%+v receipt=%+v rows=%+v err=%v", storage, receipt, rows, err)
				case <-time.After(10 * time.Millisecond):
				}
			}
			settlement.mu.Lock()
			attempts := settlement.calls
			settlement.mu.Unlock()
			if attempts != 0 {
				t.Fatalf("acknowledged transfer cleanup error invoked selected failure %d times", attempts)
			}
			if nativeStarted != nil {
				counts, err := storetest.ReadSelectedReplyReturnPublicationCounts(ctx, selected, selectedRequest)
				want := storetest.SelectedReplyReturnPublicationCounts{Events: 1, Deliveries: len(selectedRequest.Commit.DeliveryRoutes), Lineages: 1, Scopes: 1}
				if err != nil || counts != want {
					t.Fatalf("selected retry changed exact durable effects: got=%+v want=%+v err=%v", counts, want, err)
				}
			}
			afterACK, found, err := selected.LoadForkOperationByID(ctx, operation.OperationID)
			if err != nil || !found || afterACK.Status != runfork.ForkOperationActivated || afterACK.Result == nil || afterACK.ForkRunID != beforeACK.ForkRunID || afterACK.BindingID != beforeACK.BindingID || afterACK.SemanticHash != beforeACK.SemanticHash || !reflect.DeepEqual(afterACK.Request, beforeACK.Request) {
				t.Fatalf("live ACK changed its original operation or child: %+v err=%v", afterACK, err)
			}
			if sourceAfter, err := storetest.ReadSelectedForkSourceDomain(ctx, selected, request.SourceRunID); err != nil || !reflect.DeepEqual(sourceBefore, sourceAfter) {
				t.Fatalf("selected publication changed source business state: %v", err)
			}
		})
	}
}

func requireOrdinaryChildClaimParked(t *testing.T, ctx context.Context, selected any, delivery deliverylifecycle.Store, event events.Event) []deliverylifecycle.Snapshot {
	t.Helper()
	reader, ok := selected.(interface {
		DeliverySnapshotsForEvent(context.Context, string) ([]deliverylifecycle.Snapshot, error)
	})
	if !ok {
		t.Fatal("fork fixture lacks its native delivery snapshot owner")
	}
	snapshots, err := reader.DeliverySnapshotsForEvent(ctx, event.ID())
	if err != nil || len(snapshots) != 1 {
		t.Fatalf("read fresh child delivery: rows=%+v err=%v", snapshots, err)
	}
	pending := snapshots[0]
	if pending.RunID != event.RunID() || pending.Status != deliverylifecycle.StatusPending || pending.ClaimVersion != 0 || pending.Authority.Kind() != deliverylifecycle.ExecutionAuthorityNormalRuntime {
		t.Fatalf("fresh child delivery must start pending under ordinary authority: %+v", pending)
	}
	claim, err := delivery.ClaimDelivery(ctx, pending.Authority, event, pending.Route)
	if err != nil || !claim.Acknowledged || claim.Disposition != deliverylifecycle.ClaimParked || claim.Snapshot.Status != pending.Status || claim.Snapshot.ClaimVersion != pending.ClaimVersion {
		t.Fatalf("native ordinary claim must park while selected owns the child: %+v err=%v", claim, err)
	}
	observed, err := delivery.ObserveDeliveryContinuation(ctx, pending.Authority, pending.DeliveryID)
	if err != nil || observed.DeliveryID != pending.DeliveryID || observed.Disposition != deliverylifecycle.ClaimParked || observed.Invariant != nil {
		t.Fatalf("delivery continuation did not retain the same unclaimed obligation: %+v err=%v", observed, err)
	}
	return snapshots
}

func forceOrdinaryChildWritesDuringSelectedAttempt(t *testing.T, ctx context.Context, selected any, delivery deliverylifecycle.Store, ordinary *bus.EventBus, earlier events.Event, started <-chan struct{}, release func()) []deliverylifecycle.Snapshot {
	t.Helper()
	defer release()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatalf("selected native cut did not open: %v", ctx.Err())
	}
	requireOrdinaryChildClaimParked(t, ctx, selected, delivery, earlier)
	freshID := uuid.NewString()
	child := earlier.RunID()
	fresh := eventtest.ExistingRunRootIngress(freshID, "item.received", "operator", "", []byte(`{}`), 0, child,
		events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, child), child), time.Now().UTC())
	if err := ordinary.PublishAcknowledged(ctx, fresh); err != nil {
		t.Fatalf("fresh child publication while selected transaction is open: %v", err)
	}
	accepted := storetest.LoadCanonicalEventRecord(t, ctx, selected, freshID)
	if accepted.ID() != freshID || accepted.RunID() != child {
		t.Fatalf("fresh append changed admitted identity: %+v", accepted)
	}
	receipt := storetest.ObservePipelineReceipt(t, ctx, selected, freshID)
	if receipt.Count != 1 || receipt.Outcome != "success" || receipt.Reason != "pipeline_persisted" {
		t.Fatalf("fresh append did not commit its exact receipt inside the cut: %+v", receipt)
	}
	return requireOrdinaryChildClaimParked(t, ctx, selected, delivery, accepted)
}

func ordinaryChildDeliveriesSettled(t *testing.T, ctx context.Context, delivery deliverylifecycle.Store, pending []deliverylifecycle.Snapshot) bool {
	t.Helper()
	for _, before := range pending {
		settled, err := delivery.Snapshot(ctx, before.DeliveryID)
		if err != nil || settled.ClaimVersion > before.ClaimVersion+1 || !settled.Authority.Equal(before.Authority) {
			t.Fatalf("fresh child delivery changed claim multiplicity or ordinary authority: before=%+v after=%+v err=%v", before, settled, err)
		}
		if settled.Status != deliverylifecycle.StatusDelivered || settled.ClaimVersion != before.ClaimVersion+1 {
			return false
		}
	}
	return true
}

func TestReviewerSelectedAsyncFailureDisposesResources(t *testing.T) {
	for _, fault := range []string{"publication", "execution-scope", "panic", "cancellation", "startup", "continuation", "settlement-retry", "settlement-cleanup", "stale-settlement", "cleanup-retry", "cleanup-panic", "operator-stop", "classified", "nonverbose"} {
		t.Run(fault, func(t *testing.T) { proveRetainedAcknowledgment(t, fault) })
	}
}

type retainedFailureLog chan string

func (l retainedFailureLog) Write(p []byte) (int, error) {
	if _, line, ok := strings.Cut(string(p), "component=run_fork message="); ok {
		select {
		case l <- strings.TrimSuffix(line, "\n"):
		default:
		}
	}
	return len(p), nil
}

func proveRetainedAcknowledgment(t *testing.T, fault string) {
	t.Helper()
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			fixture := newActivityForkFixture(t, backend)
			owner, selected := fixture.owner, fixture.owner.ports.fork
			ctx, request, _ := q1GateComponentSource(t, owner, false, true, false)
			sourceID := request.SourceRunID
			// This is private selected failure/cleanup, not a public handoff ACK.
			operation := *request.ForkOperation
			request.ForkOperation = nil
			probe := &retainedExecutionOrderProbe{
				SelectedContractForkLifecycle: owner.ports.fork, SelectedContractReplayPersistence: owner.ports.replay,
				started: make(chan struct{}), release: make(chan struct{}),
			}
			quiet := fault == "classified" || fault == "nonverbose"
			plain := make(retainedFailureLog, 2)
			if quiet {
				previous := log.Writer()
				log.SetOutput(io.MultiWriter(previous, plain))
				t.Cleanup(func() { log.SetOutput(previous) })
			}
			if fault == "classified" {
				probe.publicationError = runtimefailures.New(runtimefailures.ClassDependencyUnavailable,
					"dependency_unavailable", "test", "selected_publication", nil)
			} else if fault == "publication" || fault == "nonverbose" || fault == "execution-scope" || strings.HasPrefix(fault, "settlement-") || strings.HasPrefix(fault, "cleanup-") || fault == "stale-settlement" {
				probe.publicationError = errors.New("reviewer injected publication failure")
			} else if fault == "cancellation" {
				probe.publicationError = context.Canceled
			} else if fault == "panic" {
				probe.publicationPanic = true
			}
			owner.ports.busDurable.RunLifecycle = retainedStartupProbe{OperationOwner: owner.ports.busDurable.RunLifecycle, probe: probe}
			if fault == "continuation" {
				owner.ports.busDurable.DeliveryLifecycle = retainedContinuationProbe{Store: owner.ports.busDurable.DeliveryLifecycle, probe: probe}
			}
			settlement := &retainedFailureSettlementProbe{SelectedContractRuntimeExecutionLifecycle: owner.ports.runtimeExecution, selected: selected, refuseOnce: fault == "settlement-retry" || quiet, staleOnce: fault == "stale-settlement"}
			if fault == "settlement-cleanup" {
				settlement.cleanup = errors.New("acknowledged failure disposition cleanup")
			}
			owner.ports.runtimeExecution = settlement
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(probe.release) }) }
			defer release()
			reports := make(chan SelectedForkFailureDiagnostic, 2)
			logRelease := make(chan struct{})
			var retryCloseDone chan error
			defer func() {
				close(logRelease)
				if retryCloseDone != nil {
					select {
					case err := <-retryCloseDone:
						if err != nil {
							t.Errorf("retry exact failure disposition: %v", err)
						}
					case <-time.After(5 * time.Second):
						t.Error("retry Close did not return after releasing diagnostic output")
					}
				}
			}()
			if fault == "publication" || fault == "settlement-retry" || fault == "startup" {
				request.AgentRuntime.FailureDiagnostic = func(report SelectedForkFailureDiagnostic) {
					reports <- report
					<-logRelease
					panic("diagnostic sink failure must not alter settlement")
				}
			} else if fault == "classified" {
				request.AgentRuntime.FailureDiagnostic = func(report SelectedForkFailureDiagnostic) { reports <- report }
			}
			owner.ports.fork, owner.ports.replay = probe, probe
			request.Owner = owner
			attachment := q1StageBranchPointComponent(t, ctx, request)
			var childBefore map[string]storetest.SelectedForkStorageTableSnapshot
			if fault == "continuation" {
				var err error
				childBefore, err = storetest.ReadSelectedForkSourceDomain(ctx, selected, attachment.materialized.ForkRunID)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := owner.retainPrepared(attachment.prepared); err != nil {
				t.Fatal(err)
			}
			probe.startFailure = fault == "startup"
			if _, err := owner.ports.busDurable.RunLifecycle.TransitionActiveRun(attachment.container.attachment.ctx, runlifecycle.ActiveTransitionRequest{
				RunID: attachment.materialized.ForkRunID, State: runlifecycle.StateRunning,
			}); err != nil {
				t.Fatal(err)
			}
			if err := attachment.container.Serve(); err != nil {
				t.Fatal(err)
			}
			result := SelectedContractExecutionResult{Materialization: attachment.materialized}
			operations, ok := selected.(interface {
				LoadForkOperation(context.Context, string, string, string) (runfork.ForkOperationRecord, bool, error)
			})
			if !ok {
				t.Fatal("selected store lacks its permanent operation reader")
			}
			record, found, err := operations.LoadForkOperation(context.Background(), operation.Actor, operation.IdempotencyKey, operation.TransportHash)
			if err != nil || found {
				t.Fatalf("private selected component fabricated a public acknowledgment: record=%+v found=%v error=%v", record, found, err)
			}
			select {
			case <-probe.started:
			case <-time.After(5 * time.Second):
				t.Fatal("retained executor never began ordinary publication")
			}
			probe.mu.Lock()
			violation := probe.violation
			probe.mu.Unlock()
			if !violation && fault != "startup" && fault != "continuation" {
				t.Fatal("selected failure cut unexpectedly required a public activation ACK")
			}
			storage, err := storetest.ReadSelectedExecutionStorage(context.Background(), selected, result.Materialization.ForkRunID)
			if err != nil || storage.State != "running" || storage.RunStatus != "running" || storage.Occurrences != 1 {
				t.Fatalf("component did not retain one current executor: %+v %v", storage, err)
			}
			if fault == "" {
				return
			}
			sourceBefore, err := storetest.ReadSelectedForkSourceDomain(context.Background(), selected, sourceID)
			if err != nil {
				t.Fatal(err)
			}
			if fault == "execution-scope" {
				// Orchestration's source is not the bound executable scope. Failure
				// must still consume the attachment's exact selected source fact.
				otherFact, err := correlation.NewSourceArtifactFact("bundle-v2:sha256:" + strings.Repeat("f", 64))
				if err != nil {
					t.Fatal(err)
				}
				owner.ports.contexts.mu.Lock()
				for _, entry := range owner.ports.contexts.entries {
					entry.operation.mu.Lock()
					entry.operation.owned = correlation.WithSourceArtifactFact(entry.operation.owned, otherFact)
					entry.operation.mu.Unlock()
				}
				owner.ports.contexts.mu.Unlock()
			}
			if strings.HasPrefix(fault, "cleanup-") {
				owner.ports.contexts.mu.Lock()
				var prepared *PreparedSelectedFork
				for _, entry := range owner.ports.contexts.entries {
					prepared = entry.retained
				}
				owner.ports.contexts.mu.Unlock()
				if prepared == nil {
					t.Fatal("acknowledged execution lacks its retained preparation")
				}
				prepared.bindMu.Lock()
				originalRelease, first := prepared.loadedSource.Cleanup, true
				prepared.loadedSource.Cleanup = func() error {
					if first {
						first = false
						if fault == "cleanup-panic" {
							panic("injected selected-source resource release panic")
						}
						return errors.New("injected selected-source resource release failure")
					}
					if originalRelease != nil {
						return originalRelease()
					}
					return nil
				}
				prepared.bindMu.Unlock()
			}
			wantStatus := "failed"
			if fault == "operator-stop" {
				wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				stopped, selected, err := owner.StopSelectedFork(wait, runcontrol.TransitionRequest{RunID: result.Materialization.ForkRunID, Now: time.Now().UTC()})
				cancel()
				if err != nil || !selected || stopped.Status != "cancelled" {
					t.Fatalf("exact operator stop did not own terminal disposition: %+v %v", stopped, err)
				}
				wantStatus = "cancelled"
			} else {
				release()
			}
			if fault == "settlement-retry" || quiet || fault == "stale-settlement" || strings.HasPrefix(fault, "cleanup-") {
				deadline := time.Now().Add(5 * time.Second)
				for {
					owner.ports.contexts.mu.Lock()
					var retained *PreparedSelectedFork
					for _, entry := range owner.ports.contexts.entries {
						if entry.closed {
							retained = entry.retained
						}
					}
					owner.ports.contexts.mu.Unlock()
					if retained != nil {
						if quiet {
							if len(plain) != 0 {
								t.Fatal("non-acknowledged failure emitted its summary")
							}
							retained.failureMu.Lock()
							pending := retained.pendingExecutionFailure
							retained.failureMu.Unlock()
							wantCapture := fault == "classified"
							if pending == nil || !errors.Is(pending.cause, probe.publicationError) ||
								(pending.diagnostic != nil) != wantCapture ||
								(wantCapture && len(pending.diagnostic.ReportingPCs()) == 0) {
								t.Fatalf("%s did not reach the expected capture boundary before acknowledgment", fault)
							}
						}
						if fault == "settlement-retry" {
							retryCloseDone = make(chan error, 1)
							go func() { retryCloseDone <- retained.Close() }()
						} else if err := retained.Close(); err != nil {
							t.Fatalf("retry exact failure disposition: %v", err)
						}
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("unacknowledged disposition did not retain its exact preparation")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if quiet {
				select {
				case line := <-plain:
					if line != "Fork landing "+result.Materialization.ForkRunID+" failed." || len(plain) != 0 || len(reports) != 0 {
						t.Fatalf("expected just one plain failure summary, got %q; remaining lines=%d detail=%d", line, len(plain), len(reports))
					}
				case <-wait.Done():
					t.Fatal("acknowledged failure did not emit its summary")
				}
			}
			for {
				storage, err = storetest.ReadSelectedExecutionStorage(wait, selected, result.Materialization.ForkRunID)
				if err != nil {
					t.Fatal(err)
				}
				owner.ports.contexts.mu.Lock()
				retained := len(owner.ports.contexts.entries)
				owner.ports.contexts.mu.Unlock()
				if storage.State == "closed" && storage.RunStatus == wantStatus && retained == 0 {
					break
				}
				select {
				case <-wait.Done():
					t.Fatalf("failed serving was not settled and retired: %+v preparations=%d", storage, retained)
				case <-time.After(10 * time.Millisecond):
				}
			}
			after, found, err := operations.LoadForkOperation(wait, operation.Actor, operation.IdempotencyKey, operation.TransportHash)
			if err != nil || found || !reflect.DeepEqual(record, after) {
				t.Fatalf("private failure fabricated an acknowledged creation: %+v %v", after, err)
			}
			if request.AgentRuntime.FailureDiagnostic != nil && !quiet {
				select {
				case report := <-reports:
					if report.RunID != result.Materialization.ForkRunID || report.ExecutionID == "" || report.Cause == nil || len(report.ReportingPCs()) == 0 {
						t.Fatalf("failure report lacks owned coordinates or original evidence: %+v", report)
					}
					if fault == "startup" && (report.EventID != "" || report.EventType != "") {
						t.Fatal("startup failure report fabricated an event")
					}
					if fault != "startup" && (report.EventID != activityidentity.ForkLineageEventID(report.RunID, request.At) || report.EventType != "item.received") {
						t.Fatalf("publication failure reported a different event: %+v", report)
					}
					if fault == "settlement-retry" {
						if !attachment.prepared.bindMu.TryLock() {
							t.Fatal("retry Close held the preparation lock during diagnostic output")
						}
						attachment.prepared.bindMu.Unlock()
					}
					if again, err := attachment.prepared.settleExecutionFailure(); again != nil || err != nil || len(reports) != 0 {
						t.Fatalf("acknowledged failure was not consumed exactly once: %v", err)
					}
				case <-wait.Done():
					t.Fatal("acknowledged unknown failure did not reach verbose diagnostics")
				}
			}
			wantInputs := 0
			if fault == "continuation" {
				wantInputs = 1
				inputID := activityidentity.ForkLineageEventID(result.Materialization.ForkRunID, request.At)
				input := storetest.LoadCanonicalEventRecord(t, wait, selected, inputID)
				source := storetest.LoadCanonicalEventRecord(t, wait, selected, request.At)
				lineage, retained := input.SelectedForkLineage()
				if !retained || lineage.SourceRunID() != sourceID || lineage.SourceEventID() != request.At ||
					input.RunID() != result.Materialization.ForkRunID || input.Type() != source.Type() ||
					input.ExecutionMode() != source.ExecutionMode() || !reflect.DeepEqual(input.Payload(), source.Payload()) {
					t.Fatalf("failed startup lost its exact committed input: %+v lineage=%+v", input, lineage)
				}
				childAfter, err := storetest.ReadSelectedForkSourceDomain(wait, selected, result.Materialization.ForkRunID)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(childBefore["entity_state"], childAfter["entity_state"]) {
					t.Fatal("failed continuation startup changed child entity state")
				}
				deliveries, err := storetest.DecodeSelectedForkSnapshotRows(childAfter["event_deliveries"])
				if err != nil {
					t.Fatal(err)
				}
				attempts, err := storetest.DecodeSelectedForkSnapshotRows(childAfter["event_delivery_attempts"])
				if err != nil {
					t.Fatal(err)
				}
				if len(childBefore["event_delivery_attempts"].Rows) != 0 || len(attempts) == 0 || len(attempts) != len(deliveries) {
					t.Fatalf("startup retirement did not terminalize each unexecuted delivery once: deliveries=%d attempts=%d", len(deliveries), len(attempts))
				}
				remaining := make(map[string]bool, len(deliveries))
				for _, row := range deliveries {
					id, err := row["delivery_id"].Text()
					if err != nil || id == "" || remaining[id] {
						t.Fatalf("invalid exact child delivery identity: %q %v", id, err)
					}
					remaining[id] = true
				}
				for _, row := range attempts {
					id, err := row["delivery_id"].Text()
					if err != nil || !remaining[id] {
						t.Fatalf("retirement attempt has foreign or duplicate delivery: %q %v", id, err)
					}
					remaining[id] = false
					for column, want := range map[string]string{"closure_kind": "settled", "outcome": "terminalized", "reason_code": "run_failed"} {
						value, err := row[column].Text()
						if err != nil || value != want {
							t.Fatalf("startup cleanup %s=%q want=%q: %v", column, value, want, err)
						}
					}
					open := string(row["open_marker"].Value)
					sideEffects, err := row["side_effects"].Text()
					if err != nil || sideEffects != "null" {
						t.Fatalf("startup retirement recorded handler effects: %q %v", sideEffects, err)
					}
					if (open != "false" && open != "0") || string(row["claim_version"].Value) != "1" || string(row["completed_at"].Value) == "null" ||
						string(row["current_delivery_id"].Value) != "null" || string(row["active_session_id"].Value) != "null" ||
						string(row["duration_ms"].Value) != "0" {
						t.Fatalf("startup retirement contained executing or dispatched work: %+v", row)
					}
				}
				selections, err := storetest.DecodeSelectedForkSnapshotRows(childAfter["event_delivery_handler_rule_selections"])
				if err != nil || len(childBefore["event_delivery_handler_rule_selections"].Rows) != 0 || len(selections) != len(attempts) {
					t.Fatalf("startup cleanup lost its exact non-handler selections: count=%d %v", len(selections), err)
				}
				for _, row := range selections {
					id, err := row["delivery_id"].Text()
					seen, found := remaining[id]
					if err != nil || !found || seen {
						t.Fatalf("cleanup selection has foreign or duplicate delivery: %q %v", id, err)
					}
					remaining[id] = true
					for column, want := range map[string]string{"selection_context": "none", "disposition": "not_applicable", "display_label": ""} {
						value, err := row[column].Text()
						if err != nil || value != want {
							t.Fatalf("startup cleanup selected a handler: %s=%q want=%q: %v", column, value, want, err)
						}
					}
					for _, column := range []string{"flow_path", "declaration_family", "semantic_path"} {
						if string(row[column].Value) != "null" {
							t.Fatalf("startup cleanup retained handler identity: %+v", row)
						}
					}
				}
			}
			cardinality, err := storetest.ReadLifecycleEventCardinality(wait, selected, result.Materialization.ForkRunID, "item.received")
			if err != nil || cardinality != wantInputs {
				t.Fatalf("failed startup input conservation: count=%d want=%d %v", cardinality, wantInputs, err)
			}
			sourceAfter, err := storetest.ReadSelectedForkSourceDomain(wait, selected, sourceID)
			if err != nil || !reflect.DeepEqual(sourceBefore, sourceAfter) {
				t.Fatalf("child failure changed source business state: %v", err)
			}
			if err := owner.RetireSelectedContexts(wait); err != nil {
				t.Fatalf("successful resource release was mistaken for business failure: %v", err)
			}
			settlement.mu.Lock()
			calls := settlement.calls
			staleRefused := settlement.staleRefused
			rawFailure := settlement.acknowledgedFailure
			settlement.mu.Unlock()
			if quiet {
				wantClass, wantCode := runtimefailures.ClassInternalFailure, "unclassified_runtime_error"
				if fault == "classified" {
					wantClass, wantCode = runtimefailures.ClassDependencyUnavailable, "dependency_unavailable"
				}
				var failure runtimefailures.Envelope
				if err := json.Unmarshal(rawFailure, &failure); err != nil || failure.Class != wantClass || failure.Detail.Code != wantCode {
					t.Fatalf("acknowledged failure class/code = %s/%s, want %s/%s: %v", failure.Class, failure.Detail.Code, wantClass, wantCode, err)
				}
				if fault == "classified" {
					// Check through the same negative observation window after the owner joins.
					select {
					case report := <-reports:
						t.Fatalf("classified failure reached the verbose sink: run=%s event=%s", report.RunID, report.EventID)
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
			if fault == "stale-settlement" && !staleRefused {
				t.Fatal("stale failure fence mutated the child or historical facts")
			}
			want := 1
			if fault == "operator-stop" {
				want = 0
			}
			if fault == "settlement-retry" || quiet || fault == "stale-settlement" {
				want = 2
			}
			if calls != want {
				t.Fatalf("failure disposition calls=%d, want %d", calls, want)
			}
		})
	}
}
