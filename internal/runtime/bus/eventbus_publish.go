package bus

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimechannelactivation "github.com/division-sh/swarm/internal/runtime/channelactivation"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimeprovideroutput "github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedeadletters "github.com/division-sh/swarm/internal/runtime/deadletters"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	runtimereplycontext "github.com/division-sh/swarm/internal/runtime/replycontext"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

type TargetFailureDeadLetterRecorder = runtimedeadletters.AcknowledgedRecorder

func targetDeliveryFailureEnvelope(failure runtimepinrouting.TargetFailure) *runtimefailures.Envelope {
	if failure.Empty() {
		return nil
	}
	canonical := canonicalTargetDeliveryFailure(failure, "eventbus", "resolve_delivery_target", nil).Failure
	return &canonical
}

func eventBusFailure(err error, operation string) *runtimefailures.Envelope {
	if err == nil {
		return nil
	}
	failure := runtimefailures.Normalize(err, "eventbus", operation)
	return &failure
}

func eventBusDependencyFailure(err error, detailCode, operation string) *runtimefailures.Envelope {
	if err == nil {
		return nil
	}
	failure := runtimefailures.Normalize(runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, detailCode, "eventbus", operation, nil, err), "eventbus", operation)
	return &failure
}

var ErrRuntimeIngressPaused = errors.New("runtime ingress is paused")
var ErrRunDispatchBlocked = errors.New("run dispatch is blocked")

var errRunDispatchParked = errors.New("run dispatch is parked by persisted pause authority")

const (
	dispatchQueueRuntimeIngress          = "runtime_ingress_queued"
	dispatchQueueRunBlocked              = "run_dispatch_blocked"
	dispatchQueueStartupCreationRecovery = "startup_creation_recovery"
)

func (eb *EventBus) runtimeIngressDispatchPaused(ctx context.Context, evt events.Event) (bool, error) {
	if eb == nil || runtimeIngressDispatchBypass(evt) {
		return false, nil
	}
	eb.mu.RLock()
	gate := eb.runtimeIngressDispatchGate
	eb.mu.RUnlock()
	if gate == nil {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	paused, err := gate.QueueableIngressPaused(dispatchMetadataReadContext(ctx))
	if err != nil {
		return false, err
	}
	return paused, ctx.Err()
}

func (eb *EventBus) runDispatchBlocked(ctx context.Context, evt events.Event) (bool, error) {
	if eb == nil {
		return false, nil
	}
	runID := strings.TrimSpace(evt.RunID())
	if runID == "" {
		return false, nil
	}
	eb.mu.RLock()
	gate := eb.runDispatchGate
	eb.mu.RUnlock()
	if gate == nil {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	blocked, err := gate.QueueableRunDispatchBlocked(dispatchMetadataReadContext(ctx), runID)
	if err != nil {
		return false, err
	}
	return blocked, ctx.Err()
}

func runtimeIngressDispatchBypass(evt events.Event) bool {
	return events.IsRuntimePlatformEvent(evt)
}

func dispatchMetadataReadContext(ctx context.Context) context.Context {
	if _, owned := runtimeWorkAdmissionFromContext(ctx); owned {
		// The accepted lease joins only these metadata reads. Neither a late
		// result nor the SQL context grants uncancellable receiver execution.
		return context.WithoutCancel(ctx)
	}
	return ctx
}

func (eb *EventBus) dispatchQueueReason(ctx context.Context, evt events.Event) (string, error) {
	if paused, err := eb.runtimeIngressDispatchPaused(ctx, evt); err != nil {
		return "", err
	} else if paused {
		return dispatchQueueRuntimeIngress, nil
	}
	if blocked, err := eb.runDispatchBlocked(ctx, evt); err != nil {
		return "", err
	} else if blocked {
		eb.mu.RLock()
		gate := eb.runDispatchGate
		eb.mu.RUnlock()
		if err := ctx.Err(); err != nil {
			return "", err
		}
		parked, err := gate.QueueableRunDispatchParked(dispatchMetadataReadContext(ctx), evt.RunID())
		if err != nil {
			return "", err
		}
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if parked {
			return "run_paused", nil
		}
		return dispatchQueueRunBlocked, nil
	}
	return "", nil
}

func (eb *EventBus) logDispatchQueued(ctx context.Context, reason string, evt events.Event, recipientsCount int, direct, transactional bool) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return
	}
	message := "Event persisted without dispatch"
	detail := map[string]any{
		"recipients_count": recipientsCount,
		"parent_event_id":  strings.TrimSpace(evt.ParentEventID()),
	}
	if direct {
		detail["direct"] = true
	}
	if transactional {
		detail["transactional"] = true
	}
	if reason == dispatchQueueRuntimeIngress {
		message = "Runtime ingress is paused; event persisted without dispatch"
	} else if reason == dispatchQueueRunBlocked {
		message = "Run dispatch is blocked; event persisted without dispatch"
		detail["run_id"] = strings.TrimSpace(evt.RunID())
	}
	eb.logRuntime(ctx, "debug", message, "eventbus", reason, evt.ID(), string(evt.Type()), evt.SourceAgent(), evt.EntityID(), "", nil, detail, nil, 0)
}

func (eb *EventBus) Publish(ctx context.Context, evt events.Event) error {
	ctx, lease, err := eb.beginRuntimeWork(ctx)
	if err != nil {
		return err
	}
	if lease != nil {
		defer func() { _ = lease.Done() }()
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return err
	}
	prepared, ready, err := eb.commitPublish(ctx, eventBusCommitPublishPlan{bus: eb, event: evt})
	if !ready {
		return err
	}
	return errors.Join(err, eb.dispatchPreparedPublish(publicationHandoffContext(ctx, err), prepared))
}

// PublishAndWait persists and dispatches one event, then joins the exact tree
// of process-local deliveries accepted from that dispatch. Durable retry work
// remains owned by the store and is not reinterpreted as live local work.
func (eb *EventBus) PublishAndWait(ctx context.Context, evt events.Event) error {
	ctx, lease, err := eb.beginRuntimeWork(ctx)
	if err != nil {
		return err
	}
	if lease != nil {
		defer func() { _ = lease.Done() }()
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return err
	}
	prepared, ready, err := eb.commitPublish(ctx, eventBusCommitPublishPlan{bus: eb, event: evt})
	if !ready {
		return err
	}
	group := newLocalDeliveryCompletionGroup()
	waitCtx := ctx
	prepared.receiver = prepared.receiver.withCompletion(group)
	return errors.Join(err, eb.dispatchPreparedPublishWithCompletion(publicationHandoffContext(ctx, err), prepared, func() error {
		group.releaseDispatch()
		return group.wait(waitCtx)
	}))
}

// PublishAcknowledged persists the event, recipient manifest, and replay scope
// before returning, then dispatches post-commit pipeline work asynchronously.
// Public API surfaces use this when success means durable acceptance rather than
// downstream handler completion.
func (eb *EventBus) PublishAcknowledged(ctx context.Context, evt events.Event) error {
	ctx, lease, err := eb.beginRuntimeWork(ctx)
	if err != nil {
		return err
	}
	if lease != nil {
		defer func() { _ = lease.Done() }()
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return err
	}
	prepared, ready, err := eb.commitPublish(ctx, eventBusCommitPublishPlan{bus: eb, event: evt})
	if !ready {
		return err
	}
	handoffCtx := publicationHandoffContext(ctx, err)
	if prepared.exactDuplicate {
		return errors.Join(err, eb.DispatchPreparedPublish(handoffCtx, prepared))
	}
	return errors.Join(err, eb.DispatchPreparedPublishAsync(handoffCtx, prepared))
}

// PublishAPIEventAcknowledged commits an event.publish publication and its
// deterministic API completion as one selected-store operation, then dispatches
// only after that operation succeeds.
func (eb *EventBus) PublishAPIEventAcknowledged(
	ctx context.Context,
	evt events.Event,
	endpoint *APIEventPublicationEndpoint,
	idempotency apiidempotency.Request,
	completion apiidempotency.Completion,
) (apiidempotency.Completion, bool, error) {
	return eb.PublishAPIEventWithRunCreationAcknowledged(ctx, evt, endpoint, idempotency, completion, nil)
}

func (eb *EventBus) StartDeploymentRunAcknowledged(
	ctx context.Context,
	command durabledata.RunCreationCommand,
	request apiidempotency.Request,
) (result CommittedDeploymentRunCreation, err error) {
	return eb.publishDeploymentFeedsAcknowledged(ctx, command, request, nil)
}

func (eb *EventBus) PublishDeploymentFeedsAcknowledged(ctx context.Context, command durabledata.RunCreationCommand, request apiidempotency.Request, live runtimerunlifecycle.LiveRun) (CommittedDeploymentRunCreation, error) {
	if command.PublicationID == "" {
		return CommittedDeploymentRunCreation{}, errors.New("rows publication requires its publication identity")
	}
	return eb.publishDeploymentFeedsAcknowledged(ctx, command, request, &live)
}

func (eb *EventBus) publishDeploymentFeedsAcknowledged(ctx context.Context, command durabledata.RunCreationCommand, request apiidempotency.Request, live *runtimerunlifecycle.LiveRun) (result CommittedDeploymentRunCreation, err error) {
	_, _, canonical, err := command.RequestHash()
	if err != nil {
		return CommittedDeploymentRunCreation{}, err
	}
	initiation, err := canonical.Initiation()
	if err != nil || initiation != durabledata.RunCreationFeedOnly || request.Method != "run.start" {
		return CommittedDeploymentRunCreation{}, errors.New("deployment run start requires an eventless feed-only command and run.start authority")
	}
	ctx, lease, finishPrecommit, err := eb.beginPublicCompletion(ctx)
	if err != nil {
		return CommittedDeploymentRunCreation{}, err
	}
	transferred := false
	defer func() {
		finishPrecommit()
		if !transferred {
			err = errors.Join(err, lease.Done())
		}
	}()
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return CommittedDeploymentRunCreation{}, err
	}
	fact, ok := runtimecorrelation.SourceArtifactFactFromContext(ctx)
	if !ok || fact.BundleHash() != canonical.BundleHash {
		return CommittedDeploymentRunCreation{}, errors.New("deployment run start requires the exact selected bundle source fact")
	}
	owner, ok := eb.store.(DeploymentRunCreationCommitOwner)
	if !ok || owner == nil {
		return CommittedDeploymentRunCreation{}, errors.New("selected store does not support atomic deployment run creation")
	}
	if eb.templateInstancePlanner == nil || eb.flowActivationFinalizer == nil {
		return CommittedDeploymentRunCreation{}, errors.New("deployment run start requires canonical root construction and attachment owners")
	}
	mode := eb.executionPosture.RootMode()
	if err := eb.executionPosture.Admit(mode, "deployment root construction"); err != nil {
		return CommittedDeploymentRunCreation{}, err
	}
	if existing, found := runtimeeffects.ExecutionModeFromContext(ctx); found && existing != mode {
		return CommittedDeploymentRunCreation{}, errors.New("deployment root construction execution mode contradicts its runtime owner")
	}
	ctx = runtimeeffects.WithExecutionMode(ctx, mode)
	ctx = runtimecorrelation.WithRunID(ctx, canonical.RunID)
	var root runtimepipeline.FlowInstanceActivationPlan
	if live == nil {
		root, err = eb.templateInstancePlanner.PrepareFlowInstanceActivation(ctx, runtimepipeline.FlowInstanceActivationRequest{
			Context: events.DeliveryContextFromContext(ctx), ContractBundle: eb.semanticSource,
			Instance:   runtimeflowidentity.Stored(eb.semanticSource, semanticview.RootExecutionFlowID(eb.semanticSource), canonical.RunID, canonical.RunID, "", ""),
			OccurredAt: time.Now().UTC(),
		})
		if err != nil {
			return CommittedDeploymentRunCreation{}, fmt.Errorf("prepare deployment root construction: %w", err)
		}
	}
	committed, commitErr := owner.CommitDeploymentRunCreation(ctx, DeploymentRunCreationCommand{
		RunCreation: canonical, PublicationID: canonical.PublicationID, LiveRun: live, Idempotency: request,
		Root: FlowInstanceActivationCommand{Plan: root}, RunPrice: eb.rootRunPrice(canonical.RunID),
	})
	validationErr := durabledata.ValidateRunCreationReceiptForCommand(committed.Record, canonical)
	if !committed.Acknowledged {
		return committed, errors.Join(commitErr, validationErr, errors.New("deployment run creation commit was not acknowledged"))
	}
	if !committed.Replay && (validationErr != nil || committed.Record.Summary.Outcome == "created") {
		acceptedCtx := runtimeeffects.WithExecutionMode(eb.publicCompletionContext(ctx, lease, canonical.RunID), mode)
		transferred = true
		go eb.finishPublicDeploymentStart(acceptedCtx, lease, committed)
	}
	return committed, errors.Join(commitErr, validationErr)
}

// apiPublicationAttempt is the one plan whose commit was acknowledged, replayed
// or reported without an error. commitErr is that commit's own error.
type apiPublicationAttempt struct {
	ctx       context.Context
	prepared  PreparedPublish
	committed CommittedAPIEventPublication
	commitErr error
}

// commitAPIEventPublication plans and commits the event. It plans again only
// after a confirmed rollback for a receiver that another publication constructed.
func (eb *EventBus) commitAPIEventPublication(ctx context.Context, owner APIEventPublicationCommitOwner, evt events.Event, request APIEventPublicationCommand) (apiPublicationAttempt, error) {
	var elections runtimepipeline.ConstructionElections
	for {
		preparedCtx, prepared, command, err := eb.preparePublishCommand(ctx, eventBusCommitPublishPlan{bus: eb, event: evt})
		if err != nil {
			return apiPublicationAttempt{}, err
		}
		planned := request
		planned.Publication = command
		if request.Idempotency.Method == "event.publish" {
			planned.Completion, err = withAPIEventPublicationDeliveryCompletion(request.Completion, command)
		}
		if err != nil {
			return apiPublicationAttempt{}, errors.Join(err, prepared.publicationClaim.Release(preparedCtx))
		}
		committed, commitErr := owner.CommitAPIEventPublication(preparedCtx, planned)
		if commitErr == nil || committed.Acknowledged || committed.Replay {
			return apiPublicationAttempt{ctx: preparedCtx, prepared: prepared, committed: committed, commitErr: commitErr}, nil
		}
		again, err := eb.nextConstructionPlan(preparedCtx, &elections, prepared, command, committed.Publication.RolledBackConstruction, commitErr)
		if !again {
			return apiPublicationAttempt{}, err
		}
	}
}

// PublishAPIEventWithRunCreationAcknowledged adds the method-neutral durable
// parent operation required by create-new-run event.publish and run.start.
func (eb *EventBus) PublishAPIEventWithRunCreationAcknowledged(
	ctx context.Context,
	evt events.Event,
	endpoint *APIEventPublicationEndpoint,
	idempotency apiidempotency.Request,
	completion apiidempotency.Completion,
	runCreation *durabledata.RunCreationCommand,
) (result apiidempotency.Completion, replay bool, err error) {
	ctx, lease, finishPrecommit, err := eb.beginPublicCompletion(ctx)
	if err != nil {
		return apiidempotency.Completion{}, false, err
	}
	transferred := false
	defer func() {
		finishPrecommit()
		if !transferred {
			err = errors.Join(err, lease.Done())
		}
	}()
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return apiidempotency.Completion{}, false, err
	}
	if endpoint == nil {
		return apiidempotency.Completion{}, false, errors.New("API event publication requires an admitted endpoint")
	}
	admission, publicInput, err := endpoint.admit(eb.semanticSource, evt)
	if err != nil {
		return apiidempotency.Completion{}, false, err
	}
	if publicInput != nil {
		ctx = withPublicInputAdmission(ctx, *publicInput)
	} else {
		ctx = withAPIEventPublicationAdmission(ctx, admission)
	}
	owner, ok := eb.store.(APIEventPublicationCommitOwner)
	if !ok || owner == nil {
		return apiidempotency.Completion{}, false, errors.New("selected store does not support atomic API event publication")
	}
	attempt, err := eb.commitAPIEventPublication(ctx, owner, evt, APIEventPublicationCommand{
		Idempotency: idempotency, Completion: completion, RunCreation: runCreation, LiveRun: endpoint.liveRun,
	})
	if err != nil {
		return apiidempotency.Completion{}, false, err
	}
	preparedCtx, prepared, committed, commitErr := attempt.ctx, attempt.prepared, attempt.committed, attempt.commitErr
	validationErr := committed.Validate()
	if validationErr != nil && (!committed.Acknowledged || committed.Replay) {
		return apiidempotency.Completion{}, false, errors.Join(commitErr, validationErr, prepared.publicationClaim.Release(publicationHandoffContext(preparedCtx, commitErr)))
	}
	handoffCtx := publicationHandoffContext(preparedCtx, commitErr)
	if validationErr == nil && committed.RunCreation != nil && committed.RunCreation.Summary.Outcome != "created" {
		code := durabledata.CodeRunDataRejected
		if committed.RunCreation.Summary.Outcome == "head_conflict" {
			code = durabledata.CodeRunHeadConflict
		}
		details := map[string]any{"run_id": committed.RunCreation.Summary.RunID, "operation": committed.RunCreation.Summary}
		return apiidempotency.Completion{}, committed.Replay, errors.Join(
			durabledata.NewDomainErrorWithDetails(code, details, "run creation %s", committed.RunCreation.Summary.Outcome),
			commitErr,
			prepared.publicationClaim.Release(handoffCtx),
		)
	}
	if committed.Replay {
		return committed.Completion, true, errors.Join(commitErr, prepared.publicationClaim.Release(handoffCtx))
	}
	if !committed.Acknowledged {
		return apiidempotency.Completion{}, false, errors.Join(commitErr, errors.New("API publication commit was not acknowledged"), prepared.publicationClaim.Release(handoffCtx))
	}
	acceptedCtx := eb.publicCompletionContext(preparedCtx, lease, evt.RunID())
	transferred = true
	go eb.finishPublicPublication(acceptedCtx, lease, prepared, committed.Publication)
	if validationErr != nil {
		// Native ACK owns consequence even when the returned projection is invalid.
		// The worker either validates its handoff or joins exact claim release,
		// leaving the unchanged durable obligation to existing startup recovery.
		return apiidempotency.Completion{}, false, errors.Join(commitErr, validationErr)
	}
	return committed.Completion, false, commitErr
}

// LookupAPIEventPublication returns a durable keyed completion before request
// semantics are re-evaluated. A miss is intentionally released before route
// planning; CommitAPIEventPublication rechecks under the same keyed owner.
func (eb *EventBus) LookupAPIEventPublication(ctx context.Context, request apiidempotency.Request) (apiidempotency.Completion, bool, error) {
	if eb == nil {
		return apiidempotency.Completion{}, false, errors.New("event bus is required")
	}
	owner, ok := eb.store.(APIEventPublicationCommitOwner)
	if !ok || owner == nil {
		return apiidempotency.Completion{}, false, errors.New("selected store does not support atomic API event publication")
	}
	return owner.LookupAPIEventPublication(ctx, request)
}

type eventBusCommitPublishPlan struct {
	instances             runtimepipeline.FlowInstanceIndexReader
	prospective           runtimepipeline.PreparedWorkflowPublicationState
	bus                   *EventBus
	event                 events.Event
	providerRawSettlement providerRawSettlementAdmission
	direct                bool
	recordedReplay        operatorread.ReplaySelection
	requesterReturn       decisioncard.HumanTaskReturn
	admitted              events.AdmittedEvent
	publicationClaim      *pipelinePublicationClaim
	dynamicFlowCreation   *runtimepipeline.DynamicFlowRuntimeCreationOccurrenceRequest
	outputConsumers       *runtimepinrouting.OutputConsumerResolver
	stageFeedback         *runtimepipeline.WorkflowPublicationStageRequest
	runProposal           runtimepipeline.FlowInstanceRunProposal
	fanOutMember          *fanOutPublicationMember
	storeOnly             bool
}

func (eb *EventBus) commitPublish(ctx context.Context, plan eventBusCommitPublishPlan) (PreparedPublish, bool, error) {
	owner, ok := eb.store.(CommitPublicationOwner)
	if !ok || owner == nil {
		return PreparedPublish{}, false, errors.New("selected store does not support the closed CommitPublish operation")
	}
	var elections runtimepipeline.ConstructionElections
	for {
		preparedCtx, prepared, command, err := eb.preparePublishCommand(ctx, plan)
		if err != nil {
			return PreparedPublish{}, false, err
		}
		committed, commitErr := owner.CommitPublication(preparedCtx, command)
		if !committed.Acknowledged {
			if commitErr == nil {
				commitErr = errors.New("publication commit was not acknowledged")
			}
			again, err := eb.nextConstructionPlan(preparedCtx, &elections, prepared, command, committed.RolledBackConstruction, commitErr)
			if again {
				continue
			}
			return PreparedPublish{}, false, err
		}
		if err := committed.Validate(); err != nil {
			return PreparedPublish{}, false, errors.Join(commitErr, err, prepared.publicationClaim.Release(publicationHandoffContext(preparedCtx, commitErr)))
		}
		prepared, ready, err := eb.applyCommittedPublication(publicationHandoffContext(preparedCtx, commitErr), prepared, committed)
		return prepared, ready, errors.Join(commitErr, err)
	}
}

func publicationHandoffContext(ctx context.Context, commitErr error) context.Context {
	if commitErr != nil {
		// A committed publication still owns its local handoff after request cancellation.
		return context.WithoutCancel(ctx)
	}
	return ctx
}

func (eb *EventBus) preparePublishCommand(ctx context.Context, plan eventBusCommitPublishPlan) (context.Context, PreparedPublish, PublicationCommand, error) {
	preparedCtx, admitted, err := eb.admitPublishEvent(ctx, plan.event)
	if err != nil {
		return ctx, PreparedPublish{}, PublicationCommand{}, err
	}
	plan.event = admitted.Event()
	plan.admitted = admitted
	if err := eb.executionPosture.Admit(plan.event.ExecutionMode(), "event persistence and delivery"); err != nil {
		return preparedCtx, PreparedPublish{}, PublicationCommand{}, err
	}
	plan.runProposal, err = eb.preparePublicationRunProposal(preparedCtx, admitted, plan.runProposal)
	if err != nil {
		return preparedCtx, PreparedPublish{}, PublicationCommand{}, err
	}
	prepared, command, err := eb.prepareClosedPublication(preparedCtx, plan)
	if err == nil {
		if command.Commit.Event.RunDisposition() == events.AdmittedRunCreateAuthorized {
			command.RunPrice = eb.rootRunPrice(prepared.Event.RunID())
		}
		if await, ok := runtimeeffects.CompletionAwaitPublicationForEvent(preparedCtx, prepared.Event.ID()); ok {
			retained := await.Clone()
			prepared.completionAwait = &retained
			command.Commit.CompletionAwait = &await
		}
	}
	if err == nil && plan.stageFeedback != nil {
		request := *plan.stageFeedback
		if err := request.ValidateEvent(prepared.Event); err != nil {
			return preparedCtx, PreparedPublish{}, PublicationCommand{}, errors.Join(err, prepared.publicationClaim.Release(preparedCtx))
		}
		prepared.stageFeedback = &request
		command.StageFeedback = &request
	}
	return preparedCtx, prepared, command, err
}

func (eb *EventBus) rootRunPrice(runID string) runtimerunlifecycle.RunPriceDecision {
	return eb.sourcePrices.ForRun(runID, runtimeflowidentity.ScopeKey(eb.semanticSource, semanticview.RootExecutionFlowID(eb.semanticSource)))
}

func (eb *EventBus) applyCommittedPublication(ctx context.Context, prepared PreparedPublish, committed CommittedPublication) (result PreparedPublish, ready bool, err error) {
	claim := prepared.publicationClaim
	if claim == nil {
		return PreparedPublish{}, false, errors.New("committed publication requires its exact claim")
	}
	consequences, err := eb.finalizeCommittedPublicationConsequences(ctx, prepared, committed, false)
	if !consequences.dispatchable() {
		return consequences.prepared, false, errors.Join(err, claim.Release(context.WithoutCancel(ctx)))
	}
	return consequences.prepared, true, err
}

func (eb *EventBus) requireExistingRunActive(ctx context.Context, admitted events.AdmittedEvent) (bool, error) {
	event := admitted.Event()
	if eb == nil || eb.store == nil {
		return false, nil
	}
	runID := strings.TrimSpace(event.RunID())
	if runID == "" {
		return false, nil
	}
	if reader := eb.durable.PreparedEvents; reader != nil {
		_, found, err := loadValidatedPreparedPublishEvent(ctx, reader, event.ID())
		if err != nil {
			return false, fmt.Errorf("load publication event before run preflight: %w", err)
		}
		if found {
			return false, nil
		}
	}
	owner := eb.durable.RunLifecycle
	if owner == nil {
		return false, nil
	}
	err := owner.RequireActiveRun(ctx, runID)
	if admitted.RunDisposition() == events.AdmittedRunCreateAuthorized && isolatedPublicationRunMissing(err, runID) {
		return true, nil
	}
	return false, err
}

func isolatedPublicationRunMissing(err error, runID string) bool {
	for err != nil {
		if missing, ok := err.(*runtimerunlifecycle.RunNotFoundError); ok {
			return missing != nil && missing.RunID == runID
		}
		switch wrapped := err.(type) {
		case interface{ Unwrap() []error }:
			children := wrapped.Unwrap()
			if len(children) != 1 {
				return false
			}
			err = children[0]
		case interface{ Unwrap() error }:
			err = wrapped.Unwrap()
		default:
			return false
		}
	}
	return false
}

func (eb *EventBus) preparePublicationRunProposal(ctx context.Context, admitted events.AdmittedEvent, proposal runtimepipeline.FlowInstanceRunProposal) (runtimepipeline.FlowInstanceRunProposal, error) {
	if proposal.Present() {
		return proposal, proposal.Validate(admitted.Event().RunID(), eb.sourceArtifactFact)
	}
	missing, err := eb.requireExistingRunActive(ctx, admitted)
	if err != nil || !missing {
		return runtimepipeline.FlowInstanceRunProposal{}, err
	}
	return runtimepipeline.NewFlowInstanceRunProposal(eb.sourceArtifactFact, admitted)
}

func (eb *EventBus) finalizeCommittedFlowInstanceActivations(
	ctx context.Context,
	activations []CommittedFlowInstanceActivation,
) error {
	if len(activations) == 0 {
		return nil
	}
	finalizer := eb.flowActivationFinalizer
	if finalizer == nil {
		return errors.New("committed flow activation finalizer is unavailable")
	}
	ctx = withoutEventPublicationAdmission(ctx)
	var result error
	for index, activation := range activations {
		result = errors.Join(result, finalizeOneCommittedFlowActivation(ctx, finalizer, activation, index))
	}
	return result
}

func finalizeOneCommittedFlowActivation(ctx context.Context, finalizer runtimepipeline.CommittedFlowInstanceActivationFinalizer, activation CommittedFlowInstanceActivation, index int) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("finalize committed flow activation %d panic: %v", index, recovered))
		}
	}()
	if err := finalizer.FinalizeCommittedFlowInstanceActivation(ctx, activation); err != nil {
		return fmt.Errorf("finalize committed flow activation %d for %s: %w", index, activation.Plan.Identity.Route().InstancePath, err)
	}
	return nil
}

func (eb *EventBus) finalizeCommittedAgentReadiness(ctx context.Context, event events.Event, routes []events.DeliveryRoute) error {
	routes = events.NormalizeDeliveryRoutes(routes)
	hasAgent := false
	for _, route := range routes {
		if route.Recipient.IsAgent() {
			hasAgent = true
			break
		}
	}
	if !hasAgent {
		return nil
	}
	eb.mu.RLock()
	finalizer := eb.agentReadinessFinalizer
	eb.mu.RUnlock()
	if finalizer == nil {
		return errors.New("committed agent readiness finalizer is unavailable")
	}
	if event.IsRunlessPlatformPublication() {
		byRun := make(map[string][]events.DeliveryRoute)
		for _, route := range routes {
			if route.Recipient.IsAgent() {
				if route.Context.RunID == "" {
					return errors.New("platform agent delivery requires its selected execution run")
				}
				byRun[route.Context.RunID] = append(byRun[route.Context.RunID], route)
			}
		}
		order := make([]string, 0, len(byRun))
		for runID := range byRun {
			order = append(order, runID)
		}
		sort.Strings(order)
		for _, runID := range order {
			projection, err := events.NewDeliveryEvent(event, events.DeliveryRoute{Context: events.DeliveryContext{RunID: runID}})
			if err != nil {
				return err
			}
			if err := finalizer.FinalizeCommittedAgentReadiness(withoutEventPublicationAdmission(runtimecorrelation.WithRunID(ctx, runID)), projection.Event(), byRun[runID]); err != nil {
				return fmt.Errorf("finalize platform agent readiness for event %s: %w", event.ID(), err)
			}
		}
		return nil
	}
	if err := finalizer.FinalizeCommittedAgentReadiness(withoutEventPublicationAdmission(ctx), event, routes); err != nil {
		return fmt.Errorf("finalize committed agent readiness for event %s: %w", event.ID(), err)
	}
	return nil
}

func (eb *EventBus) prepareClosedPublication(ctx context.Context, publication eventBusCommitPublishPlan) (PreparedPublish, PublicationCommand, error) {
	startupTimeout, recoveringTimeout := ctx.Value(startupTurnTimeoutPublicationKey{}).(startupTurnTimeoutPublication)
	if recoveringTimeout && (publication.event.ID() != startupTimeout.eventID || publication.event.RunID() != startupTimeout.runID || publication.event.ProducerType() != events.EventProducerPlatform || publication.event.Producer().ID() != runtimeeffects.TurnTimeoutProducerID() || publication.direct) {
		return PreparedPublish{}, PublicationCommand{}, errors.New("startup timeout preparation differs from its exact recovered publication")
	}
	if eb.receiverExecution.Kind() == eventreceiver.ExecutionSelectedRecoveryPublication {
		event := publication.event
		if err := eb.receiverExecution.ValidateTurnTimeoutRecoveryPublication(event.RunID(), event.Producer().ID(), event.ExecutionMode()); err != nil {
			return PreparedPublish{}, PublicationCommand{}, err
		}
	}
	if err := flushEnclosingPublicationSettlement(ctx); err != nil {
		return PreparedPublish{}, PublicationCommand{}, err
	}
	claim := publication.publicationClaim
	if claim == nil {
		var err error
		claim, err = eb.claimPipelinePublication(runtimepipelineobligation.WithPublicationRun(ctx, publication.admitted.Event().RunID()), publication.admitted.ID())
		if err != nil {
			return PreparedPublish{}, PublicationCommand{}, err
		}
	}
	releaseFailure := func(err error) (PreparedPublish, PublicationCommand, error) {
		return PreparedPublish{}, PublicationCommand{}, errors.Join(err, claim.Release(ctx))
	}

	admitted := publication.admitted
	evt := admitted.Event()
	if publication.direct && publication.requesterReturn.Empty() {
		if err := publication.recordedReplay.ValidateEvent(evt); err != nil {
			return releaseFailure(err)
		}
		original, err := eb.preparedEventForReplay(ctx, publication.recordedReplay.OriginalEventID())
		if err != nil {
			return releaseFailure(err)
		}
		if err := publication.recordedReplay.ValidateRecorded(original.Event.Event(), original.DeliveryRoutes); err != nil {
			return releaseFailure(err)
		}
	}
	descriptor, hasDescriptor, descriptorErr := publicationAuthorDescriptor(ctx, evt)
	if descriptorErr != nil {
		return releaseFailure(descriptorErr)
	}
	authorScope, hasAuthorScope := runtimeauthoractivity.ScopeFromContext(ctx)
	reader := eb.durable.PreparedEvents
	if publication.fanOutMember != nil && publication.fanOutMember.reads != nil {
		reader = publication.fanOutMember.reads
	}
	if reader != nil {
		durable, found, err := loadValidatedPreparedPublishEvent(ctx, reader, admitted.ID())
		if err != nil {
			return releaseFailure(fmt.Errorf("load durable event identity: %w", err))
		}
		if found {
			if !publication.direct {
				admitted, evt, err = reuseDurableSubscribedEventRouteFacts(admitted, durable)
				if err != nil {
					return releaseFailure(err)
				}
			}
			routePlan := routePlanFromManifest(evt, deliveryRecipientManifest{
				DeliveryRoutes: durable.DeliveryRoutes,
			})
			routePlan.ConnectEvaluation = durable.Settlement.Ledger()
			prepared := PreparedPublish{
				Event: evt, admitted: admitted, plan: routePlan,
				settlement: durable.Settlement, publicationClaim: claim,
				storeOnly: publication.storeOnly, dispatchQueued: publication.storeOnly,
			}
			request := prepared.CommitRequest()
			request.recordedReplay = publication.recordedReplay
			return prepared, PublicationCommand{
				Commit: request, DynamicFlowCreation: publication.dynamicFlowCreation,
				AuthorScope: authorScope, HasAuthorScope: hasAuthorScope,
				AuthorDescriptor: descriptor, HasAuthorDescriptor: hasDescriptor,
			}, nil
		}
	}

	routes, err := eb.planClosedPublicationRoutes(ctx, evt, publication)
	if err != nil {
		return releaseFailure(err)
	}
	routePlan := routes.plan
	if routePlan.unavailableReceiverError != nil && !routePlan.authorizesTerminalTargetDiagnostic(evt) &&
		!publication.fanOutMember.ownsPreparation(evt, claim) {
		return releaseFailure(routePlan.unavailableReceiverError)
	}
	if eb.semanticSource != nil && !explicitRootPublicationTarget(evt).Empty() && len(routePlan.DeliveryRoutes()) == 0 && !routePlan.authorizesTerminalTargetDiagnostic(evt) {
		return releaseFailure(fmt.Errorf("explicit root target %s has no selected root-local or compiled-connection delivery", evt.TargetRoute().FlowInstance))
	}
	targetFailureInput := evt
	if err := requirePublicInputRoutePlan(ctx, routePlan); err != nil {
		return releaseFailure(err)
	}
	resolved, changed, err := resolveRoutePlanEventProjection(evt, routePlan)
	if err != nil {
		return releaseFailure(err)
	}
	if changed {
		admitted, err = events.AdmitForPersistence(resolved, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
		if err != nil {
			return releaseFailure(fmt.Errorf("admit resolved event route facts: %w", err))
		}
		evt = admitted.Event()
	}
	if err := validateRoutePlanEventProjection(evt, routePlan); err != nil {
		return releaseFailure(err)
	}
	if err := eb.prepareJoinAdmission(ctx, evt, publication.prospective, &routePlan, routes.owners); err != nil {
		return releaseFailure(fmt.Errorf("admit exact join recipients: %w", err))
	}
	if err := routePlan.ValidatePersistentDeliveries(); err != nil {
		return releaseFailure(fmt.Errorf("validate durable route plan: %w", err))
	}
	prepared := PreparedPublish{
		Event: evt, admitted: admitted, plan: routePlan,
		direct:                publication.direct,
		publicationClaim:      claim,
		targetFailureInput:    targetFailureInput,
		providerRawSettlement: publication.providerRawSettlement,
	}
	if recoveringTimeout {
		authority, ok := ctx.Value(turnTimeoutRecoveryDeliveryAuthorityKey{}).(runtimedelivery.ExecutionAuthority)
		if !ok {
			authority, err = eb.DeliveryAuthority()
		}
		if err != nil || authority.Validate() != nil || !authority.SourceArtifact().Matches(eb.sourceArtifactFact) {
			return releaseFailure(errors.New("startup timeout publication requires its exact preparation delivery authority"))
		}
		prepared.recoveryDeliveryAuthority = &authority
	}
	prepared.settlement, err = eb.routeSettlementForPlan(evt, targetFailureInput, routePlan, events.EventWriteNormalPublication, prepared.providerRawSettlement, publication.outputConsumers)
	if err != nil {
		return releaseFailure(err)
	}
	if !routePlan.TargetFailure.Empty() && !prepared.providerRawSettlement.authorizes(evt, targetFailureInput, routePlan) {
		prepared.targetFailure = true
	}
	if err := eb.prepareClosedPublicationDispatch(ctx, evt, publication, recoveringTimeout, &prepared); err != nil {
		return releaseFailure(err)
	}
	if prepared.requiresReceiver() {
		receiver, receiverErr := eb.receiverProjection(ctx, evt.DeliveryContext())
		if receiverErr != nil {
			return releaseFailure(receiverErr)
		}
		prepared.receiver = receiver
	}
	request := prepared.CommitRequest()
	request.recordedReplay = publication.recordedReplay
	return prepared, PublicationCommand{
		Commit:              request,
		Activations:         append([]runtimepipeline.FlowInstanceActivationPlan(nil), routePlan.ActivationPlans...),
		DynamicFlowCreation: publication.dynamicFlowCreation,
		AuthorScope:         authorScope,
		HasAuthorScope:      hasAuthorScope,
		AuthorDescriptor:    descriptor,
		HasAuthorDescriptor: hasDescriptor,
	}, nil
}

func (eb *EventBus) planClosedPublicationRoutes(ctx context.Context, evt events.Event, publication eventBusCommitPublishPlan) (closedPublicationRoutes, error) {
	planner := eb.publicationDeliveryPlanner(publication.prospective, publication.runProposal)
	if publication.instances != nil {
		planner.connectPlanner.lifecycle.index = publication.instances
		planner.routeResolver.resolveRoutedSubscribers = planner.connectPlanner.resolvePubsubSubscribers
		if publication.fanOutMember == nil || publication.fanOutMember.reads == nil {
			return closedPublicationRoutes{}, errors.New("native group planning requires its scoped metadata readers")
		}
		loadAgents := func(ctx context.Context) (map[agentidentity.Identity]ActiveAgentDescriptor, bool, error) {
			return eb.activeAgentDescriptorsWithReader(ctx, publication.fanOutMember.reads)
		}
		planner.recipientPolicy.loadActiveAgentDescriptors = loadAgents
		if planner.connectPlanner.loadAgents != nil {
			planner.connectPlanner.loadAgents = loadAgents
		}
	}
	owners := &publicationTargetOwnerEvidence{event: evt, planner: planner}
	planner.preparedOwners = owners
	planRoutes := func(context.Context, events.Event) (RoutePlan, error) {
		return eb.planSubscribedRoutePlanWithPlanner(withClosedPublicationPlanning(ctx), evt, true, planner)
	}
	if publication.direct {
		switch {
		case !publication.requesterReturn.Empty():
			planRoutes = func(context.Context, events.Event) (RoutePlan, error) {
				var plan RoutePlan
				err := eb.withPublicationInstancePlanning(ctx, evt, planner, func(ctx context.Context, bounded deliveryPlanner) error {
					var err error
					plan, err = eb.routeTable.requesterReturn.bind(ctx, bounded, evt, publication.requesterReturn)
					return err
				})
				return plan.WithDefaultDeliveryContext(events.DeliveryContextFromContext(ctx)), err
			}
		case !publication.recordedReplay.Empty():
			planRoutes = func(context.Context, events.Event) (RoutePlan, error) {
				return eb.recordedReplayPlan(withClosedPublicationPlanning(ctx), evt, publication.recordedReplay)
			}
		default:
			return closedPublicationRoutes{}, errors.New("closed return requires native requester or recorded delivery evidence")
		}
	}

	routePlan, err := planRoutes(ctx, evt)
	if err != nil {
		return closedPublicationRoutes{}, err
	}
	return closedPublicationRoutes{plan: routePlan, owners: owners}, nil
}

func (eb *EventBus) prepareClosedPublicationDispatch(ctx context.Context, evt events.Event, publication eventBusCommitPublishPlan, recoveringTimeout bool, prepared *PreparedPublish) error {
	if publication.fanOutMember == nil || publication.fanOutMember.instances == nil {
		if reason, err := eb.dispatchQueueReason(ctx, evt); err != nil {
			return err
		} else if reason != "" {
			prepared.dispatchQueued = true
			prepared.queueReason = reason
		}
	} else {
		publication.fanOutMember.dispatchGateDeferred = true
	}
	if publication.dynamicFlowCreation != nil && publication.dynamicFlowCreation.DispatchMode == runtimepipeline.DynamicFlowRuntimeCreationDispatchStartupRecovery {
		prepared.dispatchQueued = true
		prepared.queueReason = dispatchQueueStartupCreationRecovery
	}
	if recoveringTimeout || eb.receiverExecution.Kind() == eventreceiver.ExecutionSelectedRecoveryPublication {
		prepared.dispatchQueued = true
		prepared.queueReason = "startup_turn_cancellation_recovery"
	}
	if publication.storeOnly {
		prepared.storeOnly = true
		prepared.dispatchQueued = true
	}
	return nil
}

// CommitFlowInstanceActivation acknowledges the exact constructor transaction
// before attachment can make its executable resources process-visible.
func (eb *EventBus) CommitFlowInstanceActivation(
	ctx context.Context,
	plan runtimepipeline.FlowInstanceActivationPlan,
) (runtimepipeline.CommittedFlowInstanceActivation, error) {
	if eb == nil {
		return runtimepipeline.CommittedFlowInstanceActivation{}, errors.New("event bus is required")
	}
	owner, ok := eb.store.(FlowInstanceActivationCommitOwner)
	if !ok || owner == nil {
		return runtimepipeline.CommittedFlowInstanceActivation{}, errors.New("selected store does not support the closed flow instance activation operation")
	}
	committed, err := owner.CommitFlowInstanceActivation(ctx, FlowInstanceActivationCommand{Plan: plan})
	if err != nil && !committed.Acknowledged {
		return runtimepipeline.CommittedFlowInstanceActivation{}, err
	}
	if validationErr := committed.Validate(); validationErr != nil {
		if !committed.Acknowledged {
			return runtimepipeline.CommittedFlowInstanceActivation{}, errors.Join(err, validationErr)
		}
		return committed, errors.Join(err, validationErr)
	}
	return committed, err
}

func publicationAuthorDescriptor(ctx context.Context, evt events.Event) (runtimeauthoractivity.EventDescriptor, bool, error) {
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle {
		return runtimeauthoractivity.EventDescriptor{}, false, nil
	}
	descriptor, found, err := runtimeauthoractivity.ResolvedEventDescriptorFromContext(ctx, scope, strings.TrimSpace(string(evt.Type())))
	if err != nil {
		return runtimeauthoractivity.EventDescriptor{}, false, err
	}
	return descriptor, found, nil
}

// PreparedPublish is the transaction-local result of canonical route planning.
// Its route plan remains EventBus-owned; callers may persist the exported
// delivery-route manifest but cannot reinterpret or replace the plan.
type PreparedPublish struct {
	completionAwait           *runtimeeffects.CompletionAwaitPublication
	Event                     events.Event
	admitted                  events.AdmittedEvent
	plan                      RoutePlan
	settlement                events.RouteSettlement
	exactDuplicate            bool
	storeOnly                 bool
	targetFailure             bool
	dispatchQueued            bool
	queueReason               string
	direct                    bool
	publicationClaim          *pipelinePublicationClaim
	targetFailureInput        events.Event
	providerRawSettlement     providerRawSettlementAdmission
	receiver                  receiverDispatchProjection
	committedHandoffs         []runtimedelivery.DurableHandoffProof
	durableHandoffReady       bool
	agentHandoff              committedAgentHandoff
	authorScope               runtimeauthoractivity.Scope
	hasAuthorScope            bool
	authorDescriptor          runtimeauthoractivity.EventDescriptor
	hasAuthorDescriptor       bool
	stageFeedback             *runtimepipeline.WorkflowPublicationStageRequest
	acceptedStage             *runtimepipelineobligation.CommittedStageReceipt
	recoveryDeliveryAuthority *runtimedelivery.ExecutionAuthority
}

func (p PreparedPublish) AcceptedPublicationStage() (runtimepipelineobligation.CommittedStageReceipt, bool) {
	if p.acceptedStage == nil {
		return runtimepipelineobligation.CommittedStageReceipt{}, false
	}
	return *p.acceptedStage, true
}

func (p PreparedPublish) withAcceptedPublicationStage(receipt *runtimepipelineobligation.CommittedStageReceipt) (PreparedPublish, error) {
	if p.stageFeedback == nil {
		if receipt != nil {
			return p, errors.New("publication returned unrequested stage feedback")
		}
		return p, nil
	}
	if receipt == nil || receipt.Validate() != nil || receipt.EventID() != p.Event.ID() || receipt.Stage().Instance != p.stageFeedback.Instance || p.stageFeedback.EntityID != "" && receipt.Stage().EntityID != p.stageFeedback.EntityID {
		return p, errors.New("publication omitted or contradicted its exact acceptance stage")
	}
	value := *receipt
	p.acceptedStage = &value
	return p, nil
}

func validateEventAppendOutcome(outcome EventAppendOutcome) error {
	if outcome != EventAppendInserted && outcome != EventAppendExactDuplicate {
		return errors.New("invalid append outcome")
	}
	return nil
}

func (p PreparedPublish) DeliveryRoutes() []events.DeliveryRoute {
	return p.plan.DeliveryRoutes()
}

func (p PreparedPublish) RecipientIDs() []string {
	return p.plan.RecipientIDs()
}

// CommitRequest returns the exact initial event facts owned by the route plan.
// Callers may pass it only to a closed named store operation; they cannot
// reinterpret or replace the private plan used for later dispatch.
func (p PreparedPublish) CommitRequest() CommitPublishRequest {
	authority, _ := p.publicationClaim.bus.DeliveryAuthority()
	if p.recoveryDeliveryAuthority != nil {
		authority = *p.recoveryDeliveryAuthority
	}
	request := CommitPublishRequest{
		ConnectPlans:        append([]runtimepinrouting.ConnectRoutePlan(nil), p.plan.ConnectPlans...),
		Event:               p.admitted,
		RouteSettlement:     p.settlement,
		DeliveryRoutes:      p.plan.DeliveryRoutes(),
		DeliveryAuthority:   authority,
		ReplayScope:         runtimepipelineobligation.ScopeSubscribed,
		PipelineClaim:       p.publicationClaim.Claim(),
		ReplyCreations:      append([]runtimereplycontext.Record(nil), p.plan.ReplyCreations...),
		ReplyContinuations:  append([]runtimepinrouting.ReplyRequestContinuation(nil), p.plan.ReplyContinuations...),
		ReplyReturns:        append([]runtimepinrouting.ReplyReturnContinuation(nil), p.plan.ReplyReturns...),
		ReplyClaims:         append([]runtimereplycontext.ClaimCommand(nil), p.plan.ReplyClaims...),
		JoinAdmissionFences: append([]runtimepipeline.WorkflowJoinAdmissionFence(nil), p.plan.JoinAdmissionFences...),
	}
	if p.completionAwait != nil {
		await := p.completionAwait.Clone()
		request.CompletionAwait = &await
	}
	if failure := p.plan.TargetFailure; !failure.Empty() && !p.providerRawSettlement.authorizes(p.Event, p.targetFailureInput, p.plan) {
		disposition := runtimepipelineobligation.DeadLetter(failure.Code(), targetDeliveryFailureEnvelope(failure))
		request.Disposition = &disposition
		failureEvent := p.targetFailureInput
		if strings.TrimSpace(failureEvent.ID()) == "" {
			failureEvent = p.Event
		}
		_, _, record := targetDeliveryFailureRecord(failureEvent, p.plan, failure, time.Now().UTC())
		request.DeadLetter = &record
	}
	return request
}

// SelectedForkCommitRequest carries the exact semantic evidence resolved by
// selected-fork publication preparation into its named atomic store owner.
func (p PreparedPublish) SelectedForkCommitRequest(lineage runfork.RunForkSelectedContractExecutionLineage) CommitSelectedForkEventRequest {
	return CommitSelectedForkEventRequest{
		Commit:              p.CommitRequest(),
		Lineage:             lineage,
		AuthorScope:         p.authorScope,
		HasAuthorScope:      p.hasAuthorScope,
		AuthorDescriptor:    p.authorDescriptor,
		HasAuthorDescriptor: p.hasAuthorDescriptor,
	}
}

func (eb *EventBus) routeSettlementForPlan(evt, inbound events.Event, plan RoutePlan, class events.EventWriteClass, providerRaw providerRawSettlementAdmission, outputConsumers *runtimepinrouting.OutputConsumerResolver) (events.RouteSettlement, error) {
	routes := plan.DeliveryRoutes()
	if len(routes) > 0 {
		return events.NewDeliverySettlement(class, plan.ConnectEvaluation)
	}
	reason := events.NoDeliveryDeclaredConsumerNoPlan
	switch {
	case providerRaw.authorizes(evt, inbound, plan):
		reason = events.NoDeliveryNoSubscriberByDesign
	case !plan.TargetFailure.Empty():
		reason = events.NoDeliveryResolutionBlocked
	case plan.CanonicalRouteOwnerMatched():
		reason = events.NoDeliveryMatchedNoRecipient
	default:
		if outputConsumers == nil {
			outputConsumers = runtimepinrouting.NewOutputConsumerResolver(eb.semanticSource)
		}
		if outputConsumers.Classify(string(evt.Type()), evt.RoutingSource()).DeliberateNoSubscriber() {
			reason = events.NoDeliveryNoSubscriberByDesign
		}
	}
	return events.NewNoDeliverySettlement(class, reason, plan.ConnectEvaluation)
}

func (p PreparedPublish) CommittedDeliveryHandoffs() ([]runtimedelivery.DurableHandoffProof, error) {
	return append([]runtimedelivery.DurableHandoffProof(nil), p.committedHandoffs...), nil
}

func (p PreparedPublish) WithCommitOutcome(outcome EventAppendOutcome) (PreparedPublish, error) {
	if err := validateEventAppendOutcome(outcome); err != nil {
		return PreparedPublish{}, err
	}
	if err := p.publicationClaim.publicationCommitted(); err != nil {
		return PreparedPublish{}, err
	}
	p.exactDuplicate = outcome == EventAppendExactDuplicate
	return p, nil
}

func (p PreparedPublish) WithCommittedDeliveryHandoffs(handoffs []runtimedelivery.DurableHandoffProof) PreparedPublish {
	p.committedHandoffs = append([]runtimedelivery.DurableHandoffProof(nil), handoffs...)
	return p
}

// AbandonPreparedPublish releases preparation-only process state when the
// named durable operation does not commit or dispatch the prepared event.
func (eb *EventBus) AbandonPreparedPublish(ctx context.Context, prepared PreparedPublish) error {
	dispatchCtx, err := eb.admitPreparedPublish(ctx, prepared)
	if err != nil {
		return err
	}
	return prepared.publicationClaim.Release(dispatchCtx)
}

func (eb *EventBus) admitPreparedPublish(ctx context.Context, prepared PreparedPublish) (context.Context, error) {
	if prepared.publicationClaim == nil {
		return nil, errors.New("prepared publication claim is required")
	}
	if eb == nil || prepared.publicationClaim.bus != eb {
		return nil, errors.New("prepared publication belongs to a different event bus")
	}
	if _, err := eb.admitSourceArtifactFact(ctx); err != nil {
		return nil, fmt.Errorf("admit prepared publication caller: %w", err)
	}
	if prepared.requiresReceiver() {
		if err := prepared.receiver.validate(); err != nil {
			return nil, fmt.Errorf("admit prepared publication receiver: %w", err)
		}
	}
	return eb.admitSourceArtifactFact(ctx)
}

func (prepared PreparedPublish) requiresReceiver() bool {
	return !prepared.exactDuplicate && !prepared.targetFailure && !prepared.dispatchQueued
}

// AdmitSelectedForkPublishInput checks immutable input and schema evidence
// without receiver preflight. Recovery can recognize an exact committed input
// before terminal receivers are considered for any genuinely new publication.
func (eb *EventBus) AdmitSelectedForkPublishInput(ctx context.Context, evt events.Event, input SelectedInputValidation) (context.Context, events.AdmittedEvent, error) {
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	ctx, err := eb.admitSourceArtifactFact(ctx)
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	if evt.AdmissionClass() != events.EventAdmissionSelectedForkReplay {
		return ctx, events.AdmittedEvent{}, fmt.Errorf("selected-fork preparation requires selected_fork_replay event class")
	}
	ctx, err = input.bind(ctx, evt, eb.sourceArtifactFact.BundleHash())
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	if input.Present() && (eb.recipientPlanAdmissionGuard == nil || eb.recipientPlanGuard == nil || eb.recipientPlanMaterializer == nil) {
		return ctx, events.AdmittedEvent{}, fmt.Errorf("selected input requires exact selected execution recipient guards")
	}
	if evt.Type() == "" || !isValidEventTypeName(string(evt.Type())) {
		return ctx, events.AdmittedEvent{}, fmt.Errorf("%w: %s", ErrInvalidEventType, strings.TrimSpace(string(evt.Type())))
	}
	if eb.payloadAdmitter != nil {
		evt, err = eb.admitEventPayload(ctx, evt)
		if err != nil {
			return ctx, events.AdmittedEvent{}, fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(evt.Type())), err)
		}
	}
	admitted, err := events.AdmitForPersistence(evt, events.AdmissionOptions{
		Now:                           time.Now(),
		RequirePersistentUUIDIdentity: true,
	})
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	return ctx, admitted, nil
}

// PrepareSelectedForkPublish performs canonical admission and route planning
// without persistence. Its sole consumer is the selected-fork named store
// operation, which must commit lineage and initial delivery facts before the
// returned plan may be dispatched.
func (eb *EventBus) PrepareSelectedForkPublish(ctx context.Context, evt events.Event, input SelectedInputValidation) (PreparedPublish, error) {
	ctx, admitted, err := eb.AdmitSelectedForkPublishInput(ctx, evt, input)
	if err != nil {
		return PreparedPublish{}, err
	}
	evt = admitted.Event()
	deliveryContext := evt.DeliveryContext()
	if selected, ok := selectedForkRecipientPlanFromContext(ctx, evt); ok && selected.returnReply != nil {
		id := selected.returnReply.ID
		if events.DeliveryContextFromContext(ctx).ReplyContextID() != id || (deliveryContext.ReplyContextID() != "" && deliveryContext.ReplyContextID() != id) {
			return PreparedPublish{}, errors.New("selected return preparation has contradictory reply carriers")
		}
		deliveryContext.Reply = &events.ReplyContextRef{ID: id}
	}
	preparedCtx := events.WithDeliveryContext(ctx, deliveryContext)
	if runID := strings.TrimSpace(evt.RunID()); runID != "" {
		preparedCtx = runtimecorrelation.WithRunID(preparedCtx, runID)
	}
	preparedCtx, err = eb.withAuthorActivityEventDescriptor(preparedCtx, evt)
	if err != nil {
		return PreparedPublish{}, err
	}
	authorDescriptor, hasAuthorDescriptor, err := publicationAuthorDescriptor(preparedCtx, evt)
	if err != nil {
		return PreparedPublish{}, err
	}
	authorScope, hasAuthorScope := runtimeauthoractivity.ScopeFromContext(preparedCtx)
	publicationClaim, err := eb.claimPipelinePublication(runtimepipelineobligation.WithPublicationRun(preparedCtx, evt.RunID()), evt.ID())
	if err != nil {
		return PreparedPublish{}, err
	}
	plan, err := eb.planSubscribedPublish(preparedCtx, evt)
	if err != nil {
		return PreparedPublish{}, errors.Join(err, publicationClaim.Release(preparedCtx))
	}
	targetFailureInput := evt
	resolved, changed, err := resolveRoutePlanEventProjection(evt, plan)
	if err != nil {
		return PreparedPublish{}, errors.Join(err, publicationClaim.Release(preparedCtx))
	}
	if changed {
		admitted, err = events.AdmitForPersistence(resolved, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
		if err != nil {
			return PreparedPublish{}, errors.Join(fmt.Errorf("admit selected-fork event route facts: %w", err), publicationClaim.Release(preparedCtx))
		}
		evt = admitted.Event()
	}
	if err := validateRoutePlanEventProjection(evt, plan); err != nil {
		return PreparedPublish{}, errors.Join(err, publicationClaim.Release(preparedCtx))
	}
	prepared := PreparedPublish{
		Event: evt, admitted: admitted, plan: plan,
		publicationClaim:   publicationClaim,
		targetFailureInput: targetFailureInput,
		authorScope:        authorScope, hasAuthorScope: hasAuthorScope,
		authorDescriptor: authorDescriptor, hasAuthorDescriptor: hasAuthorDescriptor,
	}
	prepared.settlement, err = eb.routeSettlementForPlan(evt, evt, plan, events.EventWriteSelectedForkPublication, providerRawSettlementAdmission{}, nil)
	if err != nil {
		return PreparedPublish{}, errors.Join(err, publicationClaim.Release(preparedCtx))
	}
	if !plan.TargetFailure.Empty() {
		prepared.targetFailure = true
		return prepared, nil
	}
	if reason, err := eb.dispatchQueueReason(preparedCtx, evt); err != nil {
		return PreparedPublish{}, errors.Join(err, publicationClaim.Release(preparedCtx))
	} else if reason != "" {
		prepared.dispatchQueued = true
		prepared.queueReason = reason
	}
	if prepared.requiresReceiver() {
		receiver, receiverErr := eb.receiverProjection(preparedCtx, evt.DeliveryContext())
		if receiverErr != nil {
			return PreparedPublish{}, errors.Join(receiverErr, publicationClaim.Release(preparedCtx))
		}
		prepared.receiver = receiver
	}
	return prepared, nil
}

func (eb *EventBus) admitPublishEvent(ctx context.Context, evt events.Event) (context.Context, events.AdmittedEvent, error) {
	if err := events.ValidateGenericPublishEvent(evt); err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	return eb.admitPublicationEventFacts(ctx, evt)
}

func (eb *EventBus) admitEnginePublishEvent(ctx context.Context, evt events.Event) (context.Context, events.AdmittedEvent, error) {
	if evt.AdmissionClass() != events.EventAdmissionInheritedFanOut {
		return eb.admitPublishEvent(ctx, evt)
	}
	return eb.admitPublicationEventFacts(ctx, evt)
}

func (eb *EventBus) admitPublicationEventFacts(ctx context.Context, evt events.Event) (context.Context, events.AdmittedEvent, error) {
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	var err error
	ctx, err = eb.admitSourceArtifactFact(ctx)
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	if evt.Type() == "" {
		return ctx, events.AdmittedEvent{}, errors.New("event type is required")
	}
	if !isValidEventTypeName(string(evt.Type())) {
		return ctx, events.AdmittedEvent{}, fmt.Errorf("%w: %s", ErrInvalidEventType, strings.TrimSpace(string(evt.Type())))
	}
	if eb.payloadAdmitter != nil {
		evt, err = eb.admitEventPayload(ctx, evt)
		if err != nil {
			return ctx, events.AdmittedEvent{}, fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(evt.Type())), err)
		}
	}
	admitted, err := events.AdmitForPersistence(evt, events.AdmissionOptions{Now: time.Now(), RequirePersistentUUIDIdentity: true})
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	ictx := admittedEventContext(ctx, admitted)
	evt = admitted.Event()
	ictx, err = eb.withAuthorActivityEventDescriptor(ictx, evt)
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	return ictx, admitted, nil
}

func reuseDurableSubscribedEventRouteFacts(admitted events.AdmittedEvent, durable PreparedPublishEvent) (events.AdmittedEvent, events.Event, error) {
	evt := admitted.Event()
	durableEvent := durable.Event.Event()
	if evt.ID() == "" || durableEvent.ID() != evt.ID() {
		return admitted, evt, errors.New("durable event route facts do not match the admitted event identity")
	}
	durableTargets := eventDeliveryTargetRoutes(durableEvent)
	existingTargets := eventDeliveryTargetRoutes(evt)
	if len(existingTargets) > 0 && len(durableTargets) == 0 && durable.Settlement.NoDelivery() && durable.Settlement.Reason() == events.NoDeliveryResolutionBlocked && blockedConnectTargetsMatch(durable.Settlement.Ledger(), existingTargets) {
		resolved, _, err := ResolvePreparedPublishEventTargetProjection(evt, durable.DeliveryRoutes)
		if err != nil {
			return admitted, evt, err
		}
		replayed, err := events.AdmitForPersistence(resolved, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
		return replayed, replayed.Event(), err
	}
	if !publicationTargetProjectionAcceptsSelector(evt, durable.DeliveryRoutes, durableTargets) {
		return admitted, evt, errors.New("durable event route facts conflict with the admitted event target")
	}
	if len(durableTargets) == 0 || sameRouteIdentities(existingTargets, durableTargets) {
		return admitted, evt, nil
	}
	envelope := evt.NormalizedEnvelope()
	if len(durableEvent.TargetRoutes()) == 0 && len(durableTargets) == 1 {
		envelope = events.EnvelopeForTargetRoute(envelope, durableTargets[0])
	} else {
		envelope = events.EnvelopeForTargetSet(envelope, durableTargets)
	}
	resolved, err := events.ResolveEnvelope(evt, envelope)
	if err != nil {
		return admitted, evt, fmt.Errorf("reuse durable event route facts: %w", err)
	}
	resolvedAdmission, err := events.AdmitForPersistence(resolved, events.AdmissionOptions{RequirePersistentUUIDIdentity: true})
	if err != nil {
		return admitted, evt, fmt.Errorf("admit durable event route facts: %w", err)
	}
	return resolvedAdmission, resolvedAdmission.Event(), nil
}

func validateRoutePlanEventProjection(evt events.Event, plan RoutePlan) error {
	resolved, _, err := resolveRoutePlanEventProjection(evt, plan)
	if err != nil {
		return err
	}
	if !sameEventTargetProjection(evt, resolved) {
		return errors.New("delivery route projection changed after event admission")
	}
	return nil
}

func resolveRoutePlanEventProjection(evt events.Event, plan RoutePlan) (events.Event, bool, error) {
	plan = plan.Normalized()
	routes := plan.DeliveryRoutes()
	projection := preparedEventTargetProjectionForRoutes(routes)
	targets := projection.targets
	if projection.kind == preparedEventTargetProjectionSingular {
		targets = []events.RouteIdentity{projection.target}
	}
	if projection.kind != preparedEventTargetProjectionNone && !publicationTargetProjectionAcceptsSelector(evt, routes, targets) {
		return evt, false, fmt.Errorf("delivery route projection conflicts with the admitted event target: admitted=%#v planned=%#v", eventDeliveryTargetRoutes(evt), targets)
	}
	resolved, changed, err := ResolvePreparedPublishEventTargetProjection(evt, routes)
	if err != nil {
		return evt, false, fmt.Errorf("resolve delivery route projection: %w", err)
	}
	return resolved, changed, nil
}

// A public selector constrains the constructed flow; its consumers retain their
// own actor targets. Durable replay proves that relation from captured receipts.
func publicationTargetProjectionAcceptsSelector(evt events.Event, routes []events.DeliveryRoute, targets []events.RouteIdentity) bool {
	existing := eventDeliveryTargetRoutes(evt)
	if len(existing) == 0 || sameRouteIdentities(existing, targets) || routeIdentitiesCanBeExactlyCompleted(existing, targets) {
		return true
	}
	selector := explicitRootPublicationTarget(evt)
	if selector.FlowInstance == "" || selector.EntityID == "" || len(routes) == 0 {
		return false
	}
	for _, route := range routes {
		if routeIdentitiesCanBeExactlyCompleted([]events.RouteIdentity{selector}, []events.RouteIdentity{route.Target.Route()}) {
			continue
		}
		if !agentConstructionAcceptsPublicationSelector(evt, selector, route) {
			return false
		}
	}
	return true
}

func agentConstructionAcceptsPublicationSelector(evt events.Event, selector events.RouteIdentity, route events.DeliveryRoute) bool {
	if !route.Recipient.IsAgent() || route.Initialization.Empty() ||
		route.Initialization.ValidateEvent(evt) != nil || route.Initialization.ValidateRoute(route) != nil {
		return false
	}
	if route.ConnectClaim.Empty() && route.AgentIdentity.Route.Presence != agentidentity.RouteRoot {
		return false
	}
	return publicSelectorMatchesConstruction(selector, route.Initialization.ConstructionTarget().Route())
}

func publicSelectorMatchesConstruction(selector, construction events.RouteIdentity) bool {
	return selector.FlowInstance != "" && selector.EntityID != "" &&
		routeIdentitiesCanBeExactlyCompleted([]events.RouteIdentity{selector}, []events.RouteIdentity{construction})
}

func sameEventTargetProjection(left, right events.Event) bool {
	leftEnvelope := left.NormalizedEnvelope()
	rightEnvelope := right.NormalizedEnvelope()
	return events.SameRouteIdentity(leftEnvelope.Target, rightEnvelope.Target) &&
		sameRouteIdentities(leftEnvelope.TargetSet, rightEnvelope.TargetSet)
}

func sameEventTargetFacts(left, right events.Event) bool {
	return sameRouteIdentities(eventDeliveryTargetRoutes(left), eventDeliveryTargetRoutes(right))
}

func sameRouteIdentities(left, right []events.RouteIdentity) bool {
	left = uniqueRouteIdentities(left)
	right = uniqueRouteIdentities(right)
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index].Normalized() != right[index].Normalized() {
			return false
		}
	}
	return true
}

func routeIdentitiesCanBeExactlyCompleted(existing, canonical []events.RouteIdentity) bool {
	existing = uniqueRouteIdentities(existing)
	canonical = uniqueRouteIdentities(canonical)
	if len(existing) == 0 || len(existing) > len(canonical) {
		return false
	}
	canonicalRoutes := make(map[events.RouteIdentity]struct{}, len(canonical))
	for _, route := range canonical {
		route = route.Normalized()
		if route.EntityID == "" || route.FlowID == "" || route.FlowInstance == "" {
			return false
		}
		canonicalRoutes[route] = struct{}{}
	}
	matchedCanonical := make(map[events.RouteIdentity]struct{}, len(existing))
	for _, route := range existing {
		route = route.Normalized()
		if _, exact := canonicalRoutes[route]; exact {
			matchedCanonical[route] = struct{}{}
			continue
		}
		if route.Empty() {
			return false
		}
		matches := make([]events.RouteIdentity, 0, 1)
		for candidate := range canonicalRoutes {
			if route.FlowID != "" && route.FlowID != candidate.FlowID {
				continue
			}
			if route.FlowInstance != "" && route.FlowInstance != candidate.FlowInstance {
				continue
			}
			if route.EntityID != "" && route.EntityID != candidate.EntityID {
				continue
			}
			matches = append(matches, candidate)
		}
		if len(matches) != 1 {
			return false
		}
		if _, duplicate := matchedCanonical[matches[0]]; duplicate {
			return false
		}
		matchedCanonical[matches[0]] = struct{}{}
	}
	return true
}

// CommitDynamicFlowRuntimeCreationOccurrence commits the creation occurrence
// and its readiness completion through one closed selected-store operation.
// No transaction callback or ambient SQL authority crosses this boundary.
func (eb *EventBus) CommitDynamicFlowRuntimeCreationOccurrence(
	ctx context.Context,
	req runtimepipeline.DynamicFlowRuntimeCreationOccurrenceRequest,
) error {
	if err := req.Validate(); err != nil {
		return err
	}
	ctx, lease, err := eb.beginRuntimeWork(ctx)
	if err != nil {
		return err
	}
	if lease != nil {
		defer func() { _ = lease.Done() }()
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return err
	}
	request := req
	prepared, ready, err := eb.commitPublish(ctx, eventBusCommitPublishPlan{
		bus:                 eb,
		event:               req.Event,
		dynamicFlowCreation: &request,
	})
	if !ready {
		return err
	}
	handoffCtx := publicationHandoffContext(ctx, err)
	if prepared.exactDuplicate {
		return errors.Join(err, eb.DispatchPreparedPublish(handoffCtx, prepared))
	}
	return errors.Join(err, eb.DispatchPreparedPublishAsync(handoffCtx, prepared))
}

// DispatchPreparedPublish consumes only a plan finalized by a closed named
// selected-store operation. It never invokes route planning again.
func (eb *EventBus) DispatchPreparedPublish(ctx context.Context, prepared PreparedPublish) (err error) {
	dispatchCtx, err := eb.admitPreparedPublish(ctx, prepared)
	if err != nil {
		return err
	}
	return eb.dispatchPreparedPublish(dispatchCtx, prepared)
}

// DispatchPreparedPublishAndWait dispatches one committed publish and joins
// the complete local-delivery tree produced by its handlers. It is intended
// for bounded runtimes that must finish their accepted story before retiring.
func (eb *EventBus) DispatchPreparedPublishAndWait(ctx context.Context, prepared PreparedPublish) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dispatchCtx, err := eb.admitPreparedPublish(ctx, prepared)
	if err != nil {
		return err
	}
	group := newLocalDeliveryCompletionGroup()
	waitCtx := ctx
	prepared.receiver = prepared.receiver.withCompletion(group)
	return eb.dispatchPreparedPublishWithCompletion(dispatchCtx, prepared, func() error {
		group.releaseDispatch()
		return group.wait(waitCtx)
	})
}

func (eb *EventBus) dispatchPreparedPublish(ctx context.Context, prepared PreparedPublish) error {
	return eb.dispatchPreparedPublishWithCompletion(ctx, prepared, nil)
}

func (eb *EventBus) dispatchPreparedPublishWithCompletion(ctx context.Context, prepared PreparedPublish, completion func() error) (err error) {
	dispatchCtx, err := eb.admitPreparedPublish(ctx, prepared)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, prepared.publicationClaim.Release(dispatchCtx))
	}()
	if strings.TrimSpace(prepared.Event.ID()) == "" {
		return errors.New("prepared event is required")
	}
	dispatchErr := eb.dispatchPreparedPublishBody(dispatchCtx, prepared)
	if completion == nil {
		return dispatchErr
	}
	return errors.Join(dispatchErr, completion())
}

func (eb *EventBus) dispatchPreparedPublishBody(ctx context.Context, prepared PreparedPublish) error {
	if prepared.storeOnly {
		return worklifetime.ErrAdmissionFenced
	}
	if prepared.exactDuplicate {
		return nil
	}
	if prepared.agentHandoff == transferredAgentHandoff {
		authority, err := eb.DeliveryAuthority()
		if err != nil {
			return err
		}
		if err := eb.validateAgentTransitionCoverage(prepared, prepared.committedHandoffs, authority); err != nil {
			return err
		}
	}
	handoffs, err := prepared.CommittedDeliveryHandoffs()
	if err != nil {
		return fmt.Errorf("read committed delivery handoffs: %w", err)
	}
	if err := eb.AcceptCommittedDeliveryHandoffs(handoffs); err != nil {
		return err
	}
	if prepared.agentHandoff == transferredAgentHandoff {
		return eb.completeCommittedAgentHandoff(ctx, prepared.Event, prepared.publicationClaim)
	}
	if prepared.targetFailure {
		eb.logPublished(ctx, prepared.Event, 0)
		return nil
	}
	if prepared.dispatchQueued {
		eb.logDispatchQueued(ctx, prepared.queueReason, prepared.Event, len(prepared.RecipientIDs()), prepared.direct, true)
		eb.logPublished(ctx, prepared.Event, 0)
		return nil
	}
	return eb.completeCommittedPublishDispatch(ctx, prepared.Event, prepared.plan, prepared.publicationClaim, prepared.receiver)
}

// AcceptCommittedDeliveryHandoffs transfers exact selected-store commit
// results into the process-local generation owner before dispatch.
func (eb *EventBus) AcceptCommittedDeliveryHandoffs(handoffs []runtimedelivery.DurableHandoffProof) error {
	if len(handoffs) == 0 {
		return nil
	}
	owner := eb.DeliveryContinuationOwner()
	if owner == nil {
		return errors.New("committed executable deliveries require an exact continuation owner")
	}
	if err := owner.AcceptCommitted(handoffs); err != nil {
		return fmt.Errorf("transfer committed executable deliveries: %w", err)
	}
	return nil
}

func (eb *EventBus) DispatchPreparedPublishAsync(ctx context.Context, prepared PreparedPublish) error {
	if ctx == nil {
		ctx = context.Background()
	}
	dispatchCtx, err := eb.admitPreparedPublish(ctx, prepared)
	if err != nil {
		return err
	}
	releaseOnFailure := func(err error) error {
		return errors.Join(err, prepared.publicationClaim.Release(dispatchCtx))
	}
	if !prepared.requiresReceiver() {
		return eb.dispatchPreparedPublish(dispatchCtx, prepared)
	}
	if eb == nil || eb.workOwner == nil {
		return releaseOnFailure(errors.New("asynchronous event dispatch requires a runtime work occurrence"))
	}
	if strings.TrimSpace(prepared.Event.ID()) == "" {
		return releaseOnFailure(errors.New("prepared event is required"))
	}
	owner := prepared.receiver.occurrence
	lease, err := owner.Begin(context.Background())
	if err != nil {
		return releaseOnFailure(fmt.Errorf("admit asynchronous event dispatch: %w", err))
	}
	acceptedCtx := bindWorkContext(dispatchCtx, lease, owner, eb.carryMutationContext)
	dispatchCtx, closeDispatchContext, err := acceptedWorkExecutionContext(acceptedCtx, eb.carryMutationContext)
	if err != nil {
		_ = lease.Done()
		return releaseOnFailure(err)
	}
	dispatchCtx, err = eb.admitSourceArtifactFact(dispatchCtx)
	if err != nil {
		closeDispatchContext()
		_ = lease.Done()
		return releaseOnFailure(err)
	}
	if eb.canTransferPreparedNodeDeliveries(prepared) {
		receiverCtx, closeReceiver, err := eb.beginReceiverDispatch(dispatchCtx, prepared.receiver, prepared.Event)
		if err != nil {
			closeDispatchContext()
			_ = lease.Done()
			return releaseOnFailure(err)
		}
		dispatchCtx = receiverCtx.Context
		// Finish the fenced handoff before returning durable acceptance. Moving
		// this settlement to another goroutine would retain the same unbounded
		// post-ACK publication-session backlog; node execution is still asynchronous.
		handoff, handoffErr := eb.transferPreparedNodeDeliveries(dispatchCtx, prepared)
		if handoff.DeliveryHandoffCommitted() {
			handoffErr = errors.Join(handoffErr, eb.DeliveryContinuationOwner().DispatchPublished(prepared.Event, prepared.plan.DeliveryRoutes()))
		}
		go func() {
			defer closeDispatchContext()
			defer func() { _ = lease.Done() }()
			defer eb.notifyTestPostCommitDispatchCompleted(dispatchCtx, prepared.Event)
			defer func() {
				if err := closeReceiver(); err != nil {
					eb.reportLocalDispatchFailure("publication_diagnostic_cleanup_failed", prepared.Event, err)
				}
			}()
			eb.notifyTestPostCommitDispatchStarted(dispatchCtx, prepared.Event)
			// Publication evidence retains the admitted occurrence, not its SQL claim.
			eb.logPublished(dispatchCtx, prepared.Event, 0)
		}()
		return handoffErr
	}
	go func() {
		defer closeDispatchContext()
		defer func() { _ = lease.Done() }()
		if err := eb.dispatchPreparedPublish(dispatchCtx, prepared); err != nil {
			eb.reportLocalDispatchFailure("async_dispatch_failed", prepared.Event, err)
		}
	}()
	return nil
}

func (eb *EventBus) canTransferPreparedNodeDeliveries(prepared PreparedPublish) bool {
	if !prepared.durableHandoffReady || !prepared.requiresReceiver() || prepared.direct ||
		prepared.receiver.completion != nil || prepared.receiver.channelExecution != nil {
		return false
	}
	authority, err := eb.DeliveryAuthority()
	return err == nil && authority.Kind() == runtimedelivery.ExecutionAuthorityNormalRuntime &&
		eb.canTransferNodeDeliveries(prepared.Event, prepared.plan, prepared.committedHandoffs)
}

func (eb *EventBus) transferPreparedNodeDeliveries(ctx context.Context, prepared PreparedPublish) (outcome runtimepipelineobligation.SettlementOutcome, err error) {
	defer func() { err = errors.Join(err, prepared.publicationClaim.Release(context.WithoutCancel(ctx))) }()
	if !eb.canTransferPreparedNodeDeliveries(prepared) {
		return outcome, errors.New("committed publication is not eligible for node continuation handoff")
	}
	if err := eb.AcceptCommittedDeliveryHandoffs(prepared.committedHandoffs); err != nil {
		return outcome, err
	}
	// Pipeline acknowledgement enables exact durable deliveries atomically. A
	// pending node retains its continuation, not a publication SQL session.
	return prepared.publicationClaim.Settle(ctx, runtimepipelineobligation.Acknowledged("pipeline_persisted"))
}

func (eb *EventBus) reportLocalDispatchFailure(action string, evt events.Event, err error) {
	if err == nil {
		return
	}
	diaglog.ProcessLog(diaglog.LevelError, "eventbus", "local committed event dispatch failed",
		"action", strings.TrimSpace(action),
		"event_id", strings.TrimSpace(evt.ID()),
		"event_type", strings.TrimSpace(string(evt.Type())),
		"error", err.Error(),
	)
}

func (eb *EventBus) completeCommittedPublishDispatch(ctx context.Context, evt events.Event, inboundPlan RoutePlan, publicationClaim *pipelinePublicationClaim, projection receiverDispatchProjection) (err error) {
	receiverCtx, closeReceiver, err := eb.beginReceiverDispatch(ctx, projection, evt)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeReceiver()) }()
	ctx = receiverCtx.Context
	workCtx := receiverCtx.Context
	eb.notifyTestPostCommitDispatchStarted(workCtx, evt)
	defer eb.notifyTestPostCommitDispatchCompleted(workCtx, evt)

	inboundPlan = inboundPlan.Normalized()
	workCtx, _, closeDispatch, err := eb.beginDeliveryDispatch(workCtx, evt, inboundPlan.DeliveryRoutes())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeDispatch()) }()

	interception, err := eb.runInterceptorsForDeliveryRoutes(workCtx, evt, inboundPlan.DeliveryRoutes())
	drainDeferred := func() error {
		var drainErr error
		for _, d := range interception.Deferred {
			drainErr = errors.Join(drainErr, eb.publishDeferred(workCtx, d))
		}
		interception.Deferred = nil
		return drainErr
	}
	defer func() { err = errors.Join(err, drainDeferred()) }()
	purpose := pipelinePublishPurpose(evt)
	decision := classifyPipelineDispatch(interception.Outcome, err, false, purpose, pipelineDispatchPublishInterceptors)
	if decision.action != pipelineDispatchContinue {
		if evt.IsRunlessPlatformPublication() && interception.EventPassthrough {
			var internal []RoutePlanLiveRecipient
			for _, recipient := range inboundPlan.LiveRecipients {
				if recipient.isInternal() {
					internal = append(internal, recipient)
				}
			}
			if len(internal) != 0 {
				_, dispatchErr := eb.dispatchLiveRecipientsWithRoutes(workCtx, evt, internal, nil)
				err = errors.Join(err, dispatchErr)
			}
		}
		return errors.Join(err, eb.applyCommittedPublishDecision(ctx, publicationClaim, decision))
	}
	postCommitErr := err
	defer func() { err = errors.Join(postCommitErr, err) }()

	if interception.EventPassthrough {
		if err := eb.dispatchCommittedPassthrough(ctx, workCtx, evt, inboundPlan, publicationClaim, interception.NodePassthrough, purpose); err != nil {
			return err
		}
	}
	eb.logPublished(ctx, evt, 0)

	deferredErr := drainDeferred()
	decision = classifyPipelineDispatch(runtimepipelineobligation.Continue(), deferredErr, false, purpose, pipelineDispatchPublishDeferred)
	if decision.action != pipelineDispatchContinue {
		return errors.Join(deferredErr, eb.applyCommittedPublishDecision(ctx, publicationClaim, decision))
	}
	decision = classifyPipelineDispatch(runtimepipelineobligation.Continue(), nil, false, purpose, pipelineDispatchPublishFinal)
	return eb.applyCommittedPublishDecision(ctx, publicationClaim, decision)
}

func (eb *EventBus) dispatchCommittedPassthrough(ctx, workCtx context.Context, evt events.Event, inboundPlan RoutePlan, publicationClaim *pipelinePublicationClaim, nodePassthrough bool, purpose runtimepipelineobligation.Purpose) error {
	liveRecipients := inboundPlan.LiveRecipients
	deliveryRoutes := inboundPlan.liveDispatchDeliveryRoutes()
	if !nodePassthrough {
		liveRecipients = nonCollidingAgentRecipientsAfterNodeConsume(liveRecipients, deliveryRoutes)
		if evt.IsRunlessPlatformPublication() {
			for _, recipient := range inboundPlan.LiveRecipients {
				if recipient.isInternal() {
					liveRecipients = append(liveRecipients, recipient)
				}
			}
			liveRecipients = normalizeRoutePlanLiveRecipients(liveRecipients)
		}
		deliveryRoutes = agentDeliveryRoutesForLiveRecipients(deliveryRoutes, liveRecipients)
	}
	recipients := routePlanLiveRecipientIDs(liveRecipients)
	if len(recipients) > 0 {
		dispatch, dispatchErr := eb.dispatchLiveRecipientsWithRoutes(workCtx, evt, liveRecipients, deliveryRoutes)
		if dispatchErr == nil && !dispatch.complete() {
			dispatchErr = eb.logAuthoritativeDeliveryIncomplete(workCtx, evt, dispatch.expected, dispatch.delivered, dispatch.missing, dispatch.timedOut, dispatch.cause)
		}
		decision := classifyPipelineDispatch(runtimepipelineobligation.Continue(), dispatchErr, false, purpose, pipelineDispatchPublishRoutes)
		if decision.action != pipelineDispatchContinue {
			return errors.Join(dispatchErr, eb.applyCommittedPublishDecision(ctx, publicationClaim, decision))
		}
		if len(dispatch.delivered) > 0 {
			delivered := deliveryTargetKeySubscriberIDs(dispatch.delivered)
			eb.logQueuedDeliveries(ctx, evt, delivered, "matched_agent_subscription", inboundPlan.ExtraDetail)
			eb.logDelivery(ctx, evt, delivered, inboundPlan.ExtraDetail)
		}
	}
	if inboundPlan.BlockedByCycle && inboundPlan.CycleEscalation != nil {
		deferredErr := eb.publishDeferred(workCtx, *inboundPlan.CycleEscalation)
		decision := classifyPipelineDispatch(runtimepipelineobligation.Continue(), deferredErr, false, purpose, pipelineDispatchPublishDeferred)
		if decision.action != pipelineDispatchContinue {
			return errors.Join(deferredErr, eb.applyCommittedPublishDecision(ctx, publicationClaim, decision))
		}
	}
	if strings.TrimSpace(inboundPlan.ContradictionReason) != "" {
		_ = eb.emitContradiction(workCtx, evt, inboundPlan.ContradictionReason)
	}
	return nil
}

func (eb *EventBus) applyCommittedPublishDecision(ctx context.Context, claim *pipelinePublicationClaim, decision pipelineDispatchDecision) error {
	switch decision.action {
	case pipelineDispatchPending, pipelineDispatchRetryRelease:
		return nil
	case pipelineDispatchSettle:
		return eb.settleCommittedPublish(ctx, claim, decision.disposition)
	case pipelineDispatchMarkDecisionProcessed:
		return eb.settleCommittedDecisionPublish(ctx, claim)
	default:
		return fmt.Errorf("committed publication cannot finish with dispatch action %d", decision.action)
	}
}

func (eb *EventBus) settleCommittedDecisionPublish(ctx context.Context, claim *pipelinePublicationClaim) error {
	if claim == nil {
		return errors.New("committed decision publication requires its claim")
	}
	mark, markErr := claim.MarkDecisionProcessedOutcome(ctx)
	if !mark.Committed() {
		return markErr
	}
	return errors.Join(markErr, eb.settleCommittedPublish(ctx, claim, runtimepipelineobligation.Acknowledged("decision_route_settled")))
}

func (eb *EventBus) settleCommittedPublish(ctx context.Context, claim *pipelinePublicationClaim, disposition runtimepipelineobligation.Disposition) error {
	if claim == nil {
		if eb != nil && eb.pipelineObligations != nil {
			return errors.New("committed pipeline dispatch requires its publication claim")
		}
		return nil
	}
	_, err := claim.Settle(ctx, disposition)
	return err
}

type deliveryRouteInterception struct {
	EventPassthrough bool
	NodePassthrough  bool
	Deferred         []events.Event
	Outcome          runtimepipelineobligation.ExecutionOutcome
}

func (eb *EventBus) runInterceptorsForDeliveryRoutes(ctx context.Context, evt events.Event, deliveryRoutes []events.DeliveryRoute) (deliveryRouteInterception, error) {
	if scope, ok := deliveryDispatchFromContext(ctx, evt); ok && len(deliveryRoutes) > 0 {
		acquired := false
		for _, route := range deliveryRoutes {
			if route.Recipient.Empty() {
				continue
			}
			e, err := scope.entry(evt, route)
			if err != nil {
				return deliveryRouteInterception{}, err
			}
			if _, owns := e.acquisition.Acquired(); owns {
				acquired = true
			}
		}
		if !acquired {
			return deliveryRouteInterception{EventPassthrough: true, NodePassthrough: true, Outcome: runtimepipelineobligation.Continue()}, nil
		}
	}
	interceptors := eb.interceptorsSnapshot()
	nodeRoutes := nodeDeliveryRoutes(deliveryRoutes)
	if len(nodeRoutes) == 0 {
		passthrough, deferred, outcome, err := eb.runInterceptorSet(ctx, evt, interceptors)
		return deliveryRouteInterception{
			EventPassthrough: passthrough,
			NodePassthrough:  passthrough,
			Deferred:         deferred,
			Outcome:          outcome,
		}, err
	}
	eventInterceptors, routeInterceptors := splitDeliveryRouteInterceptors(interceptors)
	passthrough, deferred, outcome, err := eb.runInterceptorSet(ctx, evt, eventInterceptors)
	if err != nil && !outcome.Committed && outcome.ContinueDispatch() {
		return deliveryRouteInterception{EventPassthrough: passthrough, NodePassthrough: passthrough, Deferred: deferred, Outcome: outcome}, err
	}
	if !outcome.ContinueDispatch() {
		return deliveryRouteInterception{
			EventPassthrough: passthrough,
			NodePassthrough:  passthrough,
			Deferred:         deferred,
			Outcome:          outcome,
		}, err
	}
	routePassthrough, routeDeferred, routeOutcome, routeErr := eb.runNodeDeliveryRouteInterceptors(ctx, evt, nodeRoutes, routeInterceptors)
	routeOutcome = routeOutcome.RetainStageReceipts(outcome)
	if routeErr != nil && !routeOutcome.Committed {
		return deliveryRouteInterception{EventPassthrough: passthrough, NodePassthrough: routePassthrough, Deferred: append(deferred, routeDeferred...), Outcome: routeOutcome}, errors.Join(err, routeErr)
	}
	if len(routeDeferred) > 0 {
		deferred = append(deferred, routeDeferred...)
	}
	if routeOutcome.ContinueDispatch() {
		routeOutcome.Committed = routeOutcome.Committed || outcome.Committed
	}
	return deliveryRouteInterception{
		EventPassthrough: passthrough,
		NodePassthrough:  routePassthrough,
		Deferred:         deferred,
		Outcome:          routeOutcome,
	}, errors.Join(err, routeErr)
}

func nodeDeliveryRoutes(deliveryRoutes []events.DeliveryRoute) []events.DeliveryRoute {
	routes := make([]events.DeliveryRoute, 0)
	for _, route := range events.NormalizeDeliveryRoutes(deliveryRoutes) {
		if !route.Recipient.IsNode() {
			continue
		}
		routes = append(routes, route)
	}
	return routes
}

func agentDeliveryRoutes(deliveryRoutes []events.DeliveryRoute) []events.DeliveryRoute {
	routes := make([]events.DeliveryRoute, 0)
	for _, route := range events.NormalizeDeliveryRoutes(deliveryRoutes) {
		if route.Recipient.IsAgent() {
			routes = append(routes, route)
		}
	}
	return routes
}

func nonCollidingAgentDeliveryRoutesAfterNodeConsume(deliveryRoutes []events.DeliveryRoute) []events.DeliveryRoute {
	consumedNodeIDs := make(map[string]struct{})
	for _, route := range events.NormalizeDeliveryRoutes(deliveryRoutes) {
		if route.Recipient.IsNode() {
			consumedNodeIDs[route.Recipient.LocalID()] = struct{}{}
		}
	}
	routes := make([]events.DeliveryRoute, 0)
	for _, route := range agentDeliveryRoutes(deliveryRoutes) {
		if _, collision := consumedNodeIDs[route.Recipient.LocalID()]; collision {
			continue
		}
		routes = append(routes, route)
	}
	return events.NormalizeDeliveryRoutes(routes)
}

func nonCollidingAgentRecipientsAfterNodeConsume(recipients []RoutePlanLiveRecipient, routes []events.DeliveryRoute) []RoutePlanLiveRecipient {
	consumedNodeIDs := make(map[string]struct{})
	exact := make(map[agentidentity.Identity]struct{})
	for _, route := range events.NormalizeDeliveryRoutes(routes) {
		if route.Recipient.IsNode() {
			consumedNodeIDs[route.Recipient.LocalID()] = struct{}{}
		} else if route.Recipient.IsAgent() {
			exact[route.AgentIdentity] = struct{}{}
		}
	}
	out := make([]RoutePlanLiveRecipient, 0, len(recipients))
	for _, recipient := range normalizeRoutePlanLiveRecipients(recipients) {
		if _, collision := consumedNodeIDs[recipient.Recipient.LocalID()]; collision {
			continue
		}
		if _, ok := exact[recipient.AgentIdentity]; recipient.Recipient.IsAgent() && ok {
			out = append(out, recipient)
		}
	}
	return normalizeRoutePlanLiveRecipients(out)
}

func agentDeliveryRoutesForLiveRecipients(routes []events.DeliveryRoute, recipients []RoutePlanLiveRecipient) []events.DeliveryRoute {
	exact := make(map[agentidentity.Identity]struct{})
	for _, recipient := range normalizeRoutePlanLiveRecipients(recipients) {
		if recipient.Recipient.IsAgent() {
			exact[recipient.AgentIdentity] = struct{}{}
		}
	}
	out := make([]events.DeliveryRoute, 0, len(routes))
	for _, route := range agentDeliveryRoutes(routes) {
		if _, ok := exact[route.AgentIdentity]; ok {
			out = append(out, route)
		}
	}
	return events.NormalizeDeliveryRoutes(out)
}

func routePlanLiveRecipientIDs(recipients []RoutePlanLiveRecipient) []string {
	out := make([]string, 0, len(recipients))
	for _, recipient := range normalizeRoutePlanLiveRecipients(recipients) {
		out = append(out, recipient.subscriberID())
	}
	return uniqueStrings(out)
}

func splitDeliveryRouteInterceptors(interceptors []EventInterceptor) ([]EventInterceptor, []DeliveryRouteInterceptor) {
	eventInterceptors := make([]EventInterceptor, 0, len(interceptors))
	routeInterceptors := make([]DeliveryRouteInterceptor, 0, len(interceptors))
	for _, it := range interceptors {
		if it == nil {
			continue
		}
		if routeInterceptor, ok := it.(DeliveryRouteInterceptor); ok {
			routeInterceptors = append(routeInterceptors, routeInterceptor)
			continue
		}
		eventInterceptors = append(eventInterceptors, it)
	}
	return eventInterceptors, routeInterceptors
}

func (eb *EventBus) runNodeDeliveryRouteInterceptors(ctx context.Context, evt events.Event, deliveryRoutes []events.DeliveryRoute, interceptors []DeliveryRouteInterceptor) (bool, []events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	if err := events.ValidateDeliveryRouteProjections(deliveryRoutes); err != nil {
		return true, nil, runtimepipelineobligation.Continue(), err
	}
	deliveryRoutes = nodeDeliveryRoutes(deliveryRoutes)
	if len(deliveryRoutes) == 0 || len(interceptors) == 0 {
		return true, nil, runtimepipelineobligation.Continue(), nil
	}
	passthrough := true
	deferred := make([]events.Event, 0)
	result := runtimepipelineobligation.Continue()
	var postCommitErr error
	type nodeDeliveryRouteKey struct {
		recipient      events.DeliveryRecipient
		target         events.RouteIdentity
		replyContextID string
		projection     string
	}
	seen := map[nodeDeliveryRouteKey]struct{}{}
	for _, route := range deliveryRoutes {
		target := route.Target.Route()
		key := nodeDeliveryRouteKey{
			recipient: route.Recipient, target: target,
			replyContextID: route.Context.ReplyContextID(), projection: route.PayloadProjection.Fingerprint(),
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		projected, err := projectEventForDeliveryRoute(evt, route)
		if err != nil {
			return passthrough, deferred, runtimepipelineobligation.Continue(), errors.Join(postCommitErr, err)
		}
		routeCtx := events.WithDeliveryContext(ctx, route.Context)
		routeCtx = runtimedelivery.WithRoute(routeCtx, route)
		if evt.IsRunlessPlatformPublication() && route.Context.RunID != "" {
			routeCtx = runtimecorrelation.WithRunID(routeCtx, route.Context.RunID)
			routeCtx = runtimecorrelation.WithInboundEvent(routeCtx, projected.Event())
		}
		if scope, ok := deliveryDispatchFromContext(ctx, evt); ok {
			e, err := scope.entry(evt, route)
			if err != nil {
				return passthrough, nil, runtimepipelineobligation.Continue(), err
			}
			if _, acquired := e.acquisition.Acquired(); !acquired {
				continue
			}
			routeCtx, err = worklifetime.WithDirectDeliveryCarrier(routeCtx, e.guard)
			if err != nil {
				return passthrough, nil, runtimepipelineobligation.Continue(), err
			}
		}
		for _, it := range interceptors {
			pass, out, outcome, err := it.InterceptDeliveryRoute(routeCtx, projected, route)
			result = result.RetainStageReceipts(outcome)
			if err != nil && !outcome.Committed && outcome.ContinueDispatch() {
				return passthrough, deferred, runtimepipelineobligation.Continue().RetainStageReceipts(result), errors.Join(postCommitErr, err)
			}
			postCommitErr = errors.Join(postCommitErr, err)
			result.Committed = result.Committed || outcome.Committed
			if !pass {
				passthrough = false
			}
			admitted, err := eb.admitDeferredEvents(routeCtx, out)
			if err != nil {
				return passthrough, deferred, runtimepipelineobligation.Continue(), errors.Join(postCommitErr, err)
			}
			deferred = append(deferred, admitted...)
			if !outcome.ContinueDispatch() {
				return passthrough, deferred, outcome.RetainStageReceipts(result), postCommitErr
			}
		}
	}
	return passthrough, deferred, result, postCommitErr
}

func projectEventForDeliveryRoute(evt events.Event, route events.DeliveryRoute) (events.DeliveryEvent, error) {
	projected, err := events.NewDeliveryEvent(evt, route)
	if err != nil {
		return events.DeliveryEvent{}, fmt.Errorf("delivery route for %s: %w", route.Recipient.ID(), err)
	}
	return projected, nil
}

func (eb *EventBus) admitSourceArtifactFact(ctx context.Context) (context.Context, error) {
	if eb == nil {
		return ctx, errors.New("event bus is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if eb.mutationContext != nil {
		var err error
		ctx, err = eb.mutationContext(ctx)
		if err != nil {
			return ctx, err
		}
	}
	return eb.sourceArtifactContext(ctx)
}

func (eb *EventBus) sourceArtifactContext(ctx context.Context) (context.Context, error) {
	if eb == nil {
		return ctx, errors.New("event bus is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var rootErr error
	ctx, rootErr = eb.admitRootedSourceContext(ctx)
	if rootErr != nil {
		return ctx, rootErr
	}
	eb.mu.RLock()
	runtimeInstanceID := eb.runtimeInstanceID
	sourceFact := eb.sourceArtifactFact
	eb.mu.RUnlock()

	contextRuntimeInstanceID, hasContextRuntimeInstanceID := runtimecorrelation.RuntimeInstanceIDFromContext(ctx)
	contextScope, hasContextScope := runtimeauthoractivity.ScopeFromContext(ctx)
	if hasContextScope && contextScope.Kind == runtimeauthoractivity.ScopeBundle {
		if hasContextRuntimeInstanceID && contextRuntimeInstanceID != contextScope.RuntimeInstanceID {
			return ctx, errors.New("event bus runtime instance conflicts with bundle scope")
		}
		contextRuntimeInstanceID = contextScope.RuntimeInstanceID
		hasContextRuntimeInstanceID = contextRuntimeInstanceID != ""
	}
	if runtimeInstanceID == "" {
		runtimeInstanceID = contextRuntimeInstanceID
	} else if hasContextRuntimeInstanceID && contextRuntimeInstanceID != runtimeInstanceID {
		return ctx, errors.New("event bus runtime instance conflicts with publication context")
	}
	contextFact, hasContextFact := runtimecorrelation.SourceArtifactFactFromContext(ctx)
	hasOwnedFact := sourceFact.Validate() == nil
	if !hasOwnedFact && !eb.ephemeral {
		return ctx, errors.New("event bus bundle source fact is required")
	}
	if !hasOwnedFact && !hasContextFact {
		ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeInstanceID)
		return ctx, nil
	}
	if hasOwnedFact && hasContextFact && !sourceFact.Matches(contextFact) {
		return ctx, errors.New("event bus bundle source fact conflicts with publication context")
	}
	admittedFact := contextFact
	if hasOwnedFact {
		admittedFact = sourceFact
		if !hasContextFact {
			ctx = runtimecorrelation.WithSourceArtifactFact(ctx, sourceFact)
		}
	}
	if hasContextScope && contextScope.Kind == runtimeauthoractivity.ScopeBundle && admittedFact.Validate() == nil && contextScope.BundleHash != admittedFact.BundleHash() {
		return ctx, errors.New("event bus bundle source fact conflicts with bundle scope")
	}
	ctx = runtimecorrelation.WithRuntimeInstanceID(ctx, runtimeInstanceID)
	if runtimeInstanceID != "" && admittedFact.Validate() == nil {
		ctx = runtimeauthoractivity.WithScope(ctx, runtimeauthoractivity.BundleScope(runtimeInstanceID, admittedFact.BundleHash()))
	}
	return ctx, nil
}

func (eb *EventBus) withAuthorActivityEventDescriptor(ctx context.Context, evt events.Event) (context.Context, error) {
	ctx = runtimeauthoractivity.WithoutResolvedEventDescriptor(ctx)
	if eb == nil || eb.semanticSource == nil {
		return ctx, nil
	}
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle {
		return ctx, nil
	}
	name := strings.TrimSpace(string(evt.Type()))
	proof := semanticview.ResolveFlowEventProof(eb.semanticSource, evt.SourceRoute().FlowID, name)
	_, _, platformProtocol := runtimecontracts.PlatformEventCatalogEntry(eb.semanticSource.PlatformSpec(), name)
	if !platformProtocol {
		switch evt.RoutingSource().Kind() {
		case events.RoutingSourceRoot, events.RoutingSourceStaticFlow, events.RoutingSourceConcreteTemplateInstance, events.RoutingSourceDeploymentFeed:
			declaration, err := runtimepinrouting.PublicationDeclarationForSourceEvent(evt.Type(), evt.RoutingSource())
			if err != nil {
				return ctx, fmt.Errorf("publication metadata: %w", err)
			}
			proof = semanticview.ResolveFlowEventProof(eb.semanticSource, declaration.Flow(), declaration.Local())
		}
	}
	if !proof.HasSchema {
		publication, authenticated := authenticatedProviderPublicationForEvent(ctx, evt)
		if !authenticated || publication.kind != runtimeprovideroutput.KindRaw {
			return ctx, nil
		}
		// A dynamic raw output needs its own seal, even without a subscriber.
		if err := publication.admission.ValidateOutput(scope.BundleHash, publication.provider, publication.ordinal, publication.count, evt, publication.kind, runtimeprovideroutput.Authorization{}); err != nil {
			return ctx, fmt.Errorf("raw publication metadata: %w", err)
		}
	}
	disposition := runtimeauthoractivity.StoryDifferent
	if proof.IsAuthored(eb.semanticSource) {
		disposition = runtimeauthoractivity.StoryAuthored
	}
	return runtimeauthoractivity.WithResolvedEventDescriptor(ctx, scope, runtimeauthoractivity.EventDescriptor{
		EventType:   name,
		Disposition: disposition,
	})
}

func (eb *EventBus) AdmitSourceArtifactFact(ctx context.Context) (context.Context, error) {
	return eb.admitSourceArtifactFact(ctx)
}

func (eb *EventBus) interceptorsSnapshot() []EventInterceptor {
	eb.mu.RLock()
	interceptors := append([]EventInterceptor(nil), eb.interceptors...)
	provider := eb.interceptorProvider
	eb.mu.RUnlock()
	if provider != nil {
		for _, it := range provider() {
			if it != nil {
				interceptors = append(interceptors, it)
			}
		}
	}
	return interceptors
}

func (eb *EventBus) runInterceptorSet(ctx context.Context, evt events.Event, interceptors []EventInterceptor) (bool, []events.Event, runtimepipelineobligation.ExecutionOutcome, error) {
	if len(interceptors) == 0 {
		return true, nil, runtimepipelineobligation.Continue(), nil
	}
	passthrough := true
	deferred := make([]events.Event, 0, 4)
	result := runtimepipelineobligation.Continue()
	var postCommitErr error
	for _, it := range interceptors {
		pass, out, outcome, err := it.Intercept(ctx, evt)
		result = result.RetainStageReceipts(outcome)
		if err != nil && !outcome.Committed && outcome.ContinueDispatch() {
			interceptorErr := fmt.Errorf("event interceptor failed for %s (%s): %w", evt.ID(), evt.Type(), err)
			if _, typed := runtimefailures.As(err); !typed && !runtimefailures.IsContextInterruption(err) {
				interceptorErr = runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "event_interceptor_failed", "eventbus", "run_interceptor", map[string]any{
					"event_id": evt.ID(), "event_type": string(evt.Type()),
				}, err)
			}
			return passthrough, deferred, runtimepipelineobligation.Continue().RetainStageReceipts(result), errors.Join(postCommitErr, interceptorErr)
		}
		postCommitErr = errors.Join(postCommitErr, err)
		result.Committed = result.Committed || outcome.Committed
		if !pass {
			passthrough = false
		}
		admitted, err := eb.admitDeferredEvents(ctx, out)
		if err != nil {
			return passthrough, deferred, runtimepipelineobligation.Continue().RetainStageReceipts(result), errors.Join(postCommitErr, err)
		}
		deferred = append(deferred, admitted...)
		if !outcome.ContinueDispatch() {
			return passthrough, deferred, outcome.RetainStageReceipts(result), postCommitErr
		}
	}
	return passthrough, deferred, result, postCommitErr
}

func (eb *EventBus) admitDeferredEvents(ctx context.Context, out []events.Event) ([]events.Event, error) {
	if len(out) == 0 {
		return nil, nil
	}
	deferred := make([]events.Event, 0, len(out))
	for _, d := range out {
		var err error
		d, err = eb.admitEventPayload(ctx, d)
		if err != nil {
			return nil, fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(d.Type())), err)
		}
		_, admitted, err := admitEventForPublish(ctx, d, time.Now())
		if err != nil {
			return nil, err
		}
		deferred = append(deferred, admitted.Event())
	}
	return deferred, nil
}

func admitEventForPublish(ctx context.Context, evt events.Event, now time.Time) (context.Context, events.AdmittedEvent, error) {
	admitted, err := events.AdmitForPublish(evt, events.AdmissionOptions{Now: now, RequirePersistentUUIDIdentity: true})
	if err != nil {
		return ctx, events.AdmittedEvent{}, err
	}
	return admittedEventContext(ctx, admitted), admitted, nil
}

func admittedEventContext(ctx context.Context, admitted events.AdmittedEvent) context.Context {
	event := admitted.Event()
	ctx = events.WithDeliveryContext(ctx, event.DeliveryContext())
	if runID := strings.TrimSpace(event.RunID()); runID != "" {
		ctx = runtimecorrelation.WithRunID(ctx, runID)
	}
	return ctx
}

func (eb *EventBus) publishDeferred(ctx context.Context, evt events.Event) (err error) {
	if err := (engineDispatcher{bus: eb}).flushCommittedPublicationPredecessor(ctx, []runtimeengine.EmitIntent{{Event: evt}}); err != nil {
		return err
	}
	if evt.Type() == "" {
		return errors.New("deferred event type is required")
	}
	if !isValidEventTypeName(string(evt.Type())) {
		return fmt.Errorf("invalid deferred event type: %s", strings.TrimSpace(string(evt.Type())))
	}
	var admitted events.AdmittedEvent
	evt, err = eb.admitEventPayload(ctx, evt)
	if err != nil {
		return fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(evt.Type())), err)
	}
	ctx, admitted, err = admitEventForPublish(ctx, evt, time.Now())
	if err != nil {
		return err
	}
	evt = admitted.Event()
	if result, err := (engineDispatcher{bus: eb}).dispatchPendingOutboxOperation(ctx, runtimeengine.EmitIntent{Event: evt, Context: evt.DeliveryContext()}); err != nil {
		return err
	} else if result.handled {
		return err
	}
	return eb.Publish(ctx, evt)
}

func (eb *EventBus) logPublished(ctx context.Context, evt events.Event, durationUS int) {
	eb.logRuntime(ctx, "debug", "Event was published to the event bus", "eventbus", "published", evt.ID(), string(evt.Type()), evt.SourceAgent(), evt.EntityID(), "", nil, map[string]any{
		"type":            string(evt.Type()),
		"source":          evt.SourceAgent(),
		"parent_event_id": strings.TrimSpace(evt.ParentEventID()),
	}, nil, durationUS)
}

func (eb *EventBus) planSubscribedPublish(ctx context.Context, evt events.Event) (RoutePlan, error) {
	return eb.planSubscribedRoutePlan(ctx, evt, true)
}

func (eb *EventBus) planSubscribedRoutePlan(ctx context.Context, evt events.Event, recordDiagnostic bool) (RoutePlan, error) {
	return eb.planSubscribedRoutePlanWithPlanner(ctx, evt, recordDiagnostic, eb.deliveryPlanner)
}

func (eb *EventBus) planSubscribedRoutePlanWithPlanner(ctx context.Context, evt events.Event, recordDiagnostic bool, planner deliveryPlanner) (RoutePlan, error) {
	var err error
	ctx, err = eb.admitSourceArtifactFact(ctx)
	if err != nil {
		return RoutePlan{}, err
	}
	ctx = runtimecorrelation.WithInboundEvent(ctx, evt)
	if err := eb.authorizePublishRecipientPlanning(ctx, evt); err != nil {
		return RoutePlan{}, err
	}
	if evt.IsRunlessPlatformPublication() && eb.semanticSource != nil {
		return eb.planPlatformLivePublication(ctx, evt, recordDiagnostic, planner)
	}
	if err := validateEventRootTargetCoordinates(eb.semanticSource, evt); err != nil {
		return RoutePlan{}, err
	}
	var plan RoutePlan
	err = eb.withPublicationInstancePlanning(ctx, evt, planner, func(ctx context.Context, bounded deliveryPlanner) error {
		var err error
		plan, err = bounded.planRecipients(ctx, evt)
		return err
	})
	if err != nil {
		return RoutePlan{}, err
	}
	plan, err = eb.materializePublishRecipientPlanWithPlanner(ctx, evt, plan, planner)
	if err != nil {
		return RoutePlan{}, err
	}
	routePlan := plan.Normalized()
	routePlan = routePlan.WithDefaultDeliveryContext(events.DeliveryContextFromContext(ctx))
	routePlan, err = restoreSelectedForkRecipientContexts(ctx, evt, routePlan)
	if err != nil {
		return RoutePlan{}, err
	}
	if err := eb.authorizePublishRecipientPlan(ctx, evt, routePlan); err != nil {
		return RoutePlan{}, err
	}
	if recordDiagnostic {
		eb.recordPublishDiagnostic(ctx, evt, routePlan)
	}
	return routePlan, nil
}

func (eb *EventBus) authorizePublishRecipientPlanning(ctx context.Context, evt events.Event) error {
	if evt.RoutingSource().Kind() == events.RoutingSourceExternalIngress {
		// A selected replay is not a new provider publication. Its original
		// ingress and exact projected payload were checked by the fork owner.
		_, selected := selectedProviderInputFromContext(ctx, evt)
		_, authenticated := authenticatedProviderPublicationForEvent(ctx, evt)
		if !authenticated && !selected {
			return errors.New("provider declaration publication requires its authenticated admission owner")
		}
	}
	if eb == nil || eb.recipientPlanAdmissionGuard == nil {
		return nil
	}
	return eb.recipientPlanAdmissionGuard(ctx, evt)
}

func (eb *EventBus) materializePublishRecipientPlanWithPlanner(ctx context.Context, evt events.Event, routePlan RoutePlan, planner deliveryPlanner) (RoutePlan, error) {
	routePlan = routePlan.Normalized()
	if eb == nil || eb.recipientPlanMaterializer == nil {
		return routePlan, routePlan.requireAdmittedNodeIntents()
	}
	if routePlan.CanonicalRouteOwnerMatched() {
		return routePlan, routePlan.requireAdmittedNodeIntents()
	}
	routes, err := eb.recipientPlanMaterializer(ctx, evt, eb.publishRecipientPlan(evt, routePlan))
	if err != nil {
		return RoutePlan{}, err
	}
	if len(routes) == 0 {
		return routePlan, routePlan.requireAdmittedNodeIntents()
	}
	routePlan.recordOrdinaryRouteProducer()
	routePlan.AddDeliveryIntents(routePlanDeliveryIntentsFromRoutes(routes, routeIntentProducerOrdinary)...)
	projection, err := planner.materializedPublicationTargetOwners(ctx, evt, &routePlan)
	if err != nil {
		return RoutePlan{}, err
	}
	routePlan, err = planner.resolvePreparedRoutePlan(projection, routePlan)
	if err != nil {
		return RoutePlan{}, err
	}
	return routePlan, routePlan.requireAdmittedNodeIntents()
}

func (eb *EventBus) authorizePublishRecipientPlan(ctx context.Context, evt events.Event, routePlan RoutePlan) error {
	if eb == nil || eb.recipientPlanGuard == nil {
		return nil
	}
	return eb.recipientPlanGuard(ctx, evt, eb.publishRecipientPlan(evt, routePlan))
}

func (eb *EventBus) publishRecipientPlan(evt events.Event, routePlan RoutePlan) PublishRecipientPlan {
	actuals, actualErr := routePlan.recipientActuals()
	routePlan = routePlan.Normalized()
	deliveryRoutes := routePlan.DeliveryRoutes()
	classification := runtimepinrouting.ClassifyRoutingSourceOutputConsumer(eb.semanticSource, string(evt.Type()), evt.RoutingSource())
	out := PublishRecipientPlan{
		Recipients:             routePlan.RecipientIDs(),
		PersistedRecipients:    routePlan.PersistedRecipientIDs(),
		SubscriptionRecipients: uniqueStrings(routePlan.SubscribedRecipients),
		DeliveryRoutes:         deliveryRoutes,
		TargetFailure:          routePlan.TargetFailure.Code(),
		targetFailureCause:     routePlan.unavailableReceiverError,
		actualPresent:          true,
		actuals:                actuals,
		actualErr:              actualErr,
		canonicalAuthority: routePlan.CanonicalRouteOwnerMatched() || len(deliveryRoutes) > 0 ||
			!routePlan.TargetFailure.Empty() || classification.DeliberateNoSubscriber(),
	}
	if eb != nil {
		out.RoutedRecipients = eb.describeSubscribersForEvent(string(evt.Type()), routePlan.routedRecipients())
	}
	return out
}

func (eb *EventBus) logDelivery(ctx context.Context, evt events.Event, recipients []string, extra map[string]any) {
	detail := map[string]any{
		"recipients_count": len(recipients),
		"parent_event_id":  strings.TrimSpace(evt.ParentEventID()),
	}
	for k, v := range extra {
		detail[k] = v
	}
	eb.logRuntime(ctx, "debug", "Event was delivered to recipients", "eventbus", "delivered", evt.ID(), string(evt.Type()), "", evt.EntityID(), "", nil, detail, nil, 0)
}

func (eb *EventBus) logQueuedDeliveries(ctx context.Context, evt events.Event, recipients []string, reason string, extra map[string]any) {
	recipients = uniqueStrings(recipients)
	if len(recipients) == 0 {
		return
	}
	for _, recipient := range recipients {
		detail := map[string]any{
			"delivery_state":          string(runtimedelivery.StateQueued),
			"delivery_transition":     string(runtimedelivery.StateQueued),
			"delivery_previous_state": "",
			"delivery_reason":         strings.TrimSpace(reason),
			"subscriber_type":         "agent",
			"subscriber_id":           strings.TrimSpace(recipient),
			"parent_event_id":         strings.TrimSpace(evt.ParentEventID()),
		}
		for k, v := range extra {
			detail[k] = v
		}
		eb.logRuntime(ctx, "debug", "Delivery entered queued state", "eventbus", "delivery_lifecycle_transition", evt.ID(), string(evt.Type()), strings.TrimSpace(recipient), evt.EntityID(), "", nil, detail, nil, 0)
	}
}

func publishDiagnosticRecipientMaps(in []PublishDiagnosticRecipient) []map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make([]map[string]any, 0, len(in))
	for _, recipient := range in {
		item := map[string]any{
			"id": recipient.ID,
		}
		if v := strings.TrimSpace(recipient.Type); v != "" {
			item["type"] = v
		}
		if v := strings.TrimSpace(recipient.Path); v != "" {
			item["path"] = v
		}
		if v := strings.TrimSpace(recipient.MatchedPattern); v != "" {
			item["matched_pattern"] = v
		}
		if v := strings.TrimSpace(recipient.RouteSource); v != "" {
			item["route_source"] = v
		}
		if v := strings.TrimSpace(recipient.LocalizedEvent); v != "" {
			item["localized_event"] = v
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (eb *EventBus) describeSubscribersForEvent(eventType string, in []Subscriber) []PublishDiagnosticRecipient {
	if len(in) == 0 {
		return nil
	}
	out := make([]PublishDiagnosticRecipient, 0, len(in))
	for _, subscriber := range in {
		if subscriber.Recipient.Empty() {
			continue
		}
		item := PublishDiagnosticRecipient{
			ID:             subscriber.Recipient.ID(),
			Type:           subscriber.Recipient.Code(),
			Path:           strings.TrimSpace(subscriber.Path),
			MatchedPattern: strings.TrimSpace(subscriber.MatchPattern),
			RouteSource:    subscriber.RouteSourceCode(),
		}
		if localized := eb.localizedSubscriberEvent(eventType, subscriber); localized != "" {
			item.LocalizedEvent = localized
		}
		out = append(out, item)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (eb *EventBus) localizedSubscriberEvent(eventType string, subscriber Subscriber) string {
	if !subscriber.Recipient.IsNode() {
		return ""
	}
	if localized := runtimeidentity.NormalizeEventName(subscriber.LocalizedEvent); localized != "" {
		return localized
	}
	if eb == nil || eb.semanticSource == nil {
		return ""
	}
	node, _ := subscriber.Recipient.Node()
	localized := runtimeidentity.LocalizeEventForFlow(subscriber.Path, nil, eventType)
	if resolved := semanticview.ResolveExecutableNodeSubscriptionHandler(eb.semanticSource, node, localized); resolved.Matched {
		return localized
	}
	return ""
}

func (eb *EventBus) recordPublishDiagnostic(ctx context.Context, evt events.Event, routePlan RoutePlan) {
	rec, ok := EmittedEventsRecorderFromContext(ctx)
	if !ok || rec == nil {
		return
	}
	routePlan = routePlan.Normalized()
	rec.AppendPublish(PublishDiagnostic{
		EventID:                strings.TrimSpace(evt.ID()),
		EventType:              strings.TrimSpace(string(evt.Type())),
		EntityID:               strings.TrimSpace(evt.EntityID()),
		ParentEventID:          strings.TrimSpace(evt.ParentEventID()),
		RoutedRecipients:       eb.describeSubscribersForEvent(string(evt.Type()), routePlan.routedRecipients()),
		SubscriptionRecipients: uniqueStrings(routePlan.SubscribedRecipients),
	})
}

// PublishRecordedReplay consumes original delivery rows. Current policy may
// prove availability, but cannot replace the selected route-owned facts.
func (eb *EventBus) PublishRecordedReplay(ctx context.Context, evt events.Event, selection operatorread.ReplaySelection) error {
	ctx, lease, err := eb.beginRuntimeWork(ctx)
	if err != nil {
		return err
	}
	if lease != nil {
		defer func() { _ = lease.Done() }()
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return err
	}
	prepared, ready, err := eb.commitPublish(ctx, eventBusCommitPublishPlan{
		bus: eb, event: evt, direct: true, recordedReplay: selection,
	})
	if !ready {
		return err
	}
	return errors.Join(err, eb.dispatchPreparedPublish(publicationHandoffContext(ctx, err), prepared))
}

func (eb *EventBus) beginRuntimeWork(ctx context.Context) (context.Context, *worklifetime.Lease, error) {
	if eb == nil {
		return ctx, nil, errors.New("event bus is required")
	}
	admittedCtx, err := eb.admitSourceArtifactFact(ctx)
	if err != nil {
		return ctx, nil, err
	}
	if eb.workOwner == nil {
		return admittedCtx, nil, errors.New("event bus requires a process work occurrence")
	}
	owner := eb.workOwnerForContext(admittedCtx)
	lease, err := beginAcceptedRuntimeWork(owner, admittedCtx)
	if err != nil {
		return admittedCtx, nil, fmt.Errorf("admit event bus work: %w", err)
	}
	return bindWorkContext(admittedCtx, lease, owner, eb.carryMutationContext), lease, nil
}

func (eb *EventBus) workOwnerForContext(ctx context.Context) worklifetime.Occurrence {
	if owner, ok := worklifetime.OccurrenceFromContext(ctx); ok {
		return owner
	}
	return eb.workOwner
}

func bindWorkContext(ctx context.Context, lease *worklifetime.Lease, owner worklifetime.Occurrence, carryOriginal func(context.Context, context.Context) context.Context) context.Context {
	if lease == nil {
		return ctx
	}
	workCtx := lease.Context()
	if carryOriginal != nil {
		workCtx = carryOriginal(workCtx, ctx)
	}
	if _, ok := worklifetime.OccurrenceFromContext(workCtx); !ok {
		workCtx = worklifetime.WithOccurrence(workCtx, owner)
	}
	if scope, ok := runtimeauthoractivity.ScopeFromContext(ctx); ok {
		workCtx = runtimeauthoractivity.WithScope(workCtx, scope)
	}
	if fact, ok := runtimecorrelation.SourceArtifactFactFromContext(ctx); ok {
		workCtx = runtimecorrelation.WithSourceArtifactFact(workCtx, fact)
	}
	workCtx = runtimecorrelation.CarryRootAdmission(workCtx, ctx)
	if runtimeID, ok := runtimecorrelation.RuntimeInstanceIDFromContext(ctx); ok {
		workCtx = runtimecorrelation.WithRuntimeInstanceID(workCtx, runtimeID)
	}
	if activationLease, ok := runtimechannelactivation.ExecutionLeaseFromContext(ctx); ok {
		workCtx = runtimechannelactivation.WithExecutionLease(workCtx, activationLease)
	}
	return context.WithValue(workCtx, runtimeWorkAdmissionContextKey{}, runtimeWorkAdmission{
		owner: owner, context: workCtx,
	})
}

func beginAcceptedRuntimeWork(owner worklifetime.Occurrence, ctx context.Context) (*worklifetime.Lease, error) {
	if accepted, ok := owner.(interface {
		BeginAcceptedDescendant(context.Context) (*worklifetime.Lease, error)
	}); ok {
		return accepted.BeginAcceptedDescendant(ctx)
	}
	return owner.Begin(ctx)
}

type runtimeWorkAdmissionContextKey struct{}

type runtimeWorkAdmission struct {
	owner   worklifetime.Occurrence
	context context.Context
}

func runtimeWorkAdmissionFromContext(ctx context.Context) (runtimeWorkAdmission, bool) {
	if ctx == nil {
		return runtimeWorkAdmission{}, false
	}
	admission, ok := ctx.Value(runtimeWorkAdmissionContextKey{}).(runtimeWorkAdmission)
	return admission, ok && admission.owner != nil && admission.context != nil
}

// acceptedWorkExecutionContext keeps only the opaque work admission while
// constructing the empty receiver value tree. The accepted lease, rather than
// a second Begin inside spawned dispatch, remains the execution authority.
func acceptedWorkExecutionContext(accepted context.Context, carryOriginal func(context.Context, context.Context) context.Context) (context.Context, func(), error) {
	admission, ok := runtimeWorkAdmissionFromContext(accepted)
	if !ok {
		return nil, nil, errors.New("accepted runtime work admission is required")
	}
	ctx, closeContext := eventreceiver.NewContext(accepted)
	if carryOriginal != nil {
		ctx = carryOriginal(ctx, accepted)
	}
	ctx = context.WithValue(ctx, runtimeWorkAdmissionContextKey{}, admission)
	return ctx, closeContext, nil
}

// CheckRecordedReplay observes availability of an exact original selection
// without creating a replay publication.
func (eb *EventBus) CheckRecordedReplay(ctx context.Context, evt events.Event, selection operatorread.ReplaySelection) (ExactDirectRouteStatus, error) {
	requested := selection.Routes()
	status := ExactDirectRouteStatus{Requested: append([]events.DeliveryRoute(nil), requested...)}
	if eb == nil {
		status.Missing = append([]events.DeliveryRoute(nil), requested...)
		return status, nil
	}
	if evt.Type() == "" {
		return status, errors.New("event type is required")
	}
	if !isValidEventTypeName(string(evt.Type())) {
		return status, fmt.Errorf("%w: %s", ErrInvalidEventType, strings.TrimSpace(string(evt.Type())))
	}
	ctx, err := eb.admitRecipientPreviewContext(ctx)
	if err != nil {
		return status, err
	}
	if eb.payloadAdmitter != nil {
		var err error
		evt, err = eb.admitEventPayload(ctx, evt)
		if err != nil {
			return status, fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(evt.Type())), err)
		}
	}
	ctx = events.WithDeliveryContext(ctx, evt.DeliveryContext())
	if runID := strings.TrimSpace(evt.RunID()); runID != "" {
		ctx = runtimecorrelation.WithRunID(ctx, runID)
	}
	plan, err := eb.recordedReplayPlan(ctx, evt, selection)
	if err != nil {
		var unavailable *exactDirectRecipientsUnavailableError
		if errors.As(err, &unavailable) {
			missing := make(map[agentidentity.Identity]struct{}, len(unavailable.identities))
			for _, identity := range unavailable.identities {
				missing[identity.Normalize()] = struct{}{}
			}
			for _, route := range requested {
				if _, ok := missing[route.AgentIdentity.Normalize()]; ok {
					status.Missing = append(status.Missing, route)
				} else {
					status.Deliverable = append(status.Deliverable, route)
				}
			}
			return status, nil
		}
		return status, err
	}
	plannedRecipients := plan.RecipientIDs()
	liveRecipients := eb.snapshotRoutePlanRecipientChans(plannedRecipients, plan.LiveRecipients)
	live := make(map[agentidentity.Identity]struct{}, len(liveRecipients))
	for _, recipient := range liveRecipients {
		if !recipient.identity.IsZero() {
			live[recipient.identity.Normalize()] = struct{}{}
		}
	}
	for _, route := range requested {
		if _, ok := live[route.AgentIdentity.Normalize()]; ok {
			status.Deliverable = append(status.Deliverable, route)
		} else {
			status.Missing = append(status.Missing, route)
		}
	}
	return status, nil
}

// CheckPublishRecipientPlan applies the same subscribed-publish recipient
// policy used by Publish, but does not persist event, delivery, replay, or
// diagnostic evidence. Public ingress owners use this to fail closed before
// claiming successful publication.
func (eb *EventBus) CheckPublishRecipientPlan(ctx context.Context, evt events.Event) (PublishRecipientPlan, error) {
	if eb == nil {
		return PublishRecipientPlan{}, nil
	}
	if evt.Type() == "" {
		return PublishRecipientPlan{}, errors.New("event type is required")
	}
	if !isValidEventTypeName(string(evt.Type())) {
		return PublishRecipientPlan{}, fmt.Errorf("%w: %s", ErrInvalidEventType, strings.TrimSpace(string(evt.Type())))
	}
	ctx, err := eb.admitRecipientPreviewContext(ctx)
	if err != nil {
		return PublishRecipientPlan{}, err
	}
	if eb.payloadAdmitter != nil {
		var err error
		evt, err = eb.admitEventPayload(ctx, evt)
		if err != nil {
			return PublishRecipientPlan{}, fmt.Errorf("%w for %s: %w", ErrPayloadValidation, strings.TrimSpace(string(evt.Type())), err)
		}
	}
	ictx, admitted, err := admitEventForPublish(ctx, evt, time.Now())
	if err != nil {
		return PublishRecipientPlan{}, err
	}
	evt = admitted.Event()
	if reader := eb.durable.PreparedEvents; reader != nil {
		durable, found, err := loadValidatedPreparedPublishEvent(ictx, reader, admitted.ID())
		if err != nil {
			return PublishRecipientPlan{}, fmt.Errorf("load durable event before recipient preflight: %w", err)
		}
		if found {
			admitted, evt, err = reuseDurableSubscribedEventRouteFacts(admitted, durable)
			if err != nil {
				return PublishRecipientPlan{}, err
			}
			verifier, ok := reader.(PreparedPublishEventIdentityVerifier)
			if !ok {
				return PublishRecipientPlan{}, errors.New("prepared publication identity verifier is required")
			}
			if err := verifier.VerifyPreparedPublishEventIdentity(admitted, durable); err != nil {
				return PublishRecipientPlan{}, err
			}
			plan := routePlanFromManifest(evt, deliveryRecipientManifest{DeliveryRoutes: durable.DeliveryRoutes})
			plan.ConnectEvaluation = durable.Settlement.Ledger()
			result := eb.publishRecipientPlan(evt, plan)
			result.canonicalAuthority = true
			return result, nil
		}
	}
	return eb.previewFreshPublicationRecipients(ictx, admitted)
}

func (eb *EventBus) publicationDeliveryPlanner(prospective runtimepipeline.PreparedWorkflowPublicationState, proposal runtimepipeline.FlowInstanceRunProposal) deliveryPlanner {
	planner := eb.deliveryPlanner
	planner.recipientPolicy.prospective = prospective
	planner.recipientPolicy.runProposal = proposal
	planner.connectPlanner.lifecycle.runProposal = proposal
	planner.routeResolver.resolveRoutedSubscribers = planner.connectPlanner.resolvePubsubSubscribers
	return planner
}

func (eb *EventBus) previewFreshPublicationRecipients(ctx context.Context, admitted events.AdmittedEvent) (PublishRecipientPlan, error) {
	proposal, err := eb.preparePublicationRunProposal(ctx, admitted, runtimepipeline.FlowInstanceRunProposal{})
	if err != nil {
		return PublishRecipientPlan{}, err
	}
	planner := eb.publicationDeliveryPlanner(runtimepipeline.PreparedWorkflowPublicationState{}, proposal)
	evt := admitted.Event()
	plan, err := eb.planSubscribedRoutePlanWithPlanner(withConnectPlanningPreview(ctx), evt, false, planner)
	if err != nil {
		return PublishRecipientPlan{}, err
	}
	return eb.publishRecipientPlan(evt, plan), nil
}

func (eb *EventBus) admitEventPayload(ctx context.Context, event events.Event) (events.Event, error) {
	if _, admitted := event.PayloadAdmission(); admitted {
		return event.Clone(), nil
	}
	if eb == nil || eb.payloadAdmitter == nil {
		return event.Clone(), nil
	}
	flowID := ""
	if admission, ok := publicInputAdmissionFromContext(ctx); ok {
		flowID = strings.TrimSpace(admission.flowID)
	} else if admission, ok := apiEventPublicationAdmissionFromContext(ctx); ok {
		flowID = strings.TrimSpace(admission.flowID)
	} else if admission, ok := selectedInputValidationFromContext(ctx, event); ok {
		flowID = admission.flowID
	}
	if flowID == "" && event.RoutingSource().Kind() == events.RoutingSourceRoot {
		flowID = "."
	} else if flowID == "" {
		flowID = strings.TrimSpace(event.RoutingSource().Route().FlowID)
	}
	admission, err := eb.payloadAdmitter(ctx, event, events.EventPayloadProducer(event, flowID))
	if err != nil {
		return event.Clone(), err
	}
	return events.ApplyPayloadAdmission(event, admission)
}

// CheckAPIEventPublishRecipientPlan applies the ordinary publish preflight
// with the exact source-validated API endpoint that the commit path consumes.
func (eb *EventBus) CheckAPIEventPublishRecipientPlan(
	ctx context.Context,
	evt events.Event,
	endpoint *APIEventPublicationEndpoint,
) (PublishRecipientPlan, error) {
	if endpoint == nil {
		return eb.CheckPublishRecipientPlan(ctx, evt)
	}
	admission, publicInput, err := endpoint.admit(eb.semanticSource, evt)
	if err != nil {
		return PublishRecipientPlan{}, err
	}
	if publicInput != nil {
		ctx = withPublicInputAdmission(ctx, *publicInput)
	} else {
		ctx = withAPIEventPublicationAdmission(ctx, admission)
	}
	return eb.CheckPublishRecipientPlan(ctx, evt)
}

// RecoverPersistedPipeline replays the complete pipeline for an event whose
// terminal pipeline receipt was never written.
func (eb *EventBus) RecoverPersistedPipeline(ctx context.Context, work runtimepipelineobligation.ClaimedWork, recipients []string) (runtimepipelineobligation.ExecutionOutcome, error) {
	if err := eb.pipelineSweepMu.acquire(ctx); err != nil {
		return runtimepipelineobligation.ExecutionOutcome{}, err
	}
	defer eb.pipelineSweepMu.release()
	if eb.pipelineRecoveryClosed {
		return runtimepipelineobligation.ExecutionOutcome{}, worklifetime.ErrAdmissionFenced
	}
	return eb.recoverPersistedPipeline(ctx, work, recipients)
}

func (eb *EventBus) recoverPersistedPipeline(ctx context.Context, work runtimepipelineobligation.ClaimedWork, recipients []string) (runtimepipelineobligation.ExecutionOutcome, error) {
	dispatchRecipients := true
	if owner := eb.DeliveryContinuationOwner(); owner != nil && owner.OwnsPersistedRecovery() {
		dispatchRecipients = false
	}
	return eb.publishClaimedPipeline(ctx, work.Event, work.Scope, recipients, dispatchRecipients)
}

func (eb *EventBus) publishClaimedPipeline(ctx context.Context, evt events.Event, scope runtimepipelineobligation.CommittedScope, recipients []string, dispatchRecipients bool) (result runtimepipelineobligation.ExecutionOutcome, err error) {
	ctx, err = eb.admitSourceArtifactFact(ctx)
	if err != nil {
		return result, err
	}
	if err := eb.clearPendingOutboxOperation(ctx, evt.ID()); err != nil {
		return result, err
	}
	ctx = WithCurrentRuntimeEpoch(ctx)
	if err := ensurePublishEpoch(ctx); err != nil {
		return result, err
	}
	recipients = uniqueStrings(recipients)
	if evt.Type() == "" {
		return result, errors.New("event type is required")
	}
	if !isValidEventTypeName(string(evt.Type())) {
		return result, fmt.Errorf("%w: %s", ErrInvalidEventType, strings.TrimSpace(string(evt.Type())))
	}
	admitted, err := events.RevalidatePersistedEvent(evt)
	if err != nil {
		return result, err
	}
	evt = admitted.Event()
	ctx = events.WithDeliveryContext(ctx, evt.DeliveryContext())
	if runID := strings.TrimSpace(evt.RunID()); runID != "" {
		ctx = runtimecorrelation.WithRunID(ctx, runID)
	}
	if reason, err := eb.dispatchQueueReason(ctx, evt); err != nil {
		return result, err
	} else if reason != "" {
		if reason == dispatchQueueRuntimeIngress {
			return result, ErrRuntimeIngressPaused
		}
		if reason == "run_paused" {
			return result, errRunDispatchParked
		}
		return result, ErrRunDispatchBlocked
	}
	return eb.publishPersistedRecipientsWithScope(ctx, evt, scope, recipients, true, dispatchRecipients)
}

func (eb *EventBus) publishPersistedRecipientsWithScope(ctx context.Context, evt events.Event, scope runtimepipelineobligation.CommittedScope, recipients []string, replayInterceptors, dispatchRecipients bool) (result runtimepipelineobligation.ExecutionOutcome, err error) {
	var postCommitErr error
	defer func() { err = errors.Join(postCommitErr, err) }()
	if _, err := runtimepipelineobligation.ParseCommittedScope(string(scope)); err != nil {
		return runtimepipelineobligation.Continue(), err
	}
	liveRecipients, internalRecipients, deliveryRoutes, err := eb.replayRecipientsForCommittedEvent(ctx, evt, recipients, scope)
	if err != nil {
		return runtimepipelineobligation.Continue(), err
	}
	projection, err := eb.receiverProjection(ctx, evt.DeliveryContext())
	if err != nil {
		return runtimepipelineobligation.Continue(), err
	}
	receiverCtx, closeReceiver, err := eb.beginReceiverDispatch(ctx, projection, evt)
	if err != nil {
		return runtimepipelineobligation.Continue(), err
	}
	defer func() { err = errors.Join(err, closeReceiver()) }()
	ctx = receiverCtx.Context
	if dispatchRecipients {
		var closeDispatch func() error
		ctx, _, closeDispatch, err = eb.beginDeliveryDispatch(ctx, evt, deliveryRoutes)
		if err != nil {
			return runtimepipelineobligation.Continue(), err
		}
		defer func() { err = errors.Join(err, closeDispatch()) }()
	}
	eventPassthrough := true
	nodePassthrough := true
	deferred := []events.Event(nil)
	if replayInterceptors && scope == runtimepipelineobligation.ScopeSubscribed {
		var outcome runtimepipelineobligation.ExecutionOutcome
		// Continuations own exact node deliveries, not event-wide coordination
		// for accepted timer and decision events without node delivery routes.
		if dispatchRecipients || len(nodeDeliveryRoutes(deliveryRoutes)) == 0 {
			var interception deliveryRouteInterception
			interception, err = eb.runInterceptorsForDeliveryRoutes(ctx, evt, deliveryRoutes)
			eventPassthrough = interception.EventPassthrough
			nodePassthrough = interception.NodePassthrough
			deferred = interception.Deferred
			outcome = interception.Outcome
		} else {
			eventInterceptors, _ := splitDeliveryRouteInterceptors(eb.interceptorsSnapshot())
			eventPassthrough, deferred, outcome, err = eb.runInterceptorSet(ctx, evt, eventInterceptors)
			nodePassthrough = eventPassthrough
		}
		if err != nil && !outcome.Committed && outcome.ContinueDispatch() {
			for _, d := range deferred {
				err = errors.Join(err, eb.publishDeferred(ctx, d))
			}
			return runtimepipelineobligation.Continue(), err
		}
		result, postCommitErr = outcome, err
		if !outcome.ContinueDispatch() {
			for _, d := range deferred {
				postCommitErr = errors.Join(postCommitErr, eb.publishDeferred(ctx, d))
			}
			return outcome, nil
		}
	}
	if !nodePassthrough {
		deliveryRoutes = nonCollidingAgentDeliveryRoutesAfterNodeConsume(deliveryRoutes)
		liveRecipients = deliveryRouteAgentRecipientIDs(deliveryRoutes)
		internalRecipients = nil
	}
	var dispatch liveDeliveryDispatch
	if dispatchRecipients && eventPassthrough && len(liveRecipients) > 0 {
		dispatch, err = eb.deliverToRecipientsWithRoutes(ctx, evt, liveRecipients, deliveryRoutes)
		if err != nil {
			for _, d := range deferred {
				err = errors.Join(err, eb.publishDeferred(ctx, d))
			}
			return runtimepipelineobligation.Continue(), err
		}
	}
	var deferredErr error
	for _, d := range deferred {
		deferredErr = errors.Join(deferredErr, eb.publishDeferred(ctx, d))
	}
	if deferredErr != nil {
		return runtimepipelineobligation.Continue(), deferredErr
	}
	if !dispatchRecipients {
		return result, nil
	}
	if !eventPassthrough || len(dispatch.delivered) == 0 {
		return result, nil
	}
	owner := "event_deliveries"
	if scope == runtimepipelineobligation.ScopeSubscribed {
		owner = "event_deliveries+committed_replay_scope"
	}
	eb.logRuntime(ctx, "debug", "Persisted event was delivered to authoritative recipients", "eventbus", "delivered", evt.ID(), string(evt.Type()), "", evt.EntityID(), "", nil, map[string]any{
		"direct":                     scope == runtimepipelineobligation.ScopeDirect,
		"delivery_manifest_owner":    owner,
		"recipients_count":           len(dispatch.delivered),
		"already_owned_count":        len(dispatch.alreadyOwned),
		"parent_event_id":            strings.TrimSpace(evt.ParentEventID()),
		"requested_recipients":       append([]string(nil), liveRecipients...),
		"requested_recipients_count": len(liveRecipients),
		"persisted_recipients":       append([]string(nil), recipients...),
		"internal_recipients":        append([]string(nil), internalRecipients...),
		"replay_scope":               string(scope),
	}, nil, 0)
	return result, nil
}

func (eb *EventBus) preparedEventForReplay(ctx context.Context, eventID string) (PreparedPublishEvent, error) {
	reader := eb.durable.PreparedEvents
	if reader == nil {
		return PreparedPublishEvent{}, errors.New("prepared event settlement reader is required")
	}
	eventID = strings.TrimSpace(eventID)
	prepared, found, err := loadValidatedPreparedPublishEvent(ctx, reader, eventID)
	if err != nil {
		return PreparedPublishEvent{}, fmt.Errorf("load prepared event %s: %w", eventID, err)
	}
	if !found {
		return PreparedPublishEvent{}, fmt.Errorf("prepared event %s is missing", eventID)
	}
	return prepared, nil
}

func loadValidatedPreparedPublishEvent(
	ctx context.Context,
	reader PreparedPublishEventReader,
	eventID string,
) (PreparedPublishEvent, bool, error) {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return PreparedPublishEvent{}, false, errors.New("prepared event identity is required")
	}
	prepared, found, err := reader.LoadPreparedPublishEvent(ctx, eventID)
	if err != nil || !found {
		return PreparedPublishEvent{}, found, err
	}
	if err := prepared.Validate(); err != nil {
		return PreparedPublishEvent{}, false, fmt.Errorf("validate prepared event %s: %w", eventID, err)
	}
	if prepared.Event.ID() != eventID {
		return PreparedPublishEvent{}, false, fmt.Errorf("prepared event identity %s does not match requested event %s", prepared.Event.ID(), eventID)
	}
	prepared.DeliveryRoutes = events.NormalizeDeliveryRoutes(prepared.DeliveryRoutes)
	return prepared, true, nil
}

func (eb *EventBus) recordTargetDeliveryFailure(ctx context.Context, evt events.Event, plan RoutePlan) {
	failure := plan.TargetFailure
	if failure.Empty() {
		return
	}
	_, detail, record := targetDeliveryFailureRecord(evt, plan, failure, time.Now().UTC())
	eb.logRuntime(ctx, "warn", "Pin routing target delivery failed", "eventbus", "target_resolution_failed", evt.ID(), string(evt.Type()), evt.SourceAgent(), evt.EntityID(), "", nil, detail, &record.Failure, 0)

	recorder := eb.durable.TargetFailureRecorder
	if recorder == nil {
		return
	}
	committed, err := recorder.RecordDeadLetterOutcome(ctx, record)
	if !committed.Acknowledged {
		if err == nil {
			err = errors.New("target failure dead-letter record was not acknowledged")
		}
		eb.logRuntime(ctx, "warn", "Pin routing target failure dead-letter record failed", "eventbus", "target_resolution_failed_dead_letter_failed", evt.ID(), string(evt.Type()), evt.SourceAgent(), evt.EntityID(), "", nil, detail, eventBusDependencyFailure(err, "target_failure_dead_letter_persist_failed", "record_target_failure"), 0)
	} else if err != nil {
		eb.logRuntime(ctx, "warn", "Pin routing target failure dead-letter record committed with a post-commit failure", "eventbus", "target_resolution_failed_dead_letter_post_commit_failed", evt.ID(), string(evt.Type()), evt.SourceAgent(), evt.EntityID(), "", nil, detail, eventBusDependencyFailure(err, "target_failure_dead_letter_post_commit_failed", "record_target_failure"), 0)
	}
}

func targetDeliveryFailureRecord(evt events.Event, plan RoutePlan, failure runtimepinrouting.TargetFailure, occurredAt time.Time) (string, map[string]any, runtimedeadletters.Record) {
	plan = plan.Normalized()
	target := evt.TargetRoute()
	targetSet := evt.TargetRoutes()
	detail := map[string]any{
		"target_detail_code":   failure.Code(),
		"source":               evt.SourceRoute(),
		"target":               target,
		"target_set":           targetSet,
		"recipients":           plan.RecipientIDs(),
		"persisted_recipients": plan.PersistedRecipientIDs(),
		"delivery_routes":      plan.DeliveryRoutes(),
	}
	if paths, ok := plan.ExtraDetail["unavailable_flow_paths"]; ok {
		detail["unavailable_flow_paths"] = paths
	}
	canonical := canonicalTargetDeliveryFailure(failure, "eventbus", "resolve_delivery_target", detail)
	if onlyNoHandlerRefusals(plan.unavailableReceiverError) {
		canonical = runtimefailures.FromError(plan.unavailableReceiverError, "eventbus", "resolve_delivery_target")
	}
	detail["failure"] = canonical.Failure
	deadLetterRoute := target
	if deadLetterRoute.Empty() && len(targetSet) > 0 {
		deadLetterRoute = targetSet[0]
	}
	if deadLetterRoute.Empty() {
		deadLetterRoute = evt.SourceRoute()
	}
	return canonical.Failure.Message, detail, runtimedeadletters.Record{
		OriginalEventID: strings.TrimSpace(evt.ID()),
		OriginalEvent:   strings.TrimSpace(string(evt.Type())),
		OriginalPayload: evt.Payload(),
		EntityID:        firstNonEmptyString(deadLetterRoute.EntityID, evt.EntityID()),
		FlowInstance:    firstNonEmptyString(deadLetterRoute.FlowInstance, evt.FlowInstance(), "runtime"),
		Failure:         canonical.Failure,
		RetryCount:      0,
		ChainDepth:      evt.ChainDepth(),
		HandlerNode:     "pin_routing",
		Timestamp:       occurredAt.UTC().Format(time.RFC3339Nano),
	}
}

func canonicalTargetDeliveryFailure(failure runtimepinrouting.TargetFailure, component, operation string, detail map[string]any) *runtimefailures.Error {
	var err error
	switch failure {
	case runtimepinrouting.FailureStaleArrival:
		err = runtimefailures.New(runtimefailures.ClassStaleArrival, "stale_arrival", component, operation, detail)
	case runtimepinrouting.FailureReplyAlreadyTerminal:
		err = runtimefailures.New(runtimefailures.ClassReplyAlreadyTerminal, "reply_already_terminal", component, operation, detail)
	default:
		err = runtimefailures.NewTarget(failure.Code(), component, operation, detail)
	}
	return runtimefailures.FromError(err, component, operation)
}

func firstNonEmptyString(vals ...string) string {
	for _, val := range vals {
		if trimmed := strings.TrimSpace(val); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
