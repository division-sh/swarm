package eventpersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/apiidempotency"
	runtimedata "github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedeadletters "github.com/division-sh/swarm/internal/runtime/deadletters"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	runtimereplycontext "github.com/division-sh/swarm/internal/runtime/replycontext"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	storeapiidempotency "github.com/division-sh/swarm/internal/store/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	storerunlifecycle "github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle"
	storedurabledata "github.com/division-sh/swarm/internal/store/internal/durabledata"
)

type eventCommitTxStore interface {
	ClassifyLiveRunCreationFailure(context.Context, runlifecycle.LiveRunScope, string, error) error
	standaloneCompletionOwner() standaloneCompletionCapability
	appendAdmittedEventTxOutcome(context.Context, *mutationprotocol.Attempt, events.AdmittedEvent, events.RouteSettlement, runlifecycle.LiveRunScope) (runtimebus.EventAppendOutcome, error)
	RequirePipelinePublicationClaimTx(context.Context, *sql.Tx, string, runtimepipelineobligation.Claim) error
	RequireWorkflowJoinAdmissionTx(context.Context, *sql.Tx, []runtimepipeline.WorkflowJoinAdmissionFence) error
	LockWorkflowPublicationTx(context.Context, *sql.Tx, runtimebus.PublicationCommand) error
	RequireActiveSourceTx(context.Context, *sql.Tx, string) (runtimecorrelation.SourceArtifactFact, error)
	CommitInitialDeliveryObligationsTx(context.Context, *mutationprotocol.Attempt, string, string, []events.DeliveryRoute, runtimedelivery.ExecutionAuthority) ([]runtimedelivery.DurableHandoffProof, error)
	ReplaceReplayRetriesTx(context.Context, *mutationprotocol.Attempt, []runtimedelivery.Snapshot) error
	CommitInitialPipelineScopeTx(context.Context, *mutationprotocol.Attempt, string, runtimepipelineobligation.CommittedScope) error
	CommitInitialPipelineDispositionTx(context.Context, *mutationprotocol.Attempt, string, runtimepipelineobligation.Claim, runtimepipelineobligation.Disposition) error
	RecordDeadLetterTx(context.Context, *mutationprotocol.Attempt, runtimedeadletters.Record, bool) error
	createReplyContextTx(context.Context, *mutationprotocol.Attempt, runtimereplycontext.Record) error
	completionAwaitReplyTx(context.Context, *mutationprotocol.Attempt, runtimereplycontext.Record, runtimeeffects.CompletionAwaitPublication, bool) error
	prepareCompletionAwaitTx(context.Context, *mutationprotocol.Attempt, runtimeeffects.Attempt) error
	requireReplyContextContinuationTx(context.Context, *mutationprotocol.Attempt, runtimereplycontext.Record) error
	requireReplyContextReturnTx(context.Context, *mutationprotocol.Attempt, runtimereplycontext.Record) error
	claimReplyContextTx(context.Context, *mutationprotocol.Attempt, runtimereplycontext.ClaimCommand) error
	PrepareDynamicFlowCreationOccurrenceCommitTx(context.Context, *sql.Tx, runtimepipeline.DynamicFlowRuntimeCreationOccurrenceRequest) (bool, error)
	CommitFlowInstanceActivationsTx(context.Context, *mutationprotocol.Attempt, []runtimepipeline.FlowInstanceActivationPlan) ([]runtimepipeline.CommittedFlowInstanceActivation, error)
	MarkDynamicFlowCreationOccurrenceCommittedTx(context.Context, *sql.Tx, runtimepipeline.DynamicFlowRuntimeCreationOccurrenceRequest) error
	CaptureWorkflowPublicationStageTx(context.Context, *sql.Tx, events.Event, runtimepipeline.WorkflowPublicationStageRequest, bool) (runtimepipelineobligation.CommittedStageReceipt, error)
}

type standaloneCompletionCapability interface {
	mutationprotocol.CandidateWriter
	IsStandaloneRuntimePlatformEventTx(context.Context, *sql.Tx, string) (bool, error)
}

func (s *EventPostgresOwner) standaloneCompletionOwner() standaloneCompletionCapability {
	if s == nil || s.RunLifecyclePostgresOwner == nil {
		return nil
	}
	return s.RunLifecyclePostgresOwner
}

func (s *EventSQLiteOwner) standaloneCompletionOwner() standaloneCompletionCapability {
	if s == nil || s.RunLifecycleSQLiteOwner == nil {
		return nil
	}
	return s.RunLifecycleSQLiteOwner
}

func requestStandalonePublicationCompletion(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, owner standaloneCompletionCapability, eventID, runID string) error {
	if owner == nil {
		return fmt.Errorf("publication requires standalone completion capability")
	}
	standalone, err := owner.IsStandaloneRuntimePlatformEventTx(ctx, tx, eventID)
	if err != nil {
		return err
	}
	if !standalone {
		return nil
	}
	_, err = attempt.RequestCompletion(ctx, owner, runID, nil)
	return err
}

func (s *EventPostgresOwner) CommitDirectiveEventTx(ctx context.Context, attempt *mutationprotocol.Attempt, admitted events.AdmittedEvent) (runtimebus.EventAppendOutcome, error) {
	settlement, err := events.NewNoDeliverySettlement(events.EventWriteDirectiveDirect, events.NoDeliveryNoSubscriberByDesign, events.ConnectEvaluationLedger{})
	if err != nil {
		return runtimebus.EventAppendOutcomeUnknown, err
	}
	return (sqlPublishCommitter{attempt: attempt, store: s}).commitNamedEvent(ctx, "reserve directive operation", events.EventAdmissionDiagnosticDirect, events.EventTypePlatformAgentDirective, runtimebus.CommitPublishRequest{
		Event: admitted, RouteSettlement: settlement, ReplayScope: runtimepipelineobligation.ScopeDirect,
	})
}

func (s *EventSQLiteOwner) CommitDirectiveEventTx(ctx context.Context, attempt *mutationprotocol.Attempt, admitted events.AdmittedEvent) (runtimebus.EventAppendOutcome, error) {
	settlement, err := events.NewNoDeliverySettlement(events.EventWriteDirectiveDirect, events.NoDeliveryNoSubscriberByDesign, events.ConnectEvaluationLedger{})
	if err != nil {
		return runtimebus.EventAppendOutcomeUnknown, err
	}
	return (sqlPublishCommitter{attempt: attempt, store: s}).commitNamedEvent(ctx, "reserve directive operation", events.EventAdmissionDiagnosticDirect, events.EventTypePlatformAgentDirective, runtimebus.CommitPublishRequest{
		Event: admitted, RouteSettlement: settlement, ReplayScope: runtimepipelineobligation.ScopeDirect,
	})
}

type sqlPublishCommitter struct {
	attempt *mutationprotocol.Attempt
	store   eventCommitTxStore
}

func (c sqlPublishCommitter) commitNamedEvent(ctx context.Context, operation string, class events.EventAdmissionClass, eventType events.EventType, req runtimebus.CommitPublishRequest) (runtimebus.EventAppendOutcome, error) {
	if req.CompletionAwait != nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("completion await requires the ordinary publication owner")
	}
	if c.attempt == nil || c.store == nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("%s event commit attempt is required", operation)
	}
	if err := events.ValidateNamedEvent(req.Event, class, eventType); err != nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("%s: %w", operation, err)
	}
	if err := req.ValidatePreparedEvent(); err != nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("%s: %w", operation, err)
	}
	outcome, err := c.store.appendAdmittedEventTxOutcome(ctx, c.attempt, req.Event, req.RouteSettlement, runlifecycle.LiveRunScope{})
	if err != nil || outcome == runtimebus.EventAppendExactDuplicate {
		return outcome, err
	}
	if outcome != runtimebus.EventAppendInserted {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("event commit returned invalid append outcome")
	}
	if err := c.commitInitialSideEffects(ctx, req, class != events.EventAdmissionDiagnosticDirect); err != nil {
		return runtimebus.EventAppendOutcomeUnknown, err
	}
	return outcome, nil
}

func (c sqlPublishCommitter) commitInitialSideEffects(ctx context.Context, req runtimebus.CommitPublishRequest, requirePublicationClaim bool) error {
	proofs, err := c.commitInitialSideEffectEvidence(ctx, req, requirePublicationClaim)
	if err != nil {
		return err
	}
	if len(proofs) != 0 {
		return fmt.Errorf("named event commit must return executable delivery handoffs as typed evidence")
	}
	return nil
}

func (c sqlPublishCommitter) commitInitialSideEffectEvidence(ctx context.Context, req runtimebus.CommitPublishRequest, requirePublicationClaim bool) ([]runtimedelivery.DurableHandoffProof, error) {
	if len(req.JoinAdmissionFences) > 0 {
		if err := c.attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
			return c.store.RequireWorkflowJoinAdmissionTx(ctx, tx, req.JoinAdmissionFences)
		}); err != nil {
			return nil, err
		}
	}
	for _, record := range req.ReplyCreations {
		var err error
		if req.CompletionAwait != nil {
			err = c.store.completionAwaitReplyTx(ctx, c.attempt, record, *req.CompletionAwait, false)
		} else {
			err = c.store.createReplyContextTx(ctx, c.attempt, record)
		}
		if err != nil {
			return nil, fmt.Errorf("commit reply context creation: %w", err)
		}
	}
	for _, continuation := range req.ReplyContinuations {
		if err := c.store.requireReplyContextContinuationTx(ctx, c.attempt, continuation.Record); err != nil {
			return nil, fmt.Errorf("commit reply context continuation: %w", err)
		}
	}
	for _, claim := range req.ReplyClaims {
		if err := c.store.claimReplyContextTx(ctx, c.attempt, claim); err != nil {
			return nil, fmt.Errorf("commit reply context claim: %w", err)
		}
	}
	for _, continuation := range req.ReplyReturns {
		if err := c.store.requireReplyContextReturnTx(ctx, c.attempt, continuation.Record); err != nil {
			return nil, fmt.Errorf("commit retained reply return: %w", err)
		}
	}
	if requirePublicationClaim {
		if err := c.attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
			return c.store.RequirePipelinePublicationClaimTx(ctx, tx, req.Event.ID(), req.PipelineClaim)
		}); err != nil {
			return nil, fmt.Errorf("executable event commit requires its current publication claim: %w", err)
		}
	}
	proofs, err := c.store.CommitInitialDeliveryObligationsTx(
		ctx, c.attempt, req.Event.ID(), req.Event.Event().RunID(), req.DeliveryRoutes, req.DeliveryAuthority,
	)
	if err != nil {
		return nil, err
	}
	if err := c.store.CommitInitialPipelineScopeTx(ctx, c.attempt, req.Event.ID(), req.ReplayScope); err != nil {
		return nil, err
	}
	if req.Disposition != nil {
		if err := c.store.CommitInitialPipelineDispositionTx(ctx, c.attempt, req.Event.ID(), req.PipelineClaim, *req.Disposition); err != nil {
			return nil, err
		}
	}
	if req.DeadLetter != nil {
		if err := c.store.RecordDeadLetterTx(ctx, c.attempt, *req.DeadLetter, true); err != nil {
			return nil, err
		}
	}
	return proofs, nil
}

func validateSelectedForkCommitRequest(req runtimebus.CommitSelectedForkEventRequest) error {
	if err := events.ValidatePersistentEvent(req.Commit.Event.Event()); err != nil {
		return err
	}
	if req.Commit.Event.Class() != events.EventAdmissionSelectedForkReplay {
		return fmt.Errorf("selected-fork operation requires selected_fork_replay event class")
	}
	if req.Commit.RouteSettlement.WriteClass() != events.EventWriteSelectedForkPublication {
		return fmt.Errorf("selected-fork operation requires selected-fork publication settlement")
	}
	if err := req.Commit.ValidatePreparedEvent(); err != nil {
		return err
	}
	event := req.Commit.Event.Event()
	lineage, ok := event.SelectedForkLineage()
	if !ok {
		return fmt.Errorf("selected-fork operation requires typed event lineage")
	}
	want := req.Lineage
	if strings.TrimSpace(want.ForkRunID) != event.RunID() ||
		strings.TrimSpace(want.ForkEventID) != event.ID() ||
		strings.TrimSpace(want.SourceRunID) != lineage.SourceRunID() ||
		strings.TrimSpace(want.SourceEventID) != lineage.SourceEventID() ||
		strings.TrimSpace(want.EventName) != string(event.Type()) ||
		strings.TrimSpace(want.SelectionAuthority) != lineage.AuthorityStamp() {
		return fmt.Errorf("selected-fork operation lineage does not exactly match the admitted event")
	}
	return nil
}

func commitSelectedForkEvent(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	store eventCommitTxStore,
	lineageOwner selectedForkLineageOwner,
	req runtimebus.CommitSelectedForkEventRequest,
) (runtimebus.CommittedSelectedForkEvent, error) {
	if err := validateSelectedForkCommitRequest(req); err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	result := runtimebus.CommittedSelectedForkEvent{}
	committer := sqlPublishCommitter{attempt: attempt, store: store}
	var err error
	result.AppendOutcome, err = store.appendAdmittedEventTxOutcome(ctx, attempt, req.Commit.Event, req.Commit.RouteSettlement, runlifecycle.LiveRunScope{})
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	if result.AppendOutcome == runtimebus.EventAppendExactDuplicate {
		if err := lineageOwner.RequireSelectedForkExecutionEvidenceTx(ctx, attempt, req.Lineage, req.Commit.ConnectPlans...); err != nil {
			return runtimebus.CommittedSelectedForkEvent{}, err
		}
		return result, result.Validate()
	}
	if result.AppendOutcome != runtimebus.EventAppendInserted {
		return runtimebus.CommittedSelectedForkEvent{}, fmt.Errorf("selected-fork operation returned invalid append outcome")
	}
	if err := lineageOwner.InstallSelectedForkExecutionLineageTx(ctx, attempt, req.Lineage, req.Commit.Event, req.Commit.DeliveryRoutes); err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	result.DeliveryHandoffs, err = committer.commitInitialSideEffectEvidence(ctx, req.Commit, true)
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	if err := lineageOwner.CommitSelectedForkExecutionEvidenceTx(ctx, attempt, req.Lineage, req.Commit.Event, req.Commit.DeliveryRoutes, req.Commit.ReplyContinuations, req.Commit.ReplyReturns, req.Commit.ConnectPlans...); err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	return result, result.Validate()
}

func (s *EventPostgresOwner) CommitSelectedForkTx(ctx context.Context, attempt *mutationprotocol.Attempt, req runtimebus.CommitSelectedForkEventRequest) (runtimebus.CommittedSelectedForkEvent, error) {
	if s.runFork == nil {
		return runtimebus.CommittedSelectedForkEvent{}, fmt.Errorf("event PostgreSQL run-fork owner is required")
	}
	return commitSelectedForkEvent(ctx, attempt, s, s.runFork, req)
}

func (s *EventSQLiteOwner) CommitSelectedForkTx(ctx context.Context, attempt *mutationprotocol.Attempt, req runtimebus.CommitSelectedForkEventRequest) (runtimebus.CommittedSelectedForkEvent, error) {
	if s.runFork == nil {
		return runtimebus.CommittedSelectedForkEvent{}, fmt.Errorf("event SQLite run-fork owner is required")
	}
	return commitSelectedForkEvent(ctx, attempt, s, s.runFork, req)
}

func commitPublication(
	ctx context.Context,
	store eventCommitTxStore,
	run func(context.Context, func(context.Context, *mutationprotocol.Attempt) (runtimebus.CommittedPublication, error)) mutationprotocol.Result[runtimebus.CommittedPublication],
	command runtimebus.PublicationCommand,
) (runtimebus.CommittedPublication, error) {
	var err error
	ctx, err = publicationCommitContext(ctx, command)
	if err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	outcome := run(ctx, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.CommittedPublication, error) {
		return commitPublicationTx(txctx, attempt, store, command)
	})
	result, acknowledged := outcome.Value()
	if !acknowledged {
		return runtimebus.CommittedPublication{
			RolledBackConstruction: runtimepipeline.RolledBackFlowConstruction(outcome.Phase() == mutationprotocol.DomainWrite, outcome.Err()),
		}, classifyPublicationFailure(ctx, store, command, outcome.Err())
	}
	result = result.WithCommitAcknowledgment()
	if err := result.Validate(); err != nil {
		return result, errors.Join(outcome.Err(), fmt.Errorf("validate committed publication: %w", err))
	}
	return result, outcome.Err()
}

func publicationCommitContext(ctx context.Context, command runtimebus.PublicationCommand) (context.Context, error) {
	if err := command.Validate(); err != nil {
		return ctx, err
	}
	if command.HasAuthorScope {
		ctx = runtimeauthoractivity.WithScope(ctx, command.AuthorScope)
	}
	ctx = runtimeauthoractivity.WithoutResolvedEventDescriptor(ctx)
	if !command.HasAuthorDescriptor {
		return ctx, nil
	}
	scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
	if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle {
		return ctx, fmt.Errorf("publication author descriptor requires exact bundle scope")
	}
	return runtimeauthoractivity.WithResolvedEventDescriptor(ctx, scope, command.AuthorDescriptor)
}

func (s *EventPostgresOwner) LookupAPIEventPublication(ctx context.Context, request apiidempotency.Request) (completion apiidempotency.Completion, replay bool, err error) {
	if strings.TrimSpace(request.IdempotencyKey) == "" {
		return apiidempotency.Completion{}, false, nil
	}
	if method := strings.TrimSpace(request.Method); method != "event.publish" && method != "run.start" {
		return apiidempotency.Completion{}, false, fmt.Errorf("API event publication lookup requires event.publish or run.start method authority")
	}
	lease, err := storeapiidempotency.AcquirePostgresRequest(ctx, s.apiIdempotency, request)
	if err != nil {
		return apiidempotency.Completion{}, false, err
	}
	completion, replay = lease.Replay()
	if err := lease.Release(ctx); err != nil {
		return apiidempotency.Completion{}, false, fmt.Errorf("release API event publication lookup authority: %w", err)
	}
	if replay {
		return completion, true, nil
	}
	return s.durableData.LookupFeedPublicationCompletion(ctx, request)
}

func (s *EventSQLiteOwner) LookupAPIEventPublication(ctx context.Context, request apiidempotency.Request) (apiidempotency.Completion, bool, error) {
	if strings.TrimSpace(request.IdempotencyKey) == "" {
		return apiidempotency.Completion{}, false, nil
	}
	if method := strings.TrimSpace(request.Method); method != "event.publish" && method != "run.start" {
		return apiidempotency.Completion{}, false, fmt.Errorf("API event publication lookup requires event.publish or run.start method authority")
	}
	lease, err := storeapiidempotency.AcquireSQLiteRequest(ctx, s.apiIdempotency, request)
	if err != nil {
		return apiidempotency.Completion{}, false, err
	}
	completion, replay := lease.Replay()
	lease.Release()
	if replay {
		return completion, true, nil
	}
	return s.durableData.LookupFeedPublicationCompletion(ctx, request)
}

// recordRolledBackAPIConstruction keeps the evidence of a lost receiver election
// on a publication whose transaction certainly rolled back.
func recordRolledBackAPIConstruction(result *runtimebus.CommittedAPIEventPublication, acknowledged bool, phase mutationprotocol.Phase, err error) {
	if !acknowledged {
		result.Publication.RolledBackConstruction = runtimepipeline.RolledBackFlowConstruction(phase == mutationprotocol.DomainWrite, err)
	}
}

func (s *EventPostgresOwner) CommitAPIEventPublication(ctx context.Context, command runtimebus.APIEventPublicationCommand) (result runtimebus.CommittedAPIEventPublication, err error) {
	if err := command.Validate(); err != nil {
		return result, err
	}
	var lease *storeapiidempotency.PostgresRequestLease
	if strings.TrimSpace(command.Idempotency.IdempotencyKey) != "" {
		lease, err = storeapiidempotency.AcquirePostgresRequest(ctx, s.apiIdempotency, command.Idempotency)
		if err != nil {
			return result, err
		}
		defer func() {
			if releaseErr := lease.Release(ctx); releaseErr != nil {
				err = errors.Join(err, fmt.Errorf("release API event publication idempotency authority: %w", releaseErr))
			}
		}()
		if completion, replay := lease.Replay(); replay {
			return runtimebus.CommittedAPIEventPublication{Completion: completion, Replay: true}, nil
		}
	}
	ctx, err = publicationCommitContext(ctx, command.Publication)
	if err != nil {
		return result, err
	}
	outcome := runPostgresEventMutationResult(ctx, s, command.RunCreation != nil || publicationNeedsCandidateHandoff(command.Publication), func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.CommittedAPIEventPublication, error) {
		var result runtimebus.CommittedAPIEventPublication
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireAPIEventLiveRunTx(txctx, tx, command.LiveRun, true); err != nil {
				return err
			}
			var plan *storedurabledata.RunCreationPlan
			if command.RunCreation != nil {
				prepared, prepareErr := storedurabledata.PrepareRunCreationTx(s.durableData, txctx, tx, *command.RunCreation, command.Publication.RunPrice)
				if prepareErr != nil {
					return prepareErr
				}
				plan = &prepared
				record := prepared.Record()
				if prepared.Replay() {
					if prepared.Failed() {
						result = runtimebus.CommittedAPIEventPublication{RunCreation: &record, Replay: true}
						return nil
					}
					completion, bindErr := bindRunCreationCompletion(command.Completion, record)
					if bindErr != nil {
						return bindErr
					}
					result = runtimebus.CommittedAPIEventPublication{Completion: completion, RunCreation: &record, Replay: true}
					if lease != nil {
						return storeapiidempotency.StorePostgresCompletionTx(txctx, lease, tx, completion)
					}
					return nil
				}
				if prepared.Failed() {
					result = runtimebus.CommittedAPIEventPublication{RunCreation: &record}
					if command.RunCreation.PublicationID != "" {
						return storedurabledata.StoreFeedPublicationCompletionTx(s.durableData, txctx, tx, command.RunCreation.PublicationID, command.Idempotency, apiidempotency.Completion{})
					}
					return nil
				}
				if commitErr := storedurabledata.CommitRunCreationImportsTx(s.durableData, txctx, tx, plan); commitErr != nil {
					return commitErr
				}
			}
			committed, commitErr := commitPublicationTx(txctx, attempt, s, command.Publication)
			if commitErr != nil {
				return commitErr
			}
			completion := command.Completion
			result = runtimebus.CommittedAPIEventPublication{Publication: committed, Completion: completion}
			if plan != nil {
				if committed.AppendOutcome != runtimebus.EventAppendInserted {
					return fmt.Errorf("run creation event was already committed without its permanent parent receipt")
				}
				var status string
				if err := tx.QueryRowContext(txctx, `SELECT status FROM runs WHERE run_id = $1::uuid`, command.RunCreation.RunID).Scan(&status); err != nil {
					return fmt.Errorf("load created run for data pins: %w", err)
				}
				record, completeErr := storedurabledata.CompleteRunCreationTx(s.durableData, txctx, tx, plan, command.RunCreation.EventID, status)
				if completeErr != nil {
					return completeErr
				}
				if err := commitRunCreationFeedsTx(txctx, tx, plan, s.PipelinePostgresOwner); err != nil {
					return err
				}
				if err := recordDeploymentRunFeedFactsTx(txctx, tx, attempt, plan.DeploymentFeeds()); err != nil {
					return err
				}
				completion, completeErr = bindRunCreationCompletion(completion, record)
				if completeErr != nil {
					return completeErr
				}
				result.Completion = completion
				result.RunCreation = &record
				if command.RunCreation.PublicationID != "" {
					if err := storedurabledata.StoreFeedPublicationCompletionTx(s.durableData, txctx, tx, command.RunCreation.PublicationID, command.Idempotency, completion); err != nil {
						return err
					}
				}
			}
			if lease != nil {
				return storeapiidempotency.StorePostgresCompletionTx(txctx, lease, tx, result.Completion)
			}
			return nil
		})
		return result, err
	})
	var acknowledged bool
	result, acknowledged = outcome.Value()
	recordRolledBackAPIConstruction(&result, acknowledged, outcome.Phase(), outcome.Err())
	return s.finishPostgresAPIEventPublication(ctx, command.Publication, result, acknowledged, outcome.Err())
}

func (s *EventPostgresOwner) finishPostgresAPIEventPublication(ctx context.Context, publication runtimebus.PublicationCommand, result runtimebus.CommittedAPIEventPublication, acknowledged bool, outcomeErr error) (runtimebus.CommittedAPIEventPublication, error) {
	if !acknowledged {
		return result, classifyPublicationFailure(ctx, s, publication, outcomeErr)
	}
	result.Acknowledged = true
	result.Publication = result.Publication.WithCommitAcknowledgment()
	return result, errors.Join(outcomeErr, result.Validate(), s.publishChannelChanges(acknowledged, result.Publication.ChannelCardsChanged()))
}

func (s *EventSQLiteOwner) CommitAPIEventPublication(ctx context.Context, command runtimebus.APIEventPublicationCommand) (result runtimebus.CommittedAPIEventPublication, err error) {
	if err := command.Validate(); err != nil {
		return result, err
	}
	var lease *storeapiidempotency.SQLiteRequestLease
	if strings.TrimSpace(command.Idempotency.IdempotencyKey) != "" {
		lease, err = storeapiidempotency.AcquireSQLiteRequest(ctx, s.apiIdempotency, command.Idempotency)
		if err != nil {
			return result, err
		}
		defer lease.Release()
		if completion, replay := lease.Replay(); replay {
			return runtimebus.CommittedAPIEventPublication{Completion: completion, Replay: true}, nil
		}
	}
	ctx, err = publicationCommitContext(ctx, command.Publication)
	if err != nil {
		return result, err
	}
	outcome := runSQLiteEventMutationResult(ctx, s, "sqlite API event publication commit", command.RunCreation != nil || publicationNeedsCandidateHandoff(command.Publication), func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.CommittedAPIEventPublication, error) {
		var result runtimebus.CommittedAPIEventPublication
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireAPIEventLiveRunTx(txctx, tx, command.LiveRun, false); err != nil {
				return err
			}
			var plan *storedurabledata.RunCreationPlan
			if command.RunCreation != nil {
				prepared, prepareErr := storedurabledata.PrepareRunCreationTx(s.durableData, txctx, tx, *command.RunCreation, command.Publication.RunPrice)
				if prepareErr != nil {
					return prepareErr
				}
				plan = &prepared
				record := prepared.Record()
				if prepared.Replay() {
					if prepared.Failed() {
						result = runtimebus.CommittedAPIEventPublication{RunCreation: &record, Replay: true}
						return nil
					}
					completion, bindErr := bindRunCreationCompletion(command.Completion, record)
					if bindErr != nil {
						return bindErr
					}
					result = runtimebus.CommittedAPIEventPublication{Completion: completion, RunCreation: &record, Replay: true}
					if lease != nil {
						return storeapiidempotency.StoreSQLiteCompletionTx(txctx, lease, tx, completion)
					}
					return nil
				}
				if prepared.Failed() {
					result = runtimebus.CommittedAPIEventPublication{RunCreation: &record}
					if command.RunCreation.PublicationID != "" {
						return storedurabledata.StoreFeedPublicationCompletionTx(s.durableData, txctx, tx, command.RunCreation.PublicationID, command.Idempotency, apiidempotency.Completion{})
					}
					return nil
				}
				if commitErr := storedurabledata.CommitRunCreationImportsTx(s.durableData, txctx, tx, plan); commitErr != nil {
					return commitErr
				}
			}
			committed, commitErr := commitPublicationTx(txctx, attempt, s, command.Publication)
			if commitErr != nil {
				return commitErr
			}
			completion := command.Completion
			result = runtimebus.CommittedAPIEventPublication{Publication: committed, Completion: completion}
			if plan != nil {
				if committed.AppendOutcome != runtimebus.EventAppendInserted {
					return fmt.Errorf("run creation event was already committed without its permanent parent receipt")
				}
				var status string
				if err := tx.QueryRowContext(txctx, `SELECT status FROM runs WHERE run_id = ?`, command.RunCreation.RunID).Scan(&status); err != nil {
					return fmt.Errorf("load created run for data pins: %w", err)
				}
				record, completeErr := storedurabledata.CompleteRunCreationTx(s.durableData, txctx, tx, plan, command.RunCreation.EventID, status)
				if completeErr != nil {
					return completeErr
				}
				if err := commitRunCreationFeedsTx(txctx, tx, plan, s.PipelineSQLiteOwner); err != nil {
					return err
				}
				if err := recordDeploymentRunFeedFactsTx(txctx, tx, attempt, plan.DeploymentFeeds()); err != nil {
					return err
				}
				completion, completeErr = bindRunCreationCompletion(completion, record)
				if completeErr != nil {
					return completeErr
				}
				result.Completion = completion
				result.RunCreation = &record
				if command.RunCreation.PublicationID != "" {
					if err := storedurabledata.StoreFeedPublicationCompletionTx(s.durableData, txctx, tx, command.RunCreation.PublicationID, command.Idempotency, completion); err != nil {
						return err
					}
				}
			}
			if lease != nil {
				return storeapiidempotency.StoreSQLiteCompletionTx(txctx, lease, tx, result.Completion)
			}
			return nil
		})
		return result, err
	})
	var acknowledged bool
	result, acknowledged = outcome.Value()
	recordRolledBackAPIConstruction(&result, acknowledged, outcome.Phase(), outcome.Err())
	if !acknowledged {
		return result, classifyPublicationFailure(ctx, s, command.Publication, outcome.Err())
	}
	result.Acknowledged = true
	result.Publication = result.Publication.WithCommitAcknowledgment()
	return result, errors.Join(outcome.Err(), result.Validate(), s.publishChannelChanges(acknowledged, result.Publication.ChannelCardsChanged()))
}

func bindRunCreationCompletion(completion apiidempotency.Completion, record runtimedata.RunCreationOperationRecord) (apiidempotency.Completion, error) {
	if err := record.Validate(); err != nil {
		return apiidempotency.Completion{}, fmt.Errorf("cannot bind contradictory run creation: %w", err)
	}
	if record.Summary.Outcome != "created" {
		return apiidempotency.Completion{}, fmt.Errorf("cannot bind failed run creation to success completion")
	}
	var response map[string]any
	if err := json.Unmarshal(completion.Response, &response); err != nil || response == nil {
		return apiidempotency.Completion{}, fmt.Errorf("decode run creation API completion")
	}
	response["data_binding"] = record.Binding
	response["deployment_feed_ids"] = record.DeploymentFeedIDs()
	if record.Summary.PublicationID != "" {
		response["publication_id"] = record.Summary.PublicationID
	}
	raw, err := canonicaljson.Bytes(response)
	if err != nil {
		return apiidempotency.Completion{}, err
	}
	completion.Response = raw
	return completion, nil
}

func commitPublicationTx(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	store eventCommitTxStore,
	command runtimebus.PublicationCommand,
) (runtimebus.CommittedPublication, error) {
	if attempt == nil {
		return runtimebus.CommittedPublication{}, fmt.Errorf("publication commit requires a mutation attempt")
	}
	if err := command.Validate(); err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	return commitValidatedPublicationTx(ctx, attempt, store, command)
}

func commitValidatedPublicationTx(
	ctx context.Context, attempt *mutationprotocol.Attempt, store eventCommitTxStore, command runtimebus.PublicationCommand,
) (runtimebus.CommittedPublication, error) {
	var result runtimebus.CommittedPublication
	err := attempt.WithSQL(ctx, func(txctx context.Context, tx *sql.Tx) error {
		var writeErr error
		result, writeErr = commitValidatedPublicationSQL(txctx, tx, attempt, store, command)
		return writeErr
	})
	return result, err
}

func commitValidatedPublicationSQL(
	ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, store eventCommitTxStore, command runtimebus.PublicationCommand,
) (runtimebus.CommittedPublication, error) {
	if command.HasAuthorScope {
		ctx = runtimeauthoractivity.WithScope(ctx, command.AuthorScope)
	}
	ctx = runtimeauthoractivity.WithoutResolvedEventDescriptor(ctx)
	if command.HasAuthorDescriptor {
		scope, ok := runtimeauthoractivity.ScopeFromContext(ctx)
		if !ok || scope.Kind != runtimeauthoractivity.ScopeBundle {
			return runtimebus.CommittedPublication{}, fmt.Errorf("publication author descriptor requires exact bundle scope")
		}
		var err error
		ctx, err = runtimeauthoractivity.WithResolvedEventDescriptor(ctx, scope, command.AuthorDescriptor)
		if err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	request := command.Commit
	if err := preparePublicationCompletionAwait(ctx, attempt, store, request); err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	committer := sqlPublishCommitter{attempt: attempt, store: store}
	creationAlreadyCommitted := false
	var err error
	if command.DynamicFlowCreation != nil {
		if _, err := store.RequireActiveSourceTx(ctx, tx, request.Event.Event().RunID()); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	if err := store.LockWorkflowPublicationTx(ctx, tx, command); err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	if command.DynamicFlowCreation != nil {
		creationAlreadyCommitted, err = store.PrepareDynamicFlowCreationOccurrenceCommitTx(ctx, tx, *command.DynamicFlowCreation)
		if err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	scope := publicationLiveScope(command)
	if !scope.Empty() {
		if err := scope.Validate(); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	outcome, err := store.appendAdmittedEventTxOutcome(ctx, attempt, request.Event, request.RouteSettlement, scope)
	if err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	result := runtimebus.CommittedPublication{AppendOutcome: outcome}
	if command.StageFeedback != nil {
		receipt, err := store.CaptureWorkflowPublicationStageTx(ctx, tx, request.Event.Event(), *command.StageFeedback, outcome == runtimebus.EventAppendExactDuplicate)
		if err != nil {
			return runtimebus.CommittedPublication{}, err
		}
		result.AcceptedStage = &receipt
	}
	if outcome == runtimebus.EventAppendExactDuplicate {
		return commitExactDuplicatePublicationSQL(ctx, attempt, store, command, creationAlreadyCommitted, result)
	}
	if outcome != runtimebus.EventAppendInserted {
		return runtimebus.CommittedPublication{}, fmt.Errorf("publication commit returned invalid append outcome")
	}
	if originals := request.ReplayOriginals(); len(originals) != 0 {
		if err := store.ReplaceReplayRetriesTx(ctx, attempt, originals); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	if request.Event.RunDisposition() == events.AdmittedRunCreateAuthorized {
		if err := requestStandalonePublicationCompletion(ctx, tx, attempt, store.standaloneCompletionOwner(), request.Event.Event().ID(), request.Event.Event().RunID()); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	if command.DynamicFlowCreation != nil && creationAlreadyCommitted {
		return runtimebus.CommittedPublication{}, fmt.Errorf("dynamic flow readiness is complete without its creation event")
	}
	result.Activations, err = store.CommitFlowInstanceActivationsTx(ctx, attempt, command.Activations)
	if err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	result.DeliveryHandoffs, err = committer.commitInitialSideEffectEvidence(ctx, request, true)
	if err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	if command.DynamicFlowCreation != nil {
		if err := store.MarkDynamicFlowCreationOccurrenceCommittedTx(ctx, tx, *command.DynamicFlowCreation); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	return result, nil
}

func preparePublicationCompletionAwait(ctx context.Context, attempt *mutationprotocol.Attempt, store eventCommitTxStore, request runtimebus.CommitPublishRequest) error {
	if request.CompletionAwait == nil {
		return nil
	}
	return store.prepareCompletionAwaitTx(ctx, attempt, request.CompletionAwait.Attempt)
}

func commitExactDuplicatePublicationSQL(ctx context.Context, attempt *mutationprotocol.Attempt, store eventCommitTxStore, command runtimebus.PublicationCommand, creationAlreadyCommitted bool, result runtimebus.CommittedPublication) (runtimebus.CommittedPublication, error) {
	request := command.Commit
	if request.CompletionAwait != nil {
		if err := store.completionAwaitReplyTx(ctx, attempt, request.ReplyCreations[0], *request.CompletionAwait, true); err != nil {
			return runtimebus.CommittedPublication{}, err
		}
	}
	if command.DynamicFlowCreation != nil && !creationAlreadyCommitted {
		return runtimebus.CommittedPublication{}, fmt.Errorf("dynamic flow creation event exists before readiness completion")
	}
	var err error
	result.Activations, err = store.CommitFlowInstanceActivationsTx(ctx, attempt, command.Activations)
	if err != nil {
		return runtimebus.CommittedPublication{}, err
	}
	return result, nil
}

func requireAPIEventLiveRunTx(ctx context.Context, tx *sql.Tx, expected *runlifecycle.LiveRun, postgres bool) error {
	if expected == nil {
		return nil
	}
	live, found, err := storerunlifecycle.LiveRunForTargetTx(ctx, tx, expected.RunID, postgres)
	if err != nil {
		return err
	}
	if !found || live.RunID != expected.RunID || live.Scope != expected.Scope || !live.Source.Matches(expected.Source) {
		return runtimebus.ErrAPIEventLiveRunChanged
	}
	return nil
}

func publicationLiveScope(command runtimebus.PublicationCommand) runlifecycle.LiveRunScope {
	if command.Commit.Event.RunDisposition() == events.AdmittedRunCreateAuthorized && command.Commit.Event.Event().ExecutionMode() == executionmode.Live {
		for _, activation := range command.Activations {
			if activation.Identity.EntityID == command.Commit.Event.Event().RunID() {
				return runlifecycle.LiveRunScope{FlowPath: activation.Identity.TemplateID}
			}
		}
	}
	return runlifecycle.LiveRunScope{}
}

// A queued existing-run publication writes durable event/delivery evidence but
// cannot request an executable completion candidate in this transaction.
func publicationNeedsCandidateHandoff(command runtimebus.PublicationCommand) bool {
	return command.Commit.Event.RunDisposition() == events.AdmittedRunCreateAuthorized ||
		len(command.Activations) != 0 || command.DynamicFlowCreation != nil
}

func inboundNeedsCandidateHandoff(publications []runtimebus.PublicationCommand) bool {
	for _, publication := range publications {
		if publicationNeedsCandidateHandoff(publication) {
			return true
		}
	}
	return false
}

type publicationRunCreationFailure struct{ cause error }

func (e *publicationRunCreationFailure) Error() string { return e.cause.Error() }
func (e *publicationRunCreationFailure) Unwrap() error { return e.cause }

func classifyPublicationFailure(ctx context.Context, store eventCommitTxStore, command runtimebus.PublicationCommand, err error) error {
	return classifyRunCreationFailure(ctx, store, publicationLiveScope(command), command.Commit.Event.Event().RunID(), err)
}

func classifyRunCreationFailure(ctx context.Context, store eventCommitTxStore, scope runlifecycle.LiveRunScope, runID string, err error) error {
	var creation *publicationRunCreationFailure
	if !errors.As(err, &creation) {
		return err
	}
	return store.ClassifyLiveRunCreationFailure(ctx, scope, runID, err)
}

func (s *EventPostgresOwner) CommitPublicationTx(ctx context.Context, attempt *mutationprotocol.Attempt, command runtimebus.PublicationCommand) (runtimebus.CommittedPublication, error) {
	return commitPublicationTx(ctx, attempt, s, command)
}

func (s *EventSQLiteOwner) CommitPublicationTx(ctx context.Context, attempt *mutationprotocol.Attempt, command runtimebus.PublicationCommand) (runtimebus.CommittedPublication, error) {
	return commitPublicationTx(ctx, attempt, s, command)
}

func (s *EventPostgresOwner) CommitPublication(ctx context.Context, command runtimebus.PublicationCommand) (runtimebus.CommittedPublication, error) {
	result, err := commitPublication(ctx, s, func(ctx context.Context, fn func(context.Context, *mutationprotocol.Attempt) (runtimebus.CommittedPublication, error)) mutationprotocol.Result[runtimebus.CommittedPublication] {
		return runPostgresEventMutationResult(ctx, s, publicationNeedsCandidateHandoff(command), fn)
	}, command)
	return result, errors.Join(err, s.publishChannelChanges(result.Acknowledged, result.ChannelCardsChanged()))
}

func (s *EventSQLiteOwner) CommitPublication(ctx context.Context, command runtimebus.PublicationCommand) (runtimebus.CommittedPublication, error) {
	result, err := commitPublication(ctx, s, func(ctx context.Context, fn func(context.Context, *mutationprotocol.Attempt) (runtimebus.CommittedPublication, error)) mutationprotocol.Result[runtimebus.CommittedPublication] {
		return runSQLiteEventMutationResult(ctx, s, "sqlite publication commit", publicationNeedsCandidateHandoff(command), fn)
	}, command)
	return result, errors.Join(err, s.publishChannelChanges(result.Acknowledged, result.ChannelCardsChanged()))
}

func commitRuntimeLogEventTx(ctx context.Context, store eventCommitTxStore, attempt *mutationprotocol.Attempt, admitted events.AdmittedEvent) (runtimebus.EventAppendOutcome, error) {
	if attempt == nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("runtime-log mutation attempt is required")
	}
	if err := events.ValidateNamedEvent(admitted, events.EventAdmissionDiagnosticDirect, events.EventTypePlatformRuntimeLog); err != nil {
		return runtimebus.EventAppendOutcomeUnknown, fmt.Errorf("runtime-log operation: %w", err)
	}
	settlement, err := events.NewNoDeliverySettlement(events.EventWriteRuntimeLogDirect, events.NoDeliveryNoSubscriberByDesign, events.ConnectEvaluationLedger{})
	if err != nil {
		return runtimebus.EventAppendOutcomeUnknown, err
	}
	return store.appendAdmittedEventTxOutcome(ctx, attempt, admitted, settlement, runlifecycle.LiveRunScope{})
}

func (s *EventPostgresOwner) CommitRuntimeLogEvent(ctx context.Context, admitted events.AdmittedEvent) (runtimebus.EventAppendOutcome, error) {
	return runPostgresEventMutation(ctx, s, false, func(ctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.EventAppendOutcome, error) {
		return commitRuntimeLogEventTx(ctx, s, attempt, admitted)
	})
}

func (s *EventSQLiteOwner) CommitRuntimeLogEvent(ctx context.Context, admitted events.AdmittedEvent) (runtimebus.EventAppendOutcome, error) {
	return runSQLiteEventMutation(ctx, s, "sqlite runtime-log event commit", false, func(ctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.EventAppendOutcome, error) {
		return commitRuntimeLogEventTx(ctx, s, attempt, admitted)
	})
}
