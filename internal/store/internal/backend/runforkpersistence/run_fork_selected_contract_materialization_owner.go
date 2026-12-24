package runforkpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkreadiness"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/scenarioexecution"
	"github.com/division-sh/swarm/internal/sourceartifact"
	storedelivery "github.com/division-sh/swarm/internal/store/internal/backend/delivery"
	"github.com/division-sh/swarm/internal/store/internal/backend/eventrecord"
	eventrecordpostgres "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	eventrecordsqlite "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	runforkrevision "github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	privaterunlifecycle "github.com/division-sh/swarm/internal/store/internal/backend/runlifecycle"
	"github.com/division-sh/swarm/internal/store/internal/backend/runstate"
	"github.com/division-sh/swarm/internal/store/internal/backend/scenarioexecutionpersistence"
	storedurabledata "github.com/division-sh/swarm/internal/store/internal/durabledata"
	"github.com/google/uuid"
)

// runForkSelectedContractMaterializationPort is deliberately operation-specific.
// It exposes persistence mechanics while the materialization lifecycle executes
// once in materializeRunForkForSelectedContractExecution.
type runForkSelectedContractMaterializationPort struct {
	postgres              bool
	requireCurrent        func() error
	runMutation           func(context.Context, func(context.Context, *sql.Tx, *mutationprotocol.Attempt) error) (bool, error)
	plan                  func(context.Context, *sql.Tx, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
	deliveries            *storedelivery.Adapter
	loadSource            func(context.Context, *sql.Tx, string) (runtimecorrelation.SourceArtifactFact, error)
	activeForkSource      func(context.Context, *sql.Tx, string) (runtimecorrelation.SourceArtifactFact, error)
	admitProfile          func(context.Context, *sql.Tx, string, scenarioexecution.EffectiveSourceIdentity, runtimecorrelation.SourceArtifactFact) (scenarioexecution.Profile, bool, error)
	loadSnapshot          runForkLifecycleSnapshotLoader
	requireProfile        func(context.Context, *sql.Tx, string, scenarioexecution.Profile, bool) error
	durableData           *storedurabledata.Owner
	insertRun             func(context.Context, *mutationprotocol.Attempt, string, string, runfork.RunForkPoint, time.Time, runtimecorrelation.SourceArtifactFact, sourceartifact.RootAdmission) error
	ensureProfile         func(context.Context, *sql.Tx, string, scenarioexecution.Profile, time.Time) error
	materializeEntity     func(context.Context, *sql.Tx, *mutationprotocol.Attempt, activeRunSourceOwnerFunc, string, contracts.BundleIdentity, runfork.RunForkPlan, runfork.RunForkEntityState, runForkEntityMetadata, time.Time, *privaterunlifecycle.ChannelCardChanges) error
	publishChannelChanges func(bool, bool) error
	materializeBarriers   runForkFanOutBarrierOwner
	workflowTimers        runForkWorkflowTimerMaterializationOwner
	arrivalSchedules      runForkArrivalJoinMaterializationOwner
	replies               runForkReplyContextOwner
	humanTasks            runForkDecisionMaterializer
	now                   func() time.Time
}

type runForkSelectedContractMaterializationMode uint8

const (
	runForkSelectedContractMaterialize runForkSelectedContractMaterializationMode = iota + 1
	runForkSelectedContractRequireExisting
)

func materializeRunForkForSelectedContractExecution(ctx context.Context, req runforkreadiness.MaterializeRequest, port runForkSelectedContractMaterializationPort, mode runForkSelectedContractMaterializationMode, requiredForkRunID string) (materialization runfork.RunForkMaterialization, err error) {
	switch mode {
	case runForkSelectedContractMaterialize:
		if requiredForkRunID != "" {
			return runfork.RunForkMaterialization{}, fmt.Errorf("fresh selected materialization cannot require an existing child")
		}
	case runForkSelectedContractRequireExisting:
		id, err := uuid.Parse(requiredForkRunID)
		if err != nil || id == uuid.Nil || id.String() != requiredForkRunID {
			return runfork.RunForkMaterialization{}, fmt.Errorf("selected materialization readback requires an exact existing child UUID")
		}
		if req.ForkOperation != nil {
			return runfork.RunForkMaterialization{}, fmt.Errorf("selected materialization readback cannot bind a fork operation")
		}
	default:
		return runfork.RunForkMaterialization{}, fmt.Errorf("selected materialization requires an exact operation mode")
	}
	if port.requireCurrent == nil || port.runMutation == nil || port.plan == nil ||
		port.deliveries == nil || port.loadSource == nil || port.activeForkSource == nil || port.admitProfile == nil || port.loadSnapshot == nil ||
		port.requireProfile == nil || port.durableData == nil || port.insertRun == nil || port.ensureProfile == nil ||
		port.materializeEntity == nil || port.materializeBarriers == nil || port.workflowTimers == nil || port.arrivalSchedules == nil || port.replies == nil || port.humanTasks == nil || port.now == nil {
		return runfork.RunForkMaterialization{}, fmt.Errorf("selected-contract fork materialization operations are incomplete")
	}
	if err := port.requireCurrent(); err != nil {
		return runfork.RunForkMaterialization{}, err
	}
	selection, err := normalizeRunForkSelectedContractSelection(req.ContractSelection)
	if err != nil {
		return runfork.RunForkMaterialization{}, err
	}
	var refusal *runfork.RunForkMaterialization
	var replay *selectedForkOperationReplay
	if err := req.Preparation.ForkPoint.Validate(); err != nil {
		return runfork.RunForkMaterialization{}, err
	}
	forkRunID := requiredForkRunID
	if mode == runForkSelectedContractMaterialize {
		if req.Preparation.ForkPoint.Kind != runfork.RunForkPointEvent && req.ForkOperation == nil {
			return runfork.RunForkMaterialization{}, fmt.Errorf("non-event fork point requires a durable invocation")
		}
		forkRunID = uuid.NewString()
	}

	var changes privaterunlifecycle.ChannelCardChanges
	committed, err := port.runMutation(ctx, func(txctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt) error {
		changes = privaterunlifecycle.ChannelCardChanges{}
		materialization = runfork.RunForkMaterialization{}
		refusal = nil
		replay = nil
		if err := proveSelectedPreparationForMutationTx(txctx, tx, req.Preparation, !port.postgres); err != nil {
			return err
		}
		if mode == runForkSelectedContractMaterialize {
			if err := requireFreshForkOperationTx(txctx, tx, req.ForkOperation, port.postgres); err != nil {
				errors.As(err, &replay)
				return err
			}
		}
		sourceRunID := strings.TrimSpace(req.SourceRunID)
		sourceSnapshot, err := port.loadSnapshot(txctx, tx, sourceRunID)
		if err != nil {
			return err
		}
		if err := admitSelectedForkSource(sourceRunID, sourceSnapshot); err != nil {
			return err
		}
		if req.RequirePausedSource {
			parked, err := runstate.DispatchParked(txctx, tx, port.postgres, sourceRunID)
			if err != nil {
				return fmt.Errorf("read live fork source pause at materialization: %w", err)
			}
			if !parked {
				return fmt.Errorf("live fork source %s is not paused at materialization", sourceRunID)
			}
		}
		point := req.Preparation.ForkPoint
		forkOperation, err := bindResolvedForkOperation(req.ForkOperation, point)
		if err != nil {
			return err
		}
		planRequest := runfork.RunForkPlanRequest{
			SourceRunID: sourceRunID, At: strings.TrimSpace(req.At), ResolvedPoint: &point,
			AtStart: point.Kind == runfork.RunForkPointRunStart,
		}
		if forkOperation != nil {
			planRequest.PublicationID = forkOperation.PublicationID
		}
		plan, err := port.plan(txctx, tx, planRequest)
		if err != nil {
			return err
		}
		fingerprint, err := runfork.SelectedPreparationPlanFingerprint(plan, req.FrontierAdmission, req.RecipientPlanning, req.Preparation.DeclarationPlanFingerprint)
		if err != nil {
			return err
		}
		if req.Preparation.SourceRunID != plan.SourceRunID || req.Preparation.ForkPoint != plan.ForkPoint ||
			req.Preparation.ForkEventID != plan.ForkPoint.EventID ||
			req.Preparation.Coordinates.BundleHash != req.SourceArtifactFact.BundleHash() || fingerprint != req.Preparation.Coordinates.AdmittedPlanFingerprint {
			return fmt.Errorf("selected preparation differs from transaction's fixed admitted plan [source_run_equal=%t fork_point_equal=%t timestamp_representation_equal=%t timestamp_instant_equal=%t fork_event_equal=%t bundle_equal=%t plan_fingerprint_equal=%t]",
				req.Preparation.SourceRunID == plan.SourceRunID,
				req.Preparation.ForkPoint == plan.ForkPoint,
				req.Preparation.ForkPoint.Timestamp == plan.ForkPoint.Timestamp,
				req.Preparation.ForkPoint.Timestamp.Equal(plan.ForkPoint.Timestamp),
				req.Preparation.ForkEventID == plan.ForkPoint.EventID,
				req.Preparation.Coordinates.BundleHash == req.SourceArtifactFact.BundleHash(),
				fingerprint == req.Preparation.Coordinates.AdmittedPlanFingerprint)
		}
		sourceFingerprint, err := runfork.SelectedPreparationSourceFingerprint(req.EffectiveSourceIdentity)
		if err != nil || sourceFingerprint != req.Preparation.Coordinates.SourceFingerprint {
			return fmt.Errorf("selected preparation differs from transaction's effective source")
		}
		replayAdmission, err := runfork.RunForkSelectedContractReplayResumeAdmission(plan)
		if err != nil {
			return err
		}
		routeRecovery, err := prepareRunForkSelectedContractRouteResolution(plan, forkRunID, selection, req.FrontierAdmission, req.RouteTopology, req.RecipientPlanning)
		if err != nil {
			return err
		}
		blockers, err := runForkSelectedMaterializationBlockers(plan, forkRunID, replayAdmission)
		if err != nil {
			return err
		}
		if len(blockers) > 0 {
			blocked := runfork.RunForkMaterialization{
				SourceRunID: plan.SourceRunID, ForkPoint: plan.ForkPoint, ExecutionReady: false,
				ReplayResumeAdmission: replayAdmission, UnsupportedBlockers: blockers, DeliveryResumeBlocked: true,
			}
			refusal = &blocked
			return fmt.Errorf("selected-contract fork execution materialization blocked: %s", runForkBlockerCodes(blockers))
		}
		if err := ensureRunForkActivationNoForkReplayState(txctx, tx, port.deliveries, forkRunID, false); err != nil {
			return err
		}
		source := runForkSourceOwnerFunc(func(ctx context.Context, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return port.loadSource(ctx, tx, runID)
		})
		identity, err := resolveRunForkBundleInsertIdentity(txctx, source, plan.SourceRunID, req.SourceArtifactFact, req.RootAdmission)
		if err != nil {
			return fmt.Errorf("resolve selected-contract fork bundle identity: %w", err)
		}
		if err := requireForkOperationMaterializationRequest(forkOperation, plan.SourceRunID, plan.ForkPoint, identity.RootAdmission, selection, req.DataPinOverrides); err != nil {
			return err
		}
		originalSource := runForkSourceOwnerFunc(func(readctx context.Context, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			if err := req.OriginalRootAdmission.Validate(); err != nil {
				return runtimecorrelation.SourceArtifactFact{}, fmt.Errorf("original fan-out root admission: %w", err)
			}
			fact, err := runtimecorrelation.NewSourceArtifactFact(req.OriginalRootAdmission.BundleHash())
			if err != nil {
				return runtimecorrelation.SourceArtifactFact{}, err
			}
			readctx = runtimecorrelation.WithRootAdmission(runtimecorrelation.WithSourceArtifactFact(readctx, fact), req.OriginalRootAdmission)
			return source.LoadRunSource(readctx, runID)
		})
		if err := requireOriginalFanOutCarriage(txctx, originalSource, plan, req.OriginalLoopCarriage); err != nil {
			return err
		}
		plan.OriginalConnectPlans = req.OriginalConnectPlans
		fanOutPlanRefs, err := resolveRunForkFanOutPlanRefs(plan, identity.SourceArtifactFact.BundleHash(), req.SelectedFanOutPlans)
		if err != nil {
			return err
		}
		scenarioProfile, sourceProfiled, err := port.admitProfile(txctx, tx, plan.SourceRunID, req.EffectiveSourceIdentity, identity.SourceArtifactFact)
		if err != nil {
			return err
		}
		sourceModes, err := selectedContractWorkflowSourceModes(txctx, tx, port.postgres, plan, req.FrontierAdmission)
		if err != nil {
			return err
		}
		if err := req.Readiness.ValidateAgainst(runforkreadiness.Binding{
			Plan: plan, ContractSelection: selection, SourceArtifactFact: identity.SourceArtifactFact,
			EffectiveSourceIdentity: req.EffectiveSourceIdentity,
			FrontierAdmission:       req.FrontierAdmission, RecipientPlanning: req.RecipientPlanning, SourceModes: sourceModes,
		}); err != nil {
			return err
		}
		if err := req.Readiness.ValidatePreparation(req.Preparation); err != nil {
			return err
		}
		target, err := req.Readiness.ExecutionIdentity()
		if err != nil {
			return err
		}
		projection, err := req.Readiness.Projection()
		if err != nil {
			return err
		}
		workflowStates, err := selectedContractAdmittedWorkflowStates(txctx, tx, plan, forkRunID, req.Readiness, projection)
		if err != nil {
			return err
		}
		existing, found, err := loadExactRunForkMaterialization(txctx, port.loadSnapshot, tx, port.postgres, forkRunID, plan, identity, &selection)
		if err != nil {
			return err
		}
		if mode == runForkSelectedContractRequireExisting && !found {
			return &runtimerunlifecycle.RunNotFoundError{RunID: forkRunID}
		}
		if found {
			if mode == runForkSelectedContractMaterialize && forkOperation != nil {
				binding, err := loadRunForkSelectedContractBinding(txctx, tx, forkRunID)
				if err != nil {
					return err
				}
				if _, _, err := bindForkOperationTx(txctx, tx, *forkOperation, forkRunID, binding.BindingID, port.postgres); err != nil {
					return err
				}
			}
			if err := port.requireProfile(txctx, tx, forkRunID, scenarioProfile, sourceProfiled); err != nil {
				return err
			}
			existing.AgentTopologies = nil
			for _, state := range workflowStates {
				topologies, err := requireSelectedContractWorkflowState(txctx, tx, port.postgres, identity.SourceArtifactFact, state)
				if err != nil {
					return err
				}
				existing.AgentTopologies = append(existing.AgentTopologies, topologies...)
			}
			pins, err := storedurabledata.MaterializeForkPinsTx(port.durableData, txctx, tx, plan.SourceRunID, forkRunID, identity.SourceArtifactFact.BundleHash(), req.DataPinOverrides, true, time.Time{})
			if err != nil {
				return err
			}
			if err := requireForkResourceSourcePinAgreement(txctx, tx, port.durableData, plan, pins); err != nil {
				return err
			}
			if err := requireExactMaterializedRunForkFanOut(txctx, tx, port.postgres, port.postgres, forkRunID, plan, fanOutPlanRefs, req.OriginalLoopCarriage, identity.SourceArtifactFact.BundleHash(), port.durableData, pins); err != nil {
				return err
			}
			snapshot, err := port.loadSnapshot(txctx, tx, forkRunID)
			if err != nil {
				return err
			}
			replayAdmission, err = requireMaterializedRunForkTimerHistory(runtimecorrelation.WithRunID(txctx, forkRunID), attempt, plan,
				forkRunID, req.Readiness, port.workflowTimers, port.arrivalSchedules, runtimerunlifecycle.CanonicalTimestamp(snapshot.StartedAt), replayAdmission)
			if err != nil {
				return err
			}
			replayAdmission, err = requireMaterializedRunForkReplyContexts(txctx, tx, port.replies, plan, forkRunID, port.postgres, replayAdmission)
			if err != nil {
				return err
			}
			existing.DataPins = pins
			if err := tx.QueryRowContext(txctx, `SELECT COUNT(*) FROM fan_out_intents WHERE run_id=$1`, forkRunID).Scan(&existing.MaterializedFanOutCount); err != nil {
				return err
			}
			if err := validateRunForkSelectedContractRouteRecoveryAtActivation(txctx, tx, routeRecovery); err != nil {
				return err
			}
			existing.ExecutionReady = false
			existing.ReplayResumeAdmission = replayAdmission
			var allowedSourceEventIDs []string
			if mode == runForkSelectedContractRequireExisting {
				_, allowedSourceEventIDs, _, err = runfork.RunForkContractFrontierEvidenceBinding(req.FrontierAdmission)
				if err != nil {
					return err
				}
			}
			existing.UnsupportedBlockers = runForkSelectedContractExecutionPlanBlockersFromAdmission(plan, replayAdmission, allowedSourceEventIDs)
			materialization = existing
			return nil
		}

		metadata, err := loadRunForkEntityMetadata(plan)
		if err != nil {
			return err
		}
		now := runtimerunlifecycle.CanonicalTimestamp(port.now())
		txctx = runtimecorrelation.WithSourceArtifactFact(txctx, identity.SourceArtifactFact)
		forkScope, err := runtimeauthoractivity.BundleScopeForTarget(txctx, identity.SourceArtifactFact.BundleHash())
		if err != nil {
			return fmt.Errorf("resolve selected-contract fork author activity scope: %w", err)
		}
		txctx = runtimeauthoractivity.WithScope(txctx, forkScope)
		if err := port.insertRun(txctx, attempt, forkRunID, plan.SourceRunID, plan.ForkPoint, now, identity.SourceArtifactFact, identity.RootAdmission); err != nil {
			return fmt.Errorf("insert selected-contract fork run: %w", err)
		}
		pins, err := storedurabledata.MaterializeForkPinsTx(port.durableData, txctx, tx, plan.SourceRunID, forkRunID, identity.SourceArtifactFact.BundleHash(), req.DataPinOverrides, false, now)
		if err != nil {
			return err
		}
		if err := requireForkResourceSourcePinAgreement(txctx, tx, port.durableData, plan, pins); err != nil {
			return err
		}
		if sourceProfiled {
			if err := port.ensureProfile(txctx, tx, forkRunID, scenarioProfile, now); err != nil {
				return fmt.Errorf("inherit selected-contract fork scenario execution profile: %w", err)
			}
		}
		forkCtx := runtimecorrelation.WithRunID(txctx, forkRunID)
		if err := attempt.BeginInitialRunProjection(forkCtx, forkRunID); err != nil {
			return err
		}
		replayAdmission, err = materializeRunForkReplyContexts(forkCtx, tx, attempt, port.replies, plan, forkRunID, port.postgres, replayAdmission)
		if err != nil {
			return err
		}
		forkMutationSource := activeRunSourceOwnerFunc(func(ctx context.Context, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return port.activeForkSource(ctx, tx, runID)
		})
		for _, state := range workflowStates {
			config, err := selectedContractWorkflowStateConfig(state)
			if err != nil {
				return err
			}
			header, err := selectedContractHistoricalHeader(state, config, identity.SourceArtifactFact.BundleHash(), now)
			if err != nil {
				return err
			}
			meta := metadata[state.History.EntityID]
			meta.PreparedHeader = &header
			meta.RemovedArrivalRefs = state.RemovedArrivalRefs
			metadata[state.History.EntityID] = meta
		}
		orderedEntities, err := runForkEntitiesInConstructionOrder(plan.Entities)
		if err != nil {
			return err
		}
		for _, entity := range orderedEntities {
			if err := port.materializeEntity(forkCtx, tx, attempt, forkMutationSource, forkRunID, target, plan, entity, metadata[entity.EntityID], now, &changes); err != nil {
				return err
			}
		}
		historical := plan.ForkPoint.Kind != runfork.RunForkPointStateRevision || planRequest.PublicationID != ""
		if err := materializeRunForkHumanTasks(forkCtx, attempt, port.humanTasks, plan, projection, forkRunID, target, now, historical, &changes); err != nil {
			return err
		}
		if _, err := materializeRunForkWorkflowTimers(forkCtx, attempt, plan, forkRunID, req.Readiness, port.workflowTimers, now); err != nil {
			return err
		}
		if err := materializeRunForkArrivalJoinSchedules(forkCtx, attempt, plan, forkRunID, now, req.Readiness, port.arrivalSchedules); err != nil {
			return err
		}
		if err := materializeRunForkOneShotSchedules(forkCtx, attempt, plan, forkRunID, now, port.arrivalSchedules); err != nil {
			return err
		}
		replayAdmission, err = requireMaterializedRunForkTimerHistory(forkCtx, attempt, plan, forkRunID, req.Readiness, port.workflowTimers, port.arrivalSchedules, now, replayAdmission)
		if err != nil {
			return err
		}
		materializedFanOutCount, err := materializeRunForkFanOutObligations(txctx, tx, port.postgres, attempt, port.materializeBarriers, forkRunID, plan, fanOutPlanRefs, req.OriginalLoopCarriage, identity.SourceArtifactFact.BundleHash(), port.durableData, pins, now)
		if err != nil {
			return err
		}
		for _, state := range workflowStates {
			topologies, err := materializeSelectedContractWorkflowState(txctx, tx, port.postgres, identity.SourceArtifactFact, state, now)
			if err != nil {
				return err
			}
			materialization.AgentTopologies = append(materialization.AgentTopologies, topologies...)
		}
		if err := attempt.EndInitialRunProjection(forkCtx, forkRunID); err != nil {
			return err
		}
		binding, err := insertRunForkSelectedContractBinding(txctx, tx, runfork.RunForkSelectedContractBindingRequest{
			ForkRunID: forkRunID, SourceRunID: plan.SourceRunID, ForkPoint: plan.ForkPoint, ContractSelection: selection,
			TargetRootAdmission: identity.RootAdmission,
		}, now)
		if err != nil {
			return err
		}
		if forkOperation != nil {
			if _, replay, err := bindForkOperationTx(txctx, tx, *forkOperation, forkRunID, binding.BindingID, port.postgres); err != nil {
				return err
			} else if replay {
				return fmt.Errorf("new fork materialization encountered an already-bound operation")
			}
		}
		if err := insertRunForkSelectedContractRouteRecovery(txctx, tx, routeRecovery); err != nil {
			return err
		}
		materialization = runfork.RunForkMaterialization{
			SourceRunID: plan.SourceRunID, ForkRunID: forkRunID, ForkRunStatus: runfork.RunForkMaterializedStatus,
			ForkPoint: plan.ForkPoint, MaterializedEntityCount: len(plan.Entities), MaterializedFanOutCount: materializedFanOutCount, ExecutionReady: false,
			ReplayResumeAdmission: replayAdmission, SelectedContractBinding: &binding,
			UnsupportedBlockers:   runForkSelectedContractExecutionPlanBlockersFromAdmission(plan, replayAdmission, nil),
			DeliveryResumeBlocked: true, SourceRunStatusUnchanged: true, DataPins: pins,
			AgentTopologies: append([]runfork.RunForkSelectedContractAgentTopology(nil), materialization.AgentTopologies...),
		}
		return nil
	})
	if !committed {
		if refusal != nil {
			return *refusal, err
		}
		return runfork.RunForkMaterialization{}, selectedForkOperationReplayAfterAbort(ctx, committed, err, replay)
	}
	if port.publishChannelChanges != nil {
		err = errors.Join(err, port.publishChannelChanges(committed, changes.Changed))
	}
	if err != nil {
		return materialization, &selectedForkMaterializationPostCommitError{value: materialization, cause: err}
	}
	return materialization, err
}

// A complete source inventory permits only materialization. Native child
// readback, not this prospective filter, removes its execution blocker.
func runForkSelectedMaterializationBlockers(plan runfork.RunForkPlan, childRunID string, admission runfork.RunForkReplayResumeAdmission) ([]runfork.RunForkUnsupportedBlocker, error) {
	filtered, err := runForkSelectedMaterializationReplayBlockers(plan, admission)
	if err != nil {
		return nil, err
	}
	return runForkReplyProjectionBlockers(plan, childRunID, filtered)
}

func (s *RunForkPostgresOwner) InspectSelectedMaterializationReplay(ctx context.Context, plan runfork.RunForkPlan, pins *runfork.RunForkPinInspection) ([]runfork.RunForkUnsupportedBlocker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.requireCurrent(); err != nil {
		return nil, err
	}
	blockers, err := inspectSelectedMaterializationReplay(plan, pins)
	if err != nil || len(blockers) != 0 {
		return blockers, err
	}
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return inspectSelectedMaterializationSnapshot(ctx, tx, postgresDeliveryAdapter, s.durableData, plan, pins)
	})
	return blockers, err
}

func (s *RunForkSQLiteOwner) InspectSelectedMaterializationReplay(ctx context.Context, plan runfork.RunForkPlan, pins *runfork.RunForkPinInspection) ([]runfork.RunForkUnsupportedBlocker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.requireCurrent(); err != nil {
		return nil, err
	}
	blockers, err := inspectSelectedMaterializationReplay(plan, pins)
	if err != nil || len(blockers) != 0 {
		return blockers, err
	}
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return inspectSelectedMaterializationSnapshot(ctx, tx, sqliteDeliveryAdapter, s.durableData, plan, pins)
	})
	return blockers, err
}

func inspectSelectedMaterializationSnapshot(ctx context.Context, tx *sql.Tx, deliveries *storedelivery.Adapter, data *storedurabledata.Owner, plan runfork.RunForkPlan, pins *runfork.RunForkPinInspection) error {
	if err := requireSelectedSourcePostCutCouplingAbsent(ctx, tx, deliveries, plan.SourceRunID, plan.ForkPoint.Revision); err != nil {
		return err
	}
	if pins == nil {
		return nil
	}
	return storedurabledata.InspectForkPinsTx(data, ctx, tx, plan.SourceRunID, pins.TargetBundleHash, pins.Overrides)
}

func inspectSelectedMaterializationReplay(plan runfork.RunForkPlan, pins *runfork.RunForkPinInspection) ([]runfork.RunForkUnsupportedBlocker, error) {
	plan.ReplayResumeAdmission.Dispositions = slices.Clone(plan.ReplayResumeAdmission.Dispositions)
	plan.ReplayResumeAdmission.UnsupportedBlockers = slices.Clone(plan.ReplayResumeAdmission.UnsupportedBlockers)
	admission, err := runfork.RunForkSelectedContractReplayResumeAdmission(plan)
	if err != nil {
		return nil, err
	}
	// Projection only; the mutation projects and reads back its actual child.
	destination := uuid.NewString()
	for destination == plan.SourceRunID {
		destination = uuid.NewString()
	}
	blockers, err := runForkSelectedMaterializationBlockers(plan, destination, admission)
	if err == nil && pins != nil && pins.LiveAgentPreview && waitingForAgentTurn(plan, blockers) {
		// Still inspect pins and the source. After draining, the refreshed
		// plan and the actual transaction both require the full admission.
		return nil, nil
	}
	return blockers, err
}

func waitingForAgentTurn(plan runfork.RunForkPlan, blockers []runfork.RunForkUnsupportedBlocker) bool {
	if plan.ForkPoint.Kind != runfork.RunForkPointStateRevision || len(blockers) == 0 {
		return false
	}
	for _, blocker := range blockers {
		switch blocker.Code {
		case runfork.RunForkBlockerDeliveryHistoryUnproven, runfork.RunForkBlockerSessionHistoryUnproven,
			runfork.RunForkBlockerActiveTurnHistoryUnproven, runfork.RunForkBlockerConversationAuditUnproven:
		default:
			return false
		}
	}
	waiting := false
	for _, item := range plan.PendingWork {
		if item.Classification == runfork.RunForkPendingClassificationInProgress && item.SubscriberType == "agent" && item.SourceExecution.SessionBound {
			waiting = true
		} else if runfork.PendingWorkHasActiveDeliverySessionCoupling(item) {
			return false
		}
	}
	return waiting
}

func runForkSelectedMaterializationReplayBlockers(plan runfork.RunForkPlan, admission runfork.RunForkReplayResumeAdmission) ([]runfork.RunForkUnsupportedBlocker, error) {
	eligible, err := runForkTimerHistoryMaterializable(plan)
	if err != nil {
		return nil, err
	}
	blockers := runForkSelectedContractExecutionPlanBlockersFromAdmission(plan, admission, nil)
	filtered := make([]runfork.RunForkUnsupportedBlocker, 0, len(blockers))
	for _, blocker := range blockers {
		if blocker.Code == runfork.RunForkBlockerTimerHistoryUnproven && eligible {
			continue
		}
		filtered = append(filtered, blocker)
	}
	return filtered, nil
}

func selectedContractWorkflowSourceModes(ctx context.Context, tx *sql.Tx, postgres bool, plan runfork.RunForkPlan, frontier runfork.RunForkContractFrontierAdmission) (map[string]executionmode.Mode, error) {
	_, ids, _, bindingErr := runfork.RunForkContractFrontierEvidenceBinding(frontier)
	if bindingErr != nil {
		return nil, bindingErr
	}
	modes := make(map[string]executionmode.Mode, len(ids))
	if len(ids) == 0 {
		return modes, nil
	}
	physicalIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		pending, found, err := plan.PendingJoinOccurrence(id)
		if err != nil {
			return nil, err
		}
		if found {
			modes[id] = pending.Command.ExecutionMode
		} else {
			physicalIDs = append(physicalIDs, id)
		}
	}
	var records []eventrecord.Record
	var err error
	if postgres {
		records, err = eventrecordpostgres.LoadMany(ctx, tx, physicalIDs)
	} else {
		records, err = eventrecordsqlite.LoadMany(ctx, tx, physicalIDs)
	}
	if err != nil {
		return nil, fmt.Errorf("load selected-contract workflow source associations: %w", err)
	}
	for _, record := range records {
		admitted, err := record.Decode()
		if err != nil {
			return nil, fmt.Errorf("decode selected-contract workflow source association: %w", err)
		}
		event := admitted.Event()
		if event.RunID() != plan.SourceRunID {
			return nil, fmt.Errorf("selected-contract workflow source event %s belongs to another run", event.ID())
		}
		if _, duplicate := modes[event.ID()]; duplicate {
			return nil, fmt.Errorf("selected-contract workflow source event %s has duplicate records", event.ID())
		}
		modes[event.ID()] = event.ExecutionMode()
	}
	if len(modes) != len(ids) {
		return nil, fmt.Errorf("selected-contract workflow source associations require every persisted event")
	}
	return modes, nil
}

func postgresRunForkSelectedContractMaterializationPort(s *RunForkPostgresOwner) runForkSelectedContractMaterializationPort {
	return runForkSelectedContractMaterializationPort{
		postgres:       true,
		requireCurrent: s.requireRunForkSelectedContractExecutionAccess,
		runMutation: func(ctx context.Context, operation func(context.Context, *sql.Tx, *mutationprotocol.Attempt) error) (bool, error) {
			result := mutationprotocol.RunPostgresWithOptions(ctx, s.backend, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (struct{}, error) {
				return struct{}{}, attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
					return operation(txctx, tx, attempt)
				})
			})
			return result.Acknowledged(), classifyRunForkNativeResult(result)
		},
		plan: func(ctx context.Context, tx *sql.Tx, req runfork.RunForkPlanRequest) (runfork.RunForkPlan, error) {
			return planRunForkSnapshot(ctx, tx, req, runforkrevision.ValidateCompletePostgres, resolveRunForkRevisionPoint, true, s.durableData)
		},
		deliveries: postgresDeliveryAdapter,
		loadSource: func(ctx context.Context, tx *sql.Tx, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return s.RunLifecyclePostgresOwner.RequirePresentSourceTx(ctx, tx, runID)
		},
		activeForkSource: func(ctx context.Context, tx *sql.Tx, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return s.RunLifecyclePostgresOwner.RequireActiveSourceTx(ctx, tx, runID)
		},
		admitProfile: admitRunForkScenarioProfile,
		loadSnapshot: func(ctx context.Context, tx *sql.Tx, runID string) (runtimerunlifecycle.Snapshot, error) {
			return s.RunLifecyclePostgresOwner.LoadSnapshotTx(ctx, tx, runID, true)
		},
		requireProfile: requireExactRunForkScenarioProfile,
		durableData:    s.durableData,
		insertRun:      s.InsertRunForkRunTx,
		ensureProfile:  scenarioexecutionpersistence.EnsurePostgres,
		materializeEntity: func(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, source activeRunSourceOwnerFunc, forkRunID string, target contracts.BundleIdentity, plan runfork.RunForkPlan, entity runfork.RunForkEntityState, metadata runForkEntityMetadata, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
			return materializeRunForkEntityState(ctx, s.DecisionPostgresOwner, s.MaterializeRunForkProposedEffectCardsTx, true, tx, attempt, source, forkRunID, target, plan, entity, metadata, now, changes)
		},
		publishChannelChanges: s.publishChannelChanges,
		materializeBarriers:   s.PipelinePostgresOwner,
		workflowTimers:        s.PipelinePostgresOwner,
		arrivalSchedules:      s.PipelinePostgresOwner,
		replies:               s.replies,
		humanTasks:            s.DecisionPostgresOwner,
		now:                   func() time.Time { return time.Now().UTC() },
	}
}

func sqliteRunForkSelectedContractMaterializationPort(s *RunForkSQLiteOwner) runForkSelectedContractMaterializationPort {
	return runForkSelectedContractMaterializationPort{
		postgres:       false,
		requireCurrent: s.requireRunForkSelectedContractExecutionAccess,
		runMutation: func(ctx context.Context, operation func(context.Context, *sql.Tx, *mutationprotocol.Attempt) error) (bool, error) {
			if err := s.requireCurrentSchema(); err != nil {
				return false, err
			}
			result := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite selected-contract fork materialization", mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (struct{}, error) {
				return struct{}{}, attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
					return operation(txctx, tx, attempt)
				})
			})
			return result.Acknowledged(), classifyRunForkNativeResult(result)
		},
		plan: func(ctx context.Context, tx *sql.Tx, req runfork.RunForkPlanRequest) (runfork.RunForkPlan, error) {
			return planRunForkSnapshot(ctx, tx, req, runforkrevision.ValidateCompleteSQLite, resolveSQLiteRunForkRevisionPoint, false, s.durableData)
		},
		deliveries: sqliteDeliveryAdapter,
		loadSource: func(ctx context.Context, tx *sql.Tx, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return s.RunLifecycleSQLiteOwner.RequirePresentSourceTx(ctx, tx, runID)
		},
		activeForkSource: func(ctx context.Context, tx *sql.Tx, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return s.RunLifecycleSQLiteOwner.RequireActiveSourceTx(ctx, tx, runID)
		},
		admitProfile: admitSQLiteRunForkScenarioProfile,
		loadSnapshot: func(ctx context.Context, tx *sql.Tx, runID string) (runtimerunlifecycle.Snapshot, error) {
			return s.RunLifecycleSQLiteOwner.LoadSnapshotTx(ctx, tx, runID)
		},
		requireProfile: requireExactSQLiteRunForkScenarioProfile,
		durableData:    s.durableData,
		insertRun:      s.InsertRunForkRunTx,
		ensureProfile:  scenarioexecutionpersistence.EnsureSQLite,
		materializeEntity: func(ctx context.Context, tx *sql.Tx, attempt *mutationprotocol.Attempt, source activeRunSourceOwnerFunc, forkRunID string, target contracts.BundleIdentity, plan runfork.RunForkPlan, entity runfork.RunForkEntityState, metadata runForkEntityMetadata, now time.Time, changes *privaterunlifecycle.ChannelCardChanges) error {
			return materializeRunForkEntityState(ctx, s.DecisionSQLiteOwner, s.MaterializeRunForkProposedEffectCardsTx, false, tx, attempt, source, forkRunID, target, plan, entity, metadata, now, changes)
		},
		publishChannelChanges: s.publishChannelChanges,
		materializeBarriers:   s.PipelineSQLiteOwner,
		workflowTimers:        s.PipelineSQLiteOwner,
		arrivalSchedules:      s.PipelineSQLiteOwner,
		replies:               s.replies,
		humanTasks:            s.DecisionSQLiteOwner,
		now:                   s.now,
	}
}
