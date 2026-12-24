package pipelinepersistence

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimecanonicaljson "github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimemutationlog "github.com/division-sh/swarm/internal/runtime/mutationlog"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	storeentity "github.com/division-sh/swarm/internal/store/internal/backend/entityruntime"
	gaterouteadapter "github.com/division-sh/swarm/internal/store/internal/backend/gateroute"
	privatemutationlog "github.com/division-sh/swarm/internal/store/internal/backend/mutationlog"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	privaterunforkrevision "github.com/division-sh/swarm/internal/store/internal/backend/runforkrevision"
	"github.com/division-sh/swarm/internal/store/internal/backend/transactiontest"
	"github.com/division-sh/swarm/internal/store/internal/workflowheader"
)

func commitWorkflowEngineState(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	postgres bool,
	record runtimepipeline.WorkflowEngineStateRecord,
) error {
	if err := record.Validate(); err != nil {
		return err
	}
	decision, err := decideWorkflowEngineState(record.Transition)
	if err != nil {
		return err
	}
	return attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var written workflowEngineStateFact
		if postgres {
			if err := requirePostgresRunActive(ctx, tx, record.Identity.RunID); err != nil {
				return err
			}
			if record.Transition.PreservesState() {
				_, err := requireWorkflowHeaderProjection(ctx, tx, true, record, record.ExpectedRevision)
				return err
			}
			written, err = commitPostgresWorkflowEngineState(ctx, tx, record, decision)
		} else {
			if err := requireSQLiteRunActive(ctx, tx, record.Identity.RunID); err != nil {
				return err
			}
			if record.Transition.PreservesState() {
				_, err := requireWorkflowHeaderProjection(ctx, tx, false, record, record.ExpectedRevision)
				return err
			}
			written, err = commitSQLiteWorkflowEngineState(ctx, tx, record, decision)
		}
		if err != nil {
			return err
		}
		return attempt.AddFact(written.runID, privaterunforkrevision.FamilyEntityMetadata, written.entityID)
	})
}

type workflowEngineStateDecision struct {
	createState bool
	historyStep string
}

type workflowEngineStateFact struct {
	runID    string
	entityID string
}

func decideWorkflowEngineState(transition runtimepipeline.WorkflowEngineStateTransition) (workflowEngineStateDecision, error) {
	switch transition {
	case runtimepipeline.WorkflowEngineStateTransitionCreateStateAndCompanion:
		return workflowEngineStateDecision{createState: true, historyStep: "create"}, nil
	case runtimepipeline.WorkflowEngineStateTransitionUpdateStateAndCompanion:
		return workflowEngineStateDecision{historyStep: "mutate"}, nil
	case runtimepipeline.WorkflowEngineStateTransitionRestartStateAndCompanion:
		return workflowEngineStateDecision{historyStep: "restart"}, nil
	case runtimepipeline.WorkflowEngineStateTransitionPreserveStateAndCompanion:
		return workflowEngineStateDecision{}, nil
	default:
		return workflowEngineStateDecision{}, fmt.Errorf("workflow engine state requires a closed transition")
	}
}

func commitPostgresWorkflowEngineState(ctx context.Context, tx *sql.Tx, record runtimepipeline.WorkflowEngineStateRecord, decision workflowEngineStateDecision) (workflowEngineStateFact, error) {
	return commitWorkflowHeaderAndFields(ctx, tx, true, record, decision)
}

func commitSQLiteWorkflowEngineState(ctx context.Context, tx *sql.Tx, record runtimepipeline.WorkflowEngineStateRecord, decision workflowEngineStateDecision) (workflowEngineStateFact, error) {
	return commitWorkflowHeaderAndFields(ctx, tx, false, record, decision)
}

func commitWorkflowHeaderAndFields(ctx context.Context, tx *sql.Tx, postgres bool, record runtimepipeline.WorkflowEngineStateRecord, decision workflowEngineStateDecision) (workflowEngineStateFact, error) {
	if record.EntityType != "" {
		value, err := runtimecanonicaljson.Decode(record.Fields)
		if err != nil {
			return workflowEngineStateFact{}, fmt.Errorf("admit declared workflow fields: %w", err)
		}
		if value.Kind() != semanticvalue.KindObject {
			return workflowEngineStateFact{}, fmt.Errorf("declared workflow fields require a persisted JSON object")
		}
	}
	fact, err := commitWorkflowInstanceHeader(ctx, tx, postgres, record, decision.createState)
	if err != nil {
		return workflowEngineStateFact{}, err
	}
	if record.EntityType == "" {
		return fact, requireFieldlessWorkflowStateAbsent(ctx, tx, postgres, record)
	}
	var query string
	var args []any
	if decision.createState {
		query = `INSERT INTO entity_state (
			run_id, entity_id, flow_instance, entity_type, slug, name,
			fields, created_at, updated_at
		) VALUES (?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), ?, ?, ?)`
		if postgres {
			query = `INSERT INTO entity_state (
				run_id, entity_id, flow_instance, entity_type, slug, name,
				fields, created_at, updated_at
			) VALUES ($1::uuid, $2::uuid, $3, $4, NULLIF($5, ''), NULLIF($6, ''),
				$7::jsonb, $8, $9)`
		}
		args = []any{record.Identity.RunID, record.EntityID, record.Identity.Route.InstancePath, record.EntityType,
			record.Slug, record.Name, string(record.Fields), record.CreatedAt, record.UpdatedAt}
	} else {
		changed, err := workflowDataUpdateRequired(ctx, tx, postgres, record)
		if err != nil {
			return workflowEngineStateFact{}, err
		}
		if !changed {
			return fact, nil
		}
		query = `UPDATE entity_state SET slug = NULLIF(?, ''), name = NULLIF(?, ''), fields = ?,
			updated_at = ? WHERE run_id = ? AND entity_id = ? AND flow_instance = ? AND entity_type = ?`
		if postgres {
			query = `UPDATE entity_state SET slug = NULLIF($1, ''), name = NULLIF($2, ''), fields = $3::jsonb,
				updated_at = $4 WHERE run_id = $5::uuid AND entity_id = $6::uuid AND flow_instance = $7 AND entity_type = $8`
		}
		args = []any{record.Slug, record.Name, string(record.Fields), record.UpdatedAt,
			record.Identity.RunID, record.EntityID, record.Identity.Route.InstancePath, record.EntityType}
	}
	write := transactiontest.BeginEntityDataJSON(ctx, len(record.Fields))
	result, err := tx.ExecContext(ctx, query, args...)
	write.End(err)
	if err != nil {
		return workflowEngineStateFact{}, fmt.Errorf("commit declared workflow fields: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return workflowEngineStateFact{}, fmt.Errorf("read declared workflow fields commit: %w", err)
	}
	if rows != 1 {
		return workflowEngineStateFact{}, fmt.Errorf("constructed workflow %s has no required field row", record.Identity.Route.InstancePath)
	}
	return fact, nil
}

// Admission runs after the header CAS and under the original field lock. Even
// unchanged data must have an exact companion and valid independent clocks.
func workflowDataUpdateRequired(ctx context.Context, tx *sql.Tx, postgres bool, record runtimepipeline.WorkflowEngineStateRecord) (bool, error) {
	header, found, err := workflowheader.LoadForMutation(ctx, tx, postgres, record.Identity.RunID, record.EntityID, record.Identity.Route.InstancePath)
	if err != nil {
		return false, err
	}
	if !found || header.EntityType != record.EntityType {
		return false, fmt.Errorf("constructed workflow %s has no exact declared field companion", record.Identity.Route.InstancePath)
	}
	dataQuery := `SELECT COALESCE(slug,''), COALESCE(name,''), created_at, updated_at
		FROM entity_state WHERE run_id=$1 AND entity_id=$2 AND flow_instance=$3 AND entity_type=$4`
	var slug, name string
	var createdRaw, updatedRaw any
	if err := tx.QueryRowContext(ctx, dataQuery, record.Identity.RunID, record.EntityID, record.Identity.Route.InstancePath, record.EntityType).Scan(&slug, &name, &createdRaw, &updatedRaw); err != nil {
		return false, fmt.Errorf("read required declared data companion: %w", err)
	}
	createdAt, created, err := sqliteTimeValue(createdRaw)
	if err != nil {
		return false, fmt.Errorf("invalid declared data creation clock: %w", err)
	}
	if !created || createdAt.IsZero() {
		return false, fmt.Errorf("declared data creation clock is missing or zero")
	}
	updatedAt, updated, err := sqliteTimeValue(updatedRaw)
	if err != nil {
		return false, fmt.Errorf("invalid declared data update clock: %w", err)
	}
	if !updated || updatedAt.IsZero() || updatedAt.Before(createdAt) {
		return false, fmt.Errorf("declared data update clock is missing, zero or predates creation")
	}
	before, err := storeentity.DecodeJSONMap(header.Fields)
	if err != nil {
		return false, err
	}
	after, err := storeentity.DecodeJSONMap(record.Fields)
	if err != nil {
		return false, err
	}
	beforeValue, err := runtimecanonicaljson.CloneRuntimeValue(before)
	if err != nil {
		return false, err
	}
	afterValue, err := runtimecanonicaljson.CloneRuntimeValue(after)
	if err != nil {
		return false, err
	}
	if slug == record.Slug && name == record.Name && reflect.DeepEqual(beforeValue, afterValue) {
		return false, nil
	}
	if record.UpdatedAt.Before(updatedAt) {
		return false, fmt.Errorf("declared data update clock cannot go backwards")
	}
	return true, nil
}

func workflowEngineStateRevisionConflict(record runtimepipeline.WorkflowEngineStateRecord) error {
	return runtimefailures.New(
		runtimefailures.ClassLifecycleConflict,
		"workflow_engine_state_revision_conflict",
		"workflow-engine-persistence",
		"commit_state",
		map[string]any{
			"route": record.Identity.Route.InstancePath, "expected_revision": record.ExpectedRevision,
			"expected_state": record.ExpectedState,
		},
	)
}

func nullableWorkflowTerminationTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}

func workflowEngineStateProjection(record runtimepipeline.WorkflowEngineStateRecord) (runtimemutationlog.EntityStateProjection, error) {
	decode := func(name string, raw json.RawMessage) (map[string]any, error) {
		var value map[string]any
		if _, err := runtimecanonicaljson.Decode(raw); err != nil {
			return nil, fmt.Errorf("validate workflow engine %s projection: %w", name, err)
		}
		if err := runtimecanonicaljson.DecodePreservingNumberLexemes(raw, &value); err != nil {
			return nil, fmt.Errorf("decode workflow engine %s projection: %w", name, err)
		}
		if value == nil {
			value = map[string]any{}
		}
		return value, nil
	}
	fields, err := decode("fields", record.Fields)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, err
	}
	bookkeeping, err := decode("bookkeeping", record.Bookkeeping)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, err
	}
	accumulator, err := decode("accumulator", record.Accumulator)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, err
	}
	return runtimemutationlog.EntityStateProjection{
		CurrentState: runtimemutationlog.PresentLifecycleState(record.CurrentState),
		Fields:       fields,
		Bookkeeping:  bookkeeping,
		Accumulator:  accumulator,
	}, nil
}

func loadWorkflowEngineStateProjection(
	ctx context.Context,
	tx *sql.Tx,
	postgres bool,
	record runtimepipeline.WorkflowEngineStateRecord,
) (runtimemutationlog.EntityStateProjection, error) {
	decision, err := decideWorkflowEngineState(record.Transition)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, err
	}
	if decision.createState {
		return runtimemutationlog.EntityStateProjection{}, nil
	}
	query := `SELECT fi.current_state, es.fields, fi.bookkeeping, fi.accumulator
		FROM flow_instances fi LEFT JOIN entity_state es
			ON es.run_id = fi.run_id AND es.entity_id = fi.entity_id AND es.flow_instance = fi.instance_path
		WHERE fi.run_id = ? AND fi.entity_id = ? AND fi.instance_path = ?`
	args := []any{record.Identity.RunID, record.EntityID, record.Identity.Route.InstancePath}
	if postgres {
		query = `SELECT fi.current_state, es.fields, fi.bookkeeping, fi.accumulator
			FROM flow_instances fi LEFT JOIN entity_state es
				ON es.run_id = fi.run_id AND es.entity_id = fi.entity_id AND es.flow_instance = fi.instance_path
			WHERE fi.run_id = $1::uuid AND fi.entity_id = $2::uuid AND fi.instance_path = $3 FOR UPDATE OF fi`
	}
	var currentState string
	var fieldsRaw, bookkeepingRaw, accumulatorRaw any
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&currentState, &fieldsRaw, &bookkeepingRaw, &accumulatorRaw); err != nil {
		if err == sql.ErrNoRows {
			return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("workflow engine state route is missing: %s", record.Identity.Route.InstancePath)
		}
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("load workflow engine state projection: %w", err)
	}
	if record.EntityType != "" && fieldsRaw == nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("constructed workflow %s has no required field row", record.Identity.Route.InstancePath)
	}
	if record.EntityType == "" && fieldsRaw != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("fieldless workflow %s has an unexpected field row", record.Identity.Route.InstancePath)
	}
	fields, err := storeentity.DecodeJSONMap(fieldsRaw)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("decode workflow engine persisted fields: %w", err)
	}
	bookkeeping, err := storeentity.DecodeJSONMap(bookkeepingRaw)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("decode workflow engine persisted bookkeeping: %w", err)
	}
	accumulator, err := storeentity.DecodeJSONMap(accumulatorRaw)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("decode workflow engine persisted accumulator: %w", err)
	}
	return runtimemutationlog.EntityStateProjection{
		CurrentState: runtimemutationlog.PresentLifecycleState(currentState),
		Fields:       fields,
		Bookkeeping:  bookkeeping,
		Accumulator:  accumulator,
	}, nil
}

func commitWorkflowEngineMutationLog(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	store eventCommitTxStore,
	postgres bool,
	record runtimepipeline.WorkflowEngineStateRecord,
	before runtimemutationlog.EntityStateProjection,
	occurrence *privatemutationlog.ConstructionOccurrence,
	attribution ...*runtimemutationlog.Writer,
) error {
	if record.Transition.PreservesState() {
		return nil
	}
	decision, err := decideWorkflowEngineState(record.Transition)
	if err != nil {
		return err
	}
	after, err := workflowEngineStateProjection(record)
	if err != nil {
		return err
	}
	writer := runtimemutationlog.Writer{Type: "platform", ID: "workflow_engine", HandlerStep: decision.historyStep}
	if len(attribution) != 0 && attribution[0] != nil {
		writer = *attribution[0]
	}
	return insertWorkflowEngineStateDiff(ctx, attempt, store, postgres, record, before, after, writer, occurrence)
}

func insertWorkflowEngineStateDiff(ctx context.Context, attempt *mutationprotocol.Attempt, store eventCommitTxStore, postgres bool, record runtimepipeline.WorkflowEngineStateRecord, before, after runtimemutationlog.EntityStateProjection, writer runtimemutationlog.Writer, occurrence *privatemutationlog.ConstructionOccurrence) error {
	return attempt.WithSQL(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if postgres {
			selected, ok := store.(*PipelinePostgresOwner)
			if !ok {
				return fmt.Errorf("workflow engine PostgreSQL mutation requires PostgreSQL selected store")
			}
			return insertWorkflowEngineStateDiffWithSource(ctx, attempt, activeRunSourceOwnerFunc(func(ctx context.Context, runID string) (runtimecorrelation.SourceArtifactFact, error) {
				return selected.RunLifecyclePostgresOwner.RequireActiveSourceTx(ctx, tx, runID)
			}), record, before, after, writer, occurrence, true)
		}
		selected, ok := store.(*PipelineSQLiteOwner)
		if !ok {
			return fmt.Errorf("workflow engine SQLite mutation requires SQLite selected store")
		}
		return insertWorkflowEngineStateDiffWithSource(ctx, attempt, activeRunSourceOwnerFunc(func(ctx context.Context, runID string) (runtimecorrelation.SourceArtifactFact, error) {
			return selected.RunLifecycleSQLiteOwner.RequireActiveSourceTx(ctx, tx, runID)
		}), record, before, after, writer, occurrence, false)
	})
}

func insertWorkflowEngineStateDiffWithSource(ctx context.Context, attempt *mutationprotocol.Attempt, owner privatemutationlog.ActiveRunSourceOwner, record runtimepipeline.WorkflowEngineStateRecord, before, after runtimemutationlog.EntityStateProjection, writer runtimemutationlog.Writer, occurrence *privatemutationlog.ConstructionOccurrence, postgres bool) error {
	if occurrence != nil {
		return privatemutationlog.InsertConstructionEntityStateDiff(ctx, attempt, owner, record, before, after, writer, occurrence, postgres)
	}
	if postgres {
		return privatemutationlog.InsertEntityStateDiff(ctx, attempt, owner, record.EntityID, before, after, writer)
	}
	return privatemutationlog.InsertSQLiteEntityStateDiff(ctx, attempt, owner, record.EntityID, before, after, writer, record.UpdatedAt)
}

func commitWorkflowEngineInitialValues(
	ctx context.Context,
	attempt *mutationprotocol.Attempt,
	store eventCommitTxStore,
	postgres bool,
	record runtimepipeline.WorkflowEngineStateRecord,
	before runtimemutationlog.EntityStateProjection,
	occurrence *privatemutationlog.ConstructionOccurrence,
) (runtimemutationlog.EntityStateProjection, error) {
	decision, err := decideWorkflowEngineState(record.Transition)
	if err != nil {
		return runtimemutationlog.EntityStateProjection{}, err
	}
	var initial map[string]any
	if _, err := runtimecanonicaljson.Decode(record.InitialFields); err != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("validate workflow engine initial fields: %w", err)
	}
	if err := runtimecanonicaljson.DecodePreservingNumberLexemes(record.InitialFields, &initial); err != nil {
		return runtimemutationlog.EntityStateProjection{}, fmt.Errorf("decode workflow engine initial fields: %w", err)
	}
	if !decision.createState || len(initial) == 0 {
		return before, nil
	}
	adjusted := runtimemutationlog.EntityStateProjection{
		CurrentState: before.CurrentState,
		Fields:       copyWorkflowEngineProjectionMap(before.Fields),
		Bookkeeping:  copyWorkflowEngineProjectionMap(before.Bookkeeping),
		Accumulator:  copyWorkflowEngineProjectionMap(before.Accumulator),
	}
	keys := make([]string, 0, len(initial))
	for field := range initial {
		if field != "" {
			keys = append(keys, field)
		}
	}
	sort.Strings(keys)
	for _, field := range keys {
		if _, exists := adjusted.Fields[field]; exists {
			continue
		}
		next := adjusted
		next.Fields = copyWorkflowEngineProjectionMap(adjusted.Fields)
		next.Fields[field] = initial[field]
		writer := runtimemutationlog.Writer{Type: "platform", ID: "entity_initial_value", HandlerStep: "create_entity"}
		if err := insertWorkflowEngineStateDiff(ctx, attempt, store, postgres, record, adjusted, next, writer, occurrence); err != nil {
			return runtimemutationlog.EntityStateProjection{}, err
		}
		adjusted = next
	}
	return adjusted, nil
}

func copyWorkflowEngineProjectionMap(source map[string]any) map[string]any {
	result := make(map[string]any, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func commitWorkflowEngineMutation(
	ctx context.Context,
	store eventCommitTxStore,
	postgres bool,
	run func(context.Context, func(context.Context, *mutationprotocol.Attempt) (runtimepipeline.CommittedWorkflowEngineMutation, error)) mutationprotocol.Result[runtimepipeline.CommittedWorkflowEngineMutation],
	candidateWriter completionCandidateWriter,
	command runtimepipeline.WorkflowEngineMutationCommand,
) (runtimepipeline.CommittedWorkflowEngineMutation, error) {
	if err := command.Validate(); err != nil {
		return runtimepipeline.CommittedWorkflowEngineMutation{}, err
	}
	if command.State.Transition.PreservesState() && command.DeliverySuccess == nil {
		return runtimepipeline.CommittedWorkflowEngineMutation{}, fmt.Errorf("accepted-event preservation requires exact inbound delivery settlement")
	}
	stage, err := runtimepipeline.CommittedWorkflowStage(command.State)
	if err != nil {
		return runtimepipeline.CommittedWorkflowEngineMutation{}, err
	}
	outcome := run(ctx, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimepipeline.CommittedWorkflowEngineMutation, error) {
		result := runtimepipeline.CommittedWorkflowEngineMutation{
			Stage:        stage,
			Publications: make([]runtimeengine.CommittedDurablePublication, 0, len(command.Publications)),
			PostCommit:   command.PostCommit,
		}
		var err error
		err = attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			owners := []flowidentity.RunScopedFlowInstance{command.State.Identity}
			publications := make([]runtimebus.PublicationCommand, 0, len(command.Publications))
			for index, value := range command.Publications {
				plan, ok := value.(runtimebus.EnginePublicationPlan)
				if !ok {
					return fmt.Errorf("workflow engine publication %d has unexpected type %T", index, value)
				}
				publications = append(publications, plan.PublicationCommand())
			}
			var err error
			txctx, err = prepareWorkflowTerminationOwnershipTx(txctx, tx, store.workflowTurnTerminationOwner(), command.Lifecycle.TurnTermination, publications)
			if err != nil {
				return err
			}
			// Run authority precedes the paired header/field projection. A stop
			// holding that authority must never wait for this writer's header lock.
			current, err := store.RequireActiveSourceTx(txctx, tx, command.State.Identity.RunID)
			if err != nil {
				return err
			}
			if command.Writer != nil {
				if !current.Matches(command.WriterSource) {
					return fmt.Errorf("entity mutation source does not match active run source")
				}
			}
			if err := lockWorkflowPublicationFootprintTx(txctx, tx, postgres, owners, publications); err != nil {
				return err
			}
			if !command.State.Transition.PreservesState() {
				transactiontest.Mark(txctx, transactiontest.WorkflowMutation)
			} else if err := requirePreservedWorkflowAcceptedEvent(txctx, tx, store, command); err != nil {
				return err
			}
			if runID := strings.TrimSpace(command.GateRouteAdmissionRunID); runID != "" {
				if postgres {
					err = gaterouteadapter.RequirePostgres(txctx, tx, runID)
				} else {
					err = gaterouteadapter.RequireSQLite(txctx, tx, runID)
				}
				if err != nil {
					return err
				}
			}
			before, err := loadWorkflowEngineStateProjection(txctx, tx, postgres, command.State)
			if err != nil {
				return err
			}
			state, lifecycle, err := armStageEntry(txctx, tx, postgres, command.State, command.Lifecycle)
			if err != nil {
				return err
			}
			if err := commitWorkflowEngineState(txctx, attempt, postgres, state); err != nil {
				return err
			}
			before, err = commitWorkflowEngineInitialValues(txctx, attempt, store, postgres, command.State, before, nil)
			if err != nil {
				return err
			}
			result.Lifecycle, err = commitWorkflowEngineLifecycle(txctx, attempt, store.workflowDecisionLifecycleOwner(), store.genericScheduleTxOwner(), store.workflowTurnTerminationOwner(), postgres, lifecycle)
			if err != nil {
				return err
			}
			if err := commitWorkflowEngineMutationLog(txctx, attempt, store, postgres, state, before, nil, command.Writer); err != nil {
				return err
			}
			for index, proposed := range command.ProposedEffects {
				changed, err := store.workflowDecisionLifecycleOwner().InsertProposedEffectTx(txctx, attempt, proposed.Card, proposed.Continuation)
				if err != nil {
					return fmt.Errorf("commit workflow engine proposed effect %d: %w", index, err)
				}
				result.Lifecycle.ChannelCardsChanged = result.Lifecycle.ChannelCardsChanged || changed
			}
			if command.FanOutIntent != nil {
				runID := command.State.Identity.RunID
				fields := command.State.Fields
				triggerEventID := command.FanOutIntent.Capsule.Lineage.ParentEventID
				createdAt := command.State.UpdatedAt
				if err := commitFanOutIntentTx(txctx, attempt, postgres, store.resourceSourceOwner(), *command.FanOutIntent, runID, fields, triggerEventID, createdAt); err != nil {
					return err
				}
				if command.FanOutBarrier != nil {
					if err := commitFanOutBarrierRegistrationTx(txctx, attempt, postgres, *command.FanOutBarrier); err != nil {
						return err
					}
				}
			}
			for index, value := range command.Publications {
				plan, ok := value.(runtimebus.EnginePublicationPlan)
				if !ok {
					return fmt.Errorf("workflow engine publication %d has unexpected type %T", index, value)
				}
				publication, err := plan.PublicationCommandForMutation(command.State, command.Lifecycle)
				if err != nil {
					return err
				}
				committed, err := store.commitPublicationTx(txctx, attempt, publication)
				if err != nil {
					return fmt.Errorf("commit workflow engine publication %d: %w", index, err)
				}
				result.Lifecycle.ChannelCardsChanged = result.Lifecycle.ChannelCardsChanged || committed.ChannelCardsChanged()
				evidence, err := runtimebus.NewCommittedEnginePublication(plan, committed)
				if err != nil {
					return err
				}
				result.Publications = append(result.Publications, evidence)
			}
			if command.FanOutBarrierCompletion != nil {
				runID := command.State.Identity.RunID
				updatedAt := command.State.UpdatedAt
				if err := commitFanOutBarrierCompletionTx(txctx, attempt, postgres, runID, *command.FanOutBarrierCompletion, command.DeliverySuccess.Claim, updatedAt); err != nil {
					return err
				}
			}
			if success := command.DeliverySuccess; success != nil {
				settled, err := store.SettleWorkflowNodeSuccessTx(
					txctx,
					attempt,
					success.Claim,
					append([]string(nil), success.SideEffects...),
					success.Duration,
					success.RuleSelection,
				)
				if err != nil {
					return fmt.Errorf("settle workflow node delivery with engine mutation: %w", err)
				}
				if command.FanOutIntent != nil && command.FanOutIntent.Capsule.Context.ReplyContextID() != settled.Route.Context.ReplyContextID() {
					return fmt.Errorf("fan-out continuation differs from its exact native delivery settlement")
				}
				claim := success.Claim
				if err := persistWorkflowHandlerStageReceiptTx(txctx, tx, claim, settled, stage); err != nil {
					return err
				}
				result.DeliverySuccess = &claim
			}
			if command.Lifecycle.RequestCompletionCandidate || command.DeliverySuccess != nil {
				if _, err := attempt.RequestCompletion(txctx, candidateWriter, command.State.Identity.RunID, nil); err != nil {
					return err
				}
			}
			return nil
		})
		return result, err
	})
	result, committed := outcome.Value()
	if !committed {
		return runtimepipeline.CommittedWorkflowEngineMutation{
			RolledBackConstruction: runtimepipeline.RolledBackFlowConstruction(outcome.Phase() == mutationprotocol.DomainWrite, outcome.Err()),
		}, outcome.Err()
	}
	result.Committed = true
	result.Lifecycle = result.Lifecycle.WithCommitAcknowledgment()
	for index, publication := range result.Publications {
		result.Publications[index] = publication.(runtimebus.CommittedEnginePublication).WithCommitAcknowledgment()
	}
	return result, errors.Join(outcome.Err(), result.Validate())
}

// This bounded cross-domain projection binds the lifecycle cause to its exact
// inbound delivery. Fencing, expiry and renewal remain the delivery owner's work.
func requirePreservedWorkflowAcceptedEvent(ctx context.Context, tx *sql.Tx, store eventCommitTxStore, command runtimepipeline.WorkflowEngineMutationCommand) error {
	current, err := store.RequireActiveSourceTx(ctx, tx, command.State.Identity.RunID)
	if err != nil {
		return err
	}
	if !current.Matches(command.AcceptedEventSource) {
		return fmt.Errorf("preserved workflow accepted-event source disagrees with current run authority")
	}
	return store.RequireWorkflowAcceptedEventTx(ctx, tx, command.DeliverySuccess.Claim, *command.AcceptedEvent)
}

func (s *PipelinePostgresOwner) CommitWorkflowEngineMutation(ctx context.Context, command runtimepipeline.WorkflowEngineMutationCommand) (runtimepipeline.CommittedWorkflowEngineMutation, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimepipeline.CommittedWorkflowEngineMutation{}, err
	}
	result, err := commitWorkflowEngineMutation(ctx, s, true, func(ctx context.Context, write func(context.Context, *mutationprotocol.Attempt) (runtimepipeline.CommittedWorkflowEngineMutation, error)) mutationprotocol.Result[runtimepipeline.CommittedWorkflowEngineMutation] {
		return mutationprotocol.RunPostgres(ctx, s.backend, mutationprotocol.Story, mutationprotocol.Ordinary, nil, s.runLifecycleCandidates, write)
	}, s.RunLifecyclePostgresOwner, command)
	return result, errors.Join(err, s.publishCardChanges(result.Committed, result.Lifecycle.ChannelCardsChanged))
}

func (s *PipelineSQLiteOwner) CommitWorkflowEngineMutation(ctx context.Context, command runtimepipeline.WorkflowEngineMutationCommand) (runtimepipeline.CommittedWorkflowEngineMutation, error) {
	if err := s.requireCurrentSchema(); err != nil {
		return runtimepipeline.CommittedWorkflowEngineMutation{}, err
	}
	result, err := commitWorkflowEngineMutation(ctx, s, false, func(ctx context.Context, write func(context.Context, *mutationprotocol.Attempt) (runtimepipeline.CommittedWorkflowEngineMutation, error)) mutationprotocol.Result[runtimepipeline.CommittedWorkflowEngineMutation] {
		return mutationprotocol.RunSQLite(ctx, s.backend, "sqlite workflow engine mutation", mutationprotocol.Story, mutationprotocol.Ordinary, nil, s.runLifecycleCandidates, write)
	}, s.RunLifecycleSQLiteOwner, command)
	return result, errors.Join(err, s.publishCardChanges(result.Committed, result.Lifecycle.ChannelCardsChanged))
}

var _ runtimepipeline.WorkflowEngineMutationOwner = (*PipelinePostgresOwner)(nil)
var _ runtimepipeline.WorkflowEngineMutationOwner = (*PipelineSQLiteOwner)(nil)
