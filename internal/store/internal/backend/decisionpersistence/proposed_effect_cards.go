package decisionpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/attemptgeneration"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	decisioncard "github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/plangeneration"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
)

var _ decisioncard.ProposedEffectStore = (*DecisionPostgresOwner)(nil)
var _ decisioncard.ProposedEffectStore = (*DecisionSQLiteOwner)(nil)

func (s *DecisionPostgresOwner) CreateProposedEffectCard(ctx context.Context, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation) error {
	return writePostgresDecision(ctx, s, false, func(txctx context.Context, attempt *mutationprotocol.Attempt) (bool, error) {
		var changed bool
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireActiveDecisionRunTx(txctx, tx, card.RunID, true); err != nil {
				return err
			}
			var err error
			changed, err = insertProposedEffectCardWithStory(txctx, attempt, tx, card, continuation, true)
			return err
		})
		return changed, err
	})
}

func (s *DecisionSQLiteOwner) CreateProposedEffectCard(ctx context.Context, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation) error {
	return writeSQLiteDecision(ctx, s, "sqlite create proposed-effect card", false, func(txctx context.Context, attempt *mutationprotocol.Attempt) (bool, error) {
		var changed bool
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) error {
			if err := requireActiveDecisionRunTx(txctx, tx, card.RunID, false); err != nil {
				return err
			}
			var err error
			changed, err = insertProposedEffectCardWithStory(txctx, attempt, tx, card, continuation, false)
			return err
		})
		return changed, err
	})
}

func (s *DecisionPostgresOwner) InsertProposedEffectTx(ctx context.Context, attempt *mutationprotocol.Attempt, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation) (bool, error) {
	return withDecisionSQL(ctx, attempt, func(txctx context.Context, tx *sql.Tx) (bool, error) {
		return insertProposedEffectCardWithStory(txctx, attempt, tx, card, continuation, true)
	})
}

func (s *DecisionSQLiteOwner) InsertProposedEffectTx(ctx context.Context, attempt *mutationprotocol.Attempt, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation) (bool, error) {
	return withDecisionSQL(ctx, attempt, func(txctx context.Context, tx *sql.Tx) (bool, error) {
		return insertProposedEffectCardWithStory(txctx, attempt, tx, card, continuation, false)
	})
}

func insertProposedEffectCardWithStory(ctx context.Context, story runtimeauthoractivity.Mutation, tx *sql.Tx, card decisioncard.Card, continuation decisioncard.ProposedEffectContinuation, postgres bool) (bool, error) {
	continuation = continuation.Canonical()
	if err := continuation.Validate(card); err != nil {
		return false, err
	}
	cardChanged, err := insertDecisionCardWithStory(ctx, story, tx, card, postgres)
	if err != nil {
		return false, err
	}
	effect, err := continuation.EffectValue()
	if err != nil {
		return false, err
	}
	rawEffect, err := canonicaljson.Encode(effect)
	if err != nil {
		return false, err
	}
	query := `INSERT INTO proposed_effect_continuations (
		card_id, run_id, request_event_id, effect, effect_content_hash, state,
		created_at, updated_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (card_id) DO NOTHING`
	if postgres {
		query = `INSERT INTO proposed_effect_continuations (
			card_id, run_id, request_event_id, effect, effect_content_hash, state,
			created_at, updated_at
		) VALUES ($1, $2::uuid, $3::uuid, $4::jsonb, $5, $6, $7, $8) ON CONFLICT (card_id) DO NOTHING`
	}
	result, err := tx.ExecContext(ctx, query, continuation.CardID, continuation.RunID, continuation.RequestEventID,
		string(rawEffect), continuation.EffectContentHash, continuation.State, continuation.CreatedAt, continuation.UpdatedAt)
	if err != nil {
		return false, fmt.Errorf("create proposed-effect continuation: %w", err)
	}
	rows, rowsErr := result.RowsAffected()
	if rowsErr != nil {
		return false, rowsErr
	}
	if rows == 0 {
		existing, loadErr := loadProposedEffectContinuation(ctx, tx, card.CardID, postgres, false)
		if loadErr != nil {
			return false, loadErr
		}
		if existing.RequestEventID != continuation.RequestEventID || existing.BundleHash != continuation.BundleHash ||
			existing.WorkflowVersion != continuation.WorkflowVersion || existing.EffectContentHash != continuation.EffectContentHash || !existing.Input.Equal(continuation.Input) {
			return false, runtimefailures.New(runtimefailures.ClassConflictingDuplicate, "proposed_effect_identity_conflict", "proposed-effect-store", "create", map[string]any{
				"card_id": card.CardID, "request_event_id": continuation.RequestEventID,
			})
		}
	}
	return cardChanged || rows > 0, nil
}

func (s *DecisionPostgresOwner) LoadProposedEffectContinuation(ctx context.Context, cardID string) (decisioncard.ProposedEffectContinuation, error) {
	return loadProposedEffectContinuation(ctx, s.backend, cardID, true, false)
}

func (s *DecisionSQLiteOwner) LoadProposedEffectContinuation(ctx context.Context, cardID string) (decisioncard.ProposedEffectContinuation, error) {
	return loadProposedEffectContinuation(ctx, s.backend, cardID, false, false)
}

func (s *DecisionPostgresOwner) ProposedEffectReadback(ctx context.Context, cardID string) (decisioncard.ProposedEffectReadback, error) {
	return proposedEffectReadback(ctx, s.backend, cardID, true)
}

func (s *DecisionSQLiteOwner) ProposedEffectReadback(ctx context.Context, cardID string) (decisioncard.ProposedEffectReadback, error) {
	return proposedEffectReadback(ctx, s.backend, cardID, false)
}

func ProposedEffectReadbackInTx(ctx context.Context, tx *sql.Tx, cardID string, postgres bool) (decisioncard.ProposedEffectReadback, error) {
	if tx == nil {
		return decisioncard.ProposedEffectReadback{}, fmt.Errorf("proposed effect readback requires a transaction")
	}
	return proposedEffectReadback(ctx, tx, cardID, postgres)
}

// Activity dispatch is a rendered input only for this exact reserved request.
func ProposedEffectCardDependsOnAttemptInTx(ctx context.Context, tx *sql.Tx, requestEventID, runID string, mode executionmode.Mode, postgres bool) (bool, error) {
	if tx == nil {
		return false, fmt.Errorf("proposed effect dependency requires a transaction")
	}
	query := `SELECT card_id FROM proposed_effect_continuations WHERE request_event_id = ? AND run_id = ?`
	if postgres {
		query = `SELECT card_id::text FROM proposed_effect_continuations WHERE request_event_id = $1::uuid AND run_id = $2::uuid`
	}
	var cardID string
	if err := tx.QueryRowContext(ctx, query, requestEventID, runID).Scan(&cardID); errors.Is(err, sql.ErrNoRows) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("load exact proposed effect dependency: %w", err)
	}
	continuation, err := loadProposedEffectContinuation(ctx, tx, cardID, postgres, false)
	if err != nil {
		return false, err
	}
	return continuation.ExecutionMode == mode, nil
}

func proposedEffectReadback(ctx context.Context, db decisionCardSQL, cardID string, postgres bool) (decisioncard.ProposedEffectReadback, error) {
	continuation, err := loadProposedEffectContinuation(ctx, db, cardID, postgres, false)
	if err != nil {
		return decisioncard.ProposedEffectReadback{}, err
	}
	dispatchState := "held"
	switch continuation.State {
	case decisioncard.ProposedEffectDecisionCommitted:
		dispatchState = "release_pending"
	case decisioncard.ProposedEffectRequestReleased:
		dispatchState = "released"
	case decisioncard.ProposedEffectOutcomeDispatched:
		dispatchState = "not_dispatched"
	case decisioncard.ProposedEffectSuperseded:
		dispatchState = "superseded"
	}
	query := `SELECT status, execution_mode, failure FROM activity_attempts WHERE request_event_id = ?`
	if postgres {
		query = `SELECT status, execution_mode, failure FROM activity_attempts WHERE request_event_id = $1::uuid`
	}
	var attemptState, dispatchReason string
	var attemptMode executionmode.Mode
	var failureJSON []byte
	if err := db.QueryRowContext(ctx, query, continuation.RequestEventID).Scan(&attemptState, &attemptMode, &failureJSON); err == nil {
		if attemptMode != continuation.ExecutionMode {
			return decisioncard.ProposedEffectReadback{}, fmt.Errorf("proposed effect %s activity attempt execution mode %q conflicts with continuation mode %q", cardID, attemptMode, continuation.ExecutionMode)
		}
		dispatchState = strings.TrimSpace(attemptState)
		if len(failureJSON) != 0 {
			failure, err := runtimefailures.UnmarshalEnvelope(failureJSON)
			if err != nil {
				return decisioncard.ProposedEffectReadback{}, fmt.Errorf("decode failure of approved call %s: %w", cardID, err)
			}
			dispatchReason = decisioncard.DispatchReason(dispatchState, failure)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return decisioncard.ProposedEffectReadback{}, err
	}
	return decisioncard.ProposedEffectReadback{
		ContinuationState: continuation.State, DispatchState: dispatchState, DispatchReason: dispatchReason,
		RequestEventID: continuation.RequestEventID, ActivityID: continuation.ActivityID,
	}, nil
}

// ApprovedCallFailure is an approved call that failed or may have gone out.
type ApprovedCallFailure struct {
	CardID, ActivityID, State, Code, Reason string
	At                                      time.Time
	// Unreceived means the result was published and no one is to get it.
	Unreceived bool
}

// ListApprovedCallFailures reads the calls ended since the cutoff.
func ListApprovedCallFailures(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, cutoff time.Time, bundleHash string) (_ []ApprovedCallFailure, err error) {
	rows, err := db.QueryContext(ctx, `SELECT CAST(p.card_id AS TEXT), a.activity_id, a.status, a.failure, a.completed_at,
			EXISTS (SELECT 1 FROM event_receipts e WHERE e.event_id = a.result_event_id
				AND e.subscriber_type = 'platform' AND e.subscriber_id = 'pipeline')
			AND NOT EXISTS (SELECT 1 FROM event_deliveries d WHERE d.event_id = a.result_event_id)
		FROM proposed_effect_continuations p
		JOIN activity_attempts a ON a.request_event_id = p.request_event_id
		JOIN runs r ON r.run_id = p.run_id
		WHERE a.status IN ('failed', 'uncertain') AND a.completed_at >= $1 AND ($2 = '' OR r.bundle_hash = $2)`, cutoff, bundleHash)
	if err != nil {
		return nil, fmt.Errorf("list failed approved calls: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	var out []ApprovedCallFailure
	for rows.Next() {
		var item ApprovedCallFailure
		var raw []byte
		var at any
		if err := rows.Scan(&item.CardID, &item.ActivityID, &item.State, &raw, &at, &item.Unreceived); err != nil {
			return nil, err
		}
		failure, err := runtimefailures.UnmarshalEnvelope(raw)
		if err != nil {
			return nil, fmt.Errorf("decode failure of approved call %s: %w", item.CardID, err)
		}
		var present bool
		if item.At, present, err = sqliteTimeValue(at); err != nil || !present {
			return nil, fmt.Errorf("failed approved call %s requires its end: %w", item.CardID, err)
		}
		item.Code, item.Reason = failure.Detail.Code, decisioncard.DispatchReason(item.State, failure)
		out = append(out, item)
	}
	return out, rows.Err()
}

func loadProposedEffectContinuation(ctx context.Context, db decisionCardSQL, cardID string, postgres, forUpdate bool) (decisioncard.ProposedEffectContinuation, error) {
	query := `SELECT card_id, run_id, request_event_id, effect, effect_content_hash, state,
		COALESCE(verdict, ''), COALESCE(CAST(decision_event_id AS TEXT), ''), COALESCE(CAST(route_event_id AS TEXT), ''),
		COALESCE(superseded_reason, ''), created_at, updated_at
		FROM proposed_effect_continuations WHERE card_id = ?`
	if postgres {
		query = strings.Replace(query, "?", "$1", 1)
		if forUpdate {
			query += ` FOR UPDATE`
		}
	}
	var out decisioncard.ProposedEffectContinuation
	var effect []byte
	var created, updated any
	err := db.QueryRowContext(ctx, query, strings.TrimSpace(cardID)).Scan(
		&out.CardID, &out.RunID, &out.RequestEventID, &effect, &out.EffectContentHash, &out.State,
		&out.Verdict, &out.DecisionEventID, &out.RouteEventID, &out.SupersededReason, &created, &updated,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return decisioncard.ProposedEffectContinuation{}, decisioncard.ErrNotFound
	}
	if err != nil {
		return decisioncard.ProposedEffectContinuation{}, err
	}
	if at, ok, parseErr := sqliteTimeValue(created); parseErr != nil || !ok {
		return decisioncard.ProposedEffectContinuation{}, fmt.Errorf("decode proposed-effect created_at: %w", parseErr)
	} else {
		out.CreatedAt = at
	}
	if at, ok, parseErr := sqliteTimeValue(updated); parseErr != nil || !ok {
		return decisioncard.ProposedEffectContinuation{}, fmt.Errorf("decode proposed-effect updated_at: %w", parseErr)
	} else {
		out.UpdatedAt = at
	}
	value, err := canonicaljson.Decode(effect)
	if err != nil {
		return decisioncard.ProposedEffectContinuation{}, fmt.Errorf("decode proposed effect: %w", err)
	}
	if err := projectProposedEffect(value, &out); err != nil {
		return decisioncard.ProposedEffectContinuation{}, err
	}
	return out.Canonical(), nil
}

func (s *DecisionPostgresOwner) LoadProposedEffectTx(ctx context.Context, attempt *mutationprotocol.Attempt, cardID string, forUpdate bool) (decisioncard.ProposedEffectContinuation, error) {
	return withDecisionSQL(ctx, attempt, func(txctx context.Context, tx *sql.Tx) (decisioncard.ProposedEffectContinuation, error) {
		return loadProposedEffectContinuation(txctx, tx, cardID, true, forUpdate)
	})
}

func (s *DecisionSQLiteOwner) LoadProposedEffectTx(ctx context.Context, attempt *mutationprotocol.Attempt, cardID string, forUpdate bool) (decisioncard.ProposedEffectContinuation, error) {
	return withDecisionSQL(ctx, attempt, func(txctx context.Context, tx *sql.Tx) (decisioncard.ProposedEffectContinuation, error) {
		return loadProposedEffectContinuation(txctx, tx, cardID, false, forUpdate)
	})
}

func ReadProposedEffectContinuationInTx(ctx context.Context, tx *sql.Tx, cardID string, postgres bool) (decisioncard.ProposedEffectContinuation, error) {
	return loadProposedEffectContinuation(ctx, tx, cardID, postgres, false)
}

type proposedEffectProjection struct {
	RequestEventID              string                                        `json:"request_event_id"`
	ActivityID                  string                                        `json:"activity_id"`
	Tool                        string                                        `json:"tool"`
	NativeSessionTarget         string                                        `json:"native_session_target,omitempty"`
	PlanGeneration              plangeneration.Generation                     `json:"plan_generation,omitempty"`
	ChannelActivationGeneration channelonboarding.ChannelActivationGeneration `json:"channel_activation_generation,omitempty"`
	BundleHash                  string                                        `json:"bundle_hash"`
	WorkflowVersion             string                                        `json:"workflow_version"`
	SuccessEvent                string                                        `json:"success_event"`
	FailureEvent                string                                        `json:"failure_event"`
	RevisionEvent               string                                        `json:"revision_event"`
	RejectedEvent               string                                        `json:"rejected_event"`
	EntityID                    string                                        `json:"entity_id"`
	NodeID                      string                                        `json:"node_id"`
	FlowID                      string                                        `json:"flow_id"`
	FlowInstance                string                                        `json:"flow_instance"`
	HandlerEventKey             string                                        `json:"handler_event_key"`
	SourceEventID               string                                        `json:"source_event_id"`
	SourceRunID                 string                                        `json:"source_run_id"`
	SourceTaskID                string                                        `json:"source_task_id"`
	ParentEventID               string                                        `json:"parent_event_id"`
	ChainDepth                  int                                           `json:"chain_depth"`
	Generation                  attemptgeneration.Generation                  `json:"loop_generation"`
	LoopStage                   string                                        `json:"loop_stage"`
	ExecutionMode               executionmode.Mode                            `json:"execution_mode"`
	ReplyContextID              string                                        `json:"reply_context_id"`
}

func projectProposedEffect(value semanticvalue.Value, out *decisioncard.ProposedEffectContinuation) error {
	if out == nil {
		return fmt.Errorf("proposed-effect projection destination is nil")
	}
	input, ok := value.Lookup("input")
	if !ok || input.Kind() != semanticvalue.KindObject {
		return fmt.Errorf("proposed-effect input must be a semantic object")
	}
	var dto proposedEffectProjection
	if err := canonicaljson.ValueInto(value, &dto); err != nil {
		return fmt.Errorf("project proposed effect: %w", err)
	}
	out.RequestEventID = dto.RequestEventID
	out.ActivityID = dto.ActivityID
	out.Tool = dto.Tool
	out.NativeSessionTarget = dto.NativeSessionTarget
	out.PlanGeneration = dto.PlanGeneration
	out.ChannelActivationGeneration = dto.ChannelActivationGeneration
	out.BundleHash = dto.BundleHash
	out.WorkflowVersion = dto.WorkflowVersion
	out.Input = input
	out.SuccessEvent = dto.SuccessEvent
	out.FailureEvent = dto.FailureEvent
	out.RevisionEvent = dto.RevisionEvent
	out.RejectedEvent = dto.RejectedEvent
	out.EntityID = dto.EntityID
	out.NodeID = dto.NodeID
	out.FlowID = dto.FlowID
	out.FlowInstance = dto.FlowInstance
	out.HandlerEventKey = dto.HandlerEventKey
	out.SourceEventID = dto.SourceEventID
	out.SourceRunID = dto.SourceRunID
	out.SourceTaskID = dto.SourceTaskID
	out.ParentEventID = dto.ParentEventID
	out.ChainDepth = dto.ChainDepth
	out.Generation = dto.Generation
	out.LoopStage = dto.LoopStage
	out.ExecutionMode = dto.ExecutionMode
	out.ReplyContextID = dto.ReplyContextID
	return nil
}

func commitProposedEffectDecision(ctx context.Context, tx *sql.Tx, card decisioncard.Card, eventID string, now time.Time, postgres bool) error {
	continuation, err := loadProposedEffectContinuation(ctx, tx, card.CardID, postgres, true)
	if err != nil {
		return err
	}
	if err := continuation.RequirePendingMutation(card); err != nil {
		return err
	}
	query := `UPDATE proposed_effect_continuations SET state = 'decision_committed', verdict = ?, decision_event_id = ?, updated_at = ? WHERE card_id = ? AND state = 'pending'`
	if postgres {
		query = `UPDATE proposed_effect_continuations SET state = 'decision_committed', verdict = $1, decision_event_id = $2::uuid, updated_at = $3 WHERE card_id = $4 AND state = 'pending'`
	}
	result, err := tx.ExecContext(ctx, query, strings.TrimSpace(card.Verdict), strings.TrimSpace(eventID), now, card.CardID)
	if err != nil {
		return err
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return fmt.Errorf("locked pending proposed-effect decision update affected %d rows", rows)
	}
	return nil
}

type proposedEffectRouteResult struct {
	continuation decisioncard.ProposedEffectContinuation
	changed      bool
}

func (s *DecisionPostgresOwner) CompleteProposedEffectRoute(ctx context.Context, cardID, routeEventID string, at time.Time) (decisioncard.ProposedEffectContinuation, error) {
	result := postgresDecisionMutation(ctx, s, true, func(txctx context.Context, attempt *mutationprotocol.Attempt) (proposedEffectRouteResult, error) {
		var continuation decisioncard.ProposedEffectContinuation
		var changed bool
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) (err error) {
			continuation, changed, err = completeProposedEffectRoute(txctx, tx, cardID, routeEventID, at, true)
			return err
		})
		if err != nil || !changed {
			return proposedEffectRouteResult{continuation, changed}, err
		}
		return proposedEffectRouteResult{continuation, changed}, nil
	})
	value, acknowledged := result.Value()
	return value.continuation, errors.Join(result.Err(), s.publishChannelChange(acknowledged, value.changed))
}

func (s *DecisionSQLiteOwner) CompleteProposedEffectRoute(ctx context.Context, cardID, routeEventID string, at time.Time) (decisioncard.ProposedEffectContinuation, error) {
	result := sqliteDecisionMutation(ctx, s, "sqlite complete proposed-effect route", true, func(txctx context.Context, attempt *mutationprotocol.Attempt) (proposedEffectRouteResult, error) {
		var continuation decisioncard.ProposedEffectContinuation
		var changed bool
		err := attempt.WithSQL(txctx, func(txctx context.Context, tx *sql.Tx) (err error) {
			continuation, changed, err = completeProposedEffectRoute(txctx, tx, cardID, routeEventID, at, false)
			return err
		})
		if err != nil || !changed {
			return proposedEffectRouteResult{continuation, changed}, err
		}
		return proposedEffectRouteResult{continuation, changed}, nil
	})
	value, acknowledged := result.Value()
	return value.continuation, errors.Join(result.Err(), s.publishChannelChange(acknowledged, value.changed))
}

func (s *DecisionPostgresOwner) CompleteProposedEffectRouteTx(ctx context.Context, attempt *mutationprotocol.Attempt, cardID, routeEventID string, at time.Time) (decisioncard.ProposedEffectContinuation, bool, error) {
	var continuation decisioncard.ProposedEffectContinuation
	var changed bool
	err := attempt.WithSQL(ctx, func(txctx context.Context, tx *sql.Tx) (err error) {
		continuation, changed, err = completeProposedEffectRoute(txctx, tx, cardID, routeEventID, at, true)
		return err
	})
	return continuation, changed, err
}

func (s *DecisionSQLiteOwner) CompleteProposedEffectRouteTx(ctx context.Context, attempt *mutationprotocol.Attempt, cardID, routeEventID string, at time.Time) (decisioncard.ProposedEffectContinuation, bool, error) {
	var continuation decisioncard.ProposedEffectContinuation
	var changed bool
	err := attempt.WithSQL(ctx, func(txctx context.Context, tx *sql.Tx) (err error) {
		continuation, changed, err = completeProposedEffectRoute(txctx, tx, cardID, routeEventID, at, false)
		return err
	})
	return continuation, changed, err
}

func completeProposedEffectRoute(ctx context.Context, tx *sql.Tx, cardID, routeEventID string, at time.Time, postgres bool) (decisioncard.ProposedEffectContinuation, bool, error) {
	at = decisioncard.CanonicalTimestamp(at)
	if at.IsZero() {
		return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect route completion requires an authoritative timestamp")
	}
	if err := requireActiveDecisionCardRunTx(ctx, tx, cardID, postgres); err != nil {
		return decisioncard.ProposedEffectContinuation{}, false, err
	}
	card, err := loadDecisionCard(ctx, tx, cardID, postgres, true)
	if err != nil {
		return decisioncard.ProposedEffectContinuation{}, false, err
	}
	current, err := loadProposedEffectContinuation(ctx, tx, cardID, postgres, true)
	if err != nil {
		return decisioncard.ProposedEffectContinuation{}, false, err
	}
	routeEventID = strings.TrimSpace(routeEventID)
	if routeEventID == "" || routeEventID != current.DecisionEventID || card.Status != decisioncard.StatusDecided || card.DecisionEventID != current.DecisionEventID || card.Verdict != current.Verdict {
		return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect continuation does not authorize route %s", routeEventID)
	}
	wantState := decisioncard.ProposedEffectOutcomeDispatched
	expected := decisionCardOutcomeEvent{runID: current.RunID}
	if current.Verdict == "approve" {
		wantState = decisioncard.ProposedEffectRequestReleased
		expected.eventID = current.RequestEventID
		expected.eventName = "platform.activity_requested"
		expected.sourceEventID = current.DecisionEventID
	} else {
		expected.eventID = decisioncard.ProposedEffectOutcomeEventID(card.CardID, current.DecisionEventID, current.Verdict)
		expected.sourceEventID = current.DecisionEventID
		switch current.Verdict {
		case "revise":
			expected.eventName = current.RevisionEvent
		case "reject":
			expected.eventName = current.RejectedEvent
		default:
			return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect verdict %q has no route operation", current.Verdict)
		}
		source, err := card.Anchor.ExecutionRoutingSource()
		if err != nil {
			return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect outcome source: %w", err)
		}
		publication, err := runtimepinrouting.AdmitPublicationIdentity(current.FlowID, expected.eventName, source)
		if err != nil {
			return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect outcome publication: %w", err)
		}
		expected.eventName = string(publication)
	}
	if current.RouteEventID != "" && current.RouteEventID != current.DecisionEventID {
		return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect continuation has inconsistent route identity")
	}
	if err := requireDecisionCardOutcomeEvent(ctx, tx, expected, postgres); err != nil {
		return decisioncard.ProposedEffectContinuation{}, false, err
	}
	if current.State == wantState && current.RouteEventID == routeEventID {
		return current, false, nil
	}
	if current.State != decisioncard.ProposedEffectDecisionCommitted || current.DecisionEventID == "" {
		return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect continuation does not authorize route %s", routeEventID)
	}
	query := `UPDATE proposed_effect_continuations SET state = ?, route_event_id = ?, updated_at = ? WHERE card_id = ? AND state = 'decision_committed' AND decision_event_id = ?`
	if postgres {
		query = `UPDATE proposed_effect_continuations SET state = $1, route_event_id = $2::uuid, updated_at = $3 WHERE card_id = $4 AND state = 'decision_committed' AND decision_event_id = $5::uuid`
	}
	result, err := tx.ExecContext(ctx, query, wantState, routeEventID, at, current.CardID, current.DecisionEventID)
	if err != nil {
		return decisioncard.ProposedEffectContinuation{}, false, err
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return decisioncard.ProposedEffectContinuation{}, false, fmt.Errorf("proposed-effect route lost authority")
	}
	current.State = wantState
	current.RouteEventID = routeEventID
	current.UpdatedAt = at
	return current, true, nil
}

func (s *DecisionPostgresOwner) SupersedeProposedEffectsForLoopGenerations(ctx context.Context, runID, entityID string, current []attemptgeneration.Generation, reason string, at time.Time) error {
	return writePostgresDecision(ctx, s, true, func(txctx context.Context, attempt *mutationprotocol.Attempt) (bool, error) {
		changed, err := withDecisionSQL(txctx, attempt, func(txctx context.Context, tx *sql.Tx) (bool, error) {
			return supersedeProposedEffectsForLoopGenerations(txctx, attempt, tx, runID, entityID, current, reason, at, true)
		})
		if err != nil || !changed {
			return changed, err
		}
		return changed, nil
	})
}

func (s *DecisionSQLiteOwner) SupersedeProposedEffectsForLoopGenerations(ctx context.Context, runID, entityID string, current []attemptgeneration.Generation, reason string, at time.Time) error {
	return writeSQLiteDecision(ctx, s, "sqlite supersede proposed effects for loop generation", true, func(txctx context.Context, attempt *mutationprotocol.Attempt) (bool, error) {
		changed, err := withDecisionSQL(txctx, attempt, func(txctx context.Context, tx *sql.Tx) (bool, error) {
			return supersedeProposedEffectsForLoopGenerations(txctx, attempt, tx, runID, entityID, current, reason, at, false)
		})
		if err != nil || !changed {
			return changed, err
		}
		return changed, nil
	})
}

func supersedeProposedEffectsForLoopGenerations(ctx context.Context, story runtimeauthoractivity.Mutation, tx *sql.Tx, runID, entityID string, current []attemptgeneration.Generation, reason string, at time.Time, postgres bool) (bool, error) {
	runID = strings.TrimSpace(runID)
	entityID = strings.TrimSpace(entityID)
	reason = strings.TrimSpace(reason)
	at = decisioncard.CanonicalTimestamp(at)
	if runID == "" || entityID == "" || reason == "" || at.IsZero() {
		return false, fmt.Errorf("loop-generation proposed-effect supersession identity is incomplete")
	}
	if err := requireActiveDecisionRunTx(ctx, tx, runID, postgres); err != nil {
		return false, err
	}
	query := `SELECT p.card_id FROM proposed_effect_continuations p JOIN decision_cards c ON c.card_id = p.card_id
		WHERE c.run_id = ? AND c.status = 'pending' AND p.state = 'pending' ORDER BY p.card_id`
	if postgres {
		query = `SELECT p.card_id FROM proposed_effect_continuations p JOIN decision_cards c ON c.card_id = p.card_id
			WHERE c.run_id = $1::uuid AND c.status = 'pending' AND p.state = 'pending' ORDER BY p.card_id FOR UPDATE OF p, c`
	}
	rows, err := tx.QueryContext(ctx, query, runID)
	if err != nil {
		return false, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return false, err
		}
		ids = append(ids, strings.TrimSpace(id))
	}
	if err := rows.Close(); err != nil {
		return false, err
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	changed := false
	for _, cardID := range ids {
		continuation, err := loadProposedEffectContinuation(ctx, tx, cardID, postgres, false)
		if err != nil {
			return false, err
		}
		if continuation.EntityID != entityID || !continuation.Generation.Valid() || generationStillCurrent(continuation.Generation, current) {
			continue
		}
		if err := supersedeProposedEffectContinuation(ctx, tx, cardID, reason, at, false, postgres); err != nil {
			return false, err
		}
		update := `UPDATE decision_cards SET status = ?, superseded_reason = ?, updated_at = ? WHERE card_id = ? AND status = 'pending'`
		if postgres {
			update = `UPDATE decision_cards SET status = $1, superseded_reason = $2, updated_at = $3 WHERE card_id = $4 AND status = 'pending'`
		}
		result, err := tx.ExecContext(ctx, update, decisioncard.StatusSuperseded, reason, at, cardID)
		if err != nil {
			return false, err
		}
		if affected, _ := result.RowsAffected(); affected != 1 {
			return false, fmt.Errorf("proposed-effect supersession lost pending card authority")
		}
		if _, err := appendDecisionCardChangeDTOWithStory(ctx, story, tx, runID, cardID, decisioncard.ChangeSuperseded, map[string]any{"reason": reason}, at, postgres); err != nil {
			return false, err
		}
		changed = true
	}
	return changed, nil
}

func generationStillCurrent(candidate attemptgeneration.Generation, current []attemptgeneration.Generation) bool {
	for _, generation := range current {
		if candidate.Equal(generation) {
			return true
		}
	}
	return false
}

func supersedeProposedEffectContinuation(ctx context.Context, tx *sql.Tx, cardID, reason string, at time.Time, includeCommitted bool, postgres bool) error {
	states := `('pending')`
	if includeCommitted {
		states = `('pending', 'decision_committed', 'request_released')`
	}
	query := `UPDATE proposed_effect_continuations SET state = 'superseded', superseded_reason = ?, updated_at = ? WHERE card_id = ? AND state IN ` + states
	if postgres {
		query = `UPDATE proposed_effect_continuations SET state = 'superseded', superseded_reason = $1, updated_at = $2 WHERE card_id = $3 AND state IN ` + states
	}
	result, err := tx.ExecContext(ctx, query, strings.TrimSpace(reason), decisioncard.CanonicalTimestamp(at), strings.TrimSpace(cardID))
	if err != nil {
		return err
	}
	if rows, _ := result.RowsAffected(); rows != 1 {
		return fmt.Errorf("proposed-effect continuation lost run-supersession authority")
	}
	return nil
}
