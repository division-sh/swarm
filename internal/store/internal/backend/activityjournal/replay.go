package activityjournal

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/division-sh/swarm/internal/events"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimeownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/decisionpersistence"
	postgresevents "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/postgres"
	sqliteevents "github.com/division-sh/swarm/internal/store/internal/backend/eventrecord/sqlite"
)

func (s *ActivityPostgresOwner) LoadActivityReplayEvidence(ctx context.Context, request events.Event) (evidence runtimepipeline.RecoveredHTTPActivity, err error) {
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		evidence, err = readActivityReplayEvidenceTx(ctx, tx, DialectPostgres, request)
		return err
	})
	return evidence, err
}

func (s *ActivitySQLiteOwner) LoadActivityReplayEvidence(ctx context.Context, request events.Event) (evidence runtimepipeline.RecoveredHTTPActivity, err error) {
	err = s.backend.RunReadTransaction(ctx, func(ctx context.Context, tx *sql.Tx) error {
		evidence, err = readActivityReplayEvidenceTx(ctx, tx, DialectSQLite, request)
		return err
	})
	return evidence, err
}

// This cut supplies historical content only; it cannot re-admit the old grant.
func readActivityReplayEvidenceTx(ctx context.Context, tx *sql.Tx, dialect Dialect, request events.Event) (runtimepipeline.RecoveredHTTPActivity, error) {
	var absent runtimepipeline.RecoveredHTTPActivity
	record, found, err := Load(ctx, tx, dialect, request.ID())
	if err != nil || !found {
		return absent, err
	}
	if record.RunID != request.RunID() || runtimepipeline.ValidateActivityAttemptTerminal(record) != nil ||
		record.CompletedAt == nil || record.ExecutionBinding.IsZero() {
		return absent, nil
	}
	grant, err := ReadActivityExecutionGrantTx(ctx, tx, record.ExecutionBinding.GrantID, record.ExecutionBinding.StateVersion)
	if err != nil || grant.State != runtimeownership.GrantAdmitted || grant.SelectedFork != nil {
		return absent, err
	}
	approval, err := ReadActivityRecoveryApprovalTx(ctx, tx, dialect, request.ParentEventID())
	if err != nil {
		return absent, err
	}
	return runtimepipeline.RecoveredHTTPActivity{Request: request, ActivityAttemptRecord: record, OriginBundleHash: grant.BundleHash, Approval: approval}, nil
}

func ReadActivityRecoveryApprovalTx(ctx context.Context, tx *sql.Tx, dialect Dialect, parentID string) (*runtimepipeline.ActivityRecoveryApproval, error) {
	decision, found, err := ReadActivityRecoveryEventTx(ctx, tx, dialect, parentID)
	if err != nil {
		return nil, err
	}
	var payload struct {
		CardID  string `json:"card_id"`
		Verdict string `json:"verdict"`
	}
	if !found || decision.Type() != "mailbox.card_decided" || json.Unmarshal(decision.Payload(), &payload) != nil || payload.CardID == "" || payload.Verdict != "approve" {
		return nil, fmt.Errorf("activity recovery request differs from canonical construction")
	}
	postgres := dialect != DialectSQLite
	card, err := decisionpersistence.ReadDecisionCardInTx(ctx, tx, payload.CardID, postgres)
	if err != nil {
		return nil, err
	}
	continuation, err := decisionpersistence.ReadProposedEffectContinuationInTx(ctx, tx, payload.CardID, postgres)
	if err != nil {
		return nil, err
	}
	return runtimepipeline.ProveActivityRecoveryApproval(decision, card, continuation)
}

func ReadActivityRecoveryEventTx(ctx context.Context, tx *sql.Tx, dialect Dialect, eventID string) (events.Event, bool, error) {
	var admitted events.AdmittedEvent
	var found bool
	var err error
	if dialect == DialectSQLite {
		admitted, _, found, err = sqliteevents.LoadAdmitted(ctx, tx, eventID)
	} else {
		admitted, _, found, err = postgresevents.LoadAdmitted(ctx, tx, eventID)
	}
	return admitted.Event(), found, err
}
