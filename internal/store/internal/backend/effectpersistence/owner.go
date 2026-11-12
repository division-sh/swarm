package effectpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimeagentcontrol "github.com/division-sh/swarm/internal/runtime/agentcontrol"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	render "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	runtimeagentidentity "github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimeownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	storeagent "github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	storedelivery "github.com/division-sh/swarm/internal/store/internal/backend/delivery"
	storellm "github.com/division-sh/swarm/internal/store/internal/backend/llmpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	postgresbackend "github.com/division-sh/swarm/internal/store/internal/backend/postgres"
	storerunstate "github.com/division-sh/swarm/internal/store/internal/backend/runstate"
	sqlitebackend "github.com/division-sh/swarm/internal/store/internal/backend/sqlite"
	storerunhandoff "github.com/division-sh/swarm/internal/store/internal/runhandoff"
)

type schemaQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// This is the original check/settlement surface, not a provider lookup.
type nativeChannelChecks interface {
	RegisteredConfirmationCurrent(context.Context, interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, effects.Authority, bool, bool) (bool, error)
	LogoutEffectAuthorityCurrent(context.Context, interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, effects.Authority, bool, bool) (bool, error)
	SettleLogoutEffectTx(context.Context, *sql.Tx, effects.Settlement, bool) (bool, error)
}

type providerDrainDeliveryOwner interface {
	ProviderOriginSnapshotTx(context.Context, *sql.Tx, runtimedelivery.Claim) (runtimedelivery.Snapshot, error)
	ValidateSelectedProviderOriginTx(context.Context, *sql.Tx, runtimedelivery.Claim, runtimeagentidentity.Identity, runtimedelivery.ExecutionAuthority) error
	ValidateSelectedOriginExecutionTx(context.Context, *sql.Tx, runtimedelivery.Claim, string) error
	ClaimedAgentFlowOriginsTx(context.Context, *sql.Tx, runtimeflowidentity.RunScopedFlowInstance) ([]storedelivery.ClaimedFlowTurn, error)
	UncalledStartupClaims(context.Context, *mutationprotocol.Attempt, bool) ([]storedelivery.UncalledStartupClaim, error)
	ValidateUnstartedClaimOwnerTx(context.Context, *sql.Tx, runtimedelivery.Claim, runtimeflowidentity.RunScopedFlowInstance, string) error
	QueuedAgentFlowSnapshotsTx(context.Context, *sql.Tx, runtimeflowidentity.RunScopedFlowInstance) ([]runtimedelivery.Snapshot, error)
	CancelQueuedAgentTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Snapshot) (runtimedelivery.Snapshot, error)
	ProviderOriginPendingTx(context.Context, *sql.Tx, runtimedelivery.Claim) (bool, error)
	InspectProviderOriginRecoveryTx(context.Context, *sql.Tx, runtimedelivery.Claim, runtimedelivery.FailureDisposition, bool) (runtimedelivery.Status, bool, error)
	ProviderOriginRecoveryAbandonedTx(context.Context, *sql.Tx, runtimedelivery.Claim) (bool, error)
	ValidateProviderOriginTx(context.Context, *sql.Tx, runtimedelivery.Claim) error
	RenewProviderOriginTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, time.Duration) error
	SettleProviderOriginSuccessTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, []string, time.Duration) error
	SettleProviderCanceledOriginTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, runtimedelivery.CancellationReason, time.Duration) (runtimedelivery.Snapshot, error)
	SettleSelectedCanceledOriginRecoveryTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, string, runtimedelivery.CancellationReason, time.Duration) (runtimedelivery.Snapshot, error)
	SettleProviderOriginFailureTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, runtimedelivery.Settlement) error
	SettleProviderOriginRecoveryFailureTx(context.Context, *mutationprotocol.Attempt, runtimedelivery.Claim, runtimedelivery.Settlement, string) error
}

type providerDrainDirectiveOwner interface {
	ReadRetainedTurnOwnershipTx(context.Context, *sql.Tx, runtimeagentidentity.Identity, string) (events.InstanceOwnership, error)
	PrepareAgentTurnOwnershipTx(context.Context, *sql.Tx, runtimeagentcontrol.TurnInstanceSource, effects.LifecycleToken) (events.InstanceOwnership, error)
	PreparedDirectiveFlowOperationsTx(context.Context, *sql.Tx, runtimeflowidentity.RunScopedFlowInstance) ([]runtimeagentcontrol.DirectiveOperation, error)
	CancelPreparedDirectiveTx(context.Context, *mutationprotocol.Attempt, runtimeagentcontrol.DirectiveOperation, time.Time) (runtimeagentcontrol.DirectiveOperation, error)
	ExecutingDirectiveFlowOriginsTx(context.Context, *sql.Tx, runtimeflowidentity.RunScopedFlowInstance) ([]runtimeagentcontrol.DirectiveOperation, error)
	DirectiveTurnOriginTx(context.Context, *sql.Tx, runtimeagentcontrol.DirectiveExecutionOrigin, bool) (runtimeagentcontrol.DirectiveOperation, error)
	ProviderDirectiveOriginPendingTx(context.Context, *sql.Tx, runtimeagentcontrol.DirectiveExecutionOrigin, string, runtimeagentidentity.Identity) (bool, error)
	ValidateProviderDirectiveOriginTx(context.Context, *sql.Tx, runtimeagentcontrol.DirectiveExecutionOrigin, string, runtimeagentidentity.Identity) error
	RenewProviderDirectiveOriginTx(context.Context, *mutationprotocol.Attempt, runtimeagentcontrol.DirectiveExecutionOrigin, time.Time, time.Duration) error
	SettleProviderDirectiveOriginTx(context.Context, *mutationprotocol.Attempt, runtimeagentcontrol.DirectiveExecutionOrigin, runtimeagentcontrol.DirectiveOperationState, runtimefailures.Envelope, time.Time) error
	SettleProviderCanceledDirectiveTx(context.Context, *mutationprotocol.Attempt, runtimeagentcontrol.DirectiveExecutionOrigin, runtimedelivery.CancellationReason, time.Time) (runtimeagentcontrol.DirectiveOperation, error)
}

type canceledTurnPublicationOwner interface {
	CommitPublicationTx(context.Context, *mutationprotocol.Attempt, runtimebus.PublicationCommand) (runtimebus.CommittedPublication, error)
}

type EffectPostgresOwner struct {
	channelChecks     nativeChannelChecks
	processOperations preparedProcessOwner
	channelChanges    *render.ReconcileSignal
	backend           *postgresbackend.Backend
	requireCurrent    func() error
	lifecycle         mutationprotocol.CandidateWriter
	candidates        *storerunhandoff.CandidateCoordinator
	llm               *storellm.LLMPostgresOwner
	delivery          providerDrainDeliveryOwner
	directives        providerDrainDirectiveOwner
	publications      canceledTurnPublicationOwner
}

type EffectSQLiteOwner struct {
	channelChecks     nativeChannelChecks
	processOperations preparedProcessOwner
	channelChanges    *render.ReconcileSignal
	backend           *sqlitebackend.Backend
	requireCurrent    func() error
	lifecycle         mutationprotocol.CandidateWriter
	candidates        *storerunhandoff.CandidateCoordinator
	llm               *storellm.LLMSQLiteOwner
	delivery          providerDrainDeliveryOwner
	directives        providerDrainDirectiveOwner
	publications      canceledTurnPublicationOwner
}

type preparedProcessOwner interface {
	RunPreparedProcessOperation(context.Context, runtimeownership.PreparedProcessOperation) error
}

func (s *EffectPostgresOwner) BindPreparedProcessOwner(owner preparedProcessOwner) error {
	if owner == nil || s.processOperations != nil {
		return errors.New("PostgreSQL effects require one prepared process owner binding")
	}
	s.processOperations = owner
	return nil
}

func (s *EffectSQLiteOwner) BindPreparedProcessOwner(owner preparedProcessOwner) error {
	if owner == nil || s.processOperations != nil {
		return errors.New("SQLite effects require one prepared process owner binding")
	}
	s.processOperations = owner
	return nil
}

func (s *EffectPostgresOwner) BindCanceledTurnPublication(owner canceledTurnPublicationOwner) error {
	if s == nil || owner == nil || s.publications != nil {
		return errors.New("canceled-turn PostgreSQL publication owner must be bound exactly once")
	}
	s.publications = owner
	return nil
}

func (s *EffectSQLiteOwner) BindCanceledTurnPublication(owner canceledTurnPublicationOwner) error {
	if s == nil || owner == nil || s.publications != nil {
		return errors.New("canceled-turn SQLite publication owner must be bound exactly once")
	}
	s.publications = owner
	return nil
}

func (s *EffectPostgresOwner) BindChannelReconciliation(signal *render.ReconcileSignal) error {
	if s == nil || signal == nil || s.channelChanges != nil {
		return errors.New("postgres effect channel reconciliation requires one composition binding")
	}
	s.channelChanges = signal
	return nil
}

func (s *EffectSQLiteOwner) BindChannelReconciliation(signal *render.ReconcileSignal) error {
	if s == nil || signal == nil || s.channelChanges != nil {
		return errors.New("sqlite effect channel reconciliation requires one composition binding")
	}
	s.channelChanges = signal
	return nil
}

func (s *EffectPostgresOwner) publishChannelChanges(acknowledged, changed bool) error {
	if s == nil {
		return nil
	}
	return s.channelChanges.PublishAcknowledged(acknowledged && changed, render.ReconcileOrdinary)
}

func (s *EffectSQLiteOwner) publishChannelChanges(acknowledged, changed bool) error {
	if s == nil {
		return nil
	}
	return s.channelChanges.PublishAcknowledged(acknowledged && changed, render.ReconcileOrdinary)
}

func (s *EffectPostgresOwner) BindProviderDrainDirectives(owner providerDrainDirectiveOwner) error {
	if s == nil || owner == nil || s.directives != nil {
		return errors.New("provider-drain PostgreSQL directive owner must be bound exactly once")
	}
	s.directives = owner
	return nil
}

func (s *EffectSQLiteOwner) BindProviderDrainDirectives(owner providerDrainDirectiveOwner) error {
	if s == nil || owner == nil || s.directives != nil {
		return errors.New("provider-drain SQLite directive owner must be bound exactly once")
	}
	s.directives = owner
	return nil
}

func (s *EffectPostgresOwner) BindProviderDrainDelivery(owner providerDrainDeliveryOwner) error {
	if s == nil || owner == nil {
		return errors.New("provider-drain PostgreSQL delivery owner is required")
	}
	if s.delivery != nil {
		return errors.New("provider-drain PostgreSQL delivery owner is already bound")
	}
	s.delivery = owner
	return nil
}

func (s *EffectSQLiteOwner) BindProviderDrainDelivery(owner providerDrainDeliveryOwner) error {
	if s == nil || owner == nil {
		return errors.New("provider-drain SQLite delivery owner is required")
	}
	if s.delivery != nil {
		return errors.New("provider-drain SQLite delivery owner is already bound")
	}
	s.delivery = owner
	return nil
}

func NewPostgres(backend *postgresbackend.Backend, requireCurrent func() error, lifecycle mutationprotocol.CandidateWriter, candidates *storerunhandoff.CandidateCoordinator, llm *storellm.LLMPostgresOwner, channelChecks nativeChannelChecks) (*EffectPostgresOwner, error) {
	if backend == nil || !backend.Valid() || requireCurrent == nil || lifecycle == nil || candidates == nil || llm == nil || channelChecks == nil {
		return nil, errors.New("external-effect PostgreSQL owner dependencies are required")
	}
	return &EffectPostgresOwner{backend: backend, requireCurrent: requireCurrent, lifecycle: lifecycle, candidates: candidates, llm: llm, channelChecks: channelChecks}, nil
}

func NewSQLite(backend *sqlitebackend.Backend, requireCurrent func() error, lifecycle mutationprotocol.CandidateWriter, candidates *storerunhandoff.CandidateCoordinator, llm *storellm.LLMSQLiteOwner, channelChecks nativeChannelChecks) (*EffectSQLiteOwner, error) {
	if backend == nil || !backend.Valid() || requireCurrent == nil || lifecycle == nil || candidates == nil || llm == nil || channelChecks == nil {
		return nil, errors.New("external-effect SQLite owner dependencies are required")
	}
	return &EffectSQLiteOwner{backend: backend, requireCurrent: requireCurrent, lifecycle: lifecycle, candidates: candidates, llm: llm, channelChecks: channelChecks}, nil
}

const runLifecycleActiveStateSQLValues = storerunstate.ActiveStateSQLValues
const sqliteCurrentLeaseSQL = "datetime(substr(replace(CAST(lease_expires_at AS TEXT),'T',' '),1,19))>CURRENT_TIMESTAMP"
const conversationForkChatExecutionLease = 2 * time.Minute

var agentIdentityFields = storeagent.IdentityFields

func nullUUIDString(raw string) any {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	return raw
}

func sqliteNullString(raw string) any { return nullUUIDString(raw) }

func coalesce(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func requirePostgresRunActive(ctx context.Context, tx *sql.Tx, runID string) error {
	return storerunstate.RequirePostgresActiveTx(ctx, tx, runID)
}

func requireSQLiteRunActive(ctx context.Context, tx *sql.Tx, runID string) error {
	return storerunstate.RequireSQLiteActiveTx(ctx, tx, runID)
}

func requirePostgresRunActiveQuery(ctx context.Context, queryer storerunstate.RowQueryer, runID string) error {
	return storerunstate.RequirePostgresActiveQuery(ctx, queryer, runID)
}

func requireSQLiteRunActiveQuery(ctx context.Context, queryer storerunstate.RowQueryer, runID string) error {
	return storerunstate.RequireSQLiteActiveQuery(ctx, queryer, runID)
}

type conversationForkTimeValue struct {
	Time  time.Time
	Valid bool
}

func (v *conversationForkTimeValue) Scan(src any) error {
	parsed, valid, err := sqliteTimeValue(src)
	if err != nil {
		return err
	}
	v.Time = parsed
	v.Valid = valid
	return nil
}

func sqliteTimeValue(raw any) (time.Time, bool, error) {
	switch value := raw.(type) {
	case nil:
		return time.Time{}, false, nil
	case time.Time:
		return value.UTC(), !value.IsZero(), nil
	case string:
		return parseSQLiteTime(value)
	case []byte:
		return parseSQLiteTime(string(value))
	default:
		return time.Time{}, false, fmt.Errorf("unsupported SQLite time value %T", raw)
	}
}

func parseSQLiteTime(raw string) (time.Time, bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false, nil
	}
	formats := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999 -0700 MST",
		"2006-01-02 15:04:05 -0700 MST",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05",
	}
	var lastErr error
	for _, layout := range formats {
		parsed, err := time.Parse(layout, raw)
		if err == nil {
			return parsed.UTC(), true, nil
		}
		lastErr = err
	}
	return time.Time{}, false, lastErr
}

func firstNonNilError(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}
