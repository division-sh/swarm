package effects

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/google/uuid"
)

type CompletionUsageExactness string

const (
	CompletionUsageExact       CompletionUsageExactness = "exact"
	CompletionUsageEstimated   CompletionUsageExactness = "estimated"
	CompletionUsageUnavailable CompletionUsageExactness = "unavailable"
)

type CompletionUsage struct {
	Evidence                   CompletionEvidence       `json:"completion_evidence"`
	ResolvedModel              string                   `json:"resolved_model,omitempty"`
	Exactness                  CompletionUsageExactness `json:"usage_exactness"`
	InputTokens                *int64                   `json:"input_tokens,omitempty"`
	OutputTokens               *int64                   `json:"output_tokens,omitempty"`
	CacheReadInputTokens       *int64                   `json:"cache_read_input_tokens,omitempty"`
	CacheCreationInputTokens   *int64                   `json:"cache_creation_input_tokens,omitempty"`
	CacheCreation5mInputTokens *int64                   `json:"cache_creation_5m_input_tokens,omitempty"`
	CacheCreation1hInputTokens *int64                   `json:"cache_creation_1h_input_tokens,omitempty"`
	ProviderReportedCostUSD    *float64                 `json:"provider_reported_cost_usd,omitempty"`
}

func (u CompletionUsage) Validate() error {
	switch u.Exactness {
	case CompletionUsageExact, CompletionUsageEstimated:
		if u.InputTokens == nil || u.OutputTokens == nil || *u.InputTokens < 0 || *u.OutputTokens < 0 {
			return fmt.Errorf("completion %s usage requires non-negative input and output tokens", u.Exactness)
		}
	case CompletionUsageUnavailable:
		if u.InputTokens != nil || u.OutputTokens != nil {
			return fmt.Errorf("unavailable completion usage cannot carry input or output tokens")
		}
	default:
		return fmt.Errorf("completion usage exactness %q is invalid", u.Exactness)
	}
	for name, value := range map[string]*int64{
		"cache_read_input_tokens":        u.CacheReadInputTokens,
		"cache_creation_input_tokens":    u.CacheCreationInputTokens,
		"cache_creation_5m_input_tokens": u.CacheCreation5mInputTokens,
		"cache_creation_1h_input_tokens": u.CacheCreation1hInputTokens,
	} {
		if value != nil && *value < 0 {
			return fmt.Errorf("completion usage %s cannot be negative", name)
		}
	}
	if err := validateCompletionCost(u.ProviderReportedCostUSD); err != nil {
		return err
	}
	if u.CacheCreation5mInputTokens != nil || u.CacheCreation1hInputTokens != nil {
		if u.CacheCreationInputTokens == nil {
			return fmt.Errorf("completion cache-creation subtotals require the total")
		}
		var subtotal int64
		if u.CacheCreation5mInputTokens != nil {
			subtotal += *u.CacheCreation5mInputTokens
		}
		if u.CacheCreation1hInputTokens != nil {
			subtotal += *u.CacheCreation1hInputTokens
		}
		if subtotal > *u.CacheCreationInputTokens {
			return fmt.Errorf("completion cache-creation subtotals exceed the total")
		}
	}
	if u.InputTokens != nil && (u.CacheReadInputTokens != nil || u.CacheCreationInputTokens != nil) {
		var processedInput int64
		if u.CacheReadInputTokens != nil {
			processedInput += *u.CacheReadInputTokens
		}
		if u.CacheCreationInputTokens != nil {
			processedInput += *u.CacheCreationInputTokens
		}
		if processedInput > *u.InputTokens {
			return fmt.Errorf("completion cache input exceeds total input tokens")
		}
	}
	return nil
}

func (u CompletionUsage) ValidateEvidence() error {
	if err := u.Validate(); err != nil {
		return err
	}
	if err := u.Evidence.Validate(); err != nil {
		return err
	}
	if u.ResolvedModel != u.Evidence.ResolvedModel() {
		return fmt.Errorf("completion model contradicts observation evidence")
	}
	if u.Evidence.CostProvenance != u.CostProvenance() {
		return fmt.Errorf("completion cost provenance contradicts retained observations")
	}
	if (u.ProviderReportedCostUSD == nil) != (u.Evidence.ProviderReportedCostUSD == nil) ||
		(u.ProviderReportedCostUSD != nil && *u.ProviderReportedCostUSD != *u.Evidence.ProviderReportedCostUSD) {
		return fmt.Errorf("completion evidence contradicts reported total cost")
	}
	return nil
}

func (u CompletionUsage) CostProvenance() string {
	if u.ProviderReportedCostUSD != nil {
		return CompletionCostReported
	}
	if u.Exactness != CompletionUsageUnavailable && u.Evidence.CostProvenance != CompletionCostUnavailable {
		return CompletionCostEstimated
	}
	return CompletionCostUnavailable
}

type CompletionAgentTurn struct {
	TurnID              string
	RunID               string
	AgentID             string
	Identity            agentmemory.Identity
	SessionID           string
	Memory              agentmemory.Plan
	FlowInstance        string
	EntityID            string
	TriggerEventID      string
	TriggerEventType    string
	TaskID              string
	CapabilitySurfaceID string
	CapabilitySurface   json.RawMessage
	ToolCalls           json.RawMessage
	EmittedEvents       json.RawMessage
	RequestPayload      json.RawMessage
	ResponsePayload     json.RawMessage
	TurnBlocks          json.RawMessage
	ParseOK             bool
	LatencyMS           int
	RetryCount          int
	Failure             *runtimefailures.Envelope
}

func (t CompletionAgentTurn) Validate() error {
	if _, err := uuid.Parse(strings.TrimSpace(t.TurnID)); err != nil {
		return fmt.Errorf("completion agent turn id is invalid: %w", err)
	}
	if strings.TrimSpace(t.AgentID) == "" || strings.TrimSpace(t.SessionID) == "" || strings.TrimSpace(t.RunID) == "" {
		return fmt.Errorf("completion agent turn requires run, agent, and session identity")
	}
	identity := t.Identity.Normalize()
	if err := agentmemory.ValidateIdentity(identity, false); err != nil {
		return fmt.Errorf("completion agent turn concrete identity: %w", err)
	}
	if identity.RunID != strings.TrimSpace(t.RunID) ||
		identity.AgentID() != strings.TrimSpace(t.AgentID) ||
		identity.FlowInstance() != strings.Trim(strings.TrimSpace(t.FlowInstance), "/") {
		return fmt.Errorf("completion agent turn display identity does not match concrete identity")
	}
	memory := t.Memory
	if memory.Enabled && strings.TrimSpace(t.FlowInstance) == "" {
		return fmt.Errorf("memory-enabled completion agent turn requires flow instance identity")
	}
	if _, err := uuid.Parse(strings.TrimSpace(t.CapabilitySurfaceID)); err != nil || len(t.CapabilitySurface) == 0 {
		return fmt.Errorf("completion agent turn requires exact managed capability surface")
	}
	if _, err := uuid.Parse(strings.TrimSpace(t.SessionID)); err != nil {
		return fmt.Errorf("completion agent turn session id is invalid: %w", err)
	}
	if t.LatencyMS < 0 || t.RetryCount < 0 {
		return fmt.Errorf("completion agent turn latency and retry count cannot be negative")
	}
	return nil
}

type CompletionSpend struct {
	EntityID       string
	FlowInstance   string
	AgentID        string
	AgentIdentity  agentidentity.Identity
	Model          string
	ModelAlias     string
	BackendProfile string
	Provider       string
	Transport      string
	ResolvedModel  string
	CostUSD        float64
	InvocationType string
}

func (s CompletionSpend) Validate() error {
	if strings.TrimSpace(s.AgentID) == "" || strings.TrimSpace(s.Model) == "" ||
		strings.TrimSpace(s.BackendProfile) == "" || strings.TrimSpace(s.Provider) == "" || strings.TrimSpace(s.Transport) == "" ||
		strings.TrimSpace(s.InvocationType) == "" {
		return fmt.Errorf("completion spend requires complete provider and invocation identity")
	}
	if err := validateCompletionCost(&s.CostUSD); err != nil {
		return err
	}
	if !s.AgentIdentity.IsZero() {
		identity := s.AgentIdentity.Normalize()
		if err := identity.Validate(); err != nil {
			return fmt.Errorf("completion spend agent identity: %w", err)
		}
		if identity.AgentID() != strings.TrimSpace(s.AgentID) ||
			identity.FlowInstance() != strings.Trim(strings.TrimSpace(s.FlowInstance), "/") {
			return fmt.Errorf("completion spend display identity does not match concrete identity")
		}
	} else if strings.TrimSpace(s.FlowInstance) == "" {
		return fmt.Errorf("completion spend without concrete agent identity requires flow_instance evidence")
	}
	return nil
}

type CompletionSettlement struct {
	MaintenanceSurfaceID string
	Settlement           Settlement
	Usage                CompletionUsage
	AgentTurn            *CompletionAgentTurn
	Spend                CompletionSpend
	ProviderHead         *CompletionProviderHead
	Now                  time.Time
}

// DrainedCompletionSettlement is the immutable-only completion surface for an
// exact predecessor drain. It deliberately has no provider-head or output
// projection fields.
type DrainedCompletionSettlement struct {
	Settlement Settlement
	Usage      CompletionUsage
	AgentTurn  CompletionAgentTurn
	Spend      CompletionSpend
	Now        time.Time
}

func ProjectDrainedCompletionSettlement(attempt Attempt, settlement CompletionSettlement) (DrainedCompletionSettlement, error) {
	settlement = settlement.Clone()
	if settlement.AgentTurn == nil {
		return DrainedCompletionSettlement{}, fmt.Errorf("drained completion requires immutable agent-turn evidence")
	}
	settlement.ProviderHead = nil
	if err := settlement.Validate(attempt); err != nil {
		return DrainedCompletionSettlement{}, err
	}
	return DrainedCompletionSettlement{
		Settlement: settlement.Settlement,
		Usage:      settlement.Usage.Clone(),
		AgentTurn:  *settlement.AgentTurn,
		Spend:      settlement.Spend,
		Now:        settlement.Now,
	}, nil
}

func (s DrainedCompletionSettlement) CompletionSettlement() CompletionSettlement {
	turn := s.AgentTurn
	return (CompletionSettlement{
		Settlement: s.Settlement,
		Usage:      s.Usage.Clone(),
		AgentTurn:  &turn,
		Spend:      s.Spend,
		Now:        s.Now,
	}).Clone()
}

type CompletionSettlementDisposition string

const (
	CompletionSettlementCurrent      CompletionSettlementDisposition = "current"
	CompletionSettlementDrained      CompletionSettlementDisposition = "drained"
	CompletionSettlementEvidenceOnly CompletionSettlementDisposition = "evidence_only"
)

func (d CompletionSettlementDisposition) Valid() bool {
	return d == CompletionSettlementCurrent || d == CompletionSettlementDrained || d == CompletionSettlementEvidenceOnly
}

// CompletionSettlementResult is selected-store truth about a terminal
// settlement. Committed means COMMIT was acknowledged, including when later
// cleanup/handoff fails or a provider-head conflict was deliberately persisted.
// False does not prove rollback when COMMIT itself returned an error. Callers
// must preserve the result alongside errors, never replay the provider operation
// merely because live notification or acknowledgement was unavailable.
type CompletionSettlementResult struct {
	Committed     bool
	Disposition   CompletionSettlementDisposition
	SpendRecorded bool
	AttemptID     string
	EntityID      string
	Origin        CompletionOrigin
	OriginSettled bool
	Cancellation  *TurnCancellation
	Finalization  *ProviderDrainFinalization
	continuation  *Attempt
}

// AdmitCommittedCompletionContinuation binds selected-store continuation
// evidence to a successful current settlement result.
func AdmitCommittedCompletionContinuation(result CompletionSettlementResult, attempt Attempt) (CompletionSettlementResult, error) {
	continuation, ok := attempt.CompletionContinuation()
	if !result.Committed || result.Disposition != CompletionSettlementCurrent || !ok ||
		continuation.Phase != CompletionProjectionResponseSettled ||
		strings.TrimSpace(result.AttemptID) != strings.TrimSpace(attempt.AttemptID) ||
		result.Origin != attempt.Origin {
		return result, fmt.Errorf("completion settlement result does not match an admitted current continuation")
	}
	admitted := attempt
	result.continuation = &admitted
	return result, nil
}

func (r CompletionSettlementResult) Drained() bool {
	return r.Disposition == CompletionSettlementDrained
}

func (r CompletionSettlementResult) NoCurrentProjection() bool {
	return r.Disposition == CompletionSettlementDrained || r.Disposition == CompletionSettlementEvidenceOnly
}

type CompletionSpendProjection struct {
	AttemptID string
	EntityID  string
}

// CompletionSpendProjector refreshes runtime guardrail state from committed
// spend. It is a projection consumer and must never write accounting facts.
type CompletionSpendProjector interface {
	ProjectCommittedCompletionSpend(context.Context, CompletionSpendProjection)
}

type CompletionProviderHead struct {
	Identity             agentmemory.Identity
	SessionID            string
	LockOwner            string
	GrantID              string
	ExpectedProviderHead string
	NewProviderHead      string
}

func (s CompletionSettlement) Validate(attempt Attempt) error {
	if attempt.AttemptID == "" || attempt.Authority.ValidateCompletionAdapter(attempt.Adapter) != nil {
		return fmt.Errorf("completion settlement requires a valid completion attempt")
	}
	if err := s.Usage.ValidateEvidence(); err != nil {
		return err
	}
	if err := s.validateProviderEvidence(attempt); err != nil {
		return err
	}
	if err := s.Spend.Validate(); err != nil {
		return err
	}
	switch attempt.Authority.Target.Kind {
	case UsageTargetAgentTurn:
		if attempt.Authority.CompletionRequest.Purpose == ContextCompactionPurpose {
			if s.AgentTurn != nil || s.ProviderHead != nil || !attempt.Authority.Target.Memory.Enabled ||
				s.MaintenanceSurfaceID == "" || s.Settlement.CompletionProjectionPhase != "" || s.Spend.AgentIdentity.Normalize() != attempt.Authority.Target.AgentIdentity.Normalize() {
				return fmt.Errorf("context compaction cannot project a business turn or provider head")
			}
			break
		}
		if s.MaintenanceSurfaceID != "" {
			return fmt.Errorf("ordinary completion cannot carry maintenance evidence")
		}
		if s.AgentTurn == nil {
			return fmt.Errorf("agent-turn completion settlement requires turn evidence")
		}
		if err := s.AgentTurn.Validate(); err != nil {
			return err
		}
		target := attempt.Authority.Target
		if s.Spend.AgentIdentity.Normalize() != target.AgentIdentity.Normalize() {
			return fmt.Errorf("completion spend agent identity does not match completion target")
		}
		if !nonEmpty(target.AgentID, target.SessionID, target.RunID) {
			return fmt.Errorf("agent-turn completion target requires exact run, actor, and session coordinates")
		}
		if target.Memory != s.AgentTurn.Memory {
			return fmt.Errorf("completion target memory does not match agent turn evidence")
		}
		for _, coordinate := range []struct {
			name       string
			target     string
			turnRecord string
		}{
			{"turn_id", target.ID, s.AgentTurn.TurnID},
			{"agent_id", target.AgentID, s.AgentTurn.AgentID},
			{"session_id", target.SessionID, s.AgentTurn.SessionID},
			{"run_id", target.RunID, s.AgentTurn.RunID},
			{"flow_instance", target.FlowInstance, s.AgentTurn.FlowInstance},
			{"entity_id", target.EntityID, s.AgentTurn.EntityID},
		} {
			if strings.TrimSpace(coordinate.turnRecord) != strings.TrimSpace(coordinate.target) {
				return fmt.Errorf("completion target %s does not match agent turn evidence", coordinate.name)
			}
		}
	case UsageTargetConversationForkCompletion:
		if s.AgentTurn != nil {
			return fmt.Errorf("forkchat completion settlement cannot carry an agent turn")
		}
	default:
		return fmt.Errorf("completion settlement target kind %q is invalid", attempt.Authority.Target.Kind)
	}
	if s.Settlement.State != StateSettled && s.Settlement.State != StateTerminalFailure && s.Settlement.State != StateOutcomeUncertain {
		return fmt.Errorf("completion settlement state %q is invalid", s.Settlement.State)
	}
	if s.ProviderHead != nil {
		if attempt.Authority.Kind != AuthorityNormalAgent || s.Settlement.State != StateSettled ||
			!nonEmpty(s.ProviderHead.Identity.RunID, s.ProviderHead.Identity.AgentID(), s.ProviderHead.Identity.FlowInstance(), s.ProviderHead.SessionID, s.ProviderHead.LockOwner, s.ProviderHead.GrantID, s.ProviderHead.NewProviderHead) {
			return fmt.Errorf("completion provider-head promotion requires a successful normal-agent settlement and complete lease identity")
		}
		if err := s.ProviderHead.Identity.Validate(); err != nil {
			return fmt.Errorf("completion provider-head identity: %w", err)
		}
	}
	if s.Settlement.State == StateSettled && s.Settlement.Failure != nil {
		return fmt.Errorf("successful completion settlement cannot carry failure")
	}
	if s.Settlement.State != StateSettled && s.Settlement.Failure == nil {
		return fmt.Errorf("failed completion settlement requires failure evidence")
	}
	return nil
}

func (s CompletionSettlement) validateProviderEvidence(attempt Attempt) error {
	request := attempt.Authority.CompletionRequest
	if s.Usage.Evidence.Request != request || s.Spend.ResolvedModel != s.Usage.ResolvedModel ||
		s.Spend.Model != request.RequestedModel || s.Spend.ModelAlias != request.ModelAlias ||
		s.Spend.BackendProfile != request.BackendProfile || s.Spend.Provider != request.Provider || s.Spend.Transport != request.Transport {
		return fmt.Errorf("completion evidence contradicts admitted provider request")
	}
	if s.Usage.ProviderReportedCostUSD != nil && s.Spend.CostUSD != *s.Usage.ProviderReportedCostUSD {
		return fmt.Errorf("completion charge contradicts provider-reported total")
	}
	if s.Usage.CostProvenance() == CompletionCostUnavailable && s.Spend.CostUSD != 0 {
		return fmt.Errorf("unpriced completion cannot carry a charge")
	}
	return nil
}

func (s CompletionSettlement) Clone() CompletionSettlement {
	s.Settlement.InstanceOwnership = s.Settlement.InstanceOwnership.Clone()
	s.Usage = s.Usage.Clone()
	if s.AgentTurn != nil {
		turn := *s.AgentTurn
		turn.CapabilitySurface = append(json.RawMessage(nil), turn.CapabilitySurface...)
		turn.ToolCalls = append(json.RawMessage(nil), turn.ToolCalls...)
		turn.EmittedEvents = append(json.RawMessage(nil), turn.EmittedEvents...)
		turn.RequestPayload = append(json.RawMessage(nil), turn.RequestPayload...)
		turn.ResponsePayload = append(json.RawMessage(nil), turn.ResponsePayload...)
		turn.TurnBlocks = append(json.RawMessage(nil), turn.TurnBlocks...)
		s.AgentTurn = &turn
	}
	return s
}
