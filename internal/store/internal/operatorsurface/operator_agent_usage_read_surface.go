package operatorsurface

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
)

// OperatorAgentUsageReadStore is the backend-neutral owner for the public
// per-agent usage read surface over canonical spend_ledger facts.
type OperatorAgentUsageReadStore interface {
	LoadOperatorAgentUsage(context.Context, agentidentity.Identity, operatorread.OperatorAgentUsageOptions) (operatorread.OperatorAgentUsage, error)
}

var _ OperatorAgentUsageReadStore = (*AgentPostgres)(nil)
var _ OperatorAgentUsageReadStore = (*AgentSQLite)(nil)

func (s *AgentPostgres) LoadOperatorAgentUsage(ctx context.Context, identity agentidentity.Identity, opts operatorread.OperatorAgentUsageOptions) (operatorread.OperatorAgentUsage, error) {
	identity = identity.Normalize()
	if err := identity.Validate(); err != nil {
		return operatorread.OperatorAgentUsage{}, operatorread.ErrAgentNotFound
	}
	if err := validateOperatorAgentUsageWindow(opts); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	if err := s.requireAgentUsageAccess(); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	if err := s.ensureAgentUsageAgentExists(ctx, identity); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	breakdown, err := s.loadAgentUsageBreakdown(ctx, identity, opts)
	if err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	return buildOperatorAgentUsage(identity.AgentID(), opts, breakdown)
}

func (s *AgentSQLite) LoadOperatorAgentUsage(ctx context.Context, identity agentidentity.Identity, opts operatorread.OperatorAgentUsageOptions) (operatorread.OperatorAgentUsage, error) {
	identity = identity.Normalize()
	if err := identity.Validate(); err != nil {
		return operatorread.OperatorAgentUsage{}, operatorread.ErrAgentNotFound
	}
	if err := validateOperatorAgentUsageWindow(opts); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	if err := s.requireAgentUsageAccess(); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	if err := s.ensureAgentUsageAgentExists(ctx, identity); err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	breakdown, err := s.loadAgentUsageBreakdown(ctx, identity, opts)
	if err != nil {
		return operatorread.OperatorAgentUsage{}, err
	}
	return buildOperatorAgentUsage(identity.AgentID(), opts, breakdown)
}

func buildOperatorAgentUsage(agentID string, opts operatorread.OperatorAgentUsageOptions, breakdown []operatorread.OperatorAgentUsageBreakdown) (operatorread.OperatorAgentUsage, error) {
	result := operatorread.OperatorAgentUsage{
		AgentID:   agentID,
		Window:    operatorread.OperatorAgentUsageWindow{Since: copyTimePtr(opts.Since), Until: copyTimePtr(opts.Until)},
		Breakdown: breakdown,
	}
	if result.Breakdown == nil {
		result.Breakdown = []operatorread.OperatorAgentUsageBreakdown{}
	}
	for _, row := range breakdown {
		switch row.UsageAccounting {
		case operatorread.AgentUsageAccountingExact:
			result.Usage.Exact = addOperatorAgentUsageTotals(result.Usage.Exact, row.Totals)
		case operatorread.AgentUsageAccountingEstimated:
			result.Usage.Estimated = addOperatorAgentUsageTotals(result.Usage.Estimated, row.Totals)
		default:
			return operatorread.OperatorAgentUsage{}, fmt.Errorf("agent usage read owner returned unsupported usage_accounting %q", row.UsageAccounting)
		}
	}
	return result, nil
}

func validateOperatorAgentUsageWindow(opts operatorread.OperatorAgentUsageOptions) error {
	if opts.Since != nil && opts.Until != nil && !opts.Since.Before(*opts.Until) {
		return fmt.Errorf("agent usage window requires since before until")
	}
	return nil
}

func copyTimePtr(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copied := value.UTC()
	return &copied
}

func addOperatorAgentUsageTotals(a, b operatorread.OperatorAgentUsageTotals) operatorread.OperatorAgentUsageTotals {
	return operatorread.OperatorAgentUsageTotals{
		LedgerEntries:            a.LedgerEntries + b.LedgerEntries,
		UnpricedEntries:          a.UnpricedEntries + b.UnpricedEntries,
		EntriesWithoutCounts:     a.EntriesWithoutCounts + b.EntriesWithoutCounts,
		InputTokens:              a.InputTokens + b.InputTokens,
		OutputTokens:             a.OutputTokens + b.OutputTokens,
		CostUSD:                  a.CostUSD + b.CostUSD,
		EstimatedCostUSD:         a.EstimatedCostUSD + b.EstimatedCostUSD,
		ProviderReportedCostUSD:  a.ProviderReportedCostUSD + b.ProviderReportedCostUSD,
		ReservationExhaustionUSD: a.ReservationExhaustionUSD + b.ReservationExhaustionUSD,
		UnattributedCostUSD:      a.UnattributedCostUSD + b.UnattributedCostUSD,
	}
}

func (s *AgentPostgres) requireAgentUsageAccess() error {
	return s.requireCurrentSchema()
}

func (s *AgentSQLite) requireAgentUsageAccess() error {
	return s.requireCurrentSchema()
}

func (s *AgentPostgres) ensureAgentUsageAgentExists(ctx context.Context, identity agentidentity.Identity) error {
	fields, err := agentIdentityFields(identity)
	if err != nil {
		return operatorread.ErrAgentNotFound
	}
	var exists bool
	if err := s.backend.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM agents
			WHERE run_id = $1::uuid
			  AND agent_id = $2
			  AND agent_name_owner = $3
			  AND agent_name_source = $4
			  AND agent_route_presence = $5
			  AND flow_scope_key = $6
			  AND flow_instance_id = $7
			  AND flow_instance = $8
			  AND status NOT IN ('terminated', 'ephemeral')
		)
	`, fields.RunID, fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath).Scan(&exists); err != nil {
		return fmt.Errorf("load agent usage agent: %w", err)
	}
	if !exists {
		return operatorread.ErrAgentNotFound
	}
	return nil
}

func (s *AgentSQLite) ensureAgentUsageAgentExists(ctx context.Context, identity agentidentity.Identity) error {
	fields, err := agentIdentityFields(identity)
	if err != nil {
		return operatorread.ErrAgentNotFound
	}
	var count int
	if err := s.backend.QueryRowContext(ctx, `
		SELECT COUNT(1)
		FROM agents
		WHERE run_id = ?
		  AND agent_id = ?
		  AND agent_name_owner = ?
		  AND agent_name_source = ?
		  AND agent_route_presence = ?
		  AND flow_scope_key = ?
		  AND flow_instance_id = ?
		  AND flow_instance = ?
		  AND status NOT IN ('terminated', 'ephemeral')
	`, fields.RunID, fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence,
		fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath).Scan(&count); err != nil {
		return fmt.Errorf("load agent usage agent: %w", err)
	}
	if count == 0 {
		return operatorread.ErrAgentNotFound
	}
	return nil
}

func (s *AgentPostgres) loadAgentUsageBreakdown(ctx context.Context, identity agentidentity.Identity, opts operatorread.OperatorAgentUsageOptions) ([]operatorread.OperatorAgentUsageBreakdown, error) {
	fields, err := identity.StorageFields()
	if err != nil {
		return nil, err
	}
	args := []any{fields.RunID, fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath}
	windowClause := strings.Builder{}
	if opts.Since != nil {
		args = append(args, opts.Since.UTC())
		windowClause.WriteString(fmt.Sprintf("\n		  AND created_at >= $%d", len(args)))
	}
	if opts.Until != nil {
		args = append(args, opts.Until.UTC())
		windowClause.WriteString(fmt.Sprintf("\n		  AND created_at < $%d", len(args)))
	}
	rows, err := s.backend.QueryContext(ctx, fmt.Sprintf(`
		WITH usage_rows AS (
			SELECT
				execution_mode,
				usage_accounting,
				invocation_type,
				model,
				COALESCE(NULLIF(BTRIM(model_alias), ''), 'unknown') AS model_alias,
				COALESCE(NULLIF(BTRIM(backend_profile), ''), 'unknown') AS backend_profile,
				COALESCE(NULLIF(BTRIM(provider), ''), 'unknown') AS provider,
				COALESCE(NULLIF(BTRIM(transport), ''), 'unknown') AS transport,
				COALESCE(resolved_model, '') AS resolved_model,
				completion_evidence,
				accounting_basis,
				COALESCE(completion_evidence->>'cost_provenance', 'unattributed') AS cost_provenance,
				input_tokens,
				output_tokens,
				cost_usd
			FROM spend_ledger
			WHERE run_id = $1::uuid
			  AND agent_id = $2
			  AND agent_name_owner = $3
			  AND agent_name_source = $4
			  AND agent_route_presence = $5
			  AND COALESCE(agent_flow_scope_key, '') = $6
			  AND COALESCE(agent_flow_instance_id, '') = $7
			  AND flow_instance = $8
			  %s
		)
		SELECT
			execution_mode,
			usage_accounting,
			invocation_type,
			model,
			model_alias,
			backend_profile,
			provider,
			transport,
			resolved_model,
			COUNT(*)::int,
			COUNT(*) FILTER (WHERE cost_usd IS NULL)::int,
			COUNT(accounting_basis)::int,
			COALESCE(SUM(input_tokens) FILTER (WHERE accounting_basis IS NULL), 0)::bigint,
			COALESCE(SUM(output_tokens) FILTER (WHERE accounting_basis IS NULL), 0)::bigint,
			COALESCE(SUM(cost_usd), 0)::float8,
			COALESCE(SUM(CASE WHEN cost_provenance='locally_estimated' THEN cost_usd ELSE 0 END), 0)::float8,
			COALESCE(SUM(CASE WHEN cost_provenance='provider_reported' THEN cost_usd ELSE 0 END), 0)::float8,
			COALESCE(SUM(CASE WHEN cost_provenance='reservation_exhaustion' THEN cost_usd ELSE 0 END), 0)::float8,
			COALESCE(SUM(CASE WHEN cost_provenance='unattributed' THEN cost_usd ELSE 0 END), 0)::float8,
			COALESCE(completion_evidence::text, ''), cost_provenance
		FROM usage_rows
		GROUP BY execution_mode, usage_accounting, invocation_type, model, model_alias, backend_profile, provider, transport, resolved_model, completion_evidence, cost_provenance
		ORDER BY CASE execution_mode WHEN 'live' THEN 0 ELSE 1 END ASC, CASE usage_accounting WHEN 'exact' THEN 0 WHEN 'estimated' THEN 1 ELSE 2 END ASC, invocation_type ASC, model ASC, model_alias ASC
	`, windowClause.String()), args...)
	if err != nil {
		return nil, fmt.Errorf("load agent usage breakdown: %w", err)
	}
	defer rows.Close()

	var out []operatorread.OperatorAgentUsageBreakdown
	for rows.Next() {
		var row operatorread.OperatorAgentUsageBreakdown
		var evidenceRaw string
		if err := rows.Scan(
			&row.ExecutionMode,
			&row.UsageAccounting,
			&row.InvocationType,
			&row.Model,
			&row.ModelAlias,
			&row.BackendProfile,
			&row.Provider,
			&row.Transport,
			&row.ResolvedModel,
			&row.Totals.LedgerEntries,
			&row.Totals.UnpricedEntries, &row.Totals.EntriesWithoutCounts,
			&row.Totals.InputTokens,
			&row.Totals.OutputTokens,
			&row.Totals.CostUSD, &row.Totals.EstimatedCostUSD, &row.Totals.ProviderReportedCostUSD,
			&row.Totals.ReservationExhaustionUSD, &row.Totals.UnattributedCostUSD, &evidenceRaw, &row.CostProvenance,
		); err != nil {
			return nil, fmt.Errorf("scan agent usage breakdown: %w", err)
		}
		row.UsageAccounting = strings.TrimSpace(row.UsageAccounting)
		row.ExecutionMode = strings.TrimSpace(row.ExecutionMode)
		row.InvocationType = strings.TrimSpace(row.InvocationType)
		row.Model = strings.TrimSpace(row.Model)
		row.ModelAlias = strings.TrimSpace(row.ModelAlias)
		row.BackendProfile = strings.TrimSpace(row.BackendProfile)
		row.Provider = strings.TrimSpace(row.Provider)
		row.Transport = strings.TrimSpace(row.Transport)
		if err := projectAgentUsageCompletionEvidence(&row, evidenceRaw); err != nil {
			return nil, err
		}
		row.CostDisplay = operatorUsageCostDisplay(row.ExecutionMode, row.CostProvenance, row.Totals.CostUSD)
		if err := validateOperatorAgentUsageBreakdown(row); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read agent usage breakdown: %w", err)
	}
	return out, nil
}

func (s *AgentSQLite) loadAgentUsageBreakdown(ctx context.Context, identity agentidentity.Identity, opts operatorread.OperatorAgentUsageOptions) ([]operatorread.OperatorAgentUsageBreakdown, error) {
	fields, err := identity.StorageFields()
	if err != nil {
		return nil, err
	}
	args := []any{fields.RunID, fields.AgentID, fields.NameOwner, fields.NameSource, fields.RoutePresence, fields.FlowScopeKey, fields.FlowInstanceID, fields.FlowInstancePath}
	windowClause := strings.Builder{}
	if opts.Since != nil {
		args = append(args, opts.Since.UTC())
		windowClause.WriteString("\n		  AND created_at >= ?")
	}
	if opts.Until != nil {
		args = append(args, opts.Until.UTC())
		windowClause.WriteString("\n		  AND created_at < ?")
	}
	rows, err := s.backend.QueryContext(ctx, fmt.Sprintf(`
		WITH usage_rows AS (
			SELECT
				execution_mode,
				usage_accounting,
				invocation_type,
				model,
				COALESCE(NULLIF(trim(model_alias), ''), 'unknown') AS model_alias,
				COALESCE(NULLIF(trim(backend_profile), ''), 'unknown') AS backend_profile,
				COALESCE(NULLIF(trim(provider), ''), 'unknown') AS provider,
				COALESCE(NULLIF(trim(transport), ''), 'unknown') AS transport,
				COALESCE(resolved_model, '') AS resolved_model,
				completion_evidence,
				accounting_basis,
				COALESCE(json_extract(completion_evidence, '$.cost_provenance'), 'unattributed') AS cost_provenance,
				input_tokens,
				output_tokens,
				cost_usd
			FROM spend_ledger
			WHERE run_id = ?
			  AND agent_id = ?
			  AND agent_name_owner = ?
			  AND agent_name_source = ?
			  AND agent_route_presence = ?
			  AND COALESCE(agent_flow_scope_key, '') = ?
			  AND COALESCE(agent_flow_instance_id, '') = ?
			  AND flow_instance = ?
			  %s
		)
		SELECT
			execution_mode,
			usage_accounting,
			invocation_type,
			model,
			model_alias,
			backend_profile,
			provider,
			transport,
			resolved_model,
			COUNT(*),
			COUNT(*) FILTER (WHERE cost_usd IS NULL),
			COUNT(accounting_basis),
			COALESCE(SUM(input_tokens) FILTER (WHERE accounting_basis IS NULL), 0),
			COALESCE(SUM(output_tokens) FILTER (WHERE accounting_basis IS NULL), 0),
			COALESCE(SUM(cost_usd), 0),
			COALESCE(SUM(CASE WHEN cost_provenance='locally_estimated' THEN cost_usd ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN cost_provenance='provider_reported' THEN cost_usd ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN cost_provenance='reservation_exhaustion' THEN cost_usd ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN cost_provenance='unattributed' THEN cost_usd ELSE 0 END), 0),
			COALESCE(completion_evidence, ''), cost_provenance
		FROM usage_rows
		GROUP BY execution_mode, usage_accounting, invocation_type, model, model_alias, backend_profile, provider, transport, resolved_model, completion_evidence, cost_provenance
		ORDER BY CASE execution_mode WHEN 'live' THEN 0 ELSE 1 END ASC, CASE usage_accounting WHEN 'exact' THEN 0 WHEN 'estimated' THEN 1 ELSE 2 END ASC, invocation_type ASC, model ASC, model_alias ASC
	`, windowClause.String()), args...)
	if err != nil {
		return nil, fmt.Errorf("load agent usage breakdown: %w", err)
	}
	defer rows.Close()

	var out []operatorread.OperatorAgentUsageBreakdown
	for rows.Next() {
		var row operatorread.OperatorAgentUsageBreakdown
		var evidenceRaw string
		if err := rows.Scan(
			&row.ExecutionMode,
			&row.UsageAccounting,
			&row.InvocationType,
			&row.Model,
			&row.ModelAlias,
			&row.BackendProfile,
			&row.Provider,
			&row.Transport,
			&row.ResolvedModel,
			&row.Totals.LedgerEntries,
			&row.Totals.UnpricedEntries, &row.Totals.EntriesWithoutCounts,
			&row.Totals.InputTokens,
			&row.Totals.OutputTokens,
			&row.Totals.CostUSD, &row.Totals.EstimatedCostUSD, &row.Totals.ProviderReportedCostUSD,
			&row.Totals.ReservationExhaustionUSD, &row.Totals.UnattributedCostUSD, &evidenceRaw, &row.CostProvenance,
		); err != nil {
			return nil, fmt.Errorf("scan agent usage breakdown: %w", err)
		}
		row.UsageAccounting = strings.TrimSpace(row.UsageAccounting)
		row.ExecutionMode = strings.TrimSpace(row.ExecutionMode)
		row.InvocationType = strings.TrimSpace(row.InvocationType)
		row.Model = strings.TrimSpace(row.Model)
		row.ModelAlias = strings.TrimSpace(row.ModelAlias)
		row.BackendProfile = strings.TrimSpace(row.BackendProfile)
		row.Provider = strings.TrimSpace(row.Provider)
		row.Transport = strings.TrimSpace(row.Transport)
		if err := projectAgentUsageCompletionEvidence(&row, evidenceRaw); err != nil {
			return nil, err
		}
		row.CostDisplay = operatorUsageCostDisplay(row.ExecutionMode, row.CostProvenance, row.Totals.CostUSD)
		if err := validateOperatorAgentUsageBreakdown(row); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read agent usage breakdown: %w", err)
	}
	return out, nil
}

func validateOperatorAgentUsageBreakdown(row operatorread.OperatorAgentUsageBreakdown) error {
	if mode, ok := executionmode.Parse(row.ExecutionMode); !ok || string(mode) != row.ExecutionMode {
		return fmt.Errorf("agent usage read owner returned unsupported execution_mode %q", row.ExecutionMode)
	}
	switch row.UsageAccounting {
	case operatorread.AgentUsageAccountingExact, operatorread.AgentUsageAccountingEstimated:
	default:
		return fmt.Errorf("agent usage read owner returned unsupported usage_accounting %q", row.UsageAccounting)
	}
	if row.InvocationType == "" {
		return fmt.Errorf("agent usage read owner returned empty invocation_type")
	}
	if row.Model == "" {
		return fmt.Errorf("agent usage read owner returned empty model")
	}
	if row.ModelAlias == "" {
		return fmt.Errorf("agent usage read owner returned empty model_alias")
	}
	if row.BackendProfile == "" {
		return fmt.Errorf("agent usage read owner returned empty backend_profile")
	}
	if row.Provider == "" {
		return fmt.Errorf("agent usage read owner returned empty provider")
	}
	if row.Transport == "" {
		return fmt.Errorf("agent usage read owner returned empty transport")
	}
	if row.Totals.LedgerEntries < 0 || row.Totals.InputTokens < 0 || row.Totals.OutputTokens < 0 {
		return fmt.Errorf("agent usage read owner returned negative totals")
	}
	for _, cost := range []float64{row.Totals.CostUSD, row.Totals.EstimatedCostUSD, row.Totals.ProviderReportedCostUSD, row.Totals.ReservationExhaustionUSD, row.Totals.UnattributedCostUSD} {
		if cost < 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
			return fmt.Errorf("agent usage read owner returned invalid costs")
		}
	}
	return nil
}

func projectAgentUsageCompletionEvidence(row *operatorread.OperatorAgentUsageBreakdown, raw string) error {
	if raw == "" {
		if row.CostProvenance != "unattributed" {
			return fmt.Errorf("agent usage provenance lacks completion evidence")
		}
		return nil
	}
	evidence, err := runtimeeffects.DecodeCompletionEvidence([]byte(raw))
	if err != nil {
		return fmt.Errorf("decode agent usage completion evidence: %w", err)
	}
	request := runtimeeffects.CompletionRequest{RequestedModel: row.Model, ModelAlias: row.ModelAlias, BackendProfile: row.BackendProfile, Provider: row.Provider, Transport: row.Transport}
	if err := evidence.ValidateRequest(request, row.ResolvedModel); err != nil || evidence.CostProvenance != row.CostProvenance {
		return fmt.Errorf("agent usage columns contradict completion evidence")
	}
	row.CompletionEvidence = &evidence
	return nil
}

func operatorUsageCostDisplay(mode, provenance string, cost float64) string {
	if strings.TrimSpace(mode) == string(executionmode.Mock) {
		return fmt.Sprintf("~$%.6f (mock estimate)", cost)
	}
	switch provenance {
	case runtimeeffects.CompletionCostReported:
		return fmt.Sprintf("$%.6f (provider reported)", cost)
	case runtimeeffects.CompletionCostEstimated:
		return fmt.Sprintf("~$%.6f (local estimate)", cost)
	case runtimeeffects.CompletionCostReservation:
		return fmt.Sprintf("$%.6f (reservation exhaustion)", cost)
	default:
		return fmt.Sprintf("$%.6f (%s)", cost, provenance)
	}
}
