package budgetspendstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/division-sh/swarm/internal/runtime/budgetspend"
)

func (s *BudgetPostgresOwner) ReadMonthlySpend(ctx context.Context, query budgetspend.MonthlyQuery) ([]budgetspend.MonthlyScope, error) {
	return readMonthlySpend(ctx, s.backend, query, "::uuid")
}

func (s *BudgetSQLiteOwner) ReadMonthlySpend(ctx context.Context, query budgetspend.MonthlyQuery) ([]budgetspend.MonthlyScope, error) {
	return readMonthlySpend(ctx, s.backend, query, "")
}

func readMonthlySpend(ctx context.Context, reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, query budgetspend.MonthlyQuery, uuidCast string) ([]budgetspend.MonthlyScope, error) {
	// The run selects entity scopes, not ledger rows. Spend is counted across
	// the complete cap scope and UTC month, including other runs.
	rows, err := reader.QueryContext(ctx, `WITH scopes(kind, entity_id, cap) AS (
		SELECT 'system', '', CAST($4 AS INTEGER) UNION ALL
		SELECT 'global', '', CAST($5 AS INTEGER) UNION ALL
		SELECT 'entity', CAST(entity_id AS TEXT), CAST($6 AS INTEGER) FROM flow_instances
		WHERE run_id=$1`+uuidCast+` AND entity_id IS NOT NULL GROUP BY entity_id
	)
	SELECT scopes.kind, scopes.entity_id, scopes.cap, COALESCE(SUM(ledger.cost_usd),0),
		COUNT(ledger.ledger_id) FILTER (WHERE ledger.cost_usd IS NULL)
	FROM scopes LEFT JOIN spend_ledger ledger ON ledger.execution_mode='live'
		AND ledger.created_at >= $2 AND ledger.created_at < $3
		AND (scopes.kind='system' OR (scopes.kind='global' AND ledger.entity_id IS NULL)
			OR (scopes.kind='entity' AND CAST(ledger.entity_id AS TEXT)=scopes.entity_id))
	WHERE scopes.cap > 0 GROUP BY scopes.kind, scopes.entity_id, scopes.cap
	ORDER BY scopes.kind, scopes.entity_id`, query.RunID, query.Start, query.Start.AddDate(0, 1, 0), query.System, query.Global, query.Entity)
	if err != nil {
		return nil, fmt.Errorf("read monthly budget spend: %w", err)
	}
	defer rows.Close()
	var result []budgetspend.MonthlyScope
	for rows.Next() {
		row := budgetspend.MonthlyScope{MonthStartUTC: query.Start}
		if err := rows.Scan(&row.Scope, &row.EntityID, &row.CapUSD, &row.KnownSpendUSD, &row.UnpricedCalls); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	return result, rows.Err()
}
