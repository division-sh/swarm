package storetest

import (
	"context"

	"github.com/division-sh/swarm/internal/store/internal/backend/agentpersistence"
	"github.com/division-sh/swarm/internal/store/internal/backend/runforkpersistence"
)

type PostgresRunRowHold = agentpersistence.PostgresRunRowHoldForTest

func HoldPostgresRunRow(ctx context.Context, dsn, run string) (*PostgresRunRowHold, error) {
	return agentpersistence.HoldPostgresRunRowForTest(ctx, dsn, run)
}

func SharePostgresRunRow(ctx context.Context, dsn, run string) (*PostgresRunRowHold, error) {
	return agentpersistence.SharePostgresRunRowForTest(ctx, dsn, run)
}

func HoldPostgresSpend(ctx context.Context, dsn string) (*PostgresRunRowHold, error) {
	return agentpersistence.HoldPostgresSpendForTest(ctx, dsn)
}

func DamageForkDeliveryRun(ctx context.Context, backend, location, run string) error {
	return runforkpersistence.DamageForkDeliveryRunForTest(ctx, backend, location, run)
}
