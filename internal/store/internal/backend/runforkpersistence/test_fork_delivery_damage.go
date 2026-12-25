package runforkpersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"

	"github.com/google/uuid"
)

// DamageForkDeliveryRunForTest makes the captured deliveries of a stopped
// fixture's run name another run as their own.
func DamageForkDeliveryRunForTest(ctx context.Context, backend, location, run string) (err error) {
	update := `UPDATE run_fork_fact_revisions SET fact=REPLACE(CAST(fact AS TEXT), $1, $2) WHERE run_id=$1 AND family='event_deliveries'`
	switch backend {
	case "sqlite":
		path := url.URL{Scheme: "file", Path: location, RawQuery: "mode=rw&_pragma=busy_timeout(3000)"}
		location = path.String()
	case "postgres":
		update = `UPDATE run_fork_fact_revisions SET fact=REPLACE(CAST(fact AS TEXT), $1::text, $2::text)::jsonb WHERE run_id=$1::text::uuid AND family='event_deliveries'`
	default:
		return fmt.Errorf("unsupported store %q", backend)
	}
	db, err := sql.Open(backend, location)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	result, err := db.ExecContext(ctx, update, run, uuid.NewString())
	if err != nil {
		return err
	}
	if changed, err := result.RowsAffected(); err != nil || changed == 0 {
		return fmt.Errorf("damaged %d deliveries: %w", changed, err)
	}
	return nil
}
