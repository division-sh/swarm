package runbundle

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimerunbundle "github.com/division-sh/swarm/internal/runtime/runbundle"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/sourceartifact"
	postgresbackend "github.com/division-sh/swarm/internal/store/internal/backend/postgres"
	sqlitebackend "github.com/division-sh/swarm/internal/store/internal/backend/sqlite"
	"github.com/google/uuid"
)

type Postgres struct{ backend *postgresbackend.Backend }
type SQLite struct{ backend *sqlitebackend.Backend }

func NewPostgres(backend *postgresbackend.Backend) (*Postgres, error) {
	if backend == nil || !backend.Valid() {
		return nil, fmt.Errorf("postgres run-bundle owner requires backend")
	}
	return &Postgres{backend: backend}, nil
}

func NewSQLite(backend *sqlitebackend.Backend) (*SQLite, error) {
	if backend == nil || !backend.Valid() {
		return nil, fmt.Errorf("sqlite run-bundle owner requires backend")
	}
	return &SQLite{backend: backend}, nil
}

func (o *Postgres) Load(ctx context.Context, runID string) (runtimerunbundle.Availability, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return runtimerunbundle.Availability{}, fmt.Errorf("run_id is required")
	}
	var availability runtimerunbundle.Availability
	err := o.backend.RunReadTransaction(ctx, func(txctx context.Context, tx *sql.Tx) error {
		var err error
		availability, err = loadPostgres(txctx, tx, runID)
		return err
	})
	return availability, err
}

func loadPostgres(ctx context.Context, queryer rowQueryer, runID string) (runtimerunbundle.Availability, error) {
	var row availabilityRow
	err := queryer.QueryRowContext(ctx, `
		SELECT run_id::text, status, bundle_hash, source_root_directory
		FROM runs
		WHERE run_id = $1::uuid
	`, runID).Scan(&row.RunID, &row.Status, &row.BundleHash, &row.RootDirectory)
	if errors.Is(err, sql.ErrNoRows) {
		return runtimerunbundle.Availability{}, fmt.Errorf("run %s not found: %w", runID, runtimerunbundle.ErrRunNotFound)
	}
	if err != nil {
		return runtimerunbundle.Availability{}, fmt.Errorf("load postgres run bundle availability: %w", err)
	}
	if err := loadPostgresSourceArtifactPresence(ctx, queryer, &row); err != nil {
		return runtimerunbundle.Availability{}, err
	}
	return classify(row)
}

func (o *SQLite) Load(ctx context.Context, runID string) (runtimerunbundle.Availability, error) {
	runID = strings.TrimSpace(runID)
	if _, err := uuid.Parse(runID); err != nil {
		return runtimerunbundle.Availability{}, fmt.Errorf("run %s not found: %w", runID, runtimerunbundle.ErrRunNotFound)
	}
	var availability runtimerunbundle.Availability
	err := o.backend.RunReadTransaction(ctx, func(txctx context.Context, tx *sql.Tx) error {
		var err error
		availability, err = loadSQLite(txctx, tx, runID)
		return err
	})
	return availability, err
}

func loadSQLite(ctx context.Context, queryer rowQueryer, runID string) (runtimerunbundle.Availability, error) {
	var row availabilityRow
	err := queryer.QueryRowContext(ctx, `
		SELECT run_id, status, bundle_hash, source_root_directory
		FROM runs
		WHERE run_id = ?
	`, runID).Scan(&row.RunID, &row.Status, &row.BundleHash, &row.RootDirectory)
	if errors.Is(err, sql.ErrNoRows) {
		return runtimerunbundle.Availability{}, fmt.Errorf("run %s not found: %w", runID, runtimerunbundle.ErrRunNotFound)
	}
	if err != nil {
		return runtimerunbundle.Availability{}, fmt.Errorf("load sqlite run bundle availability: %w", err)
	}
	if err := loadSQLiteSourceArtifactPresence(ctx, queryer, &row); err != nil {
		return runtimerunbundle.Availability{}, err
	}
	return classify(row)
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func loadPostgresSourceArtifactPresence(ctx context.Context, queryer rowQueryer, row *availabilityRow) error {
	if err := queryer.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM source_artifacts WHERE bundle_hash = $1),
		EXISTS (SELECT 1 FROM source_root_admissions WHERE bundle_hash = $1 AND root_directory = $2)`, row.BundleHash, row.RootDirectory).Scan(&row.SourceArtifactPresent, &row.RootAdmissionPresent); err != nil {
		return fmt.Errorf("load postgres run source artifact presence: %w", err)
	}
	return nil
}

func loadSQLiteSourceArtifactPresence(ctx context.Context, queryer rowQueryer, row *availabilityRow) error {
	if err := queryer.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM source_artifacts WHERE bundle_hash = ?),
		EXISTS (SELECT 1 FROM source_root_admissions WHERE bundle_hash = ? AND root_directory = ?)`, row.BundleHash, row.BundleHash, row.RootDirectory).Scan(&row.SourceArtifactPresent, &row.RootAdmissionPresent); err != nil {
		return fmt.Errorf("load sqlite run source artifact presence: %w", err)
	}
	return nil
}

func (o *Postgres) ListActiveNonStanding(ctx context.Context) ([]runtimerunbundle.Availability, error) {
	return listActiveNonStanding(ctx, o.backend, false)
}

func (o *SQLite) ListActiveNonStanding(ctx context.Context) ([]runtimerunbundle.Availability, error) {
	return listActiveNonStanding(ctx, o.backend, true)
}

func ListActiveNonStandingTx(ctx context.Context, tx *sql.Tx, sqlite bool) ([]runtimerunbundle.Availability, error) {
	if tx == nil {
		return nil, errors.New("run-bundle snapshot requires its native transaction")
	}
	return listActiveNonStanding(ctx, tx, sqlite)
}

func listActiveNonStanding(ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, sqlite bool) ([]runtimerunbundle.Availability, error) {
	query := `
		SELECT run_id::text, status, bundle_hash, source_root_directory,
		       EXISTS (SELECT 1 FROM source_artifacts a WHERE a.bundle_hash = runs.bundle_hash),
		       EXISTS (SELECT 1 FROM source_root_admissions a WHERE a.bundle_hash = runs.bundle_hash AND a.root_directory = runs.source_root_directory),
		       COALESCE(CASE WHEN landing_run THEN flow_path END, '')
		FROM runs
		WHERE status IN ($1, $2, $3)
		ORDER BY run_id
	`
	if sqlite {
		query = strings.ReplaceAll(strings.ReplaceAll(query, "run_id::text", "run_id"), "$1, $2, $3", "?, ?, ?")
	}
	rows, err := q.QueryContext(ctx, query, string(runtimerunlifecycle.StateRunning), string(runtimerunlifecycle.StatePaused), string(runtimerunlifecycle.StateLive))
	if err != nil {
		return nil, fmt.Errorf("list active non-standing run bundle availability: %w", err)
	}
	defer rows.Close()
	return scanAvailabilities(rows)
}

type availabilityRow struct {
	RunID                 string
	Status                string
	BundleHash            string
	RootDirectory         string
	LandingFlowPath       string
	RootAdmissionPresent  bool
	SourceArtifactPresent bool
}

type rowIterator interface {
	Next() bool
	Scan(...any) error
	Err() error
}

func scanAvailabilities(rows rowIterator) ([]runtimerunbundle.Availability, error) {
	var result []runtimerunbundle.Availability
	for rows.Next() {
		var row availabilityRow
		if err := rows.Scan(&row.RunID, &row.Status, &row.BundleHash, &row.RootDirectory, &row.SourceArtifactPresent, &row.RootAdmissionPresent, &row.LandingFlowPath); err != nil {
			return nil, fmt.Errorf("scan active non-standing run bundle availability: %w", err)
		}
		availability, err := classify(row)
		if err != nil {
			return nil, err
		}
		result = append(result, availability)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active non-standing run bundle availability: %w", err)
	}
	return result, nil
}

func classify(row availabilityRow) (runtimerunbundle.Availability, error) {
	availability := runtimerunbundle.Availability{
		RunID:                 strings.TrimSpace(row.RunID),
		Status:                strings.TrimSpace(row.Status),
		LandingFlowPath:       row.LandingFlowPath,
		BundleHash:            row.BundleHash,
		RootReference:         sourceartifact.RootAdmissionReference{BundleHash: row.BundleHash, RootDirectory: row.RootDirectory},
		RootAdmissionPresent:  row.RootAdmissionPresent,
		SourceArtifactPresent: row.SourceArtifactPresent,
	}
	if err := runtimeidentity.ValidateCanonicalBundleHash(availability.BundleHash); err != nil {
		availability.ErrorCode = runtimerunbundle.CodeBundleDataIntegrityError
		availability.Cause = "invalid_bundle_hash"
		return availability, nil
	}
	if err := availability.RootReference.Validate(); err != nil {
		availability.ErrorCode = runtimerunbundle.CodeBundleDataIntegrityError
		availability.Cause = "invalid_source_root"
		return availability, nil
	}
	if !row.SourceArtifactPresent {
		availability.ErrorCode = runtimerunbundle.CodeBundleDataIntegrityError
		availability.Cause = "missing_source_artifact"
	} else if !row.RootAdmissionPresent {
		availability.ErrorCode = runtimerunbundle.CodeBundleDataIntegrityError
		availability.Cause = "missing_source_root_admission"
	}
	return availability, nil
}
