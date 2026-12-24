package pipelinepersistence

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/internal/backend/mutationprotocol"
	"github.com/division-sh/swarm/internal/store/internal/backend/postgres"
)

func (s *PipelinePostgresOwner) CommitSelectedForkEvent(ctx context.Context, request runtimebus.CommitSelectedForkEventRequest) (runtimebus.CommittedSelectedForkEvent, error) {
	if s == nil || s.selectedFork == nil {
		return runtimebus.CommittedSelectedForkEvent{}, errors.New("pipeline PostgreSQL selected-fork owner is required")
	}
	ctx, err := selectedForkCommitContext(ctx, request)
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	state, err := s.lockPostgresPipelineClaim(request.Commit.PipelineClaim)
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	defer state.operationMu.Unlock()
	lease := state.postgresLease
	session := lease.Session()
	run := func(ctx context.Context) mutationprotocol.Result[runtimebus.CommittedSelectedForkEvent] {
		return mutationprotocol.RunRetainedPostgresWithOptions(ctx, session, &sql.TxOptions{Isolation: sql.LevelSerializable}, mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.CommittedSelectedForkEvent, error) {
			return s.selectedFork.CommitSelectedForkTx(txctx, attempt, request)
		})
	}
	frozen, err := startupownership.FreezeMutationAuthority(ctx)
	if err != nil {
		if err == context.Canceled {
			// Preserve the native owner's pre-attempt cancellation outcome.
			return runtimebus.CommittedSelectedForkEvent{}, run(ctx).Err()
		}
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	return repeatSelectedForkPostgresCommit(frozen, lease, session, run)
}

func repeatSelectedForkPostgresCommit(ctx context.Context, lease *postgres.AdvisoryLockLease, session *postgres.SessionAuthority, attempt func(context.Context) mutationprotocol.Result[runtimebus.CommittedSelectedForkEvent]) (runtimebus.CommittedSelectedForkEvent, error) {
	delay := time.Millisecond
	for {
		outcome := attempt(ctx)
		result, acknowledged := outcome.Value()
		if acknowledged {
			return finishSelectedForkPostgresCommit(result, true, outcome.Err())
		}
		err := outcome.Err()
		// Only the retained session can attest that its pre-COMMIT failure
		// rolled back cleanly. No output from that attempt is carried forward.
		if !postgres.IsRolledBackSerializationConflict(err) || !lease.Current() || lease.Session() != session {
			return finishSelectedForkPostgresCommit(result, false, err)
		}
		if waitErr := waitSelectedForkRepeat(ctx, delay); waitErr != nil {
			return runtimebus.CommittedSelectedForkEvent{}, errors.Join(err, waitErr)
		}
		if !lease.Current() || lease.Session() != session {
			return finishSelectedForkPostgresCommit(result, false, err)
		}
		if delay < 16*time.Millisecond {
			delay *= 2
		}
	}
}

func waitSelectedForkRepeat(ctx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	return ctx.Err()
}

func finishSelectedForkPostgresCommit(result runtimebus.CommittedSelectedForkEvent, acknowledged bool, err error) (runtimebus.CommittedSelectedForkEvent, error) {
	if !acknowledged {
		if postgres.IsRolledBackSerializationConflict(err) {
			err = runtimefailures.MarkRunForkPublicationConflict(err)
		}
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	return result, err
}

func (s *PipelineSQLiteOwner) CommitSelectedForkEvent(ctx context.Context, request runtimebus.CommitSelectedForkEventRequest) (runtimebus.CommittedSelectedForkEvent, error) {
	if s == nil || s.selectedFork == nil {
		return runtimebus.CommittedSelectedForkEvent{}, errors.New("pipeline SQLite selected-fork owner is required")
	}
	ctx, err := selectedForkCommitContext(ctx, request)
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	state, err := s.lockSQLitePipelineClaim(request.Commit.PipelineClaim)
	if err != nil {
		return runtimebus.CommittedSelectedForkEvent{}, err
	}
	defer state.operationMu.Unlock()
	outcome := mutationprotocol.RunSQLite(ctx, s.backend, "sqlite selected-fork event commit", mutationprotocol.Story, mutationprotocol.Ordinary, nil, nil, func(txctx context.Context, attempt *mutationprotocol.Attempt) (runtimebus.CommittedSelectedForkEvent, error) {
		return s.selectedFork.CommitSelectedForkTx(txctx, attempt, request)
	})
	result, acknowledged := outcome.Value()
	if !acknowledged {
		return runtimebus.CommittedSelectedForkEvent{}, outcome.Err()
	}
	return result, outcome.Err()
}

func selectedForkCommitContext(ctx context.Context, request runtimebus.CommitSelectedForkEventRequest) (context.Context, error) {
	if request.HasAuthorScope {
		if request.AuthorScope.Kind != runtimeauthoractivity.ScopeBundle ||
			strings.TrimSpace(request.AuthorScope.RuntimeInstanceID) == "" ||
			strings.TrimSpace(request.AuthorScope.BundleHash) == "" {
			return ctx, fmt.Errorf("selected-fork author scope requires exact runtime and bundle identity")
		}
		ctx = runtimeauthoractivity.WithScope(ctx, request.AuthorScope)
	} else if request.AuthorScope.Kind != "" || strings.TrimSpace(request.AuthorScope.RuntimeInstanceID) != "" || strings.TrimSpace(request.AuthorScope.BundleHash) != "" {
		return ctx, fmt.Errorf("selected-fork author scope facts require explicit presence")
	}
	ctx = runtimeauthoractivity.WithoutResolvedEventDescriptor(ctx)
	if !request.HasAuthorDescriptor {
		return ctx, nil
	}
	if !request.HasAuthorScope {
		return ctx, fmt.Errorf("selected-fork author descriptor requires exact author scope")
	}
	eventType := strings.TrimSpace(string(request.Commit.Event.Event().Type()))
	if strings.TrimSpace(request.AuthorDescriptor.EventType) != eventType {
		return ctx, fmt.Errorf("selected-fork author descriptor does not match event type")
	}
	if strings.TrimSpace(string(request.AuthorDescriptor.Disposition)) == "" {
		return ctx, fmt.Errorf("selected-fork author descriptor requires disposition")
	}
	return runtimeauthoractivity.WithResolvedEventDescriptor(ctx, request.AuthorScope, request.AuthorDescriptor)
}
