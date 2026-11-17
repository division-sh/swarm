package runtimepersistence

import (
	"context"
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
)

func TestSelectedProviderAuthorityReadersKeepSharedFencePostgres(t *testing.T) {
	selected, db, _ := selectedForkDiscardTestStore(t, "postgres")
	store := selected.(*PostgresStore)
	fixture := newSelectedProviderCompletionFixture(t, selected, db, false)
	ctx := originalStoreFixtureContext(t, testAuthorActivityContextForBundle(fixture.request.DeclarationPlan.BundleHash), selected)
	issued, err := selected.IssueRunForkSelectedContractRuntimeExecution(ctx, fixture.request)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := selected.ClaimRunForkSelectedContractRuntimeExecution(ctx, issued, "selected-reader-lock", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	admitSelectedProviderFixture(t, ctx, fixture, issued, authority)
	authority.Target = selectedProviderTarget(fixture)
	claims := make([]deliverylifecycle.Claim, 2)
	for index := range claims {
		claimCtx := selectedProviderClaimContext(t, ctx, fixture, authority)
		claim, ok := deliverylifecycle.ClaimFromContext(claimCtx)
		if !ok {
			t.Fatal("selected provider fixture omitted its delivery claim")
		}
		claims[index] = claim
	}

	owned, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ready := make(chan error, len(claims))
	done := make(chan error, len(claims))
	release := make(chan struct{})
	for _, claim := range claims {
		go func() {
			done <- store.backend.RunTransaction(owned, func(txctx context.Context, tx *sql.Tx) error {
				_, err := store.deliveryPostgresOwner.ProviderOriginSnapshotTx(txctx, tx, claim)
				ready <- err
				if err != nil {
					return err
				}
				select {
				case <-release:
				case <-txctx.Done():
					return txctx.Err()
				}
				return store.effectPostgresOwner.RequireExternalEffectAuthorityTx(txctx, tx, authority, true)
			})
		}()
	}
	var setupErr error
	for range claims {
		if err := <-ready; err != nil && setupErr == nil {
			setupErr = err
		}
	}
	close(release)
	if setupErr != nil {
		t.Fatalf("prepare concurrent selected readers: %v", setupErr)
	}
	for range claims {
		if err := <-done; err != nil {
			t.Errorf("concurrent selected authority reader: %v", err)
		}
	}
}

func TestSelectedProviderReaderExcludesExecutionWriterPostgres(t *testing.T) {
	selected, db, _ := selectedForkDiscardTestStore(t, "postgres")
	store := selected.(*PostgresStore)
	fixture := newSelectedProviderCompletionFixture(t, selected, db, false)
	ctx := originalStoreFixtureContext(t, testAuthorActivityContextForBundle(fixture.request.DeclarationPlan.BundleHash), selected)
	issued, err := selected.IssueRunForkSelectedContractRuntimeExecution(ctx, fixture.request)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := selected.ClaimRunForkSelectedContractRuntimeExecution(ctx, issued, "selected-writer-lock", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	admitSelectedProviderFixture(t, ctx, fixture, issued, authority)
	authority.Target = selectedProviderTarget(fixture)
	claimCtx := selectedProviderClaimContext(t, ctx, fixture, authority)
	claim, ok := deliverylifecycle.ClaimFromContext(claimCtx)
	if !ok {
		t.Fatal("selected provider fixture omitted its delivery claim")
	}

	readerCtx, cancelReader := context.WithTimeout(ctx, 5*time.Second)
	defer cancelReader()
	ready, done := make(chan error, 1), make(chan error, 1)
	release := make(chan struct{})
	go func() {
		done <- store.backend.RunTransaction(readerCtx, func(txctx context.Context, tx *sql.Tx) error {
			_, err := store.deliveryPostgresOwner.ProviderOriginSnapshotTx(txctx, tx, claim)
			if err == nil {
				err = store.effectPostgresOwner.RequireExternalEffectAuthorityTx(txctx, tx, authority, true)
			}
			ready <- err
			if err != nil {
				return err
			}
			select {
			case <-release:
				return nil
			case <-txctx.Done():
				return txctx.Err()
			}
		})
	}()
	releaseReader := sync.OnceFunc(func() {
		close(release)
		if err := <-done; err != nil {
			t.Errorf("selected provider reader did not release cleanly: %v", err)
		}
	})
	defer releaseReader()
	if err := <-ready; err != nil {
		t.Fatal(err)
	}

	blocked, cancelBlocked := context.WithCancel(ctx)
	writerStarted, writerDone := make(chan struct{}), make(chan error, 1)
	writerJoined := false
	defer func() {
		cancelBlocked()
		if !writerJoined {
			select {
			case <-writerDone:
			case <-time.After(5 * time.Second):
				t.Error("selected execution writer did not join after test failure")
			}
		}
	}()
	go func() {
		writerDone <- store.backend.RunTransaction(blocked, func(txctx context.Context, tx *sql.Tx) error {
			close(writerStarted)
			return store.effectPostgresOwner.RequireCurrentExternalEffectAuthorityTx(txctx, tx, authority)
		})
	}()
	select {
	case <-writerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("selected execution writer did not enter its native transaction")
	}
	select {
	case err := <-writerDone:
		writerJoined = true
		t.Fatalf("selected execution writer passed a held provider reader: %v", err)
	case <-time.After(250 * time.Millisecond):
	}
	cancelBlocked()
	select {
	case err := <-writerDone:
		writerJoined = true
		if err == nil {
			t.Fatal("cancelled selected execution writer unexpectedly committed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled selected execution writer did not join")
	}
	releaseReader()
	if err := store.backend.RunTransaction(ctx, func(txctx context.Context, tx *sql.Tx) error {
		if err := store.effectPostgresOwner.RequireCurrentExternalEffectAuthorityTx(txctx, tx, authority); err != nil {
			return err
		}
		return store.effectPostgresOwner.RequireCompletionAuthorityNoLiveAttemptsTx(txctx, tx, authority)
	}); err != nil {
		t.Fatalf("exclusive-first selected writer could not recheck after provider release: %v", err)
	}
}
