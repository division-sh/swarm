package storetest

import (
	"context"

	"github.com/division-sh/swarm/internal/store/internal/backend/eventpersistence"
	private "github.com/division-sh/swarm/internal/store/internal/runtimepersistence"
)

type SessionPublicationLock struct {
	owner *private.SessionPublicationLock
}

func HoldSessionPublicationOnboardingLock(ctx context.Context, selected any, operationID string) (*SessionPublicationLock, error) {
	owner, err := private.HoldSessionPublicationOnboardingLockForTest(ctx, selected, operationID)
	if err != nil {
		return nil, err
	}
	return &SessionPublicationLock{owner: owner}, nil
}
func (l *SessionPublicationLock) Waiting(ctx context.Context) (bool, error) {
	return l.owner.Waiting(ctx)
}
func (l *SessionPublicationLock) Release() error { return l.owner.Release() }

// SetServedSessionPublicationFault has the store of a stopped server refuse
// what a customer writes, or what the operator writes.
func SetServedSessionPublicationFault(ctx context.Context, backend, location string, operator, enabled bool) error {
	return eventpersistence.SetServedSessionPublicationFaultForTest(ctx, backend, location, operator, enabled)
}

// LoseServedSessionPublication has the store of a stopped server lose the stored
// copy of a customer's message once the flow answers it, or give it to another account.
func LoseServedSessionPublication(ctx context.Context, backend, location string, foreign bool) error {
	return eventpersistence.LoseServedSessionPublicationForTest(ctx, backend, location, foreign)
}

func SetSessionPublicationInsertFault(ctx context.Context, selected any, enabled bool) error {
	return private.SetSessionPublicationInsertFaultForTest(ctx, selected, enabled)
}
