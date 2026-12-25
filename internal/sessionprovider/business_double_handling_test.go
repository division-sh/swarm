//go:build linux || darwin

package sessionprovider

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/inboundpublication"
)

type changedBusinessStore struct {
	sessionBusinessStore
	commit func(func() (inboundpublication.CommitResult, error)) (inboundpublication.CommitResult, error)
	load   func(inboundpublication.Record, bool) (inboundpublication.Record, bool)
}

func (s changedBusinessStore) CommitInboundPublication(ctx context.Context, command inboundpublication.CommitCommand) (inboundpublication.CommitResult, error) {
	commit := func() (inboundpublication.CommitResult, error) {
		return s.sessionBusinessStore.CommitInboundPublication(ctx, command)
	}
	if s.commit == nil {
		return commit()
	}
	return s.commit(commit)
}

func (s changedBusinessStore) LoadInboundPublicationByIdentity(ctx context.Context, identity inboundpublication.Identity) (inboundpublication.Record, bool, error) {
	record, found, err := s.sessionBusinessStore.LoadInboundPublicationByIdentity(ctx, identity)
	if s.load != nil {
		record, found = s.load(record, found)
	}
	return record, found, err
}

func (h *sessionBusinessHandoff) withStore(change changedBusinessStore) *sessionBusinessHandoff {
	change.sessionBusinessStore = h.store
	return &sessionBusinessHandoff{input: h.input, trigger: h.trigger, alias: h.alias, bus: h.bus, store: change, posture: h.posture, channel: h.channel}
}

// Invariant: two handoffs that take up one capture report it done, also when the
// second one comes before the first one has stored it. If the first one cannot
// store it, the second one does.
func TestWhatsAppBusinessHandoffTwiceStoresOnceBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, failure := range []error{nil, errors.New("the store refused the first one")} {
			name := backend + "/first_stores"
			if failure != nil {
				name = backend + "/first_fails"
			}
			t.Run(name, func(t *testing.T) {
				f := newActiveInputFixture(t, backend)
				f.activate(t)
				event, admitted := f.receive(t, "unfinished native message")
				admitted.Close()
				handoff := f.businessHandoff(t)
				entered, release := make(chan struct{}), make(chan struct{})
				held := handoff.withStore(changedBusinessStore{commit: func(commit func() (inboundpublication.CommitResult, error)) (inboundpublication.CommitResult, error) {
					close(entered)
					<-release
					if failure != nil {
						return inboundpublication.CommitResult{}, failure
					}
					return commit()
				}})
				first, second := make(chan error, 1), make(chan error, 1)
				go func() { first <- held.drain(f.ctx) }()
				select {
				case <-entered:
				case err := <-first:
					t.Fatal("the first handoff did not reach the store", err)
				}
				go func() { second <- handoff.drain(f.ctx) }()
				select {
				case err := <-second:
					t.Error("the second handoff did not wait for the store", err)
					second <- err
				case <-time.After(200 * time.Millisecond):
				}
				close(release)
				if err := <-first; !errors.Is(err, failure) {
					t.Error("the first handoff", err)
				}
				if err := <-second; err != nil {
					t.Error("the second handoff", err)
				}
				requireNativeBusinessReceipt(t, f, event)
			})
		}
	}
}

// Invariant: a capture that is gone counts as done only by exactly its own stored message.
func TestWhatsAppBusinessHandoffMissingCaptureNeedsProofBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			f := newActiveInputFixture(t, backend)
			f.activate(t)
			event, admitted := f.receive(t, "unfinished native message")
			admitted.Close()
			handoff := f.businessHandoff(t)
			if err := handoff.drain(f.ctx); err != nil {
				t.Fatal(err)
			}
			if err := handoff.publish(f.ctx, event); err != nil {
				t.Error("the stored message is not done", err)
			}
			missing := handoff.withStore(changedBusinessStore{load: func(inboundpublication.Record, bool) (inboundpublication.Record, bool) {
				return inboundpublication.Record{}, false
			}})
			if err := missing.publish(f.ctx, event); !errors.Is(err, errCaptureMissing) {
				t.Error("a message without its stored copy passed as done", err)
			}
			identity, err := event.PublicationIdentity()
			if err != nil {
				t.Fatal(err)
			}
			record, found, err := handoff.store.LoadInboundPublicationByIdentity(f.ctx, identity)
			if err != nil || !found {
				t.Fatal("set-up: the stored message is gone", err)
			}
			foreign := event
			foreign.Scope.Session.AccountRef = "15551234599@s.whatsapp.net"
			stored := handoff.withStore(changedBusinessStore{load: func(inboundpublication.Record, bool) (inboundpublication.Record, bool) {
				return record, true
			}})
			if err := stored.publish(f.ctx, foreign); err == nil {
				t.Error("the stored copy of another account's message passed as proof")
			}
		})
	}
}
