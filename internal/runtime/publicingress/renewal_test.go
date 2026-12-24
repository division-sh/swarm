package publicingress

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimeregistration "github.com/division-sh/swarm/internal/runtime/registration"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
	"github.com/google/uuid"
)

type renewalFixture struct {
	t           *testing.T
	store       *runtimecredentials.FileStore
	credentials *runtimecredentials.SnapshotOwner
	effects     *registrationEffectStore
	startup     startupownership.GrantEvidence
	now         time.Time
	readiness   *ReadinessOwner
	controller  *ProviderRegistrationController
	transport   *telegramRegistrationTransport
	address     Generation
	pair        RegistrationPair
}

func newRenewalFixture(t *testing.T, deployment bool) *renewalFixture {
	t.Helper()
	store, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	f := &renewalFixture{t: t, store: store, startup: testStartupAuthority(t, "runtime-a"), now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC),
		effects: &registrationEffectStore{Harness: effecttest.New(), current: true}, readiness: NewReadinessOwner(true)}
	f.set("bot", "token-v1")
	f.set("signing", "signing-v1")
	if f.credentials, err = runtimecredentials.NewSnapshotOwner(store); err != nil {
		t.Fatal(err)
	}
	f.readiness.SetRuntimeReady(true)
	f.transport = &telegramRegistrationTransport{t: t, resourceIDs: map[string]int64{"token-of-another-account": 43}}
	if f.controller, err = NewProviderRegistrationController(RegistrationControllerOptions{
		CredentialOwner: f.credentials, EffectsStore: f.effects, HTTP: runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: f.transport}},
		Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
		StartupAuthority: func() (startupownership.GrantEvidence, error) { return f.startup, nil },
		SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
		Readiness:        f.readiness, Now: func() time.Time { return f.now },
	}); err != nil {
		t.Fatal(err)
	}
	f.address = Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: f.now}
	f.pair = testRegistrationPair(t, loadTelegramRegistrationPlan(t), "hitl", "ingress:support:telegram", f.credentials)
	if deployment {
		f.pair.OnboardingCoordinate, f.pair.PrebindingOperationID = channelonboarding.ChannelRuntimeContextCoordinate{}, ""
		f.pair.DeploymentAdmission = f.pair.Target.AdmissionPlanGeneration
		f.register("42")
	}
	return f
}

func (f *renewalFixture) set(key, value string) {
	f.t.Helper()
	if err := f.store.Set(f.t.Context(), key, value); err != nil {
		f.t.Fatal(err)
	}
}

// register is a new registration of an account to the deployment.
func (f *renewalFixture) register(account string) {
	id := uuid.NewString()
	f.pair.Parent = channelnative.TransportParent{Kind: channelnative.TransportDeploymentRegistration, ID: id, Revision: 1, BindingOperationID: uuid.NewString(), BindingOperationRevision: 1}
	f.pair.BindingID, f.pair.OnboardingOperationID, f.pair.OnboardingRevision = id, id, 1
	f.pair.Target.RegisteredOperationID, f.pair.OperatorAccount = id, account
	f.pair.Target.Selector = id
}

func (f *renewalFixture) renew(pairs ...RegistrationPair) {
	f.t.Helper()
	f.readiness.SetExposure(ExposureEvidence{GenerationID: f.address.ID, PublicOrigin: f.address.PublicOrigin, StartupAuthorityID: f.startup.GrantID, ObservedAt: f.now, ExpiresAt: f.now.Add(EvidenceTTL)})
	if err := f.controller.Reconcile(f.t.Context(), f.address, pairs); err != nil {
		f.t.Fatal(err)
	}
}

// during posts to the current callback and runs change while the post is under way.
func (f *renewalFixture) during(change func()) (current bool) {
	f.t.Helper()
	called := false
	callback := ""
	for _, registration := range f.readiness.Snapshot(f.now).Registrations {
		if registration.BindingID == f.pair.BindingID {
			callback = registration.CallbackURL
		}
	}
	f.controller.Handler(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		called = true
		post, ok := request.Context().Value(receivingAccountContextKey{}).(receivingAccount)
		if !ok || !post.current(request.Context()) {
			f.t.Fatal("post was refused before anything happened")
		}
		change()
		current = post.current(request.Context())
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, callback, nil))
	if !called {
		f.t.Fatal("current callback was refused")
	}
	return current
}

func TestRegisteredPostUnderWayAcrossRenewal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*renewalFixture)
		want   bool
	}{
		{"renewed", func(f *renewalFixture) { f.now = f.now.Add(RenewalInterval); f.renew(f.pair) }, true},
		{"renewed_ten_times", func(f *renewalFixture) {
			for range 10 {
				f.now = f.now.Add(RenewalInterval)
				f.renew(f.pair)
			}
		}, true},
		{"address_replaced", func(f *renewalFixture) {
			f.address.ID, f.address.PublicOrigin = uuid.NewString(), "https://other.example.test"
			f.renew(f.pair)
		}, false},
		{"owner_replaced", func(f *renewalFixture) { f.startup = testStartupAuthority(f.t, "runtime-b"); f.renew(f.pair) }, false},
		{"owner_lost", func(f *renewalFixture) { f.effects.current = false }, false},
		{"withdrawn", func(f *renewalFixture) { f.renew() }, false},
		{"withdrawn_and_restored", func(f *renewalFixture) { f.renew(); f.renew(f.pair) }, false},
		{"signing_changed", func(f *renewalFixture) { f.set("signing", "signing-v2") }, false},
		{"stopped", func(f *renewalFixture) { f.readiness.RevokeExposure("serve shutdown") }, false},
		{"not_renewed_in_time", func(f *renewalFixture) { f.now = f.now.Add(EvidenceTTL) }, false},
	} {
		for _, deployment := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deployment=%t", tc.name, deployment), func(t *testing.T) {
				f := newRenewalFixture(t, deployment)
				f.renew(f.pair)
				if got := f.during(func() { tc.change(f) }); got != tc.want {
					t.Errorf("post under way current=%t, want %t: %+v", got, tc.want, f.readiness.Snapshot(f.now))
				}
			})
		}
	}
}

// A deployment registration has no onboarding coordinate, so everything else must tell a change apart.
func TestDeploymentRegistrationRenewalKeepsOnlyTheSameAccount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*renewalFixture)
		same   bool
	}{
		{"same_account", func(*renewalFixture) {}, true},
		{"another_account", func(f *renewalFixture) {
			f.set("bot", "token-of-another-account")
			f.pair = admitTestRegistrationPairCredentials(f.t, f.credentials, f.pair)
			f.register("43")
		}, false},
		{"token_changed", func(f *renewalFixture) {
			f.set("bot", "token-v2")
			f.pair = admitTestRegistrationPairCredentials(f.t, f.credentials, f.pair)
		}, false},
		{"removed_and_added_again", func(f *renewalFixture) { f.renew(); f.register("42") }, false},
		{"replaced_without_removal", func(f *renewalFixture) { f.register("42") }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRenewalFixture(t, true)
			f.renew(f.pair)
			before, intent := f.pair, f.readiness.Snapshot(f.now).Registrations[0].IntentID
			current := f.during(func() { tc.change(f); f.renew(f.pair) })
			after := f.readiness.Snapshot(f.now).Registrations
			if len(after) != 1 || !after[0].CallbackMatched {
				t.Fatalf("registration after the renewal: %+v", after)
			}
			if same := sameRegistrationSelection(before, f.pair); same != tc.same || (after[0].IntentID == intent) != tc.same || current != tc.same {
				t.Errorf("selection same=%t, registration kept=%t, post current=%t, want all %t", same, after[0].IntentID == intent, current, tc.same)
			}
		})
	}
}

func TestPostUnderWayBesideAnotherAccountsUncertainOutcome(t *testing.T) {
	publish := func(change func(*registrationState)) func(*renewalFixture, RegistrationPair, registrationState) {
		return func(f *renewalFixture, _ RegistrationPair, state registrationState) {
			state = cloneRegistrationState(state)
			change(&state)
			f.controller.snapshot.publishState(registrationSelectionKey(state.Pair, state.SelectionSlotID), state)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*renewalFixture, RegistrationPair, registrationState)
		want   bool
	}{
		{"kept_unchanged", func(f *renewalFixture, _ RegistrationPair, _ registrationState) {
			f.now = f.now.Add(RenewalInterval)
			f.renew(f.pair)
		}, true},
		{"selected_again", func(f *renewalFixture, other RegistrationPair, _ registrationState) { f.renew(other, f.pair) }, false},
		{"another_outcome", publish(func(state *registrationState) { state.Terminal.EffectAttemptID = uuid.NewString() }), false},
		{"outcome_settled", publish(func(state *registrationState) {
			state.LastVerified, state.Terminal, state.Phase, state.Failure = state.Terminal, nil, registrationPhaseVerified, ""
		}), false},
		{"outcome_again_uncertain", func(f *renewalFixture, other RegistrationPair, state registrationState) {
			publish(func(state *registrationState) { state.Terminal = nil })(f, other, state)
			publish(func(*registrationState) {})(f, other, state)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRenewalFixture(t, false)
			f.renew(f.pair)
			f.set("other-bot", "token-of-another-account")
			other := testRegistrationPair(t, loadTelegramRegistrationPlan(t), "other", "ingress:sales:telegram", nil)
			other.CredentialKeys = map[string]string{"telegram.telegram_bot_token": "other-bot"}
			other = admitTestRegistrationPairCredentials(t, f.credentials, other)
			// The provider answers with a foreign address, then the account is withdrawn.
			f.transport.readbackURL = "https://foreign.example.test"
			if err := f.controller.Reconcile(t.Context(), f.address, []RegistrationPair{other, f.pair}); err == nil {
				t.Fatal("foreign readback was accepted")
			}
			f.transport.readbackURL = ""
			f.renew(f.pair)
			kept := func() (state registrationState) {
				for _, candidate := range f.controller.snapshot.capture().registrations {
					if candidate.Pair.BindingID == other.BindingID {
						state = candidate
					}
				}
				return state
			}
			before := kept()
			if before.Phase != registrationPhaseOutcomeUncertain || before.Terminal == nil || before.SelectedBase != "" {
				t.Fatalf("withdrawn account kept no uncertain outcome: %+v", before)
			}
			if got := f.during(func() { tc.change(f, other, before) }); got != tc.want {
				t.Errorf("post under way current=%t, want %t", got, tc.want)
			}
			if tc.want && (kept().Phase != registrationPhaseOutcomeUncertain || f.controller.snapshot.routeSelected(other.Target.Alias, other.Target.Provider)) {
				t.Errorf("withdrawn account was admitted: %+v", kept())
			}
		})
	}
}
