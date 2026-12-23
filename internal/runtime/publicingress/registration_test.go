package publicingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/providertriggers"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/plangeneration"
	runtimeregistration "github.com/division-sh/swarm/internal/runtime/registration"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/runtime/triggergeneration"
	"github.com/division-sh/swarm/internal/yamlsource"
	"github.com/division-sh/swarm/tests/support/channelfixture"
	"github.com/division-sh/swarm/tests/support/runtime/effects/effecttest"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	"github.com/google/uuid"
)

type registrationEffectStore struct {
	*effecttest.Harness
	mu      sync.Mutex
	current bool
}

type launchMarkerFaultMode string

const (
	launchMarkerRollback launchMarkerFaultMode = "rollback"
	launchMarkerAckLoss  launchMarkerFaultMode = "commit_then_error"
)

type retryingRegistrationEffectStore struct {
	mu             sync.Mutex
	mode           launchMarkerFaultMode
	faultPending   bool
	current        bool
	byOperation    map[string]runtimeeffects.Attempt
	states         map[string]runtimeeffects.State
	operationOrder []string
}

func newRetryingRegistrationEffectStore(mode launchMarkerFaultMode) *retryingRegistrationEffectStore {
	return &retryingRegistrationEffectStore{
		mode: mode, faultPending: true, current: true,
		byOperation: map[string]runtimeeffects.Attempt{}, states: map[string]runtimeeffects.State{},
	}
}

func (s *retryingRegistrationEffectStore) IsExternalEffectAuthorityCurrent(context.Context, runtimeeffects.Authority) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current, nil
}

func (s *retryingRegistrationEffectStore) AuthorizeExternalAttempt(_ context.Context, authority runtimeeffects.Authority, request runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior, exists := s.byOperation[request.OperationID]; exists {
		state := s.states[prior.AttemptID]
		if state == runtimeeffects.StateAuthorized {
			return prior, nil
		}
		if state != runtimeeffects.StateTerminalFailure {
			return runtimeeffects.Attempt{}, errors.New("provider registration replay refused")
		}
		attemptID, err := runtimeeffects.AttemptID(request.OperationID, prior.Ordinal+1)
		if err != nil {
			return runtimeeffects.Attempt{}, err
		}
		attempt := runtimeeffects.Attempt{
			OperationID: request.OperationID, AttemptID: attemptID, Authority: authority, AuthorizationAcknowledged: true,
			Kind: request.Kind, Class: request.Class, Adapter: request.Adapter, Transport: request.Transport,
			Ordinal: prior.Ordinal + 1, AuthorizedAt: request.Now,
		}
		s.byOperation[request.OperationID] = attempt
		s.states[attemptID] = runtimeeffects.StateAuthorized
		return attempt, nil
	}
	attempt := runtimeeffects.Attempt{
		OperationID: request.OperationID, AttemptID: request.AttemptID, Authority: authority, AuthorizationAcknowledged: true,
		Kind: request.Kind, Class: request.Class, Adapter: request.Adapter, Transport: request.Transport,
		Ordinal: 1, AuthorizedAt: request.Now,
	}
	s.byOperation[request.OperationID] = attempt
	s.states[attempt.AttemptID] = runtimeeffects.StateAuthorized
	s.operationOrder = append(s.operationOrder, request.OperationID)
	return attempt, nil
}

func (s *retryingRegistrationEffectStore) MarkExternalAttemptLaunched(_ context.Context, attempt runtimeeffects.Attempt, _ time.Time) (runtimeeffects.ExternalAttemptLaunch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.faultPending {
		s.faultPending = false
		fault := errors.New("injected launch marker failure")
		if s.mode == launchMarkerAckLoss {
			s.states[attempt.AttemptID] = runtimeeffects.StateLaunched
			return runtimeeffects.ExternalAttemptLaunch{Committed: true}, runtimeeffects.NewPostCommitMutationError(runtimeeffects.MutationLaunch, attempt, fault)
		}
		return runtimeeffects.ExternalAttemptLaunch{}, fault
	}
	s.states[attempt.AttemptID] = runtimeeffects.StateLaunched
	return runtimeeffects.ExternalAttemptLaunch{Committed: true}, nil
}

func (s *retryingRegistrationEffectStore) MarkExternalAttemptResponseObserved(_ context.Context, attempt runtimeeffects.Attempt, _ map[string]any, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[attempt.AttemptID] = runtimeeffects.StateResponseObserved
	return nil
}

func (s *retryingRegistrationEffectStore) SettleExternalAttempt(_ context.Context, settlement runtimeeffects.Settlement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[settlement.AttemptID] = settlement.State
	return nil
}

func (s *retryingRegistrationEffectStore) attempts() (string, int, runtimeeffects.State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.operationOrder) != 1 {
		return "", 0, ""
	}
	operationID := s.operationOrder[0]
	attempt := s.byOperation[operationID]
	return operationID, attempt.Ordinal, s.states[attempt.AttemptID]
}

func (s *registrationEffectStore) IsExternalEffectAuthorityCurrent(context.Context, runtimeeffects.Authority) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current, nil
}

type telegramRegistrationTransport struct {
	t             *testing.T
	mu            sync.Mutex
	applyCount    int
	identifyCount int
	readbackCount int
	currentURLs   map[string]string
	resourceIDs   map[string]int64
	readbackURL   string
	readbackErr   error
	loseAck       bool
	identifyErr   error
}

type failingSigningSnapshotStore struct {
	runtimecredentials.Store
	err        error
	failingKey string
}

func (s failingSigningSnapshotStore) Snapshot(ctx context.Context, key string) (runtimecredentials.AtomicSnapshot, error) {
	failingKey := s.failingKey
	if failingKey == "" {
		failingKey = "signing"
	}
	if key == failingKey {
		return runtimecredentials.AtomicSnapshot{}, s.err
	}
	return s.Store.(runtimecredentials.Snapshotter).Snapshot(ctx, key)
}

func (transport *telegramRegistrationTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	transport.t.Helper()
	transport.mu.Lock()
	defer transport.mu.Unlock()
	token := strings.SplitN(strings.TrimPrefix(request.URL.Path, "/bot"), "/", 2)[0]
	switch {
	case strings.HasSuffix(request.URL.Path, "/getMe"):
		transport.identifyCount++
		if transport.identifyErr != nil {
			return nil, transport.identifyErr
		}
		resourceID := int64(42)
		if configured := transport.resourceIDs[token]; configured > 0 {
			resourceID = configured
		}
		body, err := json.Marshal(map[string]any{"ok": true, "result": map[string]any{"id": resourceID}})
		if err != nil {
			transport.t.Fatal(err)
		}
		return registrationControllerResponse(http.StatusOK, string(body)), nil
	case strings.HasSuffix(request.URL.Path, "/setWebhook"):
		var payload map[string]any
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			transport.t.Fatalf("decode setWebhook: %v", err)
		}
		if transport.currentURLs == nil {
			transport.currentURLs = map[string]string{}
		}
		transport.currentURLs[token] = strings.TrimSpace(payload["url"].(string))
		transport.applyCount++
		if transport.loseAck {
			return nil, errors.New("injected post-launch acknowledgment loss")
		}
		return registrationControllerResponse(http.StatusOK, `{"ok":true,"result":true}`), nil
	case strings.HasSuffix(request.URL.Path, "/getWebhookInfo"):
		transport.readbackCount++
		if transport.readbackErr != nil {
			return nil, transport.readbackErr
		}
		callbackURL := transport.currentURLs[token]
		if transport.readbackURL != "" {
			callbackURL = transport.readbackURL
		}
		body, err := json.Marshal(map[string]any{"ok": true, "result": map[string]any{"url": callbackURL}})
		if err != nil {
			transport.t.Fatal(err)
		}
		return registrationControllerResponse(http.StatusOK, string(body)), nil
	default:
		transport.t.Fatalf("unexpected provider request: %s", request.URL)
		return nil, nil
	}
}

func (transport *telegramRegistrationTransport) counts() (int, int) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	return transport.identifyCount, transport.applyCount
}

func TestProviderRegistrationRejectsUnusableCredentialsBeforeAnySideEffect(t *testing.T) {
	registration := loadTelegramRegistrationPlan(t)
	for _, credentialKey := range []string{"bot", "signing"} {
		for _, tc := range []struct {
			name       string
			value      string
			set        bool
			unreadable bool
		}{
			{name: "missing"},
			{name: "empty", set: true},
			{name: "whitespace", value: " \t\n", set: true},
			{name: "unreadable", unreadable: true},
		} {
			t.Run(credentialKey+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				store, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
				if err != nil {
					t.Fatal(err)
				}
				for key, value := range map[string]string{"bot": "provider-token", "signing": "signing-token"} {
					if err := store.Set(ctx, key, value); err != nil {
						t.Fatal(err)
					}
				}
				admissionOwner, err := runtimecredentials.NewSnapshotOwner(store)
				if err != nil {
					t.Fatal(err)
				}
				pair := testRegistrationPair(t, registration, "negative", "ingress:support:telegram", admissionOwner)
				if tc.set {
					if err := store.Set(ctx, credentialKey, tc.value); err != nil {
						t.Fatal(err)
					}
				} else if !tc.unreadable {
					if err := store.Delete(ctx, credentialKey); err != nil {
						t.Fatal(err)
					}
				}
				var credentialStore runtimecredentials.Store = store
				if tc.unreadable {
					credentialStore = failingSigningSnapshotStore{Store: store, err: errors.New("credential store unavailable"), failingKey: credentialKey}
				}
				owner, err := runtimecredentials.NewSnapshotOwner(credentialStore)
				if err != nil {
					t.Fatal(err)
				}
				effectsStore := &registrationEffectStore{Harness: effecttest.New(), current: true}
				transport := &telegramRegistrationTransport{t: t}
				readiness := NewReadinessOwner(true)
				startup := testStartupAuthority(t, "runtime-negative")
				controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
					CredentialOwner: owner, EffectsStore: effectsStore,
					HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
					Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
					StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
					SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil }, Readiness: readiness,
				})
				if err != nil {
					t.Fatal(err)
				}
				exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: time.Now().UTC()}
				readiness.SetRuntimeReady(true)
				readiness.SetExposure(ExposureEvidence{GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID, ObservedAt: exposure.CreatedAt, ExpiresAt: exposure.CreatedAt.Add(EvidenceTTL)})
				if err := controller.Reconcile(ctx, exposure, []RegistrationPair{pair}); err == nil {
					t.Fatalf("Reconcile succeeded with unusable %s credential", credentialKey)
				}
				identified, applied := transport.counts()
				if identified != 0 || applied != 0 {
					t.Fatalf("provider calls identify=%d apply=%d, want 0/0", identified, applied)
				}
				if _, launched := effectsStore.StateForAdapter("provider_registration"); launched {
					t.Fatal("unusable signing credential launched an external effect")
				}
				if snapshot := readiness.Snapshot(time.Now().UTC()); snapshot.PublicIngressReady {
					t.Fatalf("unusable signing credential published readiness: %#v", snapshot)
				}
			})
		}
	}
}

func TestProviderRegistrationRejectedReplacementPreservesVerifiedPredecessor(t *testing.T) {
	ctx := context.Background()
	registration := loadTelegramRegistrationPlan(t)
	credentialStore, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{"bot": "predecessor-token", "replacement-bot": "invalid-token", "signing": "signing-secret"} {
		if err := credentialStore.Set(ctx, key, value); err != nil {
			t.Fatal(err)
		}
	}
	owner, err := runtimecredentials.NewSnapshotOwner(credentialStore)
	if err != nil {
		t.Fatal(err)
	}
	transport := &telegramRegistrationTransport{t: t}
	readiness := NewReadinessOwner(true)
	startup := testStartupAuthority(t, "runtime-replacement")
	controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
		CredentialOwner: owner, EffectsStore: &registrationEffectStore{Harness: effecttest.New(), current: true},
		HTTP: runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}}, Posture: executionposture.Live,
		RuntimeInstanceID: uuid.NewString(), StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
		SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil }, Readiness: readiness,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: now}
	readiness.SetRuntimeReady(true)
	readiness.SetExposure(ExposureEvidence{GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID, ObservedAt: now, ExpiresAt: now.Add(EvidenceTTL)})
	predecessor := testRegistrationPair(t, registration, "replacement", "ingress:support:telegram", owner)
	if err := controller.Reconcile(ctx, exposure, []RegistrationPair{predecessor}); err != nil {
		t.Fatalf("reconcile predecessor: %v", err)
	}
	before := readiness.Snapshot(time.Now().UTC())
	if !before.PublicIngressReady || len(before.Registrations) != 1 {
		t.Fatalf("predecessor readiness = %#v", before)
	}
	callbackURL := before.Registrations[0].CallbackURL
	callbackToken := strings.TrimSpace(strings.Split(callbackURL, "swarm_callback_generation=")[1])
	transport.identifyErr = errors.New("telegram rejected replacement token")
	replacement := predecessor
	replacement.PrebindingOperationID = "replacement-operation"
	replacement.OnboardingOperationID = replacement.PrebindingOperationID
	replacement.CredentialKeys = map[string]string{"telegram.telegram_bot_token": "replacement-bot"}
	replacement = admitTestRegistrationPairCredentials(t, owner, replacement)
	if err := controller.Reconcile(ctx, exposure, []RegistrationPair{replacement}); err == nil || !strings.Contains(err.Error(), "rejected replacement token") {
		t.Fatalf("replacement error = %v", err)
	}
	after := readiness.Snapshot(time.Now().UTC())
	if !after.PublicIngressReady || len(after.Registrations) != 1 || after.Registrations[0].CallbackURL != callbackURL {
		t.Fatalf("rejected replacement changed predecessor readiness: before=%#v after=%#v", before, after)
	}
	if !controller.CallbackCurrent(ctx, predecessor.Target.Alias, predecessor.Target.Provider, callbackToken) {
		t.Fatal("rejected replacement revoked the predecessor callback")
	}
	for _, alias := range []string{" " + predecessor.Target.Alias, predecessor.Target.Alias + " ", "/" + predecessor.Target.Alias, predecessor.Target.Alias + "/"} {
		if controller.CallbackCurrent(ctx, alias, predecessor.Target.Provider, callbackToken) {
			t.Fatalf("unadmitted alias %q selected a current callback", alias)
		}
	}
}

func TestProviderRegistrationHandoffKeepsAuthoritiesDistinctUntilPromotion(t *testing.T) {
	registration := loadTelegramRegistrationPlan(t)
	candidate := testRegistrationPair(t, registration, "replacement", "ingress:support:telegram", nil)
	publication, err := channelonboarding.NewChannelActivationPublication(nil)
	if err != nil {
		t.Fatal(err)
	}
	predecessor := candidate
	predecessor.PrebindingOperationID = ""
	predecessor.ActivationSource = channelonboarding.ActivationSourceLearned
	predecessor.OnboardingOperationID = candidate.PrebindingOperationID
	predecessor.ChannelActivationGeneration = publication.Generation()

	for _, test := range []struct {
		name    string
		pairs   []admittedPair
		want    int
		wantPre bool
		wantErr bool
	}{
		{
			name: "same slot preserves activation authority",
			pairs: []admittedPair{
				{pair: candidate, slotID: "telegram:bot_webhook:42"},
				{pair: predecessor, slotID: "telegram:bot_webhook:42"},
			},
			want: 1,
		},
		{
			name: "same slot ordering is irrelevant",
			pairs: []admittedPair{
				{pair: predecessor, slotID: "telegram:bot_webhook:42"},
				{pair: candidate, slotID: "telegram:bot_webhook:42"},
			},
			want: 1,
		},
		{
			name: "distinct provider slots coexist",
			pairs: []admittedPair{
				{pair: predecessor, slotID: "telegram:bot_webhook:42"},
				{pair: candidate, slotID: "telegram:bot_webhook:84"},
			},
			want: 2, wantPre: true,
		},
		{
			name: "same provider slot with different semantic pair fails closed",
			pairs: []admittedPair{
				{pair: predecessor, slotID: "telegram:bot_webhook:42"},
				{pair: func() RegistrationPair { changed := candidate; changed.BindingID = "other"; return changed }(), slotID: "telegram:bot_webhook:42"},
			},
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected, err := resolveSlotCollisions(test.pairs)
			if (err != nil) != test.wantErr {
				t.Fatalf("resolve error = %v, want error %v", err, test.wantErr)
			}
			if test.wantErr {
				return
			}
			if len(selected) != test.want {
				t.Fatalf("selected pairs = %d, want %d", len(selected), test.want)
			}
			prebindings := 0
			for _, pair := range selected {
				if pair.pair.PrebindingOperationID != "" {
					prebindings++
				}
			}
			if test.wantPre && prebindings != 1 {
				t.Fatalf("selected prebindings = %d, want 1", prebindings)
			}
			if !test.wantPre && prebindings != 0 {
				t.Fatalf("same-slot candidate replaced predecessor: %#v", selected)
			}
			owner := newRegistrationSnapshotOwner()
			owner.replaceSelected(selected, "")
			if got := len(owner.capture().registrations); got != test.want {
				t.Fatalf("selected registration snapshot states = %d, want %d", got, test.want)
			}
		})
	}
}

func TestProviderRegistrationReconcilerCollisionConvergenceAndNoResend(t *testing.T) {
	registration := loadTelegramRegistrationPlan(t)
	credentialStore, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	for key, value := range map[string]string{"bot": "token-v1", "bot-other": "token-other", "signing": "signing-v1"} {
		if err := credentialStore.Set(context.Background(), key, value); err != nil {
			t.Fatalf("Set(%s): %v", key, err)
		}
	}
	snapshotOwner, err := runtimecredentials.NewSnapshotOwner(credentialStore)
	if err != nil {
		t.Fatalf("NewSnapshotOwner: %v", err)
	}
	effectsStore := &registrationEffectStore{Harness: effecttest.New(), current: true}
	transport := &telegramRegistrationTransport{t: t}
	readiness := NewReadinessOwner(true)
	startup := testStartupAuthority(t, "runtime-a")
	controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
		CredentialOwner: snapshotOwner, EffectsStore: effectsStore,
		HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
		Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
		StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
		SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
		Readiness:        readiness,
	})
	if err != nil {
		t.Fatalf("NewProviderRegistrationController: %v", err)
	}
	exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: time.Now().UTC()}
	readiness.SetRuntimeReady(true)
	readiness.SetExposure(ExposureEvidence{
		GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID,
		ObservedAt: exposure.CreatedAt, ExpiresAt: exposure.CreatedAt.Add(EvidenceTTL),
	})
	pair := testRegistrationPair(t, registration, "hitl", "ingress:support:telegram", snapshotOwner)

	t.Run("renamed raw provider cannot reuse compiled registration", func(t *testing.T) {
		foreign := pair
		foreign.Target.Provider = "telegram-raw"
		foreign.Target.Selector = "ingress:support:telegram-raw"
		before := controller.snapshot.capture()
		err := controller.Preflight(context.Background(), exposure, foreign)
		if err == nil || !strings.Contains(err.Error(), "provider conflicts with compiled channel registration") {
			t.Fatalf("foreign registration provider error=%v", err)
		}
		if identified, applied := transport.counts(); identified != 0 || applied != 0 {
			t.Fatalf("foreign registration provider reached identify/apply: %d/%d", identified, applied)
		}
		if _, launched := effectsStore.StateForAdapter("provider_registration"); launched {
			t.Fatal("foreign registration provider launched an external effect")
		}
		if controller.snapshot.capture().revision != before.revision {
			t.Fatal("foreign registration provider changed selected registration")
		}
	})

	t.Run("duplicate slot rejects whole set before writes", func(t *testing.T) {
		other := testRegistrationPair(t, registration, "alerts", "ingress:alerts:telegram", snapshotOwner)
		other.CredentialKeys = map[string]string{"telegram.telegram_bot_token": "bot-other"}
		other = admitTestRegistrationPairCredentials(t, snapshotOwner, other)
		err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair, other})
		var collision *SlotCollisionError
		if !errors.As(err, &collision) || collision.SlotID != "telegram:bot_webhook:42" || len(collision.Selections) != 2 {
			t.Fatalf("collision error = %v", err)
		}
		identified, applied := transport.counts()
		if identified != 2 || applied != 0 {
			t.Fatalf("collision counts identify=%d apply=%d, want 2/0", identified, applied)
		}
	})

	t.Run("registered deployment bot refuses enrollment without a selected receiver", func(t *testing.T) {
		isolatedTransport := &telegramRegistrationTransport{t: t}
		refusal := &channelonboarding.RegisteredAccountEnrollmentError{
			Account: channelonboarding.AccountReference{Provider: "telegram", Account: "42"}, OperationID: uuid.NewString(),
		}
		isolated, err := NewProviderRegistrationController(RegistrationControllerOptions{
			CredentialOwner: snapshotOwner, EffectsStore: &registrationEffectStore{Harness: effecttest.New(), current: true},
			HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: isolatedTransport}},
			Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(), Readiness: NewReadinessOwner(true),
			StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
			SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
			EnrollmentAdmission: func(_ context.Context, account channelonboarding.AccountReference) error {
				if account != refusal.Account {
					t.Fatalf("enrollment checked a different physical bot: %+v", account)
				}
				return refusal
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		err = isolated.Preflight(t.Context(), exposure, pair)
		var observed *channelonboarding.RegisteredAccountEnrollmentError
		if !errors.As(err, &observed) || observed != refusal || !errors.Is(err, channelonboarding.ErrConflict) ||
			!strings.Contains(err.Error(), "telegram account 42 is registered to this deployment") {
			t.Fatalf("registered bot enrollment refusal=%v", err)
		}
		if identified, applied := isolatedTransport.counts(); identified != 1 || applied != 0 || len(isolated.snapshot.capture().registrations) != 0 {
			t.Fatalf("refused enrollment identified=%d applied=%d; must not select a second receiver", identified, applied)
		}
		isolated.opts.EnrollmentAdmission = func(context.Context, channelonboarding.AccountReference) error { return nil }
		if err := isolated.Preflight(t.Context(), exposure, pair); err != nil {
			t.Fatalf("unregistered bot enrollment changed: %v", err)
		}
	})

	t.Run("distinct provider resources reconcile independently", func(t *testing.T) {
		other := testRegistrationPair(t, registration, "alerts", "ingress:alerts:telegram", snapshotOwner)
		other.CredentialKeys = map[string]string{"telegram.telegram_bot_token": "bot-other"}
		other = admitTestRegistrationPairCredentials(t, snapshotOwner, other)
		distinctTransport := &telegramRegistrationTransport{t: t, resourceIDs: map[string]int64{"token-v1": 42, "token-other": 84}}
		distinctReadiness := NewReadinessOwner(true)
		distinctController, err := NewProviderRegistrationController(RegistrationControllerOptions{
			CredentialOwner: snapshotOwner, EffectsStore: &registrationEffectStore{Harness: effecttest.New(), current: true},
			HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: distinctTransport}},
			Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
			StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
			SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
			Readiness:        distinctReadiness,
		})
		if err != nil {
			t.Fatalf("NewProviderRegistrationController distinct resources: %v", err)
		}
		if err := distinctController.Reconcile(context.Background(), exposure, []RegistrationPair{pair, other}); err != nil {
			t.Fatalf("reconcile distinct provider resources: %v", err)
		}
		if identified, applied := distinctTransport.counts(); identified != 2 || applied != 2 {
			t.Fatalf("distinct resource counts identify=%d apply=%d, want 2/2", identified, applied)
		}
	})

	transport.loseAck = true
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("ack-loss exact readback reconcile: %v", err)
	}
	_, applied := transport.counts()
	if applied != 1 {
		t.Fatalf("initial apply count = %d, want 1", applied)
	}
	first := readiness.Snapshot(time.Now().UTC())
	if len(first.Registrations) != 1 || !first.Registrations[0].Applied || !first.Registrations[0].CallbackMatched {
		t.Fatalf("converged readiness = %#v", first)
	}
	firstCallback := first.Registrations[0].CallbackURL
	publication, err := channelonboarding.NewChannelActivationPublication(nil)
	if err != nil {
		t.Fatal(err)
	}
	promoted := pair
	promoted.PrebindingOperationID = ""
	promoted.ActivationSource = channelonboarding.ActivationSourceLearned
	promoted.ChannelActivationGeneration = publication.Generation()
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{promoted}); err != nil {
		t.Fatalf("promote prebinding registration authority: %v", err)
	}
	if _, applied := transport.counts(); applied != 1 {
		t.Fatalf("same-operation registration promotion resent provider apply: count=%d", applied)
	}
	promotedReadiness := readiness.Snapshot(time.Now().UTC())
	if len(promotedReadiness.Registrations) != 1 || promotedReadiness.Registrations[0].ChannelActivationGeneration != promoted.ChannelActivationGeneration.Diagnostic() {
		t.Fatalf("promoted registration readiness = %#v", promotedReadiness)
	}
	pair = promoted

	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("same-intent readback reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 1 {
		t.Fatalf("same intent resent provider apply: count=%d", applied)
	}

	for _, tc := range []struct {
		name        string
		readbackURL string
		readbackErr error
	}{
		{name: "mismatched", readbackURL: "https://hooks.example.test/stale"},
		{name: "unavailable", readbackErr: errors.New("injected readback unavailable")},
	} {
		t.Run(tc.name+" post-launch readback terminalizes without same-base resend", func(t *testing.T) {
			faultTransport := &telegramRegistrationTransport{t: t, loseAck: true, readbackURL: tc.readbackURL, readbackErr: tc.readbackErr}
			faultReadiness := NewReadinessOwner(true)
			faultReadiness.SetRuntimeReady(true)
			faultReadiness.SetExposure(ExposureEvidence{
				GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID,
				ObservedAt: exposure.CreatedAt, ExpiresAt: exposure.CreatedAt.Add(EvidenceTTL),
			})
			faultStore := &registrationEffectStore{Harness: effecttest.New(), current: true}
			settlementErr := errors.New("injected uncertain settlement failure")
			faultStore.SettleErr = settlementErr
			faultController, err := NewProviderRegistrationController(RegistrationControllerOptions{
				CredentialOwner: snapshotOwner, EffectsStore: faultStore,
				HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: faultTransport}},
				Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
				StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
				SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
				Readiness:        faultReadiness,
			})
			if err != nil {
				t.Fatalf("NewProviderRegistrationController readback fault: %v", err)
			}
			if err := faultController.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); !errors.Is(err, settlementErr) {
				t.Fatalf("uncertain settlement error = %v, want %v", err, settlementErr)
			}
			pending := faultReadiness.Snapshot(time.Now().UTC())
			if pending.PublicIngressReady || len(pending.Registrations) != 1 || pending.Registrations[0].Phase != string(registrationPhasePendingSettlement) {
				t.Fatalf("failed uncertain settlement lost pending lifecycle: %#v", pending)
			}
			pendingRegistration := pending.Registrations[0]
			if pendingRegistration.IntentID == "" || pendingRegistration.CallbackURL == "" || pendingRegistration.SlotID == "" || pendingRegistration.CallbackMatched {
				t.Fatalf("failed uncertain settlement lost intent identity: %#v", pendingRegistration)
			}
			if len(faultStore.Attempts) != 1 || len(faultStore.Settlements) != 0 {
				t.Fatalf("failed uncertain settlement attempts/settlements = %d/%d, want 1/0", len(faultStore.Attempts), len(faultStore.Settlements))
			}
			faultStore.SettleErr = nil
			if err := faultController.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err == nil {
				t.Fatal("unconfirmed readback returned nil")
			}
			uncertain := faultReadiness.Snapshot(time.Now().UTC())
			if uncertain.PublicIngressReady || len(uncertain.Registrations) != 1 || uncertain.Registrations[0].Phase != string(registrationPhaseOutcomeUncertain) || uncertain.Registrations[0].CallbackMatched {
				t.Fatalf("unconfirmed readback state = %#v", uncertain)
			}
			if len(faultStore.Attempts) != 1 || len(faultStore.Settlements) != 1 {
				t.Fatalf("uncertain attempts/settlements = %d/%d, want 1/1", len(faultStore.Attempts), len(faultStore.Settlements))
			}
			for id, attempt := range faultStore.Attempts {
				settlement := faultStore.Settlements[id]
				if attempt.Ordinal != 1 || faultStore.States[id] != runtimeeffects.StateOutcomeUncertain ||
					settlement.OperationID != attempt.OperationID || settlement.AttemptID != id ||
					settlement.State != runtimeeffects.StateOutcomeUncertain || settlement.Evidence["matched"] != false {
					t.Fatalf("readback did not terminalize the original durable attempt: attempt=%#v settlement=%#v", attempt, settlement)
				}
			}
			faultTransport.mu.Lock()
			faultTransport.readbackURL = ""
			faultTransport.readbackErr = nil
			faultTransport.mu.Unlock()
			if err := faultController.Reconcile(context.Background(), exposure, nil); err != nil {
				t.Fatal(err)
			}
			withdrawn := faultReadiness.Snapshot(time.Now().UTC())
			if len(withdrawn.Registrations) != 1 || withdrawn.Registrations[0].IntentID != pendingRegistration.IntentID || faultController.snapshot.routeSelected(pair.Target.Alias, pair.Target.Provider) {
				t.Fatalf("withdrawal discarded uncertain evidence or retained its route: %#v", withdrawn)
			}
			if err := faultController.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
				t.Fatalf("same-base uncertain reconcile: %v", err)
			}
			if _, applied := faultTransport.counts(); applied != 1 {
				t.Fatalf("same-base uncertain registration resent apply: count=%d", applied)
			}
			after := faultReadiness.Snapshot(time.Now().UTC())
			if after.PublicIngressReady || len(after.Registrations) != 1 || after.Registrations[0].Phase != string(registrationPhaseOutcomeUncertain) ||
				after.Registrations[0].IntentID != pendingRegistration.IntentID || after.Registrations[0].CallbackURL != pendingRegistration.CallbackURL ||
				after.Registrations[0].SlotID != pendingRegistration.SlotID || len(faultStore.Attempts) != 1 {
				t.Fatalf("same-base recovery replaced or verified uncertain identity: %#v", after)
			}
			changed := pair
			changed.Target.Alias = "replacement"
			if err := faultController.Reconcile(context.Background(), exposure, []RegistrationPair{changed}); err == nil {
				t.Fatal("changed candidate resent an unresolved physical registration")
			}
			if _, applied := faultTransport.counts(); applied != 1 || len(faultStore.Attempts) != 1 {
				t.Fatal("unresolved replacement created another effect")
			}
			rejected := httptest.NewRecorder()
			faultController.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Fatal("uncertain registration reached callback handler")
			})).ServeHTTP(rejected, httptest.NewRequest(http.MethodPost, after.Registrations[0].CallbackURL, nil))
			if rejected.Code != http.StatusNotFound {
				t.Fatalf("uncertain callback status=%d, want 404", rejected.Code)
			}
		})
	}

	transport.mu.Lock()
	transport.identifyErr = errors.New("transient identify unavailable")
	transport.mu.Unlock()
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err == nil {
		t.Fatal("transient identify failure returned nil")
	}
	failedObservation := readiness.Snapshot(time.Now().UTC())
	if failedObservation.PublicIngressReady || len(failedObservation.Registrations) != 1 || failedObservation.Registrations[0].IntentID == "" {
		t.Fatalf("transient identify failure destroyed verified lifecycle state: %#v", failedObservation)
	}
	failedCallback := httptest.NewRecorder()
	controller.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("observation-failed registration reached callback handler")
	})).ServeHTTP(failedCallback, httptest.NewRequest(http.MethodPost, firstCallback, nil))
	if failedCallback.Code != http.StatusNotFound {
		t.Fatalf("observation-failed callback status=%d, want 404", failedCallback.Code)
	}
	transport.mu.Lock()
	transport.identifyErr = nil
	transport.mu.Unlock()
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("recover transient identify failure: %v", err)
	}
	_, applied = transport.counts()
	if applied != 1 {
		t.Fatalf("transient identify recovery resent provider apply: count=%d", applied)
	}

	startup = testStartupAuthority(t, "runtime-b")
	readiness.SetExposure(ExposureEvidence{
		GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID,
		ObservedAt: exposure.CreatedAt, ExpiresAt: exposure.CreatedAt.Add(EvidenceTTL),
	})
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("unchanged startup handoff reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 1 {
		t.Fatalf("startup handoff changed semantic request identity: apply count=%d", applied)
	}

	transport.loseAck = false
	if err := credentialStore.Set(context.Background(), "signing", "signing-v2"); err != nil {
		t.Fatalf("rotate signing credential: %v", err)
	}
	if stale := readiness.Snapshot(time.Now().UTC()); stale.Ready || stale.PublicIngressReady || !strings.Contains(stale.Failure, "credential snapshots") {
		t.Fatalf("rotated credential read-time readiness = %#v, want revoked before replacement apply", stale)
	}
	staleCredentialRecorder := httptest.NewRecorder()
	controller.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("stale credential intent reached public callback handler")
	})).ServeHTTP(staleCredentialRecorder, httptest.NewRequest(http.MethodPost, firstCallback, nil))
	if staleCredentialRecorder.Code != http.StatusNotFound {
		t.Fatalf("stale credential callback status=%d, want 404", staleCredentialRecorder.Code)
	}
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err == nil {
		t.Fatal("unadmitted signing rotation authorized registration")
	}
	pair = admitTestRegistrationPairCredentials(t, snapshotOwner, pair)
	pair.OnboardingRevision++
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("explicit signing credential readmission reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 2 {
		t.Fatalf("credential rotation apply count=%d, want 2", applied)
	}
	rotated := readiness.Snapshot(time.Now().UTC())
	if rotated.Registrations[0].CallbackURL == firstCallback {
		t.Fatal("credential rotation reused callback token")
	}

	nextCalls := 0
	handler := controller.Handler(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		nextCalls++
		response.WriteHeader(http.StatusNoContent)
	}))
	staleRequest := httptest.NewRequest(http.MethodPost, firstCallback, bytes.NewReader(nil))
	staleRecorder := httptest.NewRecorder()
	handler.ServeHTTP(staleRecorder, staleRequest)
	if staleRecorder.Code != http.StatusNotFound || nextCalls != 0 {
		t.Fatalf("stale callback status=%d calls=%d, want 404/0", staleRecorder.Code, nextCalls)
	}
	unregisteredRecorder := httptest.NewRecorder()
	handler.ServeHTTP(unregisteredRecorder, httptest.NewRequest(http.MethodPost, "https://hooks.example.test/webhooks/unregistered/telegram", nil))
	if unregisteredRecorder.Code != http.StatusNotFound || nextCalls != 0 {
		t.Fatalf("unregistered public callback status=%d calls=%d, want 404/0", unregisteredRecorder.Code, nextCalls)
	}
	currentRequest := httptest.NewRequest(http.MethodPost, rotated.Registrations[0].CallbackURL, bytes.NewReader(nil))
	currentRecorder := httptest.NewRecorder()
	handler.ServeHTTP(currentRecorder, currentRequest)
	if currentRecorder.Code != http.StatusNoContent || nextCalls != 1 {
		t.Fatalf("current callback status=%d calls=%d, want 204/1", currentRecorder.Code, nextCalls)
	}

	if err := credentialStore.Set(context.Background(), "bot", "token-v2"); err != nil {
		t.Fatalf("rotate provider credential: %v", err)
	}
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err == nil {
		t.Fatal("unadmitted provider rotation authorized registration")
	}
	pair = admitTestRegistrationPairCredentials(t, snapshotOwner, pair)
	pair.OnboardingRevision++
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("provider credential rotation reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 3 {
		t.Fatalf("provider credential rotation apply count=%d, want 3", applied)
	}

	routeChanged := pair
	routeChanged.Target.Alias = "renamed-support"
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{routeChanged}); err != nil {
		t.Fatalf("callback route change reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 4 {
		t.Fatalf("callback route change apply count=%d, want 4", applied)
	}
	routed := readiness.Snapshot(time.Now().UTC())
	if len(routed.Registrations) != 1 || !strings.Contains(routed.Registrations[0].CallbackURL, "/webhooks/renamed-support/telegram?") {
		t.Fatalf("callback route change readiness = %#v", routed)
	}
	readiness.SetExposure(ExposureEvidence{
		GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID,
		ObservedAt: routed.Registrations[0].ObservedAt, ExpiresAt: routed.Registrations[0].ExpiresAt.Add(time.Minute),
	})
	if expired := readiness.Snapshot(routed.Registrations[0].ExpiresAt); expired.Ready || expired.PublicIngressReady {
		t.Fatalf("expired Telegram registration remained ready: %#v", expired)
	}

	restartedReadiness := NewReadinessOwner(true)
	restartedController, err := NewProviderRegistrationController(RegistrationControllerOptions{
		CredentialOwner: snapshotOwner, EffectsStore: effectsStore,
		HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
		Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
		StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
		SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
		Readiness:        restartedReadiness,
	})
	if err != nil {
		t.Fatalf("NewProviderRegistrationController restart: %v", err)
	}
	restartedExposure := exposure
	restartedExposure.ID = uuid.NewString()
	restartedExposure.PublicOrigin = "https://replacement.example.test"
	restartedReadiness.SetRuntimeReady(true)
	restartedReadiness.SetExposure(ExposureEvidence{
		GenerationID: restartedExposure.ID, StartupAuthorityID: startup.GrantID,
		ObservedAt: restartedExposure.CreatedAt, ExpiresAt: restartedExposure.CreatedAt.Add(EvidenceTTL),
	})
	if err := restartedController.Reconcile(context.Background(), restartedExposure, []RegistrationPair{routeChanged}); err != nil {
		t.Fatalf("process restart registration reconcile: %v", err)
	}
	_, applied = transport.counts()
	if applied != 5 {
		t.Fatalf("process restart apply count=%d, want 5", applied)
	}
	restarted := restartedReadiness.Snapshot(time.Now().UTC())
	if len(restarted.Registrations) != 1 || !strings.HasPrefix(restarted.Registrations[0].CallbackURL, restartedExposure.PublicOrigin) || restarted.Registrations[0].CallbackURL == routed.Registrations[0].CallbackURL {
		t.Fatalf("process restart registration = %#v", restarted.Registrations)
	}

	identifiedBeforeDelete, appliedBeforeDelete := transport.counts()
	if err := credentialStore.Delete(context.Background(), "signing"); err != nil {
		t.Fatalf("delete signing credential: %v", err)
	}
	if stale := restartedReadiness.Snapshot(time.Now().UTC()); stale.Ready || stale.PublicIngressReady || !strings.Contains(stale.Failure, "credential snapshots") {
		t.Fatalf("deleted signing credential read-time readiness = %#v, want revoked", stale)
	}
	if err := restartedController.Reconcile(context.Background(), restartedExposure, []RegistrationPair{routeChanged}); err == nil || !strings.Contains(err.Error(), "webhook_signing_secret") {
		t.Fatalf("deleted signing credential reconcile error = %v", err)
	}
	identifiedAfterDelete, appliedAfterDelete := transport.counts()
	if identifiedAfterDelete != identifiedBeforeDelete || appliedAfterDelete != appliedBeforeDelete {
		t.Fatalf("deleted signing credential reached provider: identify/apply %d/%d -> %d/%d", identifiedBeforeDelete, appliedBeforeDelete, identifiedAfterDelete, appliedAfterDelete)
	}
}

func TestRegistrationSelectionCurrentnessAtProviderBoundaries(t *testing.T) {
	for _, boundary := range []string{"identify", "apply", "readback", "settlement", "callback", "registered_callback", "registered_account_mismatch", "registered_operation_missing", "registered_target_operation_mismatch", "registered_holder_mismatch"} {
		t.Run(boundary, func(t *testing.T) {
			phase := strings.TrimPrefix(boundary, "registered_")
			file, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
			if err != nil {
				t.Fatal(err)
			}
			for key, value := range map[string]string{"bot": "token", "signing": "signing"} {
				if err := file.Set(context.Background(), key, value); err != nil {
					t.Fatal(err)
				}
			}
			owner, err := runtimecredentials.NewSnapshotOwner(file)
			if err != nil {
				t.Fatal(err)
			}
			pair := testRegistrationPair(t, loadTelegramRegistrationPlan(t), "hitl", "ingress:support:telegram", owner)
			if strings.HasPrefix(boundary, "registered_") {
				publication, err := channelonboarding.NewChannelActivationPublication(nil)
				if err != nil {
					t.Fatal(err)
				}
				pair.ActivationSource, pair.PrebindingOperationID = channelonboarding.ActivationSourceRegistered, ""
				pair.ChannelActivationGeneration, pair.OperatorAccount = publication.Generation(), "42"
				pair.Target.RegisteredOperationID = pair.OnboardingOperationID
				pair.AccountHolder = channelonboarding.AccountHolder{BundleHash: pair.Target.BundleHash, Flow: pair.Target.FlowPath, RunID: uuid.NewString(), FlowInstance: "registered-source-holder"}
				if phase == "account_mismatch" {
					pair.OperatorAccount = "43"
				}
				if phase == "operation_missing" {
					pair.OnboardingOperationID = ""
				}
				if phase == "target_operation_mismatch" {
					pair.Target.RegisteredOperationID = uuid.NewString()
				}
				if phase == "holder_mismatch" {
					pair.AccountHolder.Flow = "foreign-source"
				}
			}
			transport := &telegramRegistrationTransport{t: t}
			effects := &registrationEffectStore{Harness: effecttest.New(), current: true}
			readiness := NewReadinessOwner(true)
			startup := testStartupAuthority(t, "boundary")
			stale := false
			controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
				CredentialOwner: owner, EffectsStore: effects,
				HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
				Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(), Readiness: readiness,
				StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
				SelectionCurrent: func(_ context.Context, _ RegistrationPair, exact bool) (bool, error) {
					transport.mu.Lock()
					atBoundary := phase == "identify" || phase == "apply" && transport.identifyCount > 0 ||
						phase == "readback" && transport.applyCount > 0 || phase == "settlement" && transport.readbackCount > 0
					transport.mu.Unlock()
					if exact && atBoundary {
						stale = true
					}
					return !stale, nil
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", CreatedAt: time.Now().UTC()}
			readiness.SetRuntimeReady(true)
			readiness.SetExposure(ExposureEvidence{GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID, ExpiresAt: exposure.CreatedAt.Add(EvidenceTTL)})
			err = controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair})
			if phase == "account_mismatch" || phase == "operation_missing" || phase == "target_operation_mismatch" || phase == "holder_mismatch" {
				identified, applied := transport.counts()
				wantIdentify := 1
				if phase != "account_mismatch" {
					wantIdentify = 0
				}
				if err == nil || phase == "account_mismatch" && !errors.Is(err, channelonboarding.ErrConflict) || identified != wantIdentify || applied != 0 || len(effects.Attempts) != 0 {
					t.Fatal("registered account or operation mismatch reached a provider mutation", err, identified, applied)
				}
				return
			}
			if phase == "callback" {
				if err != nil {
					t.Fatal(err)
				}
				registered := readiness.Snapshot(time.Now().UTC())
				stale = true
				response := httptest.NewRecorder()
				controller.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("stale onboarding admitted callback") })).ServeHTTP(response,
					httptest.NewRequest(http.MethodPost, registered.Registrations[0].CallbackURL, nil))
				if response.Code != http.StatusNotFound || readiness.Snapshot(time.Now().UTC()).PublicIngressReady {
					t.Fatal("stale callback/readback stayed current")
				}
			} else if !errors.Is(err, channelonboarding.ErrRevisionConflict) {
				t.Fatalf("boundary error: %v", err)
			}
			identified, applied := transport.counts()
			wantIdentify, wantApply := 1, 1
			if phase == "identify" {
				wantIdentify, wantApply = 0, 0
			}
			if phase == "apply" {
				wantApply = 0
			}
			if identified != wantIdentify || applied != wantApply {
				t.Fatalf("provider work %d/%d, want %d/%d", identified, applied, wantIdentify, wantApply)
			}
			if phase == "readback" || phase == "settlement" {
				states := controller.snapshot.capture().registrations
				for _, state := range states {
					if state.Attempt == nil || !state.Attempt.Intent.HasPending {
						t.Fatal("lost unsettled effect responsibility")
					}
				}
				if err := controller.Reconcile(context.Background(), exposure, nil); err != nil {
					t.Fatal(err)
				}
				if len(controller.snapshot.capture().registrations) != 1 || len(effects.Attempts) != 1 {
					t.Fatal("withdrawal lost pending settlement")
				}
			}
		})
	}
}

func TestProviderRegistrationRetainsSettlementIdentityAndSharesCallbackCurrentness(t *testing.T) {
	registration := loadTelegramRegistrationPlan(t)
	credentialStore, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	for key, value := range map[string]string{"bot": "token-v1", "signing": "signing-v1"} {
		if err := credentialStore.Set(context.Background(), key, value); err != nil {
			t.Fatalf("Set(%s): %v", key, err)
		}
	}
	snapshotOwner, err := runtimecredentials.NewSnapshotOwner(credentialStore)
	if err != nil {
		t.Fatalf("NewSnapshotOwner: %v", err)
	}
	effectsStore := &registrationEffectStore{Harness: effecttest.New(), current: true}
	settlementErr := errors.New("injected settlement acknowledgment loss")
	effectsStore.SettleErr = settlementErr
	transport := &telegramRegistrationTransport{t: t}
	readiness := NewReadinessOwner(true)
	startup := testStartupAuthority(t, "runtime-a")
	now := time.Date(2026, 8, 13, 12, 0, 0, 0, time.UTC)
	controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
		CredentialOwner: snapshotOwner, EffectsStore: effectsStore,
		HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
		Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
		StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
		SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
		Readiness:        readiness, Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewProviderRegistrationController: %v", err)
	}
	exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: now}
	readiness.SetRuntimeReady(true)
	readiness.SetExposure(ExposureEvidence{
		GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID,
		ObservedAt: now, ExpiresAt: now.Add(EvidenceTTL),
	})
	pair := testRegistrationPair(t, registration, "hitl", "ingress:support:telegram", snapshotOwner)
	plan, err := packfixture.TriggerCatalog(t).CompileAdmission(providertriggers.CompileAdmissionRequest{Alias: pair.Target.Alias, Provider: "telegram", SigningSecret: "signing"})
	if err != nil {
		t.Fatal(err)
	}
	pair.Target.AdmissionPlanGeneration = plan.Generation()
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); !errors.Is(err, settlementErr) {
		t.Fatalf("settlement acknowledgment loss = %v, want %v", err, settlementErr)
	}
	pending := readiness.Snapshot(now)
	if pending.PublicIngressReady || len(pending.Registrations) != 1 || pending.Registrations[0].Phase != string(registrationPhasePendingSettlement) {
		t.Fatalf("pending settlement readiness = %#v", pending)
	}
	_, applied := transport.counts()
	if applied != 1 {
		t.Fatalf("pending settlement apply count=%d, want 1", applied)
	}
	pendingRegistration := pending.Registrations[0]
	if pendingRegistration.IntentID == "" || pendingRegistration.SlotID == "" || pendingRegistration.CallbackURL == "" ||
		pendingRegistration.CallbackMatched || len(effectsStore.Attempts) != 1 || len(effectsStore.Settlements) != 0 {
		t.Fatalf("pending settlement identity/durable lifecycle = %#v, attempts/settlements=%d/%d", pendingRegistration, len(effectsStore.Attempts), len(effectsStore.Settlements))
	}
	for id, attempt := range effectsStore.Attempts {
		if attempt.Ordinal != 1 || effectsStore.States[id] != runtimeeffects.StateResponseObserved {
			t.Fatalf("failed settlement did not retain observed attempt: %#v state=%s", attempt, effectsStore.States[id])
		}
	}
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); !errors.Is(err, settlementErr) {
		t.Fatalf("repeated settlement failure = %v, want %v", err, settlementErr)
	}
	retried := readiness.Snapshot(now)
	if retried.PublicIngressReady || len(retried.Registrations) != 1 || retried.Registrations[0].Phase != string(registrationPhasePendingSettlement) ||
		retried.Registrations[0].IntentID != pendingRegistration.IntentID || retried.Registrations[0].CallbackURL != pendingRegistration.CallbackURL ||
		retried.Registrations[0].SlotID != pendingRegistration.SlotID || len(effectsStore.Attempts) != 1 || len(effectsStore.Settlements) != 0 {
		t.Fatalf("settlement retry replaced or verified pending identity: %#v", retried)
	}
	if _, applied := transport.counts(); applied != 1 {
		t.Fatalf("failed settlement retry resent provider apply: count=%d", applied)
	}
	rejected := httptest.NewRecorder()
	controller.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("pending settlement reached callback handler")
	})).ServeHTTP(rejected, httptest.NewRequest(http.MethodPost, pendingRegistration.CallbackURL, nil))
	if rejected.Code != http.StatusNotFound {
		t.Fatalf("pending callback status=%d, want 404", rejected.Code)
	}
	effectsStore.SettleErr = nil
	if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
		t.Fatalf("settle original attempt by exact readback: %v", err)
	}
	settled := readiness.Snapshot(now)
	if !settled.PublicIngressReady || len(settled.Registrations) != 1 || settled.Registrations[0].Phase != string(registrationPhaseVerified) {
		t.Fatalf("settled registration readiness = %#v", settled)
	}
	if settled.Registrations[0].IntentID != pendingRegistration.IntentID || settled.Registrations[0].CallbackURL != pendingRegistration.CallbackURL ||
		settled.Registrations[0].SlotID != pendingRegistration.SlotID || len(effectsStore.Attempts) != 1 || len(effectsStore.Settlements) != 1 {
		t.Fatalf("settlement recovery replaced original identity: %#v", settled)
	}
	for id, attempt := range effectsStore.Attempts {
		settlement := effectsStore.Settlements[id]
		if attempt.Ordinal != 1 || effectsStore.States[id] != runtimeeffects.StateSettled ||
			settlement.OperationID != attempt.OperationID || settlement.AttemptID != id ||
			settlement.State != runtimeeffects.StateSettled || settlement.Evidence["matched"] != true {
			t.Fatalf("exact readback did not settle original durable attempt: attempt=%#v settlement=%#v", attempt, settlement)
		}
	}
	_, applied = transport.counts()
	if applied != 1 {
		t.Fatalf("settlement recovery resent provider apply: count=%d", applied)
	}

	handlerCalls := 0
	var capturedContext context.Context
	handler := controller.Handler(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		capturedContext = request.Context()
		payload := map[string]any{"update_id": json.Number("71"), "operator_account": "999",
			"message": map[string]any{"message_id": json.Number("7"), "from": map[string]any{"id": json.Number("13")},
				"chat": map[string]any{"id": json.Number("13"), "type": "private"}, "text": "customer"}}
		for _, secret := range []string{"signing-v1", "foreign-secret"} {
			admitted, err := plan.AdmitRequest(providertriggers.Request{Provider: "telegram", Payload: payload,
				Target: providertriggers.Target{WebhookSecret: secret}, Headers: http.Header{"X-Telegram-Bot-Api-Secret-Token": {secret}}})
			if err != nil {
				t.Fatal(err)
			}
			bound, err := BindReceivingAccount(request.Context(), plan, admitted)
			if secret != "signing-v1" {
				if err == nil {
					t.Fatal("a request authenticated with a foreign credential claimed this receiving bot")
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			delivery, err := plan.ProjectDelivery(bound)
			if err != nil || len(delivery.Events) != 2 || delivery.Events[1].Payload["operator_account"] != "42" {
				t.Fatalf("verified receiving bot was replaced by a payload field: %+v %v", delivery, err)
			}
		}
		handlerCalls++
		response.WriteHeader(http.StatusNoContent)
	}))
	callbackURL := settled.Registrations[0].CallbackURL
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, callbackURL, nil))
	if recorder.Code != http.StatusNoContent || handlerCalls != 1 {
		t.Fatalf("current callback status/calls=%d/%d, want 204/1", recorder.Code, handlerCalls)
	}
	now = now.Add(EvidenceTTL)
	if evidence, ok := capturedContext.Value(receivingAccountContextKey{}).(receivingAccount); !ok || evidence.current(capturedContext) {
		t.Fatal("retained request context outlived its verified callback generation")
	}
	expired := httptest.NewRecorder()
	handler.ServeHTTP(expired, httptest.NewRequest(http.MethodPost, callbackURL, nil))
	if expired.Code != http.StatusNotFound || handlerCalls != 1 || readiness.Snapshot(now).PublicIngressReady {
		t.Fatalf("expired callback status/calls=%d/%d snapshot=%#v", expired.Code, handlerCalls, readiness.Snapshot(now))
	}

	readiness.RevokeExposure("managed tunnel stopped")
	revoked := httptest.NewRecorder()
	handler.ServeHTTP(revoked, httptest.NewRequest(http.MethodPost, callbackURL, nil))
	if revoked.Code != http.StatusNotFound || handlerCalls != 1 {
		t.Fatalf("revoked callback status/calls=%d/%d, want 404/1", revoked.Code, handlerCalls)
	}
	if err := controller.Reconcile(context.Background(), exposure, nil); err != nil {
		t.Fatalf("remove selected registrations: %v", err)
	}
	if snapshot := readiness.Snapshot(now); len(snapshot.Registrations) != 0 || controller.snapshot.routeSelected(pair.Target.Alias, pair.Target.Provider) {
		t.Fatalf("removed registration survived atomic selection: %#v", snapshot)
	}
}

func TestProviderRegistrationPrelaunchMarkerFailureRetriesWithoutEarlyDispatch(t *testing.T) {
	registration := loadTelegramRegistrationPlan(t)
	for _, mode := range []launchMarkerFaultMode{launchMarkerRollback, launchMarkerAckLoss} {
		t.Run(string(mode), func(t *testing.T) {
			credentialStore, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
			if err != nil {
				t.Fatalf("NewFileStore: %v", err)
			}
			for key, value := range map[string]string{"bot": "token-v1", "signing": "signing-v1"} {
				if err := credentialStore.Set(context.Background(), key, value); err != nil {
					t.Fatalf("Set(%s): %v", key, err)
				}
			}
			credentials, err := runtimecredentials.NewSnapshotOwner(credentialStore)
			if err != nil {
				t.Fatalf("NewSnapshotOwner: %v", err)
			}
			effectsStore := newRetryingRegistrationEffectStore(mode)
			transport := &telegramRegistrationTransport{t: t}
			readiness := NewReadinessOwner(true)
			startup := testStartupAuthority(t, "runtime-a")
			controller, err := NewProviderRegistrationController(RegistrationControllerOptions{
				CredentialOwner: credentials, EffectsStore: effectsStore,
				HTTP:    runtimeregistration.HTTPExecutor{Client: &http.Client{Transport: transport}},
				Posture: executionposture.Live, RuntimeInstanceID: uuid.NewString(),
				StartupAuthority: func() (startupownership.GrantEvidence, error) { return startup, nil },
				SelectionCurrent: func(context.Context, RegistrationPair, bool) (bool, error) { return true, nil },
				Readiness:        readiness,
			})
			if err != nil {
				t.Fatalf("NewProviderRegistrationController: %v", err)
			}
			now := time.Now().UTC()
			exposure := Generation{ID: uuid.NewString(), Mode: ModeExternalOrigin, PublicOrigin: "https://hooks.example.test", ListenAddress: "127.0.0.1:8443", CreatedAt: now}
			readiness.SetRuntimeReady(true)
			readiness.SetExposure(ExposureEvidence{GenerationID: exposure.ID, StartupAuthorityID: startup.GrantID, ObservedAt: now, ExpiresAt: now.Add(EvidenceTTL)})
			pair := testRegistrationPair(t, registration, "hitl", "ingress:support:telegram", credentials)

			firstErr := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair})
			firstOperation, ordinal, state := effectsStore.attempts()
			if firstOperation == "" || ordinal != 1 {
				t.Fatalf("first lifecycle operation=%q ordinal=%d state=%q", firstOperation, ordinal, state)
			}
			if mode == launchMarkerRollback {
				if firstErr == nil {
					t.Fatal("rolled-back launch marker returned nil")
				}
				if _, applied := transport.counts(); applied != 0 {
					t.Fatalf("provider dispatched before durable launch marker: count=%d", applied)
				}
				if state != runtimeeffects.StateTerminalFailure {
					t.Fatalf("prelaunch lifecycle operation=%q ordinal=%d state=%q", firstOperation, ordinal, state)
				}
				if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
					t.Fatalf("retry proven prelaunch failure: %v", err)
				}
				operation, ordinal, state := effectsStore.attempts()
				if operation != firstOperation || ordinal != 2 || state != runtimeeffects.StateSettled {
					t.Fatalf("retry lifecycle operation=%q ordinal=%d state=%q, want same/2/settled", operation, ordinal, state)
				}
			} else {
				if firstErr != nil || state != runtimeeffects.StateSettled {
					t.Fatalf("committed launch reconciled as rollback: state=%q err=%v", state, firstErr)
				}
				if _, applied := transport.counts(); applied != 1 {
					t.Fatalf("committed launch dispatched %d times, want 1", applied)
				}
				if err := controller.Reconcile(context.Background(), exposure, []RegistrationPair{pair}); err != nil {
					t.Fatalf("repeat committed registration readback: %v", err)
				}
				operation, ordinal, state := effectsStore.attempts()
				if operation != firstOperation || ordinal != 1 || state != runtimeeffects.StateSettled {
					t.Fatalf("committed launch retried: operation=%q ordinal=%d state=%q", operation, ordinal, state)
				}
			}
			if _, applied := transport.counts(); applied != 1 {
				t.Fatalf("provider dispatch count=%d, want 1 without duplicate", applied)
			}
		})
	}
}

func loadTelegramRegistrationPlan(t *testing.T) packs.CompiledChannelRegistration {
	t.Helper()
	repo := filepath.Clean(filepath.Join("..", "..", ".."))
	snapshot, err := yamlsource.LoadFile(filepath.Join(repo, "platform-spec.yaml"))
	if err != nil {
		t.Fatalf("load platform spec: %v", err)
	}
	var spec contracts.PlatformSpecDocument
	spec, err = contracts.AdmitPlatformSpecValue(snapshot.Document(filepath.Join(repo, "platform-spec.yaml")).Root())
	if err != nil {
		t.Fatalf("decode platform spec: %v", err)
	}
	entry, ok := packfixture.EmbeddedInventory(t).Lookup("telegram")
	if !ok {
		t.Fatal("embedded Telegram provider is missing")
	}
	definition, err := packadmission.AdmitProviderDirectory(entry.Provider(), spec)
	if err != nil {
		t.Fatalf("admit Telegram provider: %v", err)
	}
	plan, ok := definition.ChannelPlan()
	if !ok {
		t.Fatal("Telegram channel plan is missing")
	}
	registration, ok := plan.Registration()
	if !ok {
		t.Fatal("Telegram registration plan is missing")
	}
	return registration
}

func testRegistrationPair(t *testing.T, registration packs.CompiledChannelRegistration, bindingID, selector string, owner *runtimecredentials.SnapshotOwner) RegistrationPair {
	t.Helper()
	parsed, err := ParseTargetSelector(selector)
	if err != nil {
		t.Fatal(err)
	}
	planGeneration, err := plangeneration.FromCanonicalValue(map[string]any{"binding": bindingID})
	if err != nil {
		t.Fatal(err)
	}
	onboardingID := uuid.NewString()
	coordinate := channelonboarding.ChannelRuntimeContextCoordinate{
		BundleHash:     "bundle-v2:sha256:" + strings.Repeat("b", 64),
		BundleIdentity: "bundle:test@sha256:registration", PackInventoryGeneration: "sha256:registration-inventory",
		RuntimeInstanceID: uuid.NewString(), ContextPublicationGeneration: 1,
		PlanGeneration: planGeneration,
	}
	pair := RegistrationPair{
		ProviderFacts: channelfixture.For(parsed.Provider),
		BindingID:     bindingID, PlanGeneration: planGeneration, OnboardingOperationID: onboardingID, OnboardingRevision: 1,
		OnboardingCoordinate: coordinate, PrebindingOperationID: onboardingID, Registration: registration,
		CredentialKeys: map[string]string{"telegram.telegram_bot_token": "bot"},
		Target: RegistrationTarget{
			Selector: selector, BundleHash: "bundle-v2:sha256:" + strings.Repeat("b", 64),
			FlowPath: parsed.FlowPath, Alias: parsed.FlowPath, Provider: parsed.Provider,
			AdmissionPlanGeneration: triggergeneration.FromCanonicalBytes([]byte("admission-" + bindingID)), SigningCredentialKey: "signing",
		},
	}
	if owner != nil {
		pair = admitTestRegistrationPairCredentials(t, owner, pair)
	}
	return pair
}

func admitTestRegistrationPairCredentials(t *testing.T, owner *runtimecredentials.SnapshotOwner, pair RegistrationPair) RegistrationPair {
	t.Helper()
	pair.CredentialAdmissions = nil
	pair.CredentialKeys = cloneStringMap(pair.CredentialKeys)
	pair.CredentialKeys[pair.Registration.SigningCredential()] = pair.Target.SigningCredentialKey
	for _, role := range append(pair.Registration.ProviderCredentials(), pair.Registration.SigningCredential()) {
		evidence, err := owner.SealCurrentValue(context.Background(), pair.CredentialKeys[role])
		if err != nil {
			t.Fatal(err)
		}
		pair.CredentialAdmissions = append(pair.CredentialAdmissions, channelonboarding.CredentialAdmission{
			Role: role, StoreKey: evidence.Key, ValueSeal: evidence.Seal, Kind: channelonboarding.CredentialAdmissionObserved,
		})
	}
	return pair
}

func testStartupAuthority(t *testing.T, owner string) startupownership.GrantEvidence {
	t.Helper()
	authority := startupownership.GrantEvidence{
		GrantID: uuid.NewString(), ProcessAuthorityID: uuid.NewString(), ProcessOwnerID: owner,
		ProcessBootID: uuid.NewString(), BundleHash: "bundle-v2:sha256:" + strings.Repeat("d", 64),
		RuntimeInstanceID: uuid.NewString(), RuntimeGeneration: 1, SourceSetRevision: "test-source-set",
		StateVersion: 3, State: startupownership.GrantAdmitted,
	}
	if err := authority.Validate(); err != nil {
		t.Fatalf("test startup grant: %v", err)
	}
	return authority
}

func registrationControllerResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}
