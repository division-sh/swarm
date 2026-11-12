package publicingress

import (
	"bytes"
	"context"
	"crypto/subtle"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/channelprovider"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/plangeneration"
	runtimeregistration "github.com/division-sh/swarm/internal/runtime/registration"
	runtimestartupownership "github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/runtime/triggergeneration"
	"github.com/google/uuid"
)

type TargetSelector = packs.ChannelRegistrationTarget

func ParseTargetSelector(raw string) (TargetSelector, error) {
	return packs.ParseChannelRegistrationTarget(raw)
}

type RegistrationTarget struct {
	Selector                string
	BundleHash              string
	FlowPath                string
	Alias                   string
	Provider                string
	AdmissionPlanGeneration triggergeneration.Generation
	SigningCredentialKey    string
	RegisteredOperationID   string
}

type RegistrationPair struct {
	ProviderFacts               channelprovider.Binding `json:"-"`
	Parent                      channelnative.TransportParent
	DeploymentAdmission         triggergeneration.Generation
	BindingID                   string
	PlanGeneration              plangeneration.Generation
	ActivationSource            channelonboarding.ActivationSource
	OperatorAccount             string
	AccountHolder               channelonboarding.AccountHolder
	OnboardingOperationID       string
	OnboardingRevision          int64
	ActivationRevision          int64
	OnboardingCoordinate        channelonboarding.ChannelRuntimeContextCoordinate
	ChannelActivationGeneration channelonboarding.ChannelActivationGeneration
	PrebindingOperationID       string
	Registration                packs.CompiledChannelRegistration
	CredentialKeys              map[string]string
	CredentialAdmissions        []channelonboarding.CredentialAdmission
	Target                      RegistrationTarget
}

type RegistrationControllerOptions struct {
	CredentialOwner     *runtimecredentials.SnapshotOwner
	EffectsStore        runtimeeffects.Store
	HTTP                runtimeregistration.HTTPExecutor
	Posture             executionposture.Posture
	RuntimeInstanceID   string
	StartupAuthority    func() (runtimestartupownership.GrantEvidence, error)
	SelectionCurrent    func(context.Context, RegistrationPair, bool) (bool, error)
	EnrollmentAdmission func(context.Context, channelonboarding.AccountReference) error
	Readiness           *ReadinessOwner
	Now                 func() time.Time
}

type ProviderRegistrationController struct {
	opts        RegistrationControllerOptions
	reconcileMu sync.Mutex
	snapshot    *RegistrationSnapshotOwner
}

type currentRegistrationTargetContextKey struct{}
type receivingAccountContextKey struct{}

type receivingAccount struct {
	facts      channelprovider.Binding
	account    channelonboarding.AccountReference
	current    func(context.Context) bool
	generation triggergeneration.Generation
	signing    func(context.Context) (string, error)
}

// BindReceivingAccount consumes Handler's exact verified slot after the caller
// has authenticated the payload with that slot's current signing credential.
func BindReceivingAccount(ctx context.Context, plan providertriggers.InboundAdmissionPlan, admitted providertriggers.AdmittedRequest) (providertriggers.AdmittedRequest, error) {
	evidence, ok := ctx.Value(receivingAccountContextKey{}).(receivingAccount)
	if !ok {
		return admitted, nil // Raw ingress has no connection-account slot.
	}
	if evidence.current == nil || !evidence.current(ctx) || !plan.Generation().Equal(evidence.generation) || evidence.signing == nil {
		return providertriggers.AdmittedRequest{}, channelonboarding.ErrRevisionConflict
	}
	secret, err := evidence.signing(ctx)
	if err != nil {
		return providertriggers.AdmittedRequest{}, err
	}
	return plan.BindReceivingAccount(admitted, evidence.account, secret, evidence.facts)
}

// CurrentRegistrationTarget returns the exact registration target selected by
// Handler after callback-token and registration-currentness admission.
func CurrentRegistrationTarget(ctx context.Context) (RegistrationTarget, bool) {
	if ctx == nil {
		return RegistrationTarget{}, false
	}
	target, ok := ctx.Value(currentRegistrationTargetContextKey{}).(RegistrationTarget)
	return target, ok
}

type registrationPhase string

const (
	registrationPhaseNoAttempt         registrationPhase = "no_attempt"
	registrationPhasePrelaunch         registrationPhase = "pre_launch"
	registrationPhasePendingSettlement registrationPhase = "pending_settlement"
	registrationPhaseVerified          registrationPhase = "verified"
	registrationPhaseOutcomeUncertain  registrationPhase = "outcome_uncertain"
)

type registrationState struct {
	Pair            RegistrationPair
	SelectionSlotID string
	SelectedBase    string
	LastVerified    *registrationIntent
	Attempt         *registrationAttempt
	Terminal        *registrationIntent
	Phase           registrationPhase
	Failure         string
}

func (s registrationState) unsettled() bool {
	return s.Phase == registrationPhasePendingSettlement || s.Phase == registrationPhaseOutcomeUncertain
}

func (c *ProviderRegistrationController) preserveUnsettledSelection(candidates []admittedPair) error {
	for _, prior := range c.snapshot.capture().registrations {
		if !prior.unsettled() {
			continue
		}
		for _, candidate := range candidates {
			if candidate.slotID != prior.SelectionSlotID {
				continue
			}
			intent := prior.activeIntent()
			if intent == nil || admittedPairKey(candidate) != registrationSelectionKey(prior.Pair, prior.SelectionSlotID) || candidate.base != intent.BaseFingerprint {
				return fmt.Errorf("provider registration slot %q retains unresolved outcome; replacement cannot resend it", candidate.slotID)
			}
		}
	}
	return nil
}

type registrationIntent struct {
	BaseFingerprint             string
	ExposureGenerationID        string
	IntentID                    string
	CallbackToken               string
	CallbackURL                 string
	SlotID                      string
	ObservedAt                  time.Time
	ExpiresAt                   time.Time
	Authority                   runtimeeffects.Authority
	CredentialObservationTokens map[string]string
	Applied                     bool
	Matched                     bool
	EffectOperationID           string
	EffectAttemptID             string
	EffectAttemptOrdinal        int
	Pending                     runtimeregistration.PendingApply
	HasPending                  bool
}

type registrationAttempt struct {
	Intent registrationIntent
}

type admittedPair struct {
	pair     RegistrationPair
	provider map[string]runtimecredentials.AdmittedSnapshot
	signing  runtimecredentials.AdmittedSnapshot
	slotID   string
	base     string
}

type PendingDeploymentClaim func(context.Context, channelonboarding.AccountReference, func(channelonboarding.CredentialAdmission) bool, func() (providertriggers.Delivery, error), func(providertriggers.InboundAdmissionPlan) (providertriggers.Delivery, error), func(providertriggers.InboundAdmissionPlan) (providertriggers.AdmittedRequest, error), func() bool) (bool, error)

func (c *ProviderRegistrationController) OwnsAccountCallback(ctx context.Context, raw, account string) bool {
	callback, err := url.Parse(raw)
	if err != nil {
		return false
	}
	parts := strings.Split(strings.Trim(callback.Path, "/"), "/")
	if len(parts) != 3 || parts[0] != "webhooks" {
		return false
	}
	target, current := c.callbackTargetCurrent(ctx, parts[1], parts[2], callback.Query().Get("swarm_callback_generation"))
	for _, state := range c.snapshot.capture().registrations {
		if current && state.Pair.Target == target && state.LastVerified != nil && state.LastVerified.CallbackURL == raw &&
			state.SelectionSlotID == target.Provider+":"+state.Pair.Registration.SlotNamespace()+":"+account {
			return true
		}
	}
	return false
}

// Callback generation only selects the registration. Provider admission below
// authenticates the payload before the deployment claim owner can consume it.
func (c *ProviderRegistrationController) ConsumePendingDeploymentClaim(request *http.Request, plan providertriggers.InboundAdmissionPlan, consume PendingDeploymentClaim) (bool, error) {
	target, selected := CurrentRegistrationTarget(request.Context())
	if consume == nil || !selected {
		return false, nil
	}
	snapshot := c.snapshot.capture()
	for _, state := range snapshot.registrations {
		if state.Pair.Target != target || state.LastVerified == nil {
			continue
		}
		prefix := target.Provider + ":" + state.Pair.Registration.SlotNamespace() + ":"
		if !strings.HasPrefix(state.SelectionSlotID, prefix) {
			return false, channelonboarding.ErrConflict
		}
		account := channelonboarding.AccountReference{Provider: target.Provider, Account: strings.TrimPrefix(state.SelectionSlotID, prefix)}
		credential := func(admission channelonboarding.CredentialAdmission) bool {
			provider, _, providerErr := c.admitCredentials(request.Context(), state.Pair)
			projection := c.opts.CredentialOwner.BeginSecretBindingProjection()
			value, usable, err := projection.ObserveAdmittedActivationCredential(request.Context(), runtimecredentials.ValueEvidence{Key: admission.StoreKey, Seal: admission.ValueSeal}, admission.Receipt)
			receiving, exists := provider[admission.Role]
			return providerErr == nil && err == nil && usable && exists && projection.ValidateCurrent(request.Context()) == nil && subtle.ConstantTimeCompare([]byte(value.CredentialValue()), []byte(receiving.CredentialValue())) == 1
		}
		current := func() bool {
			credentialsCurrent, err := c.credentialObservationTokensCurrent(request.Context(), state.LastVerified.CredentialObservationTokens)
			return request.Context().Err() == nil && c.snapshot.currentRevision(snapshot.revision) &&
				err == nil && credentialsCurrent
		}
		authenticate := func(selected providertriggers.InboundAdmissionPlan) (providertriggers.AdmittedRequest, error) {
			return c.authenticateDeploymentClaim(request, plan, selected, target, state.Pair)
		}
		admit := func(selected providertriggers.InboundAdmissionPlan) (providertriggers.Delivery, error) {
			input, err := authenticate(selected)
			if err != nil {
				return providertriggers.Delivery{}, err
			}
			return selected.ProjectDelivery(input)
		}
		operator := func(selected providertriggers.InboundAdmissionPlan) (providertriggers.AdmittedRequest, error) {
			input, err := authenticate(selected)
			if err != nil {
				return providertriggers.AdmittedRequest{}, err
			}
			if !current() {
				return providertriggers.AdmittedRequest{}, channelonboarding.ErrRevisionConflict
			}
			_, signing, err := c.admitCredentials(request.Context(), state.Pair)
			if err != nil {
				return providertriggers.AdmittedRequest{}, err
			}
			return selected.BindReceivingAccount(input, account, signing.CredentialValue(), state.Pair.ProviderFacts)
		}
		return consume(request.Context(), account, credential, func() (providertriggers.Delivery, error) { return admit(plan) }, admit, operator, current)
	}
	return false, channelonboarding.ErrConflict
}

func (c *ProviderRegistrationController) authenticateDeploymentClaim(request *http.Request, receiver, selected providertriggers.InboundAdmissionPlan, target RegistrationTarget, pair RegistrationPair) (providertriggers.AdmittedRequest, error) {
	matches := matchesDeploymentClaimAdmission(receiver, selected, target)
	if pair.Parent.Kind == channelnative.TransportDeploymentRegistration {
		matches = pair.Parent.Validate() == nil && selected.Valid() &&
			selected.Generation().Equal(pair.DeploymentAdmission) && selected.Provider() == target.Provider &&
			selected.PolicySource() == providertriggers.PolicySourceVerifiedPack && selected.Transport() == packs.ChannelTransportWebhook &&
			selected.RequestAuthentication() == providertriggers.RequestAuthenticationTokenEquality
	}
	if !matches {
		return providertriggers.AdmittedRequest{}, channelonboarding.ErrConflict
	}
	_, signing, err := c.admitCredentials(request.Context(), pair)
	if err != nil {
		return providertriggers.AdmittedRequest{}, err
	}
	if request.Method != http.MethodPost {
		return providertriggers.AdmittedRequest{}, providertriggers.Error{Status: http.StatusMethodNotAllowed, Message: "method not allowed"}
	}
	body, err := io.ReadAll(io.LimitReader(request.Body, (1<<20)+1))
	request.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil || len(body) > 1<<20 {
		return providertriggers.AdmittedRequest{}, providertriggers.Error{Status: http.StatusBadRequest, Message: "invalid webhook body"}
	}
	var payload any
	if err := canonicaljson.DecodePreservingNumberLexemes(body, &payload); err != nil {
		return providertriggers.AdmittedRequest{}, err
	}
	return selected.AdmitRequest(providertriggers.Request{Provider: target.Provider, Method: request.Method,
		URL: request.URL.String(), Body: body, Headers: request.Header, Payload: payload, ContentType: request.Header.Get("Content-Type"),
		Target: providertriggers.Target{WebhookSecret: signing.CredentialValue()}, Received: c.opts.Now()})
}

func matchesDeploymentClaimAdmission(receiver, selected providertriggers.InboundAdmissionPlan, target RegistrationTarget) bool {
	return receiver.Valid() && receiver.Generation().Equal(target.AdmissionPlanGeneration) && receiver.Provider() == target.Provider &&
		selected.Valid() && selected.Provider() == target.Provider && selected.PolicySource() == providertriggers.PolicySourceVerifiedPack &&
		selected.Transport() == packs.ChannelTransportWebhook && selected.RequestAuthentication() == providertriggers.RequestAuthenticationTokenEquality
}

// SlotCollisionError is a permanent physical ownership rejection, not a
// provider failure or permission to replace an independently selected bot.
type SlotCollisionError struct {
	SlotID     string
	Selections []string
}

func (e *SlotCollisionError) Error() string {
	return fmt.Sprintf("provider registration slot %q has competing independent selections %q; no provider registration was applied", e.SlotID, e.Selections)
}

func NewProviderRegistrationController(opts RegistrationControllerOptions) (*ProviderRegistrationController, error) {
	if opts.CredentialOwner == nil || opts.EffectsStore == nil || opts.StartupAuthority == nil || opts.SelectionCurrent == nil || opts.Readiness == nil {
		return nil, fmt.Errorf("provider registration controller dependencies are incomplete")
	}
	if !opts.Posture.Valid() {
		return nil, fmt.Errorf("provider registration execution posture is required")
	}
	if strings.TrimSpace(opts.RuntimeInstanceID) == "" {
		return nil, fmt.Errorf("provider registration runtime instance identity is required")
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	controller := &ProviderRegistrationController{opts: opts, snapshot: opts.Readiness.registration}
	opts.Readiness.SetCurrentnessChecks(
		controller.StartupCurrent,
		controller.credentialObservationTokensCurrent,
		opts.EffectsStore.IsExternalEffectAuthorityCurrent,
	)
	opts.Readiness.selectionCurrent = func(ctx context.Context, pair RegistrationPair) (bool, error) {
		return opts.SelectionCurrent(ctx, pair, false)
	}
	return controller, nil
}

func (c *ProviderRegistrationController) StartupCurrent(ctx context.Context, expectedAuthorityID string) (bool, error) {
	if c == nil {
		return false, fmt.Errorf("provider registration controller is required")
	}
	startup, err := c.opts.StartupAuthority()
	if err != nil {
		return false, err
	}
	if startup.GrantID != strings.TrimSpace(expectedAuthorityID) {
		return false, nil
	}
	authority := serveRegistrationAuthority(startup, uuid.NewString(), c.opts.Posture, c.opts.Now(), RegistrationPair{})
	return c.opts.EffectsStore.IsExternalEffectAuthorityCurrent(ctx, authority)
}

func (c *ProviderRegistrationController) credentialObservationTokensCurrent(ctx context.Context, observations map[string]string) (bool, error) {
	if len(observations) == 0 {
		return false, nil
	}
	for key, expected := range observations {
		current, err := c.opts.CredentialOwner.Observe(ctx, key)
		if err != nil {
			return false, err
		}
		if current.ObservationToken() != expected {
			return false, nil
		}
	}
	return true, nil
}

func (c *ProviderRegistrationController) Reconcile(ctx context.Context, exposure Generation, pairs []RegistrationPair) error {
	if c == nil {
		return fmt.Errorf("provider registration controller is required")
	}
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	startup, err := c.opts.StartupAuthority()
	if err != nil {
		return err
	}
	if err := startup.Validate(); err != nil {
		return fmt.Errorf("provider registration startup authority: %w", err)
	}
	admitted := make([]admittedPair, 0, len(pairs))
	for _, pair := range pairs {
		candidate, err := c.admitAndIdentify(ctx, exposure, pair)
		if err != nil {
			c.snapshot.recordAdmissionFailure(pair, err.Error())
			return err
		}
		admitted = append(admitted, candidate)
	}
	admitted, err = resolveSlotCollisions(admitted)
	if err != nil {
		return err
	}
	if err := c.preserveUnsettledSelection(admitted); err != nil {
		return err
	}
	c.snapshot.replaceSelected(admitted, exposure.ID)
	for _, pair := range admitted {
		if err := c.reconcilePair(ctx, exposure, startup, pair); err != nil {
			return err
		}
	}
	return nil
}

// Preflight verifies one staged registration's exact credentials and provider
// identity without changing selected registration or external effect state.
func (c *ProviderRegistrationController) Preflight(ctx context.Context, exposure Generation, pair RegistrationPair) error {
	if c == nil {
		return fmt.Errorf("provider registration controller is required")
	}
	c.reconcileMu.Lock()
	defer c.reconcileMu.Unlock()
	candidate, err := c.admitAndIdentify(ctx, exposure, pair)
	if err != nil {
		return err
	}
	if err := c.preserveUnsettledSelection([]admittedPair{candidate}); err != nil {
		return err
	}
	pairs := []admittedPair{candidate}
	for _, selected := range c.snapshot.capture().registrations {
		if selected.SelectionSlotID == candidate.slotID && pairAuthorityKey(selected.Pair) != pairAuthorityKey(pair) {
			pairs = append(pairs, admittedPair{pair: selected.Pair, slotID: selected.SelectionSlotID})
		}
	}
	_, err = resolveSlotCollisions(pairs)
	return err
}

func (pair RegistrationPair) validateAuthority() error {
	key := pairSemanticKey(pair)
	activationAuthority := pair.ChannelActivationGeneration.Valid()
	prebindingAuthority := strings.TrimSpace(pair.PrebindingOperationID) != ""
	if pair.Parent != (channelnative.TransportParent{}) {
		return pair.validateDeploymentAuthority(key, activationAuthority, prebindingAuthority)
	}
	if key == "" || !pair.PlanGeneration.Valid() || activationAuthority == prebindingAuthority || !pair.Target.AdmissionPlanGeneration.Valid() || strings.TrimSpace(pair.Target.BundleHash) == "" {
		return fmt.Errorf("provider registration pair identity is incomplete")
	}
	operationID := strings.TrimSpace(pair.OnboardingOperationID)
	if prebindingAuthority && operationID != strings.TrimSpace(pair.PrebindingOperationID) {
		return fmt.Errorf("provider registration prebinding authority contradicts its onboarding operation")
	}
	if activationAuthority {
		switch pair.ActivationSource {
		case channelonboarding.ActivationSourceDeclared:
			if operationID != "" {
				return fmt.Errorf("declared provider registration cannot claim an onboarding operation")
			}
		case channelonboarding.ActivationSourceLearned, channelonboarding.ActivationSourceRegistered:
			if operationID == "" {
				return fmt.Errorf("learned provider registration requires its exact onboarding operation")
			}
		default:
			return fmt.Errorf("provider registration activation source is invalid")
		}
	}
	if pair.ActivationSource == channelonboarding.ActivationSourceRegistered &&
		(pair.Target.RegisteredOperationID != operationID || pair.AccountHolder.BundleHash != pair.Target.BundleHash ||
			pair.AccountHolder.Flow != pair.Target.FlowPath || pair.AccountHolder.RunID == "" || pair.AccountHolder.FlowInstance == "") {
		return fmt.Errorf("registered provider ingress requires its exact operation and source holder")
	}
	if pair.Registration.Provider() != strings.TrimSpace(pair.Target.Provider) {
		return fmt.Errorf("provider registration pair %s provider conflicts with compiled channel registration", key)
	}
	return nil
}

func (pair RegistrationPair) validateDeploymentAuthority(key string, activationAuthority, prebindingAuthority bool) error {
	if pair.Parent.Validate() != nil || pair.Parent.Kind != channelnative.TransportDeploymentRegistration ||
		activationAuthority || prebindingAuthority || pair.ActivationRevision != 0 ||
		pair.OnboardingCoordinate != (channelonboarding.ChannelRuntimeContextCoordinate{}) ||
		pair.OnboardingOperationID != pair.Parent.ID || pair.OnboardingRevision != pair.Parent.Revision ||
		pair.Target.RegisteredOperationID != pair.Parent.ID || pair.OperatorAccount == "" ||
		!pair.DeploymentAdmission.Valid() || !pair.Target.AdmissionPlanGeneration.Valid() ||
		key == "" || !pair.PlanGeneration.Valid() || pair.Target.Provider != pair.Registration.Provider() {
		return fmt.Errorf("deployment registration requires its disjoint exact parent and admitted definition")
	}
	return nil
}

func (c *ProviderRegistrationController) admitAndIdentify(ctx context.Context, exposure Generation, pair RegistrationPair) (admittedPair, error) {
	if err := pair.validateAuthority(); err != nil {
		return admittedPair{}, err
	}
	key := pairSemanticKey(pair)
	if err := c.requireSelectionCurrent(ctx, pair); err != nil {
		return admittedPair{}, err
	}
	provider, signing, err := c.admitCredentials(ctx, pair)
	if err != nil {
		return admittedPair{}, err
	}
	credentials := make(map[string]any, len(provider))
	for logical, snapshot := range provider {
		credentials[logical] = snapshot.CredentialValue()
	}
	identify, err := pair.Registration.Operation(packs.RegistrationOperationIdentify)
	if err != nil {
		return admittedPair{}, err
	}
	input, err := identify.Prepare(map[string]any{})
	if err != nil {
		return admittedPair{}, err
	}
	executor := c.opts.HTTP
	executor.Preflight = func(ctx context.Context) error {
		return c.revalidateCredentials(ctx, admittedPair{pair: pair, provider: provider, signing: signing})
	}
	result, err := executor.Read(ctx, identify, input, credentials)
	if err != nil {
		return admittedPair{}, fmt.Errorf("identify provider registration slot for %s: %w", key, err)
	}
	projected, err := identify.Project(result)
	if err != nil {
		return admittedPair{}, err
	}
	resourceID := strings.TrimSpace(fmt.Sprint(projected["resource_id"]))
	if err := c.admitRuntimeEnrollment(ctx, pair, resourceID); err != nil {
		return admittedPair{}, err
	}
	if pair.ActivationSource == channelonboarding.ActivationSourceRegistered &&
		(resourceID != pair.OperatorAccount || (channelonboarding.AccountReference{Provider: pair.Target.Provider, Account: pair.OperatorAccount}).Validate(pair.ProviderFacts) != nil) {
		return admittedPair{}, channelonboarding.ErrConflict
	}
	slotID := strings.Join([]string{pair.Registration.Provider(), pair.Registration.SlotNamespace(), resourceID}, ":")
	base, err := registrationBaseFingerprint(exposure, pair, provider, signing, slotID)
	if err != nil {
		return admittedPair{}, err
	}
	return admittedPair{pair: pair, provider: provider, signing: signing, slotID: slotID, base: base}, nil
}

func (c *ProviderRegistrationController) admitCredentials(ctx context.Context, pair RegistrationPair) (map[string]runtimecredentials.AdmittedSnapshot, runtimecredentials.AdmittedSnapshot, error) {
	key := pairSemanticKey(pair)
	admissions := make(map[string]channelonboarding.CredentialAdmission, len(pair.CredentialAdmissions))
	for _, admission := range pair.CredentialAdmissions {
		if err := admission.Validate(); err != nil {
			return nil, runtimecredentials.AdmittedSnapshot{}, err
		}
		if _, duplicate := admissions[admission.Role]; duplicate {
			return nil, runtimecredentials.AdmittedSnapshot{}, fmt.Errorf("provider registration pair %s has competing credential admissions", key)
		}
		admissions[admission.Role] = admission
	}
	roles := append(pair.Registration.ProviderCredentials(), pair.Registration.SigningCredential())
	if len(admissions) != len(roles) {
		return nil, runtimecredentials.AdmittedSnapshot{}, fmt.Errorf("provider registration pair %s requires its complete admitted credential evidence", key)
	}
	projection := c.opts.CredentialOwner.BeginSecretBindingProjection()
	observed := make(map[string]runtimecredentials.AdmittedSnapshot, len(roles))
	var admissionErr error
	for _, role := range roles {
		storeKey := pair.CredentialKeys[role]
		if role == pair.Registration.SigningCredential() {
			storeKey = pair.Target.SigningCredentialKey
		}
		admission, present := admissions[role]
		if !present || storeKey == "" || admission.StoreKey != storeKey {
			return nil, runtimecredentials.AdmittedSnapshot{}, fmt.Errorf("provider registration pair %s credential %q contradicts its admitted role", key, role)
		}
		snapshot, current, err := projection.ObserveAdmittedActivationCredential(ctx,
			runtimecredentials.ValueEvidence{Key: storeKey, Seal: admission.ValueSeal}, admission.Receipt)
		if err != nil {
			return nil, runtimecredentials.AdmittedSnapshot{}, err
		}
		if !current {
			admissionErr = fmt.Errorf("provider registration pair %s credential %q is no longer admitted", key, role)
		}
		observed[role] = snapshot
	}
	if admissionErr != nil {
		return nil, runtimecredentials.AdmittedSnapshot{}, admissionErr
	}
	if err := projection.ValidateCurrent(ctx); err != nil {
		return nil, runtimecredentials.AdmittedSnapshot{}, err
	}
	provider := make(map[string]runtimecredentials.AdmittedSnapshot, len(pair.Registration.ProviderCredentials()))
	for _, logical := range pair.Registration.ProviderCredentials() {
		provider[logical] = observed[logical]
	}
	return provider, observed[pair.Registration.SigningCredential()], nil
}

func (c *ProviderRegistrationController) reconcilePair(ctx context.Context, exposure Generation, startup runtimestartupownership.GrantEvidence, candidate admittedPair) error {
	key := admittedPairKey(candidate)
	state, _ := c.snapshot.state(key)
	state.Pair = candidate.pair
	state.SelectedBase = candidate.base
	if state.Phase == registrationPhaseOutcomeUncertain && state.Terminal != nil && state.Terminal.BaseFingerprint == candidate.base {
		c.publishState(key, state)
		return nil
	}
	state.Failure = ""
	if state.Attempt != nil && state.Attempt.Intent.BaseFingerprint == candidate.base {
		if state.Phase == registrationPhasePendingSettlement {
			c.publishState(key, state)
			return c.refreshReadback(ctx, candidate, state, true)
		}
		return c.launchAttempt(ctx, exposure, startup, candidate, state)
	}
	if state.LastVerified != nil && state.LastVerified.BaseFingerprint == candidate.base {
		intent := cloneRegistrationIntent(*state.LastVerified)
		intent.Authority = serveRegistrationAuthority(startup, intent.IntentID, c.opts.Posture, c.opts.Now(), candidate.pair)
		state.LastVerified = &intent
		state.Attempt = nil
		state.Phase = registrationPhaseVerified
		c.publishState(key, state)
		return c.refreshReadback(ctx, candidate, state, false)
	}
	intent, err := c.newRegistrationIntent(exposure, startup, candidate)
	if err != nil {
		state.Failure = err.Error()
		state.Phase = registrationPhaseNoAttempt
		c.publishState(key, state)
		return err
	}
	state.Attempt = &registrationAttempt{Intent: intent}
	state.Terminal = nil
	state.Phase = registrationPhasePrelaunch
	c.publishState(key, state)
	return c.launchAttempt(ctx, exposure, startup, candidate, state)
}

func (c *ProviderRegistrationController) newRegistrationIntent(exposure Generation, startup runtimestartupownership.GrantEvidence, candidate admittedPair) (registrationIntent, error) {
	intentID := uuid.NewString()
	token, err := randomToken(32)
	if err != nil {
		return registrationIntent{}, err
	}
	callbackURL, err := CallbackURL(exposure, candidate.pair.Target.Alias, candidate.pair.Target.Provider, token)
	if err != nil {
		return registrationIntent{}, err
	}
	return registrationIntent{
		BaseFingerprint: candidate.base, ExposureGenerationID: exposure.ID,
		IntentID: intentID, CallbackToken: token, CallbackURL: callbackURL, SlotID: candidate.slotID,
		Authority:                   serveRegistrationAuthority(startup, intentID, c.opts.Posture, c.opts.Now(), candidate.pair),
		CredentialObservationTokens: candidateCredentialObservationTokens(candidate),
	}, nil
}

func (c *ProviderRegistrationController) launchAttempt(ctx context.Context, exposure Generation, startup runtimestartupownership.GrantEvidence, candidate admittedPair, state registrationState) error {
	key := admittedPairKey(candidate)
	if state.Attempt == nil {
		return fmt.Errorf("provider registration pre-launch attempt is missing")
	}
	intent := cloneRegistrationIntent(state.Attempt.Intent)
	intent.ExposureGenerationID = exposure.ID
	intent.Authority = serveRegistrationAuthority(startup, intent.IntentID, c.opts.Posture, c.opts.Now(), candidate.pair)
	state.Attempt.Intent = intent
	state.Phase = registrationPhasePrelaunch
	state.Failure = ""
	c.publishState(key, state)
	if err := c.revalidateCredentials(ctx, candidate); err != nil {
		state.Failure = err.Error()
		c.publishState(key, state)
		return err
	}
	apply, err := candidate.pair.Registration.Operation(packs.RegistrationOperationApply)
	if err != nil {
		state.Failure = err.Error()
		c.publishState(key, state)
		return err
	}
	input, err := apply.Prepare(map[string]any{"callback_url": intent.CallbackURL})
	if err != nil {
		state.Failure = err.Error()
		c.publishState(key, state)
		return err
	}
	if !intent.Authority.Valid() {
		return fmt.Errorf("serve registration effect authority is invalid")
	}
	effectController := runtimeeffects.NewController(c.opts.EffectsStore).WithExecutionPosture(c.opts.Posture)
	effectCtx := runtimeeffects.WithController(ctx, effectController)
	effectCtx = runtimeeffects.WithAuthority(effectCtx, intent.Authority)
	effectCtx = runtimeeffects.WithExecutionMode(effectCtx, intent.Authority.ExecutionMode)
	scope := runtimeauthoractivity.BundleScope(c.opts.RuntimeInstanceID, candidate.pair.Target.BundleHash)
	if intent.Authority.ServeRegistration.Parent.Kind == channelnative.TransportDeploymentRegistration {
		scope = runtimeauthoractivity.RuntimeScope(c.opts.RuntimeInstanceID)
	}
	effectCtx = runtimeauthoractivity.WithScope(effectCtx, scope)
	executor := c.opts.HTTP
	executor.Preflight = func(ctx context.Context) error { return c.revalidateCredentials(ctx, candidate) }
	result, applyErr := executor.Apply(effectCtx, apply, input, candidateCredentials(candidate), map[string]string{
		"binding_id": candidate.pair.BindingID, "target": candidate.pair.Target.Selector, "intent_id": intent.IntentID, "slot_id": candidate.slotID,
	})
	if applyErr != nil && result.Pending == nil {
		state.Failure = applyErr.Error()
		state.Attempt.Intent = intent
		state.Phase = registrationPhasePrelaunch
		c.publishState(key, state)
		return applyErr
	}
	intent.Applied = result.Acknowledged || result.Pending != nil
	if result.Pending != nil {
		intent.Pending = *result.Pending
		intent.HasPending = true
		attempt := result.Pending.Attempt()
		intent.EffectOperationID = attempt.OperationID
		intent.EffectAttemptID = attempt.AttemptID
		intent.EffectAttemptOrdinal = attempt.Ordinal
	}
	state.Attempt.Intent = intent
	state.Phase = registrationPhasePendingSettlement
	state.Failure = ""
	c.publishState(key, state)
	return c.refreshReadback(effectCtx, candidate, state, true)
}

func (c *ProviderRegistrationController) refreshReadback(ctx context.Context, candidate admittedPair, state registrationState, fromAttempt bool) error {
	key := admittedPairKey(candidate)
	active := state.activeIntent()
	if active == nil {
		return fmt.Errorf("provider registration intent is missing")
	}
	intent := cloneRegistrationIntent(*active)
	if err := c.revalidateCredentials(ctx, candidate); err != nil {
		state.Failure = err.Error()
		c.publishState(key, state)
		return err
	}
	current, err := c.opts.EffectsStore.IsExternalEffectAuthorityCurrent(ctx, intent.Authority)
	if err != nil || !current {
		if err == nil {
			err = fmt.Errorf("provider registration startup authority is no longer current")
		}
		state.Failure = err.Error()
		c.publishState(key, state)
		return err
	}
	readback, readErr := candidate.pair.Registration.Operation(packs.RegistrationOperationReadback)
	var input map[string]any
	if readErr == nil {
		input, readErr = readback.Prepare(map[string]any{})
	}
	var result any
	if readErr == nil {
		executor := c.opts.HTTP
		executor.Preflight = func(ctx context.Context) error { return c.revalidateCredentials(ctx, candidate) }
		result, readErr = executor.Read(ctx, readback, input, candidateCredentials(candidate))
	}
	exact := false
	if readErr == nil {
		projected, projectErr := readback.Project(result)
		if projectErr != nil {
			readErr = projectErr
		} else {
			exact = subtle.ConstantTimeCompare([]byte(strings.TrimSpace(fmt.Sprint(projected["callback_url"]))), []byte(intent.CallbackURL)) == 1
			if !exact {
				readErr = fmt.Errorf("provider callback readback does not match the current registration intent")
			}
		}
	}
	if intent.HasPending {
		if err := c.revalidateCredentials(ctx, candidate); err != nil {
			state.Failure = err.Error()
			c.publishState(key, state)
			return err
		}
		pending := intent.Pending
		if settleErr := pending.SettleReadback(ctx, exact, readErr); settleErr != nil {
			intent.Pending = pending
			state.setActiveIntent(intent, fromAttempt)
			state.Failure = settleErr.Error()
			c.publishState(key, state)
			return settleErr
		}
		intent.HasPending = false
		intent.Pending = runtimeregistration.PendingApply{}
		if !exact {
			intent.Matched = false
			state.Terminal = &intent
			state.Attempt = nil
			state.Phase = registrationPhaseOutcomeUncertain
			state.Failure = readErr.Error()
			c.publishState(key, state)
			return readErr
		}
	}
	if readErr != nil {
		intent.Matched = false
		state.setActiveIntent(intent, fromAttempt)
		state.Failure = readErr.Error()
		c.publishState(key, state)
		return readErr
	}
	now := c.opts.Now().UTC()
	intent.Applied = true
	intent.Matched = true
	intent.ObservedAt = now
	intent.ExpiresAt = now.Add(EvidenceTTL)
	intent.HasPending = false
	state.LastVerified = &intent
	state.Attempt = nil
	state.Terminal = nil
	state.Phase = registrationPhaseVerified
	state.Failure = ""
	c.publishState(key, state)
	return nil
}

func (c *ProviderRegistrationController) revalidateCredentials(ctx context.Context, candidate admittedPair) error {
	if err := c.requireSelectionCurrent(ctx, candidate.pair); err != nil {
		return err
	}
	if candidate.slotID != "" {
		prefix := candidate.pair.Registration.Provider() + ":" + candidate.pair.Registration.SlotNamespace() + ":"
		if err := c.admitRuntimeEnrollment(ctx, candidate.pair, strings.TrimPrefix(candidate.slotID, prefix)); err != nil {
			return err
		}
	}
	for logical, admitted := range candidate.provider {
		current, err := c.opts.CredentialOwner.Observe(ctx, admitted.Key)
		if err != nil {
			return err
		}
		if current.ObservationToken() != admitted.ObservationToken() {
			return fmt.Errorf("provider registration credential %q changed before launch", logical)
		}
	}
	current, err := c.opts.CredentialOwner.Observe(ctx, candidate.signing.Key)
	if err != nil {
		return err
	}
	if current.ObservationToken() != candidate.signing.ObservationToken() {
		return fmt.Errorf("provider registration signing credential changed before launch")
	}
	return nil
}

func (c *ProviderRegistrationController) admitRuntimeEnrollment(ctx context.Context, pair RegistrationPair, account string) error {
	if pair.PrebindingOperationID == "" || c.opts.EnrollmentAdmission == nil {
		return nil
	}
	return c.opts.EnrollmentAdmission(ctx, channelonboarding.AccountReference{Provider: pair.Target.Provider, Account: account})
}

func (c *ProviderRegistrationController) requireSelectionCurrent(ctx context.Context, pair RegistrationPair) error {
	current, err := c.opts.SelectionCurrent(ctx, pair, true)
	if err != nil {
		return err
	}
	if !current {
		return fmt.Errorf("%w: provider registration selection lost its exact onboarding admission", channelonboarding.ErrRevisionConflict)
	}
	return nil
}

func (c *ProviderRegistrationController) CallbackCurrent(ctx context.Context, alias, provider, token string) bool {
	return c != nil && c.opts.Readiness.CallbackCurrent(ctx, c.opts.Now().UTC(), alias, provider, token)
}

func (c *ProviderRegistrationController) callbackTargetCurrent(ctx context.Context, alias, provider, token string) (RegistrationTarget, bool) {
	if c == nil {
		return RegistrationTarget{}, false
	}
	return c.opts.Readiness.CallbackTargetCurrent(ctx, c.opts.Now().UTC(), alias, provider, token)
}

// ExposureCurrent shares readiness's exposure predicate without requiring an
// unrelated managed registration to be ready before an author route executes.
func (c *ProviderRegistrationController) ExposureCurrent(ctx context.Context) bool {
	if c == nil || c.snapshot == nil || c.opts.Readiness == nil || c.opts.Now == nil {
		return false
	}
	return c.opts.Readiness.exposureCurrent(ctx, c.opts.Now().UTC())
}

// OwnsRoute also retains unresolved withdrawn registrations. It is only an
// additional callback fence; a negative result never admits an author route.
func (c *ProviderRegistrationController) OwnsRoute(alias, provider string) bool {
	if c == nil || c.snapshot == nil {
		return true
	}
	snapshot := c.snapshot.capture()
	if _, selected := snapshot.routes[registrationRouteKey(alias, provider)]; selected {
		return true
	}
	for _, state := range snapshot.registrations {
		if state.Pair.Target.Alias == alias && state.Pair.Target.Provider == provider {
			return true
		}
	}
	return false
}

func (c *ProviderRegistrationController) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		parts := strings.Split(strings.Trim(request.URL.Path, "/"), "/")
		if len(parts) != 3 || parts[0] != "webhooks" {
			http.NotFound(response, request)
			return
		}
		managed := c.snapshot.routeSelected(parts[1], parts[2])
		target, current := c.callbackTargetCurrent(request.Context(), parts[1], parts[2], request.URL.Query().Get("swarm_callback_generation"))
		if !managed || !current {
			http.NotFound(response, request)
			return
		}
		request = request.WithContext(context.WithValue(request.Context(), currentRegistrationTargetContextKey{}, target))
		snapshot := c.snapshot.capture()
		for _, state := range snapshot.registrations {
			if state.Pair.Target != target || state.LastVerified == nil {
				continue
			}
			if state.Pair.Registration.Provider() != target.Provider {
				http.Error(response, "receiving account unavailable", http.StatusServiceUnavailable)
				return
			}
			prefix := target.Provider + ":" + state.Pair.Registration.SlotNamespace() + ":"
			if !strings.HasPrefix(state.SelectionSlotID, prefix) {
				http.Error(response, "receiving account unavailable", http.StatusServiceUnavailable)
				return
			}
			account := channelonboarding.AccountReference{Provider: target.Provider, Account: strings.TrimPrefix(state.SelectionSlotID, prefix)}
			if account.Validate(state.Pair.ProviderFacts) != nil {
				http.Error(response, "receiving account unavailable", http.StatusServiceUnavailable)
				return
			}
			token := request.URL.Query().Get("swarm_callback_generation")
			evidence := receivingAccount{facts: state.Pair.ProviderFacts, account: account, generation: target.AdmissionPlanGeneration, signing: func(ctx context.Context) (string, error) {
				_, signing, err := c.admitCredentials(ctx, state.Pair)
				if err != nil {
					return "", err
				}
				return signing.CredentialValue(), nil
			}, current: func(ctx context.Context) bool {
				current, err := c.credentialObservationTokensCurrent(ctx, state.LastVerified.CredentialObservationTokens)
				selected, callbackCurrent := c.callbackTargetCurrent(ctx, target.Alias, target.Provider, token)
				return ctx.Err() == nil && callbackCurrent && selected == target && c.snapshot.currentRevision(snapshot.revision) && err == nil && current
			}}
			request = request.WithContext(context.WithValue(request.Context(), receivingAccountContextKey{}, evidence))
			break
		}
		next.ServeHTTP(response, request)
	})
}

func (c *ProviderRegistrationController) publishState(key string, state registrationState) {
	c.snapshot.publishState(key, state)
}

func (s registrationState) activeIntent() *registrationIntent {
	if s.Attempt != nil {
		intent := cloneRegistrationIntent(s.Attempt.Intent)
		return &intent
	}
	if s.Terminal != nil {
		intent := cloneRegistrationIntent(*s.Terminal)
		return &intent
	}
	if s.LastVerified != nil {
		intent := cloneRegistrationIntent(*s.LastVerified)
		return &intent
	}
	return nil
}

func (s *registrationState) setActiveIntent(intent registrationIntent, fromAttempt bool) {
	copy := cloneRegistrationIntent(intent)
	if fromAttempt {
		if s.Attempt == nil {
			s.Attempt = &registrationAttempt{}
		}
		s.Attempt.Intent = copy
		return
	}
	s.LastVerified = &copy
}

func (s registrationState) evidence(current bool) RegistrationEvidence {
	evidence := RegistrationEvidence{
		BindingID: s.Pair.BindingID, Target: s.Pair.Target.Selector, Provider: s.Pair.Target.Provider, Alias: s.Pair.Target.Alias,
		Phase: string(s.Phase), Failure: s.Failure, CallbackMatched: current,
	}
	if s.Pair.ChannelActivationGeneration.Valid() {
		evidence.ChannelActivationGeneration = s.Pair.ChannelActivationGeneration.Diagnostic()
	}
	intent := s.activeIntent()
	if intent == nil {
		return evidence
	}
	evidence.IntentID = intent.IntentID
	evidence.SlotID = intent.SlotID
	evidence.CallbackURL = intent.CallbackURL
	evidence.StartupAuthorityID = intent.Authority.ServeRegistration.StartupAuthorityID
	evidence.Applied = intent.Applied
	evidence.ObservedAt = intent.ObservedAt
	evidence.ExpiresAt = intent.ExpiresAt
	return evidence
}

func cloneRegistrationState(source registrationState) registrationState {
	out := source
	out.Pair.CredentialKeys = cloneStringMap(source.Pair.CredentialKeys)
	out.Pair.CredentialAdmissions = append([]channelonboarding.CredentialAdmission(nil), source.Pair.CredentialAdmissions...)
	if source.LastVerified != nil {
		intent := cloneRegistrationIntent(*source.LastVerified)
		out.LastVerified = &intent
	}
	if source.Attempt != nil {
		out.Attempt = &registrationAttempt{Intent: cloneRegistrationIntent(source.Attempt.Intent)}
	}
	if source.Terminal != nil {
		intent := cloneRegistrationIntent(*source.Terminal)
		out.Terminal = &intent
	}
	return out
}

func cloneRegistrationIntent(source registrationIntent) registrationIntent {
	out := source
	out.CredentialObservationTokens = cloneStringMap(source.CredentialObservationTokens)
	return out
}

func cloneStringMap(source map[string]string) map[string]string {
	out := make(map[string]string, len(source))
	for key, value := range source {
		out[key] = value
	}
	return out
}

func admittedPairKey(pair admittedPair) string {
	return registrationSelectionKey(pair.pair, pair.slotID)
}

func registrationSelectionKey(pair RegistrationPair, slotID string) string {
	base := pairSemanticKey(pair)
	slotID = strings.TrimSpace(slotID)
	if base == "" || slotID == "" {
		return ""
	}
	return base + "\x00slot:" + slotID
}

func pairAuthorityKey(pair RegistrationPair) string {
	base := pairSemanticKey(pair)
	if base == "" {
		return ""
	}
	if pair.Parent.Kind == channelnative.TransportDeploymentRegistration && pair.Parent.Validate() == nil {
		raw, err := canonicaljson.Bytes(pair.Parent)
		if err != nil {
			return ""
		}
		return base + "\x00deployment:" + string(raw)
	}
	if pair.ChannelActivationGeneration.Valid() {
		return base + "\x00activation:" + pair.ChannelActivationGeneration.Diagnostic()
	}
	operationID := strings.TrimSpace(pair.PrebindingOperationID)
	if operationID == "" {
		return ""
	}
	return base + "\x00prebinding:" + operationID
}

func pairSemanticKey(pair RegistrationPair) string {
	binding := strings.TrimSpace(pair.BindingID)
	target := strings.TrimSpace(pair.Target.Selector)
	if binding == "" || target == "" {
		return ""
	}
	return binding + "\x00" + target
}

func registrationRouteKey(alias, provider string) string {
	return alias + "\x00" + strings.TrimSpace(provider)
}

func resolveSlotCollisions(pairs []admittedPair) ([]admittedPair, error) {
	bySlot := map[string][]int{}
	for index, pair := range pairs {
		bySlot[pair.slotID] = append(bySlot[pair.slotID], index)
	}
	drop := map[int]struct{}{}
	for slot, indexes := range bySlot {
		if len(indexes) == 1 {
			continue
		}
		if len(indexes) == 2 {
			left, right := pairs[indexes[0]].pair, pairs[indexes[1]].pair
			leftActivation, rightActivation := left.ChannelActivationGeneration.Valid(), right.ChannelActivationGeneration.Valid()
			if leftActivation != rightActivation && pairSemanticKey(left) == pairSemanticKey(right) {
				if leftActivation {
					drop[indexes[1]] = struct{}{}
				} else {
					drop[indexes[0]] = struct{}{}
				}
				continue
			}
		}
		keys := make([]string, 0, len(indexes))
		for _, index := range indexes {
			keys = append(keys, pairAuthorityKey(pairs[index].pair))
		}
		sort.Strings(keys)
		return nil, &SlotCollisionError{SlotID: slot, Selections: keys}
	}
	out := make([]admittedPair, 0, len(pairs)-len(drop))
	for index, pair := range pairs {
		if _, omitted := drop[index]; !omitted {
			out = append(out, pair)
		}
	}
	return out, nil
}

func registrationBaseFingerprint(exposure Generation, pair RegistrationPair, provider map[string]runtimecredentials.AdmittedSnapshot, signing runtimecredentials.AdmittedSnapshot, slotID string) (string, error) {
	providerEvidence := map[string]any{}
	keys := make([]string, 0, len(provider))
	for logical := range provider {
		keys = append(keys, logical)
	}
	sort.Strings(keys)
	for _, logical := range keys {
		snapshot := provider[logical]
		providerEvidence[logical] = map[string]any{"key": snapshot.Key, "source": snapshot.Source, "observation_token": snapshot.ObservationToken()}
	}
	intent := map[string]any{
		"exposure_generation": exposure.ID,
		"public_origin":       exposure.PublicOrigin,
		"binding_id":          pair.BindingID,
		"target": map[string]any{
			"selector": pair.Target.Selector, "bundle_hash": pair.Target.BundleHash,
			"callback_alias": pair.Target.Alias, "callback_provider": pair.Target.Provider,
			"admission_plan_generation": pair.Target.AdmissionPlanGeneration.Diagnostic(),
		},
		"plan_generation":         pair.PlanGeneration.Diagnostic(),
		"onboarding_operation_id": strings.TrimSpace(pair.OnboardingOperationID),
		"slot_id":                 slotID,
		"provider_credentials":    providerEvidence,
		"signing_credential":      map[string]any{"key": signing.Key, "source": signing.Source, "observation_token": signing.ObservationToken()},
	}
	if pair.Parent.Kind == channelnative.TransportDeploymentRegistration {
		intent["transport_parent"] = pair.Parent
		intent["deployment_admission"] = pair.DeploymentAdmission.Diagnostic()
	}
	if pair.ActivationSource == channelonboarding.ActivationSourceRegistered {
		intent["account_holder"] = pair.AccountHolder
	}
	raw, err := canonicaljson.Bytes(intent)
	if err != nil {
		return "", err
	}
	return runtimeeffects.Fingerprint(raw), nil
}

func candidateCredentials(candidate admittedPair) map[string]any {
	out := make(map[string]any, len(candidate.provider)+1)
	for logical, snapshot := range candidate.provider {
		out[logical] = snapshot.CredentialValue()
	}
	out[candidate.pair.Registration.SigningCredential()] = candidate.signing.CredentialValue()
	return out
}

func candidateCredentialObservationTokens(candidate admittedPair) map[string]string {
	out := make(map[string]string, len(candidate.provider)+1)
	for _, snapshot := range candidate.provider {
		out[snapshot.Key] = snapshot.ObservationToken()
	}
	out[candidate.signing.Key] = candidate.signing.ObservationToken()
	return out
}

func serveRegistrationAuthority(startup runtimestartupownership.GrantEvidence, intentID string, posture executionposture.Posture, now time.Time, pair RegistrationPair) runtimeeffects.Authority {
	coordinate := pair.OnboardingCoordinate.Normalized()
	return runtimeeffects.Authority{
		Kind: runtimeeffects.AuthorityServeRegistration, ID: strings.TrimSpace(intentID),
		ExecutionOwner: startup.ProcessOwnerID, LeaseExpiresAt: now.UTC().Add(5 * time.Minute), FenceGeneration: startup.RuntimeGeneration,
		ExecutionMode: runtimeeffects.ExecutionMode(posture.RootMode()),
		ServeRegistration: runtimeeffects.ServeRegistrationAuthority{
			Parent:   pair.Parent,
			IntentID: strings.TrimSpace(intentID), StartupAuthorityID: startup.GrantID, StartupStateVersion: startup.StateVersion,
			OnboardingOperationID: strings.TrimSpace(pair.OnboardingOperationID), OnboardingRevision: pair.OnboardingRevision,
			BundleHash: coordinate.BundleHash, BundleIdentity: coordinate.BundleIdentity,
			PackInventoryGeneration: coordinate.PackInventoryGeneration, RuntimeInstanceID: coordinate.RuntimeInstanceID,
			ContextPublicationGeneration: coordinate.ContextPublicationGeneration, PlanGeneration: coordinate.PlanGeneration,
		},
	}
}
