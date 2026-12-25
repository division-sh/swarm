package publicingress

import (
	"context"
	"crypto/subtle"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
)

const (
	RenewalInterval = 30 * time.Second
	EvidenceTTL     = 90 * time.Second
)

type ExposureEvidence struct {
	GenerationID       string    `json:"generation_id"`
	Mode               string    `json:"mode"`
	PublicOrigin       string    `json:"public_origin"`
	ListenAddress      string    `json:"listen_address"`
	StartupAuthorityID string    `json:"startup_authority_id"`
	ObservedAt         time.Time `json:"observed_at"`
	ExpiresAt          time.Time `json:"expires_at"`
	Failure            string    `json:"failure,omitempty"`
	CertificateExpiry  time.Time `json:"-"`
}

type RegistrationEvidence struct {
	BindingID                   string    `json:"binding_id"`
	Target                      string    `json:"target"`
	Provider                    string    `json:"provider"`
	Alias                       string    `json:"alias"`
	IntentID                    string    `json:"intent_id"`
	SlotID                      string    `json:"slot_id"`
	CallbackURL                 string    `json:"callback_url"`
	StartupAuthorityID          string    `json:"startup_authority_id"`
	Phase                       string    `json:"phase"`
	Applied                     bool      `json:"applied"`
	CallbackMatched             bool      `json:"callback_matched"`
	ObservedAt                  time.Time `json:"observed_at"`
	ExpiresAt                   time.Time `json:"expires_at"`
	Failure                     string    `json:"failure,omitempty"`
	ChannelActivationGeneration string    `json:"channel_activation_generation,omitempty"`
}

type Snapshot struct {
	RuntimeReady         bool                   `json:"runtime_ready"`
	PublicIngressEnabled bool                   `json:"public_ingress_enabled"`
	PublicIngressReady   bool                   `json:"public_ingress_ready"`
	Ready                bool                   `json:"ready"`
	Exposure             *ExposureEvidence      `json:"exposure,omitempty"`
	Registrations        []RegistrationEvidence `json:"registrations,omitempty"`
	Failure              string                 `json:"failure,omitempty"`
	Display              DisplayEvidence        `json:"-"`
}

type DisplayEvidence struct {
	Revision                                          uint64
	Sampled                                           time.Time
	RouteProved, SelectionKnown, RegistrationsCurrent bool
	RouteReason                                       string
}

type ChannelRegistrationCurrentness struct {
	Exposure             *ExposureEvidence                             `json:"exposure,omitempty"`
	Registration         RegistrationEvidence                          `json:"registration"`
	ActivationGeneration channelonboarding.ChannelActivationGeneration `json:"-"`
	Current              bool                                          `json:"current"`
}

// registrationProcessSnapshot is replaced as one value. Its maps and states
// are cloned before publication so readers never observe partial selection,
// replacement, or revocation.
type registrationProcessSnapshot struct {
	revision         uint64
	exposureRevision uint64
	exposure         *ExposureEvidence
	registrations    map[string]registrationState
	routes           map[string]struct{}
	failure          string
	routeReason      string

	selectionFor, exposureGeneration string
}

type RegistrationSnapshotOwner struct {
	mu       sync.RWMutex
	snapshot registrationProcessSnapshot
}

func newRegistrationSnapshotOwner() *RegistrationSnapshotOwner {
	return &RegistrationSnapshotOwner{snapshot: registrationProcessSnapshot{
		registrations: map[string]registrationState{},
		routes:        map[string]struct{}{},
	}}
}

func (o *RegistrationSnapshotOwner) capture() registrationProcessSnapshot {
	if o == nil {
		return registrationProcessSnapshot{registrations: map[string]registrationState{}, routes: map[string]struct{}{}}
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	return cloneRegistrationProcessSnapshot(o.snapshot)
}

func (o *RegistrationSnapshotOwner) currentRevision(revision uint64) bool {
	if o == nil {
		return false
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.snapshot.revision == revision
}

func (o *RegistrationSnapshotOwner) captureExposure() (*ExposureEvidence, uint64) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if o.snapshot.exposure == nil {
		return nil, o.snapshot.exposureRevision
	}
	exposure := *o.snapshot.exposure
	return &exposure, o.snapshot.exposureRevision
}

func (o *RegistrationSnapshotOwner) currentExposureRevision(revision uint64) bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.snapshot.exposureRevision == revision
}

func (o *RegistrationSnapshotOwner) mutate(change func(*registrationProcessSnapshot)) {
	if o == nil {
		return
	}
	o.mu.Lock()
	next := cloneRegistrationProcessSnapshot(o.snapshot)
	change(&next)
	if !sameIngressFacts(o.snapshot, next) {
		next.revision++
	}
	o.snapshot = next
	o.mu.Unlock()
}

// A renewal that only observes the same facts again is no change for a post
// under way. Whatever is not known to be the same counts as a change.
func sameIngressFacts(left, right registrationProcessSnapshot) bool {
	return left.exposureRevision == right.exposureRevision && left.failure == right.failure && left.routeReason == right.routeReason &&
		left.selectionFor == right.selectionFor && left.exposureGeneration == right.exposureGeneration &&
		maps.Equal(left.routes, right.routes) && maps.EqualFunc(left.registrations, right.registrations, sameSettledRegistration)
}

func sameExposure(left *ExposureEvidence, right ExposureEvidence) bool {
	if left == nil {
		return false
	}
	prior := *left
	prior.ObservedAt, prior.ExpiresAt, prior.CertificateExpiry = right.ObservedAt, right.ExpiresAt, right.CertificateExpiry
	return prior == right
}

// An outcome kept after its registration was withdrawn stays the same evidence.
func sameSettledRegistration(left, right registrationState) bool {
	if left.Attempt != nil || right.Attempt != nil || left.LastVerified == nil && left.Terminal == nil {
		return false
	}
	return left.Phase == right.Phase && left.Failure == right.Failure && left.SelectedBase == right.SelectedBase &&
		left.SelectionSlotID == right.SelectionSlotID && left.Pair.Parent == right.Pair.Parent &&
		left.Pair.DeploymentAdmission.Diagnostic() == right.Pair.DeploymentAdmission.Diagnostic() &&
		sameRegistrationSelection(left.Pair, right.Pair) &&
		sameRegistrationIntent(left.LastVerified, right.LastVerified) && sameRegistrationIntent(left.Terminal, right.Terminal)
}

func sameRegistrationIntent(left, right *registrationIntent) bool {
	if left == nil || right == nil {
		return left == right
	}
	prior := *left
	prior.ObservedAt, prior.ExpiresAt, prior.Authority.LeaseExpiresAt = right.ObservedAt, right.ExpiresAt, right.Authority.LeaseExpiresAt
	return reflect.DeepEqual(prior, *right)
}

func (o *RegistrationSnapshotOwner) setExposure(evidence ExposureEvidence) {
	o.mutate(func(next *registrationProcessSnapshot) {
		if !sameExposure(next.exposure, evidence) {
			next.exposureRevision++
		}
		copy := evidence
		next.exposure = &copy
		next.exposureGeneration = evidence.GenerationID
		next.failure = strings.TrimSpace(evidence.Failure)
		next.routeReason = ""
	})
}

func (o *RegistrationSnapshotOwner) revokeExposure(cause, reason string) {
	o.mutate(func(next *registrationProcessSnapshot) {
		next.exposureRevision++
		next.exposure = nil
		next.failure = strings.TrimSpace(cause)
		next.routeReason = reason
	})
}

func (o *RegistrationSnapshotOwner) replaceSelected(pairs []admittedPair, generation string) {
	o.mutate(func(next *registrationProcessSnapshot) {
		next.selectionFor = generation
		selected := make(map[string]registrationState, len(pairs))
		routes := make(map[string]struct{}, len(pairs))
		for _, candidate := range pairs {
			pair := candidate.pair
			key := admittedPairKey(candidate)
			state := registrationState{Pair: pair, SelectionSlotID: candidate.slotID, Phase: registrationPhaseNoAttempt}
			if prior, ok := next.registrations[key]; ok {
				state = cloneRegistrationState(prior)
				state.Pair = pair
				state.SelectionSlotID = candidate.slotID
				if !sameRegistrationSelection(prior.Pair, pair) {
					state.SelectedBase = ""
					state.Failure = "provider registration selection changed and is pending reconciliation"
				}
			}
			selected[key] = state
			routes[registrationRouteKey(pair.Target.Alias, pair.Target.Provider)] = struct{}{}
		}
		for key, prior := range next.registrations {
			if _, remains := selected[key]; remains || !prior.unsettled() {
				continue
			}
			prior.SelectedBase = ""
			if prior.Failure == "" {
				prior.Failure = "provider registration withdrawn with unresolved outcome"
			}
			selected[key] = prior
		}
		next.registrations = selected
		next.routes = routes
	})
}

func (o *RegistrationSnapshotOwner) recordAdmissionFailure(pair RegistrationPair, failure string) {
	o.mutate(func(next *registrationProcessSnapshot) {
		semanticKey := pairSemanticKey(pair)
		if semanticKey == "" {
			return
		}
		key := ""
		hasSemanticSelection := false
		for candidateKey, candidate := range next.registrations {
			if pairSemanticKey(candidate.Pair) != semanticKey {
				continue
			}
			hasSemanticSelection = true
			// An account registered to the deployment has no coordinate; it keeps its verified state until that expires.
			if pair.OnboardingCoordinate.Validate() == nil && sameRegistrationSelection(candidate.Pair, pair) {
				key = candidateKey
				break
			}
		}
		if key == "" && hasSemanticSelection {
			return
		}
		state, selected := next.registrations[key]
		if !selected {
			key = pairAuthorityKey(pair)
			if key == "" {
				return
			}
			state = registrationState{Pair: pair, Phase: registrationPhaseNoAttempt}
		}
		state.Failure = strings.TrimSpace(failure)
		next.registrations[key] = state
		next.routes[registrationRouteKey(pair.Target.Alias, pair.Target.Provider)] = struct{}{}
	})
}

func sameRegistrationSelection(left, right RegistrationPair) bool {
	return left.BindingID == right.BindingID &&
		left.ActivationSource == right.ActivationSource && left.OperatorAccount == right.OperatorAccount && left.AccountHolder == right.AccountHolder &&
		left.OnboardingOperationID == right.OnboardingOperationID &&
		left.PlanGeneration.Diagnostic() == right.PlanGeneration.Diagnostic() &&
		left.ChannelActivationGeneration.Diagnostic() == right.ChannelActivationGeneration.Diagnostic() &&
		left.OnboardingRevision == right.OnboardingRevision &&
		left.ActivationRevision == right.ActivationRevision &&
		left.OnboardingCoordinate.Normalized() == right.OnboardingCoordinate.Normalized() &&
		strings.TrimSpace(left.PrebindingOperationID) == strings.TrimSpace(right.PrebindingOperationID) &&
		maps.Equal(left.CredentialKeys, right.CredentialKeys) &&
		slices.Equal(left.CredentialAdmissions, right.CredentialAdmissions) &&
		left.Target.Selector == right.Target.Selector &&
		left.Target.BundleHash == right.Target.BundleHash &&
		left.Target.FlowPath == right.Target.FlowPath &&
		left.Target.Alias == right.Target.Alias &&
		left.Target.Provider == right.Target.Provider &&
		left.Target.AdmissionPlanGeneration.Diagnostic() == right.Target.AdmissionPlanGeneration.Diagnostic() &&
		left.Target.SigningCredentialKey == right.Target.SigningCredentialKey &&
		left.Target.RegisteredOperationID == right.Target.RegisteredOperationID
}

func (o *RegistrationSnapshotOwner) state(key string) (registrationState, bool) {
	snapshot := o.capture()
	state, ok := snapshot.registrations[strings.TrimSpace(key)]
	return cloneRegistrationState(state), ok
}

func (o *RegistrationSnapshotOwner) publishState(key string, state registrationState) {
	o.mutate(func(next *registrationProcessSnapshot) {
		if _, selected := next.registrations[strings.TrimSpace(key)]; !selected {
			return
		}
		next.registrations[strings.TrimSpace(key)] = cloneRegistrationState(state)
	})
}

func (o *RegistrationSnapshotOwner) routeSelected(alias, provider string) bool {
	snapshot := o.capture()
	_, ok := snapshot.routes[registrationRouteKey(alias, provider)]
	return ok
}

func cloneRegistrationProcessSnapshot(source registrationProcessSnapshot) registrationProcessSnapshot {
	out := registrationProcessSnapshot{
		revision:         source.revision,
		exposureRevision: source.exposureRevision,
		registrations:    make(map[string]registrationState, len(source.registrations)),
		routes:           make(map[string]struct{}, len(source.routes)),
		failure:          source.failure,
		routeReason:      source.routeReason,

		selectionFor: source.selectionFor, exposureGeneration: source.exposureGeneration,
	}
	if source.exposure != nil {
		copy := *source.exposure
		out.exposure = &copy
	}
	for key, state := range source.registrations {
		out.registrations[key] = cloneRegistrationState(state)
	}
	for route := range source.routes {
		out.routes[route] = struct{}{}
	}
	return out
}

type ReadinessOwner struct {
	mu                                 sync.RWMutex
	runtimeReady                       bool
	runtimeFailed                      bool
	enabled                            bool
	registration                       *RegistrationSnapshotOwner
	startupCurrent                     func(context.Context, string) (bool, error)
	credentialObservationTokensCurrent func(context.Context, map[string]string) (bool, error)
	effectAuthorityCurrent             func(context.Context, runtimeeffects.Authority) (bool, error)
	selectionCurrent                   func(context.Context, RegistrationPair) (bool, error)
}

func NewReadinessOwner(enabled bool) *ReadinessOwner {
	return &ReadinessOwner{enabled: enabled, registration: newRegistrationSnapshotOwner()}
}

func (o *ReadinessOwner) Store(ready bool) {
	o.SetRuntimeReady(ready)
}

func (o *ReadinessOwner) SetRuntimeReady(ready bool) bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.runtimeReady = ready && !o.runtimeFailed
	return o.runtimeReady
}

func (o *ReadinessOwner) MarkRuntimeFailed() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.runtimeFailed, o.runtimeReady = true, false
}

func (o *ReadinessOwner) RuntimeFailed() bool {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.runtimeFailed
}

func (o *ReadinessOwner) Load() bool {
	return o.Snapshot(time.Now().UTC()).Ready
}

func (o *ReadinessOwner) RuntimeLoad() bool {
	if o == nil {
		return false
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.runtimeReady
}

func (o *ReadinessOwner) SetCurrentnessChecks(
	startup func(context.Context, string) (bool, error),
	credentials func(context.Context, map[string]string) (bool, error),
	effect func(context.Context, runtimeeffects.Authority) (bool, error),
) {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.startupCurrent = startup
	o.credentialObservationTokensCurrent = credentials
	o.effectAuthorityCurrent = effect
	o.mu.Unlock()
}

func (o *ReadinessOwner) SetExposure(evidence ExposureEvidence) {
	if o != nil {
		o.registration.setExposure(evidence)
	}
}

func (o *ReadinessOwner) RevokeExposure(cause string) {
	if o != nil {
		o.registration.revokeExposure(cause, "")
	}
}

type evaluatedRegistrationSnapshot struct {
	snapshot      registrationProcessSnapshot
	output        Snapshot
	current       map[string]bool
	exposureReady bool
}

func (o *ReadinessOwner) evaluate(ctx context.Context, now time.Time) evaluatedRegistrationSnapshot {
	if o == nil {
		return evaluatedRegistrationSnapshot{}
	}
	sampled := now
	now = now.UTC()
	o.mu.RLock()
	output := Snapshot{RuntimeReady: o.runtimeReady, PublicIngressEnabled: o.enabled}
	credentialsCurrent := o.credentialObservationTokensCurrent
	effectCurrent := o.effectAuthorityCurrent
	selectionCurrent := o.selectionCurrent
	o.mu.RUnlock()

	process := o.registration.capture()
	output.Failure = process.failure
	var exposure *ExposureEvidence
	if process.exposure != nil {
		copy := *process.exposure
		output.Exposure = &copy
		exposure = &copy
	}
	exposureReady, exposureFailure := o.exposureCurrentness(ctx, now, output.PublicIngressEnabled, exposure)
	if exposureFailure != "" {
		output.Failure = exposureFailure
	}

	keys := make([]string, 0, len(process.registrations))
	for key := range process.registrations {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	registrationsReady := true
	currentByKey := make(map[string]bool, len(keys))
	for _, key := range keys {
		state := process.registrations[key]
		current, failure := registrationStateCurrent(ctx, now, state, process.exposure, exposureReady, credentialsCurrent, effectCurrent)
		if current {
			current, failure = registrationSelectionCurrent(ctx, state.Pair, selectionCurrent)
		}
		currentByKey[key] = current
		if !current {
			registrationsReady = false
		}
		evidence := state.evidence(current)
		if evidence.Failure == "" {
			evidence.Failure = failure
		}
		if output.Failure == "" && evidence.Failure != "" {
			output.Failure = evidence.Failure
		}
		output.Registrations = append(output.Registrations, evidence)
	}
	coherent := o.registration.currentRevision(process.revision)
	if !coherent {
		exposureReady = false
		registrationsReady = false
		output.Failure = "public ingress registration snapshot changed during currentness evaluation"
		for key := range currentByKey {
			currentByKey[key] = false
		}
	}
	output.PublicIngressReady = exposureReady && registrationsReady
	output.Ready = output.RuntimeReady && output.PublicIngressReady
	output.Display = DisplayEvidence{Revision: process.revision, Sampled: sampled, RouteProved: exposureReady && exposure != nil,
		SelectionKnown:       coherent && process.selectionFor != "" && process.selectionFor == process.exposureGeneration,
		RegistrationsCurrent: registrationsReady, RouteReason: process.routeReason}
	return evaluatedRegistrationSnapshot{snapshot: process, output: output, current: currentByKey, exposureReady: exposureReady}
}

func (o *ReadinessOwner) exposureCurrentness(ctx context.Context, now time.Time, enabled bool, exposure *ExposureEvidence) (bool, string) {
	o.mu.RLock()
	startupCurrent := o.startupCurrent
	o.mu.RUnlock()
	ready := !enabled
	if exposure != nil {
		ready = exposure.Failure == "" && now.Before(exposure.ExpiresAt)
	}
	if ready && exposure != nil && startupCurrent != nil {
		current, err := startupCurrent(ctx, exposure.StartupAuthorityID)
		if err != nil {
			return false, err.Error()
		}
		if !current {
			return false, "public ingress startup authority is no longer current"
		}
	}
	return ready, ""
}

// Exposure-only readers share the policy above without observing registrations
// or coupling an author request to unrelated registration snapshot changes.
func (o *ReadinessOwner) exposureCurrent(ctx context.Context, now time.Time) bool {
	if o == nil || o.registration == nil {
		return false
	}
	o.mu.RLock()
	enabled := o.enabled
	o.mu.RUnlock()
	exposure, revision := o.registration.captureExposure()
	current, _ := o.exposureCurrentness(ctx, now.UTC(), enabled, exposure)
	return enabled && exposure != nil && current && o.registration.currentExposureRevision(revision)
}

func registrationSelectionCurrent(ctx context.Context, pair RegistrationPair, selectionCurrent func(context.Context, RegistrationPair) (bool, error)) (bool, string) {
	if selectionCurrent == nil {
		return true, ""
	}
	selected, err := selectionCurrent(ctx, pair)
	if err != nil {
		return false, err.Error()
	}
	if !selected {
		return false, "provider registration onboarding admission is no longer current"
	}
	return true, ""
}

func registrationStateCurrent(
	ctx context.Context,
	now time.Time,
	state registrationState,
	exposure *ExposureEvidence,
	exposureReady bool,
	credentialsCurrent func(context.Context, map[string]string) (bool, error),
	effectCurrent func(context.Context, runtimeeffects.Authority) (bool, error),
) (bool, string) {
	if state.Failure != "" {
		return false, state.Failure
	}
	if !exposureReady || exposure == nil {
		return false, "public exposure is not current"
	}
	if state.Phase != registrationPhaseVerified || state.LastVerified == nil || state.SelectedBase == "" || state.LastVerified.BaseFingerprint != state.SelectedBase {
		return false, "provider registration is not verified"
	}
	intent := state.LastVerified
	if intent.ExposureGenerationID != exposure.GenerationID || intent.Authority.ServeRegistration.StartupAuthorityID != exposure.StartupAuthorityID {
		return false, "provider registration exposure or startup authority is no longer current"
	}
	if !now.Before(intent.ExpiresAt) {
		return false, "provider registration evidence expired"
	}
	if credentialsCurrent != nil {
		current, err := credentialsCurrent(ctx, intent.CredentialObservationTokens)
		if err != nil {
			return false, err.Error()
		}
		if !current {
			return false, "public ingress credential snapshots are no longer current"
		}
	}
	if effectCurrent != nil {
		current, err := effectCurrent(ctx, intent.Authority)
		if err != nil {
			return false, err.Error()
		}
		if !current {
			return false, "provider registration effect authority is no longer current"
		}
	}
	return true, ""
}

func (o *ReadinessOwner) Snapshot(now time.Time) Snapshot {
	return o.snapshot(context.Background(), now)
}

func (o *ReadinessOwner) snapshot(ctx context.Context, now time.Time) Snapshot {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return o.evaluate(ctx, now).output
}

func (o *ReadinessOwner) DisplayCurrent(revision uint64) bool {
	return o != nil && o.registration.currentRevision(revision)
}

// ChannelRegistrationCurrent resolves one exact connected-channel
// registration from the same evaluated snapshot used by ingress readiness.
func (o *ReadinessOwner) ChannelRegistrationCurrent(ctx context.Context, now time.Time, bindingID, target, provider string) (ChannelRegistrationCurrentness, bool) {
	return o.channelRegistrationCurrent(ctx, now, channelRegistrationSelector{
		bindingID: strings.TrimSpace(bindingID), target: strings.TrimSpace(target), provider: strings.TrimSpace(provider),
	})
}

// RegisteredAccountCurrent reads the deployment registration if it replaced
// the flow binding, without treating either registration as current by identity alone.
func (o *ReadinessOwner) RegisteredAccountCurrent(ctx context.Context, now time.Time, op channelonboarding.Operation, bindingID, target string) (ChannelRegistrationCurrentness, bool) {
	return o.channelRegistrationCurrent(ctx, now, channelRegistrationSelector{
		bindingID: bindingID, target: target, provider: op.Provider, operation: &op,
	})
}

type channelRegistrationSelector struct {
	bindingID, target, provider string
	operation                   *channelonboarding.Operation
}

func (s channelRegistrationSelector) matches(pair RegistrationPair) bool {
	if pair.Target.Provider != s.provider {
		return false
	}
	if op := s.operation; op != nil {
		if op.OperationID == "" || pair.OnboardingOperationID != op.OperationID || pair.OperatorAccount != op.AccountReference {
			return false
		}
		if pair.Parent.Kind == channelnative.TransportDeploymentRegistration {
			return pair.Parent.ID == op.OperationID && pair.Parent.Revision == op.Revision
		}
	}
	return pair.BindingID == s.bindingID && pair.Target.Selector == s.target
}

func (o *ReadinessOwner) channelRegistrationCurrent(ctx context.Context, now time.Time, selector channelRegistrationSelector) (ChannelRegistrationCurrentness, bool) {
	if o == nil {
		return ChannelRegistrationCurrentness{}, false
	}
	evaluated := o.evaluate(ctx, now)
	var result ChannelRegistrationCurrentness
	found := false
	for key, state := range evaluated.snapshot.registrations {
		if !selector.matches(state.Pair) {
			continue
		}
		deployment := state.Pair.Parent.Kind == channelnative.TransportDeploymentRegistration &&
			state.Pair.Parent.Validate() == nil && state.Pair.Parent.ID == state.Pair.Target.RegisteredOperationID
		if !state.Pair.ChannelActivationGeneration.Valid() && !deployment {
			continue
		}
		if found {
			return ChannelRegistrationCurrentness{}, false
		}
		found = true
		result.Registration = state.evidence(evaluated.current[key])
		result.ActivationGeneration = state.Pair.ChannelActivationGeneration
		result.Current = evaluated.current[key]
	}
	if !found {
		return ChannelRegistrationCurrentness{}, false
	}
	if evaluated.output.Exposure != nil {
		copy := *evaluated.output.Exposure
		result.Exposure = &copy
	}
	return result, o.registration.currentRevision(evaluated.snapshot.revision)
}

func (o *ReadinessOwner) DeploymentRegistrationCurrent(ctx context.Context, now time.Time, parent channelnative.TransportParent) (ChannelRegistrationCurrentness, bool) {
	if o == nil || parent.Kind != channelnative.TransportDeploymentRegistration || parent.Validate() != nil {
		return ChannelRegistrationCurrentness{}, false
	}
	evaluated := o.evaluate(ctx, now)
	var result ChannelRegistrationCurrentness
	found := false
	for key, state := range evaluated.snapshot.registrations {
		if state.Pair.Parent != parent {
			continue
		}
		if found {
			return ChannelRegistrationCurrentness{}, false
		}
		found = true
		result.Registration, result.Current = state.evidence(evaluated.current[key]), evaluated.current[key]
	}
	return result, found && o.registration.currentRevision(evaluated.snapshot.revision)
}

func (o *ReadinessOwner) CallbackCurrent(ctx context.Context, now time.Time, alias, provider, token string) bool {
	_, current := o.CallbackTargetCurrent(ctx, now, alias, provider, token)
	return current
}

// CallbackTargetCurrent returns the exact selected registration target only
// when the callback token and every registration currentness fence still hold.
func (o *ReadinessOwner) CallbackTargetCurrent(ctx context.Context, now time.Time, alias, provider, token string) (RegistrationTarget, bool) {
	if o == nil {
		return RegistrationTarget{}, false
	}
	evaluated := o.evaluate(ctx, now)
	provider = strings.TrimSpace(provider)
	token = strings.TrimSpace(token)
	var selected RegistrationTarget
	found := false
	for key, state := range evaluated.snapshot.registrations {
		if !evaluated.current[key] || state.Pair.Target.Alias != alias || state.Pair.Target.Provider != provider || state.LastVerified == nil {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(state.LastVerified.CallbackToken), []byte(token)) == 1 {
			if found {
				return RegistrationTarget{}, false
			}
			selected = state.Pair.Target
			found = true
		}
	}
	if !found || !o.registration.currentRevision(evaluated.snapshot.revision) {
		return RegistrationTarget{}, false
	}
	return selected, true
}
