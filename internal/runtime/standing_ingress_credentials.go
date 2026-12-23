package runtime

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimerunlifecycle "github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

type standingBindingCredentials struct {
	alias                string
	plan                 providertriggers.InboundAdmissionPlan
	enabled              bool
	blockReason          runtimerunlifecycle.StandingBindingBlockReason
	operationID          string
	recoveryCommand      string
	signingKey           string
	credentialKeys       []string
	admissions           []channelonboarding.CredentialAdmission
	missing              []string
	sessionOperation     *channelonboarding.Operation
	registeredOperations []channelonboarding.Operation
	registeredOnly       bool
	registered           *registeredStandingCredential
}

type standingCredentialAdmission struct {
	declarations []StandingTargetDeclaration
	bindings     map[string]standingBindingCredentials
	projection   *runtimecredentials.SecretBindingProjection
}

type StandingIngressIneligibility struct {
	SourcePath          string
	FlowPath            string
	Provider            string
	MissingCredentials  []string
	BlockReason         runtimerunlifecycle.StandingBindingBlockReason
	RecoveryOperationID string
	RecoveryCommand     string
}

type standingIngressReadback struct {
	subject        packs.Subject
	observeSigning bool
}

// CredentialSources projects construction observations and frozen standing
// bindings; readback never re-resolves a credential or refreshes admission.
func (rt *Runtime) CredentialSources() []runtimecredentials.SourceFact {
	rt.standingCredentialMu.Lock()
	defer rt.standingCredentialMu.Unlock()
	facts := append([]runtimecredentials.SourceFact(nil), rt.bootCredentialSources...)
	if admission := rt.standingCredentialAdmission; admission != nil {
		facts = append(facts, admission.projection.SourceFacts()...)
	}
	return facts
}

func (rt *Runtime) ineligibleStandingCapabilitySubjects() (map[string]standingIngressReadback, error) {
	out := map[string]standingIngressReadback{}
	rt.standingCredentialMu.Lock()
	defer rt.standingCredentialMu.Unlock()
	admission := rt.standingCredentialAdmission
	if admission == nil {
		return out, nil
	}
	for _, declaration := range admission.declarations {
		for _, binding := range declaration.Ingress {
			credential := admission.bindings[standingIngressSelector(declaration.FlowPath, binding.Provider)]
			if credential.enabled {
				continue
			}
			signingKey := credential.signingKey
			observe := signingKey != "" || !binding.AdmissionPlan.RequiresSecret()
			if !observe {
				// This is an unevaluated declaration requirement, not an observed
				// default credential or replacement for the cleared admission.
				signingKey = binding.SigningSecret
			}
			subject, err := binding.AdmissionPlan.EffectiveCapabilitySubject(providertriggers.EffectiveSubjectRequest{
				BundleHash: rt.Options.SourceArtifactFact.BundleHash(), FlowPath: declaration.FlowPath, Alias: declaration.Alias,
				SigningSecret: signingKey, SourcePath: declaration.SourcePath,
			})
			if err != nil {
				return nil, err
			}
			enabled := false
			subject.Status = ""
			subject.TriggerAdmission.BindingEnabled = &enabled
			subject.TriggerAdmission.BindingBlockReason = string(credential.blockReason)
			if credential.blockReason == runtimerunlifecycle.StandingBindingRecoveryRequired {
				subject.TriggerAdmission.RecoveryOperationID = credential.operationID
				subject.TriggerAdmission.RecoveryCommand = credential.recoveryCommand
			}
			normalized, err := packs.NormalizeSubjects([]packs.Subject{subject})
			if err != nil {
				return nil, err
			}
			out[subject.ID] = standingIngressReadback{subject: normalized[0], observeSigning: observe}
		}
	}
	return out, nil
}

// Diagnostics consume the frozen admission, not fresh presence as authority.
func (rt *Runtime) IneligibleStandingIngress() ([]StandingIngressIneligibility, error) {
	admission, err := rt.standingCredentials(context.Background())
	if err != nil {
		return nil, err
	}
	var out []StandingIngressIneligibility
	for _, declaration := range admission.declarations {
		for _, binding := range declaration.Ingress {
			credentials := admission.bindings[standingIngressSelector(declaration.FlowPath, binding.Provider)]
			if credentials.enabled {
				continue
			}
			out = append(out, StandingIngressIneligibility{SourcePath: declaration.SourcePath, FlowPath: declaration.FlowPath,
				Provider: binding.Provider, MissingCredentials: append([]string(nil), credentials.missing...),
				BlockReason: credentials.blockReason, RecoveryOperationID: credentials.operationID, RecoveryCommand: credentials.recoveryCommand})
		}
	}
	return out, nil
}

// Read the plan's existing admission; absence is not a disabled binding.
func (rt *Runtime) StandingIngressEnabled(selector string) (bool, error) {
	rt.standingCredentialMu.Lock()
	defer rt.standingCredentialMu.Unlock()
	if rt.standingCredentialAdmission == nil {
		return false, fmt.Errorf("standing ingress admission has not been computed")
	}
	binding, found := rt.standingCredentialAdmission.bindings[selector]
	if !found {
		return false, fmt.Errorf("standing ingress admission has no selector %q", selector)
	}
	return binding.enabled, nil
}

func standingIngressSelector(flowPath, provider string) string {
	return "ingress:" + flowPath + ":" + provider
}

// Freeze one deployment decision. Readback never reprovisions or promotes it;
// only a new runtime or the explicit channel credential-admission boundary does.
func (rt *Runtime) standingCredentials(ctx context.Context) (*standingCredentialAdmission, error) {
	rt.standingCredentialMu.Lock()
	defer rt.standingCredentialMu.Unlock()
	if rt.standingCredentialAdmission != nil {
		return rt.standingCredentialAdmission, nil
	}
	admission, err := rt.observeStandingCredentials(ctx)
	if err != nil {
		return nil, err
	}
	rt.standingCredentialAdmission = admission
	return admission, nil
}

func (rt *Runtime) observeStandingCredentials(ctx context.Context) (*standingCredentialAdmission, error) {
	source := rt.Options.WorkflowModule.SemanticSource()
	declarations, err := ResolveStandingTargetDeclarations(source, rt.Options.ProviderTriggerCatalog)
	if err != nil {
		return nil, err
	}
	declarations = selectStandingClockBindings(declarations, rt.Options.EnableDeclaredClockBinding)
	admission := &standingCredentialAdmission{declarations: declarations, bindings: map[string]standingBindingCredentials{}}
	var owner *runtimecredentials.SnapshotOwner
	if rt.Options.ProviderCredentials != nil {
		owner, err = runtimecredentials.NewSnapshotOwner(rt.Options.ProviderCredentials)
		if err != nil {
			return nil, fmt.Errorf("standing ingress credential owner: %w", err)
		}
	}
	admission.projection = owner.BeginSecretBindingProjection()
	learned, err := rt.currentStandingCredentialAdmissions(ctx)
	if err != nil {
		return nil, err
	}
	for _, declaration := range declarations {
		for _, binding := range declaration.Ingress {
			selector := standingIngressSelector(declaration.FlowPath, binding.Provider)
			result, err := rt.observeStandingBindingCredentials(ctx, admission.projection, declaration, binding, learned)
			if err != nil {
				return nil, err
			}
			admission.bindings[selector] = result
		}
	}
	if err := admission.projection.ValidateCurrent(ctx); err != nil {
		return nil, err
	}
	if err := validateEnabledStandingAliases(admission); err != nil {
		return nil, err
	}
	return admission, nil
}

func validateEnabledStandingAliases(admission *standingCredentialAdmission) error {
	aliases := map[string]StandingTargetDeclaration{}
	for _, declaration := range admission.declarations {
		enabled := false
		for _, binding := range declaration.Ingress {
			enabled = enabled || admission.bindings[standingIngressSelector(declaration.FlowPath, binding.Provider)].enabled
		}
		if !enabled {
			continue
		}
		if previous, present := aliases[declaration.Alias]; present && previous.FlowPath != declaration.FlowPath {
			return fmt.Errorf("duplicate enabled ingress alias %q: flow %q (%s) and flow %q (%s)", declaration.Alias, previous.FlowPath, previous.SourcePath, declaration.FlowPath, declaration.SourcePath)
		}
		aliases[declaration.Alias] = declaration
	}
	return nil
}

func standingBindingCredentialRoles(bindings []packs.OutboundBindingPlan, selector string, binding StandingIngressBinding) (map[string]string, string, error) {
	keys := map[string]string{}
	if binding.AdmissionPlan.RequiresSecret() {
		keys["signing"] = binding.SigningSecret
	}
	signingRole := "signing"
	for _, outbound := range bindings {
		if outbound.RegistrationTarget() != selector {
			continue
		}
		registration, present := outbound.Registration()
		if !present {
			return nil, "", fmt.Errorf("channel binding %s selects registration without a compiled recipe", outbound.BindingID())
		}
		roleKeys := outbound.CredentialStoreKeys()
		keys = map[string]string{}
		signingRole = registration.SigningCredential()
		for _, role := range append(registration.ProviderCredentials(), signingRole) {
			key := strings.TrimSpace(roleKeys[role])
			if key == "" {
				return nil, "", fmt.Errorf("channel binding %s registration credential role %s has no exact key", outbound.BindingID(), role)
			}
			keys[role] = key
		}
	}
	return keys, signingRole, nil
}

func selectStandingCredentialRoles(bindings []packs.OutboundBindingPlan, selector string, binding StandingIngressBinding, learned map[string]standingLearnedCredentials) (map[string]string, string, error) {
	keys, signingRole, err := standingBindingCredentialRoles(bindings, selector, binding)
	if err != nil {
		return nil, "", err
	}
	if current, present := learned[selector]; present {
		keys = make(map[string]string, len(current.admissions))
		for _, credential := range current.admissions {
			keys[credential.Role] = credential.StoreKey
		}
		signingRole = current.signingRole
	}
	return keys, signingRole, nil
}

type UncheckedStandingAccount struct {
	Provider string `json:"provider"`
	Folder   string `json:"folder"`
}

// ReadStandingCredentialRequirements reads the selected project's keys, not
// credential values or permission to activate a binding. When registration can
// supply learned keys, retained must come from the selected store snapshot
// unless that store is known absent or fresh.
func ReadStandingCredentialRequirements(ctx context.Context, source semanticview.Source, plans []packs.SatisfactionPlan, bindings []packs.OutboundBindingPlan, retained channelonboarding.RetainedActivationReader, registered []channelonboarding.Operation) (map[string][]runtimecredentials.Requirement, []UncheckedStandingAccount, error) {
	declarations, err := ResolveStandingTargetDeclarations(source, nil)
	if err != nil {
		return nil, nil, err
	}
	bundle, _ := semanticview.Bundle(source)
	hash, err := runtimecontracts.BundleHash(bundle)
	if err != nil {
		return nil, nil, err
	}
	learned, err := readStandingCredentialAdmissions(ctx, retained, plans, source, hash)
	if err != nil {
		return nil, nil, err
	}
	out := map[string][]runtimecredentials.Requirement{}
	var unchecked []UncheckedStandingAccount
	for _, declaration := range declarations {
		for _, binding := range declaration.Ingress {
			selector := standingIngressSelector(declaration.FlowPath, binding.Provider)
			if hasDeploymentRegistration(plans, registered, declaration.FlowPath, binding.Provider) {
				unchecked = append(unchecked, UncheckedStandingAccount{Provider: binding.Provider, Folder: declaration.FlowPath})
				continue
			}
			if binding.AdmissionPlan.Transport() == packs.ChannelTransportSession {
				continue
			}
			keys, _, err := selectStandingCredentialRoles(bindings, selector, binding, learned)
			if err != nil {
				return nil, nil, err
			}
			for _, key := range keys {
				out[key] = append(out[key], runtimecredentials.Requirement{Kind: "channel", Name: selector})
			}
		}
	}
	sort.Slice(unchecked, func(i, j int) bool {
		if unchecked[i].Folder == unchecked[j].Folder {
			return unchecked[i].Provider < unchecked[j].Provider
		}
		return unchecked[i].Folder < unchecked[j].Folder
	})
	return out, unchecked, nil
}

func hasDeploymentRegistration(plans []packs.SatisfactionPlan, operations []channelonboarding.Operation, flow, provider string) bool {
	for _, op := range operations {
		if !op.DeploymentRegistration || op.Provider != provider {
			continue
		}
		for _, plan := range plans {
			if profile, ok := plan.OnboardingProfile(); ok && profile.Provider() == provider && plan.MatchesCapturedHolder(flow) {
				return true
			}
		}
	}
	return false
}

func (rt *Runtime) observeStandingBindingCredentials(ctx context.Context, projection *runtimecredentials.SecretBindingProjection, declaration StandingTargetDeclaration, binding StandingIngressBinding, learned map[string]standingLearnedCredentials) (standingBindingCredentials, error) {
	if binding.AdmissionPlan.Transport() == packs.ChannelTransportSession {
		return rt.observeStandingSessionBinding(ctx, declaration, binding)
	}
	selector := standingIngressSelector(declaration.FlowPath, binding.Provider)
	keys, signingRole, err := selectStandingCredentialRoles(rt.Options.DeclaredChannelPublication.Bindings(), selector, binding, learned)
	if err != nil {
		return standingBindingCredentials{}, err
	}
	sealed := map[string]channelonboarding.CredentialAdmission{}
	result := standingBindingCredentials{alias: declaration.Alias, plan: binding.AdmissionPlan, enabled: true, signingKey: binding.SigningSecret}
	if current, present := learned[selector]; present {
		result.admissions = append([]channelonboarding.CredentialAdmission(nil), current.admissions...)
		for _, credential := range current.admissions {
			sealed[credential.Role] = credential
		}
		result.operationID, result.recoveryCommand = current.operationID, current.recoveryCommand
		if current.awaitingAdmission {
			result.enabled, result.blockReason = false, runtimerunlifecycle.StandingBindingRecoveryRequired
			result.signingKey = ""
		}
	}
	roles := make([]string, 0, len(keys))
	for role := range keys {
		roles = append(roles, role)
	}
	sort.Strings(roles)
	for _, role := range roles {
		key := keys[role]
		result.credentialKeys = append(result.credentialKeys, key)
		credential, hasSeal := sealed[role]
		observed, current, err := observeStandingCredentialRole(ctx, projection, key, credential, hasSeal)
		if err != nil {
			return standingBindingCredentials{}, fmt.Errorf("%s %s credential %q: %w", declaration.SourcePath, selector, key, err)
		}
		if !current {
			result.enabled, result.blockReason = false, runtimerunlifecycle.StandingBindingRecoveryRequired
		}
		if !observed.Present {
			result.enabled = false
			if result.blockReason == "" {
				result.blockReason = runtimerunlifecycle.StandingBindingCredentialsAbsent
			}
			result.missing = append(result.missing, key)
		}
		if role == signingRole {
			result.signingKey = key
		}
	}
	return result, nil
}

func observeStandingCredentialRole(ctx context.Context, projection *runtimecredentials.SecretBindingProjection, key string, credential channelonboarding.CredentialAdmission, hasSeal bool) (runtimecredentials.AdmittedSnapshot, bool, error) {
	if hasSeal {
		return projection.ObserveAdmittedActivationCredential(ctx, runtimecredentials.ValueEvidence{Key: key, Seal: credential.ValueSeal}, credential.Receipt)
	}
	observed, err := projection.ObserveActivationCredential(ctx, key)
	return observed, true, err
}

type standingLearnedCredentials struct {
	admissions        []channelonboarding.CredentialAdmission
	signingRole       string
	operationID       string
	recoveryCommand   string
	awaitingAdmission bool
}

func (rt *Runtime) currentStandingCredentialAdmissions(ctx context.Context) (map[string]standingLearnedCredentials, error) {
	return readStandingCredentialAdmissions(ctx, rt.Options.ChannelOnboardingStore, rt.Options.ChannelPlans, rt.Options.WorkflowModule.SemanticSource(), rt.Options.SourceArtifactFact.BundleHash())
}

func readStandingCredentialAdmissions(ctx context.Context, store channelonboarding.RetainedActivationReader, plans []packs.SatisfactionPlan, source semanticview.Source, bundleHash string) (map[string]standingLearnedCredentials, error) {
	out := map[string]standingLearnedCredentials{}
	if store == nil {
		return out, nil
	}
	activations, err := store.ListCurrentConnectedChannelActivations(ctx)
	if err != nil {
		return nil, err
	}
	operations, err := store.ListChannelOnboardingOperations(ctx)
	if err != nil {
		return nil, err
	}
	if len(activations) == 0 && len(operations) == 0 {
		return out, nil
	}
	operationsByID := make(map[string]channelonboarding.Operation, len(operations))
	for _, operation := range operations {
		if _, duplicate := operationsByID[operation.OperationID]; duplicate {
			return nil, fmt.Errorf("learned ingress has competing operation owners %s", operation.OperationID)
		}
		operationsByID[operation.OperationID] = operation
	}
	bundle, ok := semanticview.Bundle(source)
	if !ok || bundle == nil || bundle.PackInventory == nil {
		return nil, fmt.Errorf("learned standing credentials require the exact admitted source inventory")
	}
	for _, plan := range plans {
		scope, present, err := admitStandingCredentialPlanScope(plan, bundleHash, bundle.PackInventory.Digest())
		if err != nil {
			return nil, err
		}
		if !present {
			continue
		}
		if err := scope.addCurrentActivations(activations, operationsByID, out); err != nil {
			return nil, err
		}
		if err := scope.addPendingOperations(operations, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

type standingCredentialPlanScope struct {
	provider    string
	identity    operatorchannel.InterfaceIdentity
	coordinate  channelonboarding.ChannelRuntimeContextCoordinate
	required    []string
	signingRole string
}

func (rt *Runtime) standingCredentialPlanScope(plan packs.SatisfactionPlan, inventory string) (standingCredentialPlanScope, bool, error) {
	return admitStandingCredentialPlanScope(plan, rt.Options.SourceArtifactFact.BundleHash(), inventory)
}

func admitStandingCredentialPlanScope(plan packs.SatisfactionPlan, bundleHash, inventory string) (standingCredentialPlanScope, bool, error) {
	profile, present := plan.OnboardingProfile()
	if !present || channelonboarding.ActivationPosture(profile.ActivationPosture()) != channelonboarding.ActivationWebhookRegistration {
		return standingCredentialPlanScope{}, false, nil
	}
	identity, err := plan.InterfaceIdentity()
	if err != nil {
		return standingCredentialPlanScope{}, false, err
	}
	generation, err := plan.Generation()
	if err != nil {
		return standingCredentialPlanScope{}, false, err
	}
	registration, present := plan.Registration()
	if !present {
		return standingCredentialPlanScope{}, false, fmt.Errorf("webhook channel plan has no compiled registration credential owner")
	}
	return standingCredentialPlanScope{provider: profile.Provider(), identity: identity,
		coordinate: channelonboarding.ChannelRuntimeContextCoordinate{BundleHash: bundleHash, PackInventoryGeneration: inventory, PlanGeneration: generation},
		required:   append(registration.ProviderCredentials(), registration.SigningCredential()), signingRole: registration.SigningCredential()}, true, nil
}

func (s standingCredentialPlanScope) matches(provider string, identity operatorchannel.InterfaceIdentity, coordinate channelonboarding.ChannelRuntimeContextCoordinate) bool {
	return provider == s.provider && identity.Normalized() == s.identity.Normalized() &&
		coordinate.BundleHash == s.coordinate.BundleHash && coordinate.PackInventoryGeneration == s.coordinate.PackInventoryGeneration && coordinate.PlanGeneration.Equal(s.coordinate.PlanGeneration)
}

func (s standingCredentialPlanScope) admit(admissions []channelonboarding.CredentialAdmission) (standingLearnedCredentials, error) {
	byRole := make(map[string]channelonboarding.CredentialAdmission, len(admissions))
	for _, credential := range admissions {
		if err := credential.Validate(); err != nil {
			return standingLearnedCredentials{}, err
		}
		if _, duplicate := byRole[credential.Role]; duplicate {
			return standingLearnedCredentials{}, fmt.Errorf("learned ingress has duplicate credential role %q", credential.Role)
		}
		byRole[credential.Role] = credential
	}
	if len(byRole) != len(s.required) {
		return standingLearnedCredentials{}, fmt.Errorf("learned ingress credential census contradicts its compiled registration")
	}
	for _, role := range s.required {
		if _, present := byRole[role]; !present {
			return standingLearnedCredentials{}, fmt.Errorf("learned ingress is missing compiled credential role %q", role)
		}
	}
	return standingLearnedCredentials{admissions: admissions, signingRole: s.signingRole}, nil
}

func (s standingCredentialPlanScope) addCurrentActivations(activations []channelonboarding.ConnectedChannelActivation, operations map[string]channelonboarding.Operation, out map[string]standingLearnedCredentials) error {
	for _, activation := range activations {
		if !s.matches(activation.Provider, activation.Interface, activation.Coordinate) {
			continue
		}
		if _, exists := out[activation.TargetSelector]; exists {
			return fmt.Errorf("ingress %s has competing learned credential owners", activation.TargetSelector)
		}
		admitted, err := s.admit(activation.CredentialAdmissions)
		if err != nil {
			return fmt.Errorf("ingress %s learned activation: %w", activation.TargetSelector, err)
		}
		operation, found := operations[activation.OperationID]
		if !found || !s.matches(operation.Provider, operation.Interface, operation.Coordinate) || operation.TargetSelector != activation.TargetSelector {
			return fmt.Errorf("ingress %s activation contradicts its exact onboarding responsibility", activation.TargetSelector)
		}
		admitted.operationID, admitted.recoveryCommand = activation.OperationID, operation.CredentialRecoveryCommand()
		out[activation.TargetSelector] = admitted
	}
	return nil
}

func (s standingCredentialPlanScope) addPendingOperations(operations []channelonboarding.Operation, out map[string]standingLearnedCredentials) error {
	pendingOwners := make(map[string]string)
	for _, operation := range operations {
		if !s.matches(operation.Provider, operation.Interface, operation.Coordinate) {
			continue
		}
		if !operation.Phase.Terminal() {
			if predecessor, found := pendingOwners[operation.TargetSelector]; found {
				return fmt.Errorf("ingress %s has competing pending responsibilities %s and %s", operation.TargetSelector, predecessor, operation.OperationID)
			}
			pendingOwners[operation.TargetSelector] = operation.OperationID
		}
		switch operation.Phase {
		case channelonboarding.PhasePreparing:
			// Keep predecessor evidence while directing recovery to the exact
			// reconnect owner; cleanup never authorizes declaration fallback.
			admitted, current := out[operation.TargetSelector]
			if !current {
				admitted = standingLearnedCredentials{signingRole: s.signingRole, awaitingAdmission: true}
			}
			admitted.operationID, admitted.recoveryCommand = operation.OperationID, operation.CredentialRecoveryCommand()
			out[operation.TargetSelector] = admitted
		case channelonboarding.PhaseCredentialsAdmitted, channelonboarding.PhaseActivatingProvider,
			channelonboarding.PhaseAwaitingExternalIdentity, channelonboarding.PhaseAwaitingOperatorConfirmation,
			channelonboarding.PhasePublishingActivation, channelonboarding.PhasePublishingProcessActivation,
			channelonboarding.PhasePromotingRegistration, channelonboarding.PhaseRetiringPredecessor,
			channelonboarding.PhaseDeliveringConfirmation:
			admitted, err := s.admit(operation.CredentialAdmissions)
			if err != nil {
				return fmt.Errorf("ingress %s pending activation: %w", operation.TargetSelector, err)
			}
			admitted.operationID, admitted.recoveryCommand = operation.OperationID, operation.CredentialRecoveryCommand()
			out[operation.TargetSelector] = admitted
		}
	}
	return nil
}

func (rt *Runtime) ValidateStandingIngressCredentials(ctx context.Context) error {
	admission, err := rt.standingCredentials(ctx)
	if err != nil {
		return err
	}
	if err := admission.projection.ValidateCurrent(ctx); err != nil {
		return err
	}
	return rt.validateStandingSessionBindings(ctx, admission.bindings, "")
}

// Request and readiness consume the same frozen binding; current presence is
// never an admission. The validator also fences selected replacement mid-use.
func (rt *Runtime) standingIngressCredentialScope(target InboundTarget) (standingBindingCredentials, *runtimecredentials.SecretBindingProjection, func(context.Context) error, error) {
	rt.standingCredentialMu.Lock()
	admission := rt.standingCredentialAdmission
	if admission == nil {
		rt.standingCredentialMu.Unlock()
		return standingBindingCredentials{}, nil, nil, fmt.Errorf("standing ingress has no frozen credential admission")
	}
	selector := registeredStandingSelector(standingIngressSelector(target.FlowPath, target.Provider), target.RegisteredOperationID)
	credential, found := admission.bindings[selector]
	if !found || credential.alias != target.Alias || !credential.plan.Generation().Equal(target.AdmissionPlan.Generation()) || credential.signingKey != target.SigningSecret || target.BundleHash != rt.Options.SourceArtifactFact.BundleHash() {
		rt.standingCredentialMu.Unlock()
		return standingBindingCredentials{}, nil, nil, fmt.Errorf("standing ingress target contradicts its frozen credential admission")
	}
	if credential.registered != nil && (credential.registered.operation.OperationID != target.RegisteredOperationID || credential.registered.holder.RunID != target.RunID || credential.registered.holder.Flow != target.FlowPath) {
		rt.standingCredentialMu.Unlock()
		return standingBindingCredentials{}, nil, nil, channelonboarding.ErrRevisionConflict
	}
	rt.standingCredentialMu.Unlock()
	validate := func(ctx context.Context) error {
		rt.standingCredentialMu.Lock()
		defer rt.standingCredentialMu.Unlock()
		current := rt.standingCredentialAdmission
		if current == nil {
			return fmt.Errorf("standing ingress credential admission was withdrawn")
		}
		selected, found := current.bindings[selector]
		if !found || selected.enabled != credential.enabled || selected.signingKey != credential.signingKey || selected.alias != credential.alias || !selected.plan.Generation().Equal(credential.plan.Generation()) || selected.operationID != credential.operationID || selected.registeredOnly != credential.registeredOnly || !reflect.DeepEqual(selected.registered, credential.registered) || !reflect.DeepEqual(selected.credentialKeys, credential.credentialKeys) || !reflect.DeepEqual(selected.admissions, credential.admissions) || !reflect.DeepEqual(selected.sessionOperation, credential.sessionOperation) {
			return fmt.Errorf("selected standing ingress credential admission was replaced")
		}
		if err := rt.validateStandingSessionBinding(ctx, credential); err != nil {
			return err
		}
		if err := admission.projection.ValidateCurrentKeys(ctx, credential.credentialKeys); err != nil {
			return err
		}
		for _, evidence := range credential.admissions {
			_, current, err := admission.projection.ObserveAdmittedActivationCredential(ctx, runtimecredentials.ValueEvidence{Key: evidence.StoreKey, Seal: evidence.ValueSeal}, evidence.Receipt)
			if err != nil {
				return err
			}
			if !current {
				return &runtimecredentials.SecretBindingProjectionStaleError{Key: evidence.StoreKey}
			}
		}
		return nil
	}
	return credential, admission.projection, validate, nil
}

func (rt *Runtime) AdmitInboundCredentials(ctx context.Context, target InboundTarget) (runtimecredentials.SecretBinding, func(context.Context) error, error) {
	credential, projection, validate, err := rt.standingIngressCredentialScope(target)
	if err != nil {
		return runtimecredentials.SecretBinding{}, nil, err
	}
	if !credential.enabled {
		return runtimecredentials.SecretBinding{}, nil, fmt.Errorf("standing ingress binding is not credential-enabled")
	}
	if credential.registeredOnly {
		return runtimecredentials.SecretBinding{}, nil, fmt.Errorf("registered ingress requires its exact receiving operation")
	}
	if err := validate(ctx); err != nil {
		return runtimecredentials.SecretBinding{}, nil, err
	}
	var binding runtimecredentials.SecretBinding
	if target.AdmissionPlan.RequiresSecret() {
		binding, err = projection.FrozenSecretBinding(credential.signingKey)
	}
	return binding, validate, err
}

func (rt *Runtime) evaluateStandingIngressAdmission(ctx context.Context, target StandingTarget, subject packs.Subject, presence *runtimecredentials.SecretBindingProjection) (packs.Subject, func(context.Context) error, error) {
	credential, _, validate, err := rt.standingIngressCredentialScope(InboundTarget{
		BundleHash: target.BundleHash, FlowPath: target.FlowPath, Alias: target.Alias, Provider: target.Provider, SigningSecret: target.SigningSecret, AdmissionPlan: target.AdmissionPlan,
	})
	if err != nil {
		return packs.Subject{}, nil, err
	}
	if credential.registeredOnly || len(credential.registeredOperations) > 0 {
		return rt.evaluateRegisteredStandingIngress(ctx, target, subject, presence)
	}
	current, err := evaluateStandingIngressCapabilitySubject(ctx, target, subject, presence)
	if err != nil {
		return packs.Subject{}, nil, err
	}
	enabled := credential.enabled
	if err := validate(ctx); err != nil {
		var stale *runtimecredentials.SecretBindingProjectionStaleError
		if !errors.As(err, &stale) {
			return packs.Subject{}, nil, err
		}
		enabled = false
		if credential.operationID != "" {
			current.TriggerAdmission.BindingBlockReason = string(runtimerunlifecycle.StandingBindingRecoveryRequired)
			current.TriggerAdmission.RecoveryOperationID = credential.operationID
			current.TriggerAdmission.RecoveryCommand = credential.recoveryCommand
		}
	}
	current.Status = ""
	current.TriggerAdmission.BindingEnabled = &enabled
	if !enabled {
		validate = nil
	}
	return current, validate, nil
}

// Explicit onboarding promotes one standing responsibility. Native promotion
// additionally borrows the original SDK admission; readback cannot create it.
func (rt *Runtime) AdmitChannelStandingTarget(ctx context.Context, operation channelonboarding.Operation, candidate channelonboarding.Candidate, session operatorchannel.ProviderAuthority) ([]StandingTarget, []StandingActivation, error) {
	if rt == nil || rt.Options.ChannelOnboardingStore == nil || rt.Options.WorkflowModule == nil {
		return nil, nil, fmt.Errorf("channel target promotion requires runtime and selected onboarding owner")
	}
	if err := candidate.ValidateDeclaration(); err != nil {
		return nil, nil, err
	}
	current, err := rt.Options.ChannelOnboardingStore.GetChannelOnboarding(ctx, operation.OperationID)
	if err != nil {
		return nil, nil, err
	}
	if err := rt.requireStandingChannelTargetAdmission(current, operation.Revision, candidate, session); err != nil {
		return nil, nil, err
	}
	if err := rt.refreshStandingCredentialAdmission(ctx, candidate.Target.Selector); err != nil {
		return nil, nil, err
	}
	targets, activations, err := rt.EnsureFlowTargets(ctx, candidate.Target.FlowPath)
	if err != nil {
		return nil, nil, err
	}
	if len(targets) == 0 {
		return nil, nil, fmt.Errorf("channel target %s has no live or paused landing run; inspect flow %s", candidate.Target.Selector, candidate.Target.FlowPath)
	}
	return targets, activations, nil
}

func (rt *Runtime) requireStandingChannelTargetAdmission(current channelonboarding.Operation, revision int64, candidate channelonboarding.Candidate, session operatorchannel.ProviderAuthority) error {
	admittedPhase := current.Phase == channelonboarding.PhaseCredentialsAdmitted && current.Posture == channelonboarding.ActivationWebhookRegistration ||
		current.Phase == channelonboarding.PhaseAwaitingOperatorConfirmation && current.Posture == channelonboarding.ActivationSessionConnection && (current.BindingRevision > 0 || current.AccountConnection())
	if !admittedPhase || current.Revision != revision || current.Posture != candidate.Posture || current.Provider != candidate.Provider ||
		current.Interface.Normalized() != candidate.Interface.Normalized() || current.Ceremony != candidate.Ceremony ||
		!current.Coordinate.MatchesDeclaration(candidate.Coordinate) || current.TargetSelector != candidate.Target.Selector || current.Coordinate.BundleHash != rt.Options.SourceArtifactFact.BundleHash() {
		return fmt.Errorf("%w: channel target promotion has no exact admitted responsibility", channelonboarding.ErrRevisionConflict)
	}
	if current.Posture == channelonboarding.ActivationSessionConnection {
		return channelonboarding.RequireSessionStandingAdmission(current, session)
	}
	return nil
}

func (rt *Runtime) refreshStandingCredentialAdmission(ctx context.Context, selected string) error {
	rt.standingCredentialMu.Lock()
	defer rt.standingCredentialMu.Unlock()
	var siblingKeys []string
	frozen := rt.standingCredentialAdmission
	if frozen != nil {
		// Explicit runtime enrollment owns its base entry, not the registered
		// account entries: their captured evidence is validated and kept below.
		for selector, binding := range frozen.bindings {
			if selector != selected {
				siblingKeys = append(siblingKeys, binding.credentialKeys...)
			}
		}
		if err := frozen.projection.ValidateCurrentKeys(ctx, siblingKeys); err != nil {
			return fmt.Errorf("channel target admission cannot refresh sibling authority: %w", err)
		}
		if err := rt.validateStandingSessionBindings(ctx, frozen.bindings, selected); err != nil {
			return fmt.Errorf("channel target admission cannot refresh sibling session authority: %w", err)
		}
	}
	admission, err := rt.observeStandingCredentials(ctx)
	if err != nil {
		return err
	}
	if frozen != nil {
		if err := frozen.projection.ValidateCurrentKeys(ctx, siblingKeys); err != nil {
			return err
		}
	}
	if !admission.bindings[selected].enabled {
		return fmt.Errorf("channel target %s remains credential-dormant", selected)
	}
	if frozen != nil {
		for selector, binding := range frozen.bindings {
			if selector != selected && (binding.plan.Transport() == packs.ChannelTransportSession || binding.registeredOnly || binding.registered != nil) {
				admission.bindings[selector] = binding
			}
		}
		admission.projection, err = rt.sealStandingCredentialBindings(ctx, admission.bindings, "")
		if err != nil {
			return err
		}
	}
	rt.standingCredentialAdmission = admission
	return nil
}
