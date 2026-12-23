package packs

import (
	"fmt"
	"sort"
	"strings"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
	"github.com/division-sh/swarm/internal/userfacing"
)

type SubjectKind string

const (
	SubjectProviderTrigger   SubjectKind = "provider_trigger"
	SubjectProviderConnector SubjectKind = "provider_connector"
	SubjectChannelPack       SubjectKind = "channel_pack"
	SubjectChannelOutbound   SubjectKind = "channel_outbound_binding"
)

type SubjectStatus string

const (
	StatusReady     SubjectStatus = "READY"
	StatusNotReady  SubjectStatus = "NOT_READY"
	StatusAvailable SubjectStatus = "AVAILABLE"
)

const (
	RequirementSecret            = "secret"
	RequirementManagedCredential = "managed_credential"
	RequirementImport            = "import"
	RequirementScopeTarget       = "target"
)

const (
	RequirementStatusBound             = "BOUND"
	RequirementStatusUnbound           = "UNBOUND"
	RequirementStatusConnected         = "CONNECTED"
	RequirementStatusUnconnected       = "UNCONNECTED"
	RequirementStatusPendingConsent    = "PENDING_CONSENT"
	RequirementStatusRefreshFailed     = "REFRESH_FAILED"
	RequirementStatusScopeInsufficient = "SCOPE_INSUFFICIENT"
	RequirementStatusNotImported       = "NOT_IMPORTED"
)

const (
	CapabilityReceiveHTTPSRoute    = "receive_https_route"
	CapabilityReceiveSessionEvents = "receive_session_events"
	CapabilityVerifySecret         = "verify_secret"
	CapabilityEmitEvent            = "emit_event"
	CapabilityPersistDedupeMarkers = "persist_dedupe_markers"
	CapabilityCallProviderAction   = "call_provider_action"
	CapabilityLowerThroughActivity = "lower_through_activity"
	CapabilityJournalAttempts      = "journal_activity_attempts"
	CapabilitySatisfyPackInterface = "satisfy_pack_interface"
	CapabilityDeliverChannel       = "deliver_channel_outbound"
)

const (
	GuaranteeEmitDeclaredEventsOnly = "emit_undeclared_events"
	GuaranteeAdmissionBeforeCode    = "run_code_before_admission"
	GuaranteeBoundResourcesOnly     = "touch_unbound_resources"
	GuaranteeActivityJournal        = "bypass_activity_attempts"
	GuaranteeNoAutomaticWriteRetry  = "retry_non_idempotent_write_automatically"
	GuaranteeCredentialRedaction    = "expose_credential_values"
)

type Subject struct {
	ID               string                   `json:"id"`
	Kind             SubjectKind              `json:"kind"`
	Provider         string                   `json:"provider"`
	Action           string                   `json:"action,omitempty"`
	Source           string                   `json:"source"`
	Provenance       string                   `json:"provenance,omitempty"`
	SourcePath       string                   `json:"source_path,omitempty"`
	Applicability    string                   `json:"applicability"`
	Status           SubjectStatus            `json:"status"`
	Capabilities     []Capability             `json:"capabilities,omitempty"`
	Guarantees       []Guarantee              `json:"guarantees,omitempty"`
	Requirements     []Requirement            `json:"requirements,omitempty"`
	Evidence         []Evidence               `json:"evidence,omitempty"`
	TriggerAdmission *TriggerAdmission        `json:"trigger_admission,omitempty"`
	TriggerEvents    []TriggerEventDescriptor `json:"trigger_events,omitempty"`
}

type TriggerEventDescriptor struct {
	Event  string                        `json:"event"`
	Kind   string                        `json:"kind"`
	Fields []TriggerEventFieldDescriptor `json:"fields,omitempty"`
}

type TriggerEventFieldDescriptor struct {
	Name          string `json:"name"`
	Type          string `json:"type"`
	Required      bool   `json:"required"`
	CarryEligible bool   `json:"carry_eligible"`
}

type TriggerAdmission struct {
	Transport             ChannelTransport     `json:"transport"`
	BindingEnabled        *bool                `json:"binding_enabled,omitempty"`
	BindingBlockReason    string               `json:"binding_block_reason,omitempty"`
	RecoveryOperationID   string               `json:"recovery_operation_id,omitempty"`
	RecoveryCommand       string               `json:"recovery_command,omitempty"`
	BundleHash            string               `json:"bundle_hash"`
	FlowPath              string               `json:"flow_path"`
	Alias                 string               `json:"alias"`
	CatalogGeneration     string               `json:"catalog_generation"`
	PolicySource          string               `json:"policy_source"`
	RequestAuthentication string               `json:"request_authentication"`
	Event                 string               `json:"event"`
	SignedPayload         string               `json:"signed_payload,omitempty"`
	DigestEncoding        string               `json:"digest_encoding,omitempty"`
	Pack                  *TriggerPackIdentity `json:"pack,omitempty"`
}

type TriggerPackIdentity struct {
	ID           string `json:"id"`
	Version      string `json:"version"`
	ManifestHash string `json:"manifest_hash"`
	Provenance   string `json:"provenance"`
}

type Capability struct {
	Code   string `json:"code"`
	Target string `json:"target,omitempty"`
}

type Guarantee struct {
	Code       string `json:"code"`
	EnforcedBy string `json:"enforced_by"`
}

type Requirement struct {
	Kind                string               `json:"kind"`
	Name                string               `json:"name"`
	Scope               string               `json:"scope"`
	Status              string               `json:"status,omitempty"`
	Satisfied           *bool                `json:"satisfied,omitempty"`
	Remediation         string               `json:"remediation,omitempty"`
	Source              string               `json:"source,omitempty"`
	GrantType           string               `json:"grant_type,omitempty"`
	Scopes              []string             `json:"scopes,omitempty"`
	GrantModel          string               `json:"grant_model,omitempty"`
	TokenRequest        *TokenRequestProfile `json:"token_request,omitempty"`
	InstallationIDInput string               `json:"installation_id_input,omitempty"`
}

type TokenRequestProfile struct {
	ClientAuth    string            `json:"client_auth,omitempty"`
	Body          string            `json:"body,omitempty"`
	StaticHeaders map[string]string `json:"static_headers,omitempty"`
}

type Evidence struct {
	Kind   string            `json:"kind"`
	Fields map[string]string `json:"fields"`
}

var guaranteeRegistry = map[string]struct {
	enforcedBy string
}{
	GuaranteeEmitDeclaredEventsOnly: {"internal/providertriggers.InboundAdmissionPlan.Accept"},
	GuaranteeAdmissionBeforeCode:    {"internal/providertriggers.InboundAdmissionPlan.Accept"},
	GuaranteeBoundResourcesOnly:     {"internal/runtime.InboundGateway.HandleResolvedWebhook"},
	GuaranteeActivityJournal:        {"internal/runtime/pipeline.pipelineActivityDispatcher.executeNonIdempotentActivityIntent"},
	GuaranteeNoAutomaticWriteRetry:  {"internal/runtime/pipeline.pipelineActivityDispatcher.executeNonIdempotentActivityIntent"},
	GuaranteeCredentialRedaction:    {"internal/runtime/pipeline.executePreparedActivityHTTPTool"},
}

var connectorRequirementStatuses = map[string]map[string]bool{
	RequirementSecret: {
		RequirementStatusBound: true, RequirementStatusUnbound: true,
	},
	RequirementManagedCredential: {
		RequirementStatusConnected: true, RequirementStatusUnconnected: true,
		RequirementStatusPendingConsent: true, RequirementStatusRefreshFailed: true,
		RequirementStatusScopeInsufficient: true,
	},
	RequirementImport: {
		RequirementStatusNotImported: true,
	},
}

func ProviderHumanCodeValues() map[userfacing.HumanCodeFamily][]string {
	out := map[userfacing.HumanCodeFamily][]string{
		userfacing.HumanCodeProviderSubjectKind: {
			string(SubjectProviderTrigger), string(SubjectProviderConnector),
			string(SubjectChannelPack), string(SubjectChannelOutbound),
		},
		userfacing.HumanCodeProviderSubjectStatus: {
			string(StatusReady), string(StatusNotReady), string(StatusAvailable),
		},
		userfacing.HumanCodeProviderCapability: {
			CapabilityReceiveHTTPSRoute, CapabilityReceiveSessionEvents, CapabilityVerifySecret, CapabilityEmitEvent,
			CapabilityPersistDedupeMarkers, CapabilityCallProviderAction,
			CapabilityLowerThroughActivity, CapabilityJournalAttempts,
			CapabilitySatisfyPackInterface, CapabilityDeliverChannel,
		},
	}
	for code := range guaranteeRegistry {
		out[userfacing.HumanCodeProviderGuarantee] = append(out[userfacing.HumanCodeProviderGuarantee], code)
	}
	for _, statuses := range connectorRequirementStatuses {
		for status := range statuses {
			out[userfacing.HumanCodeProviderRequirementStatus] = append(out[userfacing.HumanCodeProviderRequirementStatus], status)
		}
	}
	out[userfacing.HumanCodeProviderRequirementStatus] = append(out[userfacing.HumanCodeProviderRequirementStatus], "UNKNOWN")
	for family := range out {
		sort.Strings(out[family])
	}
	return out
}

func GuaranteeEnforcementOwners() map[string]string {
	out := make(map[string]string, len(guaranteeRegistry))
	for code, entry := range guaranteeRegistry {
		out[code] = entry.enforcedBy
	}
	return out
}

func NewGuarantee(code string) (Guarantee, error) {
	code = strings.TrimSpace(code)
	entry, ok := guaranteeRegistry[code]
	if !ok {
		return Guarantee{}, fmt.Errorf("capability guarantee %q has no registered enforcement owner", code)
	}
	return Guarantee{Code: code, EnforcedBy: entry.enforcedBy}, nil
}

func RequirementWithStatus(kind, name, scope, status, source string) Requirement {
	kind = strings.TrimSpace(kind)
	name = strings.TrimSpace(name)
	status = strings.ToUpper(strings.TrimSpace(status))
	satisfied := requirementSatisfied(kind, status)
	return Requirement{
		Kind:        kind,
		Name:        name,
		Scope:       strings.TrimSpace(scope),
		Status:      status,
		Satisfied:   &satisfied,
		Remediation: requirementRemediation(kind, name, status),
		Source:      strings.TrimSpace(source),
	}
}

func TargetScopedRequirement(kind, name string) Requirement {
	return Requirement{Kind: strings.TrimSpace(kind), Name: strings.TrimSpace(name), Scope: RequirementScopeTarget}
}

func requirementSatisfied(kind, status string) bool {
	switch strings.TrimSpace(kind) {
	case RequirementSecret:
		return status == "BOUND"
	case RequirementManagedCredential:
		return status == "CONNECTED"
	default:
		return false
	}
}

func requirementRemediation(kind, name, status string) string {
	name = strings.TrimSpace(name)
	switch strings.TrimSpace(kind) {
	case RequirementSecret:
		if status != "BOUND" {
			return "swarm secrets set " + name
		}
	case RequirementManagedCredential:
		switch status {
		case "CONNECTED":
			return ""
		case "REFRESH_FAILED":
			return "swarm connections disconnect " + name + " && swarm connections connect " + name
		default:
			return "swarm connections connect " + name
		}
	case RequirementImport:
		return "declare " + name + " in a provider directory's connector.yaml within the selected flow's scope"
	}
	return ""
}

func NormalizeSubjects(subjects []Subject) ([]Subject, error) {
	out := CloneSubjects(subjects)
	for i := range out {
		if err := normalizeSubject(&out[i]); err != nil {
			return nil, err
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].ID < out[j].ID
	})
	for i := 1; i < len(out); i++ {
		if out[i-1].Kind == out[i].Kind && out[i-1].ID == out[i].ID {
			return nil, fmt.Errorf("duplicate capability subject %s/%s", out[i].Kind, out[i].ID)
		}
	}
	return out, nil
}

func CloneSubjects(subjects []Subject) []Subject {
	out := make([]Subject, len(subjects))
	for i, subject := range subjects {
		out[i] = subject
		out[i].Capabilities = append([]Capability(nil), subject.Capabilities...)
		out[i].Guarantees = append([]Guarantee(nil), subject.Guarantees...)
		out[i].Requirements = make([]Requirement, len(subject.Requirements))
		for j, requirement := range subject.Requirements {
			out[i].Requirements[j] = requirement
			out[i].Requirements[j].Scopes = append([]string(nil), requirement.Scopes...)
			if requirement.Satisfied != nil {
				value := *requirement.Satisfied
				out[i].Requirements[j].Satisfied = &value
			}
			if requirement.TokenRequest != nil {
				profile := *requirement.TokenRequest
				profile.StaticHeaders = cloneStringMap(requirement.TokenRequest.StaticHeaders)
				out[i].Requirements[j].TokenRequest = &profile
			}
		}
		out[i].Evidence = make([]Evidence, len(subject.Evidence))
		for j, evidence := range subject.Evidence {
			out[i].Evidence[j] = evidence
			out[i].Evidence[j].Fields = cloneStringMap(evidence.Fields)
		}
		out[i].TriggerEvents = make([]TriggerEventDescriptor, len(subject.TriggerEvents))
		for j, descriptor := range subject.TriggerEvents {
			out[i].TriggerEvents[j] = descriptor
			out[i].TriggerEvents[j].Fields = append([]TriggerEventFieldDescriptor(nil), descriptor.Fields...)
		}
		if subject.TriggerAdmission != nil {
			admission := *subject.TriggerAdmission
			if admission.BindingEnabled != nil {
				value := *admission.BindingEnabled
				admission.BindingEnabled = &value
			}
			if subject.TriggerAdmission.Pack != nil {
				identity := *subject.TriggerAdmission.Pack
				admission.Pack = &identity
			}
			out[i].TriggerAdmission = &admission
		}
	}
	return out
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func normalizeSubject(subject *Subject) error {
	subject.ID = strings.TrimSpace(subject.ID)
	switch subject.Kind {
	case SubjectProviderTrigger, SubjectProviderConnector, SubjectChannelPack, SubjectChannelOutbound:
		if err := runtimepaths.ValidateFlowSegment(subject.Provider); err != nil {
			return fmt.Errorf("provider subject requires an exact portable directory key: %w", err)
		}
	default:
		subject.Provider = strings.TrimSpace(subject.Provider)
	}
	subject.Action = strings.TrimSpace(subject.Action)
	subject.Source = strings.TrimSpace(subject.Source)
	subject.Provenance = strings.TrimSpace(subject.Provenance)
	subject.SourcePath = strings.TrimSpace(subject.SourcePath)
	subject.Applicability = strings.TrimSpace(subject.Applicability)
	if subject.ID == "" || subject.Provider == "" || subject.Source == "" || subject.Applicability == "" {
		return fmt.Errorf("capability subject id, provider, source, and applicability are required")
	}
	providedStatus := subject.Status
	for i := range subject.Capabilities {
		subject.Capabilities[i].Code = strings.TrimSpace(subject.Capabilities[i].Code)
		subject.Capabilities[i].Target = strings.TrimSpace(subject.Capabilities[i].Target)
	}
	if err := normalizeSubjectRequirements(subject); err != nil {
		return err
	}
	derivedStatus, err := normalizeSubjectStatus(subject)
	if err != nil {
		return err
	}
	if providedStatus != "" && providedStatus != derivedStatus {
		return fmt.Errorf("capability subject %q status %q contradicts derived status %q", subject.ID, providedStatus, derivedStatus)
	}
	subject.Status = derivedStatus
	return normalizeSubjectFacts(subject)
}

func normalizeSubjectRequirements(subject *Subject) error {
	for i := range subject.Requirements {
		requirement := &subject.Requirements[i]
		requirement.Kind = strings.TrimSpace(requirement.Kind)
		requirement.Name = strings.TrimSpace(requirement.Name)
		requirement.Scope = strings.TrimSpace(requirement.Scope)
		requirement.Status = strings.ToUpper(strings.TrimSpace(requirement.Status))
		requirement.Remediation = strings.TrimSpace(requirement.Remediation)
		requirement.Source = strings.TrimSpace(requirement.Source)
		if requirement.Kind == "" || requirement.Name == "" || requirement.Scope == "" {
			return fmt.Errorf("capability subject %q requirement kind, name, and scope are required", subject.ID)
		}
	}
	return nil
}

func normalizeSubjectStatus(subject *Subject) (SubjectStatus, error) {
	switch subject.Kind {
	case SubjectProviderTrigger:
		return normalizeProviderTriggerSubject(subject)
	case SubjectProviderConnector:
		return normalizeProviderConnectorSubject(subject)
	case SubjectChannelPack:
		if subject.Source != "channel_pack" || subject.Applicability != "installed" {
			return "", fmt.Errorf("channel pack subject %q must use channel_pack/installed authority", subject.ID)
		}
		if len(subject.Requirements) != 0 {
			return "", fmt.Errorf("channel pack subject %q must not carry runtime requirements", subject.ID)
		}
		return StatusAvailable, nil
	case SubjectChannelOutbound:
		return normalizeChannelOutboundSubject(subject)
	default:
		return "", fmt.Errorf("capability subject %q has unsupported kind %q", subject.ID, subject.Kind)
	}
}

func normalizeProviderConnectorSubject(subject *Subject) (SubjectStatus, error) {
	var derivedStatus SubjectStatus
	switch subject.Applicability {
	case "installed":
		if subject.Source != "connector_pack" {
			return "", fmt.Errorf("installed provider connector subject %q must use connector_pack source", subject.ID)
		}
		derivedStatus = StatusAvailable
	case "effective":
		if subject.Source != "flow_local" && subject.Source != "connector_pack_import" {
			return "", fmt.Errorf("effective provider connector subject %q has invalid source %q", subject.ID, subject.Source)
		}
		derivedStatus = StatusReady
	default:
		return "", fmt.Errorf("provider connector subject %q has invalid applicability %q", subject.ID, subject.Applicability)
	}
	hasImport := false
	for _, requirement := range subject.Requirements {
		if err := validateConnectorRequirement(subject.ID, requirement); err != nil {
			return "", err
		}
		if requirement.Kind == RequirementImport {
			hasImport = true
			if subject.Applicability != "installed" {
				return "", fmt.Errorf("effective provider connector subject %q must not carry import requirement %q", subject.ID, requirement.Name)
			}
		}
		if subject.Applicability == "effective" && requirement.Satisfied != nil && !*requirement.Satisfied {
			derivedStatus = StatusNotReady
		}
	}
	if subject.Applicability == "installed" && !hasImport {
		return "", fmt.Errorf("installed provider connector subject %q must carry an import requirement", subject.ID)
	}
	return derivedStatus, nil
}

func normalizeChannelOutboundSubject(subject *Subject) (SubjectStatus, error) {
	if subject.Source != "channel_binding" || subject.Applicability != "effective" {
		return "", fmt.Errorf("channel outbound subject %q must use channel_binding/effective authority", subject.ID)
	}
	derivedStatus := StatusReady
	for _, requirement := range subject.Requirements {
		if err := validateConnectorRequirement(subject.ID, requirement); err != nil {
			return "", err
		}
		if requirement.Kind == RequirementImport {
			return "", fmt.Errorf("channel outbound subject %q must not carry package import requirements", subject.ID)
		}
		if requirement.Satisfied != nil && !*requirement.Satisfied {
			derivedStatus = StatusNotReady
		}
	}
	return derivedStatus, nil
}

func normalizeSubjectFacts(subject *Subject) error {
	for i := range subject.Guarantees {
		guarantee, err := NewGuarantee(subject.Guarantees[i].Code)
		if err != nil {
			return err
		}
		if current := strings.TrimSpace(subject.Guarantees[i].EnforcedBy); current != "" && current != guarantee.EnforcedBy {
			return fmt.Errorf("capability guarantee %q enforcement owner %q does not match registry owner %q", guarantee.Code, current, guarantee.EnforcedBy)
		}
		subject.Guarantees[i] = guarantee
	}
	sort.SliceStable(subject.Capabilities, func(i, j int) bool {
		if subject.Capabilities[i].Code != subject.Capabilities[j].Code {
			return subject.Capabilities[i].Code < subject.Capabilities[j].Code
		}
		return subject.Capabilities[i].Target < subject.Capabilities[j].Target
	})
	sort.SliceStable(subject.Guarantees, func(i, j int) bool { return subject.Guarantees[i].Code < subject.Guarantees[j].Code })
	sort.SliceStable(subject.Requirements, func(i, j int) bool {
		leftUnsatisfied := subject.Requirements[i].Satisfied != nil && !*subject.Requirements[i].Satisfied
		rightUnsatisfied := subject.Requirements[j].Satisfied != nil && !*subject.Requirements[j].Satisfied
		if leftUnsatisfied != rightUnsatisfied {
			return leftUnsatisfied
		}
		if subject.Requirements[i].Kind != subject.Requirements[j].Kind {
			return subject.Requirements[i].Kind < subject.Requirements[j].Kind
		}
		return subject.Requirements[i].Name < subject.Requirements[j].Name
	})
	return nil
}

func normalizeProviderTriggerSubject(subject *Subject) (SubjectStatus, error) {
	if err := normalizeTriggerEventDescriptors(subject); err != nil {
		return "", err
	}
	if err := normalizeTriggerAdmission(subject); err != nil {
		return "", err
	}
	for _, requirement := range subject.Requirements {
		if requirement.Scope != RequirementScopeTarget {
			return "", fmt.Errorf("provider trigger subject %q requirement %q must be target-scoped", subject.ID, requirement.Name)
		}
		if subject.Applicability == "installed" && (requirement.Satisfied != nil || requirement.Status != "" || requirement.Remediation != "" || requirement.Source != "") {
			return "", fmt.Errorf("installed provider trigger subject %q requirement %q must remain target-scoped and unevaluated", subject.ID, requirement.Name)
		}
	}
	return deriveTriggerRequirementStatus(subject)
}

func normalizeTriggerEventDescriptors(subject *Subject) error {
	for i := range subject.TriggerEvents {
		descriptor := &subject.TriggerEvents[i]
		descriptor.Event = strings.TrimSpace(descriptor.Event)
		descriptor.Kind = strings.TrimSpace(descriptor.Kind)
		if descriptor.Event == "" || (descriptor.Kind != "raw" && descriptor.Kind != "normalized") {
			return fmt.Errorf("provider trigger subject %q has invalid trigger event descriptor", subject.ID)
		}
		for j := range descriptor.Fields {
			field := &descriptor.Fields[j]
			field.Name = strings.TrimSpace(field.Name)
			field.Type = strings.TrimSpace(field.Type)
			if field.Name == "" || field.Type == "" {
				return fmt.Errorf("provider trigger subject %q event %q has incomplete field descriptor", subject.ID, descriptor.Event)
			}
		}
		sort.SliceStable(descriptor.Fields, func(a, b int) bool { return descriptor.Fields[a].Name < descriptor.Fields[b].Name })
	}
	sort.SliceStable(subject.TriggerEvents, func(i, j int) bool {
		if subject.TriggerEvents[i].Event != subject.TriggerEvents[j].Event {
			return subject.TriggerEvents[i].Event < subject.TriggerEvents[j].Event
		}
		return subject.TriggerEvents[i].Kind < subject.TriggerEvents[j].Kind
	})
	for i := 1; i < len(subject.TriggerEvents); i++ {
		if subject.TriggerEvents[i-1].Event == subject.TriggerEvents[i].Event {
			return fmt.Errorf("provider trigger subject %q has duplicate event descriptor %q", subject.ID, subject.TriggerEvents[i].Event)
		}
	}
	return nil
}

func normalizeTriggerAdmission(subject *Subject) error {
	switch subject.Applicability {
	case "installed":
		if subject.Source != "trigger_pack" || subject.TriggerAdmission != nil {
			return fmt.Errorf("installed provider trigger subject %q must use trigger_pack source and must not carry target admission", subject.ID)
		}
		return validateTriggerTransportSubject(*subject)
	case "effective":
		if subject.Source != "trigger_pack_binding" && subject.Source != "raw_declaration" {
			return fmt.Errorf("effective provider trigger subject %q has invalid source %q", subject.ID, subject.Source)
		}
		if subject.TriggerAdmission == nil {
			return fmt.Errorf("effective provider trigger subject %q requires typed trigger_admission", subject.ID)
		}
		return normalizeEffectiveTriggerAdmission(subject)
	default:
		return fmt.Errorf("provider trigger subject %q has invalid applicability %q", subject.ID, subject.Applicability)
	}
}

func normalizeEffectiveTriggerAdmission(subject *Subject) error {
	admission := subject.TriggerAdmission
	if err := validateTriggerBindingEvidence(subject); err != nil {
		return err
	}
	admission.BundleHash = strings.TrimSpace(admission.BundleHash)
	if err := runtimecontracts.ValidateIngressAlias(admission.Alias); err != nil {
		return err
	}
	admission.CatalogGeneration = strings.TrimSpace(admission.CatalogGeneration)
	admission.PolicySource = strings.TrimSpace(admission.PolicySource)
	admission.RequestAuthentication = strings.TrimSpace(admission.RequestAuthentication)
	admission.Event = strings.TrimSpace(admission.Event)
	admission.SignedPayload = strings.TrimSpace(admission.SignedPayload)
	admission.DigestEncoding = strings.TrimSpace(admission.DigestEncoding)
	if err := validateTriggerTransportSubject(*subject); err != nil {
		return err
	}
	if admission.BundleHash == "" || admission.Alias == "" || admission.CatalogGeneration == "" || admission.Event == "" {
		return fmt.Errorf("effective provider trigger subject %q requires bundle_hash, alias, catalog_generation, and event", subject.ID)
	}
	wantID, err := IngressSubjectID(admission.BundleHash, admission.FlowPath, subject.Provider)
	if err != nil {
		return err
	}
	if subject.ID != wantID {
		return fmt.Errorf("effective provider trigger subject %q must use stable target id %q", subject.ID, wantID)
	}
	if admission.PolicySource != "verified_pack" && admission.PolicySource != "raw_declaration" {
		return fmt.Errorf("effective provider trigger subject %q has invalid policy_source %q", subject.ID, admission.PolicySource)
	}
	allowedAuth := map[string]bool{"TOKEN_EQUALITY": true, "TOKEN": true, "HMAC_SHA256": true, "HMAC_SHA1": true, "UNAUTHENTICATED": true, "SESSION_ACCOUNT": true}
	if !allowedAuth[admission.RequestAuthentication] {
		return fmt.Errorf("effective provider trigger subject %q has invalid request_authentication %q", subject.ID, admission.RequestAuthentication)
	}
	return normalizeTriggerPackIdentity(subject)
}

func validateTriggerBindingEvidence(subject *Subject) error {
	admission := subject.TriggerAdmission
	if admission.BindingBlockReason != "" {
		if admission.BindingEnabled == nil || *admission.BindingEnabled {
			return fmt.Errorf("effective provider trigger subject %q has a blocked enabled binding", subject.ID)
		}
		if admission.BindingBlockReason != "credentials_absent" && admission.BindingBlockReason != "recovery_required" && admission.BindingBlockReason != "session_admission_required" {
			return fmt.Errorf("effective provider trigger subject %q has invalid binding_block_reason %q", subject.ID, admission.BindingBlockReason)
		}
		if admission.BindingBlockReason == "session_admission_required" && admission.Transport != ChannelTransportSession {
			return fmt.Errorf("effective provider trigger subject %q uses session admission on a non-session transport", subject.ID)
		}
	}
	if (admission.BindingBlockReason == "recovery_required") != (admission.RecoveryOperationID != "") {
		return fmt.Errorf("effective provider trigger subject %q has contradictory recovery operation evidence", subject.ID)
	}
	if (admission.BindingBlockReason == "recovery_required") != (admission.RecoveryCommand != "") {
		return fmt.Errorf("effective provider trigger subject %q has contradictory recovery command evidence", subject.ID)
	}
	return nil
}

func normalizeTriggerPackIdentity(subject *Subject) error {
	admission := subject.TriggerAdmission
	if admission.PolicySource == "verified_pack" {
		if subject.Source != "trigger_pack_binding" || admission.Pack == nil {
			return fmt.Errorf("effective verified-pack trigger subject %q requires trigger_pack_binding source and pack identity", subject.ID)
		}
		pack := admission.Pack
		id, err := runtimeidentity.ParsePackID(pack.ID)
		if err != nil {
			return fmt.Errorf("effective verified-pack trigger subject %q has invalid pack identity: %w", subject.ID, err)
		}
		version, err := runtimeidentity.ParsePackVersion(pack.Version)
		if err != nil {
			return fmt.Errorf("effective verified-pack trigger subject %q has invalid pack identity: %w", subject.ID, err)
		}
		hash, err := runtimeidentity.ParseManifestHash(pack.ManifestHash)
		if err != nil {
			return fmt.Errorf("effective verified-pack trigger subject %q has invalid pack identity: %w", subject.ID, err)
		}
		pack.ID, pack.Version, pack.ManifestHash = id.String(), version.String(), hash.String()
	} else if subject.Source != "raw_declaration" || admission.Pack != nil {
		return fmt.Errorf("effective raw trigger subject %q must use raw_declaration source without pack identity", subject.ID)
	}
	return nil
}

func deriveTriggerRequirementStatus(subject *Subject) (SubjectStatus, error) {
	if subject.Applicability == "installed" {
		return StatusAvailable, nil
	}
	if subject.Applicability == "effective" {
		if subject.TriggerAdmission.Transport == ChannelTransportSession {
			if subject.TriggerAdmission.BindingEnabled == nil {
				return StatusAvailable, nil
			}
			if *subject.TriggerAdmission.BindingEnabled {
				return StatusReady, nil
			}
			return StatusNotReady, nil
		}
		unauthenticated := subject.TriggerAdmission.RequestAuthentication == "UNAUTHENTICATED"
		if unauthenticated && len(subject.Requirements) != 0 {
			return "", fmt.Errorf("effective unauthenticated provider trigger subject %q must not carry secret requirements", subject.ID)
		}
		if !unauthenticated && len(subject.Requirements) != 1 {
			return "", fmt.Errorf("effective authenticated provider trigger subject %q must carry exactly one target secret requirement", subject.ID)
		}
		if unauthenticated {
			if subject.TriggerAdmission.BindingEnabled != nil && !*subject.TriggerAdmission.BindingEnabled {
				return StatusNotReady, nil
			}
			return StatusReady, nil
		}
		return deriveAuthenticatedTriggerStatus(subject)
	}
	return "", fmt.Errorf("provider trigger subject %q has invalid applicability %q", subject.ID, subject.Applicability)
}

func deriveAuthenticatedTriggerStatus(subject *Subject) (SubjectStatus, error) {
	requirement := subject.Requirements[0]
	if requirement.Kind != RequirementSecret {
		return "", fmt.Errorf("effective authenticated provider trigger subject %q requirement %q must be a secret", subject.ID, requirement.Name)
	}
	if requirement.Satisfied == nil && requirement.Status == "" && requirement.Remediation == "" && requirement.Source == "" {
		if subject.TriggerAdmission.BindingEnabled != nil && !*subject.TriggerAdmission.BindingEnabled {
			return StatusNotReady, nil
		}
		return StatusAvailable, nil
	}
	if err := validateTriggerRequirement(subject.ID, requirement); err != nil {
		return "", err
	}
	if *requirement.Satisfied && (subject.TriggerAdmission.BindingEnabled == nil || *subject.TriggerAdmission.BindingEnabled) {
		return StatusReady, nil
	}
	return StatusNotReady, nil
}

func validateTriggerTransportSubject(subject Subject) error {
	receiver, err := triggerReceiveTransport(subject)
	if err != nil {
		return err
	}
	if receiver == ChannelTransportSession {
		if len(subject.Requirements) != 0 {
			return fmt.Errorf("session provider trigger subject %q cannot claim secret requirements", subject.ID)
		}
		for _, capability := range subject.Capabilities {
			if capability.Code == CapabilityVerifySecret {
				return fmt.Errorf("session provider trigger subject %q cannot claim webhook capabilities", subject.ID)
			}
		}
	}
	if subject.Applicability == "installed" {
		return nil
	}
	admission := subject.TriggerAdmission
	if _, err := admission.Transport.ActivationPosture(); err != nil {
		return fmt.Errorf("effective provider trigger subject %q: %w", subject.ID, err)
	}
	if admission.Transport != receiver {
		return fmt.Errorf("effective provider trigger subject %q receive capability contradicts transport %q", subject.ID, admission.Transport)
	}
	if admission.Transport == ChannelTransportWebhook {
		if admission.RequestAuthentication == "SESSION_ACCOUNT" {
			return fmt.Errorf("effective webhook provider trigger subject %q cannot claim session authentication", subject.ID)
		}
		return nil
	}
	if admission.RequestAuthentication != "SESSION_ACCOUNT" || admission.PolicySource != "verified_pack" ||
		admission.SignedPayload != "" || admission.DigestEncoding != "" {
		return fmt.Errorf("effective session provider trigger subject %q requires verified account admission without HTTP or secret claims", subject.ID)
	}
	return nil
}

func triggerReceiveTransport(subject Subject) (ChannelTransport, error) {
	alias := "{alias}"
	if subject.Applicability == "effective" {
		alias = subject.TriggerAdmission.Alias
	}
	receivers := 0
	var transport ChannelTransport
	for _, capability := range subject.Capabilities {
		var target string
		switch capability.Code {
		case CapabilityReceiveHTTPSRoute:
			transport, target = ChannelTransportWebhook, "/webhooks/"+alias+"/"+subject.Provider
		case CapabilityReceiveSessionEvents:
			transport, target = ChannelTransportSession, subject.Provider
		default:
			continue
		}
		receivers++
		if capability.Target != target {
			return "", fmt.Errorf("provider trigger subject %q receiver target %q must be %q", subject.ID, capability.Target, target)
		}
	}
	if receivers != 1 {
		return "", fmt.Errorf("provider trigger subject %q requires exactly one HTTP or session receive capability", subject.ID)
	}
	return transport, nil
}

func validateTriggerRequirement(subjectID string, requirement Requirement) error {
	if requirement.Satisfied == nil || requirement.Status == "" {
		return fmt.Errorf("effective provider trigger subject %q requirement %q must be wholly evaluated or wholly unevaluated", subjectID, requirement.Name)
	}
	if requirement.Status != RequirementStatusBound && requirement.Status != RequirementStatusUnbound {
		return fmt.Errorf("effective provider trigger subject %q requirement %q has invalid secret status %q", subjectID, requirement.Name, requirement.Status)
	}
	wantSatisfied := requirementSatisfied(requirement.Kind, requirement.Status)
	if *requirement.Satisfied != wantSatisfied {
		return fmt.Errorf("effective provider trigger subject %q requirement %q status %q contradicts satisfied=%t", subjectID, requirement.Name, requirement.Status, *requirement.Satisfied)
	}
	wantRemediation := requirementRemediation(requirement.Kind, requirement.Name, requirement.Status)
	if requirement.Remediation != wantRemediation {
		return fmt.Errorf("effective provider trigger subject %q requirement %q remediation does not match canonical secret/%s remediation", subjectID, requirement.Name, requirement.Status)
	}
	if requirement.Source != "credential_store" {
		return fmt.Errorf("effective provider trigger subject %q requirement %q must use credential_store source", subjectID, requirement.Name)
	}
	return nil
}

func validateConnectorRequirement(subjectID string, requirement Requirement) error {
	if requirement.Satisfied == nil || requirement.Status == "" {
		return fmt.Errorf("provider connector subject %q requirement %q must be evaluated", subjectID, requirement.Name)
	}
	allowed := false
	if statuses, ok := connectorRequirementStatuses[requirement.Kind]; ok {
		allowed = statuses[requirement.Status]
	}
	if !allowed {
		return fmt.Errorf("provider connector subject %q requirement %q has invalid %s status %q", subjectID, requirement.Name, requirement.Kind, requirement.Status)
	}
	wantSatisfied := requirementSatisfied(requirement.Kind, requirement.Status)
	if *requirement.Satisfied != wantSatisfied {
		return fmt.Errorf("provider connector subject %q requirement %q status %q contradicts satisfied=%t", subjectID, requirement.Name, requirement.Status, *requirement.Satisfied)
	}
	wantRemediation := requirementRemediation(requirement.Kind, requirement.Name, requirement.Status)
	if requirement.Remediation != wantRemediation {
		return fmt.Errorf("provider connector subject %q requirement %q remediation does not match canonical %s/%s remediation", subjectID, requirement.Name, requirement.Kind, requirement.Status)
	}
	return nil
}

func RenderSubject(subject Subject, verbose bool) string {
	normalized, err := NormalizeSubjects([]Subject{subject})
	if err != nil {
		return "invalid capability subject: " + err.Error()
	}
	subject = normalized[0]
	parts := []string{fmt.Sprintf("%s %s %s",
		userfacing.ProjectHumanCode(userfacing.HumanCodeProviderSubjectKind, string(subject.Kind)),
		subject.ID,
		userfacing.ProjectHumanCode(userfacing.HumanCodeProviderSubjectStatus, string(subject.Status)),
	)}
	if subject.Provenance != "" {
		parts = append(parts, "provenance="+subject.Provenance)
	}
	if subject.SourcePath != "" {
		parts = append(parts, "source_path="+subject.SourcePath)
	}
	if subject.TriggerAdmission != nil {
		admission := subject.TriggerAdmission
		if admission.BindingBlockReason != "" {
			parts = append(parts, "binding_block_reason="+admission.BindingBlockReason)
		}
		if admission.RecoveryOperationID != "" {
			parts = append(parts, "recover: "+admission.RecoveryCommand+" with fresh credentials and complete the required ceremony")
		}
		parts = append(parts,
			"alias="+admission.Alias,
			"transport="+string(admission.Transport),
			"policy_source="+admission.PolicySource,
			"request_authentication="+admission.RequestAuthentication,
			"event="+admission.Event,
			"catalog_generation="+admission.CatalogGeneration,
		)
		if admission.Pack != nil {
			parts = append(parts, "pack="+admission.Pack.ID+"@"+admission.Pack.Version+" manifest_hash="+admission.Pack.ManifestHash)
		}
	}
	for _, requirement := range subject.Requirements {
		parts = append(parts, renderRequirement(requirement))
	}
	for _, capability := range subject.Capabilities {
		phrase := userfacing.ProjectHumanCode(userfacing.HumanCodeProviderCapability, capability.Code)
		if capability.Target != "" {
			phrase += " " + capability.Target
		}
		parts = append(parts, "CAN "+phrase)
	}
	for _, descriptor := range subject.TriggerEvents {
		fields := make([]string, 0, len(descriptor.Fields))
		for _, field := range descriptor.Fields {
			required := "optional"
			if field.Required {
				required = "required"
			}
			carry := "not-carry-eligible"
			if field.CarryEligible {
				carry = "carry-eligible"
			}
			fields = append(fields, field.Name+":"+field.Type+":"+required+":"+carry)
		}
		text := "event_descriptor=" + descriptor.Event + " kind=" + descriptor.Kind
		if len(fields) > 0 {
			text += " fields=" + strings.Join(fields, ",")
		}
		parts = append(parts, text)
	}
	for _, guarantee := range subject.Guarantees {
		parts = append(parts, RenderGuarantee(guarantee))
	}
	if verbose {
		for _, evidence := range subject.Evidence {
			keys := make([]string, 0, len(evidence.Fields))
			for key := range evidence.Fields {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			values := make([]string, 0, len(keys))
			for _, key := range keys {
				values = append(values, key+"="+evidence.Fields[key])
			}
			parts = append(parts, "evidence "+evidence.Kind+": "+strings.Join(values, " "))
		}
	}
	return strings.Join(parts, "; ")
}

func RenderGuarantee(guarantee Guarantee) string {
	phrase := userfacing.ProjectHumanCode(userfacing.HumanCodeProviderGuarantee, guarantee.Code)
	return "guarantee: cannot " + phrase + " - enforced by " + guarantee.EnforcedBy
}

// RenderEffectiveTriggerReadiness projects the concise operational readiness
// facts for one effective inbound trigger without exposing diagnostic identity.
func RenderEffectiveTriggerReadiness(subject Subject) string {
	normalized, err := NormalizeSubjects([]Subject{subject})
	if err != nil {
		return "INVALID · " + err.Error()
	}
	subject = normalized[0]
	if subject.Kind != SubjectProviderTrigger || subject.Applicability != "effective" || subject.TriggerAdmission == nil {
		return "INVALID · effective provider trigger subject required"
	}

	parts := []string{userfacing.ProjectHumanCode(userfacing.HumanCodeProviderSubjectStatus, string(subject.Status))}
	authentication := subject.TriggerAdmission.RequestAuthentication
	parts = append(parts, authentication)
	if subject.TriggerAdmission.BindingBlockReason == "recovery_required" {
		ceremony := " with fresh credentials and complete the required ceremony"
		if subject.TriggerAdmission.Transport == ChannelTransportSession {
			ceremony = " and complete the required session admission and ceremony"
		}
		parts = append(parts, "recovery required", "fix: "+subject.TriggerAdmission.RecoveryCommand+ceremony)
		return strings.Join(parts, " · ")
	}
	if subject.TriggerAdmission.Transport == ChannelTransportSession {
		if subject.Status != StatusReady {
			parts = append(parts, "session admission required")
		}
		return strings.Join(parts, " · ")
	}
	if authentication == "UNAUTHENTICATED" {
		return strings.Join(parts, " · ")
	}

	requirement := subject.Requirements[0]
	status := strings.ToLower(userfacing.ProjectHumanCode(userfacing.HumanCodeProviderRequirementStatus, requirement.Status))
	parts = append(parts, requirement.Name+" "+status)
	if requirement.Remediation != "" && requirement.Satisfied != nil && !*requirement.Satisfied {
		parts = append(parts, "fix: "+requirement.Remediation)
	}
	return strings.Join(parts, " · ")
}

func renderRequirement(requirement Requirement) string {
	name := requirement.Name
	if requirement.Kind == RequirementManagedCredential {
		name = "managed_credential:" + name
	}
	if requirement.Scope == RequirementScopeTarget && requirement.Satisfied == nil {
		return "requires " + name + " (target-scoped)"
	}
	status := requirement.Status
	if status == "" {
		status = "UNKNOWN"
	}
	status = userfacing.ProjectHumanCode(userfacing.HumanCodeProviderRequirementStatus, status)
	text := "requires " + name + "=" + status
	if requirement.Remediation != "" && requirement.Satisfied != nil && !*requirement.Satisfied {
		text += " (fix: " + requirement.Remediation + ")"
	}
	return text
}
