package providertriggers

import (
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io/fs"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/packs"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
	runtimeprovideroutput "github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	"github.com/division-sh/swarm/internal/runtime/triggergeneration"
)

const (
	cannotRunCodeBeforeAdmission = "run_code_before_admission"
	cannotEmitUndeclaredEvents   = "emit_undeclared_events"
	cannotTouchUnboundResources  = "touch_unbound_resources"

	signatureTypeHMACSHA256    = "hmac_sha256"
	signatureTypeHMACSHA1      = "hmac_sha1"
	signatureTypeTokenEquality = "token_equality"
)

type Target struct {
	WebhookSecret string
}

type Request struct {
	Provider        string
	Target          Target
	Method          string
	URL             string
	Body            []byte
	Headers         http.Header
	Payload         any
	ContentType     string
	Query           url.Values
	QueryParseError string
	Form            url.Values
	FormParsed      bool
	FormParseError  string
	Received        time.Time
	UserAgent       string
}

type Delivery struct {
	ProviderEventID           string
	ProviderEventType         string
	Events                    []DeliveryEvent
	Response                  *Response
	AcknowledgeBeforeDispatch bool
	requiredFieldOmissions    []RequiredFieldOmission
}

// RequiredFieldOmission identifies declared names, never request data.
type RequiredFieldOmission struct {
	Event string
	Field string
}

func (d Delivery) RequiredFieldOmissions() []RequiredFieldOmission {
	return append([]RequiredFieldOmission(nil), d.requiredFieldOmissions...)
}

type DeliveryEvent struct {
	Name              events.EventType
	Kind              OutputKind
	Payload           map[string]any
	Authorization     runtimeprovideroutput.Authorization
	AuthorSubjectType string
	AuthorSubjectID   string
}

type Response struct {
	Status      int
	ContentType string
	Body        []byte
}

type Error struct {
	Status  int
	Message string
	cause   *NormalizationError
}

func (e Error) Error() string {
	return e.Message
}

func (e Error) Unwrap() error {
	if e.cause == nil {
		return nil
	}
	return e.cause
}

// Only ProjectDelivery can attach an authenticated projection's schema cause.
// Independent joined failures keep their transient/internal classification.
func NormalizedInputValidationPath(err error) (string, bool) {
	switch cause := err.(type) {
	case Error:
		if cause.Status == http.StatusBadRequest && cause.cause != nil && cause.cause.schemaViolation != nil {
			return cause.cause.Path, true
		}
	case *Error:
		if cause != nil {
			return NormalizedInputValidationPath(*cause)
		}
	case interface{ Unwrap() []error }:
		var first string
		causes := cause.Unwrap()
		for i, child := range causes {
			path, valid := NormalizedInputValidationPath(child)
			if !valid {
				return "", false
			}
			if i == 0 {
				first = path
			}
		}
		return first, len(causes) > 0
	case interface{ Unwrap() error }:
		return NormalizedInputValidationPath(cause.Unwrap())
	}
	return "", false
}

type PackIdentity struct {
	ID           string `json:"id"`
	Version      string `json:"version"`
	ManifestHash string `json:"manifest_hash"`
	Provenance   string `json:"provenance"`
}

type CatalogEntry struct {
	Identity   PackIdentity
	Manifest   Manifest
	SourcePath string
	Source     string
}

type CatalogSnapshot struct {
	generation triggergeneration.Generation
	byProvider map[string]catalogEntryValue
	byID       map[string]catalogEntryValue
}

type catalogEntryValue struct {
	identity packs.PackIdentity
	manifest Manifest
	source   string
}

type LoadedPack struct {
	Identity     packs.PackIdentity
	Manifest     Manifest
	ManifestBody []byte
	Directory    string
	SourcePath   string
	Source       string
}

func (s *CatalogSnapshot) PackDescriptors() []packs.TriggerPackDescriptor {
	if s == nil {
		return nil
	}
	ids := make([]string, 0, len(s.byID))
	for id := range s.byID {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]packs.TriggerPackDescriptor, 0, len(ids))
	for _, id := range ids {
		out = append(out, triggerPackDescriptor(s.byID[id], s.generation))
	}
	return out
}

func (s *CatalogSnapshot) PackDescriptorForProvider(provider string) (packs.TriggerPackDescriptor, bool) {
	if s == nil {
		return packs.TriggerPackDescriptor{}, false
	}
	entry, present := s.byProvider[provider]
	if !present {
		return packs.TriggerPackDescriptor{}, false
	}
	return triggerPackDescriptor(entry, s.generation), true
}

func triggerPackDescriptor(entry catalogEntryValue, generation triggergeneration.Generation) packs.TriggerPackDescriptor {
	events := map[string]packs.TriggerEvent{}
	for _, output := range entry.manifest.OutputManifest() {
		if output.Kind != OutputKindNormalized {
			continue
		}
		fields := make(map[string]packs.TriggerEventField, len(output.Fields))
		for name, projection := range output.Fields {
			projection = projection.normalized()
			fields[name] = packs.TriggerEventField{Schema: projection.Schema, Required: !projection.Optional}
		}
		events[output.Event] = packs.TriggerEvent{Name: output.Event, Fields: fields}
	}
	return packs.TriggerPackDescriptor{Identity: entry.identity, Transport: entry.manifest.Transport(), Provider: entry.manifest.Provider(), Generation: generation, Events: events}
}

// NewCatalogSnapshotFromAdmittedBodies consumes frozen typed BODY admission.
// Byte-only manifests and reconstructed catalog readbacks cannot mint it.
func NewCatalogSnapshotFromAdmittedBodies(manifests ...Manifest) (*CatalogSnapshot, error) {
	snapshot := &CatalogSnapshot{byProvider: map[string]catalogEntryValue{}, byID: map[string]catalogEntryValue{}}
	entries := make([]catalogEntryValue, 0, len(manifests))
	for _, manifest := range manifests {
		if err := manifest.Validate(); err != nil {
			return nil, err
		}
		body := manifest.value.providerBody
		if !body.Valid() || body.SourceValue() != manifest.value.source || body.ProviderKey() != manifest.Provider() {
			return nil, fmt.Errorf("provider trigger catalog requires captured BODY admission")
		}
		identity, err := packs.NewProviderBodyIdentity(body)
		if err != nil {
			return nil, err
		}
		value := catalogEntryValue{identity: identity, manifest: manifest, source: body.Label()}
		if err := recordCatalogEntry(snapshot, value); err != nil {
			return nil, err
		}
		entries = append(entries, value)
	}
	return freezeCatalogSnapshot(snapshot, entries)
}

// ComposeCatalogSnapshots combines immutable admitted entries without repeating
// BODY admission or reconstructing identities from readback.
func ComposeCatalogSnapshots(catalogs ...*CatalogSnapshot) (*CatalogSnapshot, error) {
	snapshot := &CatalogSnapshot{byProvider: map[string]catalogEntryValue{}, byID: map[string]catalogEntryValue{}}
	var entries []catalogEntryValue
	for _, catalog := range catalogs {
		if catalog == nil || !catalog.Generation().Valid() {
			return nil, fmt.Errorf("catalog composition requires admitted snapshots")
		}
		for _, entry := range catalog.byProvider {
			if err := recordCatalogEntry(snapshot, entry); err != nil {
				return nil, err
			}
			entries = append(entries, entry)
		}
	}
	return freezeCatalogSnapshot(snapshot, entries)
}

func recordCatalogEntry(snapshot *CatalogSnapshot, entry catalogEntryValue) error {
	provider := entry.manifest.Provider()
	if existing, exists := snapshot.byProvider[provider]; exists {
		return fmt.Errorf("duplicate provider trigger manifest for %q from %s and %s", provider, existing.source, entry.source)
	}
	if existing, exists := snapshot.byID[entry.identity.ID()]; exists {
		return fmt.Errorf("duplicate provider trigger pack id %q from %s and %s", entry.identity.ID(), existing.source, entry.source)
	}
	snapshot.byProvider[provider] = entry
	snapshot.byID[entry.identity.ID()] = entry
	return nil
}

func freezeCatalogSnapshot(snapshot *CatalogSnapshot, entries []catalogEntryValue) (*CatalogSnapshot, error) {
	generation, err := catalogGeneration(entries)
	if err != nil {
		return nil, err
	}
	snapshot.generation = generation
	return snapshot, nil
}

func NewCatalogSnapshotFromInventory(inventory *packartifact.EffectivePackInventory, runningPlatformVersion string) (*CatalogSnapshot, []LoadedPack, error) {
	if inventory == nil {
		return nil, nil, fmt.Errorf("effective pack inventory is required")
	}
	entries := inventory.Entries()
	loaded := make([]LoadedPack, 0, len(entries))
	for _, entry := range entries {
		body, present := entry.Provider().Body(packmodel.BodyTrigger)
		if !present {
			continue
		}
		pack, err := loadPackBody(body)
		if err != nil {
			return nil, nil, fmt.Errorf("load effective provider trigger pack %q: %w", entry.ID(), err)
		}
		pack.Directory = entry.Directory()
		pack.SourcePath = entry.Directory()
		pack.Source = entry.Source() + ":" + entry.ID()
		loaded = append(loaded, pack)
	}
	if err := validateLoadedPackIdentities(loaded); err != nil {
		return nil, nil, err
	}
	manifests := make([]Manifest, 0, len(loaded))
	for _, pack := range loaded {
		manifests = append(manifests, pack.Manifest)
	}
	snapshot, err := NewCatalogSnapshotFromAdmittedBodies(manifests...)
	if err != nil {
		return nil, nil, err
	}
	return snapshot, loaded, nil
}

func validateLoadedPackIdentities(loaded []LoadedPack) error {
	seen := map[string]LoadedPack{}
	for _, pack := range loaded {
		id := pack.Identity.ID()
		if previous, ok := seen[id]; ok {
			if previous.Identity.Version() == pack.Identity.Version() && previous.Identity.ManifestHash() != pack.Identity.ManifestHash() {
				return fmt.Errorf("competing immutable provider trigger pack identity (%q, %q) from %s and %s has manifest hashes %q and %q", id, pack.Identity.Version(), loadedPackSource(previous), loadedPackSource(pack), previous.Identity.ManifestHash(), pack.Identity.ManifestHash())
			}
			return fmt.Errorf("duplicate provider trigger pack id %q from %s and %s", id, loadedPackSource(previous), loadedPackSource(pack))
		}
		seen[id] = pack
	}
	return nil
}

func loadedPackSource(pack LoadedPack) string {
	provenance := strings.TrimSpace(pack.Identity.Source().Provenance())
	if provenance == "" {
		provenance = "unknown"
	}
	sourcePath := strings.TrimSpace(pack.SourcePath)
	if sourcePath == "" {
		sourcePath = strings.TrimSpace(pack.Directory)
	}
	if sourcePath == "" {
		sourcePath = "unknown"
	}
	return fmt.Sprintf("provenance=%s path=%q pack=%q", provenance, sourcePath, strings.TrimSpace(pack.Identity.ID()))
}

func CatalogEntriesFromLoadedPacks(loaded ...LoadedPack) []CatalogEntry {
	entries := make([]CatalogEntry, 0, len(loaded))
	for _, pack := range loaded {
		entries = append(entries, CatalogEntry{
			Identity: PackIdentity{
				ID: pack.Identity.ID(), Version: pack.Identity.Version(),
				ManifestHash: pack.Identity.ManifestHash(), Provenance: pack.Identity.Source().Provenance(),
			},
			Manifest: pack.Manifest, SourcePath: strings.TrimSpace(pack.SourcePath),
			Source: firstNonEmpty(pack.Source, loadedPackSource(pack)),
		})
	}
	return entries
}

func LoadPackFS(fsys fs.FS, dir, runningPlatformVersion string) (LoadedPack, error) {
	provider, err := packartifact.LoadProviderFS(fsys, dir, runningPlatformVersion)
	if err != nil {
		return LoadedPack{}, err
	}
	body, present := provider.Body(packmodel.BodyTrigger)
	if !present {
		return LoadedPack{}, fmt.Errorf("provider %q has no trigger.yaml BODY", provider.Key())
	}
	return loadPackBody(body)
}

func loadPackBody(body packartifact.ProviderBody) (LoadedPack, error) {
	manifest, err := AdmitBody(body)
	if err != nil {
		return LoadedPack{}, err
	}
	identity, err := packs.NewProviderBodyIdentity(body)
	if err != nil {
		return LoadedPack{}, err
	}
	return LoadedPack{
		Identity:     identity,
		Manifest:     manifest,
		ManifestBody: body.Bytes(),
		Directory:    path.Dir(body.Label()),
		SourcePath:   body.Label(),
		Source:       body.Label(),
	}, nil
}

func DerivedCapabilities(manifest Manifest) packs.Capabilities {
	provider := manifest.Provider()
	eventNames := make([]string, 0, len(manifest.OutputManifest()))
	for _, output := range manifest.OutputManifest() {
		name := strings.TrimSpace(output.Event)
		if output.Kind == OutputKindRaw {
			name = strings.TrimSpace(output.EventName.Literal)
			if name == "" {
				name = strings.TrimSpace(output.EventName.Template)
			}
		}
		if name != "" {
			eventNames = append(eventNames, name)
		}
	}
	sort.Strings(eventNames)
	verifySecret := ""
	httpsRoute, sessionEvents := "/webhooks/{alias}/"+provider, ""
	if manifest.Transport() == packs.ChannelTransportSession {
		httpsRoute, sessionEvents = "", provider
	}
	if manifest.RequiresSecret() {
		verifySecret = provider + ".webhook_signing_secret"
	}
	return packs.Capabilities{
		Can: packs.CanCapabilities{
			ReceiveHTTPSRoute:    httpsRoute,
			ReceiveSessionEvents: sessionEvents,
			VerifySecret:         verifySecret,
			EmitEvents:           eventNames,
			PersistDedupeMarkers: true,
		},
		Cannot: []string{
			cannotEmitUndeclaredEvents,
			cannotRunCodeBeforeAdmission,
			cannotTouchUnboundResources,
		},
	}
}

func DerivedRequires(manifest Manifest) packs.Requires {
	provider := manifest.Provider()
	if manifest.RequiresSecret() {
		return packs.Requires{Secrets: []string{provider + ".webhook_signing_secret"}}
	}
	return packs.Requires{}
}

func (p LoadedPack) CapabilitySubject() (packs.Subject, error) {
	capabilities := DerivedCapabilities(p.Manifest)
	subject := packs.Subject{
		ID:            strings.TrimSpace(p.Identity.ID()),
		Kind:          packs.SubjectProviderTrigger,
		Provider:      p.Manifest.Provider(),
		Source:        "trigger_pack",
		Provenance:    strings.TrimSpace(p.Identity.Source().Provenance()),
		SourcePath:    strings.TrimSpace(p.SourcePath),
		Applicability: "installed",
		TriggerEvents: triggerEventDescriptors(p.Manifest),
	}
	if route := strings.TrimSpace(capabilities.Can.ReceiveHTTPSRoute); route != "" {
		subject.Capabilities = append(subject.Capabilities, packs.Capability{Code: packs.CapabilityReceiveHTTPSRoute, Target: route})
	}
	if session := capabilities.Can.ReceiveSessionEvents; session != "" {
		subject.Capabilities = append(subject.Capabilities, packs.Capability{Code: packs.CapabilityReceiveSessionEvents, Target: session})
	}
	if secret := strings.TrimSpace(capabilities.Can.VerifySecret); secret != "" {
		subject.Capabilities = append(subject.Capabilities, packs.Capability{Code: packs.CapabilityVerifySecret, Target: secret})
	}
	for _, event := range capabilities.Can.EmitEvents {
		subject.Capabilities = append(subject.Capabilities, packs.Capability{Code: packs.CapabilityEmitEvent, Target: strings.TrimSpace(event)})
	}
	if capabilities.Can.PersistDedupeMarkers {
		subject.Capabilities = append(subject.Capabilities, packs.Capability{Code: packs.CapabilityPersistDedupeMarkers})
	}
	for _, code := range capabilities.Cannot {
		guarantee, err := packs.NewGuarantee(code)
		if err != nil {
			return packs.Subject{}, err
		}
		subject.Guarantees = append(subject.Guarantees, guarantee)
	}
	for _, secret := range DerivedRequires(p.Manifest).Secrets {
		subject.Requirements = append(subject.Requirements, packs.TargetScopedRequirement(packs.RequirementSecret, secret))
	}
	normalized, err := packs.NormalizeSubjects([]packs.Subject{subject})
	if err != nil {
		return packs.Subject{}, err
	}
	return normalized[0], nil
}

func triggerEventDescriptors(manifest Manifest) []packs.TriggerEventDescriptor {
	entries := manifest.EventCatalogEntries()
	out := make([]packs.TriggerEventDescriptor, 0, len(entries))
	for _, output := range manifest.OutputManifest() {
		name := strings.TrimSpace(output.Event)
		if output.Kind == OutputKindRaw {
			name = strings.TrimSpace(output.EventName.Literal)
			if name == "" {
				name = strings.TrimSpace(output.EventName.Template)
			}
		}
		descriptor := packs.TriggerEventDescriptor{Event: name, Kind: string(output.Kind)}
		if entry, ok := entries[name]; ok {
			for fieldName, field := range entry.Payload.Properties {
				isRequired := output.Kind == OutputKindRaw
				if projection, declared := output.Fields[fieldName]; declared {
					isRequired = !projection.Optional
				}
				descriptor.Fields = append(descriptor.Fields, packs.TriggerEventFieldDescriptor{
					Name: fieldName, Type: field.Type, Required: isRequired,
					CarryEligible: output.Kind == OutputKindNormalized && isRequired,
				})
			}
		}
		out = append(out, descriptor)
	}
	return out
}

func (s *CatalogSnapshot) Generation() triggergeneration.Generation {
	if s == nil {
		return triggergeneration.Generation{}
	}
	return s.generation
}

func (s *CatalogSnapshot) VerifyProviderOutputAuthorization(authorization runtimeprovideroutput.Authorization) error {
	if !authorization.Valid() {
		return fmt.Errorf("provider-output authorization is incomplete")
	}
	if s == nil || !s.generation.Valid() {
		return fmt.Errorf("verified provider-trigger catalog is unavailable")
	}
	if !s.generation.Equal(authorization.Generation()) {
		return fmt.Errorf("catalog generation %q does not match current generation %q", authorization.Generation().Diagnostic(), s.generation.Diagnostic())
	}
	entry, ok := s.byID[authorization.PackID()]
	if !ok {
		return fmt.Errorf("pack %q is not present in the current verified catalog", authorization.PackID())
	}
	if entry.identity.Version() != authorization.PackVersion() || entry.identity.ManifestHash() != authorization.ManifestHash() {
		return fmt.Errorf("pack %q version/hash does not match the current verified catalog", authorization.PackID())
	}
	if entry.manifest.Provider() != authorization.Provider() {
		return fmt.Errorf("pack %q does not own provider %q", authorization.PackID(), authorization.Provider())
	}
	for _, output := range entry.manifest.value.definition.outputs {
		if output.Kind == OutputKindNormalized && output.Event == authorization.Event() {
			return nil
		}
	}
	return fmt.Errorf("pack %q does not declare normalized event %q", authorization.PackID(), authorization.Event())
}

func (s *CatalogSnapshot) EntryByProvider(provider string) (CatalogEntry, bool) {
	entry, ok := s.entryValueByProvider(provider)
	if !ok {
		return CatalogEntry{}, false
	}
	return entry.readback(), true
}

func (s *CatalogSnapshot) EntryByID(id string) (CatalogEntry, bool) {
	entry, ok := s.entryValueByID(id)
	if !ok {
		return CatalogEntry{}, false
	}
	return entry.readback(), true
}

func (s *CatalogSnapshot) Entries() []CatalogEntry {
	if s == nil {
		return nil
	}
	out := make([]CatalogEntry, 0, len(s.byID))
	for _, entry := range s.byID {
		out = append(out, entry.readback())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Identity.ID < out[j].Identity.ID })
	return out
}

func (s *CatalogSnapshot) entryValueByProvider(provider string) (catalogEntryValue, bool) {
	if s == nil {
		return catalogEntryValue{}, false
	}
	entry, ok := s.byProvider[provider]
	return entry, ok
}

func (s *CatalogSnapshot) entryValueByID(id string) (catalogEntryValue, bool) {
	if s == nil {
		return catalogEntryValue{}, false
	}
	entry, ok := s.byID[strings.TrimSpace(id)]
	return entry, ok
}

func (entry catalogEntryValue) readback() CatalogEntry {
	source := entry.identity.Source()
	return CatalogEntry{
		Identity: PackIdentity{
			ID:           entry.identity.ID(),
			Version:      entry.identity.Version(),
			ManifestHash: entry.identity.ManifestHash(),
			Provenance:   source.Provenance(),
		},
		Manifest:   entry.manifest,
		SourcePath: source.Path(),
		Source:     entry.source,
	}
}

func catalogGeneration(entries []catalogEntryValue) (triggergeneration.Generation, error) {
	type tuple struct {
		ID, Provider, Version, ManifestHash, Provenance string
	}
	tuples := make([]tuple, 0, len(entries))
	for _, entry := range entries {
		source := entry.identity.Source()
		tuples = append(tuples, tuple{
			ID: entry.identity.ID(), Provider: entry.manifest.Provider(),
			Version: entry.identity.Version(), ManifestHash: entry.identity.ManifestHash(),
			Provenance: source.Provenance(),
		})
	}
	sort.Slice(tuples, func(i, j int) bool { return tuples[i].ID < tuples[j].ID })
	body, err := json.Marshal(tuples)
	if err != nil {
		return triggergeneration.Generation{}, fmt.Errorf("encode provider trigger catalog generation: %w", err)
	}
	return triggergeneration.FromCanonicalBytes(body), nil
}

func (req Request) withProvider(provider string) Request {
	req.Provider = provider
	return req
}

type manifestDefinition struct {
	Provider              string                    `yaml:"provider,omitempty"`
	Transport             packs.ChannelTransport    `yaml:"transport,omitempty"`
	PayloadObjectRequired bool                      `yaml:"payload_object_required,omitempty"`
	PayloadObjectError    string                    `yaml:"payload_object_error,omitempty"`
	PayloadSource         string                    `yaml:"payload_source,omitempty"`
	Secret                SecretManifest            `yaml:"secret,omitempty"`
	Signature             SignatureManifest         `yaml:"signature,omitempty"`
	Challenge             *ChallengeManifest        `yaml:"challenge,omitempty"`
	DeliveryCondition     *ConditionManifest        `yaml:"delivery_condition,omitempty"`
	DeliveryID            ValueSource               `yaml:"delivery_id,omitempty"`
	EventType             ValueSource               `yaml:"event_type,omitempty"`
	EventName             EventNameManifest         `yaml:"event_name,omitempty"`
	NormalizedEvents      []NormalizedEventManifest `yaml:"normalized_events,omitempty"`
	Ack                   AckManifest               `yaml:"ack,omitempty"`
	RedactKeys            []string                  `yaml:"redact_keys,omitempty"`
	Metadata              map[string]string         `yaml:"metadata,omitempty"`
	outputs               []OutputManifest
}

type SecretManifest struct {
	Required bool `yaml:"required,omitempty"`
}

type SignatureManifest struct {
	Type           string             `yaml:"type,omitempty"`
	Encoding       string             `yaml:"encoding,omitempty"`
	Header         string             `yaml:"header,omitempty"`
	Prefix         string             `yaml:"prefix,omitempty"`
	SignedPayload  string             `yaml:"signed_payload,omitempty"`
	SignatureParam string             `yaml:"signature_param,omitempty"`
	MissingError   string             `yaml:"missing_error,omitempty"`
	InvalidError   string             `yaml:"invalid_error,omitempty"`
	Timestamp      *TimestampManifest `yaml:"timestamp,omitempty"`
}

type TimestampManifest struct {
	Header       string `yaml:"header,omitempty"`
	Param        string `yaml:"param,omitempty"`
	Tolerance    string `yaml:"tolerance,omitempty"`
	MissingError string `yaml:"missing_error,omitempty"`
	InvalidError string `yaml:"invalid_error,omitempty"`
	StaleError   string `yaml:"stale_error,omitempty"`
}

type ChallengeManifest struct {
	When     ConditionManifest `yaml:"when,omitempty"`
	Response ResponseManifest  `yaml:"response,omitempty"`
}

type ResponseManifest struct {
	JSONPath    string `yaml:"json_path,omitempty"`
	MissingErr  string `yaml:"missing_error,omitempty"`
	ContentType string `yaml:"content_type,omitempty"`
	Status      int    `yaml:"status,omitempty"`
}

type ConditionManifest struct {
	JSONPath     string `yaml:"json_path,omitempty"`
	Equals       string `yaml:"equals,omitempty"`
	Normalize    bool   `yaml:"normalize,omitempty"`
	MissingError string `yaml:"missing_error,omitempty"`
	MismatchErr  string `yaml:"mismatch_error,omitempty"`
}

type ValueSource struct {
	Header       string `yaml:"header,omitempty"`
	JSONPath     string `yaml:"json_path,omitempty"`
	FormParam    string `yaml:"form_param,omitempty"`
	QueryParam   string `yaml:"query_param,omitempty"`
	Literal      string `yaml:"literal,omitempty"`
	Required     bool   `yaml:"required,omitempty"`
	MissingError string `yaml:"missing_error,omitempty"`
}

type EventNameManifest struct {
	Literal  string `yaml:"literal,omitempty"`
	Template string `yaml:"template,omitempty"`
}

func (m EventNameManifest) Accepts(eventName string) bool {
	eventName = strings.TrimSpace(eventName)
	if eventName == "" {
		return false
	}
	if literal := strings.TrimSpace(m.Literal); literal != "" {
		return eventName == literal
	}
	template := strings.TrimSpace(m.Template)
	if strings.Count(template, "{event_type}") != 1 {
		return false
	}
	prefix, suffix, _ := strings.Cut(template, "{event_type}")
	if !strings.HasPrefix(eventName, prefix) || !strings.HasSuffix(eventName, suffix) {
		return false
	}
	middle := strings.TrimSuffix(strings.TrimPrefix(eventName, prefix), suffix)
	return strings.TrimSpace(middle) != ""
}

type AckManifest struct {
	Mode string `yaml:"mode,omitempty"`
}

func ParseManifest(body []byte) (Manifest, error) {
	return parseManifestStrict(body)
}

func parseManifestStrict(body []byte) (Manifest, error) {
	return parseManifestAt(body, "trigger.yaml")
}

func (m manifestDefinition) validate() error {
	provider, err := m.validateProviderTransport()
	if err != nil {
		return err
	}
	signatureType := strings.TrimSpace(m.Signature.Type)
	if m.Secret.Required && signatureType == "" {
		return fmt.Errorf("%s manifest requires signature when secret is required", provider)
	}
	if signatureType != "" && !m.Secret.Required {
		return fmt.Errorf("provider trigger manifest %q declares signature.type %q with secret.required false; signed request authentication requires secret.required true", provider, signatureType)
	}
	switch strings.TrimSpace(m.PayloadSource) {
	case "", "form":
	default:
		return fmt.Errorf("%s manifest has unsupported payload_source %q", provider, m.PayloadSource)
	}
	if signatureType != "" {
		switch signatureType {
		case signatureTypeHMACSHA256, signatureTypeHMACSHA1, signatureTypeTokenEquality:
		default:
			return fmt.Errorf("%s manifest has unsupported signature type %q", provider, m.Signature.Type)
		}
		if strings.TrimSpace(m.Signature.Header) == "" {
			return fmt.Errorf("%s manifest signature header is required", provider)
		}
		switch signatureType {
		case signatureTypeHMACSHA256, signatureTypeHMACSHA1:
			switch m.Signature.digestEncoding() {
			case "hex", "base64":
			default:
				return fmt.Errorf("%s manifest has unsupported signature encoding %q", provider, m.Signature.Encoding)
			}
			switch strings.TrimSpace(m.Signature.SignedPayload) {
			case "raw_body", "slack_v0", "timestamp_dot_raw_body", "url_plus_sorted_form":
			default:
				return fmt.Errorf("%s manifest has unsupported signed_payload %q", provider, m.Signature.SignedPayload)
			}
			switch strings.TrimSpace(m.Signature.SignedPayload) {
			case "slack_v0", "timestamp_dot_raw_body":
				if m.Signature.Timestamp == nil {
					return fmt.Errorf("%s manifest timestamp is required for %s", provider, m.Signature.SignedPayload)
				}
			}
			if strings.TrimSpace(m.Signature.SignedPayload) == "url_plus_sorted_form" && m.Signature.digestEncoding() != "base64" {
				return fmt.Errorf("%s manifest url_plus_sorted_form signatures require base64 encoding", provider)
			}
			if strings.TrimSpace(m.Signature.SignedPayload) == "url_plus_sorted_form" && signatureType != signatureTypeHMACSHA1 {
				return fmt.Errorf("%s manifest url_plus_sorted_form signatures require hmac_sha1", provider)
			}
		case signatureTypeTokenEquality:
			if !m.Secret.Required {
				return fmt.Errorf("%s manifest token_equality requires secret.required", provider)
			}
			if strings.TrimSpace(m.Signature.Encoding) != "" {
				return fmt.Errorf("%s manifest token_equality must not set encoding", provider)
			}
			if strings.TrimSpace(m.Signature.Prefix) != "" {
				return fmt.Errorf("%s manifest token_equality must not set prefix", provider)
			}
			if strings.TrimSpace(m.Signature.SignedPayload) != "" {
				return fmt.Errorf("%s manifest token_equality must not set signed_payload", provider)
			}
			if strings.TrimSpace(m.Signature.SignatureParam) != "" {
				return fmt.Errorf("%s manifest token_equality must not set signature_param", provider)
			}
			if m.Signature.Timestamp != nil {
				return fmt.Errorf("%s manifest token_equality must not set timestamp", provider)
			}
		}
	}
	if err := validateValueSource(provider, "delivery_id", m.DeliveryID); err != nil {
		return err
	}
	if m.DeliveryID.Required && m.DeliveryID.sourceCount() == 0 {
		return fmt.Errorf("%s manifest delivery_id source is required", provider)
	}
	if err := validateValueSource(provider, "event_type", m.EventType); err != nil {
		return err
	}
	if m.EventType.Required && m.EventType.sourceCount() == 0 {
		return fmt.Errorf("%s manifest event_type source is required", provider)
	}
	if m.Challenge != nil {
		if err := validateJSONPath(provider, "challenge.when.json_path", m.Challenge.When.JSONPath); err != nil {
			return err
		}
		if err := validateJSONPath(provider, "challenge.response.json_path", m.Challenge.Response.JSONPath); err != nil {
			return err
		}
	}
	if m.DeliveryCondition != nil {
		if err := validateJSONPath(provider, "delivery_condition.json_path", m.DeliveryCondition.JSONPath); err != nil {
			return err
		}
	}
	if err := validateRawEventName(provider, m.EventName); err != nil {
		return err
	}
	switch strings.TrimSpace(m.Ack.Mode) {
	case "", "durable_before_dispatch":
	default:
		return fmt.Errorf("%s manifest has unsupported ack mode %q", provider, m.Ack.Mode)
	}
	for key, source := range m.Metadata {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("%s manifest metadata key is required", provider)
		}
		switch strings.TrimSpace(source) {
		case "user_agent", "delivery_id", "event_type":
		default:
			return fmt.Errorf("%s manifest metadata %q has unsupported source %q", provider, key, source)
		}
	}
	if err := m.validateNormalizedEvents(); err != nil {
		return err
	}
	return nil
}

func (m manifestDefinition) validateProviderTransport() (string, error) {
	provider := m.Provider
	if err := runtimepaths.ValidateFlowSegment(provider); err != nil {
		return "", fmt.Errorf("provider requires its exact portable directory key: %w", err)
	}
	if m.Transport != packs.ChannelTransportSession {
		return provider, nil
	}
	for _, source := range []ValueSource{m.DeliveryID, m.EventType} {
		if source.Header != "" || source.QueryParam != "" || source.FormParam != "" || !source.Required || source.sourceCount() != 1 {
			return "", fmt.Errorf("%s session manifest requires exact payload delivery_id and event_type; HTTP sources are forbidden", provider)
		}
	}
	if m.Ack.Mode != "durable_before_dispatch" {
		return "", fmt.Errorf("%s session manifest requires ack.mode durable_before_dispatch", provider)
	}
	return provider, nil
}

type manifestAdmission struct {
	request    Request
	provider   string
	deliveryID string
	eventType  string
	response   *Response
}

func (m manifestDefinition) admitRequest(req Request) (manifestAdmission, error) {
	provider := m.Provider
	secret := strings.TrimSpace(req.Target.WebhookSecret)
	if m.Secret.Required && secret == "" {
		return manifestAdmission{}, unauthorized(provider + " webhook signing secret is required")
	}
	if m.Signature.Type != "" {
		if err := m.verifySignature(secret, req); err != nil {
			return manifestAdmission{}, err
		}
	}
	return m.admitAuthenticatedPayload(req)
}

func (m manifestDefinition) validatePayloadObject(payload any) error {
	if m.PayloadObjectRequired {
		if _, ok := payload.(map[string]any); !ok {
			return badRequest(firstNonEmpty(m.PayloadObjectError, m.Provider+" payload object is required"))
		}
	}
	return nil
}

// Transport authentication precedes this shared BODY entry. It is private so
// structural request data cannot mint an admitted request or publication grant.
func (m manifestDefinition) admitAuthenticatedPayload(req Request) (manifestAdmission, error) {
	provider := m.Provider
	if err := m.validatePayloadObject(req.Payload); err != nil {
		return manifestAdmission{}, err
	}
	if m.Challenge != nil {
		matched, err := m.Challenge.When.Evaluate(req.Payload)
		if err != nil {
			return manifestAdmission{}, err
		}
		if matched {
			value, ok := stringFromJSONPath(req.Payload, m.Challenge.Response.JSONPath)
			if !ok || strings.TrimSpace(value) == "" {
				return manifestAdmission{}, badRequest(firstNonEmpty(m.Challenge.Response.MissingErr, provider+" challenge is required"))
			}
			status := m.Challenge.Response.Status
			if status == 0 {
				status = http.StatusOK
			}
			contentType := firstNonEmpty(m.Challenge.Response.ContentType, "text/plain; charset=utf-8")
			return manifestAdmission{request: req, provider: provider, response: &Response{Status: status, ContentType: contentType, Body: []byte(value)}}, nil
		}
	}
	if m.DeliveryCondition != nil {
		matched, err := m.DeliveryCondition.Evaluate(req.Payload)
		if err != nil {
			return manifestAdmission{}, err
		}
		if !matched {
			return manifestAdmission{}, badRequest(firstNonEmpty(m.DeliveryCondition.MismatchErr, "unsupported "+provider+" payload type"))
		}
	}
	deliveryID, ok := m.DeliveryID.Resolve(req)
	if !ok || strings.TrimSpace(deliveryID) == "" {
		return manifestAdmission{}, badRequest(firstNonEmpty(m.DeliveryID.MissingError, provider+" delivery id is required"))
	}
	rawEventType, ok := m.EventType.Resolve(req)
	if !ok || strings.TrimSpace(rawEventType) == "" {
		return manifestAdmission{}, badRequest(firstNonEmpty(m.EventType.MissingError, provider+" event type is required"))
	}
	eventType := NormalizeEventToken(rawEventType)
	return manifestAdmission{request: req, provider: provider, deliveryID: strings.TrimSpace(deliveryID), eventType: eventType}, nil
}

func (m manifestDefinition) projectAdmission(admitted manifestAdmission) (Delivery, error) {
	if admitted.response != nil {
		return Delivery{Response: admitted.response}, nil
	}
	req := admitted.request
	provider := admitted.provider
	deliveryID := admitted.deliveryID
	eventType := admitted.eventType
	payload := m.buildPublishPayload(provider, deliveryID, eventType, req)
	body := req.Payload
	if strings.TrimSpace(m.PayloadSource) == "form" {
		body = payload["payload"]
	}
	var omissions []RequiredFieldOmission
	normalized, err := m.normalizedDeliveryEvents(body, eventType, &omissions)
	if err != nil {
		return Delivery{}, err
	}
	outputs := make([]DeliveryEvent, 0, 1+len(normalized))
	outputs = append(outputs, DeliveryEvent{
		Name: events.EventType(m.resolveEventName(eventType)), Kind: OutputKindRaw, Payload: payload,
	})
	outputs = append(outputs, normalized...)
	return Delivery{
		ProviderEventID:           deliveryID,
		ProviderEventType:         eventType,
		Events:                    outputs,
		AcknowledgeBeforeDispatch: strings.TrimSpace(m.Ack.Mode) == "durable_before_dispatch",
		requiredFieldOmissions:    omissions,
	}, nil
}

func (m manifestDefinition) verifySignature(secret string, req Request) error {
	if strings.TrimSpace(secret) == "" {
		return unauthorized(m.Provider + " webhook signing secret is required")
	}
	if strings.TrimSpace(m.Signature.Type) == signatureTypeTokenEquality {
		return m.verifyTokenEquality(secret, req)
	}
	sigHeader := strings.TrimSpace(req.Headers.Get(m.Signature.Header))
	if sigHeader == "" {
		return unauthorized(firstNonEmpty(m.Signature.MissingError, "signature is required"))
	}
	var (
		timestamp  string
		candidates []string
	)
	if strings.TrimSpace(m.Signature.SignatureParam) != "" {
		params, err := parseHeaderParams(sigHeader)
		if err != nil {
			return unauthorized(firstNonEmpty(m.Signature.InvalidError, "invalid signature"))
		}
		timestampValues := params.Values(firstNonEmpty(m.Signature.TimestampParam(), "t"))
		if len(timestampValues) > 1 {
			return unauthorized(firstNonEmpty(m.Signature.InvalidError, "invalid signature"))
		}
		if len(timestampValues) > 0 {
			timestamp = timestampValues[0]
		}
		candidates = params.Values(strings.TrimSpace(m.Signature.SignatureParam))
	} else {
		if m.Signature.Prefix != "" {
			lower := strings.ToLower(sigHeader)
			prefix := strings.ToLower(m.Signature.Prefix)
			if !strings.HasPrefix(lower, prefix) {
				return unauthorized(firstNonEmpty(m.Signature.MissingError, "signature is required"))
			}
			candidates = []string{strings.TrimSpace(sigHeader[len(m.Signature.Prefix):])}
		} else {
			candidates = []string{sigHeader}
		}
	}
	if m.Signature.Timestamp != nil {
		var err error
		timestamp, err = m.Signature.Timestamp.Resolve(timestamp, req)
		if err != nil {
			return err
		}
	}
	if len(candidates) == 0 {
		return unauthorized(firstNonEmpty(m.Signature.MissingError, "signature is required"))
	}
	signedPayload, err := m.Signature.signedPayload(timestamp, req)
	if err != nil {
		return err
	}
	hashFunc, err := m.Signature.hashFunc()
	if err != nil {
		return err
	}
	mac := hmac.New(hashFunc, []byte(strings.TrimSpace(secret)))
	_, _ = mac.Write(signedPayload)
	expected := m.Signature.encodeDigest(mac.Sum(nil))
	for _, candidate := range candidates {
		if m.Signature.signatureEqual(candidate, expected) {
			return nil
		}
	}
	return unauthorized(firstNonEmpty(m.Signature.InvalidError, "invalid signature"))
}

func (m manifestDefinition) verifyTokenEquality(secret string, req Request) error {
	values := req.Headers.Values(m.Signature.Header)
	if len(values) == 0 || strings.TrimSpace(values[0]) == "" {
		return unauthorized(firstNonEmpty(m.Signature.MissingError, "signature is required"))
	}
	if len(values) != 1 {
		return unauthorized(firstNonEmpty(m.Signature.InvalidError, "invalid signature"))
	}
	token := strings.TrimSpace(values[0])
	if hmac.Equal([]byte(token), []byte(strings.TrimSpace(secret))) {
		return nil
	}
	return unauthorized(firstNonEmpty(m.Signature.InvalidError, "invalid signature"))
}

func (s SignatureManifest) TimestampParam() string {
	if s.Timestamp == nil {
		return ""
	}
	return strings.TrimSpace(s.Timestamp.Param)
}

func (s SignatureManifest) hashFunc() (func() hash.Hash, error) {
	switch strings.TrimSpace(s.Type) {
	case signatureTypeHMACSHA256:
		return sha256.New, nil
	case signatureTypeHMACSHA1:
		return sha1.New, nil
	default:
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
}

func (s SignatureManifest) digestEncoding() string {
	encoding := strings.TrimSpace(s.Encoding)
	if encoding == "" {
		return "hex"
	}
	return encoding
}

func (s SignatureManifest) encodeDigest(sum []byte) string {
	switch s.digestEncoding() {
	case "base64":
		return base64.StdEncoding.EncodeToString(sum)
	default:
		return hex.EncodeToString(sum)
	}
}

func (s SignatureManifest) signatureEqual(candidate, expected string) bool {
	candidate = strings.TrimSpace(candidate)
	if s.digestEncoding() == "hex" {
		candidate = strings.ToLower(candidate)
		expected = strings.ToLower(expected)
	}
	return hmac.Equal([]byte(candidate), []byte(expected))
}

func (s SignatureManifest) signedPayload(timestamp string, req Request) ([]byte, error) {
	switch strings.TrimSpace(s.SignedPayload) {
	case "raw_body":
		return req.Body, nil
	case "slack_v0":
		return []byte("v0:" + timestamp + ":" + string(req.Body)), nil
	case "timestamp_dot_raw_body":
		return []byte(timestamp + "." + string(req.Body)), nil
	case "url_plus_sorted_form":
		return signedPayloadURLPlusSortedForm(s, req)
	default:
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
}

func (t TimestampManifest) Resolve(paramTimestamp string, req Request) (string, error) {
	raw := strings.TrimSpace(paramTimestamp)
	if strings.TrimSpace(t.Header) != "" {
		raw = strings.TrimSpace(req.Headers.Get(t.Header))
	}
	if raw == "" {
		return "", unauthorized(firstNonEmpty(t.MissingError, "signature timestamp is required"))
	}
	secs, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return "", unauthorized(firstNonEmpty(t.InvalidError, "invalid signature timestamp"))
	}
	if strings.TrimSpace(t.Tolerance) != "" {
		tolerance, err := time.ParseDuration(strings.TrimSpace(t.Tolerance))
		if err != nil {
			return "", unauthorized(firstNonEmpty(t.InvalidError, "invalid signature timestamp"))
		}
		requestTime := time.Unix(secs, 0).UTC()
		now := req.Received.UTC()
		if requestTime.After(now.Add(tolerance)) || requestTime.Before(now.Add(-tolerance)) {
			return "", unauthorized(firstNonEmpty(t.StaleError, "stale signature timestamp"))
		}
	}
	return raw, nil
}

func (c ConditionManifest) Evaluate(payload any) (bool, error) {
	value, ok := stringFromJSONPath(payload, c.JSONPath)
	if !ok || strings.TrimSpace(value) == "" {
		if c.MissingError != "" {
			return false, badRequest(c.MissingError)
		}
		return false, nil
	}
	if c.Normalize {
		value = NormalizeEventToken(value)
	}
	expected := c.Equals
	if c.Normalize {
		expected = NormalizeEventToken(expected)
	}
	return value == expected, nil
}

func (s ValueSource) Resolve(req Request) (string, bool) {
	if strings.TrimSpace(s.Literal) != "" {
		return strings.TrimSpace(s.Literal), true
	}
	if strings.TrimSpace(s.Header) != "" {
		value := strings.TrimSpace(req.Headers.Get(s.Header))
		return value, value != ""
	}
	if strings.TrimSpace(s.JSONPath) != "" {
		return stringFromJSONPath(req.Payload, s.JSONPath)
	}
	if strings.TrimSpace(s.FormParam) != "" {
		return singleParamValue(req.Form, s.FormParam)
	}
	if strings.TrimSpace(s.QueryParam) != "" {
		return singleParamValue(req.Query, s.QueryParam)
	}
	return "", false
}

func (m manifestDefinition) resolveEventName(eventType string) string {
	if name := strings.TrimSpace(m.EventName.Literal); name != "" {
		return name
	}
	name := strings.TrimSpace(m.EventName.Template)
	name = strings.ReplaceAll(name, "{event_type}", eventType)
	return name
}

func (m manifestDefinition) buildPublishPayload(provider, deliveryID, eventType string, req Request) map[string]any {
	rawPayload := redactPayload(req.Payload, m.RedactKeys)
	if strings.TrimSpace(m.PayloadSource) == "form" {
		rawPayload = redactPayload(formValuesPayload(req.Form), m.RedactKeys)
	}
	headers := make(map[string]any, len(m.Metadata))
	for key, source := range m.Metadata {
		switch source {
		case "user_agent":
			headers[key] = req.UserAgent
		case "delivery_id":
			headers[key] = deliveryID
		case "event_type":
			headers[key] = eventType
		}
	}
	return map[string]any{
		"provider":             provider,
		"event_type":           strings.TrimSpace(eventType),
		"provider_event_type":  strings.TrimSpace(eventType),
		"provider_event_id":    strings.TrimSpace(deliveryID),
		"provider_delivery_id": strings.TrimSpace(deliveryID),
		"payload":              rawPayload,
		"headers":              headers,
		"received_at":          req.Received.UTC().Format(time.RFC3339),
	}
}

func signedPayloadURLPlusSortedForm(s SignatureManifest, req Request) ([]byte, error) {
	if strings.TrimSpace(req.URL) == "" {
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
	if strings.TrimSpace(req.QueryParseError) != "" || strings.TrimSpace(req.FormParseError) != "" {
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
	if !req.FormParsed {
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
	if hasDuplicateValues(req.Query) || hasDuplicateValues(req.Form) {
		return nil, unauthorized(firstNonEmpty(s.InvalidError, "invalid signature"))
	}
	keys := make([]string, 0, len(req.Form))
	for key := range req.Form {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(req.URL)
	for _, key := range keys {
		b.WriteString(key)
		b.WriteString(req.Form.Get(key))
	}
	return []byte(b.String()), nil
}

func hasDuplicateValues(values url.Values) bool {
	for _, items := range values {
		if len(items) > 1 {
			return true
		}
	}
	return false
}

func singleParamValue(values url.Values, key string) (string, bool) {
	items := values[strings.TrimSpace(key)]
	if len(items) != 1 {
		return "", false
	}
	value := strings.TrimSpace(items[0])
	return value, value != ""
}

func formValuesPayload(values url.Values) map[string]any {
	payload := make(map[string]any, len(values))
	for key, items := range values {
		if len(items) == 1 {
			payload[key] = items[0]
			continue
		}
		copied := make([]any, 0, len(items))
		for _, item := range items {
			copied = append(copied, item)
		}
		payload[key] = copied
	}
	return payload
}

func stringFromJSONPath(payload any, path string) (string, bool) {
	value, ok := valueFromJSONPath(payload, path)
	if !ok {
		return "", false
	}
	switch t := value.(type) {
	case string:
		return strings.TrimSpace(t), strings.TrimSpace(t) != ""
	case json.Number:
		return strings.TrimSpace(t.String()), strings.TrimSpace(t.String()) != ""
	case float64:
		return strings.TrimSpace(strconv.FormatFloat(t, 'f', -1, 64)), true
	default:
		return "", false
	}
}

func valueFromJSONPath(payload any, path string) (any, bool) {
	path = strings.TrimSpace(path)
	if path == "$" {
		return payload, true
	}
	if !strings.HasPrefix(path, "$.") {
		return nil, false
	}
	current := payload
	for _, part := range strings.Split(strings.TrimPrefix(path, "$."), ".") {
		obj, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = obj[part]
		if !ok {
			return nil, false
		}
	}
	return current, true
}

func validateJSONPath(provider, field, path string) error {
	path = strings.TrimSpace(path)
	if path == "" || path == "$" {
		return nil
	}
	if !strings.HasPrefix(path, "$.") {
		return fmt.Errorf("%s manifest %s has unsupported json_path %q", provider, field, path)
	}
	parts := strings.Split(strings.TrimPrefix(path, "$."), ".")
	for _, part := range parts {
		if strings.TrimSpace(part) == "" || !validJSONPathSegment(part) {
			return fmt.Errorf("%s manifest %s has unsupported json_path %q", provider, field, path)
		}
	}
	return nil
}

func validateValueSource(provider, field string, source ValueSource) error {
	if source.sourceCount() > 1 {
		return fmt.Errorf("%s manifest %s must use exactly one source", provider, field)
	}
	return validateJSONPath(provider, field+".json_path", source.JSONPath)
}

func (s ValueSource) sourceCount() int {
	count := 0
	for _, value := range []string{s.Header, s.JSONPath, s.FormParam, s.QueryParam, s.Literal} {
		if strings.TrimSpace(value) != "" {
			count++
		}
	}
	return count
}

func validJSONPathSegment(part string) bool {
	for _, r := range part {
		if r >= 'a' && r <= 'z' {
			continue
		}
		if r >= 'A' && r <= 'Z' {
			continue
		}
		if r >= '0' && r <= '9' {
			continue
		}
		if r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func redactPayload(payload any, keys []string) any {
	if len(keys) == 0 {
		return payload
	}
	keySet := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		keySet[strings.ToLower(strings.TrimSpace(key))] = struct{}{}
	}
	return redactValue(payload, keySet)
}

func redactValue(payload any, keys map[string]struct{}) any {
	switch v := payload.(type) {
	case map[string]any:
		redacted := make(map[string]any, len(v))
		for key, value := range v {
			if _, ok := keys[strings.ToLower(key)]; ok {
				redacted[key] = "[redacted]"
				continue
			}
			redacted[key] = redactValue(value, keys)
		}
		return redacted
	case []any:
		redacted := make([]any, len(v))
		for i, value := range v {
			redacted[i] = redactValue(value, keys)
		}
		return redacted
	default:
		return v
	}
}

type headerParams map[string][]string

func parseHeaderParams(header string) (headerParams, error) {
	out := make(headerParams)
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty signature parameter")
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("malformed signature parameter")
		}
		key := strings.TrimSpace(kv[0])
		value := strings.TrimSpace(kv[1])
		if key == "" || value == "" {
			return nil, fmt.Errorf("empty signature parameter")
		}
		out[key] = append(out[key], value)
	}
	return out, nil
}

func (p headerParams) Values(key string) []string {
	values := p[strings.TrimSpace(key)]
	out := make([]string, 0, len(values))
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			out = append(out, strings.TrimSpace(value))
		}
	}
	return out
}

func NormalizeEventToken(raw string) string {
	token := strings.TrimSpace(strings.ToLower(raw))
	token = strings.ReplaceAll(token, ".", "_")
	token = strings.ReplaceAll(token, "-", "_")
	token = strings.ReplaceAll(token, "/", "_")
	token = strings.ReplaceAll(token, " ", "_")
	if token == "" {
		return "event"
	}
	return token
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func badRequest(message string) Error {
	return Error{Status: http.StatusBadRequest, Message: message}
}

func unauthorized(message string) Error {
	return Error{Status: http.StatusUnauthorized, Message: message}
}
