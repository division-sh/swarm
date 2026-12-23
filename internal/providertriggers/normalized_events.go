package providertriggers

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/packs"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
	"github.com/division-sh/swarm/internal/runtime/eventschema"
)

type OutputKind string

const (
	OutputKindRaw        OutputKind = "raw"
	OutputKindNormalized OutputKind = "normalized"
)

type NormalizedEventManifest struct {
	Event         string                                    `yaml:"event"`
	Fields        map[string]NormalizedEventFieldProjection `yaml:"fields"`
	When          NormalizedEventWhen                       `yaml:"when,omitempty"`
	AuthorSubject AuthorSubjectManifest                     `yaml:"author_subject,omitempty"`
}

// NormalizedEventFieldProjection owns the exact value admitted after its
// optional provider conversion. Schema is the source for normalization,
// compiler assignability, event catalogs, and capability projection.
type NormalizedEventFieldProjection struct {
	From     string                           `yaml:"from" json:"from"`
	Schema   runtimecontracts.ToolInputSchema `yaml:"schema" json:"schema"`
	Optional bool                             `yaml:"optional,omitempty" json:"optional,omitempty"`
	Convert  string                           `yaml:"convert,omitempty" json:"convert,omitempty"`
	Values   map[string]string                `yaml:"values,omitempty" json:"values,omitempty"`
	Pattern  string                           `yaml:"-" json:"pattern,omitempty"`
	pattern  *regexp.Regexp
}

func (p NormalizedEventFieldProjection) normalized() NormalizedEventFieldProjection {
	p.From = strings.TrimSpace(p.From)
	p.Convert = strings.ToLower(strings.TrimSpace(p.Convert))
	p.Values = cloneTextMap(p.Values)
	return p
}

type AuthorSubjectManifest struct {
	Type  string `yaml:"type"`
	Field string `yaml:"field"`
}

type NormalizedEventWhen struct {
	EventType string              `yaml:"event_type,omitempty"`
	Exists    []string            `yaml:"exists,omitempty"`
	Absent    []string            `yaml:"absent,omitempty"`
	Equals    map[string]string   `yaml:"equals,omitempty"`
	OneOf     map[string][]string `yaml:"one_of,omitempty"`
}

const normalizedFieldConvertTextEnumMap = "text_enum_map"
const normalizedFieldConvertPattern = "pattern"

type OutputManifest struct {
	Kind          OutputKind
	EventName     EventNameManifest
	Event         string
	Fields        map[string]NormalizedEventFieldProjection
	When          NormalizedEventWhen
	AuthorSubject AuthorSubjectManifest
	authoredWhen  NormalizedEventWhen
}

type NormalizationError struct {
	Event string
	Path  string
	Cause string

	schemaViolation *eventschema.Violation
}

func (e NormalizationError) Error() string {
	return fmt.Sprintf("normalized event %q field path %q failed: %s", e.Event, e.Path, e.Cause)
}

func (e NormalizationError) Unwrap() error {
	if e.schemaViolation == nil {
		return nil
	}
	return e.schemaViolation
}

var normalizedFieldNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (m manifestDefinition) OutputManifest() []OutputManifest {
	out := []OutputManifest{{Kind: OutputKindRaw, EventName: m.EventName}}
	for _, item := range m.NormalizedEvents {
		fields := make(map[string]NormalizedEventFieldProjection, len(item.Fields))
		for name, field := range item.Fields {
			fields[strings.TrimSpace(name)] = field.normalized()
		}
		out = append(out, OutputManifest{
			Kind: OutputKindNormalized, Event: strings.TrimSpace(item.Event),
			Fields: fields, When: item.When.normalized(fields), AuthorSubject: item.AuthorSubject.normalized(),
			authoredWhen: cloneWhen(item.When),
		})
	}
	return out
}

func (m manifestDefinition) validateNormalizedEvents() error {
	provider := m.Provider
	seen := map[string]struct{}{}
	branches := make([]OutputManifest, 0, len(m.NormalizedEvents))
	for index, item := range m.NormalizedEvents {
		eventName := strings.TrimSpace(item.Event)
		if item.When.EventType != "" && (m.Transport == packs.ChannelTransportSession || strings.TrimSpace(m.EventType.Header) == "") {
			return fmt.Errorf("%s normalized event %q when.event_type requires a webhook event_type.header source", provider, eventName)
		}
		if eventName == "" {
			return fmt.Errorf("%s normalized_events[%d].event is required", provider, index)
		}
		if !strings.HasPrefix(eventName, "inbound."+provider+".") {
			return fmt.Errorf("%s normalized event %q must use inbound.%s.* namespace", provider, eventName, provider)
		}
		if !runtimeidentity.IsValidEventName(eventName) {
			return fmt.Errorf("%s normalized event %q is not a valid canonical event name", provider, eventName)
		}
		if m.EventName.Accepts(eventName) {
			return fmt.Errorf("%s normalized event %q collides with the raw event-name policy", provider, eventName)
		}
		if _, exists := seen[eventName]; exists {
			return fmt.Errorf("%s normalized event %q duplicates another declared output", provider, eventName)
		}
		seen[eventName] = struct{}{}
		if len(item.Fields) == 0 {
			return fmt.Errorf("%s normalized event %q requires fields", provider, eventName)
		}
		authorSubject := item.AuthorSubject.normalized()
		if (authorSubject.Type == "") != (authorSubject.Field == "") {
			return fmt.Errorf("%s normalized event %q author_subject requires type and field together", provider, eventName)
		}
		if authorSubject.Type != "" {
			if authorSubject.Type != "chat" {
				return fmt.Errorf("%s normalized event %q author_subject type %q is not registered", provider, eventName, authorSubject.Type)
			}
			field, ok := item.Fields[authorSubject.Field]
			if !ok {
				return fmt.Errorf("%s normalized event %q author_subject field %q is not declared", provider, eventName, authorSubject.Field)
			}
			field = field.normalized()
			if field.Schema.Kind() != runtimecontracts.ToolSchemaString {
				return fmt.Errorf("%s normalized event %q author_subject field %q must project text", provider, eventName, authorSubject.Field)
			}
		}
		fields := make(map[string]NormalizedEventFieldProjection, len(item.Fields))
		for declaredName, field := range item.Fields {
			name := strings.TrimSpace(declaredName)
			if declaredName != name {
				return fmt.Errorf("%s normalized event %q field name %q is not canonical; remove surrounding whitespace", provider, eventName, declaredName)
			}
			if _, duplicate := fields[name]; duplicate {
				return fmt.Errorf("%s normalized event %q field name %q duplicates another field after normalization", provider, eventName, declaredName)
			}
			field = field.normalized()
			if !normalizedFieldNamePattern.MatchString(name) {
				return fmt.Errorf("%s normalized event %q has invalid field name %q", provider, eventName, name)
			}
			if err := validateTriggerRelativePath(field.From); err != nil {
				return fmt.Errorf("%s normalized event %q field %q: %w", provider, eventName, name, err)
			}
			if err := validateNormalizedEventFieldSchema(provider, eventName, name, field.Schema); err != nil {
				return err
			}
			switch field.Convert {
			case "":
				if len(field.Values) != 0 {
					return fmt.Errorf("%s normalized event %q field %q values require convert: text_enum_map", provider, eventName, name)
				}
			case runtimecontracts.FieldProjectionConvertNumberToText:
				if len(field.Values) != 0 {
					return fmt.Errorf("%s normalized event %q field %q conversion number_to_text forbids values", provider, eventName, name)
				}
				if field.Schema.Kind() != runtimecontracts.ToolSchemaString {
					return fmt.Errorf("%s normalized event %q field %q conversion number_to_text requires a string output schema", provider, eventName, name)
				}
			case normalizedFieldConvertTextEnumMap:
				if field.Schema.Kind() != runtimecontracts.ToolSchemaString {
					return fmt.Errorf("%s normalized event %q field %q conversion text_enum_map requires a string output schema", provider, eventName, name)
				}
				if len(field.Values) == 0 {
					return fmt.Errorf("%s normalized event %q field %q conversion text_enum_map requires values", provider, eventName, name)
				}
				projected, err := field.Schema.Project()
				if err != nil {
					return fmt.Errorf("%s normalized event %q field %q conversion text_enum_map output schema: %w", provider, eventName, name, err)
				}
				for input, output := range field.Values {
					if input == "" || strings.TrimSpace(input) != input || output == "" || strings.TrimSpace(output) != output {
						return fmt.Errorf("%s normalized event %q field %q conversion text_enum_map values require exact non-empty text", provider, eventName, name)
					}
					if err := eventschema.ValidateValueAgainstSchema(projected, output); err != nil {
						return fmt.Errorf("%s normalized event %q field %q conversion text_enum_map value %q violates its declared output schema: %w", provider, eventName, name, output, err)
					}
				}
			case normalizedFieldConvertPattern:
				if field.pattern == nil || len(field.Values) != 0 || field.Schema.Kind() != runtimecontracts.ToolSchemaObject {
					return fmt.Errorf("%s normalized event %q field %q pattern requires a compiled pattern and object output without values", provider, eventName, name)
				}
			default:
				return fmt.Errorf("%s normalized event %q field %q has unsupported conversion %q", provider, eventName, name, field.Convert)
			}
			fields[name] = field
		}
		when, err := validateNormalizedWhen(provider, eventName, item.When, fields)
		if err != nil {
			return err
		}
		branches = append(branches, OutputManifest{Kind: OutputKindNormalized, Event: eventName, Fields: fields, When: when})
	}
	for i := 0; i < len(branches); i++ {
		for j := i + 1; j < len(branches); j++ {
			if normalizedBranchesExclusive(branches[i].When, branches[j].When) {
				continue
			}
			return fmt.Errorf("%s normalized events %q and %q can match the same payload; add when.absent to one branch so their exists/absent predicates are mutually exclusive", provider, branches[i].Event, branches[j].Event)
		}
	}
	return nil
}

func validateNormalizedWhen(provider, eventName string, declared NormalizedEventWhen, fields map[string]NormalizedEventFieldProjection) (NormalizedEventWhen, error) {
	for path, text := range declared.Equals {
		if err := validateTriggerRelativePath(path); err != nil {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.equals path: %w", provider, eventName, err)
		}
		if text == "" {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.equals[%q] must be non-empty", provider, eventName, path)
		}
	}
	for path, values := range declared.OneOf {
		if path == "" || strings.TrimSpace(path) != path {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.one_of path %q must be canonical non-empty text", provider, eventName, path)
		}
		if err := validateTriggerRelativePath(path); err != nil {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.one_of path: %w", provider, eventName, err)
		}
		if len(values) == 0 {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.one_of[%q] requires at least one value", provider, eventName, path)
		}
		seen := make(map[string]struct{}, len(values))
		for _, value := range values {
			if value == "" || strings.TrimSpace(value) != value {
				return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.one_of[%q] values require exact non-empty text", provider, eventName, path)
			}
			if _, duplicate := seen[value]; duplicate {
				return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.one_of[%q] duplicates value %q", provider, eventName, path, value)
			}
			seen[value] = struct{}{}
		}
	}
	when := declared.normalized(fields)
	for _, path := range append(append([]string{}, when.Exists...), when.Absent...) {
		if err := validateTriggerRelativePath(path); err != nil {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when path: %w", provider, eventName, err)
		}
	}
	for path, value := range when.Equals {
		if err := validateTriggerRelativePath(path); err != nil {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.equals path: %w", provider, eventName, err)
		}
		if value == "" {
			return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q when.equals[%q] must be non-empty", provider, eventName, path)
		}
	}
	for _, exists := range when.Exists {
		for _, absent := range when.Absent {
			if pathIsSameOrDescendant(exists, absent) {
				return NormalizedEventWhen{}, fmt.Errorf("%s normalized event %q requires path %q while declaring ancestor %q absent", provider, eventName, exists, absent)
			}
		}
	}
	return when, nil
}

func (w NormalizedEventWhen) normalized(fields map[string]NormalizedEventFieldProjection) NormalizedEventWhen {
	exists := append([]string{}, w.Exists...)
	for _, field := range fields {
		if !field.Optional {
			exists = append(exists, field.From)
		}
	}
	equals := make(map[string]string, len(w.Equals))
	for path, value := range w.Equals {
		equals[path] = value
	}
	if len(equals) == 0 {
		equals = nil
	}
	oneOf := make(map[string][]string, len(w.OneOf))
	for path, values := range w.OneOf {
		path = strings.TrimSpace(path)
		oneOf[path] = append([]string(nil), values...)
		exists = append(exists, path)
	}
	if len(oneOf) == 0 {
		oneOf = nil
	}
	return NormalizedEventWhen{EventType: w.EventType, Exists: normalizedPaths(exists), Absent: normalizedPaths(w.Absent), Equals: equals, OneOf: oneOf}
}

func normalizedPaths(in []string) []string {
	seen := map[string]struct{}{}
	for _, item := range in {
		item = strings.TrimSpace(item)
		if item != "" {
			seen[item] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for item := range seen {
		out = append(out, item)
	}
	sort.Strings(out)
	return out
}

func normalizedBranchesExclusive(left, right NormalizedEventWhen) bool {
	if left.EventType != "" && right.EventType != "" && left.EventType != right.EventType {
		return true
	}
	for _, exists := range left.Exists {
		for _, absent := range right.Absent {
			if pathIsSameOrDescendant(exists, absent) {
				return true
			}
		}
	}
	for _, exists := range right.Exists {
		for _, absent := range left.Absent {
			if pathIsSameOrDescendant(exists, absent) {
				return true
			}
		}
	}
	for path, value := range left.Equals {
		if disjointFromWhenValues(right, path, []string{value}) {
			return true
		}
	}
	for path, values := range left.OneOf {
		if disjointFromWhenValues(right, path, values) {
			return true
		}
	}
	return false
}

func disjointFromWhenValues(other NormalizedEventWhen, path string, values []string) bool {
	if exact, ok := other.Equals[path]; ok && !containsExactText(values, exact) {
		return true
	}
	allowed := other.OneOf[path]
	if len(allowed) == 0 {
		return false
	}
	for _, value := range values {
		if containsExactText(allowed, value) {
			return false
		}
	}
	return true
}

func validateNormalizedEventFieldSchema(provider, eventName, fieldName string, schema runtimecontracts.ToolInputSchema) error {
	subject := fmt.Sprintf("%s normalized event %q field %q schema", provider, eventName, fieldName)
	if err := schema.ValidateDefinition(); err != nil {
		return fmt.Errorf("%s: %w", subject, err)
	}
	return nil
}

func pathIsSameOrDescendant(candidate, ancestor string) bool {
	candidate = strings.TrimSpace(candidate)
	ancestor = strings.TrimSpace(ancestor)
	return candidate == ancestor || strings.HasPrefix(candidate, ancestor+".")
}

func (m manifestDefinition) matchNormalizedOutputs(payload any, eventType string, omissions *[]RequiredFieldOmission) []OutputManifest {
	var matched []OutputManifest
	for _, output := range m.outputs {
		if output.Kind != OutputKindNormalized {
			continue
		}
		if !normalizedWhenMatches(payload, eventType, output.When) {
			if omissions != nil && m.Transport != packs.ChannelTransportSession {
				*omissions = appendRequiredFieldOmissions(*omissions, payload, eventType, output)
			}
			continue
		}
		matched = append(matched, output)
	}
	return matched
}

func (m manifestDefinition) normalizedDeliveryEvents(payload any, eventType string, omissions *[]RequiredFieldOmission) ([]DeliveryEvent, error) {
	matched := m.matchNormalizedOutputs(payload, eventType, omissions)
	if len(matched) > 1 {
		names := make([]string, 0, len(matched))
		for _, output := range matched {
			names = append(names, output.Event)
		}
		sort.Strings(names)
		return nil, badRequest("verified provider trigger normalized-event plan matched multiple branches: " + strings.Join(names, ", "))
	}
	if len(matched) == 0 {
		return nil, nil
	}
	output := matched[0]
	normalized := make(map[string]any, len(output.Fields))
	fieldNames := make([]string, 0, len(output.Fields))
	for name := range output.Fields {
		fieldNames = append(fieldNames, name)
	}
	sort.Strings(fieldNames)
	for _, name := range fieldNames {
		field := output.Fields[name]
		value, ok := valueFromRelativePath(payload, field.From)
		if !ok {
			if field.Optional {
				continue
			}
			return nil, NormalizationError{Event: output.Event, Path: field.From, Cause: "required value is missing"}
		}
		converted, err := normalizeProjectedValue(value, field)
		if err != nil {
			failure := NormalizationError{Event: output.Event, Path: field.From, Cause: err.Error()}
			if errors.As(err, &failure.schemaViolation) {
				failure.Path = "$." + name + strings.TrimPrefix(failure.schemaViolation.Path, "$")
				failure.Cause = fmt.Sprintf("source path %q: %s", field.From, failure.Cause)
			}
			return nil, failure
		}
		if field.Optional && field.Convert == normalizedFieldConvertPattern && converted == nil {
			continue
		}
		normalized[name] = converted
	}
	result := DeliveryEvent{Name: events.EventType(output.Event), Kind: OutputKindNormalized, Payload: normalized}
	if output.AuthorSubject.Type != "" {
		if value, ok := normalized[output.AuthorSubject.Field].(string); ok {
			result.AuthorSubjectType = output.AuthorSubject.Type
			result.AuthorSubjectID = value
		}
	}
	return []DeliveryEvent{result}, nil
}

func appendRequiredFieldOmissions(omissions []RequiredFieldOmission, payload any, eventType string, output OutputManifest) []RequiredFieldOmission {
	when := output.authoredWhen
	if when.EventType == "" && len(when.Exists)+len(when.Absent)+len(when.Equals)+len(when.OneOf) == 0 {
		return omissions
	}
	if !normalizedWhenMatches(payload, eventType, when) {
		return omissions
	}
	var missing []string
	for name, field := range output.Fields {
		if _, exists := valueFromRelativePath(payload, field.From); !field.Optional && !exists {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	for _, field := range missing {
		omissions = append(omissions, RequiredFieldOmission{Event: output.Event, Field: field})
	}
	return omissions
}

func (m AuthorSubjectManifest) normalized() AuthorSubjectManifest {
	m.Type = strings.TrimSpace(m.Type)
	m.Field = strings.TrimSpace(m.Field)
	return m
}

func normalizedWhenMatches(payload any, eventType string, when NormalizedEventWhen) bool {
	if when.EventType != "" && when.EventType != eventType {
		return false
	}
	for _, path := range when.Exists {
		if _, ok := valueFromRelativePath(payload, path); !ok {
			return false
		}
	}
	for _, path := range when.Absent {
		if _, ok := valueFromRelativePath(payload, path); ok {
			return false
		}
	}
	for path, want := range when.Equals {
		got, ok := valueFromRelativePath(payload, path)
		if !ok {
			return false
		}
		text, ok := got.(string)
		if !ok || text != want {
			return false
		}
	}
	for path, allowed := range when.OneOf {
		got, ok := valueFromRelativePath(payload, path)
		if !ok {
			return false
		}
		text, ok := got.(string)
		if !ok || !containsExactText(allowed, text) {
			return false
		}
	}
	return true
}

func valueFromRelativePath(value any, path string) (any, bool) {
	parsed, err := runtimepaths.ParseStrictBodyRelative(path)
	if err != nil {
		return nil, false
	}
	current := value
	for _, segment := range parsed.Segments {
		object, ok := current.(map[string]any)
		if !ok {
			return nil, false
		}
		current, ok = object[segment]
		if !ok || current == nil {
			return nil, false
		}
	}
	return current, true
}

func normalizeProjectedValue(value any, field NormalizedEventFieldProjection) (any, error) {
	var normalized any
	var err error
	if field.Convert == runtimecontracts.FieldProjectionConvertNumberToText {
		normalized, err = exactNumberText(value)
	} else if field.Convert == normalizedFieldConvertTextEnumMap {
		text, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("text_enum_map requires a text value, got %T", value)
		}
		var found bool
		normalized, found = field.Values[text]
		if !found {
			return nil, fmt.Errorf("text_enum_map has no mapping for %q", text)
		}
	} else if field.Convert == normalizedFieldConvertPattern {
		normalized, err = projectPattern(value, field)
		if err == nil && normalized == nil && field.Optional {
			return nil, nil
		}
	} else {
		normalized = value
	}
	if err != nil {
		return nil, err
	}
	projectedSchema, err := field.Schema.Project()
	if err != nil {
		return nil, fmt.Errorf("project declared output schema: %w", err)
	}
	if err := eventschema.ValidateValueAgainstSchema(projectedSchema, normalized); err != nil {
		return nil, fmt.Errorf("projected value violates its declared output schema: %w", err)
	}
	return normalized, nil
}

func projectPattern(value any, field NormalizedEventFieldProjection) (any, error) {
	text, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("pattern requires text, got %T", value)
	}
	if field.pattern == nil {
		return nil, fmt.Errorf("pattern has not been admitted")
	}
	indexes := field.pattern.FindStringSubmatchIndex(text)
	if indexes == nil {
		if field.Optional {
			return nil, nil
		}
		return nil, fmt.Errorf("required value does not match pattern")
	}
	out := map[string]any{}
	for i, name := range field.pattern.SubexpNames() {
		if name != "" && indexes[2*i] >= 0 {
			out[name] = text[indexes[2*i]:indexes[2*i+1]]
		}
	}
	return out, nil
}

func cloneTextMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func containsExactText(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func exactNumberText(value any) (string, error) {
	switch typed := value.(type) {
	case json.Number:
		text := typed.String()
		if _, err := strconv.ParseInt(text, 10, 64); err != nil {
			return "", fmt.Errorf("number_to_text requires an integer JSON number, got %q", text)
		}
		return text, nil
	case int:
		return strconv.Itoa(typed), nil
	case int32:
		return strconv.FormatInt(int64(typed), 10), nil
	case int64:
		return strconv.FormatInt(typed, 10), nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) || math.Trunc(typed) != typed || math.Abs(typed) > 1<<53 {
			return "", fmt.Errorf("number_to_text requires an exact integer number")
		}
		return strconv.FormatInt(int64(typed), 10), nil
	default:
		return "", fmt.Errorf("number_to_text requires a numeric value, got %T", value)
	}
}

func (m manifestDefinition) eventCatalogEntries() map[string]runtimecontracts.EventCatalogEntry {
	out := map[string]runtimecontracts.EventCatalogEntry{}
	if literal := strings.TrimSpace(m.EventName.Literal); literal != "" {
		out[literal] = RawEventCatalogEntry()
	}
	for _, normalized := range m.outputs {
		if normalized.Kind != OutputKindNormalized {
			continue
		}
		entry := runtimecontracts.EventCatalogEntry{
			Payload: runtimecontracts.EventPayloadSpec{Type: "object", Properties: map[string]runtimecontracts.EventFieldSpec{}},
		}
		for name, projection := range normalized.Fields {
			entry.Payload.Properties[name] = normalizedEventFieldSpec(projection.Schema)
			if !projection.Optional {
				entry.Payload.Required = append(entry.Payload.Required, name)
			}
		}
		sort.Strings(entry.Payload.Required)
		out[normalized.Event] = entry
	}
	return out
}

func normalizedEventFieldSpec(schema runtimecontracts.ToolInputSchema) runtimecontracts.EventFieldSpec {
	exact := schema
	typeName := string(schema.Kind())
	if schema.Kind() == runtimecontracts.ToolSchemaString {
		typeName = "text"
	}
	return runtimecontracts.EventFieldSpec{
		Type:        typeName,
		ExactSchema: &exact,
	}
}

func RawEventCatalogEntry() runtimecontracts.EventCatalogEntry {
	properties := map[string]runtimecontracts.EventFieldSpec{
		"provider":             {Type: "text"},
		"event_type":           {Type: "text"},
		"provider_event_type":  {Type: "text"},
		"provider_event_id":    {Type: "text"},
		"provider_delivery_id": {Type: "text"},
		"payload":              {Type: "json"},
		"headers":              {Type: "json"},
		"received_at":          {Type: "text"},
	}
	required := make([]string, 0, len(properties))
	for name := range properties {
		required = append(required, name)
	}
	sort.Strings(required)
	return runtimecontracts.EventCatalogEntry{
		Payload: runtimecontracts.EventPayloadSpec{Type: "object", Properties: properties, Required: append([]string{}, required...)},
	}
}
