package contracts

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"

	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type eventSchemaOwnershipRow struct {
	connect               FlowConnect
	ownerFlowPath         string
	producerEndpoint      string
	producerFlowID        string
	producerEvent         string
	producerName          string
	producer              EventCatalogEntry
	receiverEndpoint      string
	receiverFlowID        string
	receiverEvent         string
	receiverQualifiedName string
	receiverName          string
	receiver              EventCatalogEntry
	receiverRestatement   bool
}

// compileEventSchemaOwnershipRows is the sole non-behavioral reader of
// authored connect rows. It derives schema ownership only; routing behavior
// remains confined to the pin-routing compiler.
func compileEventSchemaOwnershipRows(bundle *WorkflowContractBundle) []eventSchemaOwnershipRow {
	if bundle == nil {
		return nil
	}
	rows := make([]eventSchemaOwnershipRow, 0, len(bundle.Semantics.CompositionConnects))
	for _, connect := range bundle.Semantics.CompositionConnects {
		if row, ok := compileEventSchemaOwnershipRow(bundle, connect); ok {
			rows = append(rows, row)
		}
	}
	return rows
}

func populateEventSchemaOwnershipIndex(bundle *WorkflowContractBundle) {
	if bundle == nil {
		return
	}
	rows := compileEventSchemaOwnershipRows(bundle)
	byReceiver := make(map[string][]eventSchemaOwnershipRow)
	for _, row := range rows {
		byReceiver[row.receiverFlowID] = append(byReceiver[row.receiverFlowID], row)
	}
	bundle.eventOwnership = rows
	bundle.eventOwnersByFlow = byReceiver
}

func effectiveEventSchemaOwnershipRows(bundle *WorkflowContractBundle) []eventSchemaOwnershipRow {
	if bundle == nil {
		return nil
	}
	return bundle.eventOwnership
}

func eventSchemaOwnershipRowsForReceiver(bundle *WorkflowContractBundle, flowID string) []eventSchemaOwnershipRow {
	if bundle == nil {
		return nil
	}
	flowID = strings.TrimSpace(flowID)
	return bundle.eventOwnersByFlow[flowID]
}

func compileEventSchemaOwnershipRow(bundle *WorkflowContractBundle, connect FlowConnect) (eventSchemaOwnershipRow, bool) {
	producerEvent := connect.Event
	producerFlowID := connectEndpointFlowID(connect.OwnerFlowPath, connect.From)
	producer, producerName, _ := connectEndpointEventDeclaration(bundle, producerFlowID, producerEvent, false)
	if producerName == "" {
		producerName = packageEndpointLocalEvent(bundle, producerFlowID, producerEvent, false)
	}
	receiverEvent := connect.Event
	if strings.TrimSpace(connect.Rename) != "" {
		receiverEvent = connect.Rename
	}
	receiverFlowID := connectEndpointFlowID(connect.OwnerFlowPath, connect.To)
	receiverEvent = packageEndpointLocalEvent(bundle, receiverFlowID, receiverEvent, true)
	receiver, receiverName, receiverOK := connectEndpointEventDeclaration(bundle, receiverFlowID, receiverEvent, true)
	return eventSchemaOwnershipRow{
		connect:               connect,
		ownerFlowPath:         normalizedConnectOwnerFlowPath(connect.OwnerFlowPath),
		producerEndpoint:      strings.TrimSpace(connect.From),
		producerFlowID:        producerFlowID,
		producerEvent:         runtimeidentity.NormalizeEventName(producerEvent),
		producerName:          producerName,
		producer:              producer,
		receiverEndpoint:      strings.TrimSpace(connect.To),
		receiverFlowID:        receiverFlowID,
		receiverEvent:         runtimeidentity.NormalizeEventName(receiverEvent),
		receiverQualifiedName: compiledPinEventName(bundle.FlowPath(receiverFlowID), receiverEvent),
		receiverName:          receiverName,
		receiver:              receiver,
		receiverRestatement:   receiverOK,
	}, true
}

// BindConnectedProviderInputPins completes only schema evidence for the
// already-owned edges; the returned pins retain their authored provenance.
func (b *WorkflowContractBundle) BindConnectedProviderInputPins(outputs map[string][]CompiledFlowOutputPin) (map[string][]CompiledFlowInputPin, error) {
	if b == nil {
		return nil, fmt.Errorf("connected provider input binding requires its compiled bundle")
	}
	selected, errs := selectConnectedProducerOwners(b, &outputs)
	if len(errs) != 0 {
		return nil, errors.Join(errs...)
	}
	bound := make(map[string][]CompiledFlowInputPin, len(b.Semantics.flowInputEventPins))
	for flow, pins := range b.Semantics.flowInputEventPins {
		bound[flow] = cloneCompiledFlowInputPins(pins)
	}
	for _, row := range effectiveEventSchemaOwnershipRows(b) {
		schema, err := connectedProviderOutputSchema(b, row, outputs)
		if err != nil {
			return nil, err
		}
		if schema.Classification() != CompiledEventSchemaImported || !sameEventSchemaProducerOwner(row, selected[eventSchemaReceiverOwnerKey(row)]) {
			continue
		}
		for index, pin := range bound[row.receiverFlowID] {
			if pin.EventType() != row.receiverEvent {
				continue
			}
			if existing, present := pin.ProducerEventSchema(); present {
				if existing.FlowPath() != schema.FlowPath() || existing.EventName() != schema.EventName() || existing.AcceptanceSchemaDigest() != schema.AcceptanceSchemaDigest() {
					return nil, fmt.Errorf("connected input %s:%s conflicts with its admitted producer schema", row.receiverFlowID, row.receiverEvent)
				}
				continue
			}
			value := *pin.value
			value.producerEventSchema, value.receiverEventSchema = schema, schema
			var err error
			value.digest, err = compiledFlowPinDigest("input", value.context, value.event, schema, schema)
			if err != nil {
				return nil, err
			}
			bound[row.receiverFlowID][index] = CompiledFlowInputPin{value: &value}
		}
	}
	return bound, nil
}

func validateCompiledConnectEventSchemaOwnership(bundle *WorkflowContractBundle) []error {
	_, errs := selectConnectedProducerOwners(bundle, nil)
	return errs
}

func selectConnectedProducerOwners(bundle *WorkflowContractBundle, outputs *map[string][]CompiledFlowOutputPin) (map[string]eventSchemaOwnershipRow, []error) {
	if bundle != nil && len(bundle.Semantics.CompositionConnects) != 0 && bundle.eventOwnersByFlow == nil {
		return nil, []error{fmt.Errorf("%w: missing compiled connect schema ownership; compile the exact source before validation", ErrInvalidField)}
	}
	var errs []error
	rows := effectiveEventSchemaOwnershipRows(bundle)
	ownersByReceiver := make(map[string]map[string]eventSchemaOwnershipRow)
	for _, row := range rows {
		receiverKey := eventSchemaReceiverOwnerKey(row)
		producerKey := eventSchemaProducerOwnerKey(row)
		if receiverKey != "" && producerKey != "" {
			if ownersByReceiver[receiverKey] == nil {
				ownersByReceiver[receiverKey] = map[string]eventSchemaOwnershipRow{}
			}
			ownersByReceiver[receiverKey][producerKey] = row
		}
		if err := bundle.connectionInputs.SchemaConflict(row.connect); err != nil {
			errs = append(errs, err)
		}
	}
	receiverKeys := make([]string, 0, len(ownersByReceiver))
	for receiverKey := range ownersByReceiver {
		receiverKeys = append(receiverKeys, receiverKey)
	}
	sort.Strings(receiverKeys)
	selected := make(map[string]eventSchemaOwnershipRow, len(receiverKeys))
	for _, receiverKey := range receiverKeys {
		owners := ownersByReceiver[receiverKey]
		keys := sortedContractKeys(owners)
		owner := owners[keys[0]]
		for _, key := range keys[1:] {
			prefer, err := compareConnectedProducerOwners(bundle, owner, owners[key], outputs)
			if err != nil {
				errs = append(errs, err)
				break
			}
			if prefer {
				owner = owners[key]
			}
		}
		selected[receiverKey] = owner
	}
	return selected, errs
}

func connectedProviderOutputSchema(bundle *WorkflowContractBundle, row eventSchemaOwnershipRow, outputs map[string][]CompiledFlowOutputPin) (CompiledEventSchema, error) {
	for _, output := range outputs[row.producerFlowID] {
		if output.EventType() == packageEndpointLocalEvent(bundle, row.producerFlowID, row.producerEvent, false) {
			schema, _ := output.EventSchema()
			if output.FlowID() != row.producerFlowID || (schema.Classification() == CompiledEventSchemaImported && (schema.FlowPath() != row.producerFlowID || schema.EventName() != output.EventType())) {
				return CompiledEventSchema{}, fmt.Errorf("connected producer %s:%s has foreign output schema evidence", row.producerFlowID, row.producerEvent)
			}
			return schema, nil
		}
	}
	return CompiledEventSchema{}, nil
}

// Only send acceptance coalesces. The per-edge output pins still own their
// declaration identities, routing provenance and business keys.
func compareConnectedProducerOwners(bundle *WorkflowContractBundle, left, right eventSchemaOwnershipRow, outputs *map[string][]CompiledFlowOutputPin) (bool, error) {
	if sameEventSchemaProducerOwner(left, right) {
		return false, nil
	}
	resolve := func(row eventSchemaOwnershipRow) (CompiledEventSchema, error) {
		schema, found, err := bundle.ResolveCompiledFlowEventSchema(row.producerFlowID, row.producerName)
		if found || err != nil || outputs == nil {
			return schema, err
		}
		schema, err = connectedProviderOutputSchema(bundle, row, *outputs)
		if schema.Classification() != CompiledEventSchemaImported {
			return CompiledEventSchema{}, err
		}
		return schema, err
	}
	a, aErr := resolve(left)
	b, bErr := resolve(right)
	if aErr != nil || bErr != nil {
		return false, errors.Join(aErr, bErr)
	}
	preferRight := eventSchemaProducerOwnerKey(right) < eventSchemaProducerOwnerKey(left)
	if a.value == nil || b.value == nil {
		if outputs == nil && (a.value != nil || bundle.declaresProviderTriggerOutput(left)) && (b.value != nil || bundle.declaresProviderTriggerOutput(right)) {
			// Keep a known pivot so other known owners still compare before binding.
			return a.value == nil && (b.value != nil || preferRight), nil
		}
		return false, fmt.Errorf("%w: ambiguous connected producer ownership: two senders %s:%s and %s:%s feed input %s; their descriptions are not both bound",
			ErrMultipleAuthoritativeOwners, left.producerFlowID, left.producerEvent, right.producerFlowID, right.producerEvent, left.receiverEvent)
	}
	if a.AcceptanceSchemaDigest() == b.AcceptanceSchemaDigest() {
		aImported, bImported := a.Classification() == CompiledEventSchemaImported, b.Classification() == CompiledEventSchemaImported
		return (aImported && !bImported) || (aImported == bImported && preferRight), nil
	}
	location := func(row eventSchemaOwnershipRow, schema CompiledEventSchema) string {
		if schema.Classification() == CompiledEventSchemaImported {
			return schema.Source().File
		}
		return eventDeclarationLocation(bundle, row.producerFlowID, row.producerEvent)
	}
	return false, fmt.Errorf("%w: receiver %s event %s has multiple connected producer schema owners: %s:%s at %s and %s:%s at %s disagree on %s",
		ErrMultipleAuthoritativeOwners, packageEndpointLabel(left.receiverEndpoint), left.receiverEvent,
		packageEndpointLabel(left.producerEndpoint), left.producerEvent, location(left, a),
		packageEndpointLabel(right.producerEndpoint), right.producerEvent, location(right, b),
		differentEventAcceptanceField(a, b))
}

func differentEventAcceptanceField(a, b CompiledEventSchema) string {
	fields := make(map[string]CompiledEventField)
	for _, field := range b.Fields() {
		fields[field.Name()] = field
	}
	for _, field := range a.Fields() {
		other, found := fields[field.Name()]
		if !found || field.IsOptional() != other.IsOptional() || !reflect.DeepEqual(field.SemanticSchema(), other.SemanticSchema()) {
			return "payload." + field.Name()
		}
		delete(fields, field.Name())
	}
	if len(fields) != 0 {
		return "payload." + sortedContractKeys(fields)[0]
	}
	return "payload"
}

func eventSchemaReceiverOwnerKey(row eventSchemaOwnershipRow) string {
	receiverEvent := runtimeidentity.NormalizeEventName(row.receiverEvent)
	if receiverEvent == "" {
		return ""
	}
	return strings.Join([]string{strings.TrimSpace(row.ownerFlowPath), strings.TrimSpace(row.receiverFlowID), receiverEvent}, "\x00")
}

func eventSchemaProducerOwnerKey(row eventSchemaOwnershipRow) string {
	producerName := runtimeidentity.NormalizeEventName(row.producerName)
	if producerName == "" {
		return ""
	}
	return strings.Join([]string{strings.TrimSpace(row.ownerFlowPath), strings.TrimSpace(row.producerFlowID), producerName}, "\x00")
}

func sameEventSchemaProducerOwner(left, right eventSchemaOwnershipRow) bool {
	leftKey := eventSchemaProducerOwnerKey(left)
	return leftKey != "" && leftKey == eventSchemaProducerOwnerKey(right)
}

func connectEndpointEventDeclaration(bundle *WorkflowContractBundle, flowID, eventName string, input bool) (EventCatalogEntry, string, bool) {
	flowID = strings.TrimSpace(flowID)
	eventName = runtimeidentity.NormalizeEventName(eventName)
	if bundle == nil || eventName == "" {
		return EventCatalogEntry{}, "", false
	}
	localName := packageEndpointLocalEvent(bundle, flowID, eventName, input)
	compiled, ok, err := bundle.ResolveCompiledFlowEventSchema(flowID, localName)
	if err != nil || !ok {
		return EventCatalogEntry{}, "", false
	}
	return cloneEventCatalogEntry(compiled.value.declaration), compiled.EventName(), true
}

func normalizedConnectOwnerFlowPath(raw string) string {
	owner := strings.Trim(strings.TrimSpace(raw), "/")
	if owner == "" {
		return "."
	}
	return owner
}

func connectEndpointFlowID(owner, endpoint string) string {
	owner = normalizedConnectOwnerFlowPath(owner)
	endpoint = strings.Trim(strings.TrimSpace(endpoint), "/")
	if endpoint == "." {
		return owner
	}
	if owner == "." {
		return endpoint
	}
	return owner + "/" + endpoint
}

func packageEndpointLocalEvent(bundle *WorkflowContractBundle, endpoint, eventName string, input bool) string {
	endpoint = strings.TrimSpace(endpoint)
	eventName = runtimeidentity.NormalizeEventName(eventName)
	if bundle == nil || endpoint == "." || endpoint == "" {
		return eventName
	}
	scope := runtimeidentity.EventScope{Path: bundle.FlowPath(endpoint)}
	if input {
		scope.InputEvents = bundle.FlowInputEvents(endpoint)
		return scope.LocalizeInput(eventName)
	}
	scope.OutputEvents = bundle.FlowOutputEvents(endpoint)
	return scope.LocalizeOutput(eventName)
}

func eventDeclarationLocation(bundle *WorkflowContractBundle, flowID, event string) string {
	compiled, ok, err := bundle.ResolveCompiledFlowEventSchema(flowID, event)
	if err != nil || !ok || compiled.Source().File == "" {
		return "unknown source"
	}
	for _, declaration := range bundle.canonicalCurrentEventDeclarationRecords() {
		if declaration.flowPath != compiled.FlowPath() || declaration.qualifiedName != compiled.EventName() || declaration.sourceFile != compiled.Source().File {
			continue
		}
		slot := NodeProvenanceMapPath("", declaration.localName)
		if location, found := bundle.IntroductionLocation(declaration.sourceFile, slot, true); found {
			return fmt.Sprintf("%s:%d", declaration.sourceFile, location.Line)
		}
		break
	}
	return "unknown source"
}

func packageEndpointLabel(endpoint string) string {
	if strings.TrimSpace(endpoint) == "." {
		return "owner flow"
	}
	return "flow " + strings.TrimSpace(endpoint)
}

func effectiveEventDeclarationForFlowEvent(bundle *WorkflowContractBundle, flowID, eventType string) (EventCatalogEntry, string, TypeCatalogDocument, bool) {
	entry, key, types, _, ok := resolveEffectiveEventDeclarationForFlowEvent(bundle, flowID, eventType)
	return entry, key, types, ok
}

func resolveEffectiveEventDeclarationForFlowEvent(bundle *WorkflowContractBundle, flowID, eventType string) (EventCatalogEntry, string, TypeCatalogDocument, bool, bool) {
	if _, ok := bundle.exactFlowEventDeclarationView(flowID); !ok {
		return EventCatalogEntry{}, "", TypeCatalogDocument{}, false, false
	}
	_, connected, conflict := connectedEventSchemaOwnershipRow(bundle, flowID, eventType)
	if conflict != nil {
		return EventCatalogEntry{}, "", TypeCatalogDocument{}, true, false
	}
	if bundle != nil {
		if compiled, ok, err := bundle.ResolveEffectiveCompiledFlowEventSchema(flowID, eventType); err != nil {
			return EventCatalogEntry{}, "", TypeCatalogDocument{}, false, false
		} else if ok {
			return cloneEventCatalogEntry(compiled.value.declaration), compiled.EventName(), bundle.ResolvedTypeCatalogForFlow(compiled.FlowPath()), connected, true
		}
	}
	if connected {
		return EventCatalogEntry{}, "", TypeCatalogDocument{}, true, false
	}
	entry, key, types, ok := eventSchemaDeclarationForFlowEvent(bundle, flowID, eventType)
	return entry, key, types, false, ok
}

func (b *WorkflowContractBundle) flowInputEventPinForResolvedEvent(flowID, eventType string) (CompiledFlowInputPin, bool) {
	requested := runtimeidentity.NormalizeEventName(eventType)
	if local, owned := b.connectionInputs.ReceiverEvent(flowID, requested); owned {
		return b.FlowInputEventPin(flowID, local)
	}
	for _, pin := range b.FlowInputEventPins(flowID) {
		local := runtimeidentity.NormalizeEventName(pin.EventType())
		resolved := pin.QualifiedEventName()
		if requested == local || requested == resolved {
			return pin, true
		}
	}
	return CompiledFlowInputPin{}, false
}

func connectedEventSchemaOwnershipRow(bundle *WorkflowContractBundle, flowID, eventType string) (eventSchemaOwnershipRow, bool, error) {
	if bundle == nil {
		return eventSchemaOwnershipRow{}, false, nil
	}
	var selected eventSchemaOwnershipRow
	found := false
	for _, row := range eventSchemaOwnershipRowsForReceiver(bundle, flowID) {
		localEvent := runtimeidentity.NormalizeEventName(row.receiverEvent)
		resolvedEvent := row.receiverQualifiedName
		requestedEvent := runtimeidentity.NormalizeEventName(eventType)
		if localEvent != requestedEvent && resolvedEvent != requestedEvent {
			continue
		}
		if !found {
			selected = row
			found = true
			continue
		}
		prefer, err := compareConnectedProducerOwners(bundle, selected, row, nil)
		if err != nil {
			return eventSchemaOwnershipRow{}, false, err
		}
		if prefer {
			selected = row
		}
	}
	return selected, found, nil
}

// ResolveFlowEventCatalogEntry returns the producer-owned event declaration
// projected into the named flow's delivery context.
func (b *WorkflowContractBundle) ResolveFlowEventCatalogEntry(flowID, eventType string) (EventCatalogEntry, string, bool) {
	entry, key, _, connected, ok := resolveEffectiveEventDeclarationForFlowEvent(b, flowID, eventType)
	if ok && !connected {
		if _, authoredKey, found := b.resolveAuthoredFlowEventCatalogEntry(flowID, eventType); found {
			key = authoredKey
		}
	}
	return entry, key, ok
}

// EffectiveEventCatalogEntryForFlowEvent is the contracts-facing name for the
// same canonical resolver exposed through semanticview.Source.
func (b *WorkflowContractBundle) EffectiveEventCatalogEntryForFlowEvent(flowID, eventType string) (EventCatalogEntry, string, bool) {
	return b.ResolveFlowEventCatalogEntry(flowID, eventType)
}

// ResolveExecutableNodeEventCatalogEntry resolves executable-node spelling,
// then delegates schema semantics to the same effective flow resolver.
func (b *WorkflowContractBundle) ResolveExecutableNodeEventCatalogEntry(ref runtimeidentity.ExecutableNode, eventType string) (EventCatalogEntry, string, bool) {
	entry, key, _, ok := b.resolveEffectiveExecutableNodeEventDeclaration(ref, eventType)
	return entry, key, ok
}

type flowProviderTriggerDeclaration interface {
	DeclaresFlowProviderTriggerEvent(sourceartifact.RootedSource, string, string) bool
}

func (b *WorkflowContractBundle) declaresProviderTriggerOutput(row eventSchemaOwnershipRow) bool {
	// This can run while compiling pins, before the producer's pins exist.
	schema, _ := b.FlowSchemaByID(row.producerFlowID)
	scope := runtimeidentity.EventScope{Path: b.FlowPath(row.producerFlowID), InputEvents: schema.Pins.Inputs.EventTypes(), OutputEvents: schema.Pins.Outputs.EventTypes()}
	localInput := row.producerEndpoint == "." && row.producerFlowID == row.ownerFlowPath && scope.HasInput(row.producerEvent)
	provider, ok := b.PackAdmission.(flowProviderTriggerDeclaration)
	if !ok || (!localInput && !scope.HasOutput(row.producerEvent)) {
		return false
	}
	rooted, err := b.RootedSource()
	return err == nil && provider.DeclaresFlowProviderTriggerEvent(rooted, row.producerFlowID, row.producerEvent)
}

func (b *WorkflowContractBundle) executableNodeHandlerEventDeclared(ref runtimeidentity.ExecutableNode, eventType string) bool {
	if _, _, found := b.ResolveExecutableNodeEventCatalogEntry(ref, eventType); found {
		return true
	}
	if PlatformEventCatalogContains(b.Platform, eventType) {
		return true
	}
	if provider, ok := b.PackAdmission.(flowProviderTriggerDeclaration); ok {
		if rooted, err := b.RootedSource(); err == nil {
			if provider.DeclaresFlowProviderTriggerEvent(rooted, ref.FlowPath(), eventType) {
				return true
			}
			for _, row := range eventSchemaOwnershipRowsForReceiver(b, ref.FlowPath()) {
				if !runtimeidentity.MatchEventPattern(eventType, row.receiverEvent) || !b.FlowHasInputEvent(ref.FlowPath(), row.receiverEvent) {
					continue
				}
				ownerInput := row.producerEndpoint == "." && row.producerFlowID == row.ownerFlowPath && b.FlowHasInputEvent(row.producerFlowID, row.producerEvent)
				if !b.FlowHasOutputEvent(row.producerFlowID, row.producerEvent) && !ownerInput {
					continue
				}
				if provider.DeclaresFlowProviderTriggerEvent(rooted, row.producerFlowID, row.producerEvent) {
					return true
				}
			}
		}
	}
	pattern := b.ResolveExecutableNodeEventPattern(ref, eventType)
	if flow, ok := b.FlowViewByID(ref.FlowPath()); ok {
		for _, imported := range flow.Schema.Imports.ProviderTriggerEvents {
			if runtimeidentity.MatchEventPattern(eventType, imported.Event) {
				return true
			}
		}
	}
	for _, record := range b.ScopedNodeRecords() {
		producer, err := record.Identity()
		if err != nil || producer.FlowPath() != ref.FlowPath() {
			continue
		}
		for _, name := range b.GeneratedActivityEventsForExecutableNode(producer) {
			localName := name
			if ref.FlowPath() != "." {
				localName = strings.TrimPrefix(name, ref.FlowPath()+"/")
			}
			if runtimeidentity.MatchEventPattern(eventType, localName) || runtimeidentity.MatchEventPattern(pattern, name) {
				return true
			}
		}
	}
	if !runtimeidentity.IsCanonicalEventPattern(eventType) {
		return false
	}
	matches := func(bindings compiledFlowEventSchemas) bool {
		for name := range bindings.bindings {
			if runtimeidentity.MatchEventPattern(pattern, b.ResolveExecutableNodeEventReference(ref, name)) {
				return true
			}
		}
		return false
	}
	if matches(b.compiledEventSchemas[ref.FlowPath()]) {
		return true
	}
	if b.connectionInputs.value != nil && matches(b.connectionInputs.value.receivers[ref.FlowPath()].scope) {
		return true
	}
	for _, name := range PlatformEventCatalogNames(b.Platform) {
		if runtimeidentity.MatchEventPattern(pattern, name) {
			return true
		}
	}
	return false
}

func (b *WorkflowContractBundle) resolveEffectiveExecutableNodeEventDeclaration(ref runtimeidentity.ExecutableNode, eventType string) (EventCatalogEntry, string, TypeCatalogDocument, bool) {
	if b == nil || !ref.Valid() {
		return EventCatalogEntry{}, "", TypeCatalogDocument{}, false
	}
	canonical := b.ResolveExecutableNodeEventReference(ref, eventType)
	if strings.TrimSpace(ref.FlowPath()) != "" {
		if entry, key, types, _, ok := resolveEffectiveEventDeclarationForFlowEvent(b, ref.FlowPath(), canonical); ok {
			return entry, key, types, true
		}
	}
	entry, key, ok := b.resolveAuthoredExecutableNodeEventCatalogEntry(ref, canonical)
	return entry, key, b.RootTypeCatalog(), ok
}
