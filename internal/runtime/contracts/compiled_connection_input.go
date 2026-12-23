package contracts

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

var ErrConnectionProjectionCollision = errors.New("connection projection conflicts with producer")
var errConnectionProducerUnbound = errors.New("connect producer event schema is unavailable")

// CompiledConnectionInput owns one edge's admitted ordinary instance policy
// and schema projection. Shared pins never select creation or key sources.
type CompiledConnectionInput struct {
	value *compiledConnectionInputValue
}

type compiledConnectionInputValue struct {
	mode           FlowInputResolutionMode
	evidence       FlowInputInstanceSourceTypeEvidence
	receiverSchema CompiledEventSchema
	receiverFlow   string
	receiverEvent  string
	selectionFlow  string
}

type CompiledConnectionInputs struct {
	value *compiledConnectionInputsValue
}

type compiledConnectionInputsValue struct {
	inputs           map[FlowConnect]CompiledConnectionInput
	errors           map[FlowConnect]error
	schemaConflicts  map[FlowConnect]error
	receivers        map[string]compiledReceiverEvents
	inheritedOutputs map[connectedOutput]inheritedOutputSchema
}

type connectedOutput struct{ flow, event string }

type inheritedOutputSchema struct {
	schema CompiledEventSchema
	err    error
}

type compiledReceiverEvents struct {
	scope      compiledFlowEventSchemas
	localNames map[string]string
}

type ConnectionInputPinProvider interface {
	FlowInputEventPin(flowID, event string) (CompiledFlowInputPin, bool)
	FlowInputEventPins(flowID string) []CompiledFlowInputPin
	FlowOutputEventPin(flowID, event string) (CompiledFlowOutputPin, bool)
}

func (p CompiledConnectionInput) Mode() FlowInputResolutionMode {
	if p.value == nil {
		return FlowInputResolutionModeNone
	}
	return p.value.mode
}

func (p CompiledConnectionInput) SourceEvidence() FlowInputInstanceSourceTypeEvidence {
	if p.value == nil {
		return FlowInputInstanceSourceTypeEvidence{}
	}
	evidence := p.value.evidence
	evidence.SourceType.Catalog = cloneTypeCatalogDocument(evidence.SourceType.Catalog)
	evidence.ReceiverType.Catalog = cloneTypeCatalogDocument(evidence.ReceiverType.Catalog)
	return evidence
}

func (p CompiledConnectionInput) SelectionFlowID() string {
	if p.value == nil {
		return ""
	}
	return p.value.selectionFlow
}

func (p CompiledConnectionInput) ReceiverEventSchema() (CompiledEventSchema, bool) {
	if p.value == nil {
		return CompiledEventSchema{}, false
	}
	return p.value.receiverSchema, p.value.receiverSchema.value != nil
}

func (b *WorkflowContractBundle) ConnectionInput(connect FlowConnect) (CompiledConnectionInput, bool, error) {
	if b == nil {
		return CompiledConnectionInput{}, false, fmt.Errorf("compiled connection input is unavailable")
	}
	return b.connectionInputs.Input(connect)
}

func (b *WorkflowContractBundle) ConnectionInputs() CompiledConnectionInputs {
	if b == nil {
		return CompiledConnectionInputs{}
	}
	return b.connectionInputs
}

func (p CompiledConnectionInputs) Input(connect FlowConnect) (CompiledConnectionInput, bool, error) {
	if p.value == nil {
		return CompiledConnectionInput{}, false, nil
	}
	connect = connect.normalized()
	if err := p.value.errors[connect]; err != nil {
		return CompiledConnectionInput{}, false, err
	}
	input, ok := p.value.inputs[connect]
	return input, ok, nil
}

func (p CompiledConnectionInputs) SchemaConflict(connect FlowConnect) error {
	if p.value == nil {
		return nil
	}
	return p.value.schemaConflicts[connect.normalized()]
}

func (p CompiledConnectionInputs) InheritedOutputSchema(flow, event string) (CompiledEventSchema, bool, error) {
	if p.value == nil {
		return CompiledEventSchema{}, false, nil
	}
	output := p.value.inheritedOutputs[connectedOutput{flow, event}]
	return output.schema, output.schema.value != nil, output.err
}

// FailedSelectionOwner preserves diagnostic placement without admitting input.
func (p CompiledConnectionInputs) FailedSelectionOwner(connect FlowConnect) (string, bool) {
	if p.value == nil {
		return "", false
	}
	var failure *connectionSelectionFailure
	if !errors.As(p.value.errors[connect.normalized()], &failure) {
		return "", false
	}
	return failure.owner, true
}

type connectionSelectionFailure struct {
	owner string
	cause error
}

func (e *connectionSelectionFailure) Error() string { return e.cause.Error() }
func (e *connectionSelectionFailure) Unwrap() error { return e.cause }

type connectionSelection struct {
	flow  string
	owner string
}

func (s connectionSelection) failure(err error) error {
	if s.owner != "" {
		return &connectionSelectionFailure{owner: s.owner, cause: err}
	}
	return err
}

// Schema imports may still await composition; every other bound policy failure
// must reject composition before the source becomes executable.
func (p CompiledConnectionInputs) ValidateBindings() error {
	if p.value == nil {
		return nil
	}
	var messages []string
	for connect, err := range p.value.errors {
		if !errors.Is(err, errConnectionProducerUnbound) {
			messages = append(messages, fmt.Sprintf("%s: %v", connect.AuthoredLocation(), err))
		}
	}
	for connect, err := range p.value.schemaConflicts {
		messages = append(messages, fmt.Sprintf("%s: %v", connect.AuthoredLocation(), err))
	}
	sort.Strings(messages)
	if len(messages) == 0 {
		return nil
	}
	return fmt.Errorf("compiled connection input binding failed: %v", messages)
}

// CompileConnectionInputs freezes the admitted source after any provider schema
// binding. Binding changes schema evidence, never the authored edge policy.
func CompileConnectionInputs(bundle *WorkflowContractBundle, pins ConnectionInputPinProvider) CompiledConnectionInputs {
	value := &compiledConnectionInputsValue{
		inputs: make(map[FlowConnect]CompiledConnectionInput), errors: make(map[FlowConnect]error),
		schemaConflicts: make(map[FlowConnect]error),
	}
	if bundle == nil || pins == nil {
		return CompiledConnectionInputs{value: value}
	}
	rows := effectiveEventSchemaOwnershipRows(bundle)
	value.inheritedOutputs = compileInheritedOutputs(bundle, pins, rows)
	for _, connect := range bundle.Semantics.CompositionConnects {
		connect = connect.normalized()
		selection, err := connectionSelectionFlow(bundle, connect)
		if err != nil {
			value.errors[connect] = selection.failure(err)
			continue
		}
		receiverFlow := connectEndpointFlowID(connect.OwnerFlowPath, connect.To)
		if connect.Resolution == FlowInputResolutionModeNone && connect.KeyFrom == "" && selection.flow == receiverFlow {
			continue
		}
		input, err := compileConnectionInput(bundle, pins, connect, selection.flow, value.inheritedOutputs)
		if err != nil {
			value.errors[connect] = selection.failure(err)
			continue
		}
		value.inputs[connect] = input
	}
	for _, row := range rows {
		connect := row.connect.normalized()
		output := connectedOutput{row.producerFlowID, row.producerEvent}
		if err := value.inheritedOutputs[output].err; err != nil {
			value.schemaConflicts[connect] = err
			continue
		}
		want, found := authoredReceiverEventSchema(bundle, row)
		if !found {
			continue
		}
		sent := boundConnectionOutputSchema(bundle, pins, output)
		if sent.value == nil {
			sent = value.inheritedOutputs[output].schema
		}
		if input := value.inputs[connect]; input.value != nil {
			var err error
			sent, err = connectionReceiverEventSchema(row.receiverEvent, sent, input.SourceEvidence())
			if err != nil {
				value.schemaConflicts[connect] = err
				continue
			}
		}
		if err := validateConnectedEventAcceptance(sent, want); err != nil {
			value.schemaConflicts[connect] = err
		}
	}
	value.receivers = compileReceiverEventBindings(bundle, pins, value.inputs, value.inheritedOutputs)
	return CompiledConnectionInputs{value: value}
}

func boundConnectionOutputSchema(bundle *WorkflowContractBundle, pins ConnectionInputPinProvider, output connectedOutput) CompiledEventSchema {
	local := packageEndpointLocalEvent(bundle, output.flow, output.event, false)
	if pin, found := pins.FlowOutputEventPin(output.flow, local); found {
		if schema, bound := pin.EventSchema(); bound {
			return schema
		}
	}
	schema, _, _ := bundle.ResolveCompiledFlowEventSchema(output.flow, output.event)
	return schema
}

func compileInheritedOutputs(bundle *WorkflowContractBundle, pins ConnectionInputPinProvider, rows []eventSchemaOwnershipRow) map[connectedOutput]inheritedOutputSchema {
	out := make(map[connectedOutput]inheritedOutputSchema)
	for _, row := range rows {
		output := connectedOutput{row.producerFlowID, row.producerEvent}
		if boundConnectionOutputSchema(bundle, pins, output).value != nil {
			continue
		}
		schema, found := authoredReceiverEventSchema(bundle, row)
		if !found || bundle.declaresProviderTriggerOutput(row) {
			continue
		}
		previous := out[output]
		if previous.err != nil {
			continue
		}
		if previous.schema.value != nil {
			pkey, _ := previous.schema.BusinessKey()
			key, _ := schema.BusinessKey()
			if previous.schema.AcceptanceSchemaDigest() != schema.AcceptanceSchemaDigest() || pkey != key {
				previous.err = fmt.Errorf("%w: receivers %s at %s and %s at %s disagree; describe the event at sender %s:%s",
					ErrMultipleAuthoritativeOwners, previous.schema.FlowPath(), previous.schema.Source().File,
					schema.FlowPath(), schema.Source().File, output.flow, output.event)
				out[output] = previous
			}
			continue
		}
		out[output] = inheritedOutputSchema{schema: schema}
	}
	return out
}

func authoredReceiverEventSchema(bundle *WorkflowContractBundle, row eventSchemaOwnershipRow) (CompiledEventSchema, bool) {
	if !row.receiverRestatement {
		return CompiledEventSchema{}, false
	}
	schema, found, _ := bundle.ResolveCompiledFlowEventSchema(row.receiverFlowID, row.receiverName)
	return schema, found
}

// ConnectedReceiverDeclaration is the authored view of the exact connected
// input, never a schema inherited from another flow.
func (b *WorkflowContractBundle) ConnectedReceiverDeclaration(flowID, event string) (CompiledEventSchema, bool) {
	for _, row := range eventSchemaOwnershipRowsForReceiver(b, flowID) {
		if row.receiverEvent == event || row.receiverQualifiedName == event {
			return authoredReceiverEventSchema(b, row)
		}
	}
	return CompiledEventSchema{}, false
}

func compileConnectionInput(bundle *WorkflowContractBundle, pins ConnectionInputPinProvider, connect FlowConnect, selectionFlow string, inherited map[connectedOutput]inheritedOutputSchema) (CompiledConnectionInput, error) {
	if err := lexicallyBoundConnectionKeyError(bundle, connect); err != nil {
		return CompiledConnectionInput{}, err
	}
	if !ordinaryInstanceResolution(connect.Resolution) {
		return CompiledConnectionInput{}, fmt.Errorf("connect.resolution must be create, select or select-or-create")
	}
	receiverFlow := connectEndpointFlowID(connect.OwnerFlowPath, connect.To)
	receiverEvent := connect.Event
	if connect.Rename != "" {
		receiverEvent = connect.Rename
	}
	receiverEvent = packageEndpointLocalEvent(bundle, receiverFlow, receiverEvent, true)
	pin, ok := pins.FlowInputEventPin(receiverFlow, receiverEvent)
	if !ok {
		return CompiledConnectionInput{}, fmt.Errorf("connect receiver input pin is unavailable")
	}
	instance, err := bundle.ResolveFlowTemplateInstance(selectionFlow)
	if err != nil {
		return CompiledConnectionInput{}, err
	}
	producer, ok := pin.ProducerEventSchema()
	if !ok {
		output := connectedOutput{connectEndpointFlowID(connect.OwnerFlowPath, connect.From), connect.Event}
		producer = inherited[output].schema
		if producer.value == nil || inherited[output].err != nil {
			return CompiledConnectionInput{}, errConnectionProducerUnbound
		}
		value := *pin.value
		value.producerEventSchema = producer
		pin = CompiledFlowInputPin{value: &value}
	}
	evidence, err := bundle.ResolveFlowInputInstanceSourceType(nil, selectionFlow, connect, pin, instance)
	if err != nil {
		return CompiledConnectionInput{}, err
	}
	receiver, err := connectionReceiverEventSchema(pin.EventType(), producer, evidence)
	if err != nil {
		return CompiledConnectionInput{}, err
	}
	return CompiledConnectionInput{value: &compiledConnectionInputValue{
		mode: connect.Resolution, evidence: evidence, receiverSchema: receiver,
		receiverFlow: receiverFlow, receiverEvent: receiverEvent, selectionFlow: selectionFlow,
	}}, nil
}

func connectionSelectionFlow(bundle *WorkflowContractBundle, connect FlowConnect) (connectionSelection, error) {
	owner := normalizedConnectOwnerFlowPath(connect.OwnerFlowPath)
	receiver := connectEndpointFlowID(owner, connect.To)
	producer := connectEndpointFlowID(owner, connect.From)
	ordinary := connectionSelection{flow: receiver}
	view, found := bundle.FlowViewByID(receiver)
	if !found {
		return ordinary, nil
	}
	var keyed []string
	for view.Paths.FlowPath != owner {
		if view.Parent == nil {
			return ordinary, nil
		}
		if schema, found := bundle.FlowSchemaByID(view.Paths.FlowPath); found && !schema.Instance.Empty() {
			keyed = append(keyed, view.Paths.FlowPath)
		}
		view = view.Parent
	}
	if len(keyed) == 0 {
		return ordinary, nil
	}
	boundary := keyed[len(keyed)-1]
	properSender := strings.HasPrefix(producer, boundary+"/")
	sameKeyed := producer == receiver && keyed[0] == receiver
	if !sameKeyed && !(properSender && (receiver == boundary || strings.HasPrefix(receiver, boundary+"/"))) {
		return ordinary, nil
	}
	selection := connectionSelection{flow: boundary}
	if boundaryView, found := bundle.FlowViewByID(boundary); found && boundaryView.Parent != nil && boundaryView.Parent.Paths.FlowPath == owner {
		selection.owner = owner
	}
	if len(keyed) > 1 {
		return selection, fmt.Errorf("connect can select only one keyed level below its owner; receiver %q requires %d", receiver, len(keyed))
	}
	if receiver != boundary && connect.Resolution != FlowInputResolutionModeSelect {
		return selection, fmt.Errorf("connect to keyless receiver %q in another instance requires resolution: select", receiver)
	}
	return selection, nil
}

func lexicallyBoundConnectionKeyError(bundle *WorkflowContractBundle, connect FlowConnect) error {
	owner := normalizedConnectOwnerFlowPath(connect.OwnerFlowPath)
	if bundle == nil || owner == "." || connect.KeyFrom == "" || connectEndpointFlowID(owner, connect.To) != owner {
		return nil
	}
	producer := connectEndpointFlowID(owner, connect.From)
	if !strings.HasPrefix(producer, owner+"/") {
		return nil
	}
	if _, declared := bundle.FlowSchemaByID(producer); !declared {
		return nil
	}
	schema, declared := bundle.FlowSchemaByID(owner)
	if !declared || schema.Instance.Empty() {
		return nil
	}
	return fmt.Errorf("`%s` is bound by context", owner)
}

func connectionReceiverEventSchema(event string, producer CompiledEventSchema, evidence FlowInputInstanceSourceTypeEvidence) (CompiledEventSchema, error) {
	if !evidence.Source.RequiresDeliveryProjection() {
		return producer, nil
	}
	field := evidence.Field.Path()
	for _, declared := range producer.Fields() {
		if declared.Name() == field {
			return CompiledEventSchema{}, fmt.Errorf("%w: producer event %s field %s conflicts with connection projection %s", ErrConnectionProjectionCollision, event, field, evidence.Source.Path)
		}
	}
	fieldSchema, _ := eventSchemaForTypeRef(evidence.SourceType.Type, evidence.SourceType.Catalog, map[string]struct{}{})
	return producer.withRequiredField(field, evidence.SourceType.Type, fieldSchema)
}

// ReceiverCommonEventSchema exposes only fields guaranteed by every incoming
// edge. Execution still validates and projects each edge's exact schema.
func (p CompiledConnectionInputs) ReceiverCommonEventSchema(flowID, eventType string) (CompiledEventSchema, bool, error) {
	if p.value == nil {
		return CompiledEventSchema{}, false, nil
	}
	bindings := p.value.receivers[flowID]
	name, ok := bindings.scope.resolveEventName(eventType)
	if !ok {
		return CompiledEventSchema{}, false, nil
	}
	return bindings.scope.bindings[name], true, nil
}

// ReceiverEvent resolves an occurrence through the admitted receiver binding,
// independent of any producer/projection schema digest.
func (p CompiledConnectionInputs) ReceiverEvent(flowID, eventType string) (string, bool) {
	if p.value == nil {
		return "", false
	}
	bindings := p.value.receivers[flowID]
	name, ok := bindings.scope.resolveEventName(eventType)
	return bindings.localNames[name], ok
}

func compileReceiverEventBindings(bundle *WorkflowContractBundle, pins ConnectionInputPinProvider, inputs map[FlowConnect]CompiledConnectionInput, inherited map[connectedOutput]inheritedOutputSchema) map[string]compiledReceiverEvents {
	out := make(map[string]compiledReceiverEvents)
	for flowID, declaration := range bundle.compiledEventSchemas {
		bindings := compiledReceiverEvents{scope: declaration, localNames: make(map[string]string)}
		bindings.scope.bindings = make(map[string]CompiledEventSchema)
		for _, pin := range pins.FlowInputEventPins(flowID) {
			schema, ok := pin.ProducerEventSchema()
			if !ok {
				continue
			}
			schema = commonConnectionReceiverSchema(flowID, pin.EventType(), schema, inputs)
			bindings.bindEvent(pin.EventType(), pin.QualifiedEventName(), schema)
		}
		for _, row := range eventSchemaOwnershipRowsForReceiver(bundle, flowID) {
			if schema, bound := authoredOrInheritedReceiverSchema(bundle, flowID, row, inputs, inherited); bound {
				bindings.bindEvent(row.receiverEvent, row.receiverQualifiedName, schema)
				continue
			}
			if row.receiverEndpoint != "." {
				continue
			}
			schema, ok, err := bundle.ResolveCompiledFlowEventSchema(row.producerFlowID, row.producerEvent)
			if !ok && err == nil {
				if output, present := pins.FlowOutputEventPin(row.producerFlowID, packageEndpointLocalEvent(bundle, row.producerFlowID, row.producerEvent, false)); present {
					schema, ok = output.EventSchema()
				}
			}
			if err != nil || !ok {
				continue
			}
			bindings.bindEvent(row.receiverEvent, row.receiverQualifiedName, schema)
		}
		out[flowID] = bindings
	}
	return out
}

func (b compiledReceiverEvents) bindEvent(local, qualified string, schema CompiledEventSchema) {
	for _, name := range uniqueNormalizedEventSchemaKeys(local, qualified) {
		b.scope.bindings[name] = schema
		b.localNames[name] = local
	}
}

func authoredOrInheritedReceiverSchema(bundle *WorkflowContractBundle, flowID string, row eventSchemaOwnershipRow, inputs map[FlowConnect]CompiledConnectionInput, inherited map[connectedOutput]inheritedOutputSchema) (CompiledEventSchema, bool) {
	if schema, owned := authoredReceiverEventSchema(bundle, row); owned {
		return schema, true
	}
	output := inherited[connectedOutput{row.producerFlowID, row.producerEvent}]
	if output.err != nil || output.schema.value == nil {
		return CompiledEventSchema{}, false
	}
	return commonConnectionReceiverSchema(flowID, row.receiverEvent, output.schema, inputs), true
}

func commonConnectionReceiverSchema(flowID, event string, producer CompiledEventSchema, inputs map[FlowConnect]CompiledConnectionInput) CompiledEventSchema {
	var common CompiledEventSchema
	for _, input := range inputs {
		if input.value.receiverFlow != flowID || input.value.receiverEvent != event {
			continue
		}
		candidate := input.value.receiverSchema
		if common.value != nil && common.AcceptanceSchemaDigest() != candidate.AcceptanceSchemaDigest() {
			// Ordinary edges can add only their one required receiver key. If
			// projections differ, only the admitted producer fields are common.
			return producer
		}
		common = candidate
	}
	if common.value == nil {
		return producer
	}
	return common
}
