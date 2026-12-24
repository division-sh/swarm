package workflowexpr

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/paths"
	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common"
	celast "github.com/google/cel-go/common/ast"
	celtypes "github.com/google/cel-go/common/types"
	"github.com/google/cel-go/parser"
)

const workflowStructuralTypePrefix = "swarm.workflow.structural."

var ErrStateWriteType = errors.New("result type cannot fit the state write")

type workflowStructuralField struct {
	name       string
	typeValue  runtimecontracts.ResolvedCatalogType
	celType    *cel.Type
	isOptional bool
}

type workflowStructuralNode struct {
	name      string
	typeValue runtimecontracts.ResolvedCatalogType
	fields    map[string]workflowStructuralField
}

type workflowStructuralTypeProvider struct {
	celtypes.Provider
	nodes             map[string]*workflowStructuralNode
	rootTypes         map[string]*cel.Type
	rootIdentifiers   map[string]struct{}
	registrationOrder []*workflowStructuralNode
	knownPresence     workflowPresenceFacts
}

func newWorkflowStructuralTypeProvider(base celtypes.Provider, opts ValueExpressionOptions) (*workflowStructuralTypeProvider, error) {
	provider := &workflowStructuralTypeProvider{
		Provider:        base,
		nodes:           map[string]*workflowStructuralNode{},
		rootTypes:       map[string]*cel.Type{},
		rootIdentifiers: map[string]struct{}{},
		knownPresence:   workflowPresenceFacts{},
	}
	for _, path := range opts.KnownPresence {
		provider.knownPresence[path] = struct{}{}
	}
	loopType := runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeObject}
	instanceType := runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeObject}
	for _, name := range []string{"id", "stage", "path"} {
		instanceType.Fields = append(instanceType.Fields, runtimecontracts.ResolvedCatalogField{Name: name, Type: runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeText}})
	}
	for _, name := range []string{"id", "activation_id", "revision_id", "attempt", "max_attempts"} {
		kind := runtimecontracts.CatalogTypeText
		if name == "attempt" || name == "max_attempts" {
			kind = runtimecontracts.CatalogTypeInteger
		}
		loopType.Fields = append(loopType.Fields, runtimecontracts.ResolvedCatalogField{Name: name, Type: runtimecontracts.ResolvedCatalogType{Kind: kind}})
	}
	for _, root := range []struct {
		name  string
		type_ *runtimecontracts.ResolvedCatalogType
	}{
		{name: "payload", type_: opts.PayloadType},
		{name: "item", type_: opts.ItemType},
		{name: "state", type_: opts.EntityType},
		{name: "instance", type_: &instanceType},
		{name: "_loop", type_: &loopType},
	} {
		if root.type_ == nil || root.type_.Kind == "" {
			continue
		}
		resolved, err := provider.register(root.name, root.name, root.type_.Clone())
		if err != nil {
			return nil, fmt.Errorf("workflow %s structural type: %w", root.name, err)
		}
		provider.rootTypes[root.name] = resolved
		identifier := root.name
		if root.name == "item" && strings.TrimSpace(opts.ItemAlias) != "" {
			identifier = strings.TrimSpace(opts.ItemAlias)
		}
		provider.rootIdentifiers[identifier] = struct{}{}
	}
	if opts.AllowJoin {
		joinType, err := workflowJoinStructuralType(opts)
		if err != nil {
			return nil, err
		}
		resolved, err := provider.register("join", "join", joinType)
		if err != nil {
			return nil, err
		}
		provider.rootTypes["join"] = resolved
		provider.rootIdentifiers["join"] = struct{}{}
	}
	return provider, nil
}

func workflowJoinStructuralType(opts ValueExpressionOptions) (runtimecontracts.ResolvedCatalogType, error) {
	integer := runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeInteger}
	fields := []runtimecontracts.ResolvedCatalogField{}
	if opts.JoinContext == JoinContextFanOutDelivery {
		dispositions := runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeObject}
		for _, name := range []string{"succeeded", "dead_lettered", "no_route", "semantic_rejected", "canceled"} {
			dispositions.Fields = append(dispositions.Fields, runtimecontracts.ResolvedCatalogField{Name: name, Type: integer})
		}
		fields = append(fields, runtimecontracts.ResolvedCatalogField{Name: "total", Type: integer}, runtimecontracts.ResolvedCatalogField{Name: "dispositions", Type: dispositions})
	} else {
		// Omitted expression evidence is not an authored empty declaration.
		result := runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeDynamic}
		if opts.JoinResultType.Type != "" {
			resolved, err := opts.JoinResultType.Resolve()
			if err != nil {
				return runtimecontracts.ResolvedCatalogType{}, err
			}
			result = resolved
		}
		fields = append(fields,
			runtimecontracts.ResolvedCatalogField{Name: "expected", Type: integer},
			runtimecontracts.ResolvedCatalogField{Name: "completed", Type: integer},
			runtimecontracts.ResolvedCatalogField{Name: "results", Type: runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeList, Element: &result}},
			runtimecontracts.ResolvedCatalogField{Name: "timed_out", Type: runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeBoolean}},
			runtimecontracts.ResolvedCatalogField{Name: "close_reason", Type: runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeText}},
		)
		if opts.JoinContext != JoinContextCountArrival {
			fields = append(fields, runtimecontracts.ResolvedCatalogField{Name: "missing", Type: runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeList, Element: &runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeText}}})
		}
	}
	return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeObject, Fields: fields}, nil
}

func (p *workflowStructuralTypeProvider) register(root, path string, resolved runtimecontracts.ResolvedCatalogType) (*cel.Type, error) {
	switch resolved.Kind {
	case runtimecontracts.CatalogTypeDynamic:
		return cel.DynType, nil
	case runtimecontracts.CatalogTypeText:
		return cel.StringType, nil
	case runtimecontracts.CatalogTypeInteger:
		return cel.IntType, nil
	case runtimecontracts.CatalogTypeNumber:
		return workflowNumericType(), nil
	case runtimecontracts.CatalogTypeBoolean:
		return cel.BoolType, nil
	case runtimecontracts.CatalogTypeList:
		if resolved.Element == nil {
			return nil, fmt.Errorf("list type at %s has no element", path)
		}
		element, err := p.register(root, path+"_item", *resolved.Element)
		if err != nil {
			return nil, err
		}
		return cel.ListType(element), nil
	case runtimecontracts.CatalogTypeMap:
		if resolved.Key == nil || resolved.Value == nil {
			return nil, fmt.Errorf("map type at %s is incomplete", path)
		}
		key, err := p.register(root, path+"_key", *resolved.Key)
		if err != nil {
			return nil, err
		}
		value, err := p.register(root, path+"_value", *resolved.Value)
		if err != nil {
			return nil, err
		}
		return cel.MapType(key, value), nil
	case runtimecontracts.CatalogTypeObject:
		// Names and traversal paths are diagnostics, not type identities. Only
		// exact structural equality permits reuse of a provider-local handle.
		for _, node := range p.registrationOrder {
			if runtimecontracts.StructuralCatalogTypesEqual(node.typeValue, resolved) {
				return cel.ObjectType(node.name), nil
			}
		}
		typeName := fmt.Sprintf("%srecord%d", workflowStructuralTypePrefix, len(p.registrationOrder))
		node := &workflowStructuralNode{name: typeName, typeValue: resolved.Clone(), fields: map[string]workflowStructuralField{}}
		p.nodes[typeName] = node
		p.registrationOrder = append(p.registrationOrder, node)
		for _, field := range resolved.Fields {
			fieldType, err := p.register(root, path+"_"+field.Name, field.Type)
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", field.Name, err)
			}
			node.fields[field.Name] = workflowStructuralField{
				name: field.Name, typeValue: field.Type.Clone(), celType: fieldType, isOptional: field.IsOptional,
			}
		}
		return cel.ObjectType(typeName), nil
	default:
		return nil, fmt.Errorf("unsupported structural kind %q at %s", resolved.Kind, path)
	}
}

func (p *workflowStructuralTypeProvider) rootType(name string) (*cel.Type, bool) {
	value, ok := p.rootTypes[strings.TrimSpace(name)]
	return value, ok
}

func (p *workflowStructuralTypeProvider) resolvedType(value *cel.Type) (runtimecontracts.ResolvedCatalogType, bool) {
	if value == nil {
		return runtimecontracts.ResolvedCatalogType{}, false
	}
	if node, ok := p.nodes[value.TypeName()]; ok {
		return node.typeValue.Clone(), true
	}
	switch value.TypeName() {
	case workflowNumericTypeName:
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeNumber}, true
	case "string":
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeText}, true
	case "int":
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeInteger}, true
	case "double":
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeNumber}, true
	case "bool":
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeBoolean}, true
	case "list":
		if len(value.Parameters()) != 1 {
			return runtimecontracts.ResolvedCatalogType{}, false
		}
		element, ok := p.resolvedType(value.Parameters()[0])
		if !ok {
			return runtimecontracts.ResolvedCatalogType{}, false
		}
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeList, Element: &element}, true
	case "map":
		if len(value.Parameters()) != 2 {
			return runtimecontracts.ResolvedCatalogType{}, false
		}
		key, keyOK := p.resolvedType(value.Parameters()[0])
		item, itemOK := p.resolvedType(value.Parameters()[1])
		if !keyOK || !itemOK {
			return runtimecontracts.ResolvedCatalogType{}, false
		}
		return runtimecontracts.ResolvedCatalogType{Kind: runtimecontracts.CatalogTypeMap, Key: &key, Value: &item}, true
	default:
		return runtimecontracts.ResolvedCatalogType{}, false
	}
}

func (p *workflowStructuralTypeProvider) FindStructType(typeName string) (*celtypes.Type, bool) {
	if _, ok := p.nodes[typeName]; ok {
		return celtypes.NewTypeTypeWithParam(celtypes.NewObjectType(typeName)), true
	}
	if p.Provider == nil {
		return nil, false
	}
	return p.Provider.FindStructType(typeName)
}

func (p *workflowStructuralTypeProvider) FindStructFieldNames(typeName string) ([]string, bool) {
	if node, ok := p.nodes[typeName]; ok {
		names := make([]string, 0, len(node.fields))
		for name := range node.fields {
			names = append(names, name)
		}
		sort.Strings(names)
		return names, true
	}
	if p.Provider == nil {
		return nil, false
	}
	return p.Provider.FindStructFieldNames(typeName)
}

func (p *workflowStructuralTypeProvider) FindStructFieldType(typeName, fieldName string) (*celtypes.FieldType, bool) {
	if node, ok := p.nodes[typeName]; ok {
		field, found := node.fields[strings.TrimSpace(fieldName)]
		if !found {
			return nil, false
		}
		return &celtypes.FieldType{
			Type: field.celType,
			IsSet: func(target any) bool {
				_, present := workflowStructuralMapField(target, field.name)
				return present
			},
			GetFrom: func(target any) (any, error) {
				value, present := workflowStructuralMapField(target, field.name)
				if !present {
					return nil, fmt.Errorf("field %s is absent", field.name)
				}
				return value, nil
			},
		}, true
	}
	if p.Provider == nil {
		return nil, false
	}
	return p.Provider.FindStructFieldType(typeName, fieldName)
}

func workflowStructuralMapField(target any, field string) (any, bool) {
	switch typed := target.(type) {
	case map[string]any:
		value, ok := typed[field]
		return value, ok
	case interface{ Value() any }:
		return workflowStructuralMapField(typed.Value(), field)
	default:
		return nil, false
	}
}

type workflowPresenceFacts map[string]struct{}

func validateWorkflowOptionalReads(compiled *cel.Ast, provider *workflowStructuralTypeProvider) error {
	if compiled == nil || compiled.NativeRep() == nil || provider == nil || len(provider.rootTypes) == 0 {
		return nil
	}
	analyzer := workflowOptionalReadAnalyzer{ast: compiled.NativeRep(), provider: provider}
	return analyzer.validate(compiled.NativeRep().Expr(), provider.knownPresence, cloneWorkflowStructuralBindings(provider.rootIdentifiers))
}

type workflowOptionalReadAnalyzer struct {
	ast      *celast.AST
	provider *workflowStructuralTypeProvider
}

type workflowStructuralBindings map[string]struct{}

func cloneWorkflowStructuralBindings(source map[string]struct{}) workflowStructuralBindings {
	out := make(workflowStructuralBindings, len(source))
	for name := range source {
		out[name] = struct{}{}
	}
	return out
}

func (a workflowOptionalReadAnalyzer) validate(expr celast.Expr, facts workflowPresenceFacts, bindings workflowStructuralBindings) error {
	if expr == nil {
		return nil
	}
	if expr.Kind() == celast.SelectKind {
		selection := expr.AsSelect()
		if a.untypedStructuralOperand(selection.Operand(), bindings) {
			return fmt.Errorf("field selection requires an exact structural type; declare a closed record or typed collection")
		}
		if err := a.validate(selection.Operand(), facts, bindings); err != nil {
			return err
		}
		if selection.IsTestOnly() {
			return nil
		}
		field, path, optional := a.selectedField(selection.Operand(), selection.FieldName(), bindings)
		if optional {
			if _, proven := facts[path]; !proven {
				return undecidedOptionalReadError(path, field)
			}
		}
		return nil
	}
	if expr.Kind() == celast.CallKind {
		call := expr.AsCall()
		args := call.Args()
		if call.FunctionName() == "_[_]" && len(args) == 2 && (a.structuralExpression(args[0], bindings) || a.structuralExpression(args[1], bindings)) {
			return fmt.Errorf("direct map/list lookup is not presence-safe; use the stock optional lookup form <value>[?<key-or-index>] and decide or forward its absence")
		}
		switch call.FunctionName() {
		case "_&&_":
			if len(args) == 2 {
				if err := a.validate(args[0], facts, bindings); err != nil {
					return err
				}
				return a.validate(args[1], mergeWorkflowPresenceFacts(facts, a.factsWhen(args[0], true)), bindings)
			}
		case "_||_":
			if len(args) == 2 {
				if err := a.validate(args[0], facts, bindings); err != nil {
					return err
				}
				return a.validate(args[1], mergeWorkflowPresenceFacts(facts, a.factsWhen(args[0], false)), bindings)
			}
		case "_?_:_":
			if len(args) == 3 {
				if err := a.validate(args[0], facts, bindings); err != nil {
					return err
				}
				if err := a.validate(args[1], mergeWorkflowPresenceFacts(facts, a.factsWhen(args[0], true)), bindings); err != nil {
					return err
				}
				return a.validate(args[2], mergeWorkflowPresenceFacts(facts, a.factsWhen(args[0], false)), bindings)
			}
		case "_?._":
			// Stock optional selection owns the absence decision. Its operand may
			// still contain an independently undecided parent read.
			if len(args) > 0 {
				if a.untypedStructuralOperand(args[0], bindings) {
					return fmt.Errorf("optional selection requires an exact structural type; declare a closed record or typed collection")
				}
				return a.validate(args[0], facts, bindings)
			}
		}
		if call.IsMemberFunction() {
			if err := a.validate(call.Target(), facts, bindings); err != nil {
				return err
			}
		}
		for _, arg := range args {
			if err := a.validate(arg, facts, bindings); err != nil {
				return err
			}
		}
		return nil
	}
	switch expr.Kind() {
	case celast.ComprehensionKind:
		value := expr.AsComprehension()
		if err := a.validate(value.IterRange(), facts, bindings); err != nil {
			return err
		}
		if err := a.validate(value.AccuInit(), facts, bindings); err != nil {
			return err
		}
		bodyBindings := cloneWorkflowStructuralBindings(bindings)
		bodyFacts := withoutWorkflowShadowedFacts(facts, value.IterVar(), value.IterVar2(), value.AccuVar())
		delete(bodyBindings, value.IterVar())
		delete(bodyBindings, value.IterVar2())
		delete(bodyBindings, value.AccuVar())
		if a.structuralExpression(value.IterRange(), bindings) {
			bodyBindings[value.IterVar()] = struct{}{}
			if value.HasIterVar2() {
				bodyBindings[value.IterVar2()] = struct{}{}
			}
		}
		if a.structuralExpression(value.AccuInit(), bindings) || a.structuralExpression(value.LoopStep(), bodyBindings) {
			bodyBindings[value.AccuVar()] = struct{}{}
		}
		for _, child := range []celast.Expr{value.LoopCondition(), value.LoopStep()} {
			if err := a.validate(child, bodyFacts, bodyBindings); err != nil {
				return err
			}
		}
		resultBindings := cloneWorkflowStructuralBindings(bindings)
		delete(resultBindings, value.AccuVar())
		if _, owned := bodyBindings[value.AccuVar()]; owned {
			resultBindings[value.AccuVar()] = struct{}{}
		}
		return a.validate(value.Result(), withoutWorkflowShadowedFacts(facts, value.AccuVar()), resultBindings)
	case celast.ListKind:
		for _, element := range expr.AsList().Elements() {
			if err := a.validate(element, facts, bindings); err != nil {
				return err
			}
		}
	case celast.MapKind:
		for _, entry := range expr.AsMap().Entries() {
			value := entry.AsMapEntry()
			if err := a.validate(value.Key(), facts, bindings); err != nil {
				return err
			}
			if err := a.validate(value.Value(), facts, bindings); err != nil {
				return err
			}
		}
	case celast.StructKind:
		for _, field := range expr.AsStruct().Fields() {
			if err := a.validate(field.AsStructField().Value(), facts, bindings); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a workflowOptionalReadAnalyzer) untypedStructuralOperand(expr celast.Expr, bindings workflowStructuralBindings) bool {
	if !a.structuralExpression(expr, bindings) {
		return false
	}
	_, exact := a.provider.resolvedType(a.ast.GetType(expr.ID()))
	return !exact
}

func (a workflowOptionalReadAnalyzer) structuralExpression(expr celast.Expr, bindings workflowStructuralBindings) bool {
	if expr == nil {
		return false
	}
	if typeValue := a.ast.GetType(expr.ID()); typeValue != nil {
		if a.ownsType(typeValue) {
			return true
		}
	}
	switch expr.Kind() {
	case celast.IdentKind:
		_, ok := bindings[expr.AsIdent()]
		return ok
	case celast.SelectKind:
		return a.structuralExpression(expr.AsSelect().Operand(), bindings)
	case celast.CallKind:
		call := expr.AsCall()
		if call.IsMemberFunction() && a.structuralExpression(call.Target(), bindings) {
			return true
		}
		args := call.Args()
		for _, arg := range args {
			if a.structuralExpression(arg, bindings) {
				return true
			}
		}
		return false
	case celast.ComprehensionKind:
		value := expr.AsComprehension()
		body := cloneWorkflowStructuralBindings(bindings)
		delete(body, value.IterVar())
		delete(body, value.IterVar2())
		delete(body, value.AccuVar())
		if a.structuralExpression(value.IterRange(), bindings) {
			body[value.IterVar()] = struct{}{}
			if value.HasIterVar2() {
				body[value.IterVar2()] = struct{}{}
			}
		}
		if a.structuralExpression(value.AccuInit(), bindings) || a.structuralExpression(value.LoopStep(), body) {
			body[value.AccuVar()] = struct{}{}
		}
		delete(body, value.IterVar())
		delete(body, value.IterVar2())
		return a.structuralExpression(value.Result(), body)
	case celast.ListKind:
		for _, value := range expr.AsList().Elements() {
			if a.structuralExpression(value, bindings) {
				return true
			}
		}
	case celast.MapKind:
		for _, entry := range expr.AsMap().Entries() {
			value := entry.AsMapEntry()
			if a.structuralExpression(value.Key(), bindings) || a.structuralExpression(value.Value(), bindings) {
				return true
			}
		}
	default:
		return false
	}
	return false
}

func (a workflowOptionalReadAnalyzer) ownsType(value *cel.Type) bool {
	if value == nil {
		return false
	}
	if _, owned := a.provider.nodes[value.TypeName()]; owned {
		return true
	}
	for _, parameter := range value.Parameters() {
		if a.ownsType(parameter) {
			return true
		}
	}
	return false
}

func validateWorkflowResultType(compiled *cel.Ast, provider *workflowStructuralTypeProvider, opts ValueExpressionOptions) error {
	output := compiled.OutputType()
	if output == nil {
		return fmt.Errorf("workflow expression result type is unavailable")
	}
	actual := output
	isOptional := output.TypeName() == "optional_type" && len(output.Parameters()) == 1
	if isOptional {
		if !opts.ResultOptional {
			return fmt.Errorf("optional expression result requires an optional sink or an explicit presence decision")
		}
		actual = output.Parameters()[0]
	}
	if target := opts.StateWriteType; target != nil {
		if checked := compiled.NativeRep(); checked != nil && disjointStateWriteType(checked, checked.Expr(), actual, provider, *target) {
			return fmt.Errorf("%w: %s", ErrStateWriteType, actual)
		}
	}
	if opts.ResultType == nil {
		return nil
	}
	// Separately governed untyped roots (for example computed values) retain
	// their existing sink validation. Declared record roots are structural.
	if actual == cel.DynType || opts.ResultType.Kind == runtimecontracts.CatalogTypeDynamic {
		return nil
	}
	if opts.ResultType.Kind == runtimecontracts.CatalogTypeNumber && actual == cel.IntType {
		return nil
	}
	checked := compiled.NativeRep()
	if checked == nil {
		return fmt.Errorf("workflow expression AST is unavailable")
	}
	expr := checked.Expr()
	if isOptional {
		if inner, absent := workflowOptionalConstructor(expr); absent {
			return nil
		} else if inner != nil {
			expr = inner
			actual = checked.GetType(inner.ID())
		}
	}
	return validateWorkflowContainerResultWithType(checked, expr, provider, *opts.ResultType, "result", actual)
}

// Unlike exact schema assignability, a state write is accepted whenever its
// checked carrier can contain a value the runtime normalizer would accept.
func disjointStateWriteType(checked *celast.AST, expr celast.Expr, actual *cel.Type, provider *workflowStructuralTypeProvider, target runtimecontracts.ResolvedCatalogType) bool {
	if actual == nil || actual == cel.DynType {
		return false
	}
	if actual == cel.NullType || target.Kind == runtimecontracts.CatalogTypeDynamic {
		return actual == cel.NullType
	}
	if actual == cel.TimestampType {
		return target.Kind != runtimecontracts.CatalogTypeText
	}
	source, known := provider.resolvedType(actual)
	switch actual.TypeName() {
	case "list":
		source.Kind, known = runtimecontracts.CatalogTypeList, true
	case "map":
		source.Kind, known = runtimecontracts.CatalogTypeMap, true
	}
	if !known {
		return false
	}
	if disjointStateWriteCarriers(source, target) {
		return true
	}
	switch {
	case target.Kind == runtimecontracts.CatalogTypeList && target.Element != nil && expr.Kind() == celast.ListKind:
		for i, item := range expr.AsList().Elements() {
			if !expr.AsList().IsOptional(int32(i)) && disjointStateWriteType(checked, item, checked.GetType(item.ID()), provider, *target.Element) {
				return true
			}
		}
	case target.Kind == runtimecontracts.CatalogTypeObject || target.Kind == runtimecontracts.CatalogTypeMap:
		return disjointStateWriteMap(checked, expr, provider, target)
	}
	return false
}

func disjointStateWriteCarriers(source, target runtimecontracts.ResolvedCatalogType) bool {
	switch {
	case source.Kind == runtimecontracts.CatalogTypeDynamic || target.Kind == runtimecontracts.CatalogTypeDynamic:
		return false
	case target.Kind == runtimecontracts.CatalogTypeInteger || target.Kind == runtimecontracts.CatalogTypeNumber:
		return source.Kind != runtimecontracts.CatalogTypeInteger && source.Kind != runtimecontracts.CatalogTypeNumber
	case target.Kind == runtimecontracts.CatalogTypeObject || target.Kind == runtimecontracts.CatalogTypeMap:
		for _, member := range source.Fields {
			if field, ok := target.Field(member.Name); ok && !member.IsOptional && disjointStateWriteCarriers(member.Type, field.Type) {
				return true
			}
		}
		return source.Kind != runtimecontracts.CatalogTypeObject && source.Kind != runtimecontracts.CatalogTypeMap
	}
	return source.Kind != target.Kind
}

func disjointStateWriteMap(checked *celast.AST, expr celast.Expr, provider *workflowStructuralTypeProvider, target runtimecontracts.ResolvedCatalogType) bool {
	if expr.Kind() != celast.MapKind {
		return false
	}
	for _, entry := range expr.AsMap().Entries() {
		pair := entry.AsMapEntry()
		member := target.Value
		if key := pair.Key(); target.Kind == runtimecontracts.CatalogTypeObject && key.Kind() == celast.LiteralKind {
			name, _ := key.AsLiteral().Value().(string)
			if field, ok := target.Field(name); ok {
				member = &field.Type
			}
		}
		if !pair.IsOptional() && member != nil && disjointStateWriteType(checked, pair.Value(), checked.GetType(pair.Value().ID()), provider, *member) {
			return true
		}
	}
	return false
}

func validateWorkflowContainerResult(checked *celast.AST, expr celast.Expr, provider *workflowStructuralTypeProvider, target runtimecontracts.ResolvedCatalogType, path string) error {
	return validateWorkflowContainerResultWithType(checked, expr, provider, target, path, checked.GetType(expr.ID()))
}

func validateWorkflowContainerResultWithType(checked *celast.AST, expr celast.Expr, provider *workflowStructuralTypeProvider, target runtimecontracts.ResolvedCatalogType, path string, actual *cel.Type) error {
	switch target.Kind {
	case runtimecontracts.CatalogTypeObject:
		if expr.Kind() == celast.MapKind {
			seen := make(map[string]struct{})
			for _, entry := range expr.AsMap().Entries() {
				pair := entry.AsMapEntry()
				if pair.Key().Kind() != celast.LiteralKind {
					return fmt.Errorf("%s record keys must be literal text", path)
				}
				key, ok := pair.Key().AsLiteral().Value().(string)
				if !ok {
					return fmt.Errorf("%s record keys must be literal text", path)
				}
				field, ok := target.Field(key)
				if !ok {
					return fmt.Errorf("%s has undeclared field %s", path, key)
				}
				if pair.IsOptional() && !field.IsOptional {
					return fmt.Errorf("%s required field %s cannot be an optional entry", path, key)
				}
				if _, duplicate := seen[key]; duplicate {
					return fmt.Errorf("%s has duplicate field %s", path, key)
				}
				seen[key] = struct{}{}
				var err error
				if pair.IsOptional() {
					err = validateWorkflowOptionalContainerEntry(checked, pair.Value(), provider, field.Type, path+"."+key)
				} else {
					err = validateWorkflowContainerResult(checked, pair.Value(), provider, field.Type, path+"."+key)
				}
				if err != nil {
					return err
				}
			}
			for _, field := range target.Fields {
				if _, ok := seen[field.Name]; !ok && !field.IsOptional {
					return fmt.Errorf("%s is missing required field %s", path, field.Name)
				}
			}
			return nil
		}
	case runtimecontracts.CatalogTypeList:
		if expr.Kind() == celast.ListKind && target.Element != nil {
			for index, item := range expr.AsList().Elements() {
				itemPath := fmt.Sprintf("%s[%d]", path, index)
				var err error
				if expr.AsList().IsOptional(int32(index)) {
					err = validateWorkflowOptionalContainerEntry(checked, item, provider, *target.Element, itemPath)
				} else {
					err = validateWorkflowContainerResult(checked, item, provider, *target.Element, itemPath)
				}
				if err != nil {
					return err
				}
			}
			return nil
		}
	case runtimecontracts.CatalogTypeMap:
		if expr.Kind() == celast.MapKind && target.Key != nil && target.Value != nil {
			for _, entry := range expr.AsMap().Entries() {
				pair := entry.AsMapEntry()
				if err := validateWorkflowContainerResult(checked, pair.Key(), provider, *target.Key, path+".<key>"); err != nil {
					return err
				}
				var err error
				if pair.IsOptional() {
					err = validateWorkflowOptionalContainerEntry(checked, pair.Value(), provider, *target.Value, path+".<value>")
				} else {
					err = validateWorkflowContainerResult(checked, pair.Value(), provider, *target.Value, path+".<value>")
				}
				if err != nil {
					return err
				}
			}
			return nil
		}
	}
	if actual == nil || actual == cel.DynType {
		return fmt.Errorf("%s has no exact type for %s", path, runtimecontracts.StructuralCatalogTypeSyntax(target))
	}
	if target.Kind == runtimecontracts.CatalogTypeNumber && actual == cel.IntType {
		return fmt.Errorf("%s type %s is not assignable to %s", path, actual, runtimecontracts.StructuralCatalogTypeSyntax(target))
	}
	if structural, ok := provider.resolvedType(actual); ok && runtimecontracts.StructuralCatalogTypeAssignable(structural, target) {
		return nil
	}
	expected, err := provider.register("result", path, target.Clone())
	if err != nil {
		return fmt.Errorf("%s type: %w", path, err)
	}
	if !expected.IsAssignableType(actual) {
		return fmt.Errorf("%s type %s is not assignable to %s", path, actual, expected)
	}
	return nil
}

func validateWorkflowOptionalContainerEntry(checked *celast.AST, expr celast.Expr, provider *workflowStructuralTypeProvider, target runtimecontracts.ResolvedCatalogType, path string) error {
	actual := checked.GetType(expr.ID())
	if actual == nil || actual.TypeName() != "optional_type" || len(actual.Parameters()) != 1 {
		return fmt.Errorf("%s optional entry must have an optional value, got %s", path, actual)
	}
	if inner, absent := workflowOptionalConstructor(expr); absent {
		return nil
	} else if inner != nil {
		return validateWorkflowContainerResult(checked, inner, provider, target, path)
	}
	return validateWorkflowContainerResultWithType(checked, expr, provider, target, path, actual.Parameters()[0])
}

func workflowOptionalConstructor(expr celast.Expr) (celast.Expr, bool) {
	if expr.Kind() != celast.CallKind {
		return nil, false
	}
	call := expr.AsCall()
	if call.IsMemberFunction() {
		return nil, false
	}
	switch call.FunctionName() {
	case "optional.of":
		if len(call.Args()) == 1 {
			return call.Args()[0], false
		}
	case "optional.none":
		return nil, len(call.Args()) == 0
	}
	return nil, false
}

func (a workflowOptionalReadAnalyzer) selectedField(operand celast.Expr, fieldName string, bindings workflowStructuralBindings) (workflowStructuralField, string, bool) {
	typeValue := a.ast.GetType(operand.ID())
	if typeValue == nil {
		return workflowStructuralField{}, "", false
	}
	if typeValue.TypeName() == "map" && len(typeValue.Parameters()) == 2 && a.structuralExpression(operand, bindings) {
		path, ok := workflowSelectionPath(operand)
		if !ok {
			path = typeValue.TypeName()
		}
		return workflowStructuralField{name: fieldName, celType: typeValue.Parameters()[1], isOptional: true}, path + "." + fieldName, true
	}
	node, ok := a.provider.nodes[typeValue.TypeName()]
	if !ok {
		return workflowStructuralField{}, "", false
	}
	field, ok := node.fields[strings.TrimSpace(fieldName)]
	if !ok {
		return workflowStructuralField{}, "", false
	}
	path, ok := workflowSelectionPath(operand)
	if !ok {
		path = typeValue.TypeName()
	}
	path += "." + field.name
	return field, path, field.isOptional
}

func (a workflowOptionalReadAnalyzer) factsWhen(expr celast.Expr, truth bool) workflowPresenceFacts {
	if expr == nil {
		return nil
	}
	if expr.Kind() == celast.SelectKind && expr.AsSelect().IsTestOnly() {
		path, ok := workflowSelectionPath(expr)
		if ok && truth {
			return workflowPresenceFacts{path: {}}
		}
		return nil
	}
	if expr.Kind() != celast.CallKind {
		return nil
	}
	call := expr.AsCall()
	args := call.Args()
	switch call.FunctionName() {
	case "!_":
		if len(args) == 1 {
			return a.factsWhen(args[0], !truth)
		}
	case "_&&_":
		if len(args) == 2 {
			if truth {
				return mergeWorkflowPresenceFacts(a.factsWhen(args[0], true), a.factsWhen(args[1], true))
			}
			return intersectWorkflowPresenceFacts(a.factsWhen(args[0], false), mergeWorkflowPresenceFacts(a.factsWhen(args[0], true), a.factsWhen(args[1], false)))
		}
	case "_||_":
		if len(args) == 2 {
			if !truth {
				return mergeWorkflowPresenceFacts(a.factsWhen(args[0], false), a.factsWhen(args[1], false))
			}
			return intersectWorkflowPresenceFacts(a.factsWhen(args[0], true), mergeWorkflowPresenceFacts(a.factsWhen(args[0], false), a.factsWhen(args[1], true)))
		}
	case "_?_:_":
		if len(args) == 3 {
			return intersectWorkflowPresenceFacts(
				mergeWorkflowPresenceFacts(a.factsWhen(args[0], true), a.factsWhen(args[1], truth)),
				mergeWorkflowPresenceFacts(a.factsWhen(args[0], false), a.factsWhen(args[2], truth)),
			)
		}
	}
	return nil
}

func workflowSelectionPath(expr celast.Expr) (string, bool) {
	if expr == nil {
		return "", false
	}
	switch expr.Kind() {
	case celast.IdentKind:
		return expr.AsIdent(), true
	case celast.SelectKind:
		parent, ok := workflowSelectionPath(expr.AsSelect().Operand())
		if !ok {
			return "", false
		}
		return parent + "." + expr.AsSelect().FieldName(), true
	case celast.CallKind:
		call := expr.AsCall()
		args := call.Args()
		if call.FunctionName() == "_?._" && len(args) == 2 && args[1].Kind() == celast.LiteralKind {
			parent, ok := workflowSelectionPath(args[0])
			field, fieldOK := args[1].AsLiteral().Value().(string)
			if ok && fieldOK {
				return parent + "." + field, true
			}
		}
		return "", false
	default:
		return "", false
	}
}

// DirectPayloadSelection recognizes a named payload record without following
// computed values, evaluating a path or interpreting an arbitrary expression.
func DirectPayloadSelection(value runtimecontracts.ExpressionValue) (paths.Path, bool) {
	path, direct := DirectValueSelection(value)
	return path, direct && path.Root == paths.RootPayload
}

// DirectValueSelection reads a lexical selection without evaluating it.
func DirectValueSelection(value runtimecontracts.ExpressionValue) (paths.Path, bool) {
	if value.HasRefValue() {
		path := paths.Parse(value.Ref)
		return path, path.Root != paths.RootUnknown
	}
	if !value.HasCELValue() {
		return paths.Path{}, false
	}
	p, err := parser.NewParser(parser.EnableOptionalSyntax(true))
	if err != nil {
		return paths.Path{}, false
	}
	parsed, issues := p.Parse(common.NewTextSource(value.CEL))
	if parsed == nil || len(issues.GetErrors()) != 0 {
		return paths.Path{}, false
	}
	root, segments, found := directValueSegments(parsed.Expr())
	parsedRoot := paths.Parse(root).Root
	return paths.Path{Root: parsedRoot, Segments: segments}, found && root == parsedRoot.String()
}

func directValueSegments(expr celast.Expr) (string, []string, bool) {
	switch expr.Kind() {
	case celast.IdentKind:
		return expr.AsIdent(), nil, true
	case celast.SelectKind:
		selection := expr.AsSelect()
		root, base, found := directValueSegments(selection.Operand())
		return root, append(base, selection.FieldName()), found && !selection.IsTestOnly()
	case celast.CallKind:
		call := expr.AsCall()
		args := call.Args()
		switch call.FunctionName() {
		case "_[_]", "_[?_]", "_?._":
			if len(args) == 2 && args[1].Kind() == celast.LiteralKind {
				root, base, found := directValueSegments(args[0])
				name, named := args[1].AsLiteral().Value().(string)
				return root, append(base, name), found && named
			}
		}
	}
	return "", nil, false
}

func mergeWorkflowPresenceFacts(values ...workflowPresenceFacts) workflowPresenceFacts {
	out := workflowPresenceFacts{}
	for _, value := range values {
		for path := range value {
			out[path] = struct{}{}
		}
	}
	return out
}

func intersectWorkflowPresenceFacts(left, right workflowPresenceFacts) workflowPresenceFacts {
	out := workflowPresenceFacts{}
	for path := range left {
		if _, ok := right[path]; ok {
			out[path] = struct{}{}
		}
	}
	return out
}

func withoutWorkflowShadowedFacts(facts workflowPresenceFacts, names ...string) workflowPresenceFacts {
	out := workflowPresenceFacts{}
	for path := range facts {
		root, _, _ := strings.Cut(path, ".")
		shadowed := false
		for _, name := range names {
			shadowed = shadowed || root == name
		}
		if !shadowed {
			out[path] = struct{}{}
		}
	}
	return out
}

func undecidedOptionalReadError(path string, field workflowStructuralField) error {
	return fmt.Errorf(
		"optional field %s is read without a presence decision; absent should mean a default -> %s; absent should mean don't-match -> has(%s) && ...",
		path,
		strings.TrimSuffix(path, "."+field.name)+".?"+field.name+".orValue(<default>)",
		path,
	)
}
