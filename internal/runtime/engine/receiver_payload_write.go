package engine

import (
	rc "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/paths"
	"github.com/division-sh/swarm/internal/runtime/core/timeridentity"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/eventschema"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/workflowexpr"
)

func (e *Executor) arrivalOutputProjection(ref timeridentity.JoinRef) func(any) any {
	plan, found := semanticview.WorkflowJoinPlanForRef(e.deps.Source, ref)
	bundle, ok := semanticview.Bundle(e.deps.Source)
	if !found || !ok {
		return nil
	}
	receiver, described := bundle.ConnectedReceiverDeclaration(ref.Node().FlowPath(), ref.HandlerEvent())
	if !described {
		return nil
	}
	schema := eventschema.DeclaredValueSchema(receiver.AcceptanceSchema(), plan.Spec.OutputPath.Segments)
	return func(value any) any { return eventschema.ProjectConnectedValue(value, schema, schema) }
}

func (e *Executor) arrivalJoinContext(activation joinruntime.Activation) (map[string]any, error) {
	context, err := activation.Context()
	project := e.arrivalOutputProjection(activation.JoinRef())
	if results, _ := context["results"].([]any); project != nil {
		for i, value := range results {
			results[i] = project(value)
		}
	}
	return context, err
}

func (e *Executor) connectedReceiverType(frame *executionFrame) (rc.ResolvedCatalogType, bool) {
	return e.connectedReceiverDeclaration(frame).StructuralType()
}

func (e *Executor) connectedReceiverDeclaration(frame *executionFrame) rc.CompiledEventSchema {
	bundle, ok := semanticview.Bundle(e.deps.Source)
	if !ok {
		return rc.CompiledEventSchema{}
	}
	eventType := frame.req.HandlerEventKey
	if eventType == "" {
		eventType = string(frame.req.Event.Type())
	}
	view, _ := bundle.ConnectedReceiverDeclaration(frame.req.Node.FlowPath(), eventType)
	return view
}

func (e *Executor) projectPayloadPath(frame *executionFrame, path paths.Path, value any, destination map[string]any) any {
	if path.Root != paths.RootPayload {
		return value
	}
	receiver := eventschema.DeclaredValueSchema(e.connectedReceiverDeclaration(frame).AcceptanceSchema(), path.Segments)
	return eventschema.ProjectConnectedValue(value, receiver, destination)
}

func (e *Executor) projectEmitField(frame *executionFrame, resolution semanticview.EventSchemaResolution, field string, expression rc.ExpressionValue, value any) any {
	path, direct := workflowexpr.DirectPayloadSelection(expression)
	if !direct || !resolution.HasSchema {
		return value
	}
	target := eventschema.DeclaredValueSchema(resolution.Schema.Schema, paths.Parse(field).Segments)
	return e.projectPayloadPath(frame, path, value, target)
}

func (e *Executor) appendConnectedEntityWrite(frame *executionFrame, write rc.WorkflowDataWrite, op entityruntime.Mutation) error {
	switch op.Value.(type) {
	case map[string]any, []any:
		if view, ok := e.connectedReceiverType(frame); ok {
			if path, direct := workflowexpr.DirectPayloadSelection(write.SourceExpression()); direct {
				for _, segment := range path.Segments {
					field, found := view.Field(segment)
					if !found {
						return e.appendEntityMutation(frame, op)
					}
					view = field.Type
				}
				if target, ok := e.connectedWriteTargetType(frame, write, op); ok {
					op.Value = projectReceiverValue(op.Value, view, target)
				}
			}
		}
	}
	return e.appendEntityMutation(frame, op)
}

func (e *Executor) connectedWriteTargetType(frame *executionFrame, write rc.WorkflowDataWrite, op entityruntime.Mutation) (rc.ResolvedCatalogType, bool) {
	if write.IsContainedOperation() {
		contract, found := entityruntime.ResolveForFlow(e.deps.Source, frame.req.ExecutionFlowID.String())
		if !found {
			return rc.ResolvedCatalogType{}, false
		}
		target, err := entityruntime.ResolveContainedOperationTarget(contract, op.Target, op.Operation, op.HasKey, op.HasIndex)
		if err != nil {
			return rc.ResolvedCatalogType{}, false
		}
		typeName := target.TargetType
		if op.Operation == entityruntime.ContainedOperationAppend || op.Operation == entityruntime.ContainedOperationUpdate {
			typeName = target.ListItemType
		}
		resolved, err := (rc.CatalogTypeReference{Type: typeName, Catalog: contract.Types}).Resolve()
		return resolved, err == nil
	}
	path, entity, err := entityruntime.EntityWritePath(op.Target)
	if err != nil || !entity || frame.entityType == nil {
		return rc.ResolvedCatalogType{}, false
	}
	field, found := frame.entityType.FieldPath(path)
	return field.Type, found
}

// Project a copy only at a typed write. Keep unknown fields on the stored
// event and at JSON destinations, and leave the normal type checks in place.
func projectReceiverValue(value any, view, target rc.ResolvedCatalogType) any {
	if view.Kind != target.Kind {
		return value
	}
	switch view.Kind {
	case rc.CatalogTypeList:
		return projectReceiverList(value, view.Element, target.Element)
	case rc.CatalogTypeMap:
		if entries, ok := value.(map[string]any); ok {
			return projectReceiverMap(entries, view.Value, target.Value)
		}
	case rc.CatalogTypeObject:
		if record, ok := value.(map[string]any); ok {
			return projectReceiverFields(record, view, target)
		}
	}
	return value
}

func projectReceiverFields(record map[string]any, view, target rc.ResolvedCatalogType) map[string]any {
	projected := make(map[string]any, len(view.Fields))
	for _, field := range view.Fields {
		if member, present := record[field.Name]; present {
			destination, _ := target.Field(field.Name)
			projected[field.Name] = projectReceiverValue(member, field.Type, destination.Type)
		}
	}
	return projected
}

func projectReceiverMap(entries map[string]any, view, target *rc.ResolvedCatalogType) map[string]any {
	if entries == nil || view == nil || target == nil {
		return entries
	}
	projected := make(map[string]any, len(entries))
	for key, member := range entries {
		projected[key] = projectReceiverValue(member, *view, *target)
	}
	return projected
}

func projectReceiverList(value any, view, target *rc.ResolvedCatalogType) any {
	items, ok := value.([]any)
	if !ok || items == nil || view == nil || target == nil {
		return value
	}
	projected := make([]any, len(items))
	for i, item := range items {
		projected[i] = projectReceiverValue(item, *view, *target)
	}
	return projected
}
