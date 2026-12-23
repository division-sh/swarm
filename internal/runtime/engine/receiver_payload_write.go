package engine

import (
	rc "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/workflowexpr"
)

func (e *Executor) connectedReceiverType(frame *executionFrame) (rc.ResolvedCatalogType, bool) {
	bundle, ok := semanticview.Bundle(e.deps.Source)
	if !ok {
		return rc.ResolvedCatalogType{}, false
	}
	eventType := frame.req.HandlerEventKey
	if eventType == "" {
		eventType = string(frame.req.Event.Type())
	}
	view, ok := bundle.ConnectedReceiverDeclaration(frame.req.Node.FlowPath(), eventType)
	if !ok {
		return rc.ResolvedCatalogType{}, false
	}
	return view.StructuralType()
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
