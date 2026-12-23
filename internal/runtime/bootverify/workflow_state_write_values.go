package bootverify

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/workflowexpr"
)

func stateWriteOperand(source semanticview.Source, flow, target string, op contracts.WorkflowDataOperation, keyed, indexed bool) (entityruntime.Contract, string, string, bool) {
	contract, ok := entityruntime.ResolveForFlow(source, flow)
	if !ok || op == contracts.WorkflowDataOperationClear || op == contracts.WorkflowDataOperationDelete {
		return contract, "", "", false
	}
	if op == "" {
		field, owned, err := entityruntime.ResolveEntityWriteTarget(contract, target)
		return contract, field.Path, field.Field.Type, owned && err == nil
	}
	contained, err := entityruntime.ResolveContainedOperationTarget(contract, target, string(op), keyed, indexed)
	return contract, contained.Path, contained.OperandType(string(op)), err == nil
}

func (c *checkerContext) literalStateWriteFindings(target wave1WriteTarget) []Finding {
	if target.Operation != "" || !target.Value.HasLiteralValue() {
		return nil
	}
	contract, path, expected, ok := stateWriteOperand(c.source, target.flowID(), target.Target, "", false, false)
	if !ok {
		return nil
	}
	if _, err := entityruntime.NormalizeFieldValue(contract, path, target.Value.Literal); err != nil {
		return []Finding{{CheckID: "entity_write_target_compliance", Severity: SeverityHardInvalidity, Location: target.nodeID(),
			Message: fmt.Sprintf("%s: %s handler %s %s write[%d] field %s: %v", target.SourceFile, executableNodeDiagnostic(target.Node), target.EventType, target.Kind, target.WriteIndex, path, literalStateWriteError(target.Value.Literal, expected, err))}}
	}
	return nil
}

func stateWriteExpressionType(source semanticview.Source, flow string, write *contracts.WorkflowDataWrite) (string, string, *contracts.ResolvedCatalogType) {
	if write == nil {
		return "", "", nil
	}
	contract, path, expected, ok := stateWriteOperand(source, flow, write.Target(), write.Operation, !write.Key.IsZero(), !write.Index.IsZero())
	if !ok {
		return "", "", nil
	}
	ref := contracts.CatalogTypeReference{Type: expected, Catalog: contract.Types}
	resolved, err := ref.Resolve()
	if err != nil {
		return "", "", nil
	}
	switch ref.ComparableDomain() {
	case "object":
		resolved.Kind = contracts.CatalogTypeObject
	case "array":
		resolved.Kind = contracts.CatalogTypeList
	}
	return path, expected, &resolved
}

func stateWriteExpressionError(node, path, expected string, err error) error {
	if !errors.Is(err, workflowexpr.ErrStateWriteType) {
		return err
	}
	return fmt.Errorf("%s field %s expects declared type %s; write a value that fits %s: %w", node, path, expected, expected, err)
}

func literalStateWriteError(value any, expected string, err error) error {
	advice := fmt.Sprintf("write a value that fits %s", expected)
	if text, ok := value.(string); ok {
		resolved, _ := (contracts.CatalogTypeReference{Type: expected}).Resolve()
		if _, numberErr := strconv.ParseFloat(text, 64); (numberErr == nil && (resolved.Kind == contracts.CatalogTypeInteger || resolved.Kind == contracts.CatalogTypeNumber)) ||
			(resolved.Kind == contracts.CatalogTypeBoolean && (text == "true" || text == "false")) {
			advice = fmt.Sprintf("remove the quotes: use %s", text)
		}
	}
	return fmt.Errorf("declared type %s cannot accept %#v: %w; %s", expected, value, err, advice)
}
