package bootverify

import (
	"fmt"
	"strings"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func checkContainedStateOperationCompliance(c *checkerContext) []Finding {
	findings := make([]Finding, 0)
	bundle, _ := semanticview.Bundle(c.source)
	for _, ref := range wave1ContainedStateOperations(c.source) {
		if schema, ok := c.source.FlowSchemaByID(ref.flowID()); ok && schema.EffectiveMode() == runtimecontracts.FlowModeStatic && ref.flowID() != semanticview.RootExecutionFlowID(c.source) {
			if bundle == nil {
				findings = append(findings, containedStateOperationFinding(ref, "singleton coordinator owner is unavailable"))
				continue
			}
			if _, err := bundle.ResolveFlowSingletonCoordinator(ref.flowID()); err != nil {
				findings = append(findings, containedStateOperationFinding(ref, fmt.Sprintf("singleton coordinator demand is unsatisfied: %v", err)))
				continue
			}
		}
		contract, ok := entityruntime.ResolveForFlow(c.source, ref.flowID())
		if !ok {
			findings = append(findings, containedStateOperationFinding(ref, fmt.Sprintf("flow %s has no declared entity contract", defaultFlowLabel(ref.flowID()))))
			continue
		}
		target, err := entityruntime.ResolveContainedOperationTarget(contract, ref.Write.Target(), string(ref.Write.Operation), !ref.Write.Key.IsZero(), !ref.Write.Index.IsZero())
		if err != nil {
			findings = append(findings, containedStateOperationFinding(ref, err.Error()))
			continue
		}
		if ref.Write.Key.HasLiteralValue() {
			if _, err := entityruntime.NormalizeContainedOperationKey(contract, target.MapKeyType, ref.Write.Key.Literal); err != nil {
				findings = append(findings, containedStateOperationFinding(ref, fmt.Sprintf("key: %v", err)))
			}
		}
		if ref.Write.Index.HasLiteralValue() {
			if _, err := entityruntime.NormalizeContainedOperationIndex(ref.Write.Index.Literal); err != nil {
				findings = append(findings, containedStateOperationFinding(ref, fmt.Sprintf("index: %v", err)))
			}
		}
		if ref.Write.Operation != runtimecontracts.WorkflowDataOperationDelete && ref.Write.Value.HasLiteralValue() {
			normalize := func(value any) error {
				_, err := entityruntime.NormalizeContainedOperationValue(contract, target, string(ref.Write.Operation), value)
				return err
			}
			if err := normalize(ref.Write.Value.Literal); err != nil {
				detail := literalStateWriteError(ref.Write.Value.Literal, target.OperandType(string(ref.Write.Operation)), err, normalize)
				findings = append(findings, containedStateOperationFinding(ref, fmt.Sprintf("%s: value: %v", ref.SourceFile, detail)))
			}
		}
	}
	return findings
}

type wave1ContainedStateOperationRef struct {
	Node       runtimeidentity.ExecutableNode
	SourceFile string
	EventType  string
	Kind       string
	WriteIndex int
	Write      runtimecontracts.WorkflowDataWrite
}

func (r wave1ContainedStateOperationRef) flowID() string { return r.Node.FlowPath() }
func (r wave1ContainedStateOperationRef) nodeID() string { return r.Node.Key() }

func wave1ContainedStateOperations(source semanticview.Source) []wave1ContainedStateOperationRef {
	out := make([]wave1ContainedStateOperationRef, 0)
	for _, record := range wave1ScopedNodeRecords(source) {
		node, err := record.Identity()
		if err != nil {
			continue
		}
		for eventType, handler := range record.Entry.EventHandlers {
			eventType = strings.TrimSpace(eventType)
			refs := wave1HandlerContainedStateOperations(node, eventType, "handler", handler.DataAccumulation.Writes)
			out = append(out, wave1ContainedStateOperationsWithSource(refs, record.Source.File)...)
			for idx, rule := range handler.Rules {
				scope := "handler." + rule.DisplayLabel("rules", idx)
				refs := wave1HandlerContainedStateOperations(node, eventType, scope, rule.DataAccumulation.Writes)
				out = append(out, wave1ContainedStateOperationsWithSource(refs, record.Source.File)...)
			}
			for idx, rule := range handler.OnComplete {
				scope := "handler." + rule.DisplayLabel("on_complete", idx)
				refs := wave1HandlerContainedStateOperations(node, eventType, scope, rule.DataAccumulation.Writes)
				out = append(out, wave1ContainedStateOperationsWithSource(refs, record.Source.File)...)
			}
			if handler.Join != nil {
				for _, outcome := range []struct {
					scope string
					rule  runtimecontracts.HandlerRuleEntry
				}{
					{"join.on_complete", handler.Join.OnComplete}, {"join.on_deadline", handler.Join.OnDeadline},
				} {
					refs := wave1HandlerContainedStateOperations(node, eventType, "handler."+outcome.rule.DisplayLabel(outcome.scope, 0), outcome.rule.DataAccumulation.Writes)
					out = append(out, wave1ContainedStateOperationsWithSource(refs, record.Source.File)...)
				}
			}
		}
	}
	return out
}

func wave1ContainedStateOperationsWithSource(refs []wave1ContainedStateOperationRef, sourceFile string) []wave1ContainedStateOperationRef {
	for i := range refs {
		refs[i].SourceFile = strings.TrimSpace(sourceFile)
	}
	return refs
}

func wave1HandlerContainedStateOperations(node runtimeidentity.ExecutableNode, eventType, kind string, writes []runtimecontracts.WorkflowDataWrite) []wave1ContainedStateOperationRef {
	out := make([]wave1ContainedStateOperationRef, 0)
	for writeIndex, write := range writes {
		if !write.IsContainedOperation() {
			continue
		}
		out = append(out, wave1ContainedStateOperationRef{
			Node:       node,
			EventType:  eventType,
			Kind:       kind + ".data_accumulation",
			WriteIndex: writeIndex,
			Write:      write,
		})
	}
	return out
}

func containedStateOperationFinding(ref wave1ContainedStateOperationRef, detail string) Finding {
	return Finding{
		CheckID:  "contained_state_operation_compliance",
		Severity: SeverityHardInvalidity,
		Message:  fmt.Sprintf("flow %s node %s handler %s %s write[%d] op %q target %q invalid: %s", defaultFlowLabel(ref.flowID()), ref.nodeID(), ref.EventType, ref.Kind, ref.WriteIndex, ref.Write.Operation, ref.Write.Target(), strings.TrimSpace(detail)),
		Location: ref.nodeID(),
	}
}
