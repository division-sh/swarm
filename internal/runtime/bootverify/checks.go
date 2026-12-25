package bootverify

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/flowdata"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	runtimemcp "github.com/division-sh/swarm/internal/runtime/mcp"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimetools "github.com/division-sh/swarm/internal/runtime/tools"
)

type CheckMode uint8

const (
	CheckSource CheckMode = iota + 1
	CheckDeployment
	CheckMixed
)

type Check struct {
	ID       string
	Mode     CheckMode
	Severity string
	Run      func(*checkerContext) []Finding
}

type checkerContext struct {
	ctx              context.Context
	source           semanticview.Source
	opts             Options
	flowConstructors map[string][]runtimepipeline.FlowConstructor

	mcpDiscoveryLoaded bool
	mcpDiscoveredTools map[string]runtimemcp.DiscoveredTool
	mcpDiscoveryErrors []error
	mcpObservation     *AdmissionObservation

	permissionLoaded   bool
	permissionFindings []Finding

	permissionWarningLoaded   bool
	permissionWarningFindings []Finding

	workspaceLoaded   bool
	workspaceFindings []Finding

	promptLoaded   bool
	promptFindings []Finding

	promptSchemaGuardLoaded   bool
	promptSchemaGuardFindings []Finding

	toolLoaded   bool
	toolFindings []Finding

	requiredMCPLoaded   bool
	requiredMCPFindings []Finding

	toolUsageLoaded   bool
	toolUsageFindings []Finding

	generatedToolSchemaClosureLoaded   bool
	generatedToolSchemaClosureFindings []Finding

	policyLoaded   bool
	policyFindings []Finding

	eventWarningLoaded   bool
	eventWarningFindings []Finding

	conditionPolicyLoaded   bool
	conditionPolicyFindings []Finding

	conditionPayloadLoaded   bool
	conditionPayloadFindings []Finding

	dataAccumulationSourceLoaded   bool
	dataAccumulationSourceFindings []Finding

	payloadCoverageLoaded   bool
	payloadCoverageFindings []Finding

	entityWriteTargetComplianceLoaded   bool
	entityWriteTargetComplianceFindings []Finding

	payloadCompletenessLoaded   bool
	payloadCompletenessFindings []Finding

	deadEventSchemaLoaded   bool
	deadEventSchemaFindings []Finding

	dialectLoaded   bool
	dialectFindings []Finding

	invalidLoaded   bool
	invalidFindings []Finding

	entityWriterCoverageLoaded   bool
	entityWriterCoverageFindings []Finding

	entityReaderCoverageLoaded   bool
	entityReaderCoverageFindings []Finding

	crossSurfaceNamedTypeUseLoaded   bool
	crossSurfaceNamedTypeUseFindings []Finding

	handlerLoaded   bool
	handlerFindings []Finding

	cycleLoaded   bool
	cycleFindings []Finding

	stateLoaded   bool
	stateFindings []Finding

	stateReachabilityLoaded   bool
	stateReachabilityFindings []Finding

	accumulatorSafetyLoaded   bool
	accumulatorSafetyFindings []Finding

	nativeLoaded   bool
	nativeFindings []Finding

	namespaceLoaded   bool
	namespaceFindings []Finding

	credentialLoaded      bool
	credentialFindings    []Finding
	credentialSources     []runtimecredentials.SourceFact
	credentialObservation *AdmissionObservation

	mcpLoaded   bool
	mcpFindings []Finding

	singleNodeLoaded   bool
	singleNodeFindings []Finding

	platformMetaLoaded   bool
	platformMetaFindings []Finding

	transitionRefLoaded   bool
	transitionRefFindings []Finding

	conditionExprLoaded   bool
	conditionExprFindings []Finding

	dataAccumulationExprLoaded   bool
	dataAccumulationExprFindings []Finding

	emitFieldExprLoaded   bool
	emitFieldExprFindings []Finding

	executableReaderExprLoaded   bool
	executableReaderExprFindings []Finding

	fanOutLoaded   bool
	fanOutFindings []Finding

	entityRefLoaded   bool
	entityRefFindings []Finding

	eventRuntimeLoaded   bool
	eventRuntimeFindings []Finding

	timerLoaded   bool
	timerFindings []Finding

	inputPinLoaded   bool
	inputPinFindings []Finding

	flowBoundaryCreateEntityLoaded   bool
	flowBoundaryCreateEntityFindings []Finding
}

var bootCheckRegistry = []Check{
	{ID: "declared_agent_name_valid", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkDeclaredAgentNameValid},
	{ID: "event_chain_integrity", Mode: CheckSource, Severity: "warning", Run: checkEventChainIntegrity},
	{ID: "event_consumer_exists", Mode: CheckSource, Severity: "warning", Run: checkEventConsumerExists},
	{ID: "event_producer_exists", Mode: CheckSource, Severity: "warning", Run: checkEventProducerExists},
	{ID: "legacy_qualified_subscription", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkLegacyQualifiedSubscription},
	{ID: "semantic_drift_dead_event_schema", Mode: CheckSource, Severity: "warning", Run: checkSemanticDriftDeadEventSchema},
	{ID: "entity_writer_coverage", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkEntityWriterCoverage},
	{ID: "flow_constructor_validation", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkFlowConstructorValidation},
	{ID: "payload_field_coverage", Mode: CheckSource, Severity: "error", Run: checkPayloadFieldCoverage},
	{ID: "entity_write_target_compliance", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkEntityWriteTargetCompliance},
	{ID: "contained_state_operation_compliance", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkContainedStateOperationCompliance},
	{ID: "semantic_drift_payload_completeness", Mode: CheckSource, Severity: "error", Run: checkSemanticDriftPayloadCompleteness},
	{ID: "condition_payload_alignment", Mode: CheckSource, Severity: "error", Run: checkConditionPayloadAlignment},
	{ID: "condition_policy_alignment", Mode: CheckSource, Severity: "error", Run: checkConditionPolicyAlignment},
	{ID: "state_machine_coherence", Mode: CheckSource, Severity: "error", Run: checkStateMachineCoherence},
	{ID: "semantic_drift_unreachable_state", Mode: CheckSource, Severity: "warning", Run: checkSemanticDriftUnreachableState},
	{ID: "accumulator_handler_isolation", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkAccumulatorHandlerIsolation},
	{ID: "accumulator_input_producer_path", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkAccumulatorInputProducerPath},
	{ID: "handler_field_compliance", Mode: CheckSource, Severity: "error", Run: checkHandlerFieldCompliance},
	{ID: policySheetLookupCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkPolicySheetLookupValueRows},
	{ID: policySheetValidationCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkPolicySheetValidationValueRows},
	{ID: computeModuleCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkComputeModuleValueRows},
	{ID: fanOutValidationCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkFanOutValidation},
	{ID: joinValidationCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkJoinValidation},
	{ID: loopValidationCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkLoopValidation},
	{ID: stageGateValidationCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkStageGateValidation},
	{ID: stageGateChannelScopeCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkStageGateChannelScope},
	{ID: collectionItemSemanticsCheckID, Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkCollectionItemSemantics},
	{ID: "tool_resolution", Mode: CheckMixed, Severity: SeverityHardInvalidity, Run: checkToolResolution},
	{ID: "required_mcp_tool_availability", Mode: CheckDeployment, Severity: SeverityHardInvalidity, Run: checkRequiredMCPToolAvailability},
	{ID: "platform_tool_usage_hints", Mode: CheckMixed, Severity: SeverityHardInvalidity, Run: checkPlatformToolUsageHints},
	{ID: "generated_tool_schema_closure", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkGeneratedToolSchemaClosure},
	{ID: "intent_resolution", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkIntentResolution},
	{ID: "invalid_field_detection", Mode: CheckMixed, Severity: "error", Run: checkInvalidFieldDetection},
	{ID: "policy_conflict_detection", Mode: CheckSource, Severity: "warning", Run: checkPolicyConflictDetection},
	{ID: "event_cycle_detection", Mode: CheckSource, Severity: "error", Run: checkEventCycleDetection},
	{ID: "dialect_compliance", Mode: CheckSource, Severity: "error", Run: checkDialectCompliance},
	{ID: "single_node_per_event", Mode: CheckSource, Severity: "error", Run: checkSingleNodePerEvent},
	{ID: "data_accumulation_source_alignment", Mode: CheckSource, Severity: "error", Run: checkDataAccumulationSourceAlignment},
	{ID: "native_tools_valid", Mode: CheckSource, Severity: "error", Run: checkNativeToolsValid},
	{ID: "mcp_server_reachable", Mode: CheckDeployment, Severity: "warning", Run: checkMCPServerReachable},
	{ID: "platform_namespace_violation", Mode: CheckSource, Severity: "error", Run: checkPlatformNamespaceViolation},
	{ID: "workspace_class_exists", Mode: CheckSource, Severity: "error", Run: checkWorkspaceClassExists},
	{ID: "credential_key_exists", Mode: CheckDeployment, Severity: "warning", Run: checkCredentialKeyExists},
	{ID: "agent_permission_validation", Mode: CheckSource, Severity: "error", Run: checkAgentPermissionValidation},
	{ID: "transition_reference_validation", Mode: CheckSource, Severity: "error", Run: checkTransitionReferenceValidation},
	{ID: "condition_expression_validation", Mode: CheckSource, Severity: "error", Run: checkConditionExpressionValidation},
	{ID: "data_accumulation_expression_validation", Mode: CheckSource, Severity: "error", Run: checkDataAccumulationExpressionValidation},
	{ID: "emit_field_expression_validation", Mode: CheckSource, Severity: "error", Run: checkEmitFieldExpressionValidation},
	{ID: "executable_reader_expression_validation", Mode: CheckSource, Severity: "error", Run: checkExecutableReaderExpressionValidation},
	{ID: "expression_field_reference_validation", Mode: CheckSource, Severity: "warning", Run: checkExpressionFieldReferenceValidation},
	{ID: "entity_reader_coverage", Mode: CheckSource, Severity: SeverityLintEvidence, Run: checkEntityReaderCoverage},
	{ID: "primary_entity_validation", Mode: CheckSource, Severity: "error", Run: checkPrimaryEntityValidation},
	{ID: "template_instance_validation", Mode: CheckSource, Severity: "error", Run: checkTemplateInstanceValidation},
	{ID: "singleton_coordinator_validation", Mode: CheckSource, Severity: "error", Run: checkSingletonCoordinatorValidation},
	{ID: "main_flow_key", Mode: CheckSource, Severity: SeverityLintEvidence, Run: checkMainFlowKey},
	{ID: "cross_surface_named_type_use", Mode: CheckSource, Severity: SeverityLintEvidence, Run: checkCrossSurfaceNamedTypeUse},
	{ID: "event_runtime_wiring_validation", Mode: CheckSource, Severity: "error", Run: checkEventRuntimeWiringValidation},
	{ID: "timer_validation", Mode: CheckSource, Severity: "error", Run: checkTimerValidation},
	{ID: "clock_schedule_validation", Mode: CheckSource, Severity: "error", Run: checkClockScheduleValidation},
	{ID: "composition_connect_validation", Mode: CheckSource, Severity: "error", Run: checkCompositionConnectValidation},
	{ID: "input_pin_wiring", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkInputPinWiring},
	{ID: "pin_target_resolution", Mode: CheckSource, Severity: "error", Run: checkPinTargetResolution},
	{ID: "flow_boundary_create_entity_validation", Mode: CheckSource, Severity: "error", Run: checkFlowBoundaryCreateEntityValidation},
	{ID: "flow_data_access_validation", Mode: CheckSource, Severity: "error", Run: checkFlowDataAccessValidation},
}

func checkDeclaredAgentNameValid(c *checkerContext) []Finding {
	if c == nil || c.source == nil {
		return nil
	}
	if _, err := semanticview.AgentNamePlans(c.source); err != nil {
		return []Finding{{
			CheckID:     "declared_agent_name_valid",
			Severity:    SeverityHardInvalidity,
			Message:     err.Error(),
			Location:    "agents",
			Remediation: stableHardInvalidityRemediation["declared_agent_name_valid"],
		}}
	}
	return nil
}

var supplementalChecks = []Check{
	{ID: "impl.platform_metadata_validation", Mode: CheckSource, Severity: "error", Run: checkPlatformMetadataValidation},
	{ID: "agent_prompt_lint_structural", Mode: CheckSource, Severity: SeverityHardInvalidity, Run: checkPromptSchemaGuardStructural},
}

func newCheckerContext(ctx context.Context, source semanticview.Source, opts Options) *checkerContext {
	return &checkerContext{
		ctx:    ctx,
		source: source,
		opts:   opts,
	}
}

func (c *checkerContext) appendAgentModelAliasFindings(findings []Finding, agentLabel, model string, mockConfigured bool) []Finding {
	if c != nil && c.opts.Purpose == StructuralValidation {
		if _, _, err := llmselection.ResolveDeclaredModelAlias(llmselection.ModelResolution{Model: model, Models: c.opts.ModelAliases}); err != nil {
			return append(findings, Finding{
				CheckID: "invalid_field_detection", Severity: SeverityHardInvalidity,
				Message: fmt.Sprintf("agent %s model alias declaration failed: %v", agentLabel, err), Location: agentLabel,
			})
		}
		return findings
	}
	if c != nil && c.opts.Purpose != StructuralValidation && c.opts.ValidateModelResolution {
		selection, err := llmselection.ResolveAgentExecutionSelection(llmselection.AgentExecutionSelectionInput{
			Posture:           c.opts.ExecutionPosture,
			ConfiguredDefault: c.opts.LLMProfile,
			MockConfigured:    mockConfigured,
		})
		if err != nil {
			return append(findings, Finding{
				CheckID:  "invalid_field_detection",
				Severity: "error",
				Message:  fmt.Sprintf("agent %s execution selection failed: %v", agentLabel, err),
				Location: agentLabel,
			})
		}
		resolved, err := llmselection.ResolveModel(selection.ModelProfile, llmselection.ModelResolution{
			Model:  model,
			Models: c.opts.ModelAliases,
		})
		if err != nil {
			backend := strings.TrimSpace(selection.ModelProfile.ID)
			if backend == "" {
				backend = "selected backend"
			}
			return append(findings, Finding{
				CheckID:  "invalid_field_detection",
				Severity: "error",
				Message:  fmt.Sprintf("agent %s model alias resolution failed for %s: %v", agentLabel, backend, err),
				Location: agentLabel,
			})
		}
		if strings.TrimSpace(resolved.ConcreteModel) == "" {
			return append(findings, Finding{
				CheckID:  "invalid_field_detection",
				Severity: "error",
				Message:  fmt.Sprintf("agent %s model alias resolution produced an empty concrete model", agentLabel),
				Location: agentLabel,
			})
		}
		return findings
	}
	if _, err := llmselection.RequireModelAlias(model); err != nil {
		return append(findings, Finding{
			CheckID:  "invalid_field_detection",
			Severity: "error",
			Message:  fmt.Sprintf("agent %s invalid model alias: %v", agentLabel, err),
			Location: agentLabel,
		})
	}
	return findings
}

func checkPayloadFieldCoverage(c *checkerContext) []Finding       { return c.payloadFieldCoverage() }
func checkStateMachineCoherence(c *checkerContext) []Finding      { return c.stateMachineCoherence() }
func checkIntentResolution(c *checkerContext) []Finding           { return c.intentResolution() }
func checkInvalidFieldDetection(c *checkerContext) []Finding      { return c.invalidFieldDetection() }
func checkPolicyConflictDetection(c *checkerContext) []Finding    { return c.policyConflicts() }
func checkDialectCompliance(c *checkerContext) []Finding          { return c.dialectCompliance() }
func checkNativeToolsValid(c *checkerContext) []Finding           { return c.nativeTools() }
func checkFlowDataAccessValidation(c *checkerContext) []Finding   { return c.flowDataAccess() }
func checkPlatformNamespaceViolation(c *checkerContext) []Finding { return c.platformNamespace() }
func checkWorkspaceClassExists(c *checkerContext) []Finding       { return c.workspace() }
func checkCredentialKeyExists(c *checkerContext) []Finding        { return c.credentials() }
func checkMCPServerReachable(c *checkerContext) []Finding         { return c.mcp() }
func checkAgentPermissionValidation(c *checkerContext) []Finding {
	return uniqueFindings(append(c.permissions(), c.permissionWarnings()...))
}
func checkPlatformMetadataValidation(c *checkerContext) []Finding  { return c.platformMetadata() }
func checkPromptSchemaGuardStructural(c *checkerContext) []Finding { return c.promptSchemaGuard() }
func checkCrossSurfaceNamedTypeUse(c *checkerContext) []Finding {
	return c.crossSurfaceNamedTypeUse()
}

func (c *checkerContext) permissions() []Finding {
	if c.permissionLoaded {
		return c.permissionFindings
	}
	c.permissionLoaded = true
	_, permissionErrors := runtimetools.ValidateAgentPermissions(c.source)
	for _, permissionErr := range permissionErrors {
		msg := strings.TrimSpace(permissionErr.Error())
		c.permissionFindings = append(c.permissionFindings, Finding{
			CheckID:  "agent_permission_validation",
			Severity: "error",
			Message:  msg,
			Location: locationFromMessage(msg),
		})
	}
	return c.permissionFindings
}

func (c *checkerContext) promptSchemaGuard() []Finding {
	if c.promptSchemaGuardLoaded {
		return c.promptSchemaGuardFindings
	}
	c.promptSchemaGuardLoaded = true
	bundle, ok := semanticview.Bundle(c.source)
	if !ok || bundle == nil {
		return nil
	}
	findings, err := runtimecontracts.PromptSchemaGuardFindingsForBundle(bundle)
	if err != nil {
		c.promptSchemaGuardFindings = append(c.promptSchemaGuardFindings, Finding{
			CheckID:  "agent_prompt_lint_structural",
			Severity: SeverityHardInvalidity,
			Message:  err.Error(),
			Location: "global",
		})
		return c.promptSchemaGuardFindings
	}
	for _, finding := range findings {
		c.promptSchemaGuardFindings = append(c.promptSchemaGuardFindings, Finding{
			CheckID:  "agent_prompt_lint_structural",
			Severity: SeverityHardInvalidity,
			Message:  strings.TrimSpace(finding.Message),
			Location: strings.TrimSpace(finding.Location),
		})
	}
	return c.promptSchemaGuardFindings
}

func (c *checkerContext) permissionWarnings() []Finding {
	if c.permissionWarningLoaded {
		return c.permissionWarningFindings
	}
	c.permissionWarningLoaded = true
	for _, item := range mergedAgentPermissionWarnings(c.source) {
		c.permissionWarningFindings = append(c.permissionWarningFindings, Finding{
			CheckID:     "agent_permission_validation",
			Severity:    "warning",
			Message:     strings.TrimSpace(item.Message),
			Location:    locationFromMessage(item.Message),
			Remediation: stableHardInvalidityRemediation["agent_permission_validation"],
		})
	}
	return c.permissionWarningFindings
}

func (c *checkerContext) platformMetadata() []Finding {
	if c.platformMetaLoaded {
		return c.platformMetaFindings
	}
	c.platformMetaLoaded = true
	if strings.TrimSpace(c.source.PlatformSpec().Platform.Name) == "" {
		c.platformMetaFindings = append(c.platformMetaFindings, Finding{
			CheckID:  "impl.platform_metadata_validation",
			Severity: "error",
			Message:  "platform.name missing",
			Location: "global",
		})
	}
	if strings.TrimSpace(c.source.PlatformSpec().Platform.Version) == "" {
		c.platformMetaFindings = append(c.platformMetaFindings, Finding{
			CheckID:  "impl.platform_metadata_validation",
			Severity: "error",
			Message:  "platform.version missing",
			Location: "global",
		})
	}
	return c.platformMetaFindings
}

func (c *checkerContext) workspace() []Finding {
	if c.workspaceLoaded {
		return c.workspaceFindings
	}
	c.workspaceLoaded = true
	c.workspaceFindings = workspaceClassFindings(c.source)
	return c.workspaceFindings
}

func (c *checkerContext) intentResolution() []Finding {
	if c.promptLoaded {
		return c.promptFindings
	}
	c.promptLoaded = true
	for _, declaration := range semanticview.AgentDeclarations(c.source) {
		scopeLabel := agentDeclarationScopeLabel(c.source, declaration)
		c.promptFindings = append(c.promptFindings, intentFindingsForDeclaration(scopeLabel, declaration.LocalID, declaration.Entry)...)
	}
	return c.promptFindings
}

func (c *checkerContext) policyConflicts() []Finding {
	if c.policyLoaded {
		return c.policyFindings
	}
	c.policyLoaded = true
	root := c.source.ResolvedPolicyForFlow(".")
	if len(root.Values) == 0 {
		return nil
	}
	for _, flow := range c.source.FlowScopes() {
		if strings.TrimSpace(flow.Path) == "." {
			continue
		}
		for key, value := range flow.Policy.Values {
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			if key == "operator_account" {
				// Receiving accounts are independently selected per flow, not an
				// inherited deployment restriction. Their placement is verified.
				continue
			}
			rootValue, ok := root.Values[key]
			if !ok {
				continue
			}
			if !reflect.DeepEqual(rootValue.Value, value.Value) {
				location := flowScopeLabel(flow.ID, flow.Path)
				c.policyFindings = append(c.policyFindings, Finding{
					CheckID:  "policy_conflict_detection",
					Severity: "warning",
					Message:  fmt.Sprintf("'%s': root=%v, %s=%v", key, rootValue.Value, location, value.Value),
					Location: location,
				})
			}
		}
	}
	return c.policyFindings
}

func sortedSetKeysLocal[T any](m map[string]T) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

func (c *checkerContext) dialectCompliance() []Finding {
	if c.dialectLoaded {
		return c.dialectFindings
	}
	c.dialectLoaded = true
	for _, record := range c.source.ExecutableNodeRecords() {
		node, err := record.Identity()
		if err != nil {
			continue
		}
		nodeID := node.Key()
		for eventType, handler := range c.source.ExecutableNodeEventHandlers(node) {
			eventType = strings.TrimSpace(eventType)
			if handlerDeclaresConflictingCompletion(handler) {
				c.dialectFindings = append(c.dialectFindings, Finding{
					CheckID:  "dialect_compliance",
					Severity: "error",
					Message:  fmt.Sprintf("node %s handler %s declares both on_complete and rules", nodeID, eventType),
					Location: nodeID,
				})
			}
			if handler.CreateEntity {
				c.dialectFindings = append(c.dialectFindings, Finding{
					CheckID:  "dialect_compliance",
					Severity: "error",
					Message:  fmt.Sprintf("node %s handler %s uses retired create_entity; construction belongs to the canonical flow constructor", nodeID, eventType),
					Location: nodeID,
				})
			}
			if strings.TrimSpace(handler.Condition) != "" {
				c.dialectFindings = append(c.dialectFindings, Finding{
					CheckID:  "dialect_compliance",
					Severity: "error",
					Message:  fmt.Sprintf("node %s handler %s uses deprecated handler-level condition", nodeID, eventType),
					Location: nodeID,
				})
			}
			if strings.TrimSpace(handler.Logic) != "" {
				c.dialectFindings = append(c.dialectFindings, Finding{
					CheckID:  "dialect_compliance",
					Severity: "error",
					Message:  fmt.Sprintf("node %s handler %s uses deprecated logic field", nodeID, eventType),
					Location: nodeID,
				})
			}
		}
	}
	return c.dialectFindings
}

func (c *checkerContext) invalidFieldDetection() []Finding {
	if c.invalidLoaded {
		return c.invalidFindings
	}
	c.invalidLoaded = true
	for _, err := range runtimetools.ValidateExternalDispatchRateLimitDeclarations(c.source) {
		c.invalidFindings = append(c.invalidFindings, Finding{
			CheckID:  "invalid_field_detection",
			Severity: "error",
			Message:  err.Error(),
			Location: "rate_limit",
		})
	}
	for _, record := range c.source.ExecutableNodeRecords() {
		c.appendInvalidExecutableNodeFindings(record)
	}
	c.invalidFindings = append(c.invalidFindings, keylessAutoEmitFindings(c.source)...)
	for _, declaration := range semanticview.AgentDeclarations(c.source) {
		scopeLabel := agentDeclarationScopeLabel(c.source, declaration)
		agentID := strings.TrimSpace(declaration.LocalID)
		agent := declaration.Entry
		agentLabel := scopedObjectLabel(scopeLabel, agentID)
		if agentID == "" {
			c.invalidFindings = append(c.invalidFindings, Finding{
				CheckID:  "invalid_field_detection",
				Severity: "error",
				Message:  fmt.Sprintf("agent in scope %s missing required field id", scopeLabel),
				Location: scopeLabel,
			})
			continue
		}
		c.invalidFindings = c.appendAgentModelAliasFindings(c.invalidFindings, agentLabel, agent.Model, agent.Mock.Configured())
		c.invalidFindings = c.appendAgentMemoryFindings(c.invalidFindings, declaration)
		if len(agent.Subscriptions) == 0 {
			c.invalidFindings = append(c.invalidFindings, Finding{
				CheckID:  "invalid_field_detection",
				Severity: "error",
				Message:  fmt.Sprintf("agent %s missing required field subscriptions", agentLabel),
				Location: agentLabel,
			})
		}
	}
	return c.invalidFindings
}

func agentDeclarationScopeLabel(source semanticview.Source, declaration semanticview.AgentDeclaration) string {
	if strings.TrimSpace(declaration.OwnerFlowID) != "" {
		return flowScopeLabel(declaration.OwnerFlowID, source.FlowPath(declaration.OwnerFlowID))
	}
	return flowScopeLabel(declaration.Source.FlowPath, declaration.Source.FlowPath)
}

func (c *checkerContext) appendInvalidExecutableNodeFindings(record runtimecontracts.ScopedNodeRecord) {
	nodeID := strings.TrimSpace(record.LogicalID)
	scopeLabel := flowScopeLabel(record.Source.FlowPath, record.Source.FlowPath)
	if nodeID == "" {
		c.invalidFindings = append(c.invalidFindings, Finding{
			CheckID: "invalid_field_detection", Severity: "error",
			Message: fmt.Sprintf("node in scope %s requires a nonempty map key", scopeLabel), Location: scopeLabel,
		})
		return
	}
}

// changeOfAServedProject comes last wherever verify shows how to move a flow.
const changeOfAServedProject = "If this project has already served customers, `swarm serve` refuses the change. To begin anew without them, end the run before you make this change, and afterwards fork it with `--at-start --source .`. Open cards, timers and running work end with the run, so answer the cards and let the work finish first."

// checkMainFlowKey stops nothing: running one keyed flow by itself is a real
// use. The lines it prints are the schema.yaml of a main flow above this one.
func checkMainFlowKey(c *checkerContext) []Finding {
	schema, ok := c.source.FlowSchemaByID(".")
	if !ok || schema.Instance.Empty() || len(schema.Pins.Inputs.EventPins) == 0 {
		return nil
	}
	key := schema.Instance.Path()
	begins := map[string]bool{}
	for _, constructor := range c.constructorContracts(".") {
		begins[constructor.Input()] = constructor.Eligible()
	}
	var inputs []string
	var connect, folders, withoutKey strings.Builder
	for _, pin := range schema.Pins.Inputs.EventPins {
		event, resolution := pin.EventType(), "select"
		if begins[event] {
			resolution = "select-or-create"
		}
		advice, along := c.senderFolderAdvice(event)
		if !strings.Contains(folders.String(), advice) {
			folders.WriteString(advice)
		}
		if along {
			continue
		}
		inputs = append(inputs, event)
		fmt.Fprintf(&connect, "  - event: %s\n    from: .\n    to: orders\n    resolution: %s\n", event, resolution)
		withoutKey.WriteString(c.missingKeyField(event, key))
	}
	outputs := schema.Pins.Outputs.EventTypes()
	for _, event := range outputs {
		fmt.Fprintf(&connect, "  - event: %s\n    from: orders\n    to: .\n", event)
	}
	lines := "stages: []\n"
	if connect.Len() != 0 {
		lines = yamlEventList("inputs", inputs) + yamlEventList("outputs", outputs) + "connect:\n" + connect.String()
	}
	return []Finding{{
		CheckID: "main_flow_key", Severity: SeverityLintEvidence, Location: "schema.yaml",
		Message: fmt.Sprintf("The main flow has the key `%s`, so each run takes one customer and refuses the next. To try out this flow by itself, leave it as it is. For many customers, move this flow into a folder of its own, for example `orders`.%s%s Keep a copy of `manifest.yaml` at the top, and write this `schema.yaml` beside it:\n",
			key, folders.String(), withoutKey.String()) + lines + changeOfAServedProject,
	}}
}

// senderFolderAdvice says where the folder that sends this input belongs once
// the flow has moved. A folder with an account needs the flow that has the
// account's key, so it goes along; a plain webhook keeps its address at the top.
func (c *checkerContext) senderFolderAdvice(event string) (advice string, along bool) {
	bundle, ok := semanticview.Bundle(c.source)
	if !ok || bundle == nil || bundle.SourceArtifact == nil || len(bundle.SourceArtifact.ProviderDirectories()) == 0 {
		return "", false
	}
	providers, err := packadmission.ProviderSourceForBundle(bundle)
	if err != nil {
		return "", false
	}
	scope, err := providers.Scope(".")
	if err != nil {
		return "", false
	}
	for _, sender := range scope.ConsumedTriggerProviders([]string{event}) {
		folder := sender.Provider().Directory()
		catalog, _ := sender.TriggerCatalog()
		entry, found := catalog.EntryByProvider(sender.Provider().Key())
		webhook := found && entry.Manifest.Transport() == packs.ChannelTransportWebhook
		_, account := sender.ChannelPlan()
		switch {
		case account && webhook:
			return fmt.Sprintf(" Take the folder `%s` along; its messages need no line here, and its webhook gets a new address.", folder), true
		case account:
			return fmt.Sprintf(" Take the folder `%s` along; its messages need no line here.", folder), true
		case webhook:
			return fmt.Sprintf(" Leave the folder `%s` at the top, so that its webhook keeps its address.", folder), false
		}
	}
	return "", false
}

// keylessAutoEmitFindings refuses the field where no message creates the
// instance: such a flow is built at startup and has no trigger to follow.
func keylessAutoEmitFindings(source semanticview.Source) []Finding {
	bundle, ok := semanticview.Bundle(source)
	if !ok || bundle == nil {
		return nil
	}
	var findings []Finding
	for _, endpoint := range semanticview.BuildAuthoredEventEndpointCensus(source).Producers() {
		if endpoint.Kind != semanticview.EventEndpointAutoEmit {
			continue
		}
		location := authoredEndpointLocation(endpoint)
		keyless, err := runtimepipeline.StandingConstructionIsKeyless(source, endpoint.FlowID)
		if err != nil {
			findings = append(findings, NewHardInvalidityFinding("invalid_field_detection", location, fmt.Sprintf("%s: auto_emit_on_create: %v", location, err), "Fix the flow tree, then rerun `swarm verify`."))
			continue
		}
		if !keyless {
			continue
		}
		message := location + ": auto_emit_on_create needs a flow with a key (`instance:`), here or in a flow above."
		// Every flow's run builds its own copy of a flow without a key, so in a
		// project with more flows the timer would fire once for each (#3325).
		if len(bundle.FlowSources) == 1 {
			message += fmt.Sprintf(" To send `%[1]s` when the server starts, give the first stage `timers: [{after: 5s, emit: %[1]s}]`.", endpoint.Event.Authored)
		}
		findings = append(findings, NewHardInvalidityFinding("invalid_field_detection", location, message, "Remove auto_emit_on_create, or give this flow or a flow above it a key with `instance:`."))
	}
	return findings
}

// appendAgentMemoryFindings applies the rule of the start: memory belongs to
// the instance of a flow below the top.
func (c *checkerContext) appendAgentMemoryFindings(findings []Finding, declaration semanticview.AgentDeclaration) []Finding {
	plan, proof := declaration.Entry.MemoryPlan, semanticview.AgentMemoryProofForDeclaration(c.source, declaration)
	if !plan.Enabled {
		return findings
	}
	if agentmemory.ValidateFlowOwnership(plan, proof.FlowPath) == nil {
		if keyless, err := runtimepipeline.StandingConstructionIsKeyless(c.source, proof.OwningFlowID); err == nil && keyless {
			findings = append(findings, Finding{
				CheckID: "invalid_field_detection", Severity: SeverityLintEvidence, Location: proof.Location(),
				Message: fmt.Sprintf("Agent `%s` in `%s` has one memory for everything that reaches it, also from different customers. For a memory of its own for each customer, give the flow a key, for example `instance: customer_id`.", proof.AgentID, proof.FlowPath),
			})
		}
		return findings
	}
	message := fmt.Sprintf("Agent `%s` has `memory: true`, but it belongs to the main flow. An agent can remember only in a flow that has a folder of its own. With a key there, it has one memory for each customer. Move it into one", proof.AgentID)
	remediation := "Copy the lines that `swarm verify` prints under main_flow_key; they move the whole flow."
	if len(checkMainFlowKey(c)) == 0 {
		lines, withoutKey := c.mainFlowAgentMove()
		message += ", for example `helper`:" + withoutKey + "\n" + lines
		remediation = "Put `agents.yaml` and the files it names into `helper`, and a copy of `manifest.yaml`."
	} else {
		message += "."
	}
	remediation += " If messages are already waiting, first take out only `memory: true`, start the server and let them finish. Then make this change. " + changeOfAServedProject
	return append(findings, NewHardInvalidityFinding("invalid_field_detection", proof.Location(), message, remediation))
}

// mainFlowAgentMove prints the files that give the main flow's agents a flow
// with a key.
func (c *checkerContext) mainFlowAgentMove() (lines, withoutKey string) {
	var takes, sends []string
	for _, declaration := range semanticview.AgentDeclarations(c.source) {
		if strings.TrimSpace(declaration.OwnerFlowID) == "." {
			takes = append(takes, declaration.Entry.Subscriptions...)
			sends = append(sends, declaration.Entry.EmitEvents...)
		}
	}
	slices.Sort(takes)
	slices.Sort(sends)
	takes, sends = slices.Compact(takes), slices.Compact(sends)
	const key = "customer_id"
	var connect strings.Builder
	for _, event := range takes {
		fmt.Fprintf(&connect, "  - event: %s\n    from: .\n    to: helper\n    resolution: select-or-create\n", event)
		if c.missingKeyField(event, key) != "" {
			withoutKey += fmt.Sprintf(" Instead of `%s`, write the field of `%s` that says which customer it is. If it has none, add one.", key, event)
		}
	}
	for _, event := range sends {
		fmt.Fprintf(&connect, "  - event: %s\n    from: helper\n    to: .\n", event)
	}
	return "# schema.yaml at the top\n" + yamlEventList("inputs", c.source.FlowInputEvents(".")) + yamlEventList("outputs", c.source.FlowOutputEvents(".")) + "connect:\n" + connect.String() +
		"\n# helper/schema.yaml\ninstance: " + key + "\n" + yamlEventList("inputs", takes) + yamlEventList("outputs", sends) +
		"\n# helper/state.yaml\n" + key + ": text\n", withoutKey
}

func (c *checkerContext) missingKeyField(event, key string) string {
	if described, found, err := c.source.ResolveEffectiveCompiledFlowEventSchema(".", event); err == nil && found {
		if _, carries := described.StructuralField(key); !carries {
			return fmt.Sprintf(" Give `%s` the field `%s`, which says whose it is.", event, key)
		}
	}
	return ""
}

func yamlEventList(name string, events []string) string {
	if len(events) == 0 {
		return ""
	}
	return name + ":\n  - " + strings.Join(events, "\n  - ") + "\n"
}

func (c *checkerContext) stateMachineCoherence() []Finding {
	if c.stateLoaded {
		return c.stateFindings
	}
	c.stateLoaded = true
	for _, entry := range lifecycleFlowSchemas(c.source) {
		flowID := entry.flowID
		schema := entry.schema
		if strings.TrimSpace(flowID) == "." && !schema.UsesAuthoredStages() {
			continue
		}
		states := declaredStatesForFlow(c.source, flowID)
		initial := strings.TrimSpace(c.source.FlowInitialStage(flowID))
		if graph, ok := semanticview.WorkflowStageTopology(c.source, flowID); ok && graph.FlowID == flowID && graph.ValidStageCatalog() {
			for _, message := range graph.HandlerSourceErrors() {
				c.stateFindings = append(c.stateFindings, Finding{CheckID: "state_machine_coherence", Severity: "error", Message: message, Location: flowID})
			}
			compiledInitial := ""
			if graph.HasInitialStage() {
				ref, err := graph.InitialStageRef()
				if err != nil {
					c.stateFindings = append(c.stateFindings, Finding{
						CheckID:  "state_machine_coherence",
						Severity: "error",
						Message:  fmt.Sprintf("flow %s selected compiled initial stage is undeclared", flowID),
						Location: strings.TrimSpace(flowID),
					})
				} else {
					compiledInitial = ref.ID()
				}
			}
			if initial != compiledInitial {
				c.stateFindings = append(c.stateFindings, Finding{
					CheckID:  "state_machine_coherence",
					Severity: "error",
					Message:  fmt.Sprintf("flow %s authored initial stage %q disagrees with selected compiled initial stage %q", flowID, initial, compiledInitial),
					Location: strings.TrimSpace(flowID),
				})
			}
		}
		if initial != "" {
			if _, ok := states[initial]; !ok {
				c.stateFindings = append(c.stateFindings, Finding{
					CheckID:  "state_machine_coherence",
					Severity: "error",
					Message:  fmt.Sprintf("flow %s initial_state %s missing from states", flowID, initial),
					Location: strings.TrimSpace(flowID),
				})
			}
		}
	}
	for _, record := range c.source.ExecutableNodeRecords() {
		node, err := record.Identity()
		if err != nil {
			continue
		}
		nodeID := node.Key()
		flowID := node.FlowPath()
		declaredStates := declaredStatesForFlow(c.source, flowID)
		if len(declaredStates) == 0 {
			continue
		}
		for eventType, handler := range c.source.ExecutableNodeEventHandlers(node) {
			eventType = strings.TrimSpace(eventType)
			for _, target := range handlerAdvanceTargets(handler) {
				target = strings.TrimSpace(target)
				if target == "" {
					continue
				}
				if flowIsStateless(c.source, flowID) {
					c.stateFindings = append(c.stateFindings, Finding{
						CheckID:  "state_machine_coherence",
						Severity: "error",
						Message:  fmt.Sprintf("node %s handler %s advances_to is invalid in stateless flow %s", nodeID, eventType, validationFlowLabel(flowID)),
						Location: nodeID,
					})
					continue
				}
				if _, ok := declaredStates[target]; ok {
					continue
				}
				c.stateFindings = append(c.stateFindings, Finding{
					CheckID:  "state_machine_coherence",
					Severity: "error",
					Message:  fmt.Sprintf("node %s handler %s advances_to %s outside flow %s states", nodeID, eventType, target, validationFlowLabel(flowID)),
					Location: nodeID,
				})
			}
		}
	}
	for _, transition := range c.source.DerivedHandlerTransitions() {
		flowID := transition.Node.FlowPath()
		target := strings.TrimSpace(transition.AdvancesTo)
		if target == "" {
			continue
		}
		if flowIsStateless(c.source, flowID) {
			c.stateFindings = append(c.stateFindings, Finding{
				CheckID:  "state_machine_coherence",
				Severity: "error",
				Message:  fmt.Sprintf("handler transition %s advances_to is invalid in stateless flow %s", transition.ID, validationFlowLabel(flowID)),
				Location: strings.TrimSpace(transition.ID),
			})
			continue
		}
		validTargets := declaredStatesForFlow(c.source, flowID)
		if len(validTargets) == 0 {
			continue
		}
		if _, ok := validTargets[target]; ok {
			continue
		}
		c.stateFindings = append(c.stateFindings, Finding{
			CheckID:  "state_machine_coherence",
			Severity: "error",
			Message:  fmt.Sprintf("handler transition %s advances_to %s outside flow %s states", transition.ID, target, validationFlowLabel(flowID)),
			Location: strings.TrimSpace(transition.ID),
		})
	}
	return c.stateFindings
}

func (c *checkerContext) nativeTools() []Finding {
	if c.nativeLoaded {
		return c.nativeFindings
	}
	c.nativeLoaded = true
	addNativeFindings := func(agentLabel string, agent runtimecontracts.AgentRegistryEntry) {
		for key, value := range agent.NativeTools {
			key = strings.TrimSpace(key)
			switch key {
			case "bash", "web_search", "file_io":
			default:
				c.nativeFindings = append(c.nativeFindings, Finding{
					CheckID:  "native_tools_valid",
					Severity: "error",
					Message:  fmt.Sprintf("agent %s native_tools.%s is not a recognized capability", agentLabel, key),
					Location: strings.TrimSpace(agentLabel),
				})
				continue
			}
			if _, ok := value.(bool); ok {
				continue
			}
			c.nativeFindings = append(c.nativeFindings, Finding{
				CheckID:  "native_tools_valid",
				Severity: "error",
				Message:  fmt.Sprintf("agent %s native_tools.%s must be boolean", agentLabel, key),
				Location: strings.TrimSpace(agentLabel),
			})
		}
	}
	declarations := semanticview.AgentDeclarations(c.source)
	localIDCounts := map[string]int{}
	for _, declaration := range declarations {
		localIDCounts[declaration.LocalID]++
	}
	for _, declaration := range declarations {
		addNativeFindings(declaration.Label(localIDCounts[declaration.LocalID] > 1), declaration.Entry)
	}
	return uniqueFindings(c.nativeFindings)
}

func (c *checkerContext) flowDataAccess() []Finding {
	var findings []Finding
	for _, item := range flowdata.ValidateSource(c.source) {
		location := strings.TrimSpace(item.AgentLabel)
		if location == "" {
			location = "flow_data_access"
		}
		filename := strings.TrimSpace(item.Filename)
		message := strings.TrimSpace(item.Message)
		if filename != "" {
			message = fmt.Sprintf("%s (%s)", message, filename)
		}
		findings = append(findings, Finding{
			CheckID:  "flow_data_access_validation",
			Severity: SeverityHardInvalidity,
			Message:  message,
			Location: location,
		})
	}
	return uniqueFindings(findings)
}

func (c *checkerContext) platformNamespace() []Finding {
	if c.namespaceLoaded {
		return c.namespaceFindings
	}
	c.namespaceLoaded = true

	addEventCatalogClaim := func(eventType, location string) {
		if finding, ok := platformProducerClaimFinding(
			c.source,
			eventType,
			location,
			func(eventType string) string {
				return fmt.Sprintf(runtimecontracts.PlatformEventRedeclarationMessage, eventType)
			},
			func(eventType string) string {
				return fmt.Sprintf("event %s uses reserved platform.* namespace", eventType)
			},
		); ok {
			c.namespaceFindings = append(c.namespaceFindings, finding)
		}
	}

	for eventType := range c.source.EventEntries() {
		eventType = strings.TrimSpace(eventType)
		addEventCatalogClaim(eventType, eventType)
	}
	for _, scope := range c.source.FlowScopes() {
		scopeLabel := flowScopeLabel(scope.ID, scope.Path)
		for eventType := range scope.Events {
			eventType = strings.TrimSpace(eventType)
			addEventCatalogClaim(eventType, scopedObjectLabel(scopeLabel, eventType))
		}
	}

	census := semanticview.BuildAuthoredEventEndpointCensus(c.source)
	for _, endpoint := range census.Producers() {
		c.namespaceFindings = append(c.namespaceFindings, platformProducerEndpointFindings(c.source, endpoint)...)
	}
	for _, endpoint := range census.OutputPins() {
		flowID := strings.TrimSpace(endpoint.FlowID)
		location := flowID
		if flowID == "." {
			location = "root schema"
		}
		if finding, ok := platformProducerClaimFinding(
			c.source,
			endpoint.Event.Authored,
			location,
			func(eventType string) string {
				if flowID == "." {
					return fmt.Sprintf("root schema outputs references platform-emitted event %s; platform owns this event", eventType)
				}
				return fmt.Sprintf("flow %s outputs references platform-emitted event %s; platform owns this event", flowID, eventType)
			},
			func(eventType string) string {
				if flowID == "." {
					return fmt.Sprintf("root schema outputs references reserved platform.* namespace event %s", eventType)
				}
				return fmt.Sprintf("flow %s outputs references reserved platform.* namespace event %s", flowID, eventType)
			},
		); ok {
			c.namespaceFindings = append(c.namespaceFindings, finding)
		}
	}
	c.namespaceFindings = uniqueFindings(c.namespaceFindings)
	sort.SliceStable(c.namespaceFindings, func(i, j int) bool {
		if c.namespaceFindings[i].Location == c.namespaceFindings[j].Location {
			return c.namespaceFindings[i].Message < c.namespaceFindings[j].Message
		}
		return c.namespaceFindings[i].Location < c.namespaceFindings[j].Location
	})
	return c.namespaceFindings
}

func platformProducerEndpointFindings(source semanticview.Source, endpoint semanticview.AuthoredEventEndpoint) []Finding {
	if endpoint.Kind == semanticview.EventEndpointExternal || endpoint.Kind == semanticview.EventEndpointPlatform {
		return nil
	}
	eventType := endpoint.Event.Authored
	location := strings.TrimSpace(endpoint.FlowID)
	if location == "" {
		location = "root"
	}
	var catalogMessage, reservedMessage func(string) string
	switch endpoint.Kind {
	case semanticview.EventEndpointAgent:
		label := strings.TrimSpace(endpoint.AgentID)
		location = label
		if endpoint.FlowID != "" {
			location = scopedObjectLabel(flowScopeLabel(endpoint.FlowID, endpoint.FlowPath), label)
		}
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("agent %s emit_events references platform-emitted event %s; platform owns this event", location, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("agent %s emit_events references reserved platform.* namespace event %s", location, eventType)
		}
	case semanticview.EventEndpointNodeHandler:
		location = strings.TrimSpace(endpoint.NodeID)
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("node %s handler %s emits platform-emitted event %s; platform owns this event", endpoint.NodeID, endpoint.HandlerEvent, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("node %s handler %s emits reserved platform.* namespace event %s", endpoint.NodeID, endpoint.HandlerEvent, eventType)
		}
	case semanticview.EventEndpointNodeGenerated:
		location = strings.TrimSpace(endpoint.NodeID)
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("node %s produces platform-emitted event %s; platform owns this event", endpoint.NodeID, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("node %s produces reserved platform.* namespace event %s", endpoint.NodeID, eventType)
		}
	case semanticview.EventEndpointTimer:
		location = strings.TrimSpace(endpoint.TimerID)
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("timer %s fires platform-emitted event %s; platform owns this event", endpoint.TimerID, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("timer %s fires reserved platform.* namespace event %s", endpoint.TimerID, eventType)
		}
	case semanticview.EventEndpointAutoEmit:
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("flow %s auto_emit_on_create references platform-emitted event %s; platform owns this event", location, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("flow %s auto_emit_on_create references reserved platform.* namespace event %s", location, eventType)
		}
	default:
		location = endpoint.ProducerDescription()
		catalogMessage = func(eventType string) string {
			return fmt.Sprintf("%s emits platform-emitted event %s; platform owns this event", location, eventType)
		}
		reservedMessage = func(eventType string) string {
			return fmt.Sprintf("%s emits reserved platform.* namespace event %s", location, eventType)
		}
	}
	finding, ok := platformProducerClaimFinding(source, eventType, location, catalogMessage, reservedMessage)
	if !ok {
		return nil
	}
	return []Finding{finding}
}

func platformProducerClaimFinding(source semanticview.Source, eventType, location string, catalogMessage, reservedMessage func(string) string) (Finding, bool) {
	eventType = strings.TrimSpace(eventType)
	if source == nil || eventType == "" {
		return Finding{}, false
	}
	message := ""
	switch {
	case runtimecontracts.PlatformEventCatalogContains(source.PlatformSpec(), eventType):
		message = catalogMessage(eventType)
	case strings.HasPrefix(eventType, "platform."):
		message = reservedMessage(eventType)
	default:
		return Finding{}, false
	}
	return Finding{
		CheckID:  "platform_namespace_violation",
		Severity: "error",
		Message:  strings.TrimSpace(message),
		Location: strings.TrimSpace(location),
	}, true
}

func intentFindingsForDeclaration(scopeLabel, agentID string, entry runtimecontracts.AgentRegistryEntry) []Finding {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return nil
	}
	location := scopedObjectLabel(scopeLabel, agentID)
	if err := entry.ResolvedIntent.Validate(); err != nil {
		return []Finding{{
			CheckID:  "intent_resolution",
			Severity: SeverityHardInvalidity,
			Message:  fmt.Sprintf("%s/%s: declare one valid intent: source: %v", strings.TrimSpace(scopeLabel), agentID, err),
			Location: location,
		}}
	}
	if intentHasOpenTODO(entry.ResolvedIntent.Content) {
		return []Finding{{
			CheckID:  "intent_resolution",
			Severity: "warning",
			Message:  fmt.Sprintf("%s/%s: resolved intent contains TODO", strings.TrimSpace(scopeLabel), agentID),
			Location: location,
		}}
	}
	return nil
}

func intentHasOpenTODO(text string) bool {
	return strings.Contains(text, "<!-- TODO") && !strings.Contains(text, "<!-- DEFERRED")
}

func flowScopeLabel(id, path string) string {
	if id = strings.TrimSpace(id); id != "" {
		return id
	}
	return strings.TrimSpace(path)
}

func scopedObjectLabel(scopeLabel, objectID string) string {
	scopeLabel = strings.TrimSpace(scopeLabel)
	objectID = strings.TrimSpace(objectID)
	if scopeLabel == "" {
		return objectID
	}
	if objectID == "" {
		return scopeLabel
	}
	return scopeLabel + "/" + objectID
}

func stringSet(values []string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			out[value] = struct{}{}
		}
	}
	return out
}

func sortedSetKeys(items map[string]struct{}) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for key := range items {
		key = strings.TrimSpace(key)
		if key != "" {
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out
}

func flowIsStateless(source semanticview.Source, flowID string) bool {
	if source == nil {
		return false
	}
	flowID = strings.TrimSpace(flowID)
	graph, ok := semanticview.WorkflowStageTopology(source, flowID)
	return ok && graph.FlowID == flowID && graph.ValidStageCatalog() && graph.StageCount() == 0 && !graph.HasInitialStage()
}

func declaredStatesForFlow(source semanticview.Source, flowID string) map[string]struct{} {
	return stringSet(compiledStageIDsForFlow(source, flowID))
}

func compiledStageIDsForFlow(source semanticview.Source, flowID string) []string {
	flowID = strings.TrimSpace(flowID)
	graph, ok := semanticview.WorkflowStageTopology(source, flowID)
	if !ok || graph.FlowID != flowID || !graph.ValidStageCatalog() {
		return nil
	}
	return graph.StageIDs()
}

func compiledInitialStageForFlow(source semanticview.Source, flowID string) string {
	if source == nil {
		return ""
	}
	flowID = strings.TrimSpace(flowID)
	graph, ok := semanticview.WorkflowStageTopology(source, flowID)
	if !ok || graph.FlowID != flowID || !graph.HasInitialStage() {
		return ""
	}
	initial, err := graph.InitialStageRef()
	if err != nil {
		return ""
	}
	return initial.ID()
}

type lifecycleFlowSchemaEntry struct {
	flowID string
	schema runtimecontracts.FlowSchemaDocument
}

func lifecycleFlowSchemas(source semanticview.Source) []lifecycleFlowSchemaEntry {
	if source == nil {
		return nil
	}
	entries := source.FlowSchemaEntries()
	flowIDs := make([]string, 0, len(entries))
	for flowID := range entries {
		flowID = strings.TrimSpace(flowID)
		if flowID != "" {
			flowIDs = append(flowIDs, flowID)
		}
	}
	sort.Strings(flowIDs)
	out := make([]lifecycleFlowSchemaEntry, 0, len(flowIDs))
	for _, flowID := range flowIDs {
		out = append(out, lifecycleFlowSchemaEntry{flowID: flowID, schema: entries[flowID]})
	}
	return out
}

func flowUsesAuthoredStages(source semanticview.Source, flowID string) bool {
	flowID = strings.TrimSpace(flowID)
	for _, entry := range lifecycleFlowSchemas(source) {
		if strings.TrimSpace(entry.flowID) == flowID {
			return entry.schema.UsesAuthoredStages()
		}
	}
	return false
}

func validationFlowLabel(flowID string) string {
	if strings.TrimSpace(flowID) == "." {
		return "root"
	}
	return strings.TrimSpace(flowID)
}

func handlerAdvanceTargets(handler runtimecontracts.SystemNodeEventHandler) []string {
	return runtimecontracts.HandlerAdvanceTargets(handler)
}

func uniqueFindings(items []Finding) []Finding {
	if len(items) <= 1 {
		return items
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]Finding, 0, len(items))
	for _, item := range items {
		key := strings.Join([]string{
			strings.TrimSpace(item.CheckID),
			strings.TrimSpace(item.Severity),
			strings.TrimSpace(item.Location),
			strings.TrimSpace(item.Message),
		}, "\x00")
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, item)
	}
	return out
}

type permissionWarning struct {
	Message string
}

func mergedAgentPermissionWarnings(source semanticview.Source) []permissionWarning {
	if source == nil {
		return nil
	}
	declarations := semanticview.AgentDeclarations(source)
	out := make([]permissionWarning, 0, len(declarations))
	for _, declaration := range declarations {
		plan, err := semanticview.ScopedAgentNamePlan(source, declaration)
		if err != nil {
			out = append(out, permissionWarning{Message: err.Error()})
			continue
		}
		scopeLabel := validationFlowLabel(plan.OwnerFlowID)
		out = append(out, agentPermissionWarnings(source, plan.OwnerFlowID, scopeLabel, plan.AgentID, declaration)...)
	}
	return out
}

func agentPermissionWarnings(source semanticview.Source, flowID, scopeLabel, agentID string, declaration semanticview.AgentDeclaration) []permissionWarning {
	if source == nil {
		return nil
	}
	agent := declaration.Entry
	perms, err := runtimetools.ResolveAgentPermissions(source, flowID, agent)
	if err != nil {
		return []permissionWarning{{Message: fmt.Sprintf("%s/%s permissions resolution failed: %v", strings.TrimSpace(scopeLabel), strings.TrimSpace(agentID), err)}}
	}
	permSet := stringSet(perms)
	projection, projected := semanticview.ScopedAgentContractProjection(source, declaration)
	tools := agent.ConfiguredTools()
	out := make([]permissionWarning, 0, len(tools))
	for _, toolID := range tools {
		toolID = strings.TrimSpace(toolID)
		if toolID == "" {
			continue
		}
		if !projected {
			continue
		}
		entry, _ := projection.ToolEntry(toolID)
		required := entry.Permission().String()
		if required == "" {
			continue
		}
		if _, ok := permSet[required]; ok {
			continue
		}
		out = append(out, permissionWarning{Message: fmt.Sprintf("%s/%s: tool %q missing permission %q", strings.TrimSpace(scopeLabel), strings.TrimSpace(agentID), toolID, required)})
	}
	return out
}

func handlerDeclaresConflictingCompletion(handler runtimecontracts.SystemNodeEventHandler) bool {
	return len(handler.Rules) > 0 && handlerHasOnComplete(handler)
}

func handlerHasOnComplete(handler runtimecontracts.SystemNodeEventHandler) bool {
	return len(handler.OnComplete) > 0
}

func workflowFindEventCyclesLocal(graph map[string]map[string]struct{}) [][]string {
	seen := map[string]struct{}{}
	cycles := make([][]string, 0)
	var walk func(start, current string, path []string)
	walk = func(start, current string, path []string) {
		for _, next := range sortedSetKeys(graph[current]) {
			if next == start && len(path) > 1 {
				cycle := append(append([]string{}, path...), next)
				key := strings.Join(cycle, "->")
				if _, ok := seen[key]; ok {
					continue
				}
				seen[key] = struct{}{}
				cycles = append(cycles, cycle)
				continue
			}
			if _, ok := graph[next]; !ok || containsString(path, next) {
				continue
			}
			walk(start, next, append(path, next))
		}
	}
	for _, start := range sortedSetKeysFromGraphLocal(graph) {
		walk(start, start, []string{start})
	}
	return cycles
}

func sortedSetKeysFromGraphLocal(graph map[string]map[string]struct{}) []string {
	keys := make([]string, 0, len(graph))
	for key := range graph {
		key = strings.TrimSpace(key)
		if key != "" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}
