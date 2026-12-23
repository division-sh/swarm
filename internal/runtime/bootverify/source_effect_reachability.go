package bootverify

import (
	"fmt"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/providerconnectors"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/executionmode"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

// SourceBootEffectReachability is the boot-time projection of canonical actor
// selection and exact mock responder admission. Its zero value fails closed.
type SourceBootEffectReachability struct {
	resolved                  bool
	useLiveToolDemand         bool
	liveCredentialTools       []semanticview.CredentialToolUse
	liveAgentIDs              []string
	liveWorkflowActivitySites map[string][]string
	unreachableOutboundTools  map[string]struct{}
}

// SourceBootEffectContext is the canonical boot projection shared by
// verify/serve validation and local preflight.
type SourceBootEffectContext struct {
	Source                 semanticview.Source
	MockConnectorResponses *providerconnectors.MockResponsePlan
	Reachability           SourceBootEffectReachability
}

// PrepareSourceBootEffectContext compiles the exact mock response plan and
// derives effect reachability from an already admitted effective source.
func PrepareSourceBootEffectContext(source semanticview.Source, configuredDefault llmselection.Profile, posture executionposture.Posture, publicIngressAbsent bool) (SourceBootEffectContext, error) {
	if source == nil {
		return SourceBootEffectContext{}, fmt.Errorf("effective semantic source is required")
	}
	plan, err := providerconnectors.CompileMockResponsePlan(source)
	if err != nil {
		return SourceBootEffectContext{}, fmt.Errorf("provider connector mock response compilation failed: %w", err)
	}
	reachability, err := ResolveSourceBootEffectReachability(source, configuredDefault, plan, posture, publicIngressAbsent)
	if err != nil {
		return SourceBootEffectContext{}, fmt.Errorf("resolve source boot effect reachability: %w", err)
	}
	return SourceBootEffectContext{
		Source:                 source,
		MockConnectorResponses: plan,
		Reachability:           reachability,
	}, nil
}

// ResolveSourceBootEffectReachability derives which outbound tool transports
// can still execute for one effective source. Any live-selected agent or
// declarative workflow activity keeps its outbound tools reachable; an
// mock command admits exact responders without changing authored declarations.
func ResolveSourceBootEffectReachability(source semanticview.Source, configuredDefault llmselection.Profile, plan *providerconnectors.MockResponsePlan, posture executionposture.Posture, publicIngressAbsent bool) (SourceBootEffectReachability, error) {
	if source == nil {
		return SourceBootEffectReachability{}, fmt.Errorf("semantic source is required")
	}
	if !posture.Valid() {
		return SourceBootEffectReachability{}, fmt.Errorf("runtime execution posture is required")
	}

	agents := semanticview.AgentDeclarations(source)

	activitySites, activityTools := sourceLiveWorkflowActivitySites(source)
	fact := SourceBootEffectReachability{
		resolved:                  true,
		useLiveToolDemand:         posture == executionposture.Live,
		liveCredentialTools:       activityTools,
		liveWorkflowActivitySites: activitySites,
	}
	localIDCounts := map[string]int{}
	for _, agent := range agents {
		localIDCounts[agent.LocalID]++
	}
	liveAgentLabels := map[string]struct{}{}
	for _, agent := range agents {
		selection, err := llmselection.ResolveAgentExecutionSelection(llmselection.AgentExecutionSelectionInput{
			Posture:           posture,
			ConfiguredDefault: configuredDefault,
			MockConfigured:    agent.Entry.Mock.Configured(),
		})
		if err != nil {
			return SourceBootEffectReachability{}, fmt.Errorf("resolve effective execution selection for agent %q: %w", agent.Label(localIDCounts[agent.LocalID] > 1), err)
		}
		if selection.Mode != executionmode.Mock {
			liveAgentLabels[agent.Label(localIDCounts[agent.LocalID] > 1)] = struct{}{}
			fact.liveCredentialTools = append(fact.liveCredentialTools, agentCredentialTools(source, agent)...)
		}
	}
	fact.liveAgentIDs = sortedSetKeysLocal(liveAgentLabels)
	if posture == executionposture.MockOnly {
		for toolID, sites := range fact.liveWorkflowActivitySites {
			entries := sourceToolEntriesByID(source)[toolID]
			if len(sites) > 0 && !exactMockResponderAdmitsEveryEntry(plan, toolID, entries) {
				return SourceBootEffectReachability{}, fmt.Errorf("mock test execution requires an exact mock response for provider activity tool %q at %s", toolID, strings.Join(sites, ", "))
			}
		}
		fact.unreachableOutboundTools = map[string]struct{}{}
		for toolID, entries := range sourceToolEntriesByID(source) {
			registrationUnreachable := publicIngressAbsent && len(entries) != 0 && len(fact.liveWorkflowActivitySites[toolID]) == 0
			for _, entry := range entries {
				registrationUnreachable = registrationUnreachable && entry.Category() == runtimecontracts.ToolCategoryProviderRegistration
			}
			if registrationUnreachable || exactMockResponderAdmitsEveryEntry(plan, toolID, entries) {
				fact.unreachableOutboundTools[toolID] = struct{}{}
			}
		}
		return fact, nil
	}
	return fact, nil
}

// ToolCredentialRequired reports whether boot must retain a credential
// requirement for the named tool. Unknown and unresolved tools fail closed.
func (r SourceBootEffectReachability) ToolCredentialRequired(toolID string) bool {
	if !r.resolved {
		return true
	}
	_, unreachable := r.unreachableOutboundTools[strings.TrimSpace(toolID)]
	return !unreachable
}

// LiveAgentIDs returns the sorted declarations that keep outbound effects
// reachable. Ambiguous local IDs are scope-qualified.
func (r SourceBootEffectReachability) LiveAgentIDs() []string {
	return append([]string(nil), r.liveAgentIDs...)
}

// LiveWorkflowActivitySites returns the sorted declarative activity entrances
// that can execute the tool from live non-agent ingress.
func (r SourceBootEffectReachability) LiveWorkflowActivitySites(toolID string) []string {
	return append([]string(nil), r.liveWorkflowActivitySites[strings.TrimSpace(toolID)]...)
}

func sourceLiveWorkflowActivitySites(source semanticview.Source) (map[string][]string, []semanticview.CredentialToolUse) {
	sitesByTool := map[string][]string{}
	seen := map[string]map[string]struct{}{}
	var tools []semanticview.CredentialToolUse
	for _, record := range source.ExecutableNodeRecords() {
		node, err := record.Identity()
		if err != nil {
			continue
		}
		scopeLabel := "flow " + node.FlowPath()
		sites := runtimecontracts.ActivitySitesForNode(node, source.ExecutableNodeEventHandlers(node))
		appendWorkflowActivitySites(sitesByTool, seen, scopeLabel, sites)
		for _, site := range sites {
			toolID := strings.TrimSpace(site.Spec.Tool)
			if entry, ok := source.ActivityToolEntry(node, toolID); ok {
				tools = append(tools, semanticview.CredentialToolUse{FlowPath: node.FlowPath(), ToolID: toolID, Entry: entry})
			}
		}
	}
	for toolID := range sitesByTool {
		sort.Strings(sitesByTool[toolID])
	}
	return sitesByTool, tools
}

func agentCredentialTools(source semanticview.Source, agent semanticview.AgentDeclaration) []semanticview.CredentialToolUse {
	projection, ok := semanticview.ScopedAgentContractProjection(source, agent)
	if !ok {
		return nil
	}
	var tools []semanticview.CredentialToolUse
	for _, toolID := range agent.Entry.ConfiguredTools() {
		toolID = strings.TrimSpace(toolID)
		if entry, ok := projection.ToolEntry(toolID); ok && entry.AgentExposable() {
			tools = append(tools, semanticview.CredentialToolUse{FlowPath: projection.OwnerFlowID, ToolID: toolID, Entry: entry})
		}
	}
	return tools
}

func appendWorkflowActivitySites(sitesByTool map[string][]string, seen map[string]map[string]struct{}, scopeLabel string, sites []runtimecontracts.ActivitySite) {
	for _, site := range sites {
		toolID := strings.TrimSpace(site.Spec.Tool)
		if toolID == "" {
			continue
		}
		label := workflowActivitySiteLabel(scopeLabel, site)
		if seen[toolID] == nil {
			seen[toolID] = map[string]struct{}{}
		}
		if _, duplicate := seen[toolID][label]; duplicate {
			continue
		}
		seen[toolID][label] = struct{}{}
		sitesByTool[toolID] = append(sitesByTool[toolID], label)
	}
}

func workflowActivitySiteLabel(scopeLabel string, site runtimecontracts.ActivitySite) string {
	parts := []string{}
	if scopeLabel = strings.TrimSpace(scopeLabel); scopeLabel != "" {
		parts = append(parts, scopeLabel)
	}
	if flowID := site.Node.FlowPath(); flowID != "" {
		parts = append(parts, "flow "+flowID)
	}
	parts = append(parts, "node "+site.Node.NodeID(), "handler "+strings.TrimSpace(site.HandlerEventKey))
	if source := strings.TrimSpace(site.Source); source != "" {
		parts = append(parts, source)
	}
	return strings.Join(parts, " ")
}

func sourceToolEntriesByID(source semanticview.Source) map[string][]runtimecontracts.ToolSchemaEntry {
	out := map[string][]runtimecontracts.ToolSchemaEntry{}
	appendEntries := func(entries map[string]runtimecontracts.ToolSchemaEntry) {
		for rawID, entry := range entries {
			toolID := strings.TrimSpace(rawID)
			if toolID != "" {
				out[toolID] = append(out[toolID], entry)
			}
		}
	}
	appendEntries(source.ToolEntries())
	for _, scope := range source.FlowScopes() {
		appendEntries(scope.Tools)
	}
	return out
}

func exactMockResponderAdmitsEveryEntry(plan *providerconnectors.MockResponsePlan, toolID string, entries []runtimecontracts.ToolSchemaEntry) bool {
	if plan == nil || len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		if _, err := plan.Admit(toolID, entry); err != nil {
			return false
		}
	}
	return true
}
