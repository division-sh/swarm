package bootverify

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/providerconnectors"
	runtimeagentintent "github.com/division-sh/swarm/internal/runtime/agentintent"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	runtimemanagedcredentials "github.com/division-sh/swarm/internal/runtime/managedcredentials"
	"github.com/division-sh/swarm/internal/runtime/mockperformance"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/semanticviewtest"
)

func TestCredentialChecksConsumeExactMockConnectorAdmission(t *testing.T) {
	for _, credentialKind := range []string{"static", "managed"} {
		t.Run(credentialKind, func(t *testing.T) {
			source, plan := mockConnectorCredentialFixture(t, credentialKind, false, false)
			reachability := commandConnectorEffectReachability(t, source, plan, executionposture.MockOnly)
			findings := newCheckerContext(context.Background(), source, Options{
				Credentials:        bootverifyCredentialStore{values: map[string]string{}},
				EffectReachability: reachability,
			}).credentials()
			for _, finding := range findings {
				if finding.Location == "provider_credential" {
					t.Fatalf("credential finding = %#v, want exact admitted mock connector to require no live credential", finding)
				}
			}
		})
	}
}

func TestCredentialChecksUseTypedSelectionAndExactResponseAuthority(t *testing.T) {
	source, plan := mockConnectorCredentialFixture(t, "static", false, false)
	mixedSource, mixedPlan := mockConnectorCredentialFixture(t, "static", false, true)
	mixedReachability := mockConnectorEffectReachability(t, mixedSource, mixedPlan)
	if got := mixedReachability.LiveAgentIDs(); len(got) != 2 || got[0] != "live-agent" || got[1] != "mock-agent" {
		t.Fatalf("live command agents = %#v, want both declarations regardless of doubles", got)
	}
	tests := []struct {
		name        string
		source      semanticview.Source
		opts        Options
		wantMissing bool
	}{
		{
			name:   "all mock exact responder removes unreachable tool requirement",
			source: source,
			opts: Options{
				Credentials:        bootverifyCredentialStore{values: map[string]string{}},
				EffectReachability: commandConnectorEffectReachability(t, source, plan, executionposture.MockOnly),
			},
		},
		{
			name:   "mixed source retains reachable tool requirement",
			source: mixedSource,
			opts: Options{
				Credentials:        bootverifyCredentialStore{values: map[string]string{}},
				EffectReachability: mixedReachability,
			},
			wantMissing: true,
		},
		{
			name:   "live command with all source doubles retains requirement",
			source: source,
			opts: Options{
				Credentials:        bootverifyCredentialStore{values: map[string]string{}},
				EffectReachability: mockConnectorEffectReachability(t, source, nil),
			},
			wantMissing: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			findings := newCheckerContext(context.Background(), tc.source, tc.opts).credentials()
			if got := credentialFindingContains(findings, "provider_credential", "tool provider.send"); got != tc.wantMissing {
				t.Fatalf("provider.send credential finding = %v, want %v; findings=%#v", got, tc.wantMissing, findings)
			}
			if tc.name == "mixed source retains reachable tool requirement" && !credentialFindingContains(findings, "provider_credential", "live-agent") {
				t.Fatalf("mixed credential findings = %#v, want exact live actor", findings)
			}
		})
	}
}

func TestCredentialChecksRetainAgentFreeToolRequirement(t *testing.T) {
	source, plan := mockConnectorCredentialFixture(t, "static", false, false)
	bundle := &runtimecontracts.WorkflowContractBundle{
		Tools: source.ToolEntries(),
		Nodes: map[string]runtimecontracts.SystemNodeContract{"provider-sender": scopedReachabilityActivityNode()},
	}
	agentFree := semanticviewtest.WrapRootAgents(bundle)
	reachability := mockConnectorEffectReachability(t, agentFree, plan)
	findings := newCheckerContext(context.Background(), agentFree, Options{
		Credentials:        bootverifyCredentialStore{values: map[string]string{}},
		EffectReachability: reachability,
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "tool provider.send") {
		t.Fatalf("agent-free credential findings = %#v, want outbound tool requirement retained", findings)
	}
	file, err := runtimecredentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Set(t.Context(), "provider_credential", "private-static-value"); err != nil {
		t.Fatal(err)
	}
	checker := newCheckerContext(t.Context(), agentFree, Options{Credentials: file, EffectReachability: reachability})
	if findings := checker.credentials(); len(findings) != 0 || len(checker.credentialSources) != 1 {
		t.Fatalf("healthy agent-free admission lost required-source evidence: findings=%v sources=%v", findings, checker.credentialSources)
	}
	if checker.credentialSources[0].Key != "provider_credential" || !strings.HasPrefix(checker.credentialSources[0].Reference, "file:") {
		t.Fatalf("required-source evidence = %+v", checker.credentialSources)
	}
	if missing, err := MissingStaticCredentialRequirements(t.Context(), agentFree, Options{Credentials: file, EffectReachability: reachability}); err != nil || len(missing) != 0 {
		t.Fatalf("provenance changed credential admission: missing=%v err=%v", missing, err)
	}
}

func TestCredentialChecksRetainAllMockToolUsedByLiveWorkflowActivity(t *testing.T) {
	source, plan := mockConnectorCredentialFixture(t, "static", false, false)
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		t.Fatal("mock connector source has no canonical bundle")
	}
	bundle.Nodes = map[string]runtimecontracts.SystemNodeContract{
		"provider-sender": {
			EventHandlers: map[string]runtimecontracts.SystemNodeEventHandler{
				"provider.requested": {Activity: runtimecontracts.ActivitySpec{ID: "provider_send", Tool: "provider.send"}},
				"provider.rule_requested": {Rules: []runtimecontracts.HandlerRuleEntry{{
					Condition: "true", Activity: runtimecontracts.ActivitySpec{ID: "provider_rule_send", Tool: "provider.send"},
				}}},
			},
		},
	}
	bundle.FlowTree.Root.Nodes = bundle.Nodes
	source = semanticview.Wrap(bundle)
	reachability := mockConnectorEffectReachability(t, source, plan)
	if sites := reachability.LiveWorkflowActivitySites("provider.send"); len(sites) != 2 ||
		!strings.Contains(strings.Join(sites, "\n"), "node provider-sender handler provider.requested") ||
		!strings.Contains(strings.Join(sites, "\n"), "node provider-sender handler provider.rule_requested") {
		t.Fatalf("live workflow activity sites = %#v", sites)
	}
	findings := newCheckerContext(context.Background(), source, Options{
		Credentials:        bootverifyCredentialStore{values: map[string]string{}},
		EffectReachability: reachability,
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "tool provider.send") ||
		!credentialFindingContains(findings, "provider_credential", "node provider-sender handler provider.requested") {
		t.Fatalf("credential findings = %#v, want live workflow activity requirement retained", findings)
	}
}

func TestMockOnlyPostureRequiresMockAgentsAndExactActivityResponses(t *testing.T) {
	profile, err := llmselection.ResolveActiveBackend(llmselection.BackendClaudeCLI)
	if err != nil {
		t.Fatal(err)
	}
	liveSource, livePlan := mockConnectorCredentialFixture(t, "static", false, true)
	if _, err := ResolveSourceBootEffectReachability(liveSource, profile, livePlan, executionposture.MockOnly, false); err == nil || !strings.Contains(err.Error(), "exact mock performance artifact") {
		t.Fatalf("live-agent reachability error = %v, want mock-only actor rejection", err)
	}

	mockSource, exactPlan := mockConnectorCredentialFixture(t, "static", false, false)
	bundle, ok := semanticview.Bundle(mockSource)
	if !ok {
		t.Fatal("mock connector source has no canonical bundle")
	}
	bundle.Nodes = map[string]runtimecontracts.SystemNodeContract{
		"provider-sender": {
			EventHandlers: map[string]runtimecontracts.SystemNodeEventHandler{
				"provider.requested": {Activity: runtimecontracts.ActivitySpec{ID: "provider_send", Tool: "provider.send"}},
			},
		},
	}
	bundle.FlowTree.Root.Nodes = bundle.Nodes
	mockSource = semanticview.Wrap(bundle)
	reachability, err := ResolveSourceBootEffectReachability(mockSource, profile, exactPlan, executionposture.MockOnly, false)
	if err != nil {
		t.Fatalf("mock-only exact response reachability: %v", err)
	}
	if reachability.ToolCredentialRequired("provider.send") {
		t.Fatal("mock-only exact provider activity retained a live credential requirement")
	}
	if _, err := ResolveSourceBootEffectReachability(mockSource, profile, nil, executionposture.MockOnly, false); err == nil || !strings.Contains(err.Error(), "exact mock response") {
		t.Fatalf("missing-response reachability error = %v, want exact responder rejection", err)
	}
	object := runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)
	bundle.Tools["provider.register"] = runtimecontracts.MustToolSchemaEntry(
		runtimecontracts.WithToolCategory("provider_registration"), runtimecontracts.WithToolHandler(runtimecontracts.ToolHandlerHTTP),
		runtimecontracts.WithToolSchemas(object, object), runtimecontracts.WithToolCredentials("registration_secret"),
		runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "POST", URL: "https://provider.example/register"}),
	)
	mockSource = semanticview.Wrap(bundle)
	for _, tc := range []struct {
		posture executionposture.Posture
		absent  bool
		want    bool
	}{{executionposture.MockOnly, true, false}, {executionposture.MockOnly, false, true}, {executionposture.Live, true, true}} {
		reachability, err := ResolveSourceBootEffectReachability(mockSource, profile, exactPlan, tc.posture, tc.absent)
		if err != nil || reachability.ToolCredentialRequired("provider.register") != tc.want {
			t.Fatalf("registration reachability posture=%s absent=%t: %+v err=%v", tc.posture, tc.absent, reachability, err)
		}
		if _, found := mockSource.ToolEntries()["provider.register"]; !found {
			t.Fatal("reachability removed the registration declaration")
		}
	}
	node := bundle.Nodes["provider-sender"]
	node.EventHandlers["provider.register_requested"] = runtimecontracts.SystemNodeEventHandler{
		Activity: runtimecontracts.ActivitySpec{ID: "provider_register", Tool: "provider.register"},
	}
	bundle.Nodes["provider-sender"] = node
	if _, err := ResolveSourceBootEffectReachability(semanticview.Wrap(bundle), profile, exactPlan, executionposture.MockOnly, true); err == nil ||
		!strings.Contains(err.Error(), `exact mock response for provider activity tool "provider.register"`) {
		t.Fatalf("registration activity bypassed exact responder refusal: %v", err)
	}
}

func TestCredentialChecksCensusScopedAgentsHiddenByAmbiguousAlias(t *testing.T) {
	source, plan := scopedAliasMockConnectorFixture(t, true)
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		t.Fatal("missing fixture bundle")
	}
	for _, path := range []string{"project-live", "flow-live"} {
		flow := bundle.FlowTree.ByID[path]
		agent := flow.Agents["shared-worker"]
		agent.Tools = []string{"provider.send"}
		flow.Agents["shared-worker"] = agent
	}

	reachability := mockConnectorEffectReachability(t, source, plan)
	liveAgents := strings.Join(reachability.LiveAgentIDs(), "\n")
	for _, want := range []string{
		"flow project-live agent shared-worker",
		"flow flow-live agent shared-worker",
	} {
		if !strings.Contains(liveAgents, want) {
			t.Fatalf("scoped live agents = %q, want %q", liveAgents, want)
		}
	}
	findings := newCheckerContext(context.Background(), source, Options{
		Credentials:        bootverifyCredentialStore{values: map[string]string{}},
		EffectReachability: reachability,
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "tool provider.send") ||
		!credentialFindingContains(findings, "provider_credential", "flow project-live agent shared-worker") ||
		!credentialFindingContains(findings, "provider_credential", "flow flow-live agent shared-worker") {
		t.Fatalf("credential findings = %#v, want both hidden scoped live declarations", findings)
	}
}

func TestCredentialChecksCensusScopedActivitiesHiddenByAmbiguousAlias(t *testing.T) {
	source, plan := scopedAliasMockConnectorFixture(t, false)
	sharedSenderCount := 0
	for _, record := range source.ExecutableNodeRecords() {
		if node, err := record.Identity(); err == nil && node.NodeID() == "shared-sender" {
			sharedSenderCount++
		}
	}
	if sharedSenderCount != 4 {
		t.Fatalf("exact shared-sender declaration count = %d, want four scoped declarations", sharedSenderCount)
	}
	addScopedAliasActivities(t, source)

	reachability := mockConnectorEffectReachability(t, source, plan)
	if got := reachability.LiveAgentIDs(); len(got) != 5 {
		t.Fatalf("live agents = %#v, want root plus four scoped declarations despite doubles", got)
	}
	sites := strings.Join(reachability.LiveWorkflowActivitySites("provider.send"), "\n")
	for _, want := range []string{
		"flow project-live flow project-live node shared-sender handler provider.requested",
		"flow flow-live flow flow-live node shared-sender handler provider.requested",
	} {
		if !strings.Contains(sites, want) {
			t.Fatalf("scoped activity sites = %q, want %q", sites, want)
		}
	}
	findings := newCheckerContext(context.Background(), source, Options{
		Credentials:        bootverifyCredentialStore{values: map[string]string{}},
		EffectReachability: reachability,
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "tool provider.send") ||
		!credentialFindingContains(findings, "provider_credential", "flow project-live flow project-live node shared-sender") ||
		!credentialFindingContains(findings, "provider_credential", "flow flow-live flow flow-live node shared-sender") {
		t.Fatalf("credential findings = %#v, want both hidden scoped activity declarations", findings)
	}
}

func TestNativeToolChecksCensusScopedAgentsHiddenByAmbiguousAlias(t *testing.T) {
	source, _ := scopedAliasMockConnectorFixtureWithNativeTools(t, true)
	findings := newCheckerContext(context.Background(), source, Options{}).nativeTools()
	joined := fmt.Sprint(findings)
	for _, want := range []string{
		"flow project-live agent shared-worker",
		"flow project-mock agent shared-worker",
		"flow flow-live agent shared-worker",
		"flow flow-mock agent shared-worker",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("native findings = %#v, want %q", findings, want)
		}
	}
}

func TestCredentialChecksRetainNonToolRequirementsSharingAKey(t *testing.T) {
	source, plan := mockConnectorCredentialFixture(t, "static", true, false)
	findings := newCheckerContext(context.Background(), source, Options{
		Credentials:        bootverifyCredentialStore{values: map[string]string{}},
		EffectReachability: commandConnectorEffectReachability(t, source, plan, executionposture.MockOnly),
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "mcp_server audit") {
		t.Fatalf("credential findings = %#v, want non-tool MCP requirement", findings)
	}
	if credentialFindingContains(findings, "provider_credential", "tool provider.send") {
		t.Fatalf("credential findings = %#v, admitted connector requirement survived filtering", findings)
	}
}

func TestManagedCredentialChecksRetainMixedSourceRequirement(t *testing.T) {
	source, plan := mockConnectorCredentialFixture(t, "managed", false, true)
	reachability := mockConnectorEffectReachability(t, source, plan)
	findings := newCheckerContext(context.Background(), source, Options{
		EffectReachability: reachability,
		ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(),
	}).credentials()
	if !credentialFindingContains(findings, "provider_credential", "tool provider.send") || !credentialFindingContains(findings, "provider_credential", "live-agent") {
		t.Fatalf("managed credential findings = %#v, want exact live actor and tool requirement", findings)
	}
}

func TestCredentialDemandUsesOnlyTheResolvedScopedToolContract(t *testing.T) {
	source, _ := scopedAliasMockConnectorFixture(t, true)
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		t.Fatal("missing fixture bundle")
	}
	base := source.ToolEntries()["provider.send"]
	for flow, scope := range map[string]string{"project-live": "used", "flow-live": "unused"} {
		entry, err := base.WithManagedCredential(runtimecontracts.ManagedCredentialRef{
			Key: "shared_managed_key", Scopes: []string{scope},
		})
		if err != nil {
			t.Fatal(err)
		}
		bundle.FlowTree.ByID[flow].Tools = map[string]runtimecontracts.ToolSchemaEntry{"provider.send": entry}
	}
	usedFlow := bundle.FlowTree.ByID["project-live"]
	usedFlow.Nodes["shared-sender"] = scopedReachabilityActivityNode()
	source = semanticview.Wrap(bundle)
	opts := Options{
		EffectReachability: mockConnectorEffectReachability(t, source, nil),
		ManagedCredentials: runtimemanagedcredentials.NewMemoryStore(),
	}
	static, err := InspectStaticCredentialRequirements(t.Context(), source, opts)
	if err != nil || len(static) != 0 {
		t.Fatalf("unused inherited static tool required a credential: %+v, %v", static, err)
	}
	managed, err := MissingManagedCredentialRequirements(t.Context(), source, opts)
	if err != nil || len(managed) != 1 || managed[0].Key != "shared_managed_key" || len(managed[0].RequiredBy) != 1 {
		t.Fatalf("managed demand did not identify one used contract: %+v, %v", managed, err)
	}
	if req := managed[0].RequiredBy[0]; req.Name != "provider.send" || strings.Join(req.Scopes, ",") != "used" {
		t.Fatalf("unused sibling contract contributed to boot requirements: %+v", req)
	}
}

func mockConnectorCredentialFixture(t *testing.T, credentialKind string, includeSibling, includeUnmocked bool) (semanticview.Source, *providerconnectors.MockResponsePlan) {
	t.Helper()
	connector := runtimecontracts.MustToolSchemaEntry(runtimecontracts.WithToolCategory("provider_connector"), runtimecontracts.WithToolHandler(runtimecontracts.MustToolHandlerKind("http")), runtimecontracts.WithToolSchemas(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object")),

		runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("object"), runtimecontracts.ToolSchemaProperties(map[string]runtimecontracts.ToolInputSchema{
			"message_id": runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaKind("string")),
		}), runtimecontracts.ToolSchemaRequired("message_id"))), runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "POST", URL: "https://provider.example/messages"}), runtimecontracts.WithToolResponseSuccess(runtimecontracts.HTTPResponseSuccess{
		Kind: "http_status_2xx",
	}))

	var err error
	switch credentialKind {
	case "static":
		connector, err = connector.WithStaticCredentials("provider_credential")
	case "managed":
		connector, err = connector.WithManagedCredential(runtimecontracts.ManagedCredentialRef{Key: "provider_credential"})
	default:
		t.Fatalf("unsupported credential kind %q", credentialKind)
	}
	if err != nil {
		t.Fatalf("derive connector credential contract: %v", err)
	}
	tools := map[string]runtimecontracts.ToolSchemaEntry{"provider.send": connector}
	if includeSibling {
		objectSchema := runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaObject)
		tools["audit.call"] = runtimecontracts.MustToolSchemaEntry(
			runtimecontracts.WithToolHandler(runtimecontracts.ToolHandlerHTTP),
			runtimecontracts.WithToolSchemas(objectSchema, objectSchema),
			runtimecontracts.WithToolHTTP(runtimecontracts.HTTPToolSpec{Method: "POST", URL: "https://audit.example/calls"}),
			runtimecontracts.WithToolCredentials("provider_credential"),
		)
	}
	bundle := &runtimecontracts.WorkflowContractBundle{
		Agents: map[string]runtimecontracts.AgentRegistryEntry{
			"mock-agent": {
				ID:             "mock-agent",
				Model:          llmselection.ModelAliasRegular,
				Tools:          []string{"provider.send"},
				ResolvedIntent: bootverifyTestResolvedIntent("mock-agent"),
				Mock: mockperformance.Performance{
					Kind:   "python",
					Module: "mocks/mock-agent.py",
					Source: []byte("def handle(input):\n    return {}\n"),
					Digest: "sha256:" + strings.Repeat("a", 64),
				},
			},
		},
		Tools: tools,
	}
	if includeUnmocked {
		bundle.Agents["live-agent"] = runtimecontracts.AgentRegistryEntry{
			ID:             "live-agent",
			Model:          llmselection.ModelAliasRegular,
			Tools:          []string{"provider.send"},
			ResolvedIntent: bootverifyTestResolvedIntent("live-agent"),
		}
	}
	if includeSibling {
		bundle.Policy = runtimecontracts.PolicyDocument{Values: map[string]runtimecontracts.PolicyValue{
			"mcp_servers": {Value: map[string]any{
				"audit": map[string]any{"prefix": "audit", "credentials_key": "provider_credential"},
			}},
		}}
	}
	source := semanticviewtest.WrapRootAgents(bundle)
	plan, err := providerconnectors.CompileMockResponsePlan(source)
	if err != nil {
		t.Fatalf("CompileMockResponsePlan: %v", err)
	}
	return source, plan
}

func scopedAliasMockConnectorFixture(t *testing.T, includeLive bool) (semanticview.Source, *providerconnectors.MockResponsePlan) {
	return scopedAliasMockConnectorFixtureOptions(t, includeLive, false)
}

func scopedAliasMockConnectorFixtureWithNativeTools(t *testing.T, includeLive bool) (semanticview.Source, *providerconnectors.MockResponsePlan) {
	source, plan := scopedAliasMockConnectorFixtureOptions(t, includeLive, false)
	bundle, ok := semanticview.Bundle(source)
	if !ok {
		t.Fatal("scoped fixture has no canonical bundle")
	}
	// Unknown authored capabilities now fail during source admission. Retain
	// this independent defensive-check proof using a deliberately invalid model.
	for _, path := range []string{"project-live", "project-mock", "flow-live", "flow-mock"} {
		flow := bundle.FlowTree.ByID[path]
		entry := flow.Agents["shared-worker"]
		entry.NativeTools = map[string]any{"hidden_capability": true}
		flow.Agents["shared-worker"] = entry
	}
	return semanticview.Wrap(bundle), plan
}

func scopedAliasMockConnectorFixtureOptions(t *testing.T, includeLive, includeInvalidNativeTools bool) (semanticview.Source, *providerconnectors.MockResponsePlan) {
	t.Helper()
	root := t.TempDir()
	writeBootverifyFixtureFile(t, filepath.Join(root, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeBootverifyFixtureFile(t, filepath.Join(root, "schema.yaml"), "stages: []\n")
	writeBootverifyFixtureFile(t, filepath.Join(root, "state.yaml"), "item_id: string\n")
	writeScopedReachabilityAgentFile(t, filepath.Join(root, "agents.yaml"), "root-mock", "mocks/root-mock.py", false)
	writeBootverifyFixtureFile(t, filepath.Join(root, "mocks", "root-mock.py"), "def handle(input):\n    return {'text': 'mock'}\n")
	writeBootverifyFixtureFile(t, filepath.Join(root, "nodes.yaml"), `
root-node:
  {}
`)

	for _, child := range []struct {
		name string
		live bool
	}{
		{name: "project-mock"},
		{name: "project-live", live: includeLive},
		{name: "flow-mock"},
		{name: "flow-live", live: includeLive},
	} {
		dir := filepath.Join(root, child.name)
		writeBootverifyFixtureFile(t, filepath.Join(dir, "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
		writeBootverifyFixtureFile(t, filepath.Join(dir, "schema.yaml"), "# fixture: "+child.name+"\n\nstages: []\n")
		module := "mocks/shared-worker.py"
		writeScopedReachabilityAgentFile(t, filepath.Join(dir, "agents.yaml"), "shared-worker", module, child.live, scopedReachabilityNativeTools(includeInvalidNativeTools))
		if !child.live {
			writeBootverifyFixtureFile(t, filepath.Join(dir, filepath.FromSlash(module)), "def handle(input):\n    return {'text': 'mock'}\n")
		}
		writeBootverifyFixtureFile(t, filepath.Join(dir, "nodes.yaml"), scopedReachabilityNodeYAML())
	}

	repoRoot := repoRootForBootverifyTest(t)
	bundle := loadFixtureBundleAt(t, repoRoot, root, runtimecontracts.DefaultPlatformSpecFile(repoRoot))
	connectorSource, _ := mockConnectorCredentialFixture(t, "static", false, false)
	bundle.Tools = connectorSource.ToolEntries()
	bundle.FlowTree.Root.Tools = bundle.Tools
	source := semanticview.Wrap(bundle)
	plan, err := providerconnectors.CompileMockResponsePlan(source)
	if err != nil {
		t.Fatalf("CompileMockResponsePlan: %v", err)
	}
	return source, plan
}

func writeScopedReachabilityAgentFile(t *testing.T, path, agentID, module string, live bool, extra ...string) {
	t.Helper()
	contents := agentID + ":\n  model: regular\n  intent:\n    inline: Inspect provider reachability for this test fixture.\n"
	if !live {
		contents += "  mock:\n    kind: python\n    module: " + module + "\n"
	}
	contents += strings.Join(extra, "")
	writeBootverifyFixtureFile(t, path, contents)
}

func bootverifyTestResolvedIntent(agentID string) runtimeagentintent.Resolved {
	resolved, err := runtimeagentintent.Resolve(
		runtimeagentintent.SourceInline,
		"inline",
		"agents.yaml#agents."+strings.TrimSpace(agentID)+".intent",
		"Inspect provider reachability for this test fixture.",
	)
	if err != nil {
		panic(err)
	}
	return resolved
}

func scopedReachabilityNativeTools(enabled bool) string {
	if !enabled {
		return ""
	}
	return "  native_tools:\n    hidden_capability: true\n"
}

func scopedReachabilityNodeYAML() string {
	return `
shared-sender:
  {}
`
}

func addScopedAliasActivities(t *testing.T, source semanticview.Source) {
	t.Helper()
	found := map[string]bool{"project-live": false, "flow-live": false}
	for _, scope := range source.FlowScopes() {
		if _, wanted := found[scope.ID]; !wanted {
			continue
		}
		scope.Nodes["shared-sender"] = scopedReachabilityActivityNode()
		found[scope.ID] = true
	}
	if !found["project-live"] || !found["flow-live"] {
		t.Fatalf("scoped activity fixture missing child flows: %#v", found)
	}
}

func scopedReachabilityActivityNode() runtimecontracts.SystemNodeContract {
	return runtimecontracts.SystemNodeContract{

		EventHandlers: map[string]runtimecontracts.SystemNodeEventHandler{
			"provider.requested": {
				Activity: runtimecontracts.ActivitySpec{ID: "provider_send", Tool: "provider.send"},
			},
		},
	}
}

func mockConnectorEffectReachability(t *testing.T, source semanticview.Source, plan *providerconnectors.MockResponsePlan) SourceBootEffectReachability {
	t.Helper()
	return commandConnectorEffectReachability(t, source, plan, executionposture.Live)
}

func commandConnectorEffectReachability(t *testing.T, source semanticview.Source, plan *providerconnectors.MockResponsePlan, posture executionposture.Posture) SourceBootEffectReachability {
	t.Helper()
	profile, err := llmselection.ResolveActiveBackend(llmselection.BackendClaudeCLI)
	if err != nil {
		t.Fatalf("ResolveActiveBackend: %v", err)
	}
	reachability, err := ResolveSourceBootEffectReachability(source, profile, plan, posture, false)
	if err != nil {
		t.Fatalf("ResolveSourceBootEffectReachability: %v", err)
	}
	return reachability
}

func credentialFindingContains(findings []Finding, location, fragment string) bool {
	for _, finding := range findings {
		if finding.Location == location && strings.Contains(finding.Message, fragment) {
			return true
		}
	}
	return false
}
