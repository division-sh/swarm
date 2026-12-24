package semanticview_test

import (
	"strings"
	"testing"

	rootruntime "github.com/division-sh/swarm/internal/runtime"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil/packfixture"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
)

func TestMissingProviderToolUsesDeclaringFlow(t *testing.T) {
	members := map[string][]byte{}
	for label, body := range packfixture.ScopedActivityMembers() {
		if relative, found := strings.CutPrefix(label, "child/"); found {
			label = "chat/" + relative
		}
		members[label] = body
	}
	members["chat/nodes.yaml"] = []byte(strings.Replace(string(members["chat/nodes.yaml"]), "tool: shared", "tool: telegram.send_message", 1))
	bundle := loadScopedActivityBundle(t, members)
	_, err := semanticview.CompileActivityToolBindings(semanticview.Wrap(bundle))
	want := "tool telegram.send_message: no provider telegram in chat or an enclosing flow; `swarm import telegram` into the flow that uses it"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("activity compilation error = %v, want %q", err, want)
	}
	if got := bundle.MissingProviderToolReason("foreign", "telegram.send_message"); got != "" {
		t.Fatalf("unadmitted flow treated as provider absence: %q", got)
	}
}

func TestS1ActivityToolCompilationIncludesInheritedDeclarations(t *testing.T) {
	bundle := loadScopedActivityBundle(t, packfixture.ScopedActivityMembers())
	fact, err := correlation.NewSourceArtifactFact(bundle.SourceArtifact.BundleHash())
	if err != nil {
		t.Fatal(err)
	}
	projection, err := rootruntime.AdmitEffectiveSourceProjection(rootruntime.EffectiveSourceProjectionRequest{
		Source: semanticview.Wrap(bundle), SourceArtifactFact: fact,
	})
	if err != nil {
		t.Fatalf("inherited tool did not reach activity compilation: %v", err)
	}
	source := projection.Source()
	for _, flow := range []string{".", "child", "sibling", "inherited"} {
		event := "send.succeeded"
		if flow != "." {
			event = flow + "/" + event
		}
		resolution := semanticview.ResolveEventSchema(source, flow, event)
		if !resolution.HasCompiled || resolution.Classification != runtimecontracts.CompiledEventSchemaGenerated {
			t.Fatalf("activity outcome lost its exact compiled owner: flow=%s %+v", flow, resolution)
		}
		node, err := runtimeidentity.AdmitExecutableNodeDeclaration(flow, "sender")
		if err != nil {
			t.Fatal(err)
		}
		tool, present := source.ActivityToolEntry(node, "shared")
		if !present {
			t.Fatalf("scoped activity tool unavailable in %s", flow)
		}
		origin := flow
		if flow == "." || flow == "inherited" {
			origin = "root"
		}
		if actual, _ := tool.OutputSchema().Property("origin"); !actual.Equal(runtimecontracts.MustToolInputSchema(runtimecontracts.ToolSchemaString, runtimecontracts.ToolSchemaEnum(origin))) {
			t.Fatalf("activity execution and result schema disagree in %s", flow)
		}
	}
	// Reach: declaration and actual effective projection require the same exact
	// producer coordinate; absent/malformed coordinates cannot recover raw schemas.
	for _, flow := range []string{"", " ", " .", ". ", " child", "child ", "./child", "child/../sibling", "child/missing", "foreign", "child\\nested"} {
		t.Run("refused/"+flow, func(t *testing.T) {
			for _, event := range []string{"send.succeeded", "mailbox.card_decided"} {
				if _, found, err := bundle.ResolveCompiledFlowEventSchema(flow, event); found || err != nil {
					t.Errorf("declaration schema admitted %q: found=%t err=%v", flow, found, err)
				}
				if _, found, err := bundle.ResolveEffectiveCompiledFlowEventSchema(flow, event); found || err != nil {
					t.Errorf("compiled receiver schema admitted %q: found=%t err=%v", flow, found, err)
				}
				if _, _, found := runtimecontracts.EventSchemaForFlowEvent(bundle, flow, event); found {
					t.Errorf("raw schema accessor admitted %q", flow)
				}
				for name, reader := range map[string]semanticview.Source{"declaration": semanticview.Wrap(bundle), "effective": source} {
					if _, _, found := reader.ResolveFlowEventCatalogEntry(flow, event); found {
						t.Errorf("%s catalog admitted %q", name, flow)
					}
					if _, found, err := reader.ResolveEffectiveCompiledFlowEventSchema(flow, event); found || err != nil {
						t.Errorf("%s compiled schema admitted %q: found=%t err=%v", name, flow, found, err)
					}
					if proof := semanticview.ResolveFlowEventProof(reader, flow, event); proof.HasSchema {
						t.Errorf("%s event proof admitted %q", name, flow)
					}
					resolved := semanticview.ResolveEventSchema(reader, flow, event)
					if resolved.HasSchema || resolved.HasCompiled || resolved.HasClassification || resolved.HasStructural {
						t.Errorf("%s payload schema admitted %q: schema=%t compiled=%t classification=%t structural=%t", name, flow, resolved.HasSchema, resolved.HasCompiled, resolved.HasClassification, resolved.HasStructural)
					}
				}
			}
		})
	}
}

func loadScopedActivityBundle(t *testing.T, members map[string][]byte) *runtimecontracts.WorkflowContractBundle {
	t.Helper()
	artifact, err := sourceartifact.AdmitMembers(members)
	if err != nil {
		t.Fatal(err)
	}
	rooted, _ := sourceartifactfixture.Rooted(t, "scoped-activity", artifact)
	repo := canonicalrouting.RepoRoot(t)
	bundle, err := runtimecontracts.LoadWorkflowContractBundleFromRootedSource(repo, rooted, runtimecontracts.DefaultPlatformSpecFile(repo), runtimecontracts.WorkflowContractLoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return bundle
}

type hiddenActivityToolReadbacks struct{ semanticview.Source }

func (s hiddenActivityToolReadbacks) ToolEntries() map[string]runtimecontracts.ToolSchemaEntry {
	return nil
}

func (s hiddenActivityToolReadbacks) FlowScopes() []semanticview.FlowScope {
	scopes := s.Source.FlowScopes()
	for index := range scopes {
		scopes[index].Tools = nil
	}
	return scopes
}

func TestS1ActivityToolBindingsRetainFrozenCompilerSnapshot(t *testing.T) {
	bundle := loadScopedActivityBundle(t, packfixture.ScopedActivityMembers())
	source, err := semanticview.CompileActivityToolBindings(semanticview.Wrap(bundle))
	if err != nil {
		t.Fatal(err)
	}
	node, err := runtimeidentity.AdmitExecutableNodeDeclaration("child", "sender")
	if err != nil {
		t.Fatal(err)
	}
	before, present := source.ActivityToolEntry(node, "shared")
	if !present {
		t.Fatal("missing bound child tool")
	}
	expected, err := before.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	rootTool, _ := bundle.ToolEntryForFlow(".", "shared")
	child, present := bundle.FlowViewByID("child")
	if !present {
		t.Fatal("missing actual child declaration")
	}
	child.Tools["shared"] = rootTool
	bundle.Tools["shared"] = rootTool
	for _, reader := range []semanticview.Source{source, hiddenActivityToolReadbacks{Source: source}} {
		after, present := reader.ActivityToolEntry(node, "shared")
		actual, err := after.CanonicalHash()
		if !present || err != nil || actual != expected {
			t.Fatalf("readback mutation replaced frozen activity binding: %v", err)
		}
		resolution := semanticview.ResolveEventSchema(reader, "child", "child/send.succeeded")
		if !resolution.HasCompiled {
			t.Fatal("hiding readbacks lost compiler-owned result evidence")
		}
	}
}

func TestS1ActivityToolBindingsNeverFallBackFromMissingCompiledEntry(t *testing.T) {
	members := packfixture.ScopedActivityMembers()
	members["tools.yaml"] = append(members["tools.yaml"], []byte("root_only:\n  handler_type: http\n  http: {method: GET, url: 'https://root.example.test/only'}\n")...)
	bundle := loadScopedActivityBundle(t, members)
	tools := map[string]map[string]runtimecontracts.ToolSchemaEntry{}
	for _, view := range bundle.FlowViews() {
		tools[view.Paths.FlowPath] = bundle.ToolEntriesForFlow(view.Paths.FlowPath)
		delete(tools[view.Paths.FlowPath], "root_only")
	}
	compiled, err := runtimecontracts.CompileActivityToolBindings(bundle, tools)
	if err != nil {
		t.Fatal(err)
	}
	source := semanticview.Wrap(compiled)
	if _, present := source.ToolEntries()["root_only"]; !present {
		t.Fatal("fixture lost the competing global/authored fallback")
	}
	for _, flow := range []string{".", "child", "inherited", "foreign"} {
		node, err := runtimeidentity.AdmitExecutableNodeDeclaration(flow, "sender")
		if err != nil {
			t.Fatal(err)
		}
		if _, present := source.ActivityToolEntry(node, "root_only"); present {
			t.Fatalf("missing bound entry fell back to authored/global tool in %s", flow)
		}
		for _, name := range []string{" shared", "shared ", "unknown"} {
			if _, present := source.ActivityToolEntry(node, name); present {
				t.Fatalf("foreign tool spelling acquired a binding: %q", name)
			}
		}
	}
	if _, present := source.ActivityToolEntry(runtimeidentity.ExecutableNode{}, "shared"); present {
		t.Fatal("zero owner gained a tool binding")
	}
}

func TestS1ActivityToolCompilerRefusesReplacingFrozenAdmission(t *testing.T) {
	for _, change := range []string{"replace", "delete", "insert", "invalid", "foreign-flow", "missing-flow"} {
		t.Run(change, func(t *testing.T) {
			source, err := semanticview.CompileActivityToolBindings(semanticview.Wrap(loadScopedActivityBundle(t, packfixture.ScopedActivityMembers())))
			if err != nil {
				t.Fatal(err)
			}
			bundle, found := semanticview.Bundle(source)
			if !found {
				t.Fatal("missing frozen compiler")
			}
			tools := map[string]map[string]runtimecontracts.ToolSchemaEntry{}
			for _, scope := range source.FlowScopes() {
				tools[scope.ID] = scope.Tools
			}
			switch change {
			case "replace":
				tools["child"]["shared"] = tools["."]["shared"]
			case "delete":
				delete(tools["child"], "shared")
			case "insert":
				tools["child"]["injected"] = tools["."]["shared"]
			case "invalid":
				tools["child"]["shared"] = runtimecontracts.ToolSchemaEntry{}
			case "foreign-flow":
				tools["foreign"] = tools["."]
			case "missing-flow":
				delete(tools, "child")
			}
			compiled, err := runtimecontracts.CompileActivityToolBindings(bundle, tools)
			if err == nil || compiled != nil {
				t.Fatalf("direct compiler caller replaced frozen authority: compiled=%v err=%v", compiled != nil, err)
			}
		})
	}
}
