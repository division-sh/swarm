package bootverify

import (
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func TestUnconsumedEventMessageNamesTheOutputsList(t *testing.T) {
	for want, ref := range map[string]semanticview.FlowEventProof{
		"'a.done' emitted but nobody subscribes; let a node or an agent take it, or list it under `outputs` in `schema.yaml`":                                              {FlowID: ".", Canonical: "a.done"},
		"'child/a.done' emitted but nobody subscribes; let a node or an agent take it, or list it under `outputs` in `child/schema.yaml` and connect it in the flow above": {FlowID: "child", Canonical: "child/a.done"},
	} {
		if got := unconsumedEventMessage(ref); got != want {
			t.Errorf("message = %q, want %q", got, want)
		}
	}
}

func TestAgentMemoryAtTheTopSaysWhereItWorks(t *testing.T) {
	agent := runtimecontracts.AgentRegistryEntry{MemoryPlan: agentmemory.Plan{Enabled: true}}
	for owner, refused := range map[string]bool{"": true, ".": true, "desk": false} {
		findings := appendAgentMemoryFindings(nil, "root", semanticview.AgentMemoryProof{OwningFlowID: owner}, "helper", agent)
		if (len(findings) == 1) != refused {
			t.Fatalf("owner %q: findings = %#v", owner, findings)
		}
		if refused && !strings.Contains(findings[0].Message, "move the agent into a flow in its own folder and connect it, or remove `memory: true`") {
			t.Fatalf("message = %q", findings[0].Message)
		}
	}
}
