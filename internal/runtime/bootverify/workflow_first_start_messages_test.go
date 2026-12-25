package bootverify

import (
	"testing"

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
