package runtime

import (
	"fmt"
	"slices"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeactors "github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/llm"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

func (rt *Runtime) SourcePrices() *runlifecycle.SourcePriceFact {
	return rt.sourcePrices
}

// CompileSourcePrices projects the resolved model set before a run or an
// instance exists. Compaction uses that same concrete model.
func CompileSourcePrices(cfg *config.Config, source semanticview.Source, root sourceartifact.RootAdmission, posture executionposture.Posture) (*runlifecycle.SourcePriceFact, error) {
	if source == nil {
		return nil, fmt.Errorf("source price compilation requires its semantic source")
	}
	budget := cfg.Budget()
	var caps []string
	if budget.SystemMonthlyCap > 0 {
		caps = append(caps, "budget.system_monthly_cap")
	}
	if budget.PerEntityMonthlyCap > 0 {
		caps = append(caps, "budget.per_entity_monthly_cap")
	}
	if budget.GlobalMonthlyCap > 0 {
		caps = append(caps, "budget.global_monthly_cap")
	}
	scopes := source.FlowScopes()
	gaps := make(map[string][]runlifecycle.MissingModelPrice, len(scopes))
	for _, scope := range scopes {
		gaps[flowidentity.ScopeKey(source, scope.ID)] = nil
	}
	if len(caps) == 0 || posture == executionposture.MockOnly {
		return runlifecycle.NewSourcePriceFact(root.Reference(), gaps)
	}
	profile, err := cfg.LLMBackendProfile()
	if err != nil {
		return nil, err
	}
	local, err := sourcePriceGaps(cfg, source, posture, profile, caps)
	if err != nil {
		return nil, err
	}
	if len(local) != 0 {
		if err := includeReachablePriceGaps(source, scopes, local, gaps); err != nil {
			return nil, err
		}
	}
	return runlifecycle.NewSourcePriceFact(root.Reference(), gaps)
}

func sourcePriceGaps(cfg *config.Config, source semanticview.Source, posture executionposture.Posture, profile llmselection.Profile, caps []string) (map[string][]runlifecycle.MissingModelPrice, error) {
	budget := cfg.Budget()
	local := make(map[string][]runlifecycle.MissingModelPrice)
	for _, declaration := range semanticview.AgentDeclarations(source) {
		actor, err := llm.ResolveAgentExecution(posture, profile, cfg.LLM.Models, runtimeactors.AgentConfig{
			Model: declaration.Entry.Model,
			Mock:  declaration.Entry.Mock,
		})
		if err != nil {
			return nil, fmt.Errorf("resolve run price model for %s: %w", declaration.Label(true), err)
		}
		if actor.Selection.Mode != posture.RootMode() {
			continue
		}
		model := actor.Actor.ResolvedModel
		if _, known := budget.ModelPriceFor(actor.Selection.Profile, model); known {
			continue
		}
		scope, found := semanticview.FlowScopeByID(source, declaration.OwnerFlowID)
		if !found {
			return nil, fmt.Errorf("resolve run price scope for %s: owning flow not found", declaration.Label(true))
		}
		// Template actors carry the instance entity. Static actors can run
		// entityless or take the completion entity from the inbound event.
		for _, cap := range caps {
			if scope.Mode == contracts.FlowModeTemplate && cap == "budget.global_monthly_cap" {
				continue
			}
			local[scope.ID] = append(local[scope.ID], runlifecycle.MissingModelPrice{
				Provider: actor.Selection.Profile.Provider, Model: model, Cap: cap, Flow: flowidentity.ScopeKey(source, scope.ID),
			})
		}
	}
	return local, nil
}

func includeReachablePriceGaps(source semanticview.Source, scopes []semanticview.FlowScope, local, gaps map[string][]runlifecycle.MissingModelPrice) error {
	edges := make(map[string][]string, len(scopes))
	for _, scope := range scopes {
		children, err := flowidentity.KeylessChildFlowIDs(source, scope.ID)
		if err != nil {
			return err
		}
		edges[scope.ID] = append(edges[scope.ID], children...)
	}
	for _, plan := range pinrouting.CompileConnectGraph(source).Plans() {
		from := plan.SourceEndpoint().FlowID()
		edges[from] = append(edges[from], plan.ReceiverEndpoint().FlowID())
	}
	for _, scope := range scopes {
		flow := flowidentity.ScopeKey(source, scope.ID)
		stack := []string{scope.ID}
		seen := map[string]bool{}
		for len(stack) > 0 {
			next := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if seen[next] {
				continue
			}
			seen[next] = true
			for _, gap := range local[next] {
				if !slices.Contains(gaps[flow], gap) {
					gaps[flow] = append(gaps[flow], gap)
				}
			}
			stack = append(stack, edges[next]...)
		}
	}
	return nil
}
