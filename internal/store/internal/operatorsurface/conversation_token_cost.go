package operatorsurface

import (
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/llm/selection"
)

// Anthropic's 2026-11-09 rate card, pp. 4-5: standard global USD per million
// ordinary input and output tokens. This version does not price cache terms.
// https://assets.claude.com/a04aca860a54b7323e33f449706e9b43680e1346.pdf
const conversationTokenRateVersion = "anthropic-standard-2026-11-09"

func projectConversationTokenCost(turn operatorread.OperatorPublicConversationTurn) *operatorread.OperatorTokenCostEstimate {
	tokens, evidence := turn.Tokens, turn.CompletionEvidence
	request := evidence.Request
	// Only the retained ordinary Anthropic Messages request class uses these
	// two count terms without a cache, batch or geography pricing selector.
	if turn.ExecutionMode != "live" || request.BackendProfile != selection.BackendAnthropic ||
		request.Provider != selection.ProviderAnthropic || request.Transport != selection.TransportAPI || request.Purpose != "" ||
		tokens == nil || tokens.Exactness != string(effects.CompletionUsageExact) || len(evidence.Models) != 1 || len(evidence.Problems) != 0 {
		return nil
	}
	model := evidence.Models[0]
	if model.Source != effects.CompletionModelResponse || model.Model != turn.ResolvedModel || model.Model != request.RequestedModel ||
		(model.InputTokens != nil && *model.InputTokens != tokens.Input) || (model.OutputTokens != nil && *model.OutputTokens != tokens.Output) ||
		(model.CacheReadInputTokens != nil && *model.CacheReadInputTokens != 0) ||
		(model.CacheCreationInputTokens != nil && *model.CacheCreationInputTokens != 0) {
		return nil
	}
	price, known := selection.PublishedTokenPrice(selection.Profile{
		ID: request.BackendProfile, Provider: request.Provider, Transport: request.Transport,
	}, model.Model)
	if !known {
		return nil
	}
	return &operatorread.OperatorTokenCostEstimate{
		USD:         price.USD(tokens.Input, tokens.Output),
		RateVersion: conversationTokenRateVersion,
	}
}
