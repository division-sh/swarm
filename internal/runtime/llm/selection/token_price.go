package selection

// PublishedAnthropicTokenRateVersion identifies the standard global Anthropic API prices below.
const PublishedAnthropicTokenRateVersion = "anthropic-standard-2026-12-24"

// TokenPrice is USD per million input and output tokens. Zero is a valid rate.
type TokenPrice struct {
	Input  float64
	Output float64

	inputLimit int64
	aboveLimit *TokenPrice
}

func (p TokenPrice) USD(input, output int64) float64 {
	if p.aboveLimit != nil && input > p.inputLimit {
		p = *p.aboveLimit
	}
	return (float64(input)*p.Input + float64(output)*p.Output) / 1_000_000
}

// PublishedTokenPrice contains admitted standard global Anthropic API prices,
// checked 2026-12-24: https://platform.claude.com/docs/en/about-claude/pricing
func PublishedTokenPrice(profile Profile, requestedModel string) (TokenPrice, bool) {
	if profile.ID != BackendAnthropic || profile.Provider != ProviderAnthropic || profile.Transport != TransportAPI {
		return TokenPrice{}, false
	}
	switch requestedModel {
	case "claude-haiku-4-5-20251001":
		return TokenPrice{Input: 1, Output: 5}, true
	case "claude-sonnet-4-6":
		return TokenPrice{Input: 3, Output: 15}, true
	case "claude-haiku-5-5":
		return TokenPrice{Input: 0.10, Output: 0.50, inputLimit: 100_000, aboveLimit: &TokenPrice{Input: 0.50, Output: 2.50}}, true
	case "claude-sonnet-5-6":
		return TokenPrice{Input: 2, Output: 10}, true
	case "claude-opus-5-6":
		return TokenPrice{Input: 4, Output: 20}, true
	default:
		return TokenPrice{}, false
	}
}
