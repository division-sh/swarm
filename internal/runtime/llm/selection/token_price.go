package selection

// TokenPrice is USD per million input and output tokens. Zero is a valid rate.
type TokenPrice struct {
	Input  float64
	Output float64
}

func (p TokenPrice) USD(input, output int64) float64 {
	return (float64(input)*p.Input + float64(output)*p.Output) / 1_000_000
}

// PublishedTokenPrice contains the two admitted ordinary Anthropic API prices.
// The November 9, 2026 standard global rate card does not price cache terms here.
func PublishedTokenPrice(profile Profile, requestedModel string) (TokenPrice, bool) {
	if profile.ID != BackendAnthropic || profile.Provider != ProviderAnthropic || profile.Transport != TransportAPI {
		return TokenPrice{}, false
	}
	switch requestedModel {
	case "claude-haiku-4-5-20251001":
		return TokenPrice{Input: 1, Output: 5}, true
	case "claude-sonnet-4-6":
		return TokenPrice{Input: 3, Output: 15}, true
	default:
		return TokenPrice{}, false
	}
}
