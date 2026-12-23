package config

import (
	"strings"
	"testing"
)

func TestBudgetModelPricesRequireTwoNumbers(t *testing.T) {
	for _, row := range []struct {
		name string
		pair string
		want string
	}{
		{"zero", "{input: 0, output: 1.25}", ""},
		{"missing", "{input: 0}", "output"},
		{"null", "{input: null, output: 1}", "input"},
		{"string", "{input: '0', output: 1}", "input"},
		{"negative", "{input: -1, output: 1}", "input"},
		{"nonfinite", "{input: 0, output: .inf}", "output"},
		{"cache rate", "{input: 0, output: 1, cached_input: 0}", "cached_input"},
		{"tiers", "{tiers: []}", "tiers"},
	} {
		t.Run(row.name, func(t *testing.T) {
			var cfg Config
			err := decodeConfigSourceTest("budget: {model_prices: {anthropic: {example: "+row.pair+"}}}", &cfg)
			if err == nil {
				err = cfg.ValidateExtensions()
			}
			if row.want != "" {
				if err == nil || !strings.Contains(err.Error(), row.want) {
					t.Fatalf("price error = %v, want %s", err, row.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			rate, known := cfg.Budget().ConfiguredModelPrice("anthropic", "example")
			if !known || rate.Input != 0 || rate.Output != 1.25 {
				t.Fatalf("price = %+v, known = %v", rate, known)
			}
			if _, known := cfg.Budget().ConfiguredModelPrice("anthropic", "another"); known {
				t.Fatal("an unconfigured model inherited the configured rate")
			}
		})
	}
}
