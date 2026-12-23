package config

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
)

type ExtensionsConfig struct {
	Budget   BudgetConfig   `yaml:"budget"`
	Sharding ShardingConfig `yaml:"sharding"`
}

type BudgetConfig struct {
	GlobalMonthlyCap    int                              `yaml:"global_monthly_cap"`
	PerEntityMonthlyCap int                              `yaml:"per_entity_monthly_cap"`
	SystemMonthlyCap    int                              `yaml:"system_monthly_cap"`
	HumanTasks          HumanTasksConfig                 `yaml:"human_tasks"`
	ModelPrices         map[string]map[string]ModelPrice `yaml:"model_prices"`
}

type ModelPrice struct {
	Input  *float64 `yaml:"input"`
	Output *float64 `yaml:"output"`
}

func (c BudgetConfig) ConfiguredModelPrice(provider, model string) (llmselection.TokenPrice, bool) {
	price := c.ModelPrices[provider][model]
	if !validModelRate(price.Input) || !validModelRate(price.Output) {
		return llmselection.TokenPrice{}, false
	}
	return llmselection.TokenPrice{Input: *price.Input, Output: *price.Output}, true
}

func (c BudgetConfig) ModelPriceFor(profile llmselection.Profile, model string) (llmselection.TokenPrice, bool) {
	if rate, known := c.ConfiguredModelPrice(profile.Provider, model); known {
		return rate, true
	}
	return llmselection.PublishedTokenPrice(profile, model)
}

func (c BudgetConfig) validateModelPrices() error {
	for _, provider := range slices.Sorted(maps.Keys(c.ModelPrices)) {
		models := c.ModelPrices[provider]
		if provider == "" || strings.TrimSpace(provider) != provider {
			return fmt.Errorf("budget.model_prices requires an exact provider key")
		}
		for _, model := range slices.Sorted(maps.Keys(models)) {
			if model == "" || strings.TrimSpace(model) != model {
				return fmt.Errorf("budget.model_prices.%s requires an exact model key", provider)
			}
			price := models[model]
			for _, field := range []struct {
				name string
				rate *float64
			}{{"input", price.Input}, {"output", price.Output}} {
				if !validModelRate(field.rate) {
					return fmt.Errorf("budget.model_prices.%s.%s.%s must be a finite nonnegative number", provider, model, field.name)
				}
			}
		}
	}
	return nil
}

func validModelRate(rate *float64) bool {
	return rate != nil && *rate >= 0 && !math.IsInf(*rate, 0)
}

type HumanTasksConfig struct {
	MaxTasksPerWeek   int      `yaml:"max_tasks_per_week"`
	BudgetReset       string   `yaml:"budget_reset"`
	AutoExpireHours   int      `yaml:"auto_expire_hours"`
	CategoriesEnabled []string `yaml:"categories_enabled"`
}

func (c *ExtensionsConfig) ApplyDefaults() {
	if c == nil {
		return
	}

	if c.Budget.HumanTasks.AutoExpireHours <= 0 {
		c.Budget.HumanTasks.AutoExpireHours = 168
	}
	if strings.TrimSpace(c.Budget.HumanTasks.BudgetReset) == "" {
		c.Budget.HumanTasks.BudgetReset = "monday"
	}

	c.Sharding.ApplyDefaults()
}
