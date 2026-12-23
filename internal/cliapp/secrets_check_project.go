package cliapp

import (
	"context"
	"slices"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/runtime"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func loadSecretsCheckRequirements(ctx context.Context, repo, configPath string) (map[string][]runtimecredentials.Requirement, []runtime.UncheckedStandingAccount, error) {
	cfg, err := LoadRuntimeConfigWithOptions(RuntimeConfigLoadOptions{RepoRoot: repo, ExplicitPath: configPath})
	if err != nil {
		return nil, nil, err
	}
	paths, err := resolveCLISourcePathsFromConfig(repo, CLISourcePathOptions{}, cfg.cli)
	if err != nil {
		return nil, nil, err
	}
	present, err := describePackSourcePresent(paths.SourceRoot)
	if err != nil {
		return nil, nil, err
	}
	if !present {
		requirements, err := secretsProviderRequirements(cfg)
		return requirements, nil, err
	}
	module, bundle, paths, err := loadCLIWorkflowModuleWithRuntimeConfig(repo, CLISourcePathOptions{}, cfg)
	if err != nil {
		return nil, nil, err
	}
	source := module.SemanticSource()
	out := map[string][]runtimecredentials.Requirement{}
	if semanticview.SourceDeclaresAgents(source) {
		out, err = secretsProviderRequirements(cfg)
		if err != nil {
			return nil, nil, err
		}
	}
	static, err := BuildProviderCredentialStore()
	if err != nil {
		return nil, nil, err
	}
	managed, err := BuildManagedCredentialStore()
	if err != nil {
		return nil, nil, err
	}
	loaded, err := LoadBundlePackRuntime(ctx, cfg, bundle, static, managed)
	if err != nil {
		return nil, nil, err
	}
	plans, bindings := loaded.Channels.Plans, loaded.Channels.Bindings
	var unchecked []runtime.UncheckedStandingAccount
	addStanding := func(ctx context.Context, retained channelonboarding.RetainedActivationReader, registered []channelonboarding.Operation) error {
		requirements, notChecked, err := runtime.ReadStandingCredentialRequirements(ctx, source, plans, bindings, retained, registered)
		if err == nil {
			unchecked = notChecked
			for key, roles := range requirements {
				out[key] = mergeCredentialRequirements(out[key], roles)
			}
		}
		return err
	}
	if slices.ContainsFunc(plans, func(plan packs.SatisfactionPlan) bool { _, ok := plan.OnboardingProfile(); return ok }) {
		err = inspectSecretsCheckChannels(ctx, repo, paths, cfg, source, addStanding)
	} else {
		err = addStanding(ctx, nil, nil)
	}
	return out, unchecked, err
}
