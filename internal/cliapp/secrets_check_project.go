package cliapp

import (
	"context"
	"errors"
	"slices"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/runtime"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	storebackend "github.com/division-sh/swarm/internal/store/backendselection"
	storeselected "github.com/division-sh/swarm/internal/store/selected"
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
	addStanding := func(ctx context.Context, snapshot *storeselected.AdmissionSnapshot) error {
		var retained channelonboarding.RetainedActivationReader
		var registered []channelonboarding.Operation
		if snapshot != nil {
			var err error
			registered, err = snapshot.ListDeploymentChannelOnboardingOperations(ctx)
			if err != nil {
				return err
			}
			retained = snapshot
		}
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
		err = addStanding(ctx, nil)
	}
	return out, unchecked, err
}

func inspectSecretsCheckChannels(ctx context.Context, repo string, paths CLISourcePaths, cfg RuntimeConfigLoadResult, source semanticview.Source, observe func(context.Context, *storeselected.AdmissionSnapshot) error) (err error) {
	request, schema, err := prepareVerifySelectedStoreInspection(ctx, repo, paths, cfg, cliSwarmDirOptions{}, source)
	if err != nil {
		return err
	}
	bound := verifyLocalDeadline
	sqlite := request.Selection.Backend == storebackend.BackendSQLite
	if !sqlite {
		bound = verifyRemoteDeadline
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	selected, err := storeselected.OpenAdmissionInspection(ctx, request)
	var absent *storeselected.AbsentSQLiteStore
	if errors.As(err, &absent) {
		return observe(ctx, nil)
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, selected.Close()) }()
	_, err = selected.Inspect(ctx, schema, func(snapshot *storeselected.AdmissionSnapshot) error {
		fresh, err := snapshot.RequiresSchemaPreparation()
		if err != nil {
			return err
		}
		if sqlite && fresh {
			return observe(ctx, nil)
		}
		return observe(ctx, snapshot)
	})
	return err
}
