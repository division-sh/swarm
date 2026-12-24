package cliapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

const packageServeGuidance = "swarm serve names whatever is still missing when it starts."

func packagePlatformSpec() (runtimecontracts.PlatformSpecDocument, error) {
	specPath, err := EmbeddedPlatformSpecPath()
	if err != nil {
		return runtimecontracts.PlatformSpecDocument{}, err
	}
	return loadChannelPlatformSpecDocument(specPath)
}

func runPackageImport(ctx context.Context, opts packCommandOptions, name string) (packImportReadback, error) {
	var out packImportReadback
	if err := opts.output.validate(); err != nil {
		return out, err
	}
	if _, starter := admittedArchetypes[name]; starter {
		return out, fmt.Errorf("%s is a starter; use swarm new %s", name, name)
	}
	root, err := ResolveSourceRoot(opts.repoRoot, opts.sourceRoot)
	if err != nil {
		return out, err
	}
	if err := packartifact.CheckImportFlow(root); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return out, fmt.Errorf("this folder has no manifest.yaml. Create it with:\nversion: 0.1.0\nplatform_version: '*'\nOr select an existing flow with --flow <path>")
		}
		return out, err
	}
	spec, err := packagePlatformSpec()
	if err != nil {
		return out, err
	}
	embedded, err := packartifact.LoadEmbeddedPlatformPackInventory(spec.Platform.Version)
	if err != nil {
		return out, err
	}
	pkg, found, err := embedded.EmbeddedPackage(name)
	if err != nil {
		return out, err
	}
	if !found {
		pkg, err = acquireHivePackage(ctx, name, spec.Platform.Version)
		if err != nil {
			return out, err
		}
	}
	flowRoot := "."
	if pkg.Manifest().Kind() == packmodel.DirectoryFlow {
		flowRoot = pkg.Name()
	}
	out, err = describePackageImport(pkg, spec, flowRoot)
	if err != nil {
		return out, err
	}
	out.Changed, err = packartifact.ImportPackage(ctx, root, pkg)
	return out, err
}

func acquireHivePackage(ctx context.Context, name, version string) (packartifact.Package, error) {
	if strings.Contains(name, "@") {
		return packartifact.Package{}, fmt.Errorf("version pins are not supported yet; the bare name imports the newest")
	}
	pkg, err := packartifact.FetchHivePackage(ctx, name, version)
	var compatibility *packartifact.PackageCompatibilityError
	var missing *packartifact.HiveNameError
	switch {
	case errors.As(err, &compatibility):
		return packartifact.Package{}, fmt.Errorf("Hive entry %s %s needs Swarm platform %s, but this binary provides %s. Nothing was changed. Install a compatible Swarm release and try again.",
			compatibility.Name, compatibility.Version, compatibility.Range, compatibility.Platform)
	case errors.As(err, &missing):
		best := ""
		distance := int(^uint(0) >> 1)
		for _, candidate := range missing.Names {
			score := editDistance(name, candidate)
			if score < distance || score == distance && candidate < best {
				best, distance = candidate, score
			}
		}
		if best != "" {
			return packartifact.Package{}, fmt.Errorf("no Hive entry named %q. Did you mean %q? Browse %s", name, best, packartifact.HiveAddress)
		}
		return packartifact.Package{}, fmt.Errorf("no Hive entry named %q. Browse %s", name, packartifact.HiveAddress)
	}
	return pkg, err
}

func describePackageImport(pkg packartifact.Package, spec runtimecontracts.PlatformSpecDocument, flowRoot string) (packImportReadback, error) {
	out := packImportReadback{ID: pkg.Name(), Version: pkg.Manifest().Version, Directory: "./" + pkg.Name(), Source: "local"}
	events, tools, secrets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	providers, err := pkg.Providers()
	if err != nil {
		return out, err
	}
	for _, provider := range providers {
		def, err := packadmission.AdmitProviderDirectory(provider, spec)
		if err != nil {
			return out, err
		}
		readPackageProvider(def, flowRoot, events, tools, secrets)
	}
	if pkg.Manifest().Kind() == packmodel.DirectoryProvider {
		out.Next = []string{"swarm describe pack " + pkg.Name() + " --consume"}
	} else if err := readPackageFlow(pkg, flowRoot, &out, events, tools, secrets); err != nil {
		return out, err
	}
	out.Next = append(out.Next, packageServeGuidance)
	out.Events, out.Tools, out.Secrets = slices.Sorted(maps.Keys(events)), slices.Sorted(maps.Keys(tools)), slices.Sorted(maps.Keys(secrets))
	return out, nil
}

func readPackageFlow(pkg packartifact.Package, flowRoot string, out *packImportReadback, events, tools, secrets map[string]bool) error {
	source := pkg.SourceArtifact()
	if err := readPackageFlowTools(source, source.Root(), flowRoot, tools, secrets); err != nil {
		return err
	}
	if doc, present := source.YAML("schema.yaml"); present {
		schema, err := runtimecontracts.AdmitFlowSchemaValue(doc.Root())
		if err != nil {
			return err
		}
		for _, input := range schema.Pins.Inputs.EventPins {
			events[path.Join(flowRoot, input.Event)] = true
			if schema.Instance.Empty() {
				out.Next = append(out.Next, fmt.Sprintf("connect: [{event: %s, from: ., to: %s}]", input.Event, pkg.Name()))
			} else {
				out.Next = append(out.Next, fmt.Sprintf("Connect %s to %s in the parent and choose its instance resolution (create, select, or select-or-create).", input.Event, pkg.Name()))
			}
		}
		for _, output := range schema.Pins.Outputs.EventPins {
			events[path.Join(flowRoot, output.Event)] = true
		}
	}
	return nil
}

func readPackageFlowTools(source *sourceartifact.AdmittedSourceArtifact, flow *sourceartifact.FlowNode, flowRoot string, tools, secrets map[string]bool) error {
	entries, err := runtimecontracts.FlowToolDeclarations(source, flow)
	if err != nil {
		return err
	}
	scope := path.Join(flowRoot, flow.Path())
	for name, tool := range entries {
		tools[path.Join(scope, name)] = true
		for _, key := range tool.Credentials() {
			secrets[packageScopedCommand(packageStaticSecret(key), scope)] = true
		}
		addPackageManagedCredential(tool, scope, secrets)
	}
	for _, child := range flow.Children() {
		if err := readPackageFlowTools(source, child, flowRoot, tools, secrets); err != nil {
			return err
		}
	}
	return nil
}

func packageScopedCommand(command, scope string) string {
	if scope == "." {
		return command
	}
	return command + " # for " + scope
}

func packageStaticSecret(key string) string {
	return "swarm secrets set -- '" + strings.ReplaceAll(key, "'", "'\"'\"'") + "'"
}

func addPackageManagedCredential(tool runtimecontracts.ToolSchemaEntry, scope string, secrets map[string]bool) {
	if managed, ok := tool.ManagedCredentialExecution(); ok {
		secrets[packageScopedCommand("swarm connections connect "+managed.Key(), scope)] = true
	}
}

func readPackageProvider(def packadmission.ProviderDefinition, flowRoot string, events, tools, secrets map[string]bool) {
	provider := def.Provider()
	flow := path.Join(flowRoot, provider.DeclaringFlow())
	directory := path.Join(flowRoot, provider.Directory())
	var channelKeys []string
	if channel, present := def.ChannelPlan(); present {
		if onboarding, ok := channel.OnboardingProfile(); ok {
			channelKeys = []string{onboarding.ProviderCredential(), onboarding.SigningCredential()}
			secrets[packageScopedCommand("swarm channel connect "+onboarding.Provider(), directory)] = true
		}
	}
	static := func(key string) {
		if !slices.Contains(channelKeys, key) {
			secrets[packageScopedCommand(packageStaticSecret(key), directory)] = true
		}
	}
	if trigger, present := def.TriggerCatalog(); present {
		if entry, ok := trigger.EntryByProvider(def.Provider().Key()); ok {
			for event := range entry.Manifest.EventCatalogEntries() {
				events[path.Join(flow, event)] = true
			}
			for _, key := range providertriggers.DerivedRequires(entry.Manifest).Secrets {
				static(key)
			}
		}
	}
	if connector, present := def.ConnectorDescriptor(); present {
		for name, tool := range connector.Tools {
			tools[path.Join(flow, name)] = true
			for _, key := range tool.Credentials() {
				static(key)
			}
			addPackageManagedCredential(tool, directory, secrets)
		}
	}
}

func writePackageImport(out io.Writer, result packImportReadback) {
	if !result.Changed {
		fmt.Fprintf(out, "%s %s already present at %s (unchanged)\n", result.ID, result.Version, result.Directory)
		return
	}
	fmt.Fprintf(out, "Imported %s %s into %s\n", result.ID, result.Version, result.Directory)
	writePackageSurface(out, result)
	for _, command := range result.Secrets {
		fmt.Fprintf(out, "Credential: %s\n", command)
	}
	for _, next := range result.Next {
		if next == packageServeGuidance {
			fmt.Fprintln(out, next)
		} else {
			fmt.Fprintf(out, "Next: %s\n", next)
		}
	}
}

func writePackageSurface(out io.Writer, result packImportReadback) {
	if len(result.Events) != 0 {
		fmt.Fprintf(out, "Events: %s\n", strings.Join(result.Events, ", "))
	}
	if len(result.Tools) != 0 {
		fmt.Fprintf(out, "Tools: %s\n", strings.Join(result.Tools, ", "))
	}
}
