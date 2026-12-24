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
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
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
	facts, keyed, err := packadmission.PackageDeclarations(pkg, spec)
	if err != nil {
		return out, err
	}
	events, tools, secrets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	if pkg.Manifest().Kind() == packmodel.DirectoryProvider {
		out.Next = []string{"swarm describe pack " + pkg.Name() + " --consume"}
	}
	for _, event := range facts.Events {
		events[path.Join(flowRoot, event.Flow, event.Name)] = true
		if event.Provider == "" && event.Direction == "input" {
			if !keyed {
				out.Next = append(out.Next, fmt.Sprintf("connect: [{event: %s, from: ., to: %s}]", event.Name, pkg.Name()))
			} else {
				out.Next = append(out.Next, fmt.Sprintf("Connect %s to %s in the parent and choose its instance resolution (create, select, or select-or-create).", event.Name, pkg.Name()))
			}
		}
	}
	for _, tool := range facts.Tools {
		tools[path.Join(flowRoot, tool)] = true
	}
	for _, requirement := range facts.Secrets {
		secrets[packageRequirementCommand(requirement, flowRoot)] = true
	}
	out.Next = append(out.Next, packageServeGuidance)
	out.Events, out.Tools, out.Secrets = slices.Sorted(maps.Keys(events)), slices.Sorted(maps.Keys(tools)), slices.Sorted(maps.Keys(secrets))
	return out, nil
}

func packageRequirementCommand(requirement packartifact.PackageRequirement, flowRoot string) string {
	var command string
	switch requirement.Kind {
	case packartifact.PackageChannel:
		command = "swarm channel connect " + requirement.Name
	case packartifact.PackageSignIn:
		command = "swarm connections connect " + requirement.Name
	case packartifact.PackageSecret:
		command = "swarm secrets set -- '" + strings.ReplaceAll(requirement.Name, "'", "'\"'\"'") + "'"
	}
	scope := path.Join(flowRoot, requirement.Path)
	if scope == "." {
		return command
	}
	return command + " # for " + scope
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
