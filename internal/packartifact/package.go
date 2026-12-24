package packartifact

import (
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type Package struct {
	name   string
	source *sourceartifact.AdmittedSourceArtifact
}

func (p Package) Name() string { return p.name }

func (p Package) SourceArtifact() *sourceartifact.AdmittedSourceArtifact { return p.source }

func (p Package) Manifest() packmodel.Manifest {
	manifest, _ := p.source.RootManifest()
	return manifest
}

func (p Package) Providers() ([]AdmittedProvider, error) {
	var providers []AdmittedProvider
	for _, directory := range p.source.ProviderDirectories() {
		var provider AdmittedProvider
		var err error
		if directory.Path() == "." {
			provider, err = providerFromArtifact(p.source, ".", p.name)
		} else {
			provider, err = ProviderFromArtifact(p.source, directory.Path())
		}
		if err != nil {
			return nil, err
		}
		providers = append(providers, provider)
	}
	return providers, nil
}

func AdmitPackage(name string, members map[string][]byte, version string) (Package, error) {
	source, err := sourceartifact.AdmitMembers(members)
	if err != nil {
		return Package{}, err
	}
	return packageFromArtifact(name, source, version)
}

func LoadLocalPackage(name, directory, version string) (Package, error) {
	source, err := sourceartifact.AdmitDirectory(directory)
	if err != nil {
		return Package{}, err
	}
	return packageFromArtifact(name, source, version)
}

func (i *PlatformPackInventory) EmbeddedPackage(name string) (Package, bool, error) {
	if i == nil || i.SelectionMode() != SelectionEmbedded {
		return Package{}, false, fmt.Errorf("embedded provider inventory is required")
	}
	entry, found := i.Lookup(name)
	if !found {
		return Package{}, false, nil
	}
	pkg, err := packageFromArtifact(name, entry.provider.source, i.runningPlatformVersion)
	return pkg, true, err
}

func packageFromArtifact(name string, source *sourceartifact.AdmittedSourceArtifact, version string) (Package, error) {
	if err := sourceartifact.ValidateFlowSegment(name); err != nil {
		return Package{}, err
	}
	root, ok := source.RootManifest()
	if !ok {
		return Package{}, fmt.Errorf("package %q requires a manifest", name)
	}
	var incompatible *PackageCompatibilityError
	for _, entry := range source.Entries() {
		if manifest, ok := source.Manifest(entry.Label()); ok {
			if err := manifest.ValidatePlatformVersion(version); err != nil {
				failure := PackageCompatibilityError{
					Name: name, Version: root.Version, Range: manifest.PlatformVersion, Platform: version, member: entry.Label(), cause: err,
				}
				if incompatible == nil {
					incompatible = &failure
				} else {
					incompatible.later = append(incompatible.later, failure)
				}
			}
		}
	}
	if incompatible != nil {
		return Package{}, incompatible
	}
	return Package{name: name, source: source}, nil
}

type PackageCompatibilityError struct {
	Name, Version, Range, Platform string
	member                         string
	cause                          error
	later                          []PackageCompatibilityError
}

func (e *PackageCompatibilityError) Error() string {
	return fmt.Sprintf("package %q manifest %s is incompatible: %v", e.Name, e.member, e.cause)
}

func (e *PackageCompatibilityError) Unwrap() error { return e.cause }

func (p Package) members() map[string][]byte {
	out := make(map[string][]byte)
	for _, entry := range p.source.Entries() {
		out[entry.Label()] = entry.Bytes()
	}
	return out
}

func (p Package) requireImportable() error {
	if p.source == nil {
		return fmt.Errorf("an admitted package is required")
	}
	for _, entry := range p.source.Entries() {
		if strings.HasPrefix(entry.Label(), "packs/") {
			return fmt.Errorf("package %q contains selected-root-only packs/ resources; create a project with swarm new %s instead", p.name, p.name)
		}
	}
	return nil
}
