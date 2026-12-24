package cliapp

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/yamlsource"
)

// GenerateHiveIndex is the build tool's offline entry. Descriptions are the
// only publisher input; the directory and admitted declarations own the rest.
func GenerateHiveIndex(root string, descriptions io.Reader, out io.Writer) error {
	raw, err := io.ReadAll(descriptions)
	if err != nil {
		return fmt.Errorf("decode Hive descriptions: %w", err)
	}
	snapshot, err := yamlsource.Load(raw)
	var publisher map[string]map[string]map[string]string
	if err != nil || snapshot.Decode(&publisher) != nil || len(publisher) != 1 || publisher["entries"] == nil {
		return fmt.Errorf("Hive descriptions require one entries mapping")
	}
	for name, row := range publisher["entries"] {
		if _, ok := row["description"]; !ok || len(row) != 1 {
			return fmt.Errorf("Hive description %q must have only a description field", name)
		}
	}
	platformFile, err := EmbeddedPlatformSpecPath()
	if err != nil {
		return err
	}
	spec, err := contracts.LoadPlatformSpecDocument(platformFile)
	if err != nil {
		return err
	}
	base, err := packartifact.LoadEmbeddedPlatformPackInventory(spec.Platform.Version)
	if err != nil {
		return err
	}
	entries := []packartifact.HiveBrowseEntry{}
	seen := map[string]bool{}
	var refusals []error
	err = walkHiveEntryDirectories(root, func(dir, label, name string) error {
		if _, builtIn := base.Lookup(name); builtIn {
			refusals = append(refusals, fmt.Errorf("Hive entry %q is already a built-in provider", name))
			return nil
		}
		if _, starter := admittedArchetypes[name]; starter || seen[name] {
			refusals = append(refusals, fmt.Errorf("Hive entry %q is a built-in starter or already listed", name))
			return nil
		}
		seen[name] = true
		entry, err := generateHiveEntry(dir, label, name, publisher["entries"][name]["description"], spec, platformFile, base)
		var incompatible *packartifact.PackageCompatibilityError
		if errors.As(err, &incompatible) {
			refusals = append(refusals, incompatible.HiveIndexRefusal(label))
			return nil
		}
		if err != nil {
			refusals = append(refusals, fmt.Errorf("Hive entry %s: %w", label, err))
			return nil
		}
		entries = append(entries, entry)
		return nil
	})
	if err := errors.Join(append(refusals, err)...); err != nil {
		return err
	}
	for name := range publisher["entries"] {
		if !seen[name] {
			return fmt.Errorf("Hive description has no entry named %q", name)
		}
	}
	body, err := packartifact.MarshalHiveIndex(entries)
	if err != nil {
		return err
	}
	_, err = out.Write(body)
	return err
}

func walkHiveEntryDirectories(root string, visit func(dir, label, name string) error) error {
	categories, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, category := range categories {
		if !category.IsDir() || strings.HasPrefix(category.Name(), ".") {
			continue
		}
		if category.Name() == "built-in" {
			return fmt.Errorf("Hive cannot use the reserved built-in category folder")
		}
		folders, err := os.ReadDir(filepath.Join(root, category.Name()))
		if err != nil {
			return err
		}
		for _, folder := range folders {
			if !folder.IsDir() {
				continue
			}
			name := folder.Name()
			label := path.Join(category.Name(), name)
			dir := filepath.Join(root, filepath.FromSlash(label))
			if _, err := os.Lstat(filepath.Join(dir, packmodel.ManifestFileName)); os.IsNotExist(err) {
				continue
			} else if err != nil {
				return err
			}
			if err := visit(dir, label, name); err != nil {
				return err
			}
		}
	}
	return nil
}

func generateHiveEntry(dir, label, name, description string, spec contracts.PlatformSpecDocument, platformFile string, base *packartifact.PlatformPackInventory) (packartifact.HiveBrowseEntry, error) {
	pkg, err := packartifact.LoadLocalPackage(name, dir, spec.Platform.Version)
	if err != nil {
		return packartifact.HiveBrowseEntry{}, err
	}
	facts, _, err := packadmission.PackageDeclarations(pkg, spec)
	if err != nil {
		return packartifact.HiveBrowseEntry{}, err
	}
	if pkg.Manifest().Kind() == packmodel.DirectoryFlow {
		if err := fillHiveFlowEventFields(pkg, platformFile, base, facts.Events); err != nil {
			return packartifact.HiveBrowseEntry{}, err
		}
	}
	var files []string
	for _, member := range pkg.SourceArtifact().Entries() {
		files = append(files, member.Label())
	}
	entry := packartifact.HiveBrowseEntry{HiveEntry: packartifact.HiveEntry{
		Name: name, Type: pkg.Manifest().Kind().String(), Version: pkg.Manifest().Version, Path: label,
		Description: description, Files: files,
	}, PackageFacts: facts}
	return entry, entry.Validate()
}

func fillHiveFlowEventFields(pkg packartifact.Package, platformFile string, base *packartifact.PlatformPackInventory, events []packartifact.PackageEvent) error {
	root, err := pkg.SourceArtifact().RootedSource()
	if err != nil {
		return err
	}
	bundle, err := contracts.LoadWorkflowContractBundleFromRootedSource(root.Admission().RootDirectory(), root, platformFile,
		contracts.WorkflowContractLoadOptions{PlatformPackBase: base, AdmitPackInventory: packadmission.AdmitInventory})
	if err != nil {
		return err
	}
	for i, event := range events {
		if event.Provider != "" {
			continue
		}
		declaration, _, ok := bundle.ResolveFlowEventCatalogEntry(event.Flow, event.Name)
		if !ok {
			return fmt.Errorf("no admitted fields for event %q", event.Name)
		}
		events[i].Fields = packadmission.PackageEventFields(declaration)
	}
	return nil
}
