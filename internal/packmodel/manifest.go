package packmodel

import (
	"fmt"
	"strings"

	semver "github.com/Masterminds/semver/v3"
	"github.com/division-sh/swarm/internal/platform"
	"github.com/division-sh/swarm/internal/yamlsource"
)

const (
	ManifestFileName      = "manifest.yaml"
	MaxManifestFieldBytes = 256
)

type DirectoryKind uint8

const (
	DirectoryFlow DirectoryKind = iota + 1
	DirectoryProvider
)

func (k DirectoryKind) String() string {
	switch k {
	case DirectoryFlow:
		return "flow"
	case DirectoryProvider:
		return "provider"
	default:
		return "invalid"
	}
}

// Manifest is shared metadata admitted against a file-derived directory kind.
type Manifest struct {
	Version         string `json:"version"`
	PlatformVersion string `json:"platform_version"`

	source yamlsource.Value
	kind   DirectoryKind
}

func (m Manifest) SourceValue() yamlsource.Value { return m.source }
func (m Manifest) Kind() DirectoryKind           { return m.kind }

func (m Manifest) ValidatePlatformVersion(version string) error {
	if err := platform.ValidateProductPlatformVersion(m.PlatformVersion, version); err != nil {
		field, lookupErr := m.source.Lookup("platform_version")
		if lookupErr != nil {
			return lookupErr
		}
		return manifestError(field.Value, err.Error())
	}
	return nil
}

// ValidateBodyHeader checks shared envelope ownership, not the role vocabulary.
func (m Manifest) ValidateBodyHeader(root yamlsource.Value) error {
	if m.kind != DirectoryProvider {
		return manifestError(root, "provider body requires its admitted provider manifest")
	}
	if err := root.ValidateExpansion(); err != nil {
		return err
	}
	entries, err := root.Mapping()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name == "provider" {
			return manifestError(entry.Value, "provider is not a body key; the directory is the provider name")
		}
	}
	return nil
}

func ParseManifestAt(body []byte, file string, kind DirectoryKind) (Manifest, error) {
	snapshot, err := yamlsource.Load(body)
	if err != nil {
		return Manifest{}, err
	}
	return ProjectManifest(snapshot.Document(file).Root(), kind)
}

func ProjectManifest(root yamlsource.Value, kind DirectoryKind) (Manifest, error) {
	if kind != DirectoryFlow && kind != DirectoryProvider {
		return Manifest{}, manifestError(root, "manifest requires an admitted directory kind")
	}
	if err := root.ValidateExpansion(); err != nil {
		return Manifest{}, err
	}
	fields, err := manifestFields(root)
	if err != nil {
		return Manifest{}, err
	}
	out := Manifest{source: root, kind: kind}
	if err := admitManifestHeader(root, fields, &out); err != nil {
		return Manifest{}, err
	}
	return out, nil
}

func manifestFields(root yamlsource.Value) (map[string]yamlsource.Value, error) {
	entries, err := root.Mapping()
	if err != nil {
		return nil, err
	}
	fields := make(map[string]yamlsource.Value, len(entries))
	for _, entry := range entries {
		if entry.KeyTag != "!!str" {
			return nil, manifestError(entry.Value, "manifest field name must be text")
		}
		if _, duplicate := fields[entry.Name]; duplicate {
			return nil, manifestError(entry.Value, "duplicate manifest field "+entry.Name)
		}
		switch entry.Name {
		case "version", "platform_version":
		case "capabilities":
			return nil, fmt.Errorf("%s at %s: capabilities is not a provider manifest key; remove it", entry.Value.SemanticPath(), entry.IntroductionLocation())
		default:
			return nil, retiredManifestField(entry.Name, entry.Value)
		}
		fields[entry.Name] = entry.Value
	}
	return fields, nil
}

func retiredManifestField(name string, value yamlsource.Value) error {
	switch name {
	case "name":
		return manifestError(value, "name is not a manifest key; the directory is the name")
	case "type":
		return manifestError(value, "type is not a manifest key; a directory is a provider or a flow by the files it holds")
	case "requires":
		entries, err := value.Mapping()
		if err == nil {
			for _, entry := range entries {
				if entry.Name == "secrets" || entry.Name == "managed_credentials" {
					return retiredManifestField("requires."+entry.Name, entry.Value)
				}
			}
		}
		return manifestError(value, "requires is not a manifest key; credentials are declared on the action, trigger or channel that uses them")
	case "requires.secrets", "requires.managed_credentials":
		return manifestError(value, name+" is not a manifest key; credentials are declared on the action, trigger or channel that uses them")
	case "receive_https_route", "receive_session_events":
		return manifestError(value, name+" is not a manifest capability; select transport: in the provider's trigger.yaml BODY; routes and session targets are derived")
	case "id", "implements", "manifest_hash", "provenance", "tests":
		return manifestError(value, name+" is not a manifest key; use version and platform_version")
	default:
		return manifestError(value, "unknown manifest field "+name+"; allowed: version and platform_version")
	}
}

func admitManifestHeader(root yamlsource.Value, fields map[string]yamlsource.Value, out *Manifest) error {
	for _, field := range []struct {
		name   string
		target *string
	}{{"version", &out.Version}, {"platform_version", &out.PlatformVersion}} {
		value, present := fields[field.name]
		if !present {
			missing, err := root.Lookup(field.name)
			if err != nil {
				return err
			}
			return manifestError(missing.Value, "required manifest field is missing")
		}
		scalar, err := value.Scalar()
		if err != nil || scalar.Tag != "!!str" || strings.TrimSpace(scalar.Value) == "" {
			return manifestError(value, "manifest field requires nonempty text")
		}
		if len(scalar.Value) > MaxManifestFieldBytes {
			return manifestError(value, fmt.Sprintf("manifest field exceeds %d UTF-8 bytes", MaxManifestFieldBytes))
		}
		*field.target = scalar.Value
	}
	if _, err := semver.StrictNewVersion(out.Version); err != nil {
		return manifestError(fields["version"], "manifest version requires strict SemVer: "+err.Error())
	}
	if err := platform.ValidateProductPlatformRange(out.PlatformVersion); err != nil {
		return manifestError(fields["platform_version"], err.Error())
	}
	return nil
}

func manifestError(value yamlsource.Value, message string) error {
	location := value.IntroductionLocation().String()
	if resolved := value.ResolvedLocation(); resolved != value.IntroductionLocation() {
		location += " (resolved at " + resolved.String() + ")"
	}
	return fmt.Errorf("%s at %s: %s", value.SemanticPath(), location, message)
}
