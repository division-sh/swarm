package packartifact

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/division-sh/swarm/internal/platform"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"gopkg.in/yaml.v3"
)

// PackageFacts are declarations from a package, not receiving-project demand.
type PackageFacts struct {
	PlatformVersions []string             `yaml:"platform_versions" json:"platform_versions"`
	Events           []PackageEvent       `yaml:"events" json:"events"`
	Tools            []string             `yaml:"tools" json:"tools"`
	Secrets          []PackageRequirement `yaml:"secrets" json:"secrets"`
	Providers        []PackageProvider    `yaml:"providers" json:"providers"`
}

type PackageEvent struct {
	Name      string              `yaml:"name" json:"name"`
	Flow      string              `yaml:"flow" json:"flow"`
	Provider  string              `yaml:"provider,omitempty" json:"provider,omitempty"`
	Direction string              `yaml:"direction" json:"direction"`
	Fields    []PackageEventField `yaml:"fields" json:"fields"`
}

type PackageEventField struct {
	Name     string `yaml:"name" json:"name"`
	Type     string `yaml:"type" json:"type"`
	Required bool   `yaml:"required" json:"required"`
}

const (
	PackageSecret  = "secret"
	PackageSignIn  = "sign_in"
	PackageChannel = "channel"
)

type PackageRequirement struct {
	Kind string `yaml:"kind" json:"kind"`
	Name string `yaml:"name" json:"name"`
	Path string `yaml:"path" json:"path"`
}

type PackageProvider struct {
	Name    string `yaml:"name" json:"name"`
	Path    string `yaml:"path" json:"path"`
	Version string `yaml:"version" json:"version"`
}

type HiveBrowseEntry struct {
	HiveEntry    `yaml:",inline"`
	PackageFacts `yaml:",inline"`
	Page         string `yaml:"-"`
}

func MarshalHiveIndex(entries []HiveBrowseEntry) ([]byte, error) {
	if len(entries) > sourceartifact.MaxMembers {
		return nil, fmt.Errorf("Hive index exceeds the entry limit")
	}
	body, err := yaml.Marshal(struct {
		Entries []HiveBrowseEntry `yaml:"entries"`
	}{entries})
	if err != nil {
		return nil, err
	}
	if len(body) > hiveIndexLimit {
		return nil, fmt.Errorf("Hive index exceeds the byte limit")
	}
	return body, nil
}

func (e HiveEntry) Category() string {
	category, _, _ := strings.Cut(e.Path, "/")
	return category
}

func (e HiveBrowseEntry) Validate() error {
	invalid := func() error { return fmt.Errorf("invalid generated metadata for Hive entry %q", e.Name) }
	if err := validateHiveMembers(e.HiveEntry); err != nil {
		return err
	}
	if !e.supported() || sourceartifact.ValidateFlowSegment(e.Name) != nil || len(e.Name) > 24 ||
		!hiveDisplayValue(e.Description) || utf8.RuneCountInString(e.Description) > 40 || !hiveDisplayValue(e.Version) ||
		len(e.PlatformVersions) == 0 || e.Events == nil || e.Tools == nil || e.Secrets == nil || e.Providers == nil {
		return invalid()
	}
	for _, constraint := range e.PlatformVersions {
		if !hiveDisplayValue(constraint) || platform.ValidateProductPlatformRange(constraint) != nil {
			return invalid()
		}
	}
	if !validHiveEvents(e.Events) {
		return invalid()
	}
	for _, tool := range e.Tools {
		if !hiveDisplayValue(tool) {
			return invalid()
		}
	}
	for _, requirement := range e.Secrets {
		if !hiveDisplayValue(requirement.Name) || !packagePath(requirement.Path) ||
			(requirement.Kind != PackageSecret && requirement.Kind != PackageSignIn && requirement.Kind != PackageChannel) {
			return invalid()
		}
	}
	for _, provider := range e.Providers {
		if sourceartifact.ValidateFlowSegment(provider.Name) != nil || !packagePath(provider.Path) || !hiveDisplayValue(provider.Version) {
			return invalid()
		}
	}
	return nil
}

func validHiveEvents(events []PackageEvent) bool {
	for _, event := range events {
		if !hiveDisplayValue(event.Name) || !packagePath(event.Flow) ||
			(event.Provider != "" && !packagePath(event.Provider)) ||
			(event.Direction != "input" && event.Direction != "output") || event.Fields == nil {
			return false
		}
		for _, field := range event.Fields {
			if !hiveDisplayValue(field.Name) || !hiveDisplayValue(field.Type) {
				return false
			}
		}
	}
	return true
}

func packagePath(value string) bool {
	return value == "." || sourceartifact.ValidateLabel(value) == nil
}

func hiveDisplayValue(value string) bool {
	return value != "" && strings.TrimSpace(value) == value && !strings.ContainsFunc(value, unicode.IsControl)
}
