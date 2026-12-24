package packadmission

import (
	"cmp"
	"maps"
	"path"
	"slices"

	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/division-sh/swarm/internal/providertriggers"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

// PackageDeclarations projects captured source without resolving deployment
// demand. Event fields on flow pins can be enriched from their compiled owner.
func PackageDeclarations(pkg packartifact.Package, spec contracts.PlatformSpecDocument) (facts packartifact.PackageFacts, keyed bool, err error) {
	facts = packartifact.PackageFacts{
		PlatformVersions: []string{pkg.Manifest().PlatformVersion}, Events: []packartifact.PackageEvent{},
		Tools: []string{}, Secrets: []packartifact.PackageRequirement{}, Providers: []packartifact.PackageProvider{},
	}
	source := pkg.SourceArtifact()
	for _, entry := range source.Entries() {
		if manifest, ok := source.Manifest(entry.Label()); ok && !slices.Contains(facts.PlatformVersions, manifest.PlatformVersion) {
			facts.PlatformVersions = append(facts.PlatformVersions, manifest.PlatformVersion)
		}
	}
	providers, err := pkg.Providers()
	if err != nil {
		return facts, false, err
	}
	for _, provider := range providers {
		definition, err := AdmitProviderDirectory(provider, spec)
		if err != nil {
			return facts, false, err
		}
		appendProviderFacts(&facts, definition)
	}
	if pkg.Manifest().Kind() == packmodel.DirectoryFlow {
		if err := appendFlowTools(&facts, source, source.Root()); err != nil {
			return facts, false, err
		}
		if doc, present := source.YAML("schema.yaml"); present {
			schema, err := contracts.AdmitFlowSchemaValue(doc.Root())
			if err != nil {
				return facts, false, err
			}
			keyed = !schema.Instance.Empty()
			for _, input := range schema.Pins.Inputs.EventPins {
				facts.Events = append(facts.Events, packartifact.PackageEvent{Name: input.Event, Flow: ".", Direction: "input"})
			}
			for _, output := range schema.Pins.Outputs.EventPins {
				facts.Events = append(facts.Events, packartifact.PackageEvent{Name: output.Event, Flow: ".", Direction: "output"})
			}
		}
	}
	slices.Sort(facts.Tools)
	facts.Tools = slices.Compact(facts.Tools)
	slices.SortFunc(facts.Secrets, func(a, b packartifact.PackageRequirement) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Path, b.Path), cmp.Compare(a.Name, b.Name))
	})
	facts.Secrets = slices.Compact(facts.Secrets)
	return facts, keyed, nil
}

func appendFlowTools(facts *packartifact.PackageFacts, source *sourceartifact.AdmittedSourceArtifact, flow *sourceartifact.FlowNode) error {
	entries, err := contracts.FlowToolDeclarations(source, flow)
	if err != nil {
		return err
	}
	for name, tool := range entries {
		facts.Tools = append(facts.Tools, path.Join(flow.Path(), name))
		appendToolRequirements(facts, tool, flow.Path(), nil)
	}
	for _, child := range flow.Children() {
		if err := appendFlowTools(facts, source, child); err != nil {
			return err
		}
	}
	return nil
}

func appendProviderFacts(facts *packartifact.PackageFacts, definition ProviderDefinition) {
	provider := definition.Provider()
	flow, directory := provider.DeclaringFlow(), provider.Directory()
	if directory != "." {
		facts.Providers = append(facts.Providers, packartifact.PackageProvider{Name: provider.Key(), Path: directory, Version: provider.Metadata().Version})
	}
	var channelKeys []string
	if channel, present := definition.ChannelPlan(); present {
		if onboarding, ok := channel.OnboardingProfile(); ok {
			channelKeys = []string{onboarding.ProviderCredential(), onboarding.SigningCredential()}
			addRequirement(facts, packartifact.PackageChannel, onboarding.Provider(), directory)
		}
	}
	if trigger, present := definition.TriggerCatalog(); present {
		if entry, ok := trigger.EntryByProvider(provider.Key()); ok {
			events := entry.Manifest.EventCatalogEntries()
			for _, name := range slices.Sorted(maps.Keys(events)) {
				facts.Events = append(facts.Events, packartifact.PackageEvent{Name: name, Flow: path.Clean(flow), Provider: directory,
					Direction: "output", Fields: PackageEventFields(events[name])})
			}
			for _, name := range providertriggers.DerivedRequires(entry.Manifest).Secrets {
				if !slices.Contains(channelKeys, name) {
					addRequirement(facts, packartifact.PackageSecret, name, directory)
				}
			}
		}
	}
	if connector, present := definition.ConnectorDescriptor(); present {
		for name, tool := range connector.Tools {
			facts.Tools = append(facts.Tools, path.Join(flow, name))
			appendToolRequirements(facts, tool, directory, channelKeys)
		}
	}
}

func appendToolRequirements(facts *packartifact.PackageFacts, tool contracts.ToolSchemaEntry, directory string, channelKeys []string) {
	for _, name := range tool.Credentials() {
		if !slices.Contains(channelKeys, name) {
			addRequirement(facts, packartifact.PackageSecret, name, directory)
		}
	}
	if managed, ok := tool.ManagedCredentialExecution(); ok {
		addRequirement(facts, packartifact.PackageSignIn, managed.Key(), directory)
	}
}

func addRequirement(facts *packartifact.PackageFacts, kind, name, directory string) {
	facts.Secrets = append(facts.Secrets, packartifact.PackageRequirement{Kind: kind, Name: name, Path: path.Clean(directory)})
}

func PackageEventFields(entry contracts.EventCatalogEntry) []packartifact.PackageEventField {
	fields := make([]packartifact.PackageEventField, 0, len(entry.Payload.Properties))
	for _, name := range slices.Sorted(maps.Keys(entry.Payload.Properties)) {
		fields = append(fields, packartifact.PackageEventField{Name: name, Type: entry.Payload.Properties[name].Type,
			Required: slices.Contains(entry.Payload.Required, name)})
	}
	return fields
}
