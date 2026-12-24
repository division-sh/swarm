package cliapp

import (
	"fmt"
	"io"
	"path"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/runtime/contracts"
)

type hiveEntryPage struct {
	hiveListRow
	Inputs    []packartifact.PackageEvent    `json:"inputs,omitempty"`
	Outputs   []packartifact.PackageEvent    `json:"outputs,omitempty"`
	Tools     []string                       `json:"tools,omitempty"`
	Providers []packartifact.PackageProvider `json:"providers,omitempty"`
	Setup     []string                       `json:"setup,omitempty"`
	Commands  []string                       `json:"commands"`
	GitHub    string                         `json:"github,omitempty"`
	BroughtBy []string                       `json:"brought_by,omitempty"`
}

func makeHiveEntryPage(row hiveListRow, catalog []hiveListRow) (*hiveEntryPage, error) {
	page := &hiveEntryPage{hiveListRow: row, Tools: row.facts.Tools, Providers: row.facts.Providers, GitHub: row.page}
	if row.starter == nil {
		page.Commands = append(page.Commands, "swarm import "+row.Name)
	}
	if row.Type == "flow" {
		page.Commands = append(page.Commands, "swarm new "+row.Name)
	} else {
		for _, candidate := range catalog {
			if slices.ContainsFunc(candidate.facts.Providers, func(p packartifact.PackageProvider) bool { return p.Name == row.Name }) {
				page.BroughtBy = append(page.BroughtBy, candidate.Name)
			}
		}
	}
	for _, requirement := range row.facts.Secrets {
		page.Setup = append(page.Setup, packageRequirementCommand(requirement, "."))
	}
	return page, page.projectEvents()
}

func (page *hiveEntryPage) projectEvents() error {
	var authored map[string]contracts.EventCatalogEntry
	if page.starter != nil {
		var err error
		authored, err = contracts.RootFlowEventDeclarations(page.starter.SourceArtifact())
		if err != nil {
			return err
		}
	}
	for _, event := range page.facts.Events {
		if page.Type == "flow" && event.Provider != "" {
			continue // Brought providers are not themselves the flow's output pins.
		}
		if page.starter != nil {
			if declaration, ok := authored[event.Name]; ok {
				event.Fields = packadmission.PackageEventFields(declaration)
			} else if i := slices.IndexFunc(page.facts.Events, func(candidate packartifact.PackageEvent) bool {
				return candidate.Provider != "" && candidate.Name == event.Name && candidate.Flow == event.Flow
			}); i >= 0 {
				event.Fields = page.facts.Events[i].Fields
			} else {
				return fmt.Errorf("no admitted fields for built-in event %q", event.Name)
			}
		}
		if event.Direction == "input" {
			page.Inputs = append(page.Inputs, event)
		} else {
			page.Outputs = append(page.Outputs, event)
		}
	}
	return nil
}

func (page *hiveEntryPage) writeText(out io.Writer) {
	fmt.Fprintf(out, "%s  %s  %s  %s\n", page.Name, page.Type, page.Version, page.Category)
	fmt.Fprintln(out, page.Description)
	if len(page.Needs) != 0 {
		fmt.Fprintf(out, "(needs Swarm platform %s)\n", strings.Join(page.Needs, ", "))
	}
	writeHiveEvents(out, "Takes", page.Inputs)
	writeHiveEvents(out, "Sends", page.Outputs)
	writeHivePageLines(out, "Tools", page.Tools)
	for _, provider := range page.Providers {
		fmt.Fprintf(out, "Brings: %s %s at %s\n", provider.Name, provider.Version, provider.Path)
	}
	broughtBy := "Brought by"
	if page.Category == hiveBuiltInCategory {
		broughtBy += " (built-in only)"
	}
	writeHivePageLines(out, broughtBy, page.BroughtBy)
	writeHivePageLines(out, "Setup", page.Setup)
	writeHivePageLines(out, "Copy", page.Commands)
	if page.GitHub != "" {
		fmt.Fprintln(out, "GitHub:", page.GitHub)
	}
}

func writeHiveEvents(out io.Writer, label string, events []packartifact.PackageEvent) {
	for _, event := range events {
		fmt.Fprintf(out, "%s: %s\n", label, path.Join(event.Flow, event.Name))
		for _, field := range event.Fields {
			suffix := ""
			if field.Required {
				suffix = " (required)"
			}
			fmt.Fprintf(out, "  %s: %s%s\n", field.Name, field.Type, suffix)
		}
	}
}

func writeHivePageLines(out io.Writer, label string, values []string) {
	for _, value := range values {
		fmt.Fprintf(out, "%s: %s\n", label, value)
	}
}
