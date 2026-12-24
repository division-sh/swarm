package cliapp

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/packadmission"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/platform"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/spf13/cobra"
)

const hiveBuiltInCategory = "built-in"

var hiveBuiltInProviderDescriptions = map[string]string{
	"github":          "Receive GitHub events and use its tools",
	"intercom":        "Receive Intercom webhook events",
	"microsoft_graph": "Send mail through Microsoft Graph",
	"notion":          "Work with pages in Notion",
	"shopify":         "Receive Shopify webhook events",
	"slack":           "Receive Slack events and use its tools",
	"stripe":          "Receive Stripe payment events",
	"telegram":        "Connect a Telegram bot",
	"twilio":          "Receive Twilio webhook events",
	"typeform":        "Receive Typeform responses",
	"whatsapp":        "Connect a WhatsApp account",
}

type hiveListRow struct {
	Name        string   `json:"name"`
	Type        string   `json:"type"`
	Version     string   `json:"version"`
	Category    string   `json:"category"`
	Description string   `json:"description"`
	Needs       []string `json:"needs_platform,omitempty"`
	facts       packartifact.PackageFacts
	page        string
	starter     *packartifact.Package
}

type hiveList struct {
	Complete bool          `json:"complete"`
	Entries  []hiveListRow `json:"entries"`
	Warning  string        `json:"warning,omitempty"`
	Message  string        `json:"message,omitempty"`
	entry    *hiveEntryPage
}

func newHiveCommand() *cobra.Command {
	var output cliOutputOptions
	var category string
	cmd := &cobra.Command{
		Use:   "hive [query...]",
		Short: "Browse or search flows and providers.",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runHiveList(cmd, output, category, strings.TrimSpace(strings.Join(args, " ")))
		},
	}
	cmd.Flags().StringVar(&category, "category", "", "Show only entries in this category")
	bindCLIOutputFlags(cmd, &output)
	return cmd
}

func runHiveList(cmd *cobra.Command, opts cliOutputOptions, category, query string) error {
	out, errOut := cmd.OutOrStdout(), cmd.ErrOrStderr()
	if err := opts.validate(); err != nil {
		return returnCLIValidationError(errOut, err)
	}
	list, err := readHiveList(cmd.Context(), category, query)
	if err != nil {
		return returnCLIValidationError(errOut, err)
	}
	var result any = list
	write := list.writeText
	if list.entry != nil {
		result, write = list.entry, list.entry.writeText
	}
	if err := renderCLIOutput(out, errOut, opts, result, write, list.names); err != nil || list.Complete {
		return err
	}
	if opts.asJSON || opts.quiet {
		fmt.Fprintln(errOut, list.Warning)
	}
	return commandExitError{code: CLIExitValidation}
}

func readHiveList(ctx context.Context, category, query string) (hiveList, error) {
	spec, err := packagePlatformSpec()
	if err != nil {
		return hiveList{}, err
	}
	version := spec.Platform.Version
	entries, err := builtInHiveRows(spec, query != "")
	if err != nil {
		return hiveList{}, err
	}
	list := hiveList{Complete: true, Entries: entries}
	var cause string
	if category != hiveBuiltInCategory && !(category == "" && list.exact(query) >= 0) {
		catalog, err := packartifact.ReadHiveCatalog(ctx)
		var unavailable *packartifact.HiveFetchError
		if errors.As(err, &unavailable) {
			list.Complete = false
			cause = unavailable.Cause()
			list.Warning = fmt.Sprintf("The Hive could not be reached (%s). Only built-in entries are shown.", cause)
		} else if err != nil {
			return hiveList{}, err
		} else if err := list.addPublished(catalog, version); err != nil {
			return hiveList{}, err
		}
	}
	slices.SortFunc(list.Entries, func(a, b hiveListRow) int {
		return cmp.Or(cmp.Compare(a.Category, b.Category), cmp.Compare(a.Name, b.Name))
	})
	all := list.Entries
	if list.Complete && category != "" {
		list, err = list.inCategory(category)
		if err != nil {
			return hiveList{}, err
		}
	} else if !list.Complete && category != "" && query != "" {
		list.Entries = list.Entries[:0] // None of the fallback built-ins are in that remote category.
	}
	if i := list.exact(query); i >= 0 {
		list.entry, err = makeHiveEntryPage(list.Entries[i], all)
		list.Entries = list.Entries[i : i+1]
		return list, err
	}
	list.search(query, cause)
	return list, nil
}

func (list *hiveList) addPublished(catalog packartifact.HiveCatalog, version string) error {
	entries, err := catalog.BrowseEntries()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if _, provider := hiveBuiltInProviderDescriptions[entry.Name]; provider || admittedArchetypes[entry.Name].Files != nil {
			return fmt.Errorf("Hive entry %q is already built in", entry.Name)
		}
		row := hiveListRow{Name: entry.Name, Type: entry.Type, Version: entry.Version, Category: entry.Category(), Description: entry.Description, facts: entry.PackageFacts, page: entry.Page}
		for _, required := range entry.PlatformVersions {
			if platform.ValidateProductPlatformVersion(required, version) != nil && !slices.Contains(row.Needs, required) {
				row.Needs = append(row.Needs, required)
			}
		}
		list.Entries = append(list.Entries, row)
	}
	return nil
}

func (list hiveList) inCategory(category string) (hiveList, error) {
	var categories []string
	var matches []hiveListRow
	for _, row := range list.Entries {
		if row.Category == category {
			matches = append(matches, row)
		}
		categories = append(categories, row.Category)
	}
	if len(matches) == 0 {
		return hiveList{}, fmt.Errorf("No category %q. Categories: %s", category, strings.Join(slices.Compact(categories), ", "))
	}
	list.Entries = matches
	return list, nil
}

func builtInHiveRows(spec contracts.PlatformSpecDocument, withFacts bool) ([]hiveListRow, error) {
	version := spec.Platform.Version
	base, err := packartifact.LoadEmbeddedPlatformPackInventory(version)
	if err != nil {
		return nil, err
	}
	rows := make([]hiveListRow, 0, len(hiveBuiltInProviderDescriptions)+len(admittedArchetypes))
	for _, entry := range base.Entries() {
		description := hiveBuiltInProviderDescriptions[entry.ID()]
		if description == "" {
			return nil, fmt.Errorf("missing Hive description for built-in provider %q", entry.ID())
		}
		row := hiveListRow{Name: entry.ID(), Type: "provider", Version: entry.Version(), Category: hiveBuiltInCategory, Description: description}
		if withFacts {
			pkg, _, err := base.EmbeddedPackage(entry.ID())
			if err != nil {
				return nil, err
			}
			if row.facts, _, err = packadmission.PackageDeclarations(pkg, spec); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	for name, source := range admittedArchetypes {
		pkg, err := captureArchetype(name, source, base, version)
		if err != nil {
			return nil, err
		}
		row := hiveListRow{Name: name, Type: "flow", Version: pkg.Manifest().Version, Category: hiveBuiltInCategory, Description: source.Description, starter: &pkg}
		if withFacts {
			if row.facts, _, err = packadmission.PackageDeclarations(pkg, spec); err != nil {
				return nil, err
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (list hiveList) writeText(out io.Writer) {
	var category string
	for _, row := range list.Entries {
		if row.Category != category {
			category = row.Category
			fmt.Fprintf(out, "%s:\n", category)
		}
		fmt.Fprintf(out, "  %s  %s  %s  %s", row.Name, row.Type, row.Version, row.Description)
		if len(row.Needs) != 0 {
			fmt.Fprintf(out, " (needs Swarm platform %s)", strings.Join(row.Needs, ", "))
		}
		fmt.Fprintln(out)
	}
	if !list.Complete {
		fmt.Fprintln(out, list.Warning)
	}
	if list.Message != "" {
		fmt.Fprintln(out, list.Message)
	}
}

func (list hiveList) names() ([]string, error) {
	names := make([]string, 0, len(list.Entries))
	for _, row := range list.Entries {
		names = append(names, row.Name)
	}
	return names, nil
}
