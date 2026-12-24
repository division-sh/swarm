package cliapp

import (
	"fmt"
	"io"
	"strings"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/spf13/cobra"
)

type packCommandOptions struct {
	repoRoot   string
	root       rootCommandOptions
	sourceRoot string
	output     cliOutputOptions
}

type packInventoryEntryReadback struct {
	ID           string   `json:"id" yaml:"id"`
	Bodies       []string `json:"bodies" yaml:"bodies"`
	Version      string   `json:"version" yaml:"version"`
	ManifestHash string   `json:"manifest_hash" yaml:"manifest_hash"`
	Source       string   `json:"source" yaml:"source"`
	Directory    string   `json:"directory" yaml:"directory"`
}

type packInventoryReadback struct {
	BaseMode        packartifact.SelectionMode   `json:"base_mode" yaml:"base_mode"`
	BaseDigest      string                       `json:"base_digest" yaml:"base_digest"`
	BaseDirectories []string                     `json:"base_directories,omitempty" yaml:"base_directories,omitempty"`
	EffectiveDigest string                       `json:"effective_digest" yaml:"effective_digest"`
	Packs           []packInventoryEntryReadback `json:"packs" yaml:"packs"`
}

type packImportReadback struct {
	ID        string   `json:"id" yaml:"id"`
	Changed   bool     `json:"changed" yaml:"changed"`
	Source    string   `json:"source" yaml:"source"`
	Version   string   `json:"version" yaml:"version"`
	Directory string   `json:"directory" yaml:"directory"`
	Events    []string `json:"events,omitempty" yaml:"events,omitempty"`
	Tools     []string `json:"tools,omitempty" yaml:"tools,omitempty"`
	Secrets   []string `json:"secrets,omitempty" yaml:"secrets,omitempty"`
	Next      []string `json:"next,omitempty" yaml:"next,omitempty"`
}

func newImportPackCommand(invocationRoot InvocationRoot, root rootCommandOptions) *cobra.Command {
	opts := packCommandOptions{repoRoot: invocationRoot.Path(), root: root}
	cmd := &cobra.Command{
		Use: "import <name>", Short: "Copy a flow or provider into the selected flow.", Args: argcount.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				return returnCLIValidationError(cmd.ErrOrStderr(), fmt.Errorf("Name what to copy: swarm import <name>. See what exists: swarm hive"))
			}
			result, err := runPackageImport(cmd.Context(), opts, args[0])
			if err != nil {
				return returnCLIValidationError(cmd.ErrOrStderr(), err)
			}
			return renderCLIOutput(cmd.OutOrStdout(), cmd.ErrOrStderr(), opts.output, result, func(out io.Writer) {
				writePackageImport(out, result)
			}, func() ([]string, error) { return []string{result.ID}, nil })
		},
	}
	cmd.Flags().StringVar(&opts.sourceRoot, "flow", "", "Target flow directory (defaults to the current directory)")
	bindCLIOutputFlags(cmd, &opts.output)
	return cmd
}

func rootConfigPath(root rootCommandOptions) string {
	if root.rootFlags != nil && root.rootFlags.configPathSet {
		return root.rootFlags.configPath
	}
	return ""
}

func resolvePackInventoryPaths(opts packCommandOptions, cfgResult RuntimeConfigLoadResult) (CLISourcePaths, error) {
	return resolveCLISourcePathsFromConfig(opts.repoRoot, CLISourcePathOptions{
		SourceRoot: opts.sourceRoot,
	}, cfgResult.cli)
}

func packInventoryReadbackFromInventory(inventory *packartifact.EffectivePackInventory) packInventoryReadback {
	result := packInventoryReadback{}
	if inventory == nil {
		return result
	}
	result.BaseMode = inventory.BaseSelectionMode()
	result.BaseDigest = inventory.BaseDigest()
	result.BaseDirectories = inventory.BaseDirectories()
	result.EffectiveDigest = inventory.Digest()
	for _, entry := range inventory.Entries() {
		result.Packs = append(result.Packs, packInventoryEntryReadbackFromEntry(entry))
	}
	return result
}

func packInventoryEntryReadbackFromEntry(entry packartifact.Entry) packInventoryEntryReadback {
	return packInventoryEntryReadbackFromProvider(entry.Provider(), packInventoryEntryReadback{
		ID: entry.ID(), Version: entry.Version(), ManifestHash: entry.ManifestHash(),
		Source: entry.Source(), Directory: entry.Directory(),
	})
}

func packInventoryEntryReadbackFromProvider(provider packartifact.AdmittedProvider, out packInventoryEntryReadback) packInventoryEntryReadback {
	for _, role := range []packmodel.BodyRole{packmodel.BodyTrigger, packmodel.BodyConnector, packmodel.BodyChannel} {
		if _, present := provider.Body(role); present {
			out.Bodies = append(out.Bodies, role.FileName())
		}
	}
	return out
}

func writePackInventory(out io.Writer, inventory packInventoryReadback) {
	fmt.Fprintf(out, "pack inventory: base=%s base_digest=%s effective_digest=%s\n", inventory.BaseMode, inventory.BaseDigest, inventory.EffectiveDigest)
	if inventory.BaseMode == packartifact.SelectionDevelopmentOverride {
		fmt.Fprintf(out, "development override active: %d packs from %s (replacing the embedded inventory)\n", len(inventory.BaseDirectories), strings.Join(inventory.BaseDirectories, ", "))
	}
	for _, pack := range inventory.Packs {
		writePackEntry(out, pack)
	}
}

func writePackEntry(out io.Writer, pack packInventoryEntryReadback) {
	fmt.Fprintf(out, "%s bodies=%s version=%s source=%s manifest=%s", pack.ID, strings.Join(pack.Bodies, ","), pack.Version, pack.Source, pack.ManifestHash)
	fmt.Fprintln(out)
}
