package cliapp

import (
	"context"
	"crypto/rand"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	swarmassets "github.com/division-sh/swarm"
	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/internal/packmodel"
	"github.com/spf13/cobra"
)

//go:embed archetypes
var archetypeFiles embed.FS

type admittedArchetype struct {
	Files       fs.FS
	SourceRoot  string
	WorkingDir  string
	Provider    string
	Description string
}

var admittedArchetypes = map[string]admittedArchetype{
	"zero-agent-automation": {
		Files: archetypeFiles, SourceRoot: "archetypes/zero-agent-automation", WorkingDir: ".", Provider: "telegram",
		Description: "Automate Telegram without an agent",
	},
	"webhook-responder": {
		Files: swarmassets.EmbeddedTelegramAgentExample(), SourceRoot: ".", WorkingDir: ".", Provider: "telegram",
		Description: "Answer incoming Telegram messages",
	},
	"whatsapp-receptionist": {
		Files: archetypeFiles, SourceRoot: "archetypes/whatsapp-receptionist", WorkingDir: ".", Provider: "whatsapp",
		Description: "Answer incoming WhatsApp messages",
	},
}

func newArchetypeCommand(root InvocationRoot) *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "new <flow>",
		Short: "Create a project from a starter or flow.",
		Args:  argcount.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return scaffoldProject(cmd.Context(), root, cmd.OutOrStdout(), args[0], output)
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "Destination directory (defaults to the flow name)")
	return cmd
}

func scaffoldArchetype(root InvocationRoot, out io.Writer, rawName, rawOutput string) error {
	return scaffoldProject(context.Background(), root, out, rawName, rawOutput)
}

func scaffoldProject(ctx context.Context, root InvocationRoot, out io.Writer, operand, rawOutput string) error {
	spec, err := packagePlatformSpec()
	if err != nil {
		return err
	}
	embedded, err := packartifact.LoadEmbeddedPlatformPackInventory(spec.Platform.Version)
	if err != nil {
		return err
	}
	pkg, builtin, err := acquireScaffoldPackage(ctx, root, strings.TrimSpace(operand), embedded, spec.Platform.Version)
	if err != nil {
		return err
	}
	if pkg.Manifest().Kind() != packmodel.DirectoryFlow {
		return fmt.Errorf("%s is a provider; use swarm import %s inside a flow", pkg.Name(), pkg.Name())
	}
	surface, err := describePackageImport(pkg, spec, ".")
	if err != nil {
		return err
	}
	destination := strings.TrimSpace(rawOutput)
	if destination == "" {
		destination = pkg.Name()
	}
	if err := packartifact.ScaffoldPackage(ctx, root.Resolve(destination), pkg, func(staged *os.Root) error {
		return writeScaffoldDeployment(staged, builtin && pkg.Name() == "whatsapp-receptionist")
	}); err != nil {
		return err
	}
	writeScaffoldNext(out, filepath.Clean(destination), pkg, builtin, surface)
	return nil
}

func acquireScaffoldPackage(ctx context.Context, root InvocationRoot, name string, embedded *packartifact.PlatformPackInventory, version string) (packartifact.Package, bool, error) {
	if source, ok := admittedArchetypes[name]; ok {
		pkg, err := captureArchetype(name, source, embedded, version)
		return pkg, true, err
	}
	if entry, found := embedded.Lookup(name); found {
		return packartifact.Package{}, false, fmt.Errorf("%s is a provider; use swarm import %s inside a flow", entry.ID(), entry.ID())
	}
	if name == "." || name == ".." || strings.ContainsRune(name, filepath.Separator) {
		path, err := ResolveSourceRoot(root.Path(), name)
		if err != nil {
			return packartifact.Package{}, false, err
		}
		pkg, err := packartifact.LoadLocalPackage(filepath.Base(path), path, version)
		return pkg, false, err
	}
	pkg, err := acquireHivePackage(ctx, name, version)
	var missing *packartifact.HiveNameError
	var unreachable *packartifact.HiveFetchError
	if errors.As(err, &missing) || errors.As(err, &unreachable) {
		starters := slices.Sorted(maps.Keys(admittedArchetypes))
		err = fmt.Errorf("no starter named %q comes with this Swarm; the starters are %s\nIt was looked for in the Hive too: %w", name, strings.Join(starters, ", "), err)
	}
	return pkg, false, err
}

func captureArchetype(name string, source admittedArchetype, embedded *packartifact.PlatformPackInventory, version string) (packartifact.Package, error) {
	members := map[string][]byte{}
	if err := fs.WalkDir(source.Files, source.SourceRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(filepath.FromSlash(source.SourceRoot), filepath.FromSlash(path))
		if err != nil || relative == "." {
			return err
		}
		if relative == source.Provider && entry.IsDir() {
			return fs.SkipDir
		}
		if entry.IsDir() {
			return nil
		}
		body, err := fs.ReadFile(source.Files, path)
		if err != nil {
			return err
		}
		members[filepath.ToSlash(relative)] = body
		return nil
	}); err != nil {
		return packartifact.Package{}, err
	}
	entry, found := embedded.Lookup(source.Provider)
	if !found {
		return packartifact.Package{}, fmt.Errorf("starter %s requires embedded provider %s", name, source.Provider)
	}
	for file, body := range entry.Provider().Members() {
		members[source.Provider+"/"+file] = body
	}
	return packartifact.AdmitPackage(name, members, version)
}

func writeScaffoldDeployment(staged *os.Root, hostWorkspace bool) error {
	if err := staged.Mkdir(".swarm", 0o700); err != nil {
		return err
	}
	workspace := ""
	if hostWorkspace {
		workspace = "workspace:\n  backend: host\n  allow_exec_on_host: true\n"
	}
	body := "runtime:\n  recovery_on_startup: true\nstore:\n  backend: sqlite\n" + workspace + "serve:\n  api_listen_addr: 127.0.0.1:8081\n  mcp_listen_addr: 127.0.0.1:8082\n  api_token_file: .swarm/api-token\nconnection:\n  api_server: http://127.0.0.1:8081\n  api_token_file: .swarm/api-token\n"
	for path, content := range map[string]string{".gitignore": "\n.swarm/\n", ".swarm/api-token": rand.Text() + "\n", ".swarm/swarm.yaml": body} {
		if err := staged.WriteFile(path, []byte(content), 0o600); err != nil {
			return err
		}
	}
	return nil
}

func writeScaffoldNext(out io.Writer, display string, pkg packartifact.Package, builtin bool, surface packImportReadback) {
	name := pkg.Name()
	fmt.Fprintf(out, "Created %s in %s\n", name, display)
	writePackageSurface(out, surface)
	fmt.Fprintln(out, "\nNext:")
	fmt.Fprintf(out, "  cd %s\n", display)
	receptionist := builtin && name == "whatsapp-receptionist"
	if !receptionist {
		fmt.Fprintln(out, "  swarm verify --portable")
		if builtin {
			fmt.Fprintln(out, "  swarm test tests/smoke.yaml")
		} else if len(pkg.SourceArtifact().Root().Resources("tests")) != 0 {
			fmt.Fprintln(out, "  swarm test")
		}
	}
	for _, command := range surface.Secrets {
		fmt.Fprintln(out, "  "+command)
	}
	if receptionist {
		fmt.Fprintln(out, "  Set operator_account in policy.yaml to the linked number, including +.")
		fmt.Fprintln(out, "  swarm verify --portable")
		fmt.Fprintln(out, "  swarm serve")
	} else {
		fmt.Fprintln(out, "  swarm serve --dev")
	}
	fmt.Fprintln(out, packageServeGuidance)
}
