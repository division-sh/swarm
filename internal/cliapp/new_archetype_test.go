package cliapp

import (
	"bytes"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	swarmassets "github.com/division-sh/swarm"
	"github.com/division-sh/swarm/internal/packartifact"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
)

func TestScaffoldAdmittedArchetypesAndTeachNextCommands(t *testing.T) {
	canonicalrouting.Prove(t,
		canonicalrouting.TelegramAgent,
		canonicalrouting.ArtifactID("internal/cliapp/archetypes/zero-agent-automation"),
	)
	for _, archetype := range []string{"zero-agent-automation", "webhook-responder"} {
		t.Run(archetype, func(t *testing.T) {
			destination := filepath.Join(t.TempDir(), archetype)
			var out bytes.Buffer
			root := mustInvocationRootForTest(filepath.Dir(destination))
			if err := scaffoldArchetype(root, &out, archetype, destination); err != nil {
				t.Fatal(err)
			}
			source := admittedArchetypes[archetype]
			assertArchetypeTreeEqual(t, source, destination)
			requiredFiles := []string{"manifest.yaml"}
			if archetype == "webhook-responder" {
				requiredFiles = append(requiredFiles, "tests/smoke.yaml", "schema.yaml", "telegram-chat/schema.yaml")
			} else {
				requiredFiles = append(requiredFiles, "schema.yaml", "nodes.yaml", "events.yaml", "tests/smoke.yaml")
			}
			for _, required := range requiredFiles {
				if _, err := os.Stat(filepath.Join(destination, required)); err != nil {
					t.Fatalf("missing %s: %v", required, err)
				}
			}
			if strings.Contains(out.String(), "cd ./bot") {
				t.Fatalf("output %q retains the retired nested source-root handoff", out.String())
			}
			for _, wrapper := range []string{"bot", "automation", "swarm.yaml", "swarm.live.yaml"} {
				if _, err := os.Stat(filepath.Join(destination, wrapper)); !os.IsNotExist(err) {
					t.Fatalf("scaffold retains redundant %s wrapper: %v", wrapper, err)
				}
			}
			loaded, err := loadUnifiedConfig(unifiedConfigLoadOptions{RepoRoot: destination})
			if err != nil || loaded.Source != unifiedConfigSourceDeployment || loaded.Config.Store.Backend != "sqlite" {
				t.Fatalf("scaffold lacks a valid selected deployment config: %v", err)
			}
			if loaded.Config.Workspace.AllowExecOnHost || loaded.Config.Workspace.Backend == "host" {
				t.Fatal("unrelated scaffold opted into executing work on the host")
			}
			for _, private := range []string{".swarm", ".swarm/swarm.yaml", ".swarm/api-token"} {
				info, err := os.Stat(filepath.Join(destination, private))
				if err != nil || info.Mode().Perm()&0o077 != 0 {
					t.Fatalf("generated deployment file is missing or not private: %s", private)
				}
			}
			for _, command := range []string{"swarm verify --portable", "swarm serve", "swarm test"} {
				if !strings.Contains(out.String(), command) {
					t.Fatalf("output %q does not teach %s", out.String(), command)
				}
			}
			if err := scaffoldArchetype(root, &out, archetype, destination); err == nil || !strings.Contains(err.Error(), "already exists") {
				t.Fatalf("existing destination error = %v", err)
			}
		})
	}
}

func TestScaffoldNextStepsUseCurrentDirectory(t *testing.T) {
	for _, name := range []string{"zero-agent-automation", "webhook-responder", "whatsapp-receptionist"} {
		t.Run(name, func(t *testing.T) {
			root := mustInvocationRootForTest(t.TempDir())
			var out bytes.Buffer
			if err := scaffoldArchetype(root, &out, name, name); err != nil {
				t.Fatal(err)
			}
			want := "Next:\n  cd " + name + "\n"
			if name == "whatsapp-receptionist" {
				want += "  swarm channel connect whatsapp # for whatsapp\n  Set operator_account in policy.yaml to the linked number, including +.\n  swarm verify --portable\n  swarm serve\n"
			} else {
				want += "  swarm verify --portable\n  swarm test tests/smoke.yaml\n  swarm channel connect telegram # for telegram\n  swarm serve --dev\n"
			}
			want += "swarm serve names whatever is still missing when it starts.\n"
			if !strings.HasSuffix(out.String(), want) {
				t.Fatalf("wrong next steps:\n%s", out.String())
			}
			loaded, err := loadUnifiedConfig(unifiedConfigLoadOptions{RepoRoot: root.Resolve(name)})
			if err != nil {
				t.Fatal(err)
			}
			if loaded.Config.Store.SQLite.Path != "" {
				t.Fatalf("scaffold authors a SQLite path: %q", loaded.Config.Store.SQLite.Path)
			}
		})
	}
}

func TestScaffoldEmbedsNoHiddenDeploymentConfig(t *testing.T) {
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve scaffold test source")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(sourceFile), "..", ".."))
	for path, forbidden := range map[string]string{
		"platform_artifacts.go":            "all:examples/integrations/telegram-agent",
		"internal/cliapp/new_archetype.go": "all:archetypes",
	} {
		raw, err := os.ReadFile(filepath.Join(repoRoot, path))
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("%s restores ignored-file embedding through %q", path, forbidden)
		}
	}

	for _, test := range []struct {
		name string
		fs   fs.FS
		root string
	}{
		{
			name: "telegram-agent",
			fs:   swarmassets.EmbeddedTelegramAgentExample(),
			root: ".",
		},
		{
			name: "zero-agent-automation",
			fs:   archetypeFiles,
			root: "archetypes/zero-agent-automation",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var hidden []string
			err := fs.WalkDir(test.fs, test.root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				if strings.Contains("/"+path+"/", "/.swarm/") {
					hidden = append(hidden, path)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(hidden) != 0 {
				t.Fatalf("embedded .swarm files = %v, want none", hidden)
			}
		})
	}
}

func assertArchetypeTreeEqual(t *testing.T, source admittedArchetype, gotRoot string) {
	t.Helper()
	want := map[string][]byte{}
	err := fs.WalkDir(source.Files, source.SourceRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(filepath.FromSlash(source.SourceRoot), filepath.FromSlash(path))
		if err != nil {
			return err
		}
		if !strings.HasPrefix(filepath.ToSlash(rel), source.Provider+"/") {
			want[filepath.ToSlash(rel)], err = fs.ReadFile(source.Files, path)
		}
		return err
	})
	if err != nil {
		t.Fatalf("read canonical archetype: %v", err)
	}
	spec, err := packagePlatformSpec()
	if err != nil {
		t.Fatal(err)
	}
	embedded, err := packartifact.LoadEmbeddedPlatformPackInventory(spec.Platform.Version)
	if err != nil {
		t.Fatal(err)
	}
	entry, found := embedded.Lookup(source.Provider)
	if !found {
		t.Fatal("missing embedded starter provider")
	}
	for file, body := range entry.Provider().Members() {
		want[source.Provider+"/"+file] = body
	}
	got := map[string][]byte{}
	err = filepath.WalkDir(gotRoot, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(gotRoot, path)
		if err != nil {
			return err
		}
		got[filepath.ToSlash(rel)], err = os.ReadFile(path)
		return err
	})
	if err != nil {
		t.Fatalf("read scaffolded archetype: %v", err)
	}
	want[".gitignore"] = append(want[".gitignore"], []byte("\n.swarm/\n")...)
	delete(got, ".swarm/swarm.yaml")
	delete(got, ".swarm/api-token")
	if len(got) != len(want) {
		t.Fatalf("scaffold file count = %d, want %d", len(got), len(want))
	}
	for name, wantBody := range want {
		gotBody, ok := got[name]
		if !ok || !bytes.Equal(gotBody, wantBody) {
			t.Fatalf("scaffolded %s does not equal canonical bytes", name)
		}
	}
}

func TestScaffoldRejectsUnadmittedArchetype(t *testing.T) {
	root := mustInvocationRootForTest(t.TempDir())
	if err := scaffoldArchetype(root, &bytes.Buffer{}, "approval-gate@1.0.0", root.Resolve("approval")); err == nil || !strings.Contains(err.Error(), "version pins are not supported") {
		t.Fatalf("unadmitted archetype error = %v", err)
	}
	originalTransport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = originalTransport })
	http.DefaultTransport = hiveIndexTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: http.NoBody}, nil
	})
	err := scaffoldArchetype(root, &bytes.Buffer{}, "hello-wrold", "")
	if err == nil || !strings.HasPrefix(err.Error(), `no starter named "hello-wrold" comes with this Swarm; the starters are webhook-responder, whatsapp-receptionist, zero-agent-automation`) || !strings.Contains(err.Error(), "Could not reach the Hive") {
		t.Fatalf("unknown starter error = %v", err)
	}
}
