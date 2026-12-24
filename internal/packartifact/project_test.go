package packartifact

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

const testPlatformVersion = "0.7.0"

func TestImportEmbeddedPackIsIdempotentAndPreservesEditedConflict(t *testing.T) {
	members := s1ProviderMembers()
	files := fstest.MapFS{InventoryManifestFileName: {Data: []byte("version: 1\npacks:\n  - path: providers/demo\n")}}
	for name, body := range members {
		files["providers/demo/"+name] = &fstest.MapFile{Data: body}
	}
	base, err := LoadPlatformPackInventoryFS(files, InventoryManifestFileName, testPlatformVersion, SelectionEmbedded)
	if err != nil {
		t.Fatal(err)
	}
	project := t.TempDir()
	if err := os.WriteFile(filepath.Join(project, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	changed, err := ImportEmbeddedPack(project, "demo", base)
	if err != nil || !changed {
		t.Fatalf("first import changed=%v error=%v", changed, err)
	}
	for name, want := range members {
		got, err := os.ReadFile(filepath.Join(project, "demo", name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("copied member %s = %q, error=%v", name, got, err)
		}
	}
	changed, err = ImportEmbeddedPack(project, "demo", base)
	if err != nil || changed {
		t.Fatalf("identical import changed=%v error=%v", changed, err)
	}
	bodyPath := filepath.Join(project, "demo", "trigger.yaml")
	edited := []byte("event_name: {literal: edited}\n")
	if err := os.WriteFile(bodyPath, edited, 0o644); err != nil {
		t.Fatal(err)
	}
	changed, err = ImportEmbeddedPack(project, "demo", base)
	if err == nil || changed || !strings.Contains(err.Error(), "will not overwrite") {
		t.Fatalf("edited import changed=%v error=%v", changed, err)
	}
	if got, err := os.ReadFile(bodyPath); err != nil || !bytes.Equal(got, edited) {
		t.Fatalf("edited member overwritten: %q, error=%v", got, err)
	}
}

func TestPublishProjectMembersPreservesNonemptyLateDestination(t *testing.T) {
	for _, populated := range []bool{false, true} {
		name := "empty"
		if populated {
			name = "nonempty"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writer, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			err = publishProjectMembers(t.Context(), writer, ".stage-", "child", map[string][]byte{"new": []byte("new bytes")},
				func(*os.Root) error {
					if err := writer.Mkdir("child", 0o700); err != nil {
						return err
					}
					if populated {
						return writer.WriteFile("child/old", []byte("old bytes"), 0o600)
					}
					return nil
				})
			file, want := "child/new", "new bytes"
			if !populated && errors.Is(err, os.ErrExist) {
				remaining, readErr := fs.ReadDir(writer.FS(), "child")
				if readErr != nil || len(remaining) != 0 {
					t.Fatalf("empty destination changed after refusal: %v, %v", remaining, readErr)
				}
				t.Logf("existing rename refused the empty destination: %v", err)
				file = ""
			}
			if populated {
				file, want = "child/old", "old bytes"
				if _, err := writer.Stat("child/new"); !os.IsNotExist(err) {
					t.Fatalf("new bytes appeared in existing destination: %v", err)
				}
			}
			if file != "" {
				body, readErr := writer.ReadFile(file)
				if (err != nil) != populated || readErr != nil || string(body) != want {
					t.Fatalf("publish error=%v; retained %s=%q (%v), want %q", err, file, body, readErr, want)
				}
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 1 || entries[0].Name() != "child" {
				t.Fatalf("staging directory leaked: %v, %v", entries, err)
			}
		})
	}
}

func TestPackageImportKeepsNestedBytesAndFreeBackupName(t *testing.T) {
	project := t.TempDir()
	manifest := []byte("version: 1.0.0\nplatform_version: '*'\n")
	if err := os.WriteFile(filepath.Join(project, "manifest.yaml"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	pkg, err := AdmitPackage("example", map[string][]byte{
		"manifest.yaml":        manifest,
		"schema.yaml":          []byte("stages: []\n"),
		"data/nested/test.txt": []byte("retained resource"),
	}, testPlatformVersion)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if changed, err := ImportPackage(canceled, project, pkg); changed || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled import changed=%v err=%v", changed, err)
	}
	if _, err := os.Stat(filepath.Join(project, "example")); !os.IsNotExist(err) {
		t.Fatalf("canceled package destination: %v", err)
	}
	if changed, err := ImportPackage(t.Context(), project, pkg); !changed || err != nil {
		t.Fatalf("new import changed=%v err=%v", changed, err)
	}
	if changed, err := ImportPackage(t.Context(), project, pkg); changed || err != nil {
		t.Fatalf("identical import changed=%v err=%v", changed, err)
	}
	if err := os.Mkdir(filepath.Join(project, ".swarm/example-1.0.0"), 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(project, "example/data/nested/test.txt")
	if err := os.WriteFile(file, []byte("local edit"), 0o600); err != nil {
		t.Fatal(err)
	}
	changed, err := ImportPackage(t.Context(), project, pkg)
	if changed || err == nil || !strings.Contains(err.Error(), "the local copy was edited") ||
		!strings.Contains(err.Error(), "mkdir -p .swarm && mv example .swarm/example-1.0.0-1 && swarm import example && diff -r .swarm/example-1.0.0-1 example") {
		t.Fatalf("edited directory changed=%v err=%v", changed, err)
	}
	if body, err := os.ReadFile(file); err != nil || string(body) != "local edit" {
		t.Fatalf("edited resource = %q, %v", body, err)
	}
}
