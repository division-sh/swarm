package cliapp

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

func TestDiscoverScenarioTestFilesIncludesExplicitDerivedDeclaration(t *testing.T) {
	root := filepath.Join(t.TempDir(), "scenario-discovery")
	testsDir := filepath.Join(root, "tests")
	if err := os.MkdirAll(testsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	derived := filepath.Join(testsDir, "derived.yaml")
	if err := os.WriteFile(derived, []byte("name: explicit derive\nderive:\n  flow: work\n  input: request\n  payload:\n    generate: true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(testsDir, "not-a-scenario.yaml"), []byte("name: ignored contract document\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	artifact, err := sourceartifact.AdmitDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	files, err := discoverScenarioTestFiles(&runtimecontracts.WorkflowContractBundle{SourceArtifact: artifact}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Path != "tests/derived.yaml" {
		t.Fatalf("discovered scenarios = %#v, want only tests/derived.yaml", files)
	}
}

func TestDiscoverScenarioTestFilesUsesCanonicalTestsResourceBranches(t *testing.T) {
	root := filepath.Join(t.TempDir(), "scenario-resources")
	for _, flow := range []string{".", "orders"} {
		dir := filepath.Join(root, flow)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte("version: 1.0.0\nplatform_version: '*'\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, label := range []string{
		"tests/root.yaml",
		"orders/tests/child.yaml",
		"data/tests/root-fixture.yaml",
		"mocks/tests/root-case.yaml",
		"orders/data/tests/child-fixture.yaml",
	} {
		target := filepath.Join(root, filepath.FromSlash(label))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(target, []byte("steps: [{publish: request, payload: {id: example}}]\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	artifact, err := sourceartifact.AdmitDirectory(root)
	if err != nil {
		t.Fatal(err)
	}
	bundle := &runtimecontracts.WorkflowContractBundle{SourceArtifact: artifact}
	files, err := discoverScenarioTestFiles(bundle, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Path != "tests/root.yaml" || files[0].FlowID != "." {
		t.Fatalf("discovered scenarios = %#v, want only the selected flow's tests branch", files)
	}
	files, err = discoverScenarioTestFiles(bundle, []string{"orders/tests/child.yaml"})
	if err != nil || len(files) != 1 || files[0].Path != "orders/tests/child.yaml" || files[0].FlowID != "orders" {
		t.Fatalf("explicit child scenario = %#v, err=%v", files, err)
	}
	for _, label := range []string{"data/tests/root-fixture.yaml", "mocks/tests/root-case.yaml", "orders/data/tests/child-fixture.yaml"} {
		if _, err := discoverScenarioTestFiles(bundle, []string{label}); err == nil || !strings.Contains(err.Error(), "not an admitted YAML member of a tests/ resource branch") {
			t.Fatalf("explicit nested resource scenario %s error = %v", label, err)
		}
	}
	child, err := sourceartifact.AdmitDirectory(filepath.Join(root, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	files, err = discoverScenarioTestFiles(&runtimecontracts.WorkflowContractBundle{SourceArtifact: child}, nil)
	if err != nil || len(files) != 1 || files[0].Path != "tests/child.yaml" || files[0].FlowID != "." {
		t.Fatalf("selected child scenarios = %#v, err=%v", files, err)
	}
}
