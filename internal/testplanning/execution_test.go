package testplanning

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
)

func TestCurrentProofPlansBindActiveRequiredRoots(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filepath.Join(root, ".github/test-proof-plan.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	policy, err := LoadPolicy(file)
	if err != nil {
		t.Fatal(err)
	}
	modelFile, err := os.Open(filepath.Join(root, GeneratedWeightModelPath))
	if err != nil {
		t.Fatal(err)
	}
	defer modelFile.Close()
	model, err := LoadWeightModel(modelFile)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := DiscoverRootInventory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	proofs, err := LoadParityProofs(filepath.Join(root, "internal/apiv1/testdata/public_surface_backend_matrix.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	// A full-only registry child must survive lower-tier supplemental admission.
	proofs = append(proofs, ParityProof{ID: "supplement-contract-fixture", Kind: "go_test", Name: "TestGoldenAgentWorkloadBurstConcurrencyOnBothBackendsIteration1", Path: "internal/releasee2e/golden_agent_workload_test.go", Profile: ProfileFull, Children: []string{"registry-only-child"}})
	packages := make([]string, 0, len(inventory.Packages))
	for pkg := range inventory.Packages {
		packages = append(packages, pkg)
	}
	sort.Strings(packages)
	var fullPlan RunPlan
	for _, selection := range []struct {
		name, profile string
		extras        []string
	}{
		{ProfileCore, ProfileCore, nil}, {ProfileLifecycle, ProfileLifecycle, nil}, {ProfileFull, ProfileFull, nil},
		{"core-plus-soaks", ProfileCore, []string{"conformance-soak-sqlite", "conformance-soak-postgres"}},
		{"lifecycle-plus-soaks", ProfileLifecycle, []string{"conformance-soak-sqlite", "conformance-soak-postgres"}},
		{"lifecycle-plus-reporter-stress", ProfileLifecycle, []string{"conformance-2394-reporter", "serveapp-i-reporter-all-commit"}},
		{"core-plus-burst", ProfileCore, []string{"hitl-releasee2e-burst-1"}},
		{"lifecycle-plus-bursts", ProfileLifecycle, []string{"hitl-releasee2e-burst-1", "hitl-releasee2e-burst-2"}},
		{"lifecycle-plus-invocation", ProfileLifecycle, []string{"hitl-releasee2e-invocation-1"}},
		{"lifecycle-plus-catalog-replay", ProfileLifecycle, []string{"catalog-replay-2-3"}},
	} {
		t.Run(selection.name, func(t *testing.T) {
			profile := selection.profile
			plan, err := BuildPlan(policy, model, packages, profile, "census", "test-head", BuildOptions{ExtraUnits: selection.extras})
			if err != nil {
				t.Fatal(err)
			}
			bindErr := BindExecution(&plan, inventory, proofs, policy)
			if bindErr != nil {
				t.Fatal(bindErr)
			}
			if profile == ProfileFull {
				fullPlan = plan
			}
			if plan.BuildContext.GOOS == "" || len(plan.Units) == 0 {
				t.Fatalf("unbound plan: %+v", plan)
			}
			assertCatalogOracleCoverage(t, plan)
			assertStaticAuthorityGuardCoverage(t, root, plan)
			for _, id := range selection.extras {
				unit, err := plan.Unit(id)
				declared := policy.Units[id]
				original, originalErr := fullPlan.Unit(id)
				if originalErr != nil || unit.WorkloadProfile != ProfileFull || !reflect.DeepEqual(unit.RequiredTests, original.RequiredTests) || !reflect.DeepEqual(unit.DeferredTests, original.DeferredTests) {
					t.Fatalf("supplement lost full workload/proof obligations: %s workload=%s required=%v deferred=%v; want required=%v deferred=%v: %v", id, unit.WorkloadProfile, unit.RequiredTests, unit.DeferredTests, original.RequiredTests, original.DeferredTests, originalErr)
				}
				if err != nil || unit.CountMode != declared.CountMode || unit.Run != declared.Run || unit.Skip != declared.Skip || unit.GoTimeout != declared.GoTimeout || unit.EnvironmentID != declared.EnvironmentIDs[VenueCI] {
					t.Fatalf("supplement changed its original execution contract: %+v %v", unit, err)
				}
				backend, soak := SoakBackend(unit.Run)
				if soak && (len(unit.SelectedRoots) != 1 || len(unit.RequiredTests) != 1 || !unitRequires(unit, SoakTest) || !slices.Equal(unit.RequiredTests[0].Children, []string{backend})) {
					t.Fatalf("supplement lost backend/child proof: %+v", unit)
				}
			}
			if err := validateServedPreservationOwnership(plan); err != nil {
				t.Fatal(err)
			}
			t.Logf("%s preservation: one lifecycle/full owner with both children; core defers; digest=%s", profile, plan.Digest)
			if profile == ProfileCore {
				if err := validateLocalBusCoverage(plan, inventory, policy.Module+"/internal/runtime/bus"); err != nil {
					t.Fatal(err)
				}
				for _, id := range []string{"catalog-required-verify", "local-generated-fanout-fixture", "local-api-routing-canaries", "local-routing-reporter"} {
					if _, err := plan.Unit(id); err != nil {
						t.Fatalf("local proof coverage missing %s: %v", id, err)
					}
				}
				fixtureCovered := false
				for _, unit := range plan.Units {
					if strings.HasPrefix(unit.ID, "broad-") && slices.Contains(unit.Packages, policy.Module+"/tests/support/runtime/testfixtures/canonicalrouting") {
						fixtureCovered = true
					}
				}
				if !fixtureCovered {
					t.Fatal("local broad shard lost generated fixture admission coverage")
				}
				for id, proof := range map[string]string{
					"local-api-routing-canaries": "TestOperatorEventPublishRenamedConnectedCreateEntityRejectsCallerIdentityBothStores",
					"local-routing-reporter":     "TestIssue2394ServedFanOutSupportedSurfacesBothStores",
				} {
					unit, _ := plan.Unit(id)
					if !unitRequires(unit, proof) {
						t.Fatalf("local proof %s did not require %s", id, proof)
					}
				}
				apiCanaries, _ := plan.Unit("local-api-routing-canaries")
				for _, proof := range []string{
					"TestOperatorEventPublishRenamedConnectedCreateEntityRejectsCallerIdentityBothStores",
					"TestEventPublishCanonicalClassAndProvenanceReadbackParity",
				} {
					if !unitRequires(apiCanaries, proof) || !slices.Equal(apiCanaries.RequiredChildren[proof], []string{"sqlite", "postgres"}) {
						t.Fatalf("local API proof %s lacks required two-store execution: %+v", proof, apiCanaries)
					}
				}
			}
			if profile == ProfileFull {
				golden, err := plan.Unit("hitl-releasee2e-golden")
				if err != nil {
					t.Fatal(err)
				}
				wantRequired := "TestGoldenAgentWorkloadSQLiteSmoke"
				wantDeferred := "TestGoldenAgentWorkloadRestartAndForcedKillOnBothBackends"
				if profile == ProfileFull {
					wantRequired, wantDeferred = wantDeferred, wantRequired
				}
				if !unitRequires(golden, wantRequired) || !unitDefers(golden, wantDeferred) {
					t.Fatalf("%s golden workload classification: required=%v deferred=%v", profile, golden.RequiredTests, golden.DeferredTests)
				}
			}
			if profile != ProfileCore {
				assertNumericTimerInspectionOwnership(t, plan)
				for id, retained := range map[string]struct {
					root     string
					children []string
				}{
					"hitl-releasee2e-retained-sqlite":           {"TestCompiledProcessFullLifecycleRetainedStateSQLite", []string{"uninterrupted", "graceful", "kill", "changed_files", "open-activity"}},
					"hitl-releasee2e-retained-postgres":         {"TestCompiledProcessFullLifecycleRetainedStatePostgres", []string{"uninterrupted", "graceful", "kill", "open-activity"}},
					"hitl-releasee2e-retained-postgres-changed": {"TestCompiledProcessFullLifecycleRetainedStatePostgresChangedFiles", []string{"uninterrupted", "changed_files"}},
				} {
					unit, err := plan.Unit(id)
					if profile == ProfileFull && (err != nil || !unitRequires(unit, retained.root) || unitDefers(unit, retained.root) || !slices.Equal(unit.RequiredChildren[retained.root], retained.children)) ||
						profile != ProfileFull && err == nil {
						t.Fatalf("joined retained-state root %s must execute every arm only in full: %+v %v", retained.root, unit, err)
					}
				}
			}
		})
	}
	for _, tc := range []struct {
		name string
		edit func(*Policy)
	}{
		{"omitted owner", func(p *Policy) {
			profile := p.Profiles[ProfileFull]
			profile.Units = slices.DeleteFunc(slices.Clone(profile.Units), func(id string) bool { return id == "serveapp-delayed-commit-preservation" })
			p.Profiles[ProfileFull] = profile
		}},
		{"duplicated owner", func(p *Policy) {
			profile := p.Profiles[ProfileFull]
			profile.Units = append(slices.Clone(profile.Units), "serveapp-delayed-commit-preservation")
			p.Profiles[ProfileFull] = profile
		}},
		{"overlapping late owner", func(p *Policy) {
			unit := p.Units["serveapp-other-late"]
			unit.Run += "|" + ServedPreservationRun
			p.Units["serveapp-other-late"] = unit
		}},
		{"broad exclusion", func(p *Policy) {
			unit := p.Units["serveapp-other-late"]
			unit.Skip = "^TestIssue2394.*$"
			p.Units["serveapp-other-late"] = unit
		}},
		{"missing postgres child", func(p *Policy) {
			unit := p.Units["serveapp-delayed-commit-preservation"]
			unit.RequiredChildren = map[string][]string{ServedPreservationTest: {"sqlite"}}
			p.Units["serveapp-delayed-commit-preservation"] = unit
		}},
		{"backend-only selection", func(p *Policy) {
			unit := p.Units["serveapp-delayed-commit-preservation"]
			unit.Run += "/sqlite"
			p.Units["serveapp-delayed-commit-preservation"] = unit
		}},
		{"longer timeout", func(p *Policy) {
			unit := p.Units["serveapp-delayed-commit-preservation"]
			unit.GoTimeout = "15m"
			p.Units["serveapp-delayed-commit-preservation"] = unit
		}},
	} {
		t.Run("preservation rejects "+tc.name, func(t *testing.T) {
			mutated := policy
			mutated.Profiles, mutated.Units = maps.Clone(policy.Profiles), maps.Clone(policy.Units)
			tc.edit(&mutated)
			plan, err := BuildPlan(mutated, model, packages, ProfileFull, "partition negative control", "test-head")
			if err == nil {
				err = BindExecution(&plan, inventory, proofs, mutated)
			}
			if err == nil {
				err = validateServedPreservationOwnership(plan)
			}
			if err == nil {
				t.Fatal("changed preservation ownership or proof envelope accepted")
			}
			t.Log(err)
		})
	}
	// A CI-only special-unit repack must not silently remove the bus from local.
	mutated := policy
	mutated.Profiles = make(map[string]ProfilePolicy, len(policy.Profiles))
	for name, profile := range policy.Profiles {
		mutated.Profiles[name] = profile
	}
	local := mutated.Profiles[ProfileCore]
	local.Units = slices.DeleteFunc(slices.Clone(local.Units), func(id string) bool { return id == "local-runtime-bus-full" })
	mutated.Profiles[ProfileCore] = local
	missingBus, err := BuildPlan(mutated, model, packages, ProfileCore, "missing local bus", "test-head")
	if err != nil {
		t.Fatal(err)
	}
	if err := BindExecution(&missingBus, inventory, proofs, policy); err == nil {
		t.Fatal("local bus omission escaped the required-root guard")
	}
	for _, profile := range []string{ProfileLifecycle, ProfileFull} {
		current, err := BuildPlan(policy, model, packages, profile, "unchanged CI selection", "test-head")
		if err != nil {
			t.Fatal(err)
		}
		withoutLocal, err := BuildPlan(mutated, model, packages, profile, "unchanged CI selection", "test-head")
		if err != nil {
			t.Fatal(err)
		}
		if err := BindExecution(&current, inventory, proofs, policy); err != nil {
			t.Fatal(err)
		}
		if err := BindExecution(&withoutLocal, inventory, proofs, policy); err != nil {
			t.Fatal(err)
		}
		if current.Digest != withoutLocal.Digest || !reflect.DeepEqual(current.Units, withoutLocal.Units) || !reflect.DeepEqual(current.Packages, withoutLocal.Packages) {
			t.Fatalf("%s CI execution signature changed with local-only bus repair", profile)
		}
		t.Logf("%s unchanged CI execution digest: %s", profile, current.Digest)
	}
	for _, profile := range []string{ProfileCore, ProfileLifecycle} {
		t.Logf("%s retains exhaustive full owner separately", profile)
		plan, err := BuildPlan(policy, model, packages, ProfileFull, "exhaustive proof", "test-head")
		if err != nil {
			t.Fatal(err)
		}
		if err := BindExecution(&plan, inventory, proofs, policy); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{"conformance-soak-sqlite", "conformance-soak-postgres"} {
			unit, err := plan.Unit(id)
			if err != nil {
				t.Fatal(err)
			}
			if len(unit.RequiredTests) == 0 {
				t.Errorf("%s has no required proof", id)
			}
		}
	}
}

func validateServedPreservationOwnership(plan RunPlan) error {
	const id = "serveapp-delayed-commit-preservation"
	owners := 0
	for _, unit := range plan.Units {
		if slices.Contains(unit.Packages, ServedReporterPackage) && unitRequires(unit, ServedPreservationTest) {
			owners++
		}
	}
	if plan.Profile == ProfileCore {
		if owners != 0 {
			return fmt.Errorf("core unexpectedly executes preservation proof")
		}
		for _, deferred := range plan.DeferredRoots {
			if deferred.Package == ServedReporterPackage && deferred.Name == ServedPreservationTest && deferred.MinimumTier == ProfileLifecycle && slices.Equal(deferred.FullOwners, []string{id}) {
				return nil
			}
		}
		return fmt.Errorf("core lost honest preservation deferral")
	}
	unit, err := plan.Unit(id)
	if err != nil {
		return err
	}
	if owners != 1 || !slices.Equal(unit.Packages, []string{ServedReporterPackage}) || unit.Run != "^TestIssue2394ServedOne.*$" || unit.Skip != "" || unit.GoTimeout != "" || unit.CountMode != "count-1" || unit.EnvironmentID != "ci-postgres-gateway-empty-v1" || unit.BudgetClass != "full" || len(unit.RequiredTests) != 1 || !slices.Equal(unit.RequiredChildren[ServedPreservationTest], []string{"sqlite", "postgres"}) {
		return fmt.Errorf("%s preservation requires exactly one whole-root owner and both children: %+v", plan.Profile, unit)
	}
	late, err := plan.Unit("serveapp-other-late")
	if err != nil {
		return err
	}
	if late.Skip != "" || unitRequires(late, ServedPreservationTest) {
		return fmt.Errorf("late unit lost disjoint preservation selection")
	}
	for _, root := range []string{"TestMockForkChatPublicMCPTransportBothStores", "TestManagedEmitPublicationExactScopeBothStores"} {
		if !unitRequires(late, root) {
			return fmt.Errorf("late unit lost complete sibling root %s", root)
		}
	}
	channel, err := plan.Unit("serveapp-channel")
	if err != nil {
		return err
	}
	if !unitRequires(channel, "TestChannelOnboardingPendingResetRestartToReadyE2E") {
		return fmt.Errorf("channel unit lost complete onboarding reset root")
	}
	return nil
}

func assertCatalogOracleCoverage(t *testing.T, plan RunPlan) {
	t.Helper()
	const catalog = "github.com/division-sh/swarm/internal/runtime/cataloge2e"
	guards := []string{
		"TestCatalogReplayCleanCensus",
		"TestStaticDataInvocationGoldenConsumesAdmittedIdentity",
	}
	for _, name := range guards {
		owners := 0
		for _, unit := range plan.Units {
			for _, root := range unit.RequiredTests {
				if root.Package == catalog && root.Name == name {
					owners++
				}
			}
		}
		if owners != 1 {
			t.Errorf("%s requires %d owners for %s, want exactly one", plan.Profile, owners, name)
		}
	}
	if plan.Profile != ProfileCore {
		return
	}
	unit, err := plan.Unit("catalog-oracle-guards")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(unit.Packages, []string{catalog}) || unit.CountMode != "count-1" || unit.Skip != "" ||
		len(unit.SelectedRoots) != len(guards) || len(unit.RequiredTests) != len(guards) || len(unit.DeferredTests) != 0 {
		t.Fatalf("%s oracle unit must require only the three complete uncached guards: %+v", plan.Profile, unit)
	}
}

func assertNumericTimerInspectionOwnership(t *testing.T, plan RunPlan) {
	t.Helper()
	child, err := plan.Unit(otherLateLifecycle)
	if err != nil {
		t.Fatal(err)
	}
	const entry = "TestOwnedNumericTimerInspection"
	if unitRequires(child, entry) || !unitDefers(child, entry) {
		t.Fatal("parent-owned inspection entry was credited as a standalone proof")
	}
	parent, err := plan.Unit("hitl-releasee2e-golden")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"TestGoldenNumericDataScatterParkRestartBothStores", "TestGoldenNumericDataScatterParkRefusalBothStores"} {
		if !unitRequires(parent, name) || unitDefers(parent, name) || !slices.Equal(parent.RequiredChildren[name], []string{"sqlite", "postgres"}) {
			t.Fatalf("numeric lifecycle parent %s lost required execution", name)
		}
	}
	unknown := TestRoot{Package: "github.com/division-sh/swarm/internal/serveapp", Name: entry + "Standalone"}
	if reason, _ := deferredRootReason(child, unknown, plan.BuildContext); reason != "" {
		t.Fatal("inspection entry classification became an open-ended exclusion")
	}
}

func validateLocalBusCoverage(plan RunPlan, inventory RootInventory, pkg string) error {
	entry, ok := inventory.Packages[pkg]
	if !ok || len(entry.Roots) == 0 {
		return fmt.Errorf("local bus inventory is empty or absent: %s", pkg)
	}
	required := make(map[string]int, len(entry.Roots))
	for _, unit := range plan.Units {
		for _, root := range unit.RequiredTests {
			if root.Package == pkg {
				required[root.Name]++
			}
		}
	}
	if len(required) != len(entry.Roots) {
		return fmt.Errorf("local bus requires %d of %d discovered roots", len(required), len(entry.Roots))
	}
	for _, name := range entry.Roots {
		if required[name] != 1 {
			return fmt.Errorf("local bus root %s has %d required owners, want one", name, required[name])
		}
	}
	return nil
}

func unitRequires(unit ProofUnit, name string) bool {
	for _, root := range unit.RequiredTests {
		if root.Name == name {
			return true
		}
	}
	return false
}

func unitDefers(unit ProofUnit, name string) bool {
	for _, root := range unit.DeferredTests {
		if root.Name == name {
			return true
		}
	}
	return false
}

func TestFiniteDeferralDeclarationsNameActiveRoots(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := DiscoverRootInventory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	for pkg, names := range rootDeferralReasons {
		entry, ok := inventory.Packages["github.com/division-sh/swarm/"+pkg]
		if !ok {
			t.Errorf("deferred package %s is absent", pkg)
			continue
		}
		for name, reason := range names {
			if strings.TrimSpace(reason) == "" {
				t.Errorf("deferred root %s.%s has no reason", pkg, name)
			}
			if !slices.Contains(entry.Roots, name) {
				t.Errorf("deferred root %s.%s is not executable", pkg, name)
			}
		}
	}
}

func TestUnixProofOnlyDefersOnWindows(t *testing.T) {
	root := TestRoot{Package: "github.com/division-sh/swarm/cmd/swarm-test-changed", Name: "TestFullSuiteFallbackExecutesCanonicalWrapper"}
	if reason, _ := deferredRootReason(ProofUnit{}, root, BuildContext{GOOS: "linux"}); reason != "" {
		t.Fatalf("Linux proof was deferred: %s", reason)
	}
	if reason, _ := deferredRootReason(ProofUnit{}, root, BuildContext{GOOS: "windows"}); reason == "" {
		t.Fatal("Windows-only skip was not declared")
	}
}

func TestRootDiscoveryRejectsEffectiveGOFLAGS(t *testing.T) {
	t.Setenv("GOFLAGS", "-run=^TestDefinitelyAbsent$")
	_, err := EffectiveBuildContext(context.Background(), ".")
	if err == nil || !strings.Contains(err.Error(), "GOFLAGS") {
		t.Fatalf("effective GOFLAGS = %v", err)
	}
}

func TestFilteredCatalogNewRootFailsBeforeExecution(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	policyFile, err := os.Open(filepath.Join(root, ".github/test-proof-plan.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer policyFile.Close()
	policy, err := LoadPolicy(policyFile)
	if err != nil {
		t.Fatal(err)
	}
	modelFile, err := os.Open(filepath.Join(root, GeneratedWeightModelPath))
	if err != nil {
		t.Fatal(err)
	}
	defer modelFile.Close()
	model, err := LoadWeightModel(modelFile)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := DiscoverRootInventory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	const catalog = "github.com/division-sh/swarm/internal/testcatalog"
	entry := inventory.Packages[catalog]
	entry.Roots = append(entry.Roots, "TestNinthUnmatchedCatalogProof")
	inventory.Packages[catalog] = entry
	packages := make([]string, 0, len(inventory.Packages))
	for pkg := range inventory.Packages {
		packages = append(packages, pkg)
	}
	sort.Strings(packages)
	plan, err := BuildPlan(policy, model, packages, ProfileCore, "adversarial catalog root", "test-head")
	if err != nil {
		t.Fatal(err)
	}
	proofs, err := LoadParityProofs(filepath.Join(root, "internal/apiv1/testdata/public_surface_backend_matrix.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := BindExecution(&plan, inventory, proofs, policy); err == nil || !strings.Contains(err.Error(), "TestNinthUnmatchedCatalogProof") {
		t.Fatalf("ninth filtered catalog root was accepted: %v", err)
	}
}

func TestRootDiscoveryRejectsPersistedGOFLAGS(t *testing.T) {
	t.Setenv("GOENV", filepath.Join(t.TempDir(), "goenv"))
	command := exec.Command("go", "env", "-w", "GOFLAGS=-run=^TestDefinitelyAbsent$")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("persist test selector: %v: %s", err, output)
	}
	_, err := EffectiveBuildContext(context.Background(), ".")
	if err == nil || !strings.Contains(err.Error(), "GOFLAGS") {
		t.Fatalf("persisted GOFLAGS = %v", err)
	}
}

func TestRootCensusExcludesLowercaseHelperNames(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "roots_test.go", `package roots
import "testing"
func TestRun(t *testing.T) {}
func Testhelper(t *testing.T) {}
func FuzzInput(f *testing.F) {}
func Fuzzhelper(f *testing.F) {}
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, decl := range file.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && executableTestRoot(fn) {
			got = append(got, fn.Name.Name)
		}
	}
	if strings.Join(got, ",") != "TestRun,FuzzInput" {
		t.Fatalf("active roots = %v", got)
	}
}

func TestRootDiscoveryMatchesNativeGoExecution(t *testing.T) {
	root := t.TempDir()
	for name, source := range map[string]string{
		"go.mod":   "module example.com/rootprobe\n\ngo 1.24\n",
		"probe.go": "package rootprobe\n",
		"roots_test.go": `package rootprobe
import check "testing"
func TestAliased(t *check.T) {}
func TestUnnamed(*check.T) {}
func testhelper(t *check.T) {}
func Example_documentation() {}
func Example_withOutput() {
 println("ok")
 // Output: ok
}
func Example_emptyOutput() {
 // Output:
}
`,
		"dot_test.go": `package rootprobe
import . "testing"
func TestDot(*T) {}
`,
		"ignored_test.go": `//go:build never
package rootprobe
import "testing"
func TestExcluded(t *testing.T) {}
`,
		"helperonly/helper.go":      "package helperonly\n",
		"helperonly/helper_test.go": "package helperonly\nfunc helper() {}\n",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	command := exec.Command("go", "test", "-list", ".", "-count=1")
	command.Dir = root
	out, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("native Go test list: %v: %s", err, out)
	}
	inventory, err := DiscoverRootInventory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	entry := inventory.Packages["example.com/rootprobe"]
	want := []string{"Example_emptyOutput", "Example_withOutput", "TestAliased", "TestDot", "TestUnnamed"}
	if strings.Join(entry.Roots, ",") != strings.Join(want, ",") {
		t.Fatalf("active roots = %v, want %v", entry.Roots, want)
	}
	for _, name := range want {
		if !strings.Contains(string(out), "\n"+name+"\n") && !strings.HasPrefix(string(out), name+"\n") {
			t.Fatalf("native Go did not list %s: %s", name, out)
		}
	}
	for _, name := range []string{"Example_documentation", "testhelper", "TestExcluded"} {
		if strings.Contains(string(out), name) {
			t.Fatalf("native Go unexpectedly listed %s: %s", name, out)
		}
	}
	if helper := inventory.Packages["example.com/rootprobe/helperonly"]; helper.HasTestFiles || len(helper.Roots) != 0 {
		t.Fatalf("helper-only package requires execution: %+v", helper)
	}
	if err := ValidateGoProofPartition(root, []string{"^(Test|Example)"}); err != nil {
		t.Fatalf("structural partition disagrees with native roots: %v", err)
	}
	if err := ValidateGoProofPartition(root, []string{"^(Test|Example)", "^TestExcluded$"}); err == nil || !strings.Contains(err.Error(), "matches no proof") {
		t.Fatalf("build-excluded test counted in structural partition: %v", err)
	}
}
