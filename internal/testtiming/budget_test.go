package testtiming

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/testplanning"
)

func TestLoadBudgetPolicyValidatesHardOwner(t *testing.T) {
	valid := `
version: 1
hard:
  max_shard_command_seconds: {limit_seconds: 270, justification: measured broad command}
  full_conformance_command_seconds: {limit_seconds: 330, justification: measured catalog command}
`
	if _, err := LoadBudgetPolicy(strings.NewReader(valid)); err != nil {
		t.Fatalf("LoadBudgetPolicy: %v", err)
	}
	if _, err := LoadBudgetPolicy(strings.NewReader(valid + "unknown: true\n")); err == nil || !strings.Contains(err.Error(), "field unknown") {
		t.Fatalf("unknown field error = %v", err)
	}
}

func TestUnitCommandBudgetRequiresReviewedOneLineEvidence(t *testing.T) {
	base := `
version: 1
hard:
  max_shard_command_seconds: {limit_seconds: 270, justification: measured broad command}
  full_conformance_command_seconds: {limit_seconds: 330, justification: measured catalog command}
  unit_command_seconds:
    catalog: {limit_seconds: 400, justification: measured reporter command}
`
	if _, err := LoadBudgetPolicy(strings.NewReader(base)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, policy string
	}{
		{"missing justification", strings.Replace(base, "justification: measured reporter command", "justification: ''", 1)},
		{"nonpositive limit", strings.Replace(base, "limit_seconds: 400", "limit_seconds: 0", 1)},
		{"multiline justification", strings.Replace(base, "justification: measured reporter command", "justification: |\n      measured reporter command", 1)},
		{"unknown field", strings.Replace(base, "limit_seconds: 400", "limit_seconds: 400, invented: true", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadBudgetPolicy(strings.NewReader(tc.policy)); err == nil {
				t.Fatal("invalid unit command budget accepted")
			}
		})
	}
}

func TestCommittedUnitCommandBudgetsAreExactAndDeclared(t *testing.T) {
	budget, proof := committedTimingPolicies(t)
	want := map[string]float64{
		"api-llm-bus-full": 434, "broad-01": 347, "broad-03": 300, "broad-04": 369,
		"catalog-required-verify": 497, "catalog-runtime": 752, "conformance-1": 392, "conformance-2": 572,
		"conformance-2394-core": 414, "conformance-2394-pressure": 325,
		"conformance-2394-reporter": 480, "conformance-2394-reporter-window": 347,
		"contracts-first": 360, "persistence-authority-debt-census": 600,
		"pipeline-activation": 344, "pipeline-rest": 640,
		"runfork-execution-642-s-z": 385, "runfork-execution-rest": 522,
		"serveapp-i-reporter-all-commit": 780, "serveapp-journeys-d-l": 739,
		"serveapp-other": 996, "serveapp-runtime": 800, "store-admission-full": 329,
		"store-runtime-fanout": 384, "store-runtime-full-01": 381, "store-runtime-full-02": 384, "store-runtime-full-03": 404,
		"store-runtime-full-03-i-l": 537, "store-runtime-full-04": 414, "store-runtime-full-05": 385,
		"store-runtime-s-z-rest": 404, "store-runtime-selected": 409,
	}
	if len(budget.Hard.UnitCommandSeconds) != len(want) {
		t.Fatalf("unit command budgets = %v, want only named units", budget.Hard.UnitCommandSeconds)
	}
	if budget.Hard.MaxShardCommandSeconds.LimitSeconds != 240 {
		t.Fatalf("shared broad command budget = %+v, want unchanged 240s", budget.Hard.MaxShardCommandSeconds)
	}
	for _, id := range []string{"catalog-required-verify", "conformance-2394-core", "conformance-2394-pressure"} {
		if proof.Units[id].BudgetClass != "broad" {
			t.Fatalf("%s budget class = %q, want broad", id, proof.Units[id].BudgetClass)
		}
	}
	for id, limit := range want {
		got, ok := budget.Hard.UnitCommandSeconds[id]
		if !ok || got.LimitSeconds != limit || got.Justification == "" {
			t.Fatalf("%s budget = %+v, want %gs and justification", id, got, limit)
		}
		if id == "broad-01" || id == "broad-03" || id == "broad-04" {
			plan := committedBroadBudgetPlan(t, proof)
			unit, err := plan.Unit(id)
			if err != nil || unit.BudgetClass != "broad" {
				t.Fatalf("%s has no generated broad proof owner: %+v, %v", id, unit, err)
			}
		} else if _, ok := proof.Units[id]; !ok {
			t.Fatalf("%s has no declared proof unit", id)
		}
	}
}

func TestCommittedBroadCommandBudgetBoundariesAndIsolation(t *testing.T) {
	budget, proof := committedTimingPolicies(t)
	plan := committedBroadBudgetPlan(t, proof)
	original := budget
	original.Hard.UnitCommandSeconds = make(map[string]CommandBudget)
	for id, value := range budget.Hard.UnitCommandSeconds {
		if id != "broad-03" {
			original.Hard.UnitCommandSeconds[id] = value
		}
	}
	for _, tc := range []struct {
		name                         string
		broadSeconds, siblingSeconds float64
		broadStatus, siblingStatus   BudgetStatus
	}{
		{"at baseline", 300, 451.1, BudgetPass, BudgetPass},
		{"retained primary", 324, 451.1, BudgetPass, BudgetPass},
		{"at ceiling", 390, 451.1, BudgetPass, BudgetPass},
		{"above ceiling", 390.001, 451.1, BudgetFail, BudgetPass},
		{"sibling above its own ceiling", 300, 451.101, BudgetPass, BudgetFail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var evidence []CommandEvidence
			for _, unit := range plan.Units {
				seconds := 10.0
				if unit.ID == "broad-03" {
					seconds = tc.broadSeconds
				} else if unit.ID == "broad-01" {
					seconds = tc.siblingSeconds
				}
				evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, seconds))
			}
			result := EvaluateBudget(budget, EvaluationOptions{Plan: plan, WorkflowRunID: 1, WorkflowAttempt: 1}, evidence)
			prior := EvaluateBudget(original, EvaluationOptions{Plan: plan, WorkflowRunID: 1, WorkflowAttempt: 1}, evidence)
			wantStatus := BudgetPass
			if tc.broadStatus == BudgetFail || tc.siblingStatus == BudgetFail {
				wantStatus = BudgetFail
			}
			if result.Status != wantStatus || len(result.Surfaces) != len(plan.Units) {
				t.Fatalf("result = %+v, want %s and every planned surface", result, wantStatus)
			}
			for i, surface := range result.Surfaces {
				if surface.Surface == "broad-03" {
					if surface.LimitSeconds != 300 || surface.BufferedCeilingSeconds != 390 || surface.Status != tc.broadStatus {
						t.Fatalf("surface = %+v, want 300s/390s and %s", surface, tc.broadStatus)
					}
				} else if !reflect.DeepEqual(surface, prior.Surfaces[i]) {
					t.Fatalf("unrelated surface changed: %+v, prior %+v", surface, prior.Surfaces[i])
				}
			}
		})
	}
}

func TestStoreRuntimeIToLBudgetBoundariesAndIsolation(t *testing.T) {
	budget, proof := committedTimingPolicies(t)
	plan := committedBroadBudgetPlan(t, proof)
	const id = "store-runtime-full-03-i-l"
	original := budget
	original.Hard.UnitCommandSeconds = make(map[string]CommandBudget)
	for name, value := range budget.Hard.UnitCommandSeconds {
		if name != id {
			original.Hard.UnitCommandSeconds[name] = value
		}
	}
	for _, tc := range []struct {
		name                    string
		seconds, siblingSeconds float64
		status                  BudgetStatus
	}{
		{"retained primary", 325, 538.2, BudgetPass},
		{"at baseline", 537, 538.2, BudgetPass},
		{"at ceiling", 698.1, 538.2, BudgetPass},
		{"above ceiling", 698.101, 538.2, BudgetFail},
		{"sibling above its own ceiling", 537, 538.201, BudgetFail},
	} {
		for _, advisory := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/advisory=%t", tc.name, advisory), func(t *testing.T) {
				var evidence []CommandEvidence
				for _, unit := range plan.Units {
					seconds := 10.0
					if unit.ID == id {
						seconds = tc.seconds
					} else if unit.ID == "store-runtime-full-04" {
						seconds = tc.siblingSeconds
					}
					evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, seconds))
				}
				opts := EvaluationOptions{Plan: plan, WorkflowRunID: 1, WorkflowAttempt: 1, AdvisoryTiming: advisory}
				result, prior := EvaluateBudget(budget, opts, evidence), EvaluateBudget(original, opts, evidence)
				want := tc.status
				if advisory && want == BudgetFail {
					want = BudgetWarn
				}
				if result.Status != want || len(result.Surfaces) != len(plan.Units) {
					t.Fatalf("result = %+v, want %s and every planned surface", result, want)
				}
				found := false
				for i, surface := range result.Surfaces {
					if surface.Surface == id {
						found = true
						if surface.LimitSeconds != 537 || surface.BufferedCeilingSeconds != 698.1 || surface.PrimarySeconds == nil || *surface.PrimarySeconds != tc.seconds {
							t.Fatalf("surface = %+v, want 537s/698.1s and unchanged primary", surface)
						}
					} else if !reflect.DeepEqual(surface, prior.Surfaces[i]) {
						t.Fatalf("unrelated surface changed: %+v, prior %+v", surface, prior.Surfaces[i])
					}
				}
				if !found {
					t.Fatal("budget evaluation omitted the isolated unit")
				}
			})
		}
	}
}

func TestPersistenceAuthorityCensusBudgetIsIsolated(t *testing.T) {
	budget, proof := committedTimingPolicies(t)
	plan := committedBroadBudgetPlan(t, proof)
	const id = "persistence-authority-debt-census"
	wantJustification := "Reviewed #2535 disposition: run 38284182093 at 628a21e74 measured 636s; run 38238632747 at 5182245ed measured 371s; source trees differ and cause is unisolated; use a 600s baseline/780s ceiling with the fixed 30% buffer and unchanged sibling budgets; above 780s split the census job rather than raise again."
	if budget.Hard.UnitCommandSeconds[id].Justification != wantJustification {
		t.Fatal("census budget lost its exact measured disposition")
	}
	if got := budget.Hard.UnitCommandSeconds["store-admission-full"].LimitSeconds; got != 329 {
		t.Fatalf("admission baseline = %g, want independent 329s", got)
	}
	for _, test := range []struct {
		name                string
		census, admission   float64
		censusStatus, other BudgetStatus
	}{
		{"observed-root", 446.06, 240, BudgetPass, BudgetPass},
		{"observed-nightly", 371, 240, BudgetPass, BudgetPass},
		{"observed-push", 636, 240, BudgetPass, BudgetPass},
		{"baseline", 600, 240, BudgetPass, BudgetPass},
		{"census-ceiling", 780, 427.7, BudgetPass, BudgetPass},
		{"census-overrun", 780.001, 240, BudgetFail, BudgetPass},
		{"admission-overrun", 600, 427.701, BudgetPass, BudgetFail},
	} {
		t.Run(test.name, func(t *testing.T) {
			var evidence []CommandEvidence
			for _, unit := range plan.Units {
				seconds := 10.0
				if unit.ID == id {
					seconds = test.census
				} else if unit.ID == "store-admission-full" {
					seconds = test.admission
				}
				evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, seconds))
			}
			result := EvaluateBudget(budget, EvaluationOptions{Plan: plan, WorkflowRunID: 1, WorkflowAttempt: 1}, evidence)
			found := 0
			for _, surface := range result.Surfaces {
				switch surface.Surface {
				case id:
					found++
					if surface.Status != test.censusStatus || surface.LimitSeconds != 600 || surface.BufferedCeilingSeconds != 780 {
						t.Fatalf("census budget changed: %+v", surface)
					}
				case "store-admission-full":
					found++
					if surface.Status != test.other || surface.LimitSeconds != 329 || surface.BufferedCeilingSeconds != 427.7 {
						t.Fatalf("admission budget changed: %+v", surface)
					}
				}
			}
			if found != 2 {
				t.Fatal("budget evaluation omitted an isolated unit")
			}
		})
	}
}

func committedBroadBudgetPlan(t *testing.T, proof testplanning.Policy) testplanning.RunPlan {
	t.Helper()
	packages := []string{
		"github.com/division-sh/swarm/internal/testchanged",
		"github.com/division-sh/swarm/internal/dashboard/server",
		"github.com/division-sh/swarm/internal/runtime/manager",
		"github.com/division-sh/swarm/internal/testtiming",
	}
	weights := make(map[string]float64, len(packages))
	for _, pkg := range packages {
		weights[pkg] = proof.Planning.TargetSeconds
	}
	packages = append(packages, proof.SpecialPackages...)
	plan, err := testplanning.BuildPlan(proof, testplanning.WeightModel{
		Version: testplanning.WeightModelVersion, SourceRunID: "broad budget isolation", Packages: weights,
	}, packages, testplanning.ProfileLifecycle, "broad budget isolation", "head")
	if err != nil {
		t.Fatal(err)
	}
	bindTimingFixtureBuild(t, &plan)
	return plan
}

func TestCommittedCLICommandBudgetBoundariesAndIsolation(t *testing.T) {
	budget, proof := committedTimingPolicies(t)
	packages := append([]string{"github.com/division-sh/swarm/internal/events"}, proof.SpecialPackages...)
	plan, err := testplanning.BuildPlan(proof, testplanning.WeightModel{
		Version: testplanning.WeightModelVersion, SourceRunID: "CLI budget isolation", Packages: map[string]float64{},
	}, packages, testplanning.ProfileLifecycle, "CLI budget isolation", "head")
	if err != nil {
		t.Fatal(err)
	}
	bindTimingFixtureBuild(t, &plan)
	for _, tc := range []struct {
		name                       string
		cliSeconds, siblingSeconds float64
		cliStatus, siblingStatus   BudgetStatus
		cliWarning                 bool
	}{
		{"below baseline", 496, 451.1, BudgetPass, BudgetPass, false},
		{"at baseline", 497, 451.1, BudgetPass, BudgetPass, false},
		{"above baseline", 497.001, 451.1, BudgetPass, BudgetPass, true},
		{"retained master duration", 374, 451.1, BudgetPass, BudgetPass, false},
		{"at ceiling", 646.1, 451.1, BudgetPass, BudgetPass, true},
		{"above ceiling", 646.101, 451.1, BudgetFail, BudgetPass, false},
		{"sibling above its own ceiling", 496, 451.101, BudgetPass, BudgetFail, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var evidence []CommandEvidence
			for _, unit := range plan.Units {
				seconds := 10.0
				if unit.ID == "catalog-required-verify" {
					seconds = tc.cliSeconds
				} else if unit.ID == "broad-01" {
					seconds = tc.siblingSeconds
				}
				evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, seconds))
			}
			result := EvaluateBudget(budget, EvaluationOptions{Plan: plan, WorkflowRunID: 1, WorkflowAttempt: 1}, evidence)
			wantStatus := BudgetPass
			if tc.cliStatus == BudgetFail || tc.siblingStatus == BudgetFail {
				wantStatus = BudgetFail
			}
			if result.Status != wantStatus || len(result.Surfaces) != len(plan.Units) {
				t.Fatalf("result = %+v, want %s and every planned surface", result, wantStatus)
			}
			cliFound, siblingFound := false, false
			for _, surface := range result.Surfaces {
				switch surface.Surface {
				case "catalog-required-verify":
					cliFound = true
					if surface.Status != tc.cliStatus || surface.LimitSeconds != 497 || surface.BufferedCeilingSeconds != 646.1 || surface.PrimarySeconds == nil || *surface.PrimarySeconds != tc.cliSeconds || (len(surface.Warnings) > 0) != tc.cliWarning {
						t.Fatalf("CLI surface = %+v, want 497s/646.1s, %s, warning %t", surface, tc.cliStatus, tc.cliWarning)
					}
				case "broad-01":
					siblingFound = true
					if surface.Status != tc.siblingStatus || surface.LimitSeconds != 347 || surface.BufferedCeilingSeconds != 451.1 || surface.PrimarySeconds == nil || *surface.PrimarySeconds != tc.siblingSeconds {
						t.Fatalf("broad sibling = %+v, want independent 347s/451.1s and %s", surface, tc.siblingStatus)
					}
				default:
					if surface.Status != BudgetPass {
						t.Fatalf("unrelated surface failed: %+v", surface)
					}
				}
				unit, err := plan.Unit(surface.Surface)
				if err != nil {
					t.Fatal(err)
				}
				if _, named := budget.Hard.UnitCommandSeconds[unit.ID]; unit.BudgetClass == "broad" && !named && (surface.LimitSeconds != 240 || surface.BufferedCeilingSeconds != 312) {
					t.Fatalf("unnamed broad surface changed budget: %+v", surface)
				}
			}
			if !cliFound || !siblingFound {
				t.Fatal("CLI or ordinary broad sibling missing from evaluation")
			}
		})
	}
}

func TestCommandEvidenceRejectsPerformanceConfirmation(t *testing.T) {
	plan := timingTestPlan(t)
	evidence := timingTestEvidence(plan, "broad-01", "confirmation", 10)
	if problems := ValidateCommandEvidence(evidence, plan); len(problems) == 0 {
		t.Fatal("removed performance confirmation was accepted")
	}
	evidence.Attempt = AttemptPrimary
	evidence.PlanDigest = "wrong"
	if problems := ValidateCommandEvidence(evidence, plan); !strings.Contains(strings.Join(problems, ";"), "plan_digest") {
		t.Fatalf("wrong-plan problems = %v", problems)
	}
}

func TestCommandEvidenceRequiresBoundCurrentPlan(t *testing.T) {
	for _, field := range []string{"unbound", "goos", "goarch", "cgo"} {
		t.Run(field, func(t *testing.T) {
			plan, receipt := rootEvidenceFixture(t)
			if problems := ValidateCommandEvidence(receipt, plan); len(problems) != 0 {
				t.Fatalf("bound complete control refused: %v", problems)
			}
			switch field {
			case "unbound":
				plan.BuildContext = testplanning.BuildContext{}
			case "goos":
				plan.BuildContext.GOOS = ""
			case "goarch":
				plan.BuildContext.GOARCH = ""
			case "cgo":
				plan.BuildContext.CGOEnabled = ""
			}
			receipt.BuildContext = plan.BuildContext
			rebindTimingFixture(t, &plan, &receipt)
			if field == "unbound" {
				if err := plan.Validate(); err != nil {
					t.Fatalf("pre-bind planning should still validate: %v", err)
				}
			}
			for _, problems := range [][]string{ValidateCommandIdentity(receipt, plan), ValidateCommandEvidence(receipt, plan)} {
				if !strings.Contains(strings.Join(problems, " "), "requires a bound plan") {
					t.Fatalf("incomplete current plan passed shared admission: %v", problems)
				}
			}
		})
	}
}

func TestRequiredExecutionRejectsZeroRecordsAndSkippedBackend(t *testing.T) {
	const pkg = "module/served"
	unit := testplanning.ProofUnit{
		SelectedRoots:       []testplanning.TestRoot{{Package: pkg, Name: "TestBoth"}},
		TestBearingPackages: []string{pkg},
		RequiredTests:       []testplanning.RequiredTest{{TestRoot: testplanning.TestRoot{Package: pkg, Name: "TestBoth"}, Children: []string{"sqlite", "postgres"}}},
	}
	for _, tc := range []struct {
		name  string
		tests []TestTiming
		want  string
	}{
		{"zero records", nil, "zero test records"},
		{"missing parent", []TestTiming{{Package: pkg, Test: "TestBoth/sqlite", Result: "pass"}, {Package: pkg, Test: "TestBoth/postgres", Result: "pass"}}, "required proof"},
		{"skipped backend", []TestTiming{{Package: pkg, Test: "TestBoth", Result: "pass"}, {Package: pkg, Test: "TestBoth/sqlite", Result: "pass"}, {Package: pkg, Test: "TestBoth/postgres", Result: "skip"}}, "postgres"},
		{"missing backend", []TestTiming{{Package: pkg, Test: "TestBoth", Result: "pass"}, {Package: pkg, Test: "TestBoth/sqlite", Result: "pass"}}, "postgres"},
		{"complete", []TestTiming{{Package: pkg, Test: "TestBoth", Result: "pass"}, {Package: pkg, Test: "TestBoth/sqlite", Result: "pass"}, {Package: pkg, Test: "TestBoth/postgres", Result: "pass"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			problems := requiredExecutionProblems(unit, Report{Tests: tc.tests})
			if tc.want == "" && len(problems) != 0 || tc.want != "" && !strings.Contains(strings.Join(problems, "; "), tc.want) {
				t.Fatalf("problems = %v, want %q", problems, tc.want)
			}
		})
	}
}

func TestSelectedOrdinaryRootCannotDisappearBehindPackagePass(t *testing.T) {
	const pkg = "module/ordinary"
	unit := testplanning.ProofUnit{
		SelectedRoots:       []testplanning.TestRoot{{Package: pkg, Name: "TestPresent"}, {Package: pkg, Name: "TestMissing"}},
		TestBearingPackages: []string{pkg},
	}
	report := Report{Tests: []TestTiming{{Package: pkg, Test: "TestPresent", Result: "pass"}}}
	if problems := requiredExecutionProblems(unit, report); !strings.Contains(strings.Join(problems, "; "), "TestMissing has no terminal test record") {
		t.Fatalf("missing selected root accepted: %v", problems)
	}
	unit.SelectedRoots = unit.SelectedRoots[:1]
	unit.SelectedRoots[0].Name = "TestPresent"
	if problems := requiredExecutionProblems(unit, report); len(problems) != 0 {
		t.Fatalf("complete ordinary root rejected: %v", problems)
	}
}

func TestBoundOrdinaryRootSkipCannotQualifyCompletion(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	policyFile, err := os.Open(filepath.Join(root, ".github/test-proof-plan.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer policyFile.Close()
	policy, err := testplanning.LoadPolicy(policyFile)
	if err != nil {
		t.Fatal(err)
	}
	modelFile, err := os.Open(filepath.Join(root, testplanning.GeneratedWeightModelPath))
	if err != nil {
		t.Fatal(err)
	}
	defer modelFile.Close()
	model, err := testplanning.LoadWeightModel(modelFile)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := testplanning.DiscoverRootInventory(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	packages := make([]string, 0, len(inventory.Packages))
	for pkg := range inventory.Packages {
		packages = append(packages, pkg)
	}
	sort.Strings(packages)
	plan, err := testplanning.BuildPlan(policy, model, packages, testplanning.ProfileCore, "ordinary skip control", "head")
	if err != nil {
		t.Fatal(err)
	}
	proofs, err := testplanning.LoadParityProofs(filepath.Join(root, "internal/apiv1/testdata/public_surface_backend_matrix.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := testplanning.BindExecution(&plan, inventory, proofs, policy); err != nil {
		t.Fatal(err)
	}
	for _, venue := range []string{testplanning.VenueLocal, testplanning.VenueCI} {
		for _, profile := range []string{testplanning.ProfileCore, testplanning.ProfileLifecycle, testplanning.ProfileFull} {
			bound, err := testplanning.BuildPlan(policy, model, packages, profile, "executable admission census", "head", testplanning.BuildOptions{Venue: venue})
			if err != nil {
				t.Fatal(err)
			}
			if err := testplanning.BindExecution(&bound, inventory, proofs, policy); err != nil {
				t.Fatal(err)
			}
			if problems := commandPlanProblems(bound); len(problems) != 0 {
				t.Fatalf("native %s/%s plan refused: %v", venue, profile, problems)
			}
			selected, required := 0, 0
			for _, unit := range bound.Units {
				selected += len(unit.SelectedRoots)
				required += len(unit.RequiredTests)
			}
			t.Logf("native %s/%s: units=%d selected=%d required=%d; executable admission PASS", venue, profile, len(bound.Units), selected, required)
		}
	}
	var unit testplanning.ProofUnit
	for _, candidate := range plan.Units {
		if slices.Contains(candidate.Packages, "github.com/division-sh/swarm/cmd/swarm-test") {
			unit = candidate
		}
	}
	_, err = plan.Unit(unit.ID)
	if err != nil {
		t.Fatal(err)
	}
	evidence := timingTestEvidence(plan, unit.ID, AttemptPrimary, 1)
	evidence.BuildContext = plan.BuildContext
	evidence.WorkloadProfile = unit.WorkloadProfile
	evidence.ExecutionTier = unit.ExecutionTier
	const skipped = "TestParseTestArgs"
	found := false
	for i, row := range evidence.Report.Tests {
		if row.Test == skipped && row.Package == "github.com/division-sh/swarm/cmd/swarm-test" {
			evidence.Report.Tests[i].Result = "skip"
			found = true
		}
	}
	if !found {
		t.Fatal("broad unit does not select the ordinary root")
	}
	evidence.Report.Summary.Tests = len(evidence.Report.Tests)
	evidence.Report.Summary.SkippedTests = 1
	if problems := ValidateCommandEvidence(evidence, plan); !strings.Contains(strings.Join(problems, "; "), skipped+" = \"skip\", want pass") {
		t.Fatalf("bound ordinary SKIP %s accepted: %v", skipped, problems)
	}
}

func TestEvaluateBudgetRequiresEveryPlanUnitExactlyOnce(t *testing.T) {
	plan := timingTestPlan(t)
	policy := timingTestPolicy()
	complete := make([]CommandEvidence, 0, len(plan.Units))
	for _, unit := range plan.Units {
		complete = append(complete, timingTestEvidence(plan, unit.ID, AttemptPrimary, 10))
	}
	opts := EvaluationOptions{Plan: plan, HistoricalWeights: map[string]float64{"module/a": 1, "module/catalog": 1}}
	if got := EvaluateBudget(policy, opts, complete).Status; got != BudgetPass {
		t.Fatalf("complete status = %s, want PASS", got)
	}
	tests := []struct {
		name string
		edit func([]CommandEvidence) []CommandEvidence
	}{
		{name: "missing", edit: func(values []CommandEvidence) []CommandEvidence { return values[:1] }},
		{name: "duplicate", edit: func(values []CommandEvidence) []CommandEvidence { return append(values, values[0]) }},
		{name: "undeclared", edit: func(values []CommandEvidence) []CommandEvidence { values[0].UnitID = "other"; return values }},
		{name: "wrong profile", edit: func(values []CommandEvidence) []CommandEvidence { values[0].Profile = "other"; return values }},
		{name: "wrong environment", edit: func(values []CommandEvidence) []CommandEvidence { values[0].EnvironmentID = "other"; return values }},
		{name: "wrong packages", edit: func(values []CommandEvidence) []CommandEvidence {
			values[0].Packages = []string{"other"}
			return values
		}},
		{name: "wrong head", edit: func(values []CommandEvidence) []CommandEvidence { values[0].HeadSHA = "other"; return values }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := append([]CommandEvidence(nil), complete...)
			if got := EvaluateBudget(policy, opts, tt.edit(values)).Status; got != BudgetIncomplete {
				t.Fatalf("status = %s, want INCOMPLETE", got)
			}
		})
	}
}

func TestEvaluateBudgetReportsOverrunWithoutRepeatingWork(t *testing.T) {
	plan := timingTestPlan(t)
	policy := timingTestPolicy()
	values := make([]CommandEvidence, 0, len(plan.Units)+1)
	for _, unit := range plan.Units {
		elapsed := 10.0
		if unit.ID == "broad-01" {
			elapsed = 352
		}
		values = append(values, timingTestEvidence(plan, unit.ID, AttemptPrimary, elapsed))
	}
	result := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, values)
	if result.Status != BudgetFail {
		t.Fatalf("status = %s, want FAIL: %+v", result.Status, result)
	}
	for _, surface := range result.Surfaces {
		if surface.Surface != "broad-01" && surface.Status != BudgetPass {
			t.Fatalf("unrelated unit %s failed despite being within budget", surface.Surface)
		}
	}
}

func TestUnitCommandBudgetDoesNotRelaxSiblingClass(t *testing.T) {
	plan := timingTestPlan(t)
	policy := timingTestPolicy()
	policy.Hard.UnitCommandSeconds = map[string]CommandBudget{
		"catalog": {LimitSeconds: 400, Justification: "measured catalog command"},
	}
	values := make([]CommandEvidence, 0, len(plan.Units))
	for _, unit := range plan.Units {
		elapsed := 352.0
		if unit.ID == "catalog" {
			elapsed = 390
		}
		values = append(values, timingTestEvidence(plan, unit.ID, AttemptPrimary, elapsed))
	}
	result := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, values)
	if result.Status != BudgetFail {
		t.Fatalf("status = %s, want broad sibling overrun", result.Status)
	}
	for _, surface := range result.Surfaces {
		switch surface.Surface {
		case "catalog":
			if surface.Status != BudgetPass || surface.LimitSeconds != 400 {
				t.Fatalf("overridden catalog = %+v", surface)
			}
		case "broad-01":
			if surface.Status != BudgetFail || surface.LimitSeconds != 270 {
				t.Fatalf("unrelated broad unit = %+v", surface)
			}
		}
	}
}

func TestCommandBudgetBufferBoundariesAndVisibleWarning(t *testing.T) {
	plan := timingTestPlan(t)
	for _, tc := range []struct {
		name        string
		baseline    float64
		elapsed     float64
		ceiling     float64
		wantStatus  BudgetStatus
		wantWarning bool
	}{
		{name: "below 240 baseline", baseline: 240, elapsed: 239.999, ceiling: 312, wantStatus: BudgetPass},
		{name: "at 240 baseline", baseline: 240, elapsed: 240, ceiling: 312, wantStatus: BudgetPass},
		{name: "above 240 baseline", baseline: 240, elapsed: 240.001, ceiling: 312, wantStatus: BudgetPass, wantWarning: true},
		{name: "at 312 ceiling", baseline: 240, elapsed: 312, ceiling: 312, wantStatus: BudgetPass, wantWarning: true},
		{name: "above 312 ceiling", baseline: 240, elapsed: 312.001, ceiling: 312, wantStatus: BudgetFail},
		{name: "at 300 baseline", baseline: 300, elapsed: 300, ceiling: 390, wantStatus: BudgetPass},
		{name: "above 300 baseline", baseline: 300, elapsed: 300.001, ceiling: 390, wantStatus: BudgetPass, wantWarning: true},
		{name: "at 390 ceiling", baseline: 300, elapsed: 390, ceiling: 390, wantStatus: BudgetPass, wantWarning: true},
		{name: "above 390 ceiling", baseline: 300, elapsed: 390.001, ceiling: 390, wantStatus: BudgetFail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := timingTestPolicy()
			if tc.baseline == 300 {
				policy.Hard.MaxShardCommandSeconds.LimitSeconds = 240
				policy.Hard.UnitCommandSeconds = map[string]CommandBudget{"broad-01": {LimitSeconds: 300, Justification: "test named baseline"}}
			} else {
				policy.Hard.MaxShardCommandSeconds.LimitSeconds = tc.baseline
			}
			var evidence []CommandEvidence
			for _, unit := range plan.Units {
				elapsed := 10.0
				if unit.ID == "broad-01" {
					elapsed = tc.elapsed
				}
				evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, elapsed))
			}
			result := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, evidence)
			if result.Status != tc.wantStatus {
				t.Fatalf("status = %s, want %s: %+v", result.Status, tc.wantStatus, result)
			}
			for _, surface := range result.Surfaces {
				if surface.Surface != "broad-01" {
					continue
				}
				if surface.Status != tc.wantStatus || surface.LimitSeconds != tc.baseline || surface.BufferedCeilingSeconds != tc.ceiling || surface.PrimarySeconds == nil || *surface.PrimarySeconds != tc.elapsed {
					t.Fatalf("surface = %+v, want baseline %.3f, ceiling %.3f, elapsed %.3f, status %s", surface, tc.baseline, tc.ceiling, tc.elapsed, tc.wantStatus)
				}
				if (len(surface.Warnings) > 0) != tc.wantWarning {
					t.Fatalf("warnings = %v, want warning %t", surface.Warnings, tc.wantWarning)
				}
				if tc.wantStatus == BudgetFail && !strings.Contains(strings.Join(surface.Problems, "; "), "buffered timing ceiling") {
					t.Fatalf("failure problems = %v, want buffered-ceiling failure", surface.Problems)
				}
			}
			var artifact, summary bytes.Buffer
			if err := WriteBudgetJSON(&artifact, result); err != nil {
				t.Fatal(err)
			}
			if err := WriteBudgetMarkdown(&summary, result); err != nil {
				t.Fatal(err)
			}
			var decoded BudgetResult
			if err := json.Unmarshal(artifact.Bytes(), &decoded); err != nil {
				t.Fatal(err)
			}
			var found bool
			for _, surface := range decoded.Surfaces {
				if surface.Surface == "broad-01" {
					found = surface.LimitSeconds == tc.baseline && surface.BufferedCeilingSeconds == tc.ceiling && surface.PrimarySeconds != nil && *surface.PrimarySeconds == tc.elapsed
				}
			}
			if !found || !strings.Contains(summary.String(), fmt.Sprintf("%.3fs | %.3fs", tc.baseline, tc.ceiling)) {
				t.Fatalf("baseline/ceiling not visible in artifact or summary:\n%s\n%s", artifact.String(), summary.String())
			}
			if strings.Contains(summary.String(), "## Performance Warnings") != tc.wantWarning {
				t.Fatalf("performance warning visibility = %t, want %t:\n%s", strings.Contains(summary.String(), "## Performance Warnings"), tc.wantWarning, summary.String())
			}
		})
	}
}

func TestCommandBudgetBufferDoesNotCompoundOrAdmitInvalidEvidence(t *testing.T) {
	plan := timingTestPlan(t)
	policy := timingTestPolicy()
	policy.Hard.MaxShardCommandSeconds.LimitSeconds = 240
	var evidence []CommandEvidence
	for _, unit := range plan.Units {
		elapsed := 10.0
		if unit.ID == "broad-01" {
			elapsed = 313
		}
		evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, elapsed))
	}
	for i := 0; i < 2; i++ {
		result := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, evidence)
		if result.Status != BudgetFail || policy.Hard.MaxShardCommandSeconds.LimitSeconds != 240 {
			t.Fatalf("evaluation %d compounded or changed baseline: result %+v policy %+v", i, result, policy)
		}
		for _, surface := range result.Surfaces {
			if surface.Surface == "broad-01" && surface.BufferedCeilingSeconds != 312 {
				t.Fatalf("evaluation %d buffered ceiling = %.3f, want 312", i, surface.BufferedCeilingSeconds)
			}
		}
	}
	if got := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, evidence[:1]).Status; got != BudgetIncomplete {
		t.Fatalf("missing evidence status = %s, want INCOMPLETE", got)
	}
	evidence[0].PlanDigest = "invalid"
	if got := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, evidence).Status; got != BudgetIncomplete {
		t.Fatalf("invalid evidence status = %s, want INCOMPLETE", got)
	}
}

func TestCommandBudgetBufferRejectsInvalidBaselines(t *testing.T) {
	plan := timingTestPlan(t)
	var evidence []CommandEvidence
	for _, unit := range plan.Units {
		evidence = append(evidence, timingTestEvidence(plan, unit.ID, AttemptPrimary, 10))
	}
	for _, tc := range []struct {
		name, authored string
		baseline       float64
	}{
		{"zero", "0", 0},
		{"negative", "-1", -1},
		{"NaN", ".nan", math.NaN()},
		{"positive infinity", ".inf", math.Inf(1)},
		{"negative infinity", "-.inf", math.Inf(-1)},
		{"buffer overflow", "1.7976931348623157e308", math.MaxFloat64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authored := fmt.Sprintf("version: 1\nhard:\n  max_shard_command_seconds: {limit_seconds: %s, justification: test baseline}\n  full_conformance_command_seconds: {limit_seconds: 300, justification: test baseline}\n", tc.authored)
			if _, err := LoadBudgetPolicy(strings.NewReader(authored)); err == nil || !strings.Contains(err.Error(), "hard.max_shard_command_seconds.limit_seconds must be a finite positive number") {
				t.Fatalf("policy admission error = %v", err)
			}
			policy := timingTestPolicy()
			policy.Hard.MaxShardCommandSeconds.LimitSeconds = tc.baseline
			result := EvaluateBudget(policy, EvaluationOptions{Plan: plan}, evidence)
			if result.Status != BudgetIncomplete {
				t.Fatalf("invalid baseline status = %s, want INCOMPLETE", result.Status)
			}
			found := false
			for _, surface := range result.Surfaces {
				if surface.Surface != "broad-01" {
					continue
				}
				found = true
				if surface.Status != BudgetIncomplete || len(surface.Problems) != 1 || surface.Problems[0] != "command budget baseline or buffered ceiling is invalid" {
					t.Fatalf("invalid baseline surface = %+v", surface)
				}
			}
			if !found {
				t.Fatal("invalid baseline has no surface result")
			}
		})
	}
}

func TestPackageDiagnosticsConsumeGeneratedWeights(t *testing.T) {
	plan := timingTestPlan(t)
	values := make([]CommandEvidence, 0, len(plan.Units))
	for _, unit := range plan.Units {
		values = append(values, timingTestEvidence(plan, unit.ID, AttemptPrimary, 10))
	}
	result := EvaluateBudget(timingTestPolicy(), EvaluationOptions{
		Plan: plan,
		HistoricalWeights: map[string]float64{
			"module/a":       1,
			"module/catalog": 1,
			"module/stale":   2,
		},
	}, values)
	if len(result.PackageDiagnostics) != 1 || result.PackageDiagnostics[0].Kind != "stale" {
		t.Fatalf("diagnostics = %+v, want one stale generated weight", result.PackageDiagnostics)
	}
	message := result.PackageDiagnostics[0].Message
	if !strings.Contains(message, "outside the selected core plan") || strings.Contains(message, "absent from broad and full") || result.Status != BudgetPass {
		t.Fatalf("out-of-tier diagnostic changed qualification or claims coverage removal: %+v", result)
	}
}

func TestBudgetMarkdownDoesNotAskImplementersToRebalance(t *testing.T) {
	result := BudgetResult{Version: BudgetResultVersion, Status: BudgetIncomplete}
	var out bytes.Buffer
	if err := WriteBudgetMarkdown(&out, result); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "generate-shards") || strings.Contains(out.String(), "shards 6") {
		t.Fatalf("legacy manual remediation survives:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "planner-owned") {
		t.Fatalf("planner remediation missing:\n%s", out.String())
	}
}

func committedTimingPolicies(t *testing.T) (BudgetPolicy, testplanning.Policy) {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	budgetFile, err := os.Open(filepath.Join(root, ".github/test-timing-budgets.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer budgetFile.Close()
	budget, err := LoadBudgetPolicy(budgetFile)
	if err != nil {
		t.Fatal(err)
	}
	proofFile, err := os.Open(filepath.Join(root, ".github/test-proof-plan.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer proofFile.Close()
	proof, err := testplanning.LoadPolicy(proofFile)
	if err != nil {
		t.Fatal(err)
	}
	return budget, proof
}

func timingTestPlan(t *testing.T) testplanning.RunPlan {
	t.Helper()
	policy := testplanning.Policy{
		Version: testplanning.PolicyVersion,
		Module:  "module",
		Planning: testplanning.PlanningPolicy{
			TargetSeconds:         100,
			MaxShards:             2,
			UnknownPackageSeconds: 10,
		},
		SpecialPackages: []string{"module/catalog"},
		Profiles: map[string]testplanning.ProfilePolicy{
			testplanning.ProfileCore:      {CountMode: CountModeOne, EnvironmentID: "env", Units: []string{"catalog"}},
			testplanning.ProfileLifecycle: {CountMode: CountModeOne, EnvironmentID: "env", Units: []string{"catalog"}},
			testplanning.ProfileFull:      {CountMode: CountModeOne, EnvironmentID: "env", Units: []string{"catalog"}},
		},
		Units: map[string]testplanning.UnitPolicy{
			"catalog": {Packages: []string{"module/catalog"}, CountMode: CountModeOne, EnvironmentID: "env", BudgetClass: "full"},
		},
		Projections: map[string]testplanning.ProjectionPolicy{},
	}
	plan, err := testplanning.BuildPlan(policy, testplanning.WeightModel{Version: testplanning.WeightModelVersion, SourceRunID: "run", Packages: map[string]float64{}}, []string{"module/a", "module/catalog"}, testplanning.ProfileCore, "test", "head")
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	bindTimingFixtureBuild(t, &plan)
	return plan
}

func bindTimingFixtureBuild(t *testing.T, plan *testplanning.RunPlan) {
	t.Helper()
	plan.BuildContext = testplanning.BuildContext{GOOS: "linux", GOARCH: "amd64", CGOEnabled: "1", GOVERSION: "go1.25.0"}
	for i := range plan.Units {
		unit := &plan.Units[i]
		unit.SelectedRoots, unit.RequiredTests = nil, nil
		unit.TestBearingPackages = slices.Clone(unit.Packages)
		var names []string
		for name := range unit.RequiredChildren {
			names = append(names, name)
		}
		sort.Strings(names)
		if backend, soak := testplanning.SoakBackend(unit.Run); soak {
			names = []string{testplanning.SoakTest}
			unit.RequiredChildren = map[string][]string{testplanning.SoakTest: {backend}}
		}
		if len(names) == 0 {
			names = []string{"TestTimingFixture_" + strings.NewReplacer("-", "_", ".", "_", "/", "_").Replace(unit.ID)}
		}
		for _, pkg := range unit.Packages {
			for _, name := range names {
				root := testplanning.TestRoot{Package: pkg, Name: name}
				unit.SelectedRoots = append(unit.SelectedRoots, root)
				unit.RequiredTests = append(unit.RequiredTests, testplanning.RequiredTest{TestRoot: root, Children: slices.Clone(unit.RequiredChildren[name])})
			}
		}
	}
	rebindTimingFixture(t, plan, &CommandEvidence{})
}

func timingTestPolicy() BudgetPolicy {
	return BudgetPolicy{
		Version: 1,
		Hard: HardBudgets{
			MaxShardCommandSeconds:        CommandBudget{LimitSeconds: 270, Justification: "test"},
			FullConformanceCommandSeconds: CommandBudget{LimitSeconds: 330, Justification: "test"},
		},
	}
}

func timingTestEvidence(plan testplanning.RunPlan, unitID, attempt string, elapsed float64) CommandEvidence {
	unit, err := plan.Unit(unitID)
	if err != nil {
		panic(err)
	}
	countMode := unit.CountMode
	report := Report{}
	for _, pkg := range unit.Packages {
		report.Packages = append(report.Packages, PackageTiming{Package: pkg, Result: "pass", Elapsed: 1})
		report.Summary.Events++
		report.Summary.Packages++
		report.Summary.PackageElapsedSec++
	}
	for _, required := range unit.RequiredTests {
		report.Tests = append(report.Tests, TestTiming{Package: required.Package, Test: required.Name, Result: "pass", Elapsed: 1})
		for _, child := range required.Children {
			report.Tests = append(report.Tests, TestTiming{Package: required.Package, Test: required.Name + "/" + child, Result: "pass", Elapsed: 1})
		}
	}
	for _, deferred := range unit.DeferredTests {
		report.Tests = append(report.Tests, TestTiming{Package: deferred.Package, Test: deferred.Name, Result: "skip"})
		report.Summary.SkippedTests++
	}
	report.Summary.Tests = len(report.Tests)
	report.Summary.Events += len(report.Tests)
	return CommandEvidence{
		WorkflowRunID:   1,
		WorkflowAttempt: 1,
		Version:         CommandEvidenceVersion,
		PlanDigest:      plan.Digest,
		Profile:         plan.Profile,
		WorkloadProfile: unit.WorkloadProfile,
		ExecutionTier:   unit.ExecutionTier,
		BuildContext:    plan.BuildContext,
		HeadSHA:         plan.HeadSHA,
		UnitID:          unit.ID,
		Surface:         unit.ID,
		Attempt:         attempt,
		ElapsedSeconds:  elapsed,
		Packages:        append([]string(nil), unit.Packages...),
		EnvironmentID:   unit.EnvironmentID,
		CountMode:       countMode,
		Run:             unit.Run,
		Skip:            unit.Skip,
		GoTimeout:       unit.GoTimeout,
		Report:          report,
	}
}
