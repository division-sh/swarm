package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func TestSourcePricesIncludeLaterConnectedInstances(t *testing.T) {
	repo := pipeline.WorkflowRepoRoot()
	bundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repo, filepath.Join(repo, "examples", "routing", "notify-all-children"), contracts.DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	root, err := bundle.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	source := semanticview.Wrap(bundle)
	cfg := &config.Config{
		LLM:        config.LLMConfig{Backend: selection.BackendOpenAIResponses},
		Extensions: map[string]any{"budget": map[string]any{"system_monthly_cap": 5}},
	}
	fact, err := CompileSourcePrices(cfg, source, root.Admission(), executionposture.Live)
	if err != nil {
		t.Fatal(err)
	}
	ref := root.Admission().Reference()
	for _, scope := range []string{".", "portfolio", "account"} {
		err := fact.Check(ref, scope)
		if failure, ok := failures.As(err); !ok || failure.Failure.Detail.Code != "run_model_price_missing" {
			t.Errorf("%s refused with %v, want the typed price refusal", scope, err)
		}
	}
	budget := map[string]any{"global_monthly_cap": 5}
	check := func(root *contracts.WorkflowContractBundle, scope, affected string, caps []string) {
		t.Helper()
		rooted, err := root.RootedSource()
		if err != nil {
			t.Fatal(err)
		}
		scoped := &config.Config{LLM: cfg.LLM, Extensions: map[string]any{"budget": budget}}
		fact, err := CompileSourcePrices(scoped, semanticview.Wrap(root), rooted.Admission(), executionposture.Live)
		if err != nil {
			t.Fatal(err)
		}
		err = fact.Check(rooted.Admission().Reference(), scope)
		if caps == nil {
			if err != nil {
				t.Fatalf("%s: no applicable cap should require a price: %v", scope, err)
			}
			return
		}
		failure, ok := failures.As(err)
		if !ok || failure.Failure.Detail.Code != "run_model_price_missing" {
			t.Fatalf("%s: wrong price result: %v", scope, err)
		}
		detail := failure.Failure.Detail.Attributes
		if detail["flow"] != affected || detail["provider"] != "openai" || detail["model"] != "gpt-5.4" ||
			detail["setting"] != "budget.model_prices.openai.gpt-5.4" || !reflect.DeepEqual(detail["caps"], caps) {
			t.Fatalf("%s: wrong price diagnostic: %+v, want flow %s and caps %v", scope, detail, affected, caps)
		}
	}
	check(bundle, ".", "", nil)
	budget["per_entity_monthly_cap"] = 5
	check(bundle, ".", "account", []string{"budget.per_entity_monthly_cap"})
	budget["system_monthly_cap"] = 5
	check(bundle, ".", "account", []string{"budget.per_entity_monthly_cap", "budget.system_monthly_cap"})
	delete(budget, "system_monthly_cap")
	delete(budget, "per_entity_monthly_cap")
	mixed := t.TempDir()
	if err := os.CopyFS(mixed, os.DirFS(filepath.Join(repo, "examples", "routing", "notify-all-children"))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mixed, "portfolio", "agents.yaml"), []byte("observer:\n  intent: {inline: Observe and report.}\n  model: regular\n  subscriptions: [account.registered]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	mixedBundle, err := contracts.LoadWorkflowContractBundleWithOverrides(repo, mixed, contracts.DefaultPlatformSpecFile(repo))
	if err != nil {
		t.Fatal(err)
	}
	check(mixedBundle, ".", "portfolio", []string{"budget.global_monthly_cap"})
	check(mixedBundle, "account", "", nil)
	budget["per_entity_monthly_cap"] = 5
	check(mixedBundle, "portfolio", "portfolio", []string{"budget.global_monthly_cap", "budget.per_entity_monthly_cap"})
	if err := fact.ForRun("one", ".").Check("two", ref, "."); !errors.Is(err, runlifecycle.ErrSourcePriceFactMissing) {
		t.Fatalf("foreign run received %v, want missing fact", err)
	}
	for _, row := range []struct {
		cfg     *config.Config
		posture executionposture.Posture
	}{
		{cfg, executionposture.MockOnly},
		{&config.Config{}, executionposture.Live},
	} {
		allowed, err := CompileSourcePrices(row.cfg, source, root.Admission(), row.posture)
		if err != nil {
			t.Fatal(err)
		}
		if err := allowed.Check(ref, "."); err != nil {
			t.Fatal(err)
		}
	}
}
