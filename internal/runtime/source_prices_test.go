package runtime

import (
	"errors"
	"path/filepath"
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
