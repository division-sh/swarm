package runlifecycle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

var ErrSourcePriceFactMissing = errors.New("run creation requires the price fact of its selected source")

// MissingModelPrice is a safe operator diagnostic, not tariff or attempt evidence.
type MissingModelPrice struct {
	Provider string
	Model    string
	Cap      string
	Flow     string
}

type sourcePriceRefusal struct {
	detail string
	cause  error
}

func (e *sourcePriceRefusal) Error() string { return e.detail + ": " + e.cause.Error() }
func (e *sourcePriceRefusal) Unwrap() error { return e.cause }

func SourcePriceRefusalDetail(err error) (string, bool) {
	var refusal *sourcePriceRefusal
	if errors.As(err, &refusal) {
		return refusal.detail, true
	}
	return "", false
}

// SourcePriceFact belongs to one source/config occurrence. A present entry with
// no gaps explicitly allows that flow; an absent entry never stands for no cap.
type SourcePriceFact struct {
	root sourceartifact.RootAdmissionReference
	gaps map[string][]MissingModelPrice
}

type sourcePricesKey struct{}

func WithSourcePrices(ctx context.Context, fact *SourcePriceFact) context.Context {
	return context.WithValue(ctx, sourcePricesKey{}, fact)
}

func SourcePricesFromContext(ctx context.Context) *SourcePriceFact {
	fact, _ := ctx.Value(sourcePricesKey{}).(*SourcePriceFact)
	return fact
}

func NewSourcePriceFact(root sourceartifact.RootAdmissionReference, gaps map[string][]MissingModelPrice) (*SourcePriceFact, error) {
	if err := root.Validate(); err != nil {
		return nil, err
	}
	fact := &SourcePriceFact{root: root, gaps: make(map[string][]MissingModelPrice, len(gaps))}
	for flow, prices := range gaps {
		if err := (LiveRunScope{FlowPath: flow}).Validate(); err != nil {
			return nil, err
		}
		fact.gaps[flow] = slices.Clone(prices)
	}
	return fact, nil
}

func (f *SourcePriceFact) Check(root sourceartifact.RootAdmissionReference, flow string) error {
	if f == nil || f.root != root {
		return ErrSourcePriceFactMissing
	}
	gaps, known := f.gaps[flow]
	if !known {
		return ErrSourcePriceFactMissing
	}
	if len(gaps) == 0 {
		return nil
	}
	gap := gaps[0]
	var caps []string
	for _, row := range gaps {
		if row.Provider == gap.Provider && row.Model == gap.Model && row.Flow == gap.Flow && !slices.Contains(caps, row.Cap) {
			caps = append(caps, row.Cap)
		}
	}
	slices.Sort(caps)
	setting := fmt.Sprintf("budget.model_prices.%s.%s", gap.Provider, gap.Model)
	refusal := runtimefailures.New(runtimefailures.ClassSchemaInvalid, "run_model_price_missing", "run-lifecycle", "create_run", map[string]any{
		"provider": gap.Provider,
		"model":    gap.Model,
		"flow":     gap.Flow,
		"caps":     caps,
		"setting":  setting,
	})
	return &sourcePriceRefusal{
		detail: fmt.Sprintf("flow %s model %s/%s has no price under %s; set %s", gap.Flow, gap.Provider, gap.Model, strings.Join(caps, ", "), setting),
		cause:  refusal,
	}
}

func (f *SourcePriceFact) CheckAll(root sourceartifact.RootAdmissionReference) error {
	if f == nil || f.root != root || len(f.gaps) == 0 {
		return ErrSourcePriceFactMissing
	}
	for _, flow := range slices.Sorted(maps.Keys(f.gaps)) {
		if err := f.Check(root, flow); err != nil {
			return err
		}
	}
	return nil
}

// RunPriceDecision is process-local carriage for a single would-create run.
// Native replay and existing-run results take precedence over reading it.
type RunPriceDecision struct {
	fact *SourcePriceFact
	run  string
	flow string
}

func (f *SourcePriceFact) ForRun(run, flow string) RunPriceDecision {
	return RunPriceDecision{fact: f, run: run, flow: flow}
}

func (d RunPriceDecision) Check(run string, root sourceartifact.RootAdmissionReference, flow string) error {
	if d.run != run || (flow != "" && d.flow != flow) {
		return ErrSourcePriceFactMissing
	}
	return d.fact.Check(root, d.flow)
}
