package cataloge2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/runcontrol"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/internal/testcatalog"
)

func r3RuntimeFixture(t *testing.T) testcatalog.Fixture {
	t.Helper()
	return testcatalog.Fixture{Name: "policy-rules", RelativePath: "examples/routing/policy-rules", Root: filepath.Join(repoRootFromCatalogE2E(t), "examples/routing/policy-rules")}
}

func assertR3RuntimeOutput(t *testing.T, h *runtimeHarness, run, event string, count int) {
	t.Helper()
	rows, err := h.db.QueryContext(context.WithoutCancel(catalogRunContext(h, run)), `SELECT payload FROM events WHERE run_id=$1 AND event_name=$2`, run, event)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	observed := 0
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var payload map[string]any
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatal(err)
		}
		if payload["proof"] != "business" || payload["limit"] != float64(3) {
			t.Fatalf("literal user object changed through execution: %s", raw)
		}
		observed++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if observed != count {
		t.Fatalf("%s %s count=%d want=%d", run, event, observed, count)
	}
}

func TestR3RulesNormalActorMachineRestartReplayBothStores(t *testing.T) {
	fixture := r3RuntimeFixture(t)
	transcript := buildCatalogExecutionTranscript(t, fixture)
	loadYAML(t, filepath.Join(fixture.Root, "tests/fixtures.yaml"), &transcript.agentFixtures)
	transcript.frozen = catalogTranscriptBytes(t, transcript)
	for _, backend := range []catalogRuntimeBackend{catalogBackendSQLite, catalogBackendPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			h, baseline := executeCatalogTranscript(t, fixture, backend, transcript)
			assertR3RuntimeOutput(t, h, catalogRuntimeRunID, "work.accepted", 1)
			reopenCatalogTranscript(t, fixture, transcript, h, baseline)
			_, replay := executeCatalogTranscript(t, fixture, backend, transcript)
			if string(replay.projection) != string(baseline.projection) {
				t.Fatal("fresh retained transcript replay diverged")
			}
		})
	}
}

func TestR3RulesSelectedActorMachineBothStores(t *testing.T) {
	fixture := r3RuntimeFixture(t)
	for _, backend := range []catalogRuntimeBackend{catalogBackendSQLite, catalogBackendPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			h := newLiveForkCatalogHarness(t, fixture.Root, backend)
			h.seedInitialState(pipeline.FlowInstanceEntityID(catalogRuntimeRunID))
			ctx := worklifetime.WithOccurrence(catalogRunContext(h, catalogRuntimeRunID), h.rt.WorkOccurrence())
			if _, err := runScopedCatalogStore(t, h).PauseRunControlOutcome(ctx, runcontrol.TransitionRequest{RunID: catalogRuntimeRunID, Reason: "retained rules proof", ControlledBy: "cataloge2e"}); err != nil {
				t.Fatal(err)
			}
			if err := h.publishRuntimeEventResultForStep(catalogTriggerStep{Event: "work.requested", Payload: map[string]any{"left": 1, "right": 1}}, 10*time.Second, true); err != nil {
				t.Fatal(err)
			}
			point, err := h.readRunNamedEventIdentity(ctx, catalogRuntimeRunID, "work.requested")
			if err != nil {
				t.Fatal(err)
			}
			var artifact interface {
				storetest.RootedDataCatalogStore
				runforkexecution.SourceArtifactSelectedContractSourceStore
				runforkexecution.SelectedContractForkLifecycle
			} = h.pg
			if h.sqlite != nil {
				artifact = h.sqlite
			}
			loader, selection, loaded := selectedContractForkFixtureSelection(t, ctx, repoRootFromCatalogE2E(t), fixture.Root, artifact)
			cfg := testRuntimeConfig()
			cfg.LLM.Backend = "anthropic"
			observed := &rulesOwedDescendantCut{SelectedContractForkLifecycle: artifact, selected: artifact, cut: make(chan error, 1)}
			result, err := executeCatalogLiveFork(t, h, ctx, runforkexecution.SelectedContractExecutionRequest{
				SourceRunID: catalogRuntimeRunID, At: point,
				ExpectedBundleHash: loaded.SourceArtifactFact.BundleHash(), SourceArtifactFact: loaded.SourceArtifactFact,
				Owner: selectedContractExecutionOwnerForCatalogHarness(t, h, observed), SourceLoader: loader, ContractSelection: selection,
				AgentRuntime: selectedContractAgentRuntimeOptionsForCatalogHarness(h, cfg),
			})
			if err != nil {
				t.Fatal(err)
			}
			if !result.Activation.Activated || result.ExecutedEventCount != 1 || len(result.ForkEvents) != 1 {
				t.Errorf("selected chronology: activated=%t immediate count=%d first events=%v", result.Activation.Activated, result.ExecutedEventCount, result.ForkEvents)
			}
			wait, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			select {
			case cutErr := <-observed.cut:
				if cutErr != nil {
					t.Fatal(cutErr)
				}
			case <-wait.Done():
				t.Fatal("selected rules fork never reached the native handoff")
			}
			if observed, err := observeCatalogSelectedExecution(t, h, result.Materialization.ForkRunID); err != nil || observed.ExecutedEventCount != 1 || len(observed.ForkEvents) != 1 || !slices.Equal(observed.ForkEvents, result.ForkEvents) {
				t.Fatalf("retained chronology=%+v error=%v", observed, err)
			}
			assertR3RuntimeOutput(t, h, result.Materialization.ForkRunID, "work.accepted", 1)
			assertR3RuntimeOutput(t, h, catalogRuntimeRunID, "work.accepted", 0)
			var pending int
			if err := h.db.QueryRowContext(ctx, `SELECT count(*) FROM event_deliveries WHERE run_id=$1 AND event_id=$2 AND subscriber_type='agent' AND subscriber_id='review-agent' AND status='pending'`, catalogRuntimeRunID, point).Scan(&pending); err != nil {
				t.Fatal(err)
			}
			if pending != 1 {
				t.Fatalf("fork mutated source delivery: %d", pending)
			}
		})
	}
}

type rulesOwedDescendantCut struct {
	runforkexecution.SelectedContractForkLifecycle
	selected any
	cut      chan error
}

func (p *rulesOwedDescendantCut) FinishActivatedSelectedFork(ctx context.Context, authority effects.Authority, grant startupownership.GenerationGrant, cut runfork.SelectedLiveOwedCut, source semanticview.Source) (bool, error) {
	observation := p.observe(ctx, authority, cut)
	acknowledged, err := p.SelectedContractForkLifecycle.FinishActivatedSelectedFork(ctx, authority, grant, cut, source)
	p.cut <- errors.Join(observation, err)
	return acknowledged, err
}

func (p *rulesOwedDescendantCut) observe(ctx context.Context, authority effects.Authority, cut runfork.SelectedLiveOwedCut) error {
	runID := authority.SelectedFork.ForkRunID
	eventID, err := storetest.ReadRunNamedEventIdentityStorage(ctx, p.selected, runID, "work.accepted")
	if err != nil {
		return err
	}
	event, found, err := storetest.ReadCanonicalEventRecord(ctx, p.selected, eventID)
	if err != nil || !found || event.RunID() != runID || event.ParentEventID() == "" {
		return fmt.Errorf("missing exact descendant: %s %v", eventID, err)
	}
	receipt, err := storetest.ReadExactPipelineReceiptOutcomeReason(ctx, p.selected, eventID)
	if err != nil || receipt.Outcome != "success" {
		return fmt.Errorf("descendant lacks its committed pipeline receipt: %+v %v", receipt, err)
	}
	rows, err := storetest.ReadReceiverDeliveryStorage(ctx, p.selected, runID)
	if err != nil {
		return err
	}
	closed := false
	for _, row := range rows {
		if row.EventID == eventID {
			return fmt.Errorf("descendant has durable receiver: %+v", row)
		}
		if row.EventID == event.ParentEventID() && row.Status == "delivered" {
			attempts, err := storetest.ReadDeliveryAttemptDiagnosticRows(ctx, p.selected, row.DeliveryID)
			if err != nil {
				return err
			}
			closed = closed || slices.ContainsFunc(attempts, func(row storetest.DeliveryAttemptDiagnosticRow) bool { return row.Closure == "settled" })
		}
	}
	anchors, err := p.ReadSelectedOwedAnchors(ctx, authority, cut)
	if err != nil || !closed || !slices.Contains(anchors, event.ParentEventID()) {
		return fmt.Errorf("descendant has no closed owed parent: event=%s parent=%s closed=%t %v", eventID, event.ParentEventID(), closed, err)
	}
	if !slices.Contains(anchors, eventID) {
		return fmt.Errorf("receiver-less descendant has no positive membership: event=%s parent=%s", eventID, event.ParentEventID())
	}
	return nil
}

func TestR3RulesUnequalMachineBothStores(t *testing.T) {
	fixture := r3RuntimeFixture(t)
	for _, backend := range []catalogRuntimeBackend{catalogBackendSQLite, catalogBackendPostgres} {
		t.Run(string(backend), func(t *testing.T) {
			h := newRuntimeHarnessForBackend(t, fixture.Root, backend, true)
			h.seedInitialState(pipeline.FlowInstanceEntityID(catalogRuntimeRunID))
			right := 2
			h.llm.mu.Lock()
			h.llm.agentEventFlow["review-agent"] = []scriptedAgentFixtureStep{{On: "work.requested", Emits: []agentFixtureEmit{{Event: "review.reported", Payload: map[string]any{"left": 1, "right": right}}}}}
			h.llm.mu.Unlock()
			_ = h.publishRuntimeEventResultForStep(catalogTriggerStep{Event: "work.requested", Payload: map[string]any{"left": 1, "right": right}}, 10*time.Second, true)
			h.waitForCatalogStoreQuiescence(10 * time.Second)
			assertR3RuntimeOutput(t, h, catalogRuntimeRunID, "work.accepted", 0)
			assertR3RuntimeOutput(t, h, catalogRuntimeRunID, "work.rejected", 1)
		})
	}
}
