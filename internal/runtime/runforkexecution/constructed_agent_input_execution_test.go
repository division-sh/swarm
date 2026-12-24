package runforkexecution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/config"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/events/eventtest"

	"github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/activityidentity"
	"github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	"github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/internal/runtime/llm"
	llmselection "github.com/division-sh/swarm/internal/runtime/llm/selection"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkadmission"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/runtime/sessions"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/runtime/testfixtures/canonicalrouting"
	"github.com/division-sh/swarm/tests/support/testutil"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

type constructedInputAgent struct {
	selectedContractForkTestAgent
	observe func(context.Context, events.Event) error
}

type constructedInputRecoverySourceLoader struct {
	SourceArtifactSelectedContractSourceLoader
	target sourceartifact.RootedSource
}

func (l constructedInputRecoverySourceLoader) LoadRunForkSelectedContractSourceForRequest(ctx context.Context, request SelectedContractSourceLoadRequest) (LoadedSelectedContractSource, error) {
	if request.Responsibility.kind == freshSelectedSource {
		fact, err := correlation.NewSourceArtifactFact(l.target.Admission().BundleHash())
		if err != nil {
			return LoadedSelectedContractSource{}, err
		}
		ctx = correlation.WithRootAdmission(correlation.WithSourceArtifactFact(ctx, fact), l.target.Admission())
	}
	return l.SourceArtifactSelectedContractSourceLoader.LoadRunForkSelectedContractSourceForRequest(ctx, request)
}

func (a *constructedInputAgent) OnEvent(ctx context.Context, event events.Event) ([]events.Event, error) {
	if a.observe != nil {
		if err := a.observe(ctx, event); err != nil {
			return nil, err
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.runIDs = append(a.runIDs, event.RunID())
	a.eventIDs = append(a.eventIDs, event.ID())
	return nil, nil
}

// The source headers are explicit constructor fixtures. Selected preparation,
// materialization, delivery, agent admission and settlement execute normally.
func TestSelectedConstructedAgentInputExecutesBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) { proveSelectedConstructedAgentInput(t, backend, false, false) })
		t.Run(backend+"/parent_runtime", func(t *testing.T) {
			var afterRelease func()
			t.Cleanup(func() {
				if afterRelease == nil {
					t.Error("selected child never installed its released-owner control")
					return
				}
				afterRelease()
			})
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{parentRuntime: true, afterRelease: &afterRelease})
		})
	}
}

func TestSelectedContractActivationAllowsFreshForkConversationRows(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{freshConversation: true})
		})
	}
}

func TestSelectedNestedConstructedAgentInputExecutesBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		for _, fields := range []bool{false, true} {
			name := "fieldless"
			if fields {
				name = "field_bearing"
			}
			t.Run(backend+"/"+name, func(t *testing.T) { proveSelectedConstructedAgentInput(t, backend, true, fields) })
			t.Run(backend+"/"+name+"/parent_runtime", func(t *testing.T) {
				proveSelectedConstructedAgentInput(t, backend, true, fields, selectedConstructedInputProof{parentRuntime: true})
			})
		}
	}
}

func TestSelectedHistoricalPredecessorScanBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{scan: true})
		})
	}
}

func TestSelectedConstructedRecoveryKeepsCapturedVersionBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{changedVersionRecovery: true})
		})
		t.Run(backend+"/parent_runtime", func(t *testing.T) {
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{changedVersionRecovery: true, parentRuntime: true})
		})
	}
}

type selectedConstructedInputProof struct {
	scan, changedVersionRecovery bool
	freshConversation            bool
	parentRuntime                bool
	waitLimit                    bool
	afterRelease                 *func()
}

type selectedHistoricalScanProbe struct {
	SelectedContractReplayPersistence
	store    deliverylifecycle.Store
	observed chan<- error
}

var errSelectedHistoricalScanCut = errors.New("selected historical scan component cut")

// Component proof: commit an acknowledged prepared-publication handoff through
// its real owner, then inspect pending eligibility before execution consumes it.
func (p selectedHistoricalScanProbe) CommitSelectedForkEvent(ctx context.Context, req bus.CommitSelectedForkEventRequest) (committed bus.CommittedSelectedForkEvent, err error) {
	defer func() { p.observed <- err }()
	disposition := pipelineobligation.Acknowledged("selected_predecessor_component")
	req.Commit.Disposition = &disposition
	result, err := p.SelectedContractReplayPersistence.CommitSelectedForkEvent(ctx, req)
	if err != nil {
		return result, err
	}
	page, err := p.store.ScanDeliveryContinuations(ctx, req.Commit.DeliveryAuthority, deliverylifecycle.ContinuationCursor{}, 64)
	if err != nil {
		return result, err
	}
	for _, proof := range result.DeliveryHandoffs {
		found := slices.ContainsFunc(page.Items, func(item deliverylifecycle.ContinuationItem) bool {
			return item.DeliveryID == proof.DeliveryID() && item.Disposition == deliverylifecycle.ClaimAcquired && item.Invariant == nil && item.Snapshot.ClaimVersion == 0
		})
		if !found {
			return result, fmt.Errorf("historical pending continuation rejected: delivery=%s page=%+v", proof.DeliveryID(), page)
		}
	}
	if len(result.DeliveryHandoffs) == 0 {
		return result, fmt.Errorf("historical scan proof never reached a durable receiver")
	}
	// Stop this component before ordinary publication dispatch: its initial
	// disposition was already committed, so it must not be settled a second time.
	return result, errSelectedHistoricalScanCut
}

func proveSelectedConstructedAgentInput(t *testing.T, backend string, nested, fields bool, proofs ...selectedConstructedInputProof) {
	t.Helper()
	var proof selectedConstructedInputProof
	if len(proofs) != 0 {
		proof = proofs[0]
	}
	var db *sql.DB
	var selected startupownership.Store
	var owner SelectedContractExecutionOwner
	if backend == "sqlite" {
		s := storetest.StartSQLiteRuntimeStore(t)
		selected, db, owner = s, storetest.Database(s), selectedContractSQLiteExecutionOwnerForTest(t, s)
	} else {
		_, db, _ = testutil.StartPostgres(t)
		s := storetest.AdmitPostgresRuntimeStore(t, db)
		selected, owner = s, selectedContractExecutionOwnerForTest(t, s)
	}
	ctx, repo := runForkTestContext(t), runForkExecutionRepoRoot(t)
	root := canonicalrouting.CopySelectedConstructedAgentInput(t, proof.freshConversation)
	if nested {
		root = canonicalrouting.CopySelectedNestedConstructedAgentInput(t, fields)
	}
	loader := admittedFixtureSelectedContractSourceLoader{RepoRoot: repo, SourceRoot: root}
	loaded, err := loader.LoadRunForkSelectedContractSource(ctx, runfork.RunForkContractSelection{Mode: "selected_contracts"})
	if err != nil {
		t.Fatal(err)
	}
	runID, eventID := uuid.NewString(), uuid.NewString()
	at := time.Unix(1700002200, 0).UTC()
	ctx = correlation.WithRootAdmission(correlation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact), loaded.RootedSource.Admission())
	ctx, err = startupownership.WithProcessMutationAuthority(ctx, selectedContractTestProcessCapability(t, ctx, selected))
	if err != nil {
		t.Fatal(err)
	}
	bundle, _ := semanticview.Bundle(loaded.Source)
	ctx = originalSelectedFixtureContext(t, ctx, any(selected).(startupownership.Store))
	runFixture := storetest.RunFixture{Origin: storetest.ScenarioSetupOrigin(), RunID: runID,
		BundleHash: loaded.SourceArtifactFact.BundleHash(), Artifact: bundle.SourceArtifact, StartedAt: at.Add(-time.Minute)}
	if proof.waitLimit {
		ctx = correlation.WithRootAdmission(ctx, loaded.RootedSource.Admission())
		runFixture.Origin, runFixture.RootAdmission = runlifecycle.DeploymentRunOrigin(), loaded.RootedSource.Admission()
		runFixture.LiveScope = runlifecycle.LiveRunScope{FlowPath: "."}
	}
	storetest.RequireRun(t, ctx, selected.(storetest.RunFixtureStore), runFixture)
	var liveWait func(SelectedContractExecutionRequest)
	if proof.waitLimit {
		liveWait = prepareSelectedModelWait(t, ctx, selected, owner, loaded, runID, eventID)
	}
	payload := []byte(`{}`)
	anchorType := events.EventType("task.assigned")
	if nested {
		payload = []byte(`{"work_id":"one"}`)
		anchorType = "construction.started"
	}
	input := eventtest.OperatorInjectedWithRoutingSource(eventID, anchorType, "operator", "", payload, 0, runID, nil,
		events.EventEnvelope{}, eventtest.RootRoutingSource(runID), at)
	input, err = eventtest.AdmitPayload(input, ".", string(anchorType))
	if err != nil {
		t.Fatal(err)
	}
	rootIdentity := flowidentity.Stored(loaded.Source, ".", runID, runID, runID, "")
	instances := []flowidentity.Instance{rootIdentity}
	var child flowidentity.Instance
	if !nested {
		child, err = flowidentity.KeylessChild(loaded.Source, rootIdentity, "child")
		if err != nil {
			t.Fatal(err)
		}
		instances = append(instances, child)
	} else {
		for _, key := range []string{"one", "two"} {
			parent := flowidentity.Derive(loaded.Source, "templ", key)
			parent.ParentRoute = flowidentity.ParentRoute{FlowID: ".", FlowInstance: runID, EntityID: runID}
			parent.ParentEntityID = runID
			instances = append(instances, parent)
			for _, branch := range []string{"child", "audit"} {
				current := parent
				for _, flow := range []string{"templ/" + branch, "templ/" + branch + "/leaf"} {
					current, err = flowidentity.KeylessChild(loaded.Source, current, flow)
					if err != nil {
						t.Fatal(err)
					}
					instances = append(instances, current)
					if key == "one" && flow == "templ/child/leaf" {
						child = current
					}
				}
			}
		}
	}
	writeCtx := effects.WithExecutionMode(correlation.WithSourceArtifactFact(correlation.WithRunID(ctx, runID), loaded.SourceArtifactFact), input.ExecutionMode())
	var childLife int64
	for _, identity := range instances {
		var constructorInput []string
		constructorEvent := input
		if nested && identity.TemplateID == "templ" {
			constructorInput = []string{string(anchorType)}
			payload, err := json.Marshal(map[string]any{"work_id": identity.InstanceID})
			if err != nil {
				t.Fatal(err)
			}
			constructorEvent = eventtest.OperatorInjectedWithRoutingSource(uuid.NewString(), anchorType, "operator", "", payload, 0, runID, nil,
				events.EventEnvelope{}, eventtest.RootRoutingSource(runID), at)
			constructorEvent, err = eventtest.AdmitPayload(constructorEvent, ".", string(anchorType))
			if err != nil {
				t.Fatal(err)
			}
		}
		command := selectedExecutionSourceFlowCommand(t, writeCtx, loaded, constructorEvent, identity, constructorInput...)
		result, err := selected.(bus.FlowInstanceActivationCommitOwner).CommitFlowInstanceActivation(writeCtx, command)
		if err != nil || !result.Acknowledged || !result.Created {
			t.Fatalf("component source construction: result=%#v err=%v", result, err)
		}
		if identity == child {
			childLife = result.Plan.Instance.Life
		}
	}
	if nested {
		// This fixture anchor carries lineage, not admitted subscriber work.
		acknowledged := pipelineobligation.Acknowledged("construction_fixture_anchor")
		storetest.CommitSemanticEventWithInitialFacts(t, writeCtx, selected, input, nil, pipelineobligation.ScopeDirect, &acknowledged)
		lineage := events.EventLineage{RunID: runID, ParentEventID: input.ID(), ExecutionMode: input.ExecutionMode()}
		routingSource := eventtest.StaticFlowRoutingSource(child.TemplateID, child.InstancePath, child.EntityID)
		publication, err := pinrouting.AdmitPublicationIdentity(child.TemplateID, "work.ready", routingSource)
		if err != nil {
			t.Fatal(err)
		}
		input = eventtest.ChildForProducerWithRoutingSource(uuid.NewString(), publication, eventtest.Producer(events.EventProducerPlatform, "workflow"), "", payload, 1, lineage,
			events.EnvelopeForFlowInstance(events.EnvelopeForEntityID(events.EventEnvelope{}, child.EntityID), child.InstancePath),
			routingSource, at.Add(time.Second))
		input, err = eventtest.AdmitPayload(input, child.TemplateID, "work.ready")
		if err != nil {
			t.Fatal(err)
		}
		eventID = input.ID()
	}
	materialized, err := manager.ConstructedFlowMaterialization(loaded.Source, runID, child)
	wantSourceAgents := 1
	if proof.freshConversation {
		wantSourceAgents = 2
	}
	if err != nil || len(materialized.Agents) != wantSourceAgents {
		t.Fatalf("exact constructed child declaration: plan=%#v err=%v", materialized, err)
	}
	var sourceRoutes []events.DeliveryRoute
	var auditRoutes []events.DeliveryRoute
	for _, blueprint := range materialized.Agents {
		record, err := blueprint.Materialize(runID)
		if err != nil {
			t.Fatal(err)
		}
		route := events.DeliveryRoute{
			Recipient: events.MustAgentDeliveryRecipient(record.Config.ID), AgentIdentity: record.Config.Identity,
			Target: events.MustEntitylessReceiverTarget(events.RouteIdentity{FlowID: child.TemplateID, FlowInstance: child.InstancePath}),
		}
		if proof.freshConversation {
			if childLife <= 0 {
				t.Fatal("fresh conversation source lacks its committed child life")
			}
			route.Context.Life = &events.InstanceLife{RunID: runID, FlowInstance: child.InstancePath, Life: childLife}
			if record.Config.ID == "audit" {
				auditRoutes = append(auditRoutes, route)
				continue
			}
		}
		sourceRoutes = append(sourceRoutes, route)
	}
	storetest.CommitSemanticEventWithRoutes(t, writeCtx, selected, input, sourceRoutes, pipelineobligation.ScopeSubscribed)
	if proof.freshConversation {
		if len(sourceRoutes) != 1 || len(auditRoutes) != 1 {
			t.Fatal("fresh conversation requires both exact authored actor inputs")
		}
		audit := eventtest.OperatorInjectedWithRoutingSource(uuid.NewString(), "audit.assigned", "operator", "", payload, 0, runID, nil,
			events.EventEnvelope{}, eventtest.RootRoutingSource(runID), at.Add(time.Second))
		audit, err = eventtest.AdmitPayload(audit, ".", "audit.assigned")
		if err != nil {
			t.Fatal(err)
		}
		storetest.CommitSemanticEventWithRoutes(t, writeCtx, selected, audit, auditRoutes, pipelineobligation.ScopeSubscribed)
		eventID = audit.ID()
	}
	storetest.CaptureRunForkSnapshot(t, ctx, selected, runID)
	if nested {
		plan, err := selected.(interface {
			PlanRunFork(context.Context, runfork.RunForkPlanRequest) (runfork.RunForkPlan, error)
		}).PlanRunFork(ctx, runfork.RunForkPlanRequest{SourceRunID: runID, At: eventID})
		if err != nil {
			t.Fatal(err)
		}
		frontier, err := runforkadmission.AdmitContractFrontier(runforkadmission.ContractFrontierRequest{Plan: plan, Source: loaded.Source})
		if err != nil {
			t.Fatal(err)
		}
		history, err := runforkadmission.AdmitSelectedContractRouteHistory(runforkadmission.SelectedContractRouteHistoryRequest{Plan: plan, Source: loaded.Source, FrontierAdmission: frontier})
		if err != nil {
			t.Fatal(err)
		}
		topology, err := BuildSelectedContractRouteTopology(SelectedContractRouteTopologyRequest{Admission: frontier, RouteAdmission: history})
		if err != nil || !topology.DynamicTopologySupported {
			t.Fatalf("exact constructed route proof: frontier=%+v history=%+v topology=%+v err=%v", frontier, history, topology, err)
		}
	}
	before := selectedPreparationDatabaseSnapshot(t, db, backend)
	capturedVersion := loaded.Source.WorkflowVersion()
	originalSourceFact := loaded.SourceArtifactFact
	var sourceLoader SelectedContractSourceLoader = loader
	if proof.changedVersionRecovery {
		if err := os.WriteFile(filepath.Join(root, "child/prompts/worker.md"), []byte("Consume the assigned task using the compatible selected version.\n"), 0600); err != nil {
			t.Fatal(err)
		}
		loaded, err = loader.LoadRunForkSelectedContractSource(ctx, runfork.RunForkContractSelection{Mode: "selected_contracts"})
		if err != nil || loaded.Source.WorkflowVersion() == capturedVersion {
			t.Fatalf("recovery proof needs distinct captured and selected versions: captured=%s err=%v", capturedVersion, err)
		}
		selectedBundle, _ := semanticview.Bundle(loaded.Source)
		sourceartifactfixture.RequireArtifact(t, ctx, selected.(sourceartifactfixture.Writer), selectedBundle.SourceArtifact)
		sourceLoader = constructedInputRecoverySourceLoader{
			SourceArtifactSelectedContractSourceLoader: SourceArtifactSelectedContractSourceLoader{RepoRoot: repo, Store: selected.(SourceArtifactSelectedContractSourceStore)},
			target: loaded.RootedSource,
		}
	}
	var scanProof chan error
	if proof.scan {
		scanProof = make(chan error, 1)
		owner.ports.replay = selectedHistoricalScanProbe{SelectedContractReplayPersistence: owner.ports.replay, store: selected.(deliverylifecycle.Store), observed: scanProof}
	}
	agents := map[agentidentity.Identity]*constructedInputAgent{}
	var parentGrantID string
	var childContextProof *selectedChildContextProofCapability
	if proof.parentRuntime {
		ctx, parentGrantID = selectedForkParentRuntimeContext(t, ctx, selected, originalSourceFact)
		childContextProof = selectedForkChildContextProof(t, ctx, selected, originalSourceFact)
		if proof.afterRelease != nil {
			*proof.afterRelease = func() { childContextProof.requireReleasedChildren(t) }
		}
	}
	request := SelectedContractExecutionRequest{
		SourceRunID: runID, At: eventID, Owner: owner, SourceLoader: sourceLoader,
		ContractSelection: runforkadmission.SelectedContractSelection(loaded.Source),
		AgentRuntime: SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.Live,
			ProcessCapability: selectedContractTestProcessCapability(t, ctx, selected),
			Config:            &config.Config{LLM: config.LLMConfig{Backend: llmselection.BackendAnthropic}},
			AgentFactory: func(cfg actors.AgentConfig) (manager.Agent, error) {
				identity, err := cfg.ConcreteIdentity()
				if err != nil {
					return nil, err
				}
				agent := &constructedInputAgent{observe: func(ctx context.Context, event events.Event) error {
					if parentGrantID != "" {
						original, err := startupownership.CaptureMutationAuthority(ctx)
						if err != nil {
							return err
						}
						grant := original.GrantEvidence()
						if grant.GrantID == parentGrantID || grant.SelectedFork == nil || grant.SelectedFork.ForkRunID != event.RunID() {
							return fmt.Errorf("selected handler did not consume its own exact child grant")
						}
						for _, issued := range childContextProof.issued {
							if _, err := issued.observeChildContext(ctx); err != nil {
								return err
							}
							if err := issued.requireGatewayCustody(ctx, cfg); err != nil {
								return err
							}
						}
					}
					err := observeSelectedConstructedInput(ctx, selected, event)
					if err != nil {
						t.Logf("selected admission observation: %v", err)
					}
					return err
				}}
				agent.Configure(cfg)
				agents[identity] = agent
				return agent, nil
			},
		},
	}
	if liveWait != nil {
		liveWait(request)
		return
	}
	if proof.freshConversation {
		provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"model":"fixture-model","choices":[{"message":{"role":"assistant","content":"completed"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`))
		}))
		defer provider.Close()
		keyStore, err := credentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := keyStore.Set(ctx, llmselection.OpenAICompatibleCredentialEnv, "test-key"); err != nil {
			t.Fatal(err)
		}
		request.AgentRuntime.AgentFactory = nil
		request.AgentRuntime.Config = selectedForkAPIProviderConfig(llmselection.BackendOpenAICompatible, "fixture-model", provider.URL)
		request.AgentRuntime.ProviderCredentials = keyStore
		request.AgentRuntime.SessionRegistry = selected.(sessions.Registry)
		request.AgentRuntime.ConversationStore = selected.(llm.ConversationPersistence)
		result, err := q1ExecuteSelectedPhaseComponent(t, ctx, request, true)
		if err != nil || result.Materialization.ForkRunID == "" || result.Activation.Activated {
			t.Fatalf("fresh selected conversation component: result=%+v err=%v", result, err)
		}
		if result.ExecutedEventCount != 2 || len(result.ForkEvents) != 2 || result.ForkEvents[0].SourceEventID == result.ForkEvents[1].SourceEventID {
			t.Fatalf("fresh actors did not consume their two distinct authored inputs: %+v", result.ForkEvents)
		}
		forkRunID := result.Materialization.ForkRunID
		fresh := q1ComponentSnapshot(t, selected)
		for table, want := range map[string]int{"agent_sessions": 1, "agent_conversation_audits": 1, "agent_turns": 2} {
			if count := len(q1ComponentRowsWithIdentity(t, fresh, table, "run_id", forkRunID)); count != want {
				for _, name := range []string{"agent_sessions", "agent_conversation_audits", "agent_turns"} {
					t.Logf("fresh snapshot %s rows=%d", name, len(q1ComponentRowsWithIdentity(t, fresh, name, "run_id", forkRunID)))
				}
				t.Fatalf("fresh %s rows=%d want=%d", table, count, want)
			}
		}
		return
	}
	if childContextProof != nil {
		request.AgentRuntime.ProcessCapability = childContextProof
	}
	var proveRecovery func(string)
	if proof.changedVersionRecovery {
		request.ContractSelection = runfork.RunForkContractSelection{Mode: runfork.RunForkContractSelectionModeBundleHash, BundleHash: loaded.SourceArtifactFact.BundleHash()}
		request.SourceArtifactFact = loaded.SourceArtifactFact
		selectedContext := correlation.WithRootAdmission(correlation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact), loaded.RootedSource.Admission())
		proveRecovery = prepareSelectedConstructedRecovery(t, selectedContext, owner, request, loaded)
	}
	var result SelectedContractExecutionResult
	if proof.scan {
		attachment := q1StageBranchPointComponent(t, ctx, request)
		c := attachment.container
		proof := c.Proof()
		result = SelectedContractExecutionResult{Owner: runfork.RunForkSelectedContractExecutionOwner, Materialization: attachment.materialized,
			SelectedContractExecutionAdmission: &c.req.Admission, AgentRuntimeMaterialization: &c.req.AgentRuntime.Proof, ForkLocalRuntimeContainer: &proof}
		if err := c.attachment.runtime.startExecution(c.attachment.ctx, c.attachment.pipeline, c.diagnostics, false); err != nil {
			t.Fatal(err)
		}
		inputs, commitErr := c.commitSelectedInputs()
		err = commitErr
		for _, input := range inputs {
			err = errors.Join(err, c.attachment.runtime.bus.AbandonPreparedPublish(context.WithoutCancel(input.ctx), input.prepared))
		}
		err = errors.Join(err, attachment.closeResult())
	} else {
		result, err = q1ExecuteSelectedPhaseComponent(t, ctx, request)
	}
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err != nil || result.SelectedContractExecutionAdmission == nil || result.Materialization.ForkRunID == "" {
		t.Fatalf("actual selected constructed-input attachment: result=%#v err=%v", result, err)
	}
	if scanProof != nil {
		select {
		case observed := <-scanProof:
			if !errors.Is(observed, errSelectedHistoricalScanCut) {
				t.Fatalf("historical scan did not reach its exact admitted component cut: %v", observed)
			}
		case <-wait.Done():
			t.Fatalf("historical scan component did not execute: %v", wait.Err())
		}
		if err := owner.RetireSelectedContexts(wait); err != nil {
			t.Fatalf("join historical-scan component: %v", err)
		}
	} else {
		// Acknowledgment does not establish the later delivery's settlement.
		var delivery storetest.ManagedDeliveryStorage
		for {
			delivery, err = storetest.ReadManagedDeliveryStorage(wait, selected, result.Materialization.ForkRunID, "")
			if err != nil || len(delivery.Failures) != 0 {
				t.Fatalf("constructed-input delivery failed: %+v err=%v", delivery, err)
			}
			if delivery.AgentDeliveries == 1 && delivery.Delivered == 1 {
				break
			}
			select {
			case <-wait.Done():
				t.Fatalf("constructed-input delivery did not settle: %+v err=%v", delivery, wait.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		forkEventID := activityidentity.ForkLineageEventID(result.Materialization.ForkRunID, eventID)
		forkEvent := storetest.LoadCanonicalEventRecord(t, wait, selected, forkEventID)
		lineage, retained := forkEvent.SelectedForkLineage()
		if !retained || lineage.SourceRunID() != runID || lineage.SourceEventID() != eventID || forkEvent.RunID() != result.Materialization.ForkRunID {
			t.Fatalf("constructed input lost its exact committed lineage: event=%+v lineage=%+v", forkEvent, lineage)
		}
		count, err := storetest.ReadLifecycleEventCardinality(wait, selected, result.Materialization.ForkRunID, string(forkEvent.Type()))
		if err != nil || count != 1 {
			t.Fatalf("constructed input executed event count=%d, want one: %v", count, err)
		}
		if err := owner.RetireSelectedContexts(wait); err != nil {
			t.Fatalf("join constructed-input selected execution: %v", err)
		}
		wantActors := 1
		if nested {
			wantActors = 8
		}
		if result.AgentRuntimeMaterialization == nil || len(result.AgentRuntimeMaterialization.ConfiguredAgentIdentities) != wantActors || len(agents) != wantActors {
			t.Fatalf("selected runtime omitted known actors: proof=%+v agents=%d", result.AgentRuntimeMaterialization, len(agents))
		}
		var executions int
		for identity, agent := range agents {
			if identity.RunID != result.Materialization.ForkRunID {
				t.Fatal("source/sibling actor adopted into selected runtime")
			}
			if nested && (identity.Route.InstancePath == "templ/child" || identity.Route.InstancePath == "templ/audit") {
				t.Fatal("authored-path phantom prepared")
			}
			if seen := agent.SeenRunIDs(); len(seen) != 0 {
				if len(seen) != 1 || seen[0] != result.Materialization.ForkRunID {
					t.Fatalf("actor escaped exact selected owner: %v", seen)
				}
				if seenEvents := agent.SeenEventIDs(); len(seenEvents) != 1 || seenEvents[0] != forkEventID {
					t.Fatalf("actor consumed a different committed input: %v", seenEvents)
				}
				executions++
			}
		}
		if executions != 1 {
			t.Fatalf("fixed frontier executed %d actors, want one", executions)
		}
		workflow := pipeline.NewWorkflowPersistence(selected.(pipeline.WorkflowPersistenceOwner))
		for _, source := range instances[1:] {
			childOwner := flowidentity.RunScopedFlowInstance{RunID: result.Materialization.ForkRunID, Route: source.Route()}
			header, found, err := workflow.LoadWorkflowInstance(ctx, childOwner)
			parent, parentErr := runfork.ProjectParentRoute(runID, childOwner.RunID, source.ParentRoute)
			if err != nil || parentErr != nil || !found || header.ParentFlowID != parent.FlowID || header.ParentFlowInstance != parent.FlowInstance || header.ParentEntityID != parent.EntityID {
				t.Fatalf("fork header lost exact constructor parent: found=%v header=%#v err=%v parentErr=%v", found, header, err, parentErr)
			}
			if fields && source.TemplateID != "templ" && header.Fields["value"] != "retained" {
				t.Fatalf("fork companion lost retained business field: %+v", header.Fields)
			}
			if proof.changedVersionRecovery && header.WorkflowVersion != capturedVersion {
				t.Fatalf("selected execution rewrote captured header version: got=%s want=%s", header.WorkflowVersion, capturedVersion)
			}
		}
		if proof.changedVersionRecovery {
			proveRecovery(result.Materialization.ForkRunID)
		}
	}
	after := selectedPreparationDatabaseSnapshot(t, db, backend)
	for table, rows := range before {
		if table == "runs" {
			continue
		}
		for _, row := range rows {
			if strings.Contains(row, runID) && !slices.Contains(after[table], row) {
				t.Fatalf("fork changed source evidence in %s: %s", table, row)
			}
		}
	}

}

func TestSelectedTakeoverWaitsAcrossQuietDeadlinesBothStores(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			proveSelectedConstructedAgentInput(t, backend, false, false, selectedConstructedInputProof{waitLimit: true})
		})
	}
}

type quietRenewalLog chan string

func (l quietRenewalLog) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "New messages to it are stored and wait until then.") {
		select {
		case l <- string(p):
		default:
		}
	}
	return len(p), nil
}

func prepareSelectedModelWait(t *testing.T, ctx context.Context, selected any, owner SelectedContractExecutionOwner, loaded LoadedSelectedContractSource, source, event string) func(SelectedContractExecutionRequest) {
	t.Helper()
	const window = 300 * time.Millisecond
	const answer = "completed after the quiet limit"
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-r.Context().Done():
			return
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"model":"fixture-model","choices":[{"message":{"role":"assistant","content":%q}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`, answer)
		}
	}))
	t.Cleanup(func() { unblock(); provider.Close() })
	keys, err := credentials.NewFileStore(filepath.Join(t.TempDir(), "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := keys.Set(ctx, llmselection.OpenAICompatibleCredentialEnv, "fixture"); err != nil {
		t.Fatal(err)
	}
	options := SelectedContractAgentRuntimeOptions{ExecutionPosture: executionposture.Live, ProcessCapability: owner.ports.contexts.capability,
		Config: selectedForkAPIProviderConfig(llmselection.BackendOpenAICompatible, "fixture-model", provider.URL), ProviderCredentials: keys,
		QuiescenceTimeout: window, SessionRegistry: selected.(sessions.Registry), ConversationStore: selected.(llm.ConversationPersistence)}
	runtime, contexts := ordinaryForkRuntimeFixture(t, ctx, selected, owner, loaded, executionposture.Live, options)
	return func(req SelectedContractExecutionRequest) {
		defer unblock()
		req.AgentRuntime, req.LiveRuntime, req.LiveContexts = options, runtime, contexts
		req.LiveRuns, req.ForkOperation = selected.(runlifecycle.LiveRunReader), selectedForkFixtureOperation(t, loaded, source, event)
		previous, notices := log.Writer(), make(quietRenewalLog, 3)
		log.SetOutput(io.MultiWriter(previous, notices))
		defer log.SetOutput(previous)
		wait, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		result, err := ExecuteSelectedContractRunFork(wait, req)
		if err != nil || !result.Activation.Activated {
			t.Fatalf("no early ACK: activated=%t err=%v", result.Activation.Activated, err)
		}
		run := result.Materialization.ForkRunID
		select {
		case <-entered:
		case <-wait.Done():
			t.Fatal("no model call in selected fork")
		}
		select {
		case got := <-notices:
			if !strings.Contains(got, "Fork "+run+" is still finishing the work it took over from its source run. New messages to it are stored and wait until then.") {
				t.Fatalf("wrong renewal log: %s", got)
			}
		case <-wait.Done():
			t.Fatal("no renewal with the model call still held")
		}
		select {
		case <-time.After(3 * window):
		case <-wait.Done():
			t.Fatal(wait.Err())
		}
		state, err := storetest.ReadSelectedExecutionStorage(wait, selected, run)
		if err != nil || state.State != "running" || state.RunStatus != "live" {
			t.Fatalf("held call no longer belongs to the taking-over fork: %+v err=%v", state, err)
		}
		unblock()
		for state.State != "closed" && wait.Err() == nil {
			time.Sleep(15 * time.Millisecond)
			state, err = storetest.ReadSelectedExecutionStorage(wait, selected, run)
			if err != nil {
				t.Fatal(err)
			}
		}
		turns, turnErr := storetest.ReadManagedAgentTurnStorage(wait, selected, run, "")
		deliveries, deliveryErr := storetest.ReadManagedDeliveryStorage(wait, selected, run, "")
		if state.State != "closed" || state.RunStatus != "live" || calls.Load() != 1 || len(notices) != 0 || len(turns) != 1 ||
			!strings.Contains(string(turns[0].ResponsePayload), answer) || deliveries.Delivered != 1 || errors.Join(turnErr, deliveryErr) != nil {
			t.Fatalf("no exact settled result: state=%+v calls=%d extra logs=%d turns=%+v delivery=%+v err=%v", state, calls.Load(), len(notices), turns, deliveries, errors.Join(turnErr, deliveryErr))
		}
	}
}

func prepareSelectedConstructedRecovery(t *testing.T, ctx context.Context, owner SelectedContractExecutionOwner, request SelectedContractExecutionRequest, loaded LoadedSelectedContractSource) func(string) {
	t.Helper()
	ctx = correlation.WithSourceArtifactFact(ctx, loaded.SourceArtifactFact)
	plan, err := owner.ports.fork.PlanRunFork(ctx, runfork.RunForkPlanRequest{SourceRunID: request.SourceRunID, At: request.At})
	if err != nil {
		t.Fatal(err)
	}
	frontier, err := runforkadmission.AdmitContractFrontier(runforkadmission.ContractFrontierRequest{Plan: plan, Source: loaded.Source, ContractSelection: request.ContractSelection})
	if err != nil {
		t.Fatal(err)
	}
	history, err := runforkadmission.AdmitSelectedContractRouteHistory(runforkadmission.SelectedContractRouteHistoryRequest{Plan: plan, Source: loaded.Source, ContractSelection: request.ContractSelection, FrontierAdmission: frontier})
	if err != nil {
		t.Fatal(err)
	}
	topology, err := BuildSelectedContractRouteTopology(SelectedContractRouteTopologyRequest{Admission: frontier, RouteAdmission: history})
	if err != nil {
		t.Fatal(err)
	}
	model, err := BuildSelectedContractExecutionModel(SelectedContractExecutionModelRequest{Admission: frontier, RouteAdmission: history, RouteTopology: topology})
	if err != nil {
		t.Fatal(err)
	}
	runtime, readiness, err := prepareSelectedContractWorkflowReadiness(ctx, owner.ports.replay, loaded, *model.RecipientPlanning, plan, frontier, []string{request.At}, request.AgentRuntime)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := runtime.releaseWorkspaceProjection(); err != nil {
			t.Error(err)
		}
	})
	projection, err := readiness.Projection()
	if err != nil {
		t.Fatal(err)
	}
	states, err := projection.MaterializationStates()
	if err != nil {
		t.Fatal(err)
	}
	return func(forkRunID string) {
		ctx := correlation.WithRunID(ctx, forkRunID)
		before, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, owner.ports.events)
		if err != nil {
			t.Fatal(err)
		}
		for _, variant := range []string{"captured_header_current_readiness", "stale_selected_version", "foreign_entity", "foreign_mode"} {
			t.Run(variant, func(t *testing.T) {
				selectedStates := slices.Clone(states)
				for i := range selectedStates {
					if selectedStates[i].AddressKind != runfork.RunForkSelectedContractWorkflowStateExact {
						continue
					}
					switch variant {
					case "stale_selected_version":
						selectedStates[i].WorkflowVersion = "stale-selected-version"
					case "foreign_entity":
						selectedStates[i].EntityID = uuid.NewString()
					case "foreign_mode":
						selectedStates[i].Mode = "template"
					}
				}
				bound, err := bindRecoveredSelectedContractAgentRuntime(ctx, owner.ports.workflow, forkRunID, loaded, selectedStates, runtime)
				if variant == "captured_header_current_readiness" {
					if err != nil || len(bound.Records) != 1 || bound.Records[0].Config.Identity.RunID != forkRunID || bound.Records[0].Config.EffectiveEntityID() != "" {
						t.Fatalf("exact changed-version recovery did not bind the original entityless actor: records=%+v err=%v", bound.Records, err)
					}
				} else {
					want := "disagrees with exact entity/type/workflow descriptor"
					if variant == "stale_selected_version" {
						want = "disagrees with regenerated fork state"
					}
					if err == nil || len(bound.Records) != 0 || !strings.Contains(err.Error(), want) {
						t.Fatalf("hostile regenerated recovery state missed its exact gate: variant=%s err=%v want=%s", variant, err, want)
					}
				}
				after, err := storetest.ReadSelectedForkApplicationStorageSnapshot(ctx, owner.ports.events)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("recovery binding changed construction, fields, delivery or execution evidence: %v", err)
				}
			})
		}
	}
}

func observeSelectedConstructedInput(ctx context.Context, selected startupownership.Store, event events.Event) error {
	rows, err := storetest.ReadReceiverDeliveryStorage(ctx, selected, event.RunID())
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.EventID == event.ID() {
			return observeHistoricalClaimEntrances(ctx, selected.(deliverylifecycle.Store), row.DeliveryID)
		}
	}
	return fmt.Errorf("admitted selected receiver lacks its exact delivery")
}

func observeHistoricalClaimEntrances(ctx context.Context, store deliverylifecycle.Store, deliveryID string) error {
	before, err := store.Snapshot(ctx, deliveryID)
	if err != nil {
		return err
	}
	batch, err := store.ObserveDeliveryContinuations(ctx, before.Authority, []string{deliveryID})
	if err != nil || len(batch) != 1 || batch[0].Invariant != nil || batch[0].Disposition != deliverylifecycle.ClaimBusy {
		return fmt.Errorf("historical batch rejected admitted receiver: %+v err=%v", batch, err)
	}
	single, err := store.ObserveDeliveryContinuation(ctx, before.Authority, deliveryID)
	if err != nil || single.Invariant != nil || single.Disposition != deliverylifecycle.ClaimBusy {
		return fmt.Errorf("historical continuation rejected admitted receiver: %+v err=%v", single, err)
	}
	after, err := store.Snapshot(ctx, deliveryID)
	if err != nil || !reflect.DeepEqual(before, after) {
		return fmt.Errorf("historical observation mutated exact claim: err=%v", err)
	}
	return nil
}
