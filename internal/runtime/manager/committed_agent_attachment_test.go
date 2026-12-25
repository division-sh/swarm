package manager

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

func TestCommittedAgentAttachmentRequiresExactAcceptedOwner(t *testing.T) {
	for _, fault := range []string{"accepted", "planned", "agents_registered", "ready", "retired", "aborted", "superseded", "terminal",
		"foreign_source", "foreign_plan", "foreign_entity", "missing_row", "wrong_hash", "wrong_attempt", "missing_actor", "wrong_generation", "no_executor", "executor_completed",
		"executor_retiring", "missing_executor_receipt", "foreign_executor_receipt", "successor", "pending_admission", "retiring_owner", "completed_owner", "stopped_generation", "canceled_generation", "missing_workflow_owner", "shutting_down", "resetting"} {
		t.Run(fault, func(t *testing.T) {
			instances := &flowActivationTestInstanceStore{}
			bundle := testFlowBundle(t, "")
			am, ctx := newFlowActivationManagerForSource(t, &flowActivationTestBus{}, instances, semanticview.Wrap(bundle))
			am.lifecycle.phase, am.lifecycle.runCtx = runtimeLifecycleRunning, context.Background()
			defer func() { am.lifecycle.phase, am.lifecycle.runCtx = runtimeLifecycleStopped, nil }()
			req := testActivationRequest(bundle, "review", "one", "unused", "review/one")
			plan, err := am.PrepareFlowInstanceActivation(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if committed, err := am.roles.FlowActivation.CommitFlowInstanceActivation(ctx, plan); err != nil || !committed.Acknowledged {
				t.Fatalf("component constructor: %v", err)
			}
			row, found, err := instances.LoadDynamicFlowRuntimeReadiness(ctx, req.TriggerEvent.RunID(), req.Instance.Route())
			if err != nil || !found || len(row.Plan.Agents) != 1 {
				t.Fatalf("planned census: %+v found=%t err=%v", row, found, err)
			}
			key := dynamicFlowRuntimeReadinessKey{runID: row.Plan.RunID, instancePath: row.InstancePath}
			active, _, err := am.beginDynamicFlowActiveAttempt(ctx, key, row.Plan, row.AttemptOrdinal, row.AttemptState)
			if err != nil {
				t.Fatal(err)
			}
			// These component projections own no installed resources. Native
			// retirement and executor joins are proved by the both-store cut.
			defer func() {
				am.dynamicFlowActiveAttempts = nil
				am.dynamicFlowReadinessAttempts = nil
			}()
			executor := &dynamicFlowRuntimeReadinessAttempt{attemptOrdinal: row.AttemptOrdinal, planHash: active.planHash, acceptedReceipt: active.receipt, done: make(chan struct{}), retiring: make(chan struct{})}
			am.dynamicFlowReadinessAttempts = map[dynamicFlowRuntimeReadinessKey]*dynamicFlowRuntimeReadinessAttempt{key: executor}
			row, _, err = instances.LoadDynamicFlowRuntimeReadiness(ctx, key.runID, req.Instance.Route())
			if err != nil {
				t.Fatal(err)
			}
			identity := row.Plan.Agents[0].Identity
			route := events.DeliveryRoute{Recipient: events.MustAgentDeliveryRecipient(identity.AgentID()), AgentIdentity: identity}
			actor := events.RouteIdentity{FlowID: req.Instance.TemplateID, FlowInstance: row.InstancePath, EntityID: row.Plan.Agents[0].EntityID}
			if actor.EntityID == "" {
				route.Target = events.MustEntitylessReceiverTarget(actor)
			} else {
				route.Target = events.MustExistingEntityTarget(actor)
			}
			// Attached later by another try of the same server, so the message waits.
			waits := false
			switch fault {
			case "accepted", "planned", "retired", "aborted", "superseded", "no_executor", "executor_completed", "executor_retiring",
				"successor", "pending_admission", "retiring_owner", "completed_owner", "missing_executor_receipt", "foreign_executor_receipt":
				waits = true
			}
			switch fault {
			case "foreign_source":
				delete(am.dynamicFlowReadinessAttempts, key)
				row.OwningRunSource = correlation.SourceArtifactFact{}
			case "foreign_plan":
				// The run is on this server's source, its stored plan is not.
				delete(am.dynamicFlowReadinessAttempts, key)
				row.Plan.BundleHash = "bundle-v2:sha256:" + strings.Repeat("b", 64)
			case "foreign_entity":
				delete(am.dynamicFlowReadinessAttempts, key)
				actor.EntityID = "another-entity"
				route.Target = events.MustExistingEntityTarget(actor)
			case "planned", "retired", "aborted", "superseded":
				row.AttemptState = fault
			case "agents_registered":
				row.Phase = pipeline.FlowAttachmentAgentsRegistered
			case "ready":
				row.Phase = pipeline.FlowAttachmentReady
			case "terminal":
				row.InstanceStatus = "terminated"
			case "missing_row":
				delete(instances.readiness, flowActivationReadinessKey(key.runID, key.instancePath))
			case "wrong_hash":
				row.PlanHash = "contradictory"
			case "wrong_attempt":
				row.AttemptOrdinal++
			case "missing_actor":
				name, err := agentidentity.DeclaredName("unrelated", "swarm://review/unrelated")
				if err != nil {
					t.Fatal(err)
				}
				identity, err = agentidentity.New(identity.RunID, name, identity.Route)
				if err != nil {
					t.Fatal(err)
				}
				route.Recipient, route.AgentIdentity = events.MustAgentDeliveryRecipient(identity.AgentID()), identity
			case "wrong_generation":
				old := am.lifecycle.persistence().(*flowActivationTestGenerationStore)
				next := *old
				next.grantID += "-foreign"
				am.lifecycle.replacePersistence(&next)
			case "no_executor":
				delete(am.dynamicFlowReadinessAttempts, key)
			case "executor_completed":
				close(executor.done)
			case "executor_retiring":
				close(executor.retiring)
			case "missing_executor_receipt":
				executor.acceptedReceipt = pipeline.DynamicFlowRuntimeActivationAttempt{}
			case "foreign_executor_receipt":
				executor.acceptedReceipt, err = pipeline.NewDynamicFlowRuntimeActivationAttempt(active.receipt.ID(), active.receipt.RunID(), active.receipt.InstancePath()+"/foreign", active.receipt.ProcessBinding())
				if err != nil {
					t.Fatal(err)
				}
			case "successor":
				executor.successorRequired = true
			case "pending_admission":
				active.pending = &pipeline.DynamicFlowRuntimeActivationRequest{}
			case "retiring_owner":
				active.retiring = true
			case "completed_owner":
				active.complete = true
			case "stopped_generation":
				am.lifecycle.phase = runtimeLifecycleStopped
			case "canceled_generation":
				canceled, cancel := context.WithCancel(context.Background())
				cancel()
				am.lifecycle.runCtx = canceled
			case "missing_workflow_owner":
				am.workflowInstances = nil
			case "shutting_down":
				am.lifecycle.phase = runtimeLifecycleShuttingDown
			case "resetting":
				am.lifecycle.phase = runtimeLifecycleResetting
			}
			if fault != "missing_row" {
				instances.readiness[flowActivationReadinessKey(key.runID, key.instancePath)] = row
			}
			before := make(map[string]pipeline.DynamicFlowRuntimeReadiness)
			for key, value := range instances.readiness {
				before[key] = value
			}
			if fault == "missing_workflow_owner" || fault == "stopped_generation" || fault == "no_executor" {
				if observed, planned, err := am.observeCommittedAgentAttachment(ctx, identity); err != nil || observed || planned {
					t.Fatalf("missing observation became positive census evidence: observed=%t planned=%t err=%v", observed, planned, err)
				}
			}
			if fault == "accepted" || fault == "missing_actor" || fault == "shutting_down" || fault == "resetting" {
				bounded, cancel := context.WithTimeout(ctx, time.Second)
				defer cancel()
				am.lifecycle.executionPublishMu.Lock()
				result := make(chan error, 1)
				go func() {
					result <- am.FinalizeCommittedAgentReadiness(bounded, req.TriggerEvent, []events.DeliveryRoute{route})
				}()
				select {
				case err = <-result:
					am.lifecycle.executionPublishMu.Unlock()
				case <-bounded.Done():
					am.lifecycle.executionPublishMu.Unlock()
					<-result
					t.Fatal("exact attachment observation waited for a candidate publication")
				}
			} else {
				err = am.FinalizeCommittedAgentReadiness(ctx, req.TriggerEvent, []events.DeliveryRoute{route})
			}
			if waits {
				if !errors.Is(err, runtimebus.ErrCommittedAgentRouteTransition) {
					t.Fatalf("%s does not wait for the attachment: %v", fault, err)
				}
			} else if err == nil || errors.Is(err, runtimebus.ErrCommittedAgentRouteTransition) {
				t.Fatalf("%s borrowed attachment wake: %v", fault, err)
			}
			if fault == "missing_actor" && !errors.Is(err, ErrAgentNotFound) {
				t.Fatalf("unrelated agent did not refuse with exact lifecycle absence: %v", err)
			}
			if (fault == "shutting_down" || fault == "resetting") && !errors.Is(err, errRuntimeShuttingDown) {
				t.Fatalf("closed Manager did not return its lifecycle refusal: %v", err)
			}
			if !reflect.DeepEqual(before, instances.readiness) || len(am.ListAgentConfigs()) != 0 {
				t.Fatal("readiness observation constructed an actor or changed evidence")
			}
		})
	}
}

// A stored webhook whose flow couldn't be attached is accepted only while this
// server will attach exactly the committed plan. Otherwise the refusal stays.
func TestInboundAttachmentRetriesOnlyItsStoredPlanInAnOwnedRun(t *testing.T) {
	otherFiles := "bundle-v2:sha256:" + strings.Repeat("b", 64)
	for _, change := range []string{"none", "replaced plan", "run not owned", "plan of other files", "stored plan of other files", "run of other files", "ended flow", "ended run"} {
		t.Run(change, func(t *testing.T) {
			instances, log := &flowActivationTestInstanceStore{}, &flowActivationTestBus{}
			bundle := testFlowBundle(t, "")
			am, ctx := newFlowActivationManagerForSource(t, log, instances, semanticview.Wrap(bundle))
			am.lifecycle.phase, am.lifecycle.runCtx = runtimeLifecycleRunning, context.Background()
			defer func() { am.lifecycle.phase, am.lifecycle.runCtx = runtimeLifecycleStopped, nil }()
			req := testActivationRequest(bundle, "review", "one", "unused", "review/one")
			plan, err := am.PrepareFlowInstanceActivation(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			committed, err := am.roles.FlowActivation.CommitFlowInstanceActivation(ctx, plan)
			if err != nil {
				t.Fatal(err)
			}
			row, found, err := instances.LoadDynamicFlowRuntimeReadiness(ctx, req.TriggerEvent.RunID(), req.Instance.Route())
			if err != nil || !found {
				t.Fatalf("stored plan: found=%t err=%v", found, err)
			}
			key := flowActivationReadinessKey(row.Plan.RunID, row.InstancePath)
			switch change {
			case "replaced plan":
				next := row.Plan
				next.Agents = nil
				if changed, err := instances.ReconcileDynamicFlowRuntimeReadinessPlan(ctx, row, next, time.Now()); err != nil || !changed {
					t.Fatalf("replace the plan: changed=%t err=%v", changed, err)
				}
				row = instances.readiness[key]
			case "run not owned":
				am.lifecycle.replacePersistence(&runExecutionOwnerProbe{AgentLifecyclePersistence: am.lifecycle.persistence(), disposition: RunExecutionForeign})
			case "plan of other files":
				committed.Plan.Readiness.BundleHash = otherFiles
			case "stored plan of other files":
				row.Plan.BundleHash = otherFiles
			case "run of other files":
				row.OwningRunSource = correlation.SourceArtifactFact{}
			case "ended flow":
				row.InstanceStatus = "terminated"
			case "ended run":
				row.RunStatus = "completed"
			}
			instances.readiness[key] = row
			if retries := am.inboundAttachmentRetries(ctx, committed, errors.New("this attachment fails")); retries != (change == "none") || len(log.runtimeLogs) != map[bool]int{true: 1}[retries] {
				t.Fatalf("accepted as stored = %t with %d log entries", retries, len(log.runtimeLogs))
			}
		})
	}
}
