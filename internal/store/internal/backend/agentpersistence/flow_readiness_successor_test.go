package agentpersistence

import (
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/agenttopology"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentitytest"
	"github.com/division-sh/swarm/internal/runtime/manager"
	"github.com/google/uuid"
)

func TestSelectedReadinessSuccessorRequiresReplacementAcrossBoots(t *testing.T) {
	run := uuid.NewString()
	identity := agentidentitytest.RuntimeForRun(t, run, "worker", "selected", "flow", "one", "flow/one")
	oldHash := "bundle-v2:sha256:" + strings.Repeat("a", 64)
	plan, err := agenttopology.NewSelectedDeclarationPlan(oldHash, nil)
	if err != nil {
		t.Fatal(err)
	}
	old, err := agenttopology.SelectedDeclarationAdmission(run, plan)
	if err != nil {
		t.Fatal(err)
	}
	next, err := agenttopology.FlowReadinessAdmission(run, "flow/one", "new-plan")
	if err != nil {
		t.Fatal(err)
	}
	next, err = next.WithFlowActivationAttempt("1")
	if err != nil {
		t.Fatal(err)
	}
	previous := manager.AgentLifecycleState{
		Identity: identity, Topology: old, Generation: 1, ConfigRevision: "config",
		Phase: manager.AgentLifecycleRegistered, RunMode: manager.AgentRunModeStopped,
		ProcessBinding: manager.ProcessExecutionBinding{ProcessBootID: uuid.NewString(), GenerationGrantID: uuid.NewString(), BundleHash: oldHash},
	}
	req := manager.AgentLifecycleTransition{
		OperationKind: "process_takeover", Identity: identity, Topology: next, Agent: &manager.PersistedAgent{},
		ExpectedGeneration: 1, TargetGeneration: 2, TargetPhase: manager.AgentLifecycleRunning, ConfigRevision: "config",
		ProcessBinding: manager.ProcessExecutionBinding{ProcessBootID: uuid.NewString(), GenerationGrantID: uuid.NewString(), BundleHash: oldHash},
	}
	if !retiredSelectedReadinessSuccessorShape(req, previous) {
		t.Fatal("valid replacement refused")
	}
	req.ConfigRevision = "other-model"
	if !retiredSelectedReadinessSuccessorShape(req, previous) {
		t.Fatal("valid replacement with another model refused")
	}
	req.OperationKind = "source_set_rebind"
	if retiredSelectedReadinessSuccessorShape(req, previous) {
		t.Fatal("accepted another model within the same start")
	}
	req.OperationKind, req.ConfigRevision = "process_takeover", "config"
	req.ProcessBinding.BundleHash = "bundle-v2:sha256:" + strings.Repeat("b", 64)
	if !retiredSelectedReadinessSuccessorShape(req, previous) {
		t.Fatal("valid changed-source replacement refused")
	}
	for _, phase := range []manager.AgentLifecyclePhase{manager.AgentLifecycleFailed, manager.AgentLifecycleTerminated} {
		req.TargetPhase = phase
		req.RunMode = manager.AgentRunModeStopped
		if retiredSelectedReadinessSuccessorShape(req, previous) {
			t.Fatalf("accepted %s with a replacement agent", phase)
		}
	}
}

func TestFlowReadinessSuccessorCannotAuthorizeIndividualRestamp(t *testing.T) {
	for _, test := range []struct {
		name, oldID, newID, run, path string
		generation                    uint64
		valid                         bool
	}{
		{name: "successor", oldID: "1", newID: "2", run: "run", path: "flow/one", generation: 2, valid: true},
		{name: "same_attempt", oldID: "1", newID: "1", run: "run", path: "flow/one", generation: 2},
		{name: "stale_attempt", oldID: "2", newID: "1", run: "run", path: "flow/one", generation: 2},
		{name: "foreign_run", oldID: "1", newID: "2", run: "foreign", path: "flow/one", generation: 2},
		{name: "foreign_instance", oldID: "1", newID: "2", run: "run", path: "flow/two", generation: 2},
		{name: "retained_token", oldID: "1", newID: "2", run: "run", path: "flow/one", generation: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			runID := uuid.NewString()
			nextRun := runID
			if test.run != "run" {
				nextRun = uuid.NewString()
			}
			old, err := agenttopology.FlowReadinessAdmission(runID, "flow/one", "old-plan")
			if err != nil {
				t.Fatal(err)
			}
			old, err = old.WithFlowActivationAttempt(test.oldID)
			if err != nil {
				t.Fatal(err)
			}
			next, err := agenttopology.FlowReadinessAdmission(nextRun, test.path, "new-plan")
			if err != nil {
				t.Fatal(err)
			}
			next, err = next.WithFlowActivationAttempt(test.newID)
			if err != nil {
				t.Fatal(err)
			}
			err = validateFlowReadinessSuccessor(manager.AgentLifecycleTransition{
				OperationKind: "source_set_rebind", Topology: next, ExpectedGeneration: 1, TargetGeneration: test.generation,
			}, manager.AgentLifecycleState{Topology: old}, true, false)
			if (err == nil) != test.valid {
				t.Fatalf("successor admission=%v want valid=%v", err, test.valid)
			}
		})
	}
}
