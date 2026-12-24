package runforkexecution

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/sourceartifact"
	"github.com/google/uuid"
)

type selectedControlBindingFixture struct {
	SelectedContractForkLifecycle
	binding      runfork.RunForkSelectedContractBinding
	exists       bool
	err          error
	calls        int
	availability runbundle.Availability
}

func (s *selectedControlBindingFixture) LoadRunBundleAvailability(context.Context, string) (runbundle.Availability, error) {
	return s.availability, nil
}

func TestSelectedForkAcceptsOnlyLiveInputBeforeTransfer(t *testing.T) {
	runID := uuid.NewString()
	binding, _ := rootedDirectAdmissionFixture(t, runID)
	binding.BindingID = uuid.NewString()
	live := runbundle.Availability{
		RunID: runID, Status: runfork.RunForkLiveStatus, BundleHash: binding.TargetRootReference.BundleHash,
		RootReference: binding.TargetRootReference, RootAdmissionPresent: true, SourceArtifactPresent: true,
	}
	store := &selectedControlBindingFixture{binding: binding, exists: true, availability: live}
	owner := SelectedContractExecutionOwner{ports: &selectedContractExecutionPorts{fork: store, contexts: &selectedForkContexts{}}}
	if err := owner.RequireNormalControl(t.Context(), runID, runfork.ControlEventPublish); err != nil {
		t.Fatalf("exact live input refused before ordinary transfer: %v", err)
	}
	if err := owner.RequireNormalControl(t.Context(), runID, runfork.ControlAgentDirective); err == nil {
		t.Fatal("input admission opened another control before ordinary transfer")
	}
	for _, tc := range []struct {
		name   string
		change func(*runbundle.Availability)
	}{
		{"paused", func(a *runbundle.Availability) { a.Status = runfork.RunForkMaterializedStatus }},
		{"foreign", func(a *runbundle.Availability) { a.RunID = uuid.NewString() }},
		{"unavailable", func(a *runbundle.Availability) { a.SourceArtifactPresent = false }},
		{"foreign_root", func(a *runbundle.Availability) { a.RootReference.RootDirectory = "foreign" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store.availability = live
			tc.change(&store.availability)
			var refusal *runfork.SelectedForkControlUnsupported
			if err := owner.RequireNormalControl(t.Context(), runID, runfork.ControlEventPublish); !errors.As(err, &refusal) {
				t.Fatalf("invalid input admission changed its existing refusal: %v", err)
			}
		})
	}
}

func TestSelectedForkDecisionControlRequiresOwnExecutionAdmission(t *testing.T) {
	runID := uuid.NewString()
	binding, loaded := rootedDirectAdmissionFixture(t, runID)
	binding.BindingID = uuid.NewString()
	admission, err := managedexecution.New(managedexecution.KindSelectedContractFork, uuid.NewString(), 1,
		runID, "card-control-census", loaded.SourceArtifactFact.BundleHash(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range []runfork.SelectedControl{runfork.ControlMailboxDecide, runfork.ControlMailboxDefer,
		runfork.ControlMailboxBeginInput, runfork.ControlMailboxCancelInput} {
		t.Run(string(operation), func(t *testing.T) {
			if err := runfork.RequireDecisionControlForBinding(runID, operation, binding, true, admission); err != nil {
				t.Fatalf("own selected decision context refused: %v", err)
			}
			for _, other := range []managedexecution.Admission{{}, func() managedexecution.Admission {
				next := admission
				next.RunID = binding.SourceRunID
				return next
			}()} {
				if err := runfork.RequireDecisionControlForBinding(runID, operation, binding, true, other); err == nil {
					t.Fatal("a binding or another run's admission authorized the card")
				}
			}
			if err := runfork.RequireDecisionControlForBinding(binding.SourceRunID, operation, runfork.RunForkSelectedContractBinding{}, false, admission); err == nil {
				t.Fatal("selected child admission authorized its ordinary source card")
			}
			if err := runfork.RequireDecisionControlForBinding(runID, operation, binding, false, admission); err == nil {
				t.Fatal("selected decision context accepted a missing durable binding")
			}
			if err := runfork.RequireDecisionControlForBinding(binding.SourceRunID, operation, runfork.RunForkSelectedContractBinding{}, false, managedexecution.Admission{}); err != nil {
				t.Fatalf("ordinary card control changed: %v", err)
			}
		})
	}
	for _, operation := range []runfork.SelectedControl{runfork.ControlRunContinue, runfork.ControlEventPublish,
		runfork.ControlAgentReplay, runfork.ControlEventReplay} {
		if err := runfork.RequireDecisionControlForBinding(runID, operation, binding, true, admission); err == nil {
			t.Fatalf("decision authority admitted unrelated %s", operation)
		}
	}
}

func (s *selectedControlBindingFixture) LoadRunForkSelectedContractBinding(_ context.Context, runID string) (runfork.RunForkSelectedContractBinding, bool, error) {
	s.calls++
	return s.binding, s.exists, s.err
}

func TestSelectedForkControlAdmissionUsesExactBinding(t *testing.T) {
	runID := uuid.NewString()
	binding := testSelectedContractBinding(runID)
	artifact, err := sourceartifact.AdmitDirectory(filepath.Join(runForkExecutionRepoRoot(t), "tests/tier1-primitives/test-emits-multiple"))
	if err != nil {
		t.Fatal(err)
	}
	rooted, err := artifact.RootedSource()
	if err != nil {
		t.Fatal(err)
	}
	binding.TargetRootReference = rooted.Admission().Reference()
	binding.BindingID = uuid.NewString()
	store := &selectedControlBindingFixture{binding: binding, exists: true}
	owner := SelectedContractExecutionOwner{ports: &selectedContractExecutionPorts{fork: store}}
	for _, op := range []runfork.SelectedControl{
		runfork.ControlRunPause, runfork.ControlRunContinue, runfork.ControlAgentRestart,
		runfork.ControlAgentDirective, runfork.ControlAgentReplay, runfork.ControlEventReplay,
		runfork.ControlEventPublish, runfork.ControlMailboxDecide, runfork.ControlMailboxDefer,
		runfork.ControlMailboxBeginInput, runfork.ControlMailboxCancelInput,
	} {
		t.Run(string(op), func(t *testing.T) {
			var refusal *runfork.SelectedForkControlUnsupported
			if err := owner.RequireNormalControl(context.Background(), runID, op); !errors.As(err, &refusal) || refusal.RunID != runID || refusal.BindingID != binding.BindingID || refusal.Operation != op {
				t.Fatalf("lost selected control identity: %v", err)
			}
		})
	}
	store.exists = false
	if err := owner.RequireNormalControl(context.Background(), runID, runfork.ControlRunPause); err != nil {
		t.Fatalf("normal run was classified as selected: %v", err)
	}
	store.exists = true
	store.binding.ForkRunID = uuid.NewString()
	var refusal *runfork.SelectedForkControlUnsupported
	if err := owner.RequireNormalControl(context.Background(), runID, runfork.ControlRunPause); err == nil || errors.As(err, &refusal) {
		t.Fatalf("corrupt binding was accepted as valid refusal evidence: %v", err)
	}
	store.err = errors.New("read failed")
	if err := owner.RequireNormalControl(context.Background(), runID, runfork.ControlRunPause); !errors.Is(err, store.err) {
		t.Fatal("binding failure fell through to normal control")
	}
	before := store.calls
	if err := owner.RequireNormalControl(context.Background(), runID, "run.stop"); err == nil || store.calls != before {
		t.Fatal("terminal control was admitted by unsupported-control classifier")
	}
}
