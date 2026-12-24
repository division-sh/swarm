package serveapp

import (
	"testing"

	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

func storedSelectedForkEntry(t *testing.T, selected *selectedStoreOwner, child string) (runforkexecution.SelectedForkRecoveryInspectionReader, runfork.SelectedForkRecoveryEntry) {
	t.Helper()
	owner, ok := selected.RunFork()
	if !ok {
		t.Fatal("selected fork owner unavailable")
	}
	reader := owner.Availability().(runforkexecution.SelectedForkRecoveryInspectionReader)
	entries, err := reader.ListSelectedForkRecoveryEntries(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Binding.ForkRunID == child {
			return reader, entry
		}
	}
	t.Fatal("native recovery did not inspect the moved child")
	return nil, runfork.SelectedForkRecoveryEntry{}
}

func requireStoredSelectedForkBinding(t *testing.T, selected *selectedStoreOwner, child, mode string, root sourceartifact.RootAdmissionReference) {
	t.Helper()
	_, entry := storedSelectedForkEntry(t, selected, child)
	want := runfork.RunForkContractSelection{Mode: mode}
	if mode == runfork.RunForkContractSelectionModeBundleHash {
		want.BundleHash = root.BundleHash
	}
	if entry.Binding.ContractSelection != want || entry.Binding.TargetRootReference != root {
		t.Fatalf("stored fork %s selects %+v at %+v, want %+v at %+v", child, entry.Binding.ContractSelection, entry.Binding.TargetRootReference, want, root)
	}
}

func requireStoredSelectedForkRootMove(t *testing.T, selected *selectedStoreOwner, child string) {
	t.Helper()
	reader, entry := storedSelectedForkEntry(t, selected, child)
	inspection, err := reader.InspectSelectedForkRecovery(t.Context(), entry)
	if err != nil || !inspection.SourceRevised || inspection.Plan.Disposition != runfork.SelectedForkRecoveryControlOnly {
		t.Fatalf("inspect stored root revision: %+v %v", inspection, err)
	}
}
