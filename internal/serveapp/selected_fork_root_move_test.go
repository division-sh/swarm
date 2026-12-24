package serveapp

import (
	"testing"

	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runforkexecution"
)

func requireStoredSelectedForkRootMove(t *testing.T, selected *selectedStoreOwner, child string) {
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
			inspection, err := reader.InspectSelectedForkRecovery(t.Context(), entry)
			if err != nil || !inspection.SourceRevised || inspection.Plan.Disposition != runfork.SelectedForkRecoveryControlOnly {
				t.Fatalf("inspect stored root revision: %+v %v", inspection, err)
			}
			return
		}
	}
	t.Fatal("native recovery did not inspect the moved child")
}
