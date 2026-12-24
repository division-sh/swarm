package pipeline

import (
	"errors"
	"fmt"
	"testing"

	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
)

func TestConstructionElectionsAllowOnePlanPerProvenRollback(t *testing.T) {
	conflict := func(key string) (*runtimeflowidentity.RunScopedFlowInstance, error) {
		owner, err := runtimeflowidentity.NewRunScopedFlowInstance("80670e31-82b9-45fd-b7f3-56ed650ab17a", runtimeflowidentity.StoredRoute("child", key, "child/"+key))
		if err != nil {
			t.Fatal(err)
		}
		cause := runtimefailures.New(runtimefailures.ClassConflictingDuplicate, "flow_instance_already_exists", "flow-instance-activation", "commit", nil)
		return &owner, fmt.Errorf("publication: %w", &FlowInstanceActivationConflict{Owner: owner, Cause: cause})
	}
	one, lostOne := conflict("one")
	two, lostTwo := conflict("two")
	elect := func(runtimeflowidentity.RunScopedFlowInstance) error { return nil }
	unchecked := func(runtimeflowidentity.RunScopedFlowInstance) error {
		t.Error("unproven rollback reached the winner check")
		return nil
	}

	for name, attempt := range map[string]struct {
		rolledBack *runtimeflowidentity.RunScopedFlowInstance
		err        error
	}{
		"no rollback evidence": {RolledBackFlowConstruction(false, lostOne), lostOne},
		"other receiver":       {two, lostOne},
		"failed cleanup":       {one, errors.Join(lostOne, errors.New("claim release failed"))},
		"other failure":        {one, errors.New("disk full")},
	} {
		var elections ConstructionElections
		if again, err := elections.Next(attempt.rolledBack, attempt.err, unchecked); again || err != attempt.err {
			t.Errorf("%s: again=%t err=%v", name, again, err)
		}
	}

	var elections ConstructionElections
	if again, err := elections.Next(one, lostOne, func(runtimeflowidentity.RunScopedFlowInstance) error { return ErrConstructionNotReusable }); again || err != lostOne {
		t.Fatalf("a declared create changed its refusal: again=%t err=%v", again, err)
	}
	invalid := errors.New("winner contradicts the plan")
	if again, err := elections.Next(one, lostOne, func(runtimeflowidentity.RunScopedFlowInstance) error { return invalid }); again || !errors.Is(err, invalid) || !errors.Is(err, lostOne) {
		t.Fatalf("invalid winner: again=%t err=%v", again, err)
	}
	for _, lost := range []struct {
		owner *runtimeflowidentity.RunScopedFlowInstance
		err   error
	}{{one, lostOne}, {two, lostTwo}} {
		if again, err := elections.Next(lost.owner, lost.err, elect); !again || err != nil {
			t.Fatalf("first loss of %s: again=%t err=%v", lost.owner.Key(), again, err)
		}
	}
	if again, err := elections.Next(one, lostOne, elect); again || !errors.Is(err, lostOne) {
		t.Fatalf("second loss of one receiver: again=%t err=%v", again, err)
	}
}
