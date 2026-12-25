package deliverycontinuation

import (
	"context"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
)

type electionDispatcher func(context.Context, events.Event, events.DeliveryRoute) DispatchResult

func (d electionDispatcher) DispatchDeliveryContinuation(ctx context.Context, evt events.Event, route events.DeliveryRoute) DispatchResult {
	return d(ctx, evt, route)
}

func TestCoordinatorCarrierWinsBeforeScanDispatch(t *testing.T) {
	authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
	defer cleanup()
	evt, route := coordinatorTestEvent("election"), coordinatorTestAgentRoute(t, "winner")
	id, err := runtimedelivery.DeliveryID(evt.ID(), route)
	if err != nil {
		t.Fatal(err)
	}
	store := &coordinatorTestStore{pages: []runtimedelivery.ContinuationPage{{
		Items: []runtimedelivery.ContinuationItem{{DeliveryID: id, Event: evt, Disposition: runtimedelivery.ClaimAcquired, Snapshot: runtimedelivery.Snapshot{DeliveryID: id, Route: route, Authority: authority, Status: runtimedelivery.StatusPending}}}, Exhausted: true,
	}}}
	var c *Coordinator
	var winner worklifetime.DeliveryContinuation
	dispatched := make(chan struct{}, 1)
	dispatcher := electionDispatcher(func(context.Context, events.Event, events.DeliveryRoute) DispatchResult {
		// The real competing carrier wins after the store's scan observation
		// and before dispatch's election. No timing or goroutine-start proxy.
		first, err := c.Acquire(id)
		if err != nil {
			return Fatal(err)
		}
		var acquired bool
		winner, acquired = first.Acquired()
		if !acquired {
			t.Fatal("competing carrier did not win")
		}
		second, err := c.Acquire(id)
		if err != nil {
			return Fatal(err)
		}
		if second.Disposition() != worklifetime.DeliveryAlreadyOwned {
			t.Fatal("scan fabricated a second winner")
		}
		defer func() { dispatched <- struct{}{} }()
		return AlreadyOwned()
	})
	c, err = New(store, authority, owner, dispatcher, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("lawful loser failed startup: %v", err)
	}
	select {
	case <-dispatched:
	case <-ctx.Done():
		t.Fatal("scan did not reach real acquisition")
	}
	if winner == nil {
		t.Fatal("scan did not reach real acquisition")
	}
	if err := c.Synchronize(ctx); err != nil {
		t.Fatalf("lawful winner broke synchronization: %v", err)
	}
	if err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	if resolution, err := winner.Resolve(ctx, worklifetime.DeliveryContinuationReturn); err != nil || resolution != worklifetime.DeliveryContinuationTerminal {
		t.Fatalf("winner settlement: %d %v", resolution, err)
	}
	if err := c.Retire(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCoordinatorElectionPreservesHandoffAttemptAndTerminalEvidence(t *testing.T) {
	authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
	defer cleanup()
	c, err := New(&coordinatorTestStore{}, authority, owner, &coordinatorTestDispatcher{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	const id = "exact-election"
	if _, err := c.Acquire(id); err == nil {
		t.Fatal("absence was treated as contention or terminal evidence")
	}
	proof, err := runtimedelivery.AdmitDurableHandoffProof(id, "event", "route", authority)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.observe(id); err != nil {
		t.Fatal(err)
	}
	first, err := acquireCoordinatorTestCapability(c, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.AcceptCommitted([]runtimedelivery.DurableHandoffProof{proof}); err != nil {
		t.Fatalf("scan-before-handoff rejected lawful carrier: %v", err)
	}
	if a, err := c.Acquire(id); err != nil || a.Disposition() != worklifetime.DeliveryAlreadyOwned {
		t.Fatalf("handoff overwrote carrier: %+v %v", a, err)
	}
	if _, err := first.Resolve(context.Background(), worklifetime.DeliveryContinuationConsume); err != nil {
		t.Fatal(err)
	}
	oldObservation := c.heldEntries()[id]
	c.reclaimAttempt(id, oldObservation)
	second, err := acquireCoordinatorTestCapability(c, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.Resolve(context.Background(), worklifetime.DeliveryContinuationConsume); err != nil {
		t.Fatal(err)
	}
	c.reclaimAttempt(id, oldObservation)
	if err := c.Retain(runtimedelivery.Snapshot{DeliveryID: id, Status: runtimedelivery.StatusFailed, Authority: authority}); err != nil {
		t.Fatal(err)
	}
	if a, err := c.Acquire(id); err != nil || a.Disposition() != worklifetime.DeliveryAlreadyOwned {
		t.Fatalf("stale observation/retain stole new attempt: %+v %v", a, err)
	}
	if _, err := (&capability{coordinator: c, deliveryID: id}).Resolve(context.Background(), worklifetime.DeliveryContinuationReturn); err == nil {
		t.Fatal("same-ID forged capability resolved")
	}
	if err := c.Release(id); err != nil {
		t.Fatal(err)
	}
	if err := c.observe(id); err != nil {
		t.Fatal(err)
	}
	if err := c.AcceptCommitted([]runtimedelivery.DurableHandoffProof{proof}); err != nil {
		t.Fatal(err)
	}
	if err := c.Retain(runtimedelivery.Snapshot{DeliveryID: id, Status: runtimedelivery.StatusFailed, Authority: authority}); err != nil {
		t.Fatal(err)
	}
	if a, err := c.Acquire(id); err != nil || a.Disposition() != worklifetime.DeliveryTerminallyFenced {
		t.Fatalf("late evidence revived terminal delivery: %+v %v", a, err)
	}
	if _, err := first.Resolve(context.Background(), worklifetime.DeliveryContinuationReturn); err == nil {
		t.Fatal("stale settled capability resolved twice")
	}
	c.entries["corrupt"] = entry{state: 99}
	if _, err := c.Acquire("corrupt"); err == nil {
		t.Fatal("corrupt owner treated as lawful competition")
	}
}

func TestCoordinatorRetirementSettlesPredecessorWithoutAdmittingSuccessorWork(t *testing.T) {
	for _, terminalFirst := range []bool{false, true} {
		name := "return_accepted"
		if terminalFirst {
			name = "terminal_fence"
		}
		t.Run(name, func(t *testing.T) {
			authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
			defer cleanup()
			newOwner := func(authority runtimedelivery.ExecutionAuthority) *Coordinator {
				c, err := New(&coordinatorTestStore{}, authority, owner, &coordinatorTestDispatcher{}, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := c.observe("retirement-delivery"); err != nil {
					t.Fatal(err)
				}
				return c
			}
			nextAuthority, err := runtimedelivery.NewNormalExecutionAuthority(authority.SourceArtifact(), authority.ExecutionID(), authority.Generation()+1)
			if err != nil {
				t.Fatal(err)
			}
			predecessor, successor := newOwner(authority), newOwner(nextAuthority)
			old, err := acquireCoordinatorTestCapability(predecessor, "retirement-delivery")
			if err != nil {
				t.Fatal(err)
			}
			current, err := acquireCoordinatorTestCapability(successor, "retirement-delivery")
			if err != nil {
				t.Fatal(err)
			}
			if terminalFirst {
				if err := predecessor.Release(old.DeliveryID()); err != nil {
					t.Fatal(err)
				}
			}
			if err := predecessor.Retire(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := predecessor.Acquire(old.DeliveryID()); err == nil {
				t.Fatal("retired owner admitted a carrier")
			}
			want := worklifetime.DeliveryContinuationReturned
			if terminalFirst {
				want = worklifetime.DeliveryContinuationTerminal
			} else if _, err := old.Resolve(context.Background(), worklifetime.DeliveryContinuationConsume); err == nil {
				t.Fatal("retired predecessor admitted an execution attempt")
			}
			if resolution, err := old.Resolve(context.Background(), worklifetime.DeliveryContinuationReturn); err != nil || resolution != want {
				t.Fatalf("accepted cleanup: %v %v", resolution, err)
			}
			if _, err := old.Resolve(context.Background(), worklifetime.DeliveryContinuationReturn); err == nil {
				t.Fatal("repeated predecessor settlement succeeded")
			}
			if result, err := successor.Acquire(current.DeliveryID()); err != nil || result.Disposition() != worklifetime.DeliveryAlreadyOwned {
				t.Fatalf("predecessor changed successor: %+v %v", result, err)
			}
			if _, err := current.Resolve(context.Background(), worklifetime.DeliveryContinuationConsume); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCoordinatorSynchronousDeferralDoesNotScheduleItsOwnRetry(t *testing.T) {
	authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
	defer cleanup()
	evt, route := coordinatorTestEvent("synchronous-deferral"), coordinatorTestAgentRoute(t, "missing")
	id, err := runtimedelivery.DeliveryID(evt.ID(), route)
	if err != nil {
		t.Fatal(err)
	}
	store := &coordinatorTestStore{pages: []runtimedelivery.ContinuationPage{{
		Items: []runtimedelivery.ContinuationItem{{DeliveryID: id, Event: evt, Disposition: runtimedelivery.ClaimAcquired, Snapshot: runtimedelivery.Snapshot{DeliveryID: id, Route: route, Authority: authority, Status: runtimedelivery.StatusPending}}}, Exhausted: true,
	}}}
	var c *Coordinator
	dispatcher := electionDispatcher(func(ctx context.Context, _ events.Event, _ events.DeliveryRoute) DispatchResult {
		cap, err := acquireCoordinatorTestCapability(c, id)
		if err != nil {
			return Fatal(err)
		}
		guard, err := worklifetime.NewDeliveryContinuationGuard(ctx, cap)
		if err != nil {
			return Fatal(err)
		}
		if _, err := guard.Complete(nil); err != nil {
			return Fatal(err)
		}
		return Deferred(DispatchWakeAgentRouteLifecycle)
	})
	c, err = New(store, authority, owner, dispatcher, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, wake, err := c.scan(context.Background(), false); err != nil || wake {
		t.Fatalf("scan wake=%v err=%v", wake, err)
	}
	job := <-c.jobs
	if err := job.lease.Done(); err != nil {
		t.Fatal(err)
	}
	c.completeDispatchWithWake(job.deliveryID, nil, DispatchTransferred, 0)
	select {
	case <-c.wake:
		t.Fatal("synchronous deferral scheduled its own retry without a named lifecycle transition")
	default:
	}
	c.Signal()
	select {
	case <-c.wake:
	default:
		t.Fatal("named lifecycle wake was lost")
	}
}

func TestCoordinatorRearmsReturnedCarrierAfterAlreadyOwnedReservation(t *testing.T) {
	for _, returned := range []bool{false, true} {
		authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
		defer cleanup()
		evt, route := coordinatorTestEvent("reserved-return"), coordinatorTestAgentRoute(t, "receiver")
		id, err := runtimedelivery.DeliveryID(evt.ID(), route)
		if err != nil {
			t.Fatal(err)
		}
		page := runtimedelivery.ContinuationPage{Items: []runtimedelivery.ContinuationItem{{DeliveryID: id, Event: evt, Disposition: runtimedelivery.ClaimAcquired, Snapshot: runtimedelivery.Snapshot{DeliveryID: id, Route: route, Authority: authority, Status: runtimedelivery.StatusPending}}}, Exhausted: true}
		var c *Coordinator
		var acquisition worklifetime.DeliveryAcquisition
		c, err = New(&coordinatorTestStore{pages: []runtimedelivery.ContinuationPage{page, page, page}}, authority, owner, electionDispatcher(func(context.Context, events.Event, events.DeliveryRoute) DispatchResult {
			if acquisition, err = c.Acquire(id); err != nil {
				return Fatal(err)
			}
			if acquisition.Disposition() == worklifetime.DeliveryAlreadyOwned {
				return AlreadyOwned()
			}
			return Transferred()
		}), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer c.finish(t.Context(), func() {}, nil, nil, false)
		scan := func(wantJobs int) {
			if _, wake, err := c.scan(t.Context(), true); err != nil || wake || len(c.jobs) != wantJobs {
				t.Fatalf("scan: jobs=%d want=%d timer=%t err=%v", len(c.jobs), wantJobs, wake, err)
			}
		}
		scan(1)
		carrier, err := acquireCoordinatorTestCapability(c, id)
		if err != nil {
			t.Fatal(err)
		}
		job := <-c.jobs
		disposition, err := c.dispatchAttempt(t.Context(), job)
		if err != nil || disposition != DispatchAlreadyOwned || acquisition.Disposition() != worklifetime.DeliveryAlreadyOwned {
			t.Fatalf("first job did not lose to the exact carrier: %v, %v", acquisition.Disposition(), err)
		}
		if returned {
			if resolution, err := carrier.Resolve(t.Context(), worklifetime.DeliveryContinuationReturn); err != nil || resolution != worklifetime.DeliveryContinuationReturned || len(c.wake) != 1 {
				t.Fatalf("queued carrier did not return and signal: %v, %v", resolution, err)
			}
			<-c.wake
			scan(0)
		}
		c.completeDispatchWithWake(job.deliveryID, nil, disposition, job.wakeVersion)
		if _, held := c.reserved[id]; held || (len(c.wake) == 1) != returned {
			t.Fatalf("after reservation clearance: held=%t wake=%d, want wake=%t", held, len(c.wake), returned)
		}
		if returned {
			<-c.wake
			scan(1)
			job = <-c.jobs
			_, err = c.dispatchAttempt(t.Context(), job)
			if next, acquired := acquisition.Acquired(); err != nil || job.deliveryID != id || !acquired || next == carrier || next.DeliveryID() != id {
				t.Fatalf("rearmed scan did not transfer the exact delivery to a new carrier: %v, %v", acquisition.Disposition(), err)
			}
		}
	}
}

// A publication that gives a delivery back unqueued says nothing of its own.
// Whoever was turned away meanwhile gets one more look, which isn't progress:
// two deliveries that nobody can take up must not keep each other awake.
func TestCoordinatorLooksOnceMoreForAReturnThatTurnedALookAway(t *testing.T) {
	authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
	defer cleanup()
	c, err := New(&coordinatorTestStore{}, authority, owner, &coordinatorTestDispatcher{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"first", "second"} {
		c.entries[id] = entry{state: ownershipCoordinator}
	}
	giveBack := func(id string, turnAway bool) int {
		t.Helper()
		carrier, err := acquireCoordinatorTestCapability(c, id)
		if err != nil {
			t.Fatal(err)
		}
		if turnAway {
			if other, err := c.Acquire(id); err != nil || other.Disposition() != worklifetime.DeliveryAlreadyOwned {
				t.Fatalf("second taker=%v err=%v", other.Disposition(), err)
			}
		}
		if result, err := carrier.Resolve(t.Context(), worklifetime.DeliveryContinuationReturnUnqueued); err != nil || result != worklifetime.DeliveryContinuationReturned {
			t.Fatalf("return=%v err=%v", result, err)
		}
		looks := len(c.wake)
		if looks != 0 {
			<-c.wake
		}
		return looks
	}
	for _, id := range []string{"first", "second"} {
		if looks := giveBack(id, true); looks != 1 {
			t.Errorf("%s turned a look away and got %d more, want 1", id, looks)
		}
		if looks := giveBack(id, false); looks != 0 {
			t.Errorf("%s turned nobody away and still woke the search", id)
		}
	}
	if version := c.wakeVersion.Load(); version != 0 {
		t.Errorf("the extra looks count as %d steps of progress", version)
	}
}

// The receiver can give a delivery back before the job that handed it over has
// ended. The search that this wakes skips the delivery, so the job looks again.
func TestCoordinatorLooksAgainWhenTheReceiverGaveItBackBeforeTheJobEnded(t *testing.T) {
	for _, returned := range []bool{false, true} {
		authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
		defer cleanup()
		evt, route := coordinatorTestEvent("early-return"), coordinatorTestAgentRoute(t, "receiver")
		id, err := runtimedelivery.DeliveryID(evt.ID(), route)
		if err != nil {
			t.Fatal(err)
		}
		page := runtimedelivery.ContinuationPage{Items: []runtimedelivery.ContinuationItem{{DeliveryID: id, Event: evt, Disposition: runtimedelivery.ClaimAcquired, Snapshot: runtimedelivery.Snapshot{DeliveryID: id, Route: route, Authority: authority, Status: runtimedelivery.StatusPending}}}, Exhausted: true}
		var c *Coordinator
		var receiver worklifetime.DeliveryContinuation
		c, err = New(&coordinatorTestStore{pages: []runtimedelivery.ContinuationPage{page, page}}, authority, owner, electionDispatcher(func(context.Context, events.Event, events.DeliveryRoute) DispatchResult {
			if receiver, err = acquireCoordinatorTestCapability(c, id); err != nil {
				return Fatal(err)
			}
			return Transferred()
		}), nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.scan(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		job := <-c.jobs
		disposition, err := c.dispatchAttempt(t.Context(), job)
		if err != nil || disposition != DispatchTransferred {
			t.Fatalf("hand-over=%v err=%v", disposition, err)
		}
		if returned {
			if _, err := receiver.Resolve(t.Context(), worklifetime.DeliveryContinuationReturn); err != nil {
				t.Fatal(err)
			}
			<-c.wake
			if _, _, err := c.scan(t.Context(), true); err != nil || len(c.jobs) != 0 {
				t.Fatalf("the search didn't skip the delivery: jobs=%d err=%v", len(c.jobs), err)
			}
		}
		c.completeDispatchWithWake(job.deliveryID, nil, disposition, job.wakeVersion)
		if looks := len(c.wake); (looks == 1) != returned {
			t.Errorf("given back=%t: %d more looks", returned, looks)
		}
	}
}

// onePlaceTestStore lists the waiting deliveries at every look and counts them.
type onePlaceTestStore struct {
	*coordinatorTestStore
	items []runtimedelivery.ContinuationItem
	taken map[string]bool
	looks int
}

func (s *onePlaceTestStore) ScanDeliveryContinuations(context.Context, runtimedelivery.ExecutionAuthority, runtimedelivery.ContinuationCursor, int) (runtimedelivery.ContinuationPage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.looks++
	page := runtimedelivery.ContinuationPage{Exhausted: true}
	for _, item := range s.items {
		if s.taken[item.DeliveryID] {
			item.Disposition = runtimedelivery.ClaimBusy
		}
		page.Items = append(page.Items, item)
	}
	return page, nil
}

// Two messages wait for one place. Their publications turned the search away
// and give both back: one is taken, the other waits. The search looks a few
// times and then rests until the place is free again.
func TestCoordinatorTwoWaitingMessagesDoNotKeepTheSearchAwake(t *testing.T) {
	authority, owner, cleanup := coordinatorTestAuthorityAndOwner(t)
	defer cleanup()
	store := &onePlaceTestStore{coordinatorTestStore: &coordinatorTestStore{}, taken: map[string]bool{}}
	for _, name := range []string{"one", "two"} {
		evt, route := coordinatorTestEvent("waiting-"+name), coordinatorTestAgentRoute(t, "receiver-"+name)
		id, err := runtimedelivery.DeliveryID(evt.ID(), route)
		if err != nil {
			t.Fatal(err)
		}
		store.items = append(store.items, runtimedelivery.ContinuationItem{DeliveryID: id, Event: evt, Disposition: runtimedelivery.ClaimAcquired, Snapshot: runtimedelivery.Snapshot{DeliveryID: id, Route: route, Authority: authority, Status: runtimedelivery.StatusPending}})
	}
	read := func() (looks, taken int) {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.looks, len(store.taken)
	}
	turnedAway, places := make(chan string, 16), 1
	var c *Coordinator
	c, err := New(store, authority, owner, electionDispatcher(func(ctx context.Context, evt events.Event, route events.DeliveryRoute) DispatchResult {
		id, err := runtimedelivery.DeliveryID(evt.ID(), route)
		if err != nil {
			return Fatal(err)
		}
		acquisition, err := c.Acquire(id)
		if err != nil {
			return Fatal(err)
		}
		carrier, acquired := acquisition.Acquired()
		if !acquired {
			turnedAway <- id
			return AlreadyOwned()
		}
		store.mu.Lock()
		free := places > 0
		if free {
			places--
			store.taken[id] = true
		}
		store.mu.Unlock()
		if !free {
			if _, err := carrier.Resolve(ctx, worklifetime.DeliveryContinuationReturnUnqueued); err != nil {
				return Fatal(err)
			}
			return Deferred(DispatchWakeAgentRouteLifecycle)
		}
		if _, err := carrier.Resolve(ctx, worklifetime.DeliveryContinuationConsume); err != nil {
			return Fatal(err)
		}
		return Transferred()
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	var publications []worklifetime.DeliveryContinuation
	for _, item := range store.items {
		c.entries[item.DeliveryID] = entry{state: ownershipCoordinator}
		carrier, err := acquireCoordinatorTestCapability(c, item.DeliveryID)
		if err != nil {
			t.Fatal(err)
		}
		publications = append(publications, carrier)
	}
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer c.Retire(context.Background())
	for range publications {
		select {
		case <-turnedAway:
		case <-time.After(10 * time.Second):
			t.Fatal("the search didn't come while the publications held the messages")
		}
	}
	before, _ := read()
	for _, publication := range publications {
		if _, err := publication.Resolve(t.Context(), worklifetime.DeliveryContinuationReturnUnqueued); err != nil {
			t.Fatal(err)
		}
	}
	takenBy := func(want int) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
			if _, taken := read(); taken == want {
				return
			} else if time.Now().After(deadline) {
				t.Fatalf("%d messages were taken, want %d", taken, want)
			}
		}
	}
	takenBy(1)
	time.Sleep(200 * time.Millisecond)
	rested, _ := read()
	if rested-before > 6 {
		t.Errorf("two waiting messages caused %d looks", rested-before)
	}
	time.Sleep(200 * time.Millisecond)
	if looks, _ := read(); looks != rested {
		t.Errorf("the search went on looking: %d times in 200 ms", looks-rested)
	}
	store.mu.Lock()
	places++
	store.mu.Unlock()
	c.Signal()
	takenBy(2)
}
