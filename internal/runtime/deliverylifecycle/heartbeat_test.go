package deliverylifecycle

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/events"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/google/uuid"
)

type heartbeatTestStore struct {
	Store

	mu              sync.Mutex
	renewals        int
	failAt          int
	cleanupAt       int
	cleanupErr      error
	missingAckAt    int
	wrongSnapshotAt int
	renewed         chan int
}

func (s *heartbeatTestStore) RenewClaim(_ context.Context, claim Claim) (ClaimCommit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewals++
	if s.renewed != nil {
		select {
		case s.renewed <- s.renewals:
		default:
		}
	}
	if s.failAt > 0 && s.renewals >= s.failAt {
		return ClaimCommit{}, errors.New("renewal rejected")
	}
	if s.missingAckAt > 0 && s.renewals >= s.missingAckAt {
		return ClaimCommit{}, nil
	}
	now := time.Now().UTC()
	routeIdentity, err := events.ParseDeliveryRouteIdentity(claim.RouteIdentity())
	if err != nil {
		return ClaimCommit{}, err
	}
	commit := ClaimCommit{Snapshot: Snapshot{
		DeliveryID: claim.DeliveryID(), RunID: claim.RunID(), RouteIdentity: routeIdentity,
		ClaimVersion: claim.Version(), SubscriberClass: claim.SubscriberClass(), SubscriberID: claim.SubscriberID(),
		Status: StatusInProgress, UpdatedAt: now, ClaimExpiresAt: now.Add(DefaultLeaseTTL),
	}, Acknowledged: true}
	if s.wrongSnapshotAt > 0 && s.renewals >= s.wrongSnapshotAt {
		commit.Snapshot.RunID = uuid.NewString()
	}
	if s.cleanupAt > 0 && s.renewals >= s.cleanupAt {
		return commit, s.cleanupErr
	}
	return commit, nil
}

func TestClaimHeartbeatAcknowledgedCleanupKeepsExactClaimLive(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	cleanup := errors.New("renewal cleanup failed after commit")
	store := &heartbeatTestStore{cleanupAt: 1, cleanupErr: cleanup, renewed: make(chan int, 8)}
	claim := heartbeatTestClaim()
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, claim, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("start acknowledged heartbeat: %v", err)
	}
	for store.renewalCount() < 2 {
		select {
		case <-store.renewed:
		case <-time.After(time.Second):
			t.Fatal("acknowledged periodic renewal did not continue")
		}
	}
	if err := heartbeat.Context().Err(); err != nil {
		t.Fatalf("acknowledged cleanup retired handler: %v", err)
	}
	guard, err := heartbeat.BeginSettlement()
	if err != nil {
		t.Fatalf("acknowledged pre-settlement renewal refused claim: %v", err)
	}
	guard.Abort()
	if err := heartbeat.Stop(); err != nil {
		t.Fatalf("acknowledged cleanup classified as authority failure: %v", err)
	}
	if err := heartbeat.CleanupDiagnostic(); !errors.Is(err, cleanup) {
		t.Fatalf("heartbeat diagnostic = %v, want cleanup error", err)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestClaimHeartbeatUnacknowledgedRenewalFailsClosedWithoutStoreError(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{missingAckAt: 1}
	if heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), 5*time.Millisecond); heartbeat != nil || err == nil || !strings.Contains(err.Error(), "did not acknowledge") {
		t.Fatalf("unacknowledged start = heartbeat:%v err:%v", heartbeat, err)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A stop that begins after an agent's message was admitted and claimed must not
// refuse the claim's heartbeat; without that admission it still does.
func TestClaimHeartbeatContinuesAcceptedAgentMessageAfterFence(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	manager, err := worklifetime.NewManagerRunOccurrence(context.Background(), owner, worklifetime.ManagerRunIdentity{Generation: 1})
	if err != nil {
		t.Fatal(err)
	}
	admission, err := manager.BeginDispatch(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(admission.Done(), manager.RetireAndWait(context.Background())); err != nil {
			t.Error(err)
		}
	})
	if err := errors.Join(manager.Fence(), owner.Fence()); err != nil {
		t.Fatal(err)
	}
	store := &heartbeatTestStore{}
	if heartbeat, err := StartClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim()); heartbeat != nil || !errors.Is(err, worklifetime.ErrAdmissionFenced) || store.renewalCount() != 0 {
		t.Fatalf("heartbeat without an accepted message after the fence: %v %v renewals=%d", heartbeat, err, store.renewalCount())
	}
	heartbeat, err := StartClaimHeartbeat(admission.Context(), owner, store, heartbeatTestClaim())
	if err != nil {
		t.Fatalf("heartbeat of an accepted message after the fence: %v", err)
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatal(err)
	}
}

func TestClaimHeartbeatConsumesAtomicClaimAndSettlementRenewals(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	admission, err := owner.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	store := &heartbeatTestStore{}
	claim := heartbeatTestClaim()
	if heartbeat, err := StartClaimHeartbeatFromClaim(admission.Context(), admission, owner, store, claim, ClaimCommit{}); heartbeat != nil || err == nil {
		t.Fatalf("missing atomic claim renewal admitted: %v %v", heartbeat, err)
	}
	// A stop closes the owner between the claim and its heartbeat.
	if err := owner.Fence(); err != nil {
		t.Fatal(err)
	}
	committed, err := store.RenewClaim(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	committed.Snapshot.RunID = uuid.NewString()
	if heartbeat, err := StartClaimHeartbeatFromClaim(admission.Context(), admission, owner, store, claim, committed); heartbeat != nil || err == nil {
		t.Fatalf("wrong exact claim renewal admitted: %v %v", heartbeat, err)
	}
	committed.Snapshot.RunID = claim.RunID()
	heartbeat, err := StartClaimHeartbeatFromClaim(admission.Context(), admission, owner, store, claim, committed)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.renewalCount(); got != 1 {
		t.Fatalf("startup added standalone renewal after atomic claim: %d", got)
	}
	guard, err := heartbeat.BeginSettlementInMutation()
	if err != nil {
		t.Fatal(err)
	}
	if got := store.renewalCount(); got != 1 {
		t.Fatalf("atomic settlement guard added standalone renewal: %d", got)
	}
	if err := guard.MarkCommitted(); err != nil {
		t.Fatal(err)
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatal(err)
	}
	if got := store.renewalCount(); got != 1 {
		t.Fatalf("terminal claim added standalone renewal: %d", got)
	}
	if err := admission.Done(); err != nil {
		t.Fatal(err)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestClaimHeartbeatAcknowledgedWrongClaimFailsClosedDespiteCleanupError(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	cleanup := errors.New("postcommit cleanup")
	store := &heartbeatTestStore{wrongSnapshotAt: 1, cleanupAt: 1, cleanupErr: cleanup}
	if heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), 5*time.Millisecond); heartbeat != nil || err == nil || !strings.Contains(err.Error(), "does not match exact claim") || !errors.Is(err, cleanup) {
		t.Fatalf("wrong acknowledged claim started handler: heartbeat=%v err=%v", heartbeat, err)
	}
}

func (s *heartbeatTestStore) renewalCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renewals
}

func TestClaimHeartbeatRenewsBeforeDuringAndAfterExecution(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{renewed: make(chan int, 4)}
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), 5*time.Millisecond)
	if err != nil {
		t.Fatalf("start heartbeat: %v", err)
	}
	for store.renewalCount() < 2 {
		select {
		case <-store.renewed:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for periodic renewal")
		}
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatalf("stop heartbeat: %v", err)
	}
	if got := store.renewalCount(); got < 3 {
		t.Fatalf("renewals = %d, want immediate, periodic, and final renewal", got)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatalf("wait for heartbeat ownership: %v", err)
	}
}

func TestClaimHeartbeatDerivesDefaultCadenceFromRenewedLease(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{}
	heartbeat, err := StartClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim())
	if err != nil {
		t.Fatalf("start default heartbeat: %v", err)
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatalf("stop default heartbeat: %v", err)
	}
	if got := store.renewalCount(); got != 2 {
		t.Fatalf("renewals = %d, want immediate and final renewal", got)
	}
}

func TestClaimHeartbeatCancelsHandlerWhenRenewalFails(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{failAt: 2}
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), time.Millisecond)
	if err != nil {
		t.Fatalf("start heartbeat: %v", err)
	}
	select {
	case <-heartbeat.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("handler context was not canceled after renewal failure")
	}
	if err := heartbeat.Stop(); err == nil || !strings.Contains(err.Error(), "renew delivery claim during execution") {
		t.Fatalf("stop heartbeat error = %v, want renewal failure", err)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatalf("wait for failed heartbeat ownership: %v", err)
	}
}

func TestClaimHeartbeatFailsClosedWhenFinalRenewalIsRejected(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{failAt: 2}
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), DefaultLeaseTTL-time.Minute)
	if err != nil {
		t.Fatalf("start heartbeat: %v", err)
	}
	if err := heartbeat.Stop(); err == nil || !strings.Contains(err.Error(), "renew delivery claim after execution") {
		t.Fatalf("stop heartbeat error = %v, want final renewal failure", err)
	}
	if err := owner.WaitForQuiescence(context.Background()); err != nil {
		t.Fatalf("wait for final-renewal heartbeat ownership: %v", err)
	}
}

func TestClaimHeartbeatRenewalHandoffPausesAndResumesGenerationOwner(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{renewed: make(chan int, 8)}
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, heartbeatTestClaim(), 2*time.Millisecond)
	if err != nil {
		t.Fatalf("start heartbeat: %v", err)
	}
	if contextual, ok := ClaimHeartbeatFromContext(heartbeat.Context()); !ok || contextual != heartbeat {
		t.Fatal("heartbeat context did not retain the exact renewal owner")
	}
	handoff, err := heartbeat.BeginRenewalHandoff()
	if err != nil {
		t.Fatalf("begin renewal handoff: %v", err)
	}
	drained := false
	for !drained {
		select {
		case <-store.renewed:
		default:
			drained = true
		}
	}
	baseline := store.renewalCount()
	select {
	case renewal := <-store.renewed:
		if renewal > baseline {
			t.Fatalf("generation heartbeat renewed during handoff: renewal=%d baseline=%d", renewal, baseline)
		}
	case <-time.After(20 * time.Millisecond):
	}
	handoff.Finish()
	for store.renewalCount() == baseline {
		select {
		case <-store.renewed:
		case <-time.After(time.Second):
			t.Fatal("generation heartbeat did not resume after handoff")
		}
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatalf("stop heartbeat: %v", err)
	}
}

func TestClaimHeartbeatCommittedSettlementKeepsHandlerContextUntilPostCommitJoin(t *testing.T) {
	owner := newHeartbeatTestOwner(t)
	store := &heartbeatTestStore{}
	claim := heartbeatTestClaim()
	heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, claim, DefaultLeaseTTL-time.Minute)
	if err != nil {
		t.Fatalf("start heartbeat: %v", err)
	}
	contextClaim, ok := ClaimFromContext(heartbeat.Context())
	if !ok || !contextClaim.Same(claim) {
		t.Fatal("heartbeat handler context did not retain the exact claim")
	}
	guard, err := heartbeat.BeginSettlement()
	if err != nil {
		t.Fatalf("begin settlement: %v", err)
	}
	if err := guard.MarkCommitted(); err != nil {
		t.Fatalf("mark committed settlement: %v", err)
	}
	select {
	case <-heartbeat.Context().Done():
		t.Fatal("committed settlement canceled handler before post-commit work returned")
	case <-time.After(20 * time.Millisecond):
	}
	if err := heartbeat.Stop(); err != nil {
		t.Fatalf("join committed heartbeat: %v", err)
	}
	select {
	case <-heartbeat.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("joined heartbeat left handler context live")
	}
}

func newHeartbeatTestOwner(t *testing.T) *worklifetime.RuntimeOccurrence {
	t.Helper()
	process := worklifetime.NewProcess()
	owner, err := process.NewRuntime(context.Background(), worklifetime.RuntimeIdentity{
		RuntimeInstanceID: "delivery-heartbeat-runtime",
		BundleHash:        "delivery-heartbeat-bundle",
	})
	if err != nil {
		t.Fatalf("new heartbeat work owner: %v", err)
	}
	t.Cleanup(func() {
		if _, err := owner.RetireAndWait(context.Background()); err != nil {
			t.Errorf("retire heartbeat work owner: %v", err)
		}
		process.Retire()
		if _, err := process.Join(context.Background()); err != nil {
			t.Errorf("join heartbeat process owner: %v", err)
		}
	})
	return owner
}

func heartbeatTestClaim() Claim {
	return Claim{
		deliveryID:    uuid.NewString(),
		runID:         uuid.NewString(),
		routeIdentity: "delivery-route-v2:sha256:" + strings.Repeat("a", 64),
		token:         uuid.NewString(),
		version:       1,
		class:         SubscriberAgent,
		subscriberID:  "agent-a",
	}
}

func TestClaimSameIncludesOpaqueFencingToken(t *testing.T) {
	claim := heartbeatTestClaim()
	if !claim.Same(claim) {
		t.Fatal("exact claim did not match itself")
	}
	foreign := claim
	foreign.token = uuid.NewString()
	if claim.Same(foreign) {
		t.Fatal("claim matched a foreign fencing token")
	}
}

func TestClaimHeartbeatRetirementRetainsExactSettlementOwnership(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		t.Run(map[bool]string{false: "settled", true: "store_fence_wins"}[rejected], func(t *testing.T) {
			owner := newHeartbeatTestOwner(t)
			store := &heartbeatTestStore{}
			if rejected {
				store.failAt = 2
			}
			claim := heartbeatTestClaim()
			heartbeat, err := startClaimHeartbeat(context.Background(), owner, store, claim, DefaultLeaseTTL-time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = heartbeat.Stop() }()
			owner.Retire()
			<-heartbeat.done
			if owner.ActiveCount() != 1 {
				t.Fatal("retirement released accepted settlement ownership before its handler finished")
			}
			guard, err := heartbeat.BeginSettlement()
			if rejected {
				if err == nil || guard != nil {
					t.Fatal("retired handler bypassed selected-store claim fencing")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				settlement := guard.Context()
				actual, ok := ClaimFromContext(settlement)
				if !ok || !actual.Same(claim) || settlement.Err() != nil {
					t.Fatal("settlement lost exact accepted claim or used canceled execution context")
				}
				actualOwner, ok := worklifetime.OccurrenceFromContext(settlement)
				if !ok || actualOwner != owner {
					t.Fatal("settlement detached from its retired occurrence")
				}
				if lease, err := actualOwner.Begin(settlement); err == nil {
					_ = lease.Done()
					t.Fatal("settlement context admitted new work after retirement")
				}
				if err := guard.Finish(true); err != nil {
					t.Fatal(err)
				}
			}
			if err := heartbeat.Stop(); (err != nil) != rejected {
				t.Fatalf("stop must preserve exact settlement failure: %v", err)
			}
			if owner.ActiveCount() != 0 {
				t.Fatal("completed settlement retained its work lease")
			}
		})
	}
}
