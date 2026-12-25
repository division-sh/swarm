package deliverylifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/events"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
)

// ClaimHeartbeat retains one exact claim while its handler is executing. Its
// process-local loop is admitted to and joined by the same runtime generation.
type ClaimHeartbeat struct {
	ctx        context.Context
	cancel     context.CancelCauseFunc
	stop       chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	leaseOnce  sync.Once
	renewMu    sync.Mutex
	errMu      sync.Mutex
	renewErr   error
	cleanupErr error
	release    func() error
	store      Store
	claim      Claim
	startedAt  time.Time
	settled    bool
}

type claimHeartbeatContextKey struct{}

// ClaimRenewalHandoff pauses the generation-owned renewal loop while a
// process-owned provider tail renews the same exact claim atomically with its
// effect authority.
type ClaimRenewalHandoff struct {
	heartbeat *ClaimHeartbeat
	once      sync.Once
}

// ClaimSettlementGuard excludes periodic renewal while the exact selected-
// store settlement transaction commits. It is intentionally tied to one
// heartbeat and cannot settle or mutate a different claim.
type ClaimSettlementGuard struct {
	heartbeat *ClaimHeartbeat
	once      sync.Once
}

// Context retains the accepted claim's occurrence and authority while permitting
// its final selected-store settlement after execution cancellation. The heartbeat
// lease remains owned until Stop; this context cannot authorize another claim.
func (g *ClaimSettlementGuard) Context() context.Context {
	return context.WithoutCancel(g.heartbeat.ctx)
}

// MarkCommitted records terminal selected-store settlement and releases the
// renewal exclusion without canceling the handler context. The caller stops
// and joins the heartbeat after all declared post-commit work returns.
func (g *ClaimSettlementGuard) MarkCommitted() error {
	if g == nil || g.heartbeat == nil {
		return fmt.Errorf("delivery claim settlement guard is required")
	}
	g.once.Do(func() {
		g.heartbeat.settled = true
		g.heartbeat.renewMu.Unlock()
	})
	return nil
}

// Abort releases settlement exclusion after a transaction rollback so the
// heartbeat can retain the claim for the caller's failure settlement.
func (g *ClaimSettlementGuard) Abort() {
	if g == nil || g.heartbeat == nil {
		return
	}
	g.once.Do(func() { g.heartbeat.renewMu.Unlock() })
}

func StartClaimHeartbeat(ctx context.Context, owner worklifetime.Occurrence, store Store, claim Claim) (*ClaimHeartbeat, error) {
	return startClaimHeartbeat(ctx, owner, store, claim, 0)
}

// StartClaimHeartbeatFromClaim consumes renewal evidence committed atomically
// with the exact claim. Recovery claims still use StartClaimHeartbeat. The
// admission that preceded the claim covers the heartbeat too, so a stop that
// begins in between cannot refuse it. Its holder releases it after Stop.
func StartClaimHeartbeatFromClaim(ctx context.Context, admission *worklifetime.Lease, owner worklifetime.Occurrence, store Store, claim Claim, renewal ClaimCommit) (*ClaimHeartbeat, error) {
	if admission == nil {
		return nil, errors.New("delivery claim heartbeat requires the admission of its claim")
	}
	if !renewal.Acknowledged || renewal.Snapshot.DeliveryID == "" {
		return nil, errors.New("delivery claim transaction did not acknowledge its pre-execution renewal")
	}
	return startClaimHeartbeatWithRenewal(ctx, admission, owner, store, claim, renewal, 0)
}

func startClaimHeartbeat(ctx context.Context, owner worklifetime.Occurrence, store Store, claim Claim, interval time.Duration) (*ClaimHeartbeat, error) {
	return startClaimHeartbeatWithRenewal(ctx, nil, owner, store, claim, ClaimCommit{}, interval)
}

func startClaimHeartbeatWithRenewal(ctx context.Context, admission *worklifetime.Lease, owner worklifetime.Occurrence, store Store, claim Claim, renewal ClaimCommit, interval time.Duration) (*ClaimHeartbeat, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if contextual, ok := worklifetime.OccurrenceFromContext(ctx); ok {
		owner = contextual
	}
	if owner == nil {
		return nil, fmt.Errorf("delivery claim heartbeat requires a runtime work occurrence")
	}
	if store == nil || !claim.valid() {
		return nil, fmt.Errorf("delivery claim heartbeat requires a current claim owner")
	}
	workCtx, release := ctx, func() error { return nil }
	if admission == nil {
		// An agent's message was admitted before its claim. The heartbeat goes on
		// under that admission, so a stop in between cannot refuse it as new work.
		begin := owner.Begin
		if accepted, ok := owner.(interface {
			BeginAcceptedDescendant(context.Context) (*worklifetime.Lease, error)
		}); ok {
			begin = accepted.BeginAcceptedDescendant
		}
		workLease, err := begin(ctx)
		if err != nil {
			return nil, fmt.Errorf("admit delivery claim heartbeat: %w", err)
		}
		workCtx, release = workLease.Context(), workLease.Done
	}
	commit, err := renewal, error(nil)
	if renewal.Snapshot.DeliveryID == "" {
		commit, err = store.RenewClaim(workCtx, claim)
	}
	if !commit.Acknowledged {
		_ = release()
		return nil, fmt.Errorf("renew delivery claim before execution: %w", unacknowledgedRenewalError(err))
	}
	snapshot := commit.Snapshot
	if !renewalSnapshotMatchesClaim(snapshot, claim) {
		_ = release()
		return nil, errors.Join(err, fmt.Errorf("renew delivery claim before execution: acknowledged snapshot does not match exact claim"))
	}
	leaseTTL := snapshot.ClaimExpiresAt.Sub(snapshot.UpdatedAt)
	if leaseTTL <= 0 {
		_ = release()
		return nil, fmt.Errorf("renewed delivery claim did not report a positive lease")
	}
	if interval == 0 {
		interval = leaseTTL / 3
	}
	if interval <= 0 || interval >= leaseTTL {
		_ = release()
		return nil, fmt.Errorf("delivery claim heartbeat interval must be positive and shorter than the claim lease")
	}
	heartbeatCtx, cancel := context.WithCancelCause(worklifetime.WithOccurrence(workCtx, owner))
	h := &ClaimHeartbeat{
		ctx: heartbeatCtx, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{}), release: release,
		store: store, claim: claim, startedAt: time.Now(),
	}
	h.ctx = WithClaim(context.WithValue(h.ctx, claimHeartbeatContextKey{}, h), claim)
	if err != nil {
		h.recordRenewalDiagnostic("renew delivery claim before execution", err)
	}
	go h.run(store, claim, interval)
	return h, nil
}

// ClaimHeartbeatFromContext returns the exact generation-owned claim
// heartbeat, when the caller is executing inside one.
func ClaimHeartbeatFromContext(ctx context.Context) (*ClaimHeartbeat, bool) {
	if ctx == nil {
		return nil, false
	}
	heartbeat, ok := ctx.Value(claimHeartbeatContextKey{}).(*ClaimHeartbeat)
	return heartbeat, ok && heartbeat != nil
}

// Owns reports whether this heartbeat protects the exact fenced claim.
func (h *ClaimHeartbeat) Owns(claim Claim) bool {
	return h != nil && h.claim.Same(claim)
}

// ExecutionDuration reports process-local handler time for delivery outcome
// diagnostics. Durable settlement does not use it for ordering or authority.
func (h *ClaimHeartbeat) ExecutionDuration() time.Duration {
	if h == nil || h.startedAt.IsZero() {
		return 0
	}
	return time.Since(h.startedAt)
}

// BeginRenewalHandoff excludes the generation-owned renewal loop until Finish.
// The new owner must establish its durable lease while this handoff is held.
func (h *ClaimHeartbeat) BeginRenewalHandoff() (*ClaimRenewalHandoff, error) {
	if h == nil {
		return nil, fmt.Errorf("delivery claim renewal handoff requires a heartbeat")
	}
	h.renewMu.Lock()
	if err := h.currentRenewalError(); err != nil {
		h.renewMu.Unlock()
		return nil, err
	}
	if h.settled {
		h.renewMu.Unlock()
		return nil, fmt.Errorf("delivery claim heartbeat is already settled")
	}
	if err := h.ctx.Err(); err != nil {
		h.renewMu.Unlock()
		return nil, fmt.Errorf("delivery claim heartbeat cannot transfer after retirement: %w", err)
	}
	return &ClaimRenewalHandoff{heartbeat: h}, nil
}

func (h *ClaimRenewalHandoff) Finish() {
	if h == nil || h.heartbeat == nil {
		return
	}
	h.once.Do(func() { h.heartbeat.renewMu.Unlock() })
}

// BeginSettlement renews the claim immediately and prevents the heartbeat
// loop from issuing another renewal until the terminal/retry commit finishes.
func (h *ClaimHeartbeat) BeginSettlement() (*ClaimSettlementGuard, error) {
	if h == nil {
		return nil, fmt.Errorf("delivery claim settlement requires a heartbeat")
	}
	h.renewMu.Lock()
	if err := h.currentRenewalError(); err != nil {
		h.renewMu.Unlock()
		return nil, err
	}
	if h.settled {
		h.renewMu.Unlock()
		return nil, fmt.Errorf("delivery claim heartbeat is already settled")
	}
	commit, err := h.store.RenewClaim(context.WithoutCancel(h.ctx), h.claim)
	if !commit.Acknowledged {
		h.recordRenewalFailure("renew delivery claim before settlement", unacknowledgedRenewalError(err))
		h.renewMu.Unlock()
		return nil, h.currentRenewalError()
	}
	if !renewalSnapshotMatchesClaim(commit.Snapshot, h.claim) {
		h.recordRenewalFailure("renew delivery claim before settlement", errors.Join(err, fmt.Errorf("acknowledged snapshot does not match exact claim")))
		h.renewMu.Unlock()
		return nil, h.currentRenewalError()
	}
	if err != nil {
		h.recordRenewalDiagnostic("renew delivery claim before settlement", err)
	}
	return &ClaimSettlementGuard{heartbeat: h}, nil
}

// BeginSettlementInMutation excludes periodic renewal while the selected-store
// mutation renews and settles this exact claim atomically. Only a mutation
// owner that performs both operations may use this guard.
func (h *ClaimHeartbeat) BeginSettlementInMutation() (*ClaimSettlementGuard, error) {
	if h == nil {
		return nil, fmt.Errorf("delivery claim settlement requires a heartbeat")
	}
	h.renewMu.Lock()
	if err := h.currentRenewalError(); err != nil {
		h.renewMu.Unlock()
		return nil, err
	}
	if h.settled {
		h.renewMu.Unlock()
		return nil, fmt.Errorf("delivery claim heartbeat is already settled")
	}
	return &ClaimSettlementGuard{heartbeat: h}, nil
}

// Finish records whether the selected-store settlement committed, releases
// renewal exclusion, and joins the heartbeat. A failed settlement receives a
// final renewal so recovery retains an unambiguous current claim.
func (g *ClaimSettlementGuard) Finish(committed bool) error {
	if g == nil || g.heartbeat == nil {
		return fmt.Errorf("delivery claim settlement guard is required")
	}
	var finishErr error
	g.once.Do(func() {
		h := g.heartbeat
		if committed {
			h.settled = true
		}
		h.renewMu.Unlock()
		finishErr = h.Stop()
	})
	return finishErr
}

func (h *ClaimHeartbeat) Context() context.Context {
	if h == nil || h.ctx == nil {
		return context.Background()
	}
	return h.ctx
}

func (h *ClaimHeartbeat) Stop() error {
	if h == nil {
		return nil
	}
	h.stopOnce.Do(func() { close(h.stop) })
	<-h.done
	h.leaseOnce.Do(func() {
		if err := h.release(); err != nil {
			h.recordRenewalFailure("settle delivery heartbeat work", err)
		}
	})
	h.errMu.Lock()
	defer h.errMu.Unlock()
	return h.renewErr
}

// CleanupDiagnostic reports acknowledged postcommit cleanup errors separately
// from authority failures returned by Stop.
func (h *ClaimHeartbeat) CleanupDiagnostic() error {
	if h == nil {
		return nil
	}
	h.errMu.Lock()
	defer h.errMu.Unlock()
	return h.cleanupErr
}

func (h *ClaimHeartbeat) run(store Store, claim Claim, interval time.Duration) {
	defer close(h.done)
	defer h.cancel(nil)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-h.ctx.Done():
			return
		case <-h.stop:
			h.renew(store, claim, "renew delivery claim after execution")
			return
		case <-ticker.C:
			if !h.renew(store, claim, "renew delivery claim during execution") {
				return
			}
		}
	}
}

func (h *ClaimHeartbeat) renew(store Store, claim Claim, operation string) bool {
	h.renewMu.Lock()
	defer h.renewMu.Unlock()
	if h.settled {
		return true
	}
	// An already-admitted renewal must settle even when retirement cancels
	// execution. The selected store still fences the exact claim token.
	commit, err := store.RenewClaim(context.WithoutCancel(h.ctx), claim)
	if !commit.Acknowledged {
		h.recordRenewalFailure(operation, unacknowledgedRenewalError(err))
		return false
	}
	if !renewalSnapshotMatchesClaim(commit.Snapshot, claim) {
		h.recordRenewalFailure(operation, errors.Join(err, fmt.Errorf("acknowledged snapshot does not match exact claim")))
		return false
	}
	if err != nil {
		h.recordRenewalDiagnostic(operation, err)
	}
	return true
}

func unacknowledgedRenewalError(err error) error {
	if err != nil {
		return err
	}
	return fmt.Errorf("selected store did not acknowledge the delivery claim renewal")
}

func renewalSnapshotMatchesClaim(snapshot Snapshot, claim Claim) bool {
	return snapshot.Status == StatusInProgress &&
		snapshot.ClaimExpiresAt.After(snapshot.UpdatedAt) &&
		snapshot.DeliveryID == claim.DeliveryID() && snapshot.RunID == claim.RunID() &&
		snapshot.ClaimVersion == claim.Version() &&
		snapshot.SubscriberClass == claim.SubscriberClass() && snapshot.SubscriberID == claim.SubscriberID() &&
		events.EncodeDeliveryRouteIdentity(snapshot.RouteIdentity) == claim.RouteIdentity()
}

func (h *ClaimHeartbeat) recordRenewalDiagnostic(operation string, err error) {
	if err == nil {
		return
	}
	diagnostic := fmt.Errorf("%s: %w", operation, err)
	h.errMu.Lock()
	h.cleanupErr = errors.Join(h.cleanupErr, diagnostic)
	h.errMu.Unlock()
	diaglog.ProcessLog(diaglog.LevelWarn, "delivery-claim-heartbeat", "acknowledged renewal cleanup failed", "delivery_id", h.claim.DeliveryID(), "error", diagnostic.Error())
}

func (h *ClaimHeartbeat) currentRenewalError() error {
	h.errMu.Lock()
	defer h.errMu.Unlock()
	return h.renewErr
}

func (h *ClaimHeartbeat) recordRenewalFailure(operation string, err error) {
	h.errMu.Lock()
	h.renewErr = fmt.Errorf("%s: %w", operation, err)
	h.errMu.Unlock()
	h.cancel(err)
}
