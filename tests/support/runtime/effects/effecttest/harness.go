package effecttest

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/runtime/agentframe"
	"github.com/division-sh/swarm/internal/runtime/agentmemory"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/managedcapabilities"
	"github.com/division-sh/swarm/internal/runtime/core/managedexecution"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

type Harness struct {
	mu                    sync.Mutex
	Token                 runtimeeffects.LifecycleToken
	AuthorizeErr          error
	HeartbeatErr          error
	HeartbeatFailAfter    int
	MarkErr               error
	MarkCommitThenErr     bool
	SettleErr             error
	SettleOrigin          bool
	CompletionDisposition runtimeeffects.CompletionSettlementDisposition
	Heartbeats            map[string]int
	Attempts              map[string]runtimeeffects.Attempt
	Authorizations        map[string]runtimeeffects.AuthorizeRequest
	States                map[string]runtimeeffects.State
	Settlements           map[string]runtimeeffects.Settlement
	Completions           map[string]runtimeeffects.CompletionSettlement
	ProjectedSpend        int
	TurnAdapterUnknown    bool
}

func New() *Harness {
	name, err := agentidentity.RuntimeName("effect-test-agent", "effect-test-harness")
	if err != nil {
		panic(err)
	}
	route, err := agentidentity.PresentRoute("effect-test", "instance", "effect-test/instance")
	if err != nil {
		panic(err)
	}
	identity, err := agentidentity.New("00000000-0000-0000-0000-000000000001", name, route)
	if err != nil {
		panic(err)
	}
	return &Harness{
		Token:      runtimeeffects.LifecycleToken{Identity: identity, RuntimeEpoch: 17, AgentID: "effect-test-agent", Generation: 4},
		Heartbeats: map[string]int{}, Attempts: map[string]runtimeeffects.Attempt{}, Authorizations: map[string]runtimeeffects.AuthorizeRequest{},
		States: map[string]runtimeeffects.State{}, Settlements: map[string]runtimeeffects.Settlement{},
		Completions: map[string]runtimeeffects.CompletionSettlement{},
	}
}

func (h *Harness) Context(identity string) context.Context {
	ctx := runtimeeffects.WithLifecycleToken(context.Background(), h.Token)
	ctx = runtimeeffects.WithExecutionMode(ctx, runtimeeffects.ExecutionModeLive)
	ctx = runtimeeffects.WithController(ctx, runtimeeffects.NewCompletionController(h, h, h, h).WithExecutionPosture(executionposture.Live))
	admission, err := managedexecution.New(managedexecution.KindNormalRuntime, h.Token.AgentID, h.Token.Generation, "", "effect-test-actors", sourceartifactfixture.BundleHash, nil)
	if err != nil {
		panic(err)
	}
	ctx = managedexecution.WithAdmission(ctx, admission)
	target := runtimeeffects.UsageTarget{
		Kind: runtimeeffects.UsageTargetAgentTurn, ID: uuid.NewString(), RunID: h.Token.Identity.RunID, AgentID: h.Token.AgentID,
		AgentIdentity: h.Token.Identity, SessionID: uuid.NewString(), Memory: agentmemory.Plan{},
		FlowInstance: h.Token.Identity.FlowInstance(),
	}
	ctx = runtimeeffects.WithUsageTarget(ctx, target)
	surface, err := managedcapabilities.New(managedcapabilities.Plan{
		ActorIdentity: h.Token.Identity, RuntimeMode: "task", Provider: "effect-test", Transport: "api", ProviderContract: "effect-test",
		Authority: managedcapabilities.Authority{
			Kind: managedcapabilities.AuthorityProviderTurn, ID: target.ID, ExecutionKind: managedcapabilities.ExecutionNormalAgent,
			ExecutionAuthorityID: admission.ExecutionAuthorityID, RunID: target.RunID, SessionID: target.SessionID, TurnOrdinal: 1,
		},
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		panic(err)
	}
	ctx = managedcapabilities.WithContext(ctx, surface)
	return runtimeeffects.WithLogicalOperationIdentity(ctx, identity)
}

func (h *Harness) CompletionContext(identity string) context.Context {
	ctx := h.Context(identity)
	target := runtimeeffects.UsageTarget{
		Kind: runtimeeffects.UsageTargetAgentTurn, ID: "11111111-1111-4111-8111-111111111111",
		RunID: h.Token.Identity.RunID, AgentID: h.Token.AgentID,
		AgentIdentity: h.Token.Identity, SessionID: "22222222-2222-4222-8222-222222222222",
		FlowInstance: h.Token.Identity.FlowInstance(),
		Memory:       agentmemory.Plan{},
	}
	ctx = runtimeeffects.WithUsageTarget(ctx, target)
	surface, err := managedcapabilities.New(managedcapabilities.Plan{
		ActorIdentity: h.Token.Identity, RuntimeMode: "api", Provider: "anthropic", Transport: "api", ProviderContract: "effect-test",
		Authority: managedcapabilities.Authority{
			Kind: managedcapabilities.AuthorityProviderTurn, ID: target.ID, ExecutionKind: managedcapabilities.ExecutionNormalAgent,
			ExecutionAuthorityID: h.Token.AgentID, RunID: target.RunID, SessionID: target.SessionID, TurnOrdinal: 1,
		},
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		panic(err)
	}
	bundleSource := sourceartifactfixture.Fact()
	claim, err := runtimedelivery.AdmitPersistedClaim(
		"44444444-4444-4444-8444-444444444444", target.RunID, "effect-test-agent-route",
		"55555555-5555-4555-8555-555555555555", 1, runtimedelivery.SubscriberAgent, h.Token.AgentID,
	)
	if err != nil {
		panic(err)
	}
	ctx = runtimedelivery.WithClaim(ctx, claim)
	ctx = managedcapabilities.WithContext(ctx, surface)
	return runtimecorrelation.WithSourceArtifactFact(ctx, bundleSource)
}

func (h *Harness) StartupProbeContext(ctx context.Context, surface managedcapabilities.Surface) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = runtimeeffects.WithController(ctx, runtimeeffects.NewController(h).WithExecutionPosture(executionposture.Live))
	ctx = runtimeeffects.WithLogicalOperationIdentity(ctx, "startup-probe:"+surface.Authority.ID)
	ctx = managedcapabilities.WithContext(ctx, surface)
	return runtimeeffects.WithAuthority(ctx, runtimeeffects.Authority{
		Kind: runtimeeffects.AuthorityStartupProbe, ID: surface.Authority.ID,
		ExecutionOwner: surface.Authority.StartupOwnerID, LeaseExpiresAt: time.Now().UTC().Add(time.Minute), FenceGeneration: surface.Authority.StartupGeneration,
		ExecutionMode: runtimeeffects.ExecutionModeLive,
		StartupProbe: runtimeeffects.StartupProbeAuthority{
			ProbeID: surface.Authority.ID, StartupAuthorityID: surface.Authority.ExecutionAuthorityID, StartupStateVersion: 1,
			ActorID: surface.ActorID, ExecutionKind: string(surface.Authority.ExecutionKind), ExecutionAuthorityID: surface.Authority.ExecutionAuthorityID,
		},
	})
}

func (h *Harness) IsExternalEffectAuthorityCurrent(_ context.Context, authority runtimeeffects.Authority) (bool, error) {
	if authority.Kind == runtimeeffects.AuthorityStartupProbe {
		return authority.Valid(), nil
	}
	return authority.Normal == h.Token, nil
}

func (h *Harness) AuthorizeExternalAttempt(_ context.Context, authority runtimeeffects.Authority, req runtimeeffects.AuthorizeRequest) (runtimeeffects.Attempt, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.AuthorizeErr != nil {
		return runtimeeffects.Attempt{}, h.AuthorizeErr
	}
	if authority.Kind == runtimeeffects.AuthorityNormalAgent && authority.Normal != h.Token {
		return runtimeeffects.Attempt{}, fmt.Errorf("stale lifecycle token")
	}
	if authority.Kind != runtimeeffects.AuthorityNormalAgent && !authority.Valid() {
		return runtimeeffects.Attempt{}, fmt.Errorf("invalid managed effect authority")
	}
	if _, exists := h.Attempts[req.AttemptID]; exists {
		return runtimeeffects.Attempt{}, fmt.Errorf("logical effect replay refused")
	}
	attempt := runtimeeffects.Attempt{
		OperationID: req.OperationID, AttemptID: req.AttemptID, Token: authority.Normal, Authority: authority,
		Kind: req.Kind, Class: req.Class, Adapter: req.Adapter, Transport: req.Transport,
		Ordinal: 1, AuthorizedAt: req.Now, Origin: req.Origin,
	}
	h.Authorizations[attempt.AttemptID] = req
	h.States[attempt.AttemptID] = runtimeeffects.StateAuthorized
	attempt.AuthorizationAcknowledged = true
	h.Attempts[attempt.AttemptID] = attempt
	return attempt, nil
}

func (h *Harness) MarkExternalAttemptResponseObserved(_ context.Context, attempt runtimeeffects.Attempt, _ map[string]any, _ time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.States[attempt.AttemptID] != runtimeeffects.StateLaunched {
		return fmt.Errorf("attempt %s is not launched", attempt.AttemptID)
	}
	h.States[attempt.AttemptID] = runtimeeffects.StateResponseObserved
	return nil
}

func (h *Harness) MarkExternalAttemptLaunched(_ context.Context, attempt runtimeeffects.Attempt, _ time.Time) (runtimeeffects.ExternalAttemptLaunch, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.MarkErr != nil {
		if h.MarkCommitThenErr && h.States[attempt.AttemptID] == runtimeeffects.StateAuthorized {
			h.States[attempt.AttemptID] = runtimeeffects.StateLaunched
		}
		return runtimeeffects.ExternalAttemptLaunch{Committed: h.MarkCommitThenErr}, h.MarkErr
	}
	if h.States[attempt.AttemptID] != runtimeeffects.StateAuthorized {
		return runtimeeffects.ExternalAttemptLaunch{}, fmt.Errorf("attempt %s is not authorized", attempt.AttemptID)
	}
	h.States[attempt.AttemptID] = runtimeeffects.StateLaunched
	return runtimeeffects.ExternalAttemptLaunch{Committed: true}, nil
}

func (h *Harness) HeartbeatCompletionAttempt(_ context.Context, attempt runtimeeffects.Attempt, _ time.Time, lease time.Duration) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.HeartbeatErr != nil && (h.HeartbeatFailAfter <= 0 || h.Heartbeats[attempt.AttemptID] >= h.HeartbeatFailAfter) {
		return h.HeartbeatErr
	}
	if lease <= 0 {
		return fmt.Errorf("completion heartbeat lease must be positive")
	}
	state, ok := h.States[attempt.AttemptID]
	if !ok || (state != runtimeeffects.StateAuthorized && state != runtimeeffects.StateLaunched && state != runtimeeffects.StateResponseObserved) {
		return fmt.Errorf("attempt %s is not live", attempt.AttemptID)
	}
	h.Heartbeats[attempt.AttemptID]++
	return nil
}

func (h *Harness) SettleExternalAttempt(_ context.Context, settlement runtimeeffects.Settlement) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.SettleErr != nil {
		return h.SettleErr
	}
	if _, ok := h.States[settlement.AttemptID]; !ok {
		return fmt.Errorf("attempt %s is absent", settlement.AttemptID)
	}
	h.Settlements[settlement.AttemptID] = settlement
	h.States[settlement.AttemptID] = settlement.State
	return nil
}

func (h *Harness) SettleCompletion(_ context.Context, attempt runtimeeffects.Attempt, settlement runtimeeffects.CompletionSettlement) (runtimeeffects.CompletionSettlementResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.SettleErr != nil {
		return runtimeeffects.CompletionSettlementResult{}, h.SettleErr
	}
	if _, ok := h.States[attempt.AttemptID]; !ok {
		return runtimeeffects.CompletionSettlementResult{}, fmt.Errorf("attempt %s is absent", attempt.AttemptID)
	}
	h.Completions[attempt.AttemptID] = settlement
	h.States[attempt.AttemptID] = settlement.Settlement.State
	result := runtimeeffects.CompletionSettlementResult{
		Committed: true, Disposition: h.completionDisposition(), SpendRecorded: true, AttemptID: attempt.AttemptID, EntityID: settlement.Spend.EntityID,
		Origin: attempt.Origin, OriginSettled: h.SettleOrigin,
	}
	if settlement.Settlement.CompletionProjectionPhase == runtimeeffects.CompletionProjectionResponseSettled && result.Disposition == runtimeeffects.CompletionSettlementCurrent {
		authorization := h.Authorizations[attempt.AttemptID]
		if authorization.CapabilitySurface == nil {
			return runtimeeffects.CompletionSettlementResult{}, fmt.Errorf("attempt %s has no capability surface", attempt.AttemptID)
		}
		evidence, err := json.Marshal(settlement.Settlement.Evidence)
		if err != nil {
			return runtimeeffects.CompletionSettlementResult{}, err
		}
		fingerprint := authorization.RequestFingerprint
		if authorization.ProviderCall != nil {
			if err := authorization.ProviderCall.Validate(attempt.Authority, authorization); err != nil {
				return runtimeeffects.CompletionSettlementResult{}, err
			}
			fingerprint = runtimeeffects.Fingerprint(authorization.ProviderCall.Request.Body)
		}
		admitted, err := runtimeeffects.AdmitCompletionContinuation(attempt, evidence, fingerprint, *authorization.CapabilitySurface, settlement.Settlement.CompletionProjectionPhase, nil)
		if err != nil {
			return runtimeeffects.CompletionSettlementResult{}, err
		}
		return runtimeeffects.AdmitCommittedCompletionContinuation(result, admitted)
	}
	return result, nil
}

func (*Harness) RecoverCompletionContinuation(context.Context, runtimeeffects.CompletionContinuationRequest) (runtimeeffects.Attempt, bool, error) {
	return runtimeeffects.Attempt{}, false, nil
}

func (*Harness) ProjectCompletionConversation(context.Context, runtimeeffects.Attempt, runtimeeffects.CompletionConversationProjection) error {
	return nil
}

func (*Harness) ConsumeCompletionResponse(context.Context, runtimeeffects.Attempt, *agentframe.ToolContinuation, *agentframe.ToolContinuation) error {
	return nil
}

func (h *Harness) completionDisposition() runtimeeffects.CompletionSettlementDisposition {
	if h.CompletionDisposition.Valid() {
		return h.CompletionDisposition
	}
	return runtimeeffects.CompletionSettlementCurrent
}

func (h *Harness) ProjectCommittedCompletionSpend(context.Context, runtimeeffects.CompletionSpendProjection) {
	h.mu.Lock()
	h.ProjectedSpend++
	h.mu.Unlock()
}

// SessionTurnAdapter gives every turn before the test to Claude Code, unless the test forgets its provider.
func (h *Harness) SessionTurnAdapter(context.Context, string, int) (string, error) {
	if h.TurnAdapterUnknown {
		return "", nil
	}
	return "claude_cli", nil
}

func (h *Harness) CompletionCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.Completions)
}

func (h *Harness) ProjectedSpendCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ProjectedSpend
}

func (h *Harness) StateForAdapter(adapter string) (runtimeeffects.State, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for attemptID, attempt := range h.Attempts {
		if attempt.Adapter == adapter {
			return h.States[attemptID], true
		}
	}
	return "", false
}

func (h *Harness) RequireState(adapter string, want runtimeeffects.State) error {
	got, ok := h.StateForAdapter(adapter)
	if !ok {
		return fmt.Errorf("adapter %s has no attempt", adapter)
	}
	if got != want {
		return fmt.Errorf("adapter %s state = %s, want %s", adapter, got, want)
	}
	return nil
}

func (h *Harness) CompletionSettlementsForAdapter(adapter string) []runtimeeffects.CompletionSettlement {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]runtimeeffects.CompletionSettlement, 0)
	for attemptID, attempt := range h.Attempts {
		if attempt.Adapter == adapter {
			if settlement, ok := h.Completions[attemptID]; ok {
				out = append(out, settlement)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Now.Before(out[j].Now) })
	return out
}

func (h *Harness) HeartbeatsForAdapter(adapter string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for attemptID, attempt := range h.Attempts {
		if attempt.Adapter == adapter {
			return h.Heartbeats[attemptID]
		}
	}
	return 0
}
