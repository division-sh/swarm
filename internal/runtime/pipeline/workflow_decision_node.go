package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/core/handlerselection"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
)

func isDurablePlatformNodeRoute(eventType events.EventType) bool {
	switch eventType {
	case workflowGateDecisionEventType, decisionCardDeferredEventType, decisionCardExpiredEventType, activityRequestEventType:
		return true
	default:
		return false
	}
}

type platformNodeSettlementKey struct{}

type platformNodeSettlement struct {
	eventID string
	claim   *runtimedelivery.Claim
}

func platformNodeSettlementFor(ctx context.Context, eventID string) *platformNodeSettlement {
	settlement, _ := ctx.Value(platformNodeSettlementKey{}).(*platformNodeSettlement)
	if settlement == nil || settlement.eventID != eventID {
		return nil
	}
	return settlement
}

func (pc *PipelineCoordinator) executeClaimedPlatformNode(ctx context.Context, evt events.Event, emissions *pipelineEmissionPlan) (contractHandlerExecutionResult, runtimepipelineobligation.ExecutionOutcome, error) {
	settlement := platformNodeSettlement{eventID: evt.ID()}
	_, deferred, outcome, err := pc.intercept(context.WithValue(ctx, platformNodeSettlementKey{}, &settlement), evt, true)
	for _, event := range deferred {
		emissions.appendEvent(event)
	}
	if evt.Type() == activityRequestEventType && settlement.claim == nil && err == nil && outcome.ContinueDispatch() {
		err = runtimefailures.New(runtimefailures.ClassDependencyUnavailable, "activity_result_not_committed", "pipeline", "settle_activity_node", nil)
	}
	return contractHandlerExecutionResult{
		Handled: true, Committed: settlement.claim != nil, SettledDeliveryClaim: settlement.claim,
		RuleSelection: runtimedelivery.NotApplicableHandlerRuleObservation(),
	}, outcome, err
}

func platformNodeFailure(outcome runtimepipelineobligation.ExecutionOutcome) *runtimefailures.Envelope {
	if retry, ok := outcome.RetryRelease(); ok {
		return retry.Failure()
	}
	if disposition, ok := outcome.Disposition(); ok && !disposition.Successful() {
		return disposition.Failure()
	}
	return nil
}

func commitPlatformNodeRoute[T any](
	ctx context.Context, eventID string,
	write func(*WorkflowEngineDeliverySuccess) (T, error),
	acknowledged func(T) bool,
) (T, error) {
	settlement := platformNodeSettlementFor(ctx, eventID)
	plan, guard, err := preparePlatformNodeRoute(ctx, settlement)
	if err != nil {
		var zero T
		return zero, err
	}
	if guard == nil {
		return write(nil)
	}
	defer guard.Abort()
	result, err := write(plan)
	return result, finishPlatformNodeRoute(settlement, plan, guard, acknowledged(result), err)
}

func preparePlatformNodeRoute(ctx context.Context, settlement *platformNodeSettlement) (*WorkflowEngineDeliverySuccess, *runtimedelivery.ClaimSettlementGuard, error) {
	if settlement == nil {
		return nil, nil, nil
	}
	plan, guard, err := beginWorkflowEngineDeliverySuccess(ctx, handlerselection.NotApplicable())
	if err == nil && guard == nil {
		err = fmt.Errorf("platform node route lacks its exact claimed delivery")
	}
	return plan, guard, err
}

func finishPlatformNodeRoute(settlement *platformNodeSettlement, plan *WorkflowEngineDeliverySuccess, guard *runtimedelivery.ClaimSettlementGuard, acknowledged bool, err error) error {
	defer guard.Abort()
	if guard != nil && acknowledged {
		settlement.claim = &plan.Claim
		return errors.Join(err, guard.MarkCommitted())
	}
	return err
}
