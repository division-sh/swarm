package pipeline

import (
	"context"
	"fmt"
	"strings"
	"time"

	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
)

type ProposedEffectRouteCommand struct {
	CardID       string
	RouteEventID string
	OccurredAt   time.Time
	Publication  runtimeengine.DurablePublicationPlan

	DeliverySuccess    *WorkflowEngineDeliverySuccess
	activityNodeResult bool
}

func (c ProposedEffectRouteCommand) ActivityNodeResult() bool { return c.activityNodeResult }

func (c ProposedEffectRouteCommand) Validate() error {
	if c.ActivityNodeResult() {
		if c.CardID != "" || !c.OccurredAt.IsZero() || c.DeliverySuccess == nil {
			return fmt.Errorf("activity node result requires only its exact claimed delivery and publication")
		}
	} else if strings.TrimSpace(c.CardID) == "" || c.OccurredAt.IsZero() {
		return fmt.Errorf("proposed-effect route requires exact card, event, and occurrence identity")
	}
	if strings.TrimSpace(c.RouteEventID) == "" || c.Publication == nil {
		return fmt.Errorf("workflow outcome route requires the source event and one durable publication")
	}
	return c.Publication.ValidateDurablePublicationPlan()
}

type CommittedProposedEffectRoute struct {
	ChannelCardsChanged bool `json:"-"`
	Publication         runtimeengine.CommittedDurablePublication
}

func (r CommittedProposedEffectRoute) Validate() error {
	if r.Publication == nil {
		return fmt.Errorf("committed proposed-effect route requires publication evidence")
	}
	return r.Publication.ValidateCommittedDurablePublication()
}

type HumanTaskDeferredRouteCommand struct {
	CardID       string
	RouteEventID string
	OccurredAt   time.Time
	Publication  runtimeengine.DurablePublicationPlan

	DeliverySuccess *WorkflowEngineDeliverySuccess
}

func (c HumanTaskDeferredRouteCommand) Validate() error {
	if strings.TrimSpace(c.CardID) == "" || strings.TrimSpace(c.RouteEventID) == "" || c.OccurredAt.IsZero() {
		return fmt.Errorf("human-task deferred route requires exact card, event, and occurrence identity")
	}
	if c.Publication == nil {
		return fmt.Errorf("human-task deferred route requires one durable publication")
	}
	return validateHumanTaskReturnPublication(c.Publication, c.CardID, c.RouteEventID, c.OccurredAt, false)
}

type HumanTaskOutcomeRouteCommand struct {
	CardID       string
	RouteEventID string
	OccurredAt   time.Time
	Publication  runtimeengine.DurablePublicationPlan

	DeliverySuccess *WorkflowEngineDeliverySuccess
}

func (c HumanTaskOutcomeRouteCommand) Validate() error {
	if strings.TrimSpace(c.CardID) == "" || strings.TrimSpace(c.RouteEventID) == "" || c.OccurredAt.IsZero() {
		return fmt.Errorf("human-task outcome route requires exact card, event, and occurrence identity")
	}
	if c.Publication == nil {
		return fmt.Errorf("human-task outcome route requires one durable publication")
	}
	return validateHumanTaskReturnPublication(c.Publication, c.CardID, c.RouteEventID, c.OccurredAt, true)
}

func validateHumanTaskReturnPublication(publication runtimeengine.DurablePublicationPlan, cardID, routeEventID string, occurredAt time.Time, terminal bool) error {
	if err := publication.ValidateDurablePublicationPlan(); err != nil {
		return err
	}
	bound, ok := publication.(interface {
		ValidateHumanTaskReturnCommand(string, string, time.Time, bool) error
	})
	if !ok {
		return fmt.Errorf("human-task route publication requires its native requester-return binding")
	}
	return bound.ValidateHumanTaskReturnCommand(cardID, routeEventID, occurredAt, terminal)
}

type CommittedHumanTaskRoute struct {
	Publication runtimeengine.CommittedDurablePublication
}

func (r CommittedHumanTaskRoute) Validate() error {
	if r.Publication == nil {
		return fmt.Errorf("committed human-task route requires publication evidence")
	}
	return r.Publication.ValidateCommittedDurablePublication()
}

type WorkflowDecisionRouteOwner interface {
	CommitProposedEffectRoute(context.Context, ProposedEffectRouteCommand) (CommittedProposedEffectRoute, error)
	CommitHumanTaskDeferredRoute(context.Context, HumanTaskDeferredRouteCommand) (CommittedHumanTaskRoute, error)
	CommitHumanTaskOutcomeRoute(context.Context, HumanTaskOutcomeRouteCommand) (CommittedHumanTaskRoute, error)
}
