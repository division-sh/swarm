package runbundle

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/identity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

// UpgradeActivity is the readback of an outstanding authored activity. A
// terminal event fixes the only possible outcome; an unstarted approved request
// retains the card whose exact pins are required to make the call.
type UpgradeActivity struct {
	RunID         string
	Intent        runtimeengine.ActivityIntent
	Started       bool
	TerminalEvent string
	ApprovalCard  string
}

func checkUpgradeActivities(current, candidate semanticview.Source, runID, bundleHash string, activities []UpgradeActivity, moved, observeOpen bool) ([]UpgradeBlocker, error) {
	check := upgradeCheck{current: current, candidate: candidate, runID: runID}
	before, after := activityUpgradeDeclarations{source: current}, activityUpgradeDeclarations{source: candidate}
	for _, work := range activities {
		if err := check.activity(work, bundleHash, moved, observeOpen, &before, &after); err != nil {
			return nil, err
		}
	}
	return check.blockers, nil
}

func (c *upgradeCheck) activity(work UpgradeActivity, bundleHash string, moved, observeOpen bool, before, after *activityUpgradeDeclarations) error {
	intent := work.Intent
	node, ok := intent.Owner.Node()
	if work.RunID != c.runID || !ok {
		return fmt.Errorf("bundle upgrade activity %s does not belong to run %s", intent.ActivityID, c.runID)
	}
	flow := string(intent.ExecutionFlowID)
	add := func(reason, family, member string) {
		if work.Started && work.TerminalEvent == "" && observeOpen {
			reason += "; possible outcomes: " + intent.SuccessEvent + " and " + intent.FailureEvent
		}
		c.add(intent.FlowInstance, intent.EntityID.String(), flow, "activity "+intent.ActivityID, reason, family, member)
	}
	if !work.Started && work.ApprovalCard != "" && (intent.BundleHash != bundleHash || intent.WorkflowVersion != c.candidate.WorkflowVersion()) {
		add("approved card "+work.ApprovalCard+" has not started: restore the old files, start, let the call finish, then change the files", "nodes", "")
		return nil
	}
	if !moved {
		return nil
	}
	outcomes := []string{intent.FailureEvent}
	if work.TerminalEvent != "" {
		outcomes[0] = work.TerminalEvent
	} else if !work.Started || observeOpen {
		outcomes = append(outcomes, intent.SuccessEvent)
	}
	if reason := activityPlacementBlocker(c.candidate, node, work); reason != "" {
		for _, event := range outcomes {
			add(event+": "+reason+" (continue the run if paused)", "nodes", "")
		}
		return nil
	}
	for _, event := range outcomes {
		if err := c.activityOutcome(flow, event, intent.Tool, add, before, after); err != nil {
			return err
		}
	}
	return nil
}

func activityPlacementBlocker(candidate semanticview.Source, node identity.ExecutableNode, work UpgradeActivity) string {
	intent := work.Intent
	pinned := intent.BundleHash != "" || intent.WorkflowVersion != "" || work.ApprovalCard != ""
	channel := intent.NativeSessionTarget != "" || intent.PlanGeneration.Valid() || intent.ChannelActivationGeneration.Valid()
	canMoveHandler := !channel && (work.Started || !pinned)
	if slices.ContainsFunc(contracts.ActivitySitesForNode(node, candidate.ExecutableNodeEventHandlers(node)), func(site contracts.ActivitySite) bool {
		return site.Spec.ID == intent.ActivityID && (canMoveHandler || site.HandlerEventKey == intent.HandlerEventKey) &&
			(work.Started || site.Spec.Tool == intent.Tool)
	}) {
		return ""
	}
	if bundle, ok := semanticview.Bundle(candidate); ok && slices.ContainsFunc(bundle.ActivitySites(), func(site contracts.ActivitySite) bool {
		return site.Node.FlowPath() == node.FlowPath() && site.Spec.ID == intent.ActivityID &&
			(!site.Node.Equal(node) || site.HandlerEventKey != intent.HandlerEventKey)
	}) {
		return "activity no longer stands under " + intent.HandlerEventKey + " on node " + node.NodeID() + "; put it back, start, and move it once its outcome is handled"
	}
	return "restore the activity in the old files, start, and remove it once its outcome is handled"
}

func (c *upgradeCheck) activityOutcome(flow, event, tool string, add func(string, string, string), before, after *activityUpgradeDeclarations) error {
	oldSchema, found, err := upgradeEventSchema(c.current, flow, event)
	if err != nil || !found {
		return errors.Join(fmt.Errorf("run %s activity outcome %s has no admitted schema", c.runID, event), err)
	}
	newSchema, found, err := upgradeEventSchema(c.candidate, flow, event)
	if err != nil {
		return err
	}
	const remedy = "; restore the old files, start, and change them after the outcome is handled (continue the run if paused)"
	if !found || !bytes.Equal(oldSchema, newSchema) {
		add(event+": outcome schema changed"+remedy, "tools", tool)
		return nil
	}
	newHandlers := after.handlers(flow, event)
	for handler := range before.handlers(flow, event) {
		if !newHandlers[handler] {
			add(event+": outcome handler removed"+remedy, "nodes", "")
			break
		}
	}
	return nil
}

type activityUpgradeDeclarations struct {
	source semanticview.Source
	graph  *pinrouting.CompiledConnectGraph
	census semanticview.AuthoredEventEndpointCensus
}

func (d *activityUpgradeDeclarations) handlers(flow, event string) map[string]bool {
	if d.graph == nil {
		graph := pinrouting.CompileConnectGraph(d.source)
		d.graph, d.census = &graph, semanticview.BuildAuthoredEventEndpointCensus(d.source)
	}
	handlers := map[string]bool{}
	collect := func(flow, event string) {
		for _, endpoint := range d.census.MatchingConsumers(flow, event) {
			switch endpoint.Kind {
			case semanticview.EventEndpointNodeHandler, semanticview.EventEndpointAgent, semanticview.EventEndpointTimer:
				handlers[endpoint.ID] = true
			}
		}
	}
	collect(flow, event)
	key := semanticview.ResolveFlowEventProof(d.source, flow, event).EventKey()
	for _, pin := range d.source.FlowOutputEventPins(flow) {
		if semanticview.ResolveFlowEventProof(d.source, flow, pin.EventType()).EventKey() != key {
			continue
		}
		for _, plan := range d.graph.PlansFromOutputPin(flow, pin) {
			collect(plan.ReceiverEndpoint().FlowID(), string(plan.ReceiverLocalEvent()))
		}
	}
	return handlers
}
