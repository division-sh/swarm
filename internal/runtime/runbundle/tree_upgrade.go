package runbundle

import (
	"context"
	"fmt"
	"sort"

	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

const ForkSubFlowAddedReason = "fork_subflow_added"

type ForkSubFlowAdded struct{ Flow, Place string }

func (e *ForkSubFlowAdded) Error() string {
	return fmt.Sprintf("This fork can't be made with these flow files: `%s` at %s is new, and a fork can't add a sub-flow yet. Fork with files that don't add it.", e.Flow, e.Place)
}

func RefuseForkTreeAddition(ctx context.Context, current, candidate semanticview.Source, runID string, instances []UpgradeInstance) error {
	check := upgradeCheck{current: current, candidate: candidate, runID: runID}
	if _, err := check.tree(ctx, instances); err != nil {
		return err
	}
	for _, blocker := range check.blockers {
		if blocker.Kind == "eager_child_added" {
			return &ForkSubFlowAdded{Flow: blocker.Detail, Place: blocker.Location}
		}
	}
	return nil
}

func (c *upgradeCheck) tree(ctx context.Context, instances []UpgradeInstance) (map[string]bool, error) {
	removed := make(map[string]bool)
	byPath := make(map[string]UpgradeInstance, len(instances))
	groups := make(map[string][]UpgradeInstance)
	for _, instance := range instances {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !instance.Route.Valid() || instance.EntityID == "" || instance.FlowID == "" {
			return nil, fmt.Errorf("bundle upgrade instance readback is incomplete")
		}
		if _, exists := c.current.FlowSchemaByID(instance.FlowID); !exists {
			return nil, fmt.Errorf("bundle upgrade instance has no admitted source declaration")
		}
		byPath[instance.Route.InstancePath] = instance
		if instance.Status != "active" || instance.Terminated {
			continue
		}
		if _, present := c.candidate.FlowSchemaByID(instance.FlowID); !present {
			groups[instance.FlowID] = append(groups[instance.FlowID], instance)
		}
	}
	flows := make([]string, 0, len(groups))
	for flow := range groups {
		flows = append(flows, flow)
	}
	sort.Strings(flows)
	for _, flow := range flows {
		rows := groups[flow]
		sort.Slice(rows, func(i, j int) bool { return rows[i].Route.InstancePath < rows[j].Route.InstancePath })
		place, err := treeDeclarationPlace(c.current, flow)
		if err != nil {
			return nil, err
		}
		first := rows[0]
		occupancy := fmt.Sprintf("%d instances of it, for example %s", len(rows), first.Route.InstancePath)
		if len(rows) == 1 {
			occupancy = "one instance of it, " + first.Route.InstancePath
		}
		message := fmt.Sprintf("`%s` can't be taken out: run %s still has %s. Taking a sub-flow out of a run that still has instances of it isn't possible yet. Put it back at %s and start again.", flow, c.runID, occupancy, place)
		c.blockers = append(c.blockers, UpgradeBlocker{RunID: c.runID, FlowInstance: first.Route.InstancePath,
			EntityID: first.EntityID, Kind: "flow_removed", Detail: flow, Location: place, treeMessage: message})
		removed[flow] = true
	}
	root, found := byPath[c.runID]
	if !found || root.FlowID != semanticview.RootExecutionFlowID(c.current) ||
		root.Status != "active" || root.Terminated || removed[root.FlowID] {
		return removed, nil
	}
	parent := flowidentity.Instance{TemplateID: root.FlowID, ScopeKey: root.Route.ScopeKey, InstanceID: root.Route.InstanceID,
		InstancePath: root.Route.InstancePath, EntityID: root.EntityID, HasStoredPath: true}
	return removed, c.checkNewRootChildren(ctx, byPath, parent)
}

func (c *upgradeCheck) checkNewRootChildren(ctx context.Context, byPath map[string]UpgradeInstance, parent flowidentity.Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	children, err := flowidentity.KeylessChildFlowIDs(c.candidate, parent.TemplateID)
	if err != nil {
		return err
	}
	for _, flow := range children {
		child, err := flowidentity.KeylessChild(c.candidate, parent, flow)
		if err != nil {
			return err
		}
		if _, declared := c.current.FlowSchemaByID(flow); !declared {
			place, err := treeDeclarationPlace(c.candidate, flow)
			if err != nil {
				return err
			}
			message := fmt.Sprintf("`%s` at %s can't be added to run %s: adding a sub-flow to a live run isn't possible yet. Start with the previous files.", flow, place, c.runID)
			c.blockers = append(c.blockers, UpgradeBlocker{RunID: c.runID, FlowInstance: child.InstancePath,
				EntityID: child.EntityID, Kind: "eager_child_added", Detail: flow, Location: place, treeMessage: message})
			continue
		}
		// Follow only the retained eager tree. A keyed edge is not walked.
		if retained, exists := byPath[child.InstancePath]; exists && retained.FlowID == flow && retained.EntityID == child.EntityID {
			if err := c.checkNewRootChildren(ctx, byPath, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func treeDeclarationPlace(source semanticview.Source, flow string) (string, error) {
	bundle, found := semanticview.Bundle(source)
	if !found || bundle == nil {
		return "", fmt.Errorf("bundle upgrade flow %s has no admitted bundle", flow)
	}
	file := bundle.FlowSources[flow].Schema
	if file == "" {
		return "", fmt.Errorf("bundle upgrade flow %s has no admitted schema file", flow)
	}
	if location, found := bundle.IntroductionLocation(file, "", false); found {
		return fmt.Sprintf("%s:%d:%d", file, location.Line, location.Column), nil
	}
	return file, nil
}
