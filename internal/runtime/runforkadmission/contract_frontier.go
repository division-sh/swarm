package runforkadmission

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/forkrecipient"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/replycontext"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

type ContractFrontierRequest struct {
	Plan              runfork.RunForkPlan
	Source            semanticview.Source
	ContractSelection runfork.RunForkContractSelection
}

func SelectedContractSelection(source semanticview.Source) runfork.RunForkContractSelection {
	return runfork.RunForkContractSelection{Mode: "selected_contracts"}
}

func AdmitContractFrontier(req ContractFrontierRequest) (runfork.RunForkContractFrontierAdmission, error) {
	if req.Source == nil {
		return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("selected contract semantic source is required")
	}
	firstTurn, firstTurnPresent, err := req.Plan.OriginalStartFirstTurn()
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, err
	}
	selection := req.ContractSelection
	if strings.TrimSpace(selection.Mode) == "" {
		selection = SelectedContractSelection(req.Source)
	}
	routeTable, err := runtimebus.DeriveRouteTable(req.Source)
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("derive selected-contract fork routes: %w", err)
	}
	instances, err := ConstructedInstances(req.Source, req.Plan)
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, err
	}
	constructors, err := indexFixedCutConstructions(req.Source, req.Plan)
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, err
	}
	workflowNodes, err := runtimepipeline.LoadWorkflowNodes(req.Source)
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("derive selected-contract workflow nodes: %w", err)
	}
	connectGraph := runtimepinrouting.CompileConnectGraph(req.Source)
	connectIssues := connectGraph.Issues()
	if len(connectIssues) != 0 {
		return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("derive selected-contract connect routes: %#v", connectIssues)
	}
	frontier, lineageOnly := runForkFrontierEvents(req.Plan.PendingWork)
	pendingJoins, err := req.Plan.PendingJoinOccurrences()
	if err != nil {
		return runfork.RunForkContractFrontierAdmission{}, err
	}
	for _, pending := range pendingJoins {
		for _, existing := range frontier {
			if existing.SourceEventID == pending.Publication.EventID {
				return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("pending join competes with physical delivery frontier")
			}
		}
		path := pending.Command.FlowInstance
		if path == "" || path == req.Plan.SourceRunID {
			path = semanticview.RootExecutionFlowID(req.Source)
		}
		frontier = append(frontier, runfork.RunForkContractFrontierEvent{SourceEventID: pending.Publication.EventID,
			EventName: pending.Command.EventType, SourceClassifications: []string{"retained_pending_join"}, SourceFlowInstances: []string{path}})
	}
	if firstTurnPresent {
		event, _ := firstTurn.Event()
		for _, existing := range frontier {
			if existing.SourceEventID == event.ID() {
				return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("original first turn cannot copy a historical frontier")
			}
		}
		frontier = append(frontier, runfork.RunForkContractFrontierEvent{
			SourceEventID: event.ID(), EventName: string(event.Type()),
			SourceClassifications: []string{"start_first_turn"}, SourceFlowInstances: []string{"."},
		})
	}
	if err := completeContractFrontierFlowInstances(req.Plan.SourceRunID, req.Source, req.Plan.PendingWork, frontier); err != nil {
		return runfork.RunForkContractFrontierAdmission{}, err
	}
	incompleteRoutes := map[string]bool{}
	for i := range frontier {
		eventName := frontier[i].EventName
		pending, present, err := req.Plan.PendingJoinOccurrence(frontier[i].SourceEventID)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		if present {
			recipient, err := admitPendingJoinFrontier(req.Source, req.Plan, pending)
			if err != nil {
				return runfork.RunForkContractFrontierAdmission{}, err
			}
			frontier[i].DerivedRecipients = []forkrecipient.Evidence{recipient}
			frontier[i].WorkflowNodeSubscribers = []string{recipient.HandlerNode().Key()}
			continue
		}
		if publication, found := req.Plan.HistoricalJoinPublication(frontier[i].SourceEventID); found {
			recipient, err := admitPublishedJoinFrontier(req.Source, req.Plan, publication)
			if err != nil {
				return runfork.RunForkContractFrontierAdmission{}, err
			}
			frontier[i].DerivedRecipients = []forkrecipient.Evidence{recipient}
			frontier[i].WorkflowNodeSubscribers = []string{recipient.HandlerNode().Key()}
			continue
		}
		runtimeOwners := make([]string, 0)
		for _, owner := range req.Source.RuntimeEventOwners(eventName) {
			runtimeOwners = append(runtimeOwners, owner.Key())
		}
		if owner, ok := runfork.RunForkSelectedContractPlatformRuntimeOwner(eventName); ok {
			runtimeOwners = append(runtimeOwners, owner)
		}
		source := contractFrontierRoutingSource(req.Plan.PendingWork, frontier[i].SourceEventID)
		if firstTurnPresent {
			event, _ := firstTurn.Event()
			if event.ID() == frontier[i].SourceEventID {
				source = event.RoutingSource()
			}
		}
		reply, err := req.Plan.HistoricalReplyReturn(frontier[i].SourceEventID)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		evaluation, err := contractFrontierRouteEvaluation(routeTable, req.Source, connectGraph, req.Plan, constructors, frontier[i].SourceEventID, eventName, source, instances, reply, false)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		incompleteRoutes[frontier[i].SourceEventID] = incompleteRoutes[frontier[i].SourceEventID] || evaluation.requiresRuntimeResolution
		frontier[i].RuntimeEventOwners = sortedUnique(runtimeOwners)
		localSubscribers, err := contractFrontierPubsubDefinitions(routeTable, req.Source, req.Plan.SourceRunID, events.EventType(eventName), source, instances)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		if publication, ok := req.Plan.ExecutionInputPublication(frontier[i].SourceEventID); ok {
			original, _ := publication.Event()
			input, err := runtimebus.RevalidateSelectedInput(req.Source, original)
			if err != nil {
				return runfork.RunForkContractFrontierAdmission{}, fmt.Errorf("revalidate selected input %s: %w", original.ID(), err)
			}
			localSubscribers = input.FilterSubscribers(localSubscribers)
		}
		local, err := contractFrontierRecipients(localSubscribers, events.EventType(eventName))
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		frontier[i].DerivedRecipients, err = forkrecipient.CanonicalSet(append(evaluation.recipients, local...))
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		fanOut, continuingFanOut, err := req.Plan.FanOutPendingRecipientPartition(frontier[i].SourceEventID)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		if continuingFanOut {
			frontier[i].DerivedRecipients, err = continuingFanOutRecipients(req.Plan, fanOut, frontier[i].DerivedRecipients)
			if err != nil {
				return runfork.RunForkContractFrontierAdmission{}, err
			}
		}
		requestDeliveries, continuingRequest, err := req.Plan.RequestPendingRecipientPartition(frontier[i].SourceEventID)
		if err != nil {
			return runfork.RunForkContractFrontierAdmission{}, err
		}
		if continuingRequest {
			frontier[i].DerivedRecipients, err = continuingPublicationRecipients(req.Plan, frontier[i].SourceEventID, requestDeliveries, frontier[i].DerivedRecipients)
			if err != nil {
				return runfork.RunForkContractFrontierAdmission{}, err
			}
		}
		_, inputPublication := req.Plan.ExecutionInputPublication(frontier[i].SourceEventID)
		var removedCompletedNode bool
		if inputPublication || (!continuingFanOut && !continuingRequest) {
			var ancestor []runfork.AncestorDeliveryCompletion
			if !inputPublication && reply == nil {
				ancestor, err = req.Plan.OrdinaryReplayAncestorCompletions(frontier[i].SourceEventID)
				if err != nil {
					return runfork.RunForkContractFrontierAdmission{}, err
				}
			}
			frontier[i].DerivedRecipients, removedCompletedNode = excludeCompletedFrontierRecipients(req.Plan, frontier[i], ancestor)
		}
		if inputPublication || continuingFanOut || continuingRequest || removedCompletedNode {
			for _, recipient := range frontier[i].DerivedRecipients {
				if recipient.Recipient.IsNode() {
					frontier[i].WorkflowNodeSubscribers = append(frontier[i].WorkflowNodeSubscribers, recipient.HandlerNode().Key())
				}
			}
			frontier[i].WorkflowNodeSubscribers = sortedUnique(frontier[i].WorkflowNodeSubscribers)
		} else if evaluation.connectMatched {
			frontier[i].WorkflowNodeSubscribers = sortedUnique(append(evaluation.nodeIDs, workflowNodeSubscribers(workflowNodes, eventName)...))
		} else {
			frontier[i].WorkflowNodeSubscribers = workflowNodeSubscribers(workflowNodes, eventName)
		}
	}
	sort.Slice(frontier, func(i, j int) bool {
		if frontier[i].EventName != frontier[j].EventName {
			return frontier[i].EventName < frontier[j].EventName
		}
		return frontier[i].SourceEventID < frontier[j].SourceEventID
	})

	blockers := []runfork.RunForkUnsupportedBlocker{}
	if len(frontier) > 0 {
		blockers = appendRunForkBlocker(blockers, runfork.RunForkUnsupportedBlocker{
			Code:    runfork.RunForkBlockerContractFrontierExecutionUnsupported,
			Message: "selected-contract frontier admission is non-mutating; handler execution and fork-local delivery writes remain separately gated",
		})
	}
	for _, event := range frontier {
		if incompleteRoutes[event.SourceEventID] {
			blockers = appendRunForkBlocker(blockers, runfork.RunForkUnsupportedBlocker{
				Code:    runfork.RunForkBlockerContractFrontierRouteUnresolved,
				Message: "selected-contract frontier has a matched connect receiver that still requires runtime resolution",
			})
			continue
		}
		if len(event.DerivedRecipients) > 0 || len(event.RuntimeEventOwners) > 0 || len(event.WorkflowNodeSubscribers) > 0 {
			continue
		}
		blockers = appendRunForkBlocker(blockers, runfork.RunForkUnsupportedBlocker{
			Code:    runfork.RunForkBlockerContractFrontierRouteUnresolved,
			Message: "selected-contract frontier event has no derived route, workflow subscriber, or runtime event owner",
		})
	}

	return runfork.RunForkContractFrontierAdmission{
		Owner:                        runfork.RunForkContractFrontierAdmissionOwner,
		ContractSelection:            selection,
		NonMutating:                  true,
		HistoricalExecutionSupported: false,
		FrontierEventCount:           len(frontier),
		FrontierEvents:               frontier,
		LineageOnlyEvents:            lineageOnly,
		UnsupportedBlockers:          blockers,
	}, nil
}

func excludeCompletedFrontierRecipients(plan runfork.RunForkPlan, event runfork.RunForkContractFrontierEvent, ancestor []runfork.AncestorDeliveryCompletion) ([]forkrecipient.Evidence, bool) {
	type historicalSlot struct {
		run   string
		route events.DeliveryRoute
	}
	var completed []historicalSlot
	for _, item := range plan.PendingWork {
		if item.EventID == event.SourceEventID && item.Classification == runfork.RunForkPendingClassificationDeliveredCompleted {
			completed = append(completed, historicalSlot{plan.SourceRunID, item.DeliveryRoute})
		}
	}
	for _, item := range ancestor {
		completed = append(completed, historicalSlot{item.SourceRunID, item.Route})
	}
	if len(completed) == 0 {
		return event.DerivedRecipients, false
	}
	removedNode := false
	pending := event.DerivedRecipients[:0]
	for _, recipient := range event.DerivedRecipients {
		if i := slices.IndexFunc(completed, func(slot historicalSlot) bool {
			return matchesHistoricalRecipient(slot.run, slot.route, recipient)
		}); i >= 0 {
			removedNode = removedNode || completed[i].route.Recipient.IsNode()
			continue
		}
		pending = append(pending, recipient)
	}
	return pending, removedNode
}

// Historical slots narrow selected recipients; they grant no route authority.
// Source entity IDs are never copied into a fork.
func matchesHistoricalRecipient(sourceRun string, route events.DeliveryRoute, recipient forkrecipient.Evidence) bool {
	if route.Recipient != recipient.Recipient {
		return false
	}
	if recipient.Recipient.IsAgent() {
		plan, err := route.AgentIdentity.Plan()
		return err == nil && route.AgentIdentity.RunID == sourceRun && plan == recipient.AgentPlan
	}
	target := route.Target.Route()
	path := target.FlowInstance
	if target.FlowID == "." && path == sourceRun {
		path = "."
	}
	if target.FlowID != recipient.HandlerNode().FlowPath() || path != recipient.Path {
		return false
	}
	if !route.ConnectClaim.Empty() {
		node, event, ok := route.ConnectClaim.NodeHandlerOwner()
		return ok && node == recipient.HandlerNode() && event == recipient.HandlerEvent()
	}
	_, _, connected := recipient.Connect()
	return !connected
}

func continuingFanOutRecipients(plan runfork.RunForkPlan, replay runfork.RunForkFanOutPendingReplay, selected []forkrecipient.Evidence) ([]forkrecipient.Evidence, error) {
	return continuingPublicationRecipients(plan, replay.SourceEventID, replay.SourceDeliveryIDs, selected)
}

func continuingPublicationRecipients(plan runfork.RunForkPlan, eventID string, deliveryIDs []string, selected []forkrecipient.Evidence) ([]forkrecipient.Evidence, error) {
	owed := make(map[string]events.DeliveryRoute, len(deliveryIDs))
	for _, id := range deliveryIDs {
		for _, pending := range plan.PendingWork {
			if pending.EventID == eventID && pending.DeliveryID == id {
				owed[id] = pending.DeliveryRoute
			}
		}
	}
	matched := make(map[string]bool, len(owed))
	out := make([]forkrecipient.Evidence, 0, len(owed))
	for _, recipient := range selected {
		candidateMatched := false
		for id, route := range owed {
			if !matchesHistoricalRecipient(plan.SourceRunID, route, recipient) {
				continue
			}
			if matched[id] || candidateMatched {
				return nil, fmt.Errorf("selected publication %s resolves an unfinished slot more than once", eventID)
			}
			matched[id] = true
			candidateMatched = true
			out = append(out, recipient)
		}
	}
	if len(out) != len(deliveryIDs) || len(matched) != len(owed) {
		return nil, fmt.Errorf("selected publication %s cannot resolve its complete unfinished partition", eventID)
	}
	return forkrecipient.CanonicalSet(out)
}

func completeContractFrontierFlowInstances(runID string, source semanticview.Source, pending []runfork.RunForkPendingWork, frontier []runfork.RunForkContractFrontierEvent) error {
	byEvent := make(map[string]map[string]struct{}, len(frontier))
	for i := range frontier {
		eventID := strings.TrimSpace(frontier[i].SourceEventID)
		instances := make(map[string]struct{}, len(frontier[i].SourceFlowInstances))
		for _, instance := range frontier[i].SourceFlowInstances {
			if instance = strings.Trim(strings.TrimSpace(instance), "/"); instance != "" {
				instances[instance] = struct{}{}
			}
		}
		byEvent[eventID] = instances
	}
	for _, item := range pending {
		instances, ok := byEvent[strings.TrimSpace(item.EventID)]
		if !ok {
			continue
		}
		exact, err := contractFrontierExactFlowInstances(runID, item)
		if err != nil {
			return err
		}
		for _, instance := range exact {
			instances[instance] = struct{}{}
		}
	}
	for i := range frontier {
		frontier[i].SourceFlowInstances = sortedSet(byEvent[strings.TrimSpace(frontier[i].SourceEventID)])
	}
	return nil
}

func runForkFrontierEvents(pending []runfork.RunForkPendingWork) ([]runfork.RunForkContractFrontierEvent, []runfork.RunForkContractFrontierLineageEvent) {
	type aggregate struct {
		event           runfork.RunForkContractFrontierEvent
		classifications map[string]struct{}
		flowInstances   map[string]struct{}
		subscriberTypes map[string]struct{}
		subscriberIDs   map[string]struct{}
	}
	type lineageAggregate struct {
		event           runfork.RunForkContractFrontierLineageEvent
		classifications map[string]struct{}
		flowInstances   map[string]struct{}
		subscriberTypes map[string]struct{}
		subscriberIDs   map[string]struct{}
	}
	byEvent := map[string]*aggregate{}
	lineageByEvent := map[string]*lineageAggregate{}
	for _, item := range pending {
		switch strings.TrimSpace(item.Classification) {
		case runfork.RunForkPendingClassificationDeliveredCompleted, runfork.RunForkPendingClassificationCommittedReplay:
			continue
		}
		eventID := strings.TrimSpace(item.EventID)
		if eventID == "" {
			continue
		}
		if runfork.RunForkSelectedContractDiagnosticPlatformOutcomePolicyApplies(item) || item.RetainsTerminalBarrierHistory() {
			agg := lineageByEvent[eventID]
			if agg == nil {
				agg = &lineageAggregate{
					event: runfork.RunForkContractFrontierLineageEvent{
						SourceEventID: eventID,
						EventName:     strings.TrimSpace(item.EventName),
						Owner:         runfork.RunForkSelectedContractDiagnosticPlatformOutcomePolicyOwner,
						Disposition:   runfork.RunForkContractFrontierDispositionLineageNoAction,
						Reason:        "spec-declared diagnostic platform outcome facts are persisted for lineage and are not selected-contract frontier work",
					},
					classifications: map[string]struct{}{},
					flowInstances:   map[string]struct{}{},
					subscriberTypes: map[string]struct{}{},
					subscriberIDs:   map[string]struct{}{},
				}
				lineageByEvent[eventID] = agg
			}
			if item.RetainsTerminalBarrierHistory() {
				agg.event.Owner = "store.run_fork.terminal_barrier_history"
				agg.event.Reason = "exact fixed-revision terminal barrier failure is retained without replay"
			}
			addString(agg.classifications, item.Classification)
			addString(agg.flowInstances, item.RoutingSource.Route().FlowInstance)
			addString(agg.subscriberTypes, item.SubscriberType)
			addString(agg.subscriberIDs, item.SubscriberID)
			continue
		}
		agg := byEvent[eventID]
		if agg == nil {
			agg = &aggregate{
				event: runfork.RunForkContractFrontierEvent{
					SourceEventID: eventID,
					EventName:     strings.TrimSpace(item.EventName),
				},
				classifications: map[string]struct{}{},
				flowInstances:   map[string]struct{}{},
				subscriberTypes: map[string]struct{}{},
				subscriberIDs:   map[string]struct{}{},
			}
			byEvent[eventID] = agg
		}
		addString(agg.classifications, item.Classification)
		addString(agg.flowInstances, item.RoutingSource.Route().FlowInstance)
		addString(agg.subscriberTypes, item.SubscriberType)
		addString(agg.subscriberIDs, item.SubscriberID)
		if !item.DeliveryRoute.Recipient.Empty() {
			agg.event.HistoricalDeliveryRoutes = append(agg.event.HistoricalDeliveryRoutes, item.DeliveryRoute)
		}
	}
	out := make([]runfork.RunForkContractFrontierEvent, 0, len(byEvent))
	for _, agg := range byEvent {
		agg.event.SourceClassifications = sortedSet(agg.classifications)
		agg.event.SourceFlowInstances = sortedSet(agg.flowInstances)
		agg.event.SourceSubscriberTypes = sortedSet(agg.subscriberTypes)
		agg.event.SourceSubscriberIDs = sortedSet(agg.subscriberIDs)
		out = append(out, agg.event)
	}
	lineage := make([]runfork.RunForkContractFrontierLineageEvent, 0, len(lineageByEvent))
	for _, agg := range lineageByEvent {
		agg.event.SourceClassifications = sortedSet(agg.classifications)
		agg.event.SourceFlowInstances = sortedSet(agg.flowInstances)
		agg.event.SourceSubscriberTypes = sortedSet(agg.subscriberTypes)
		agg.event.SourceSubscriberIDs = sortedSet(agg.subscriberIDs)
		lineage = append(lineage, agg.event)
	}
	sort.Slice(lineage, func(i, j int) bool {
		if lineage[i].EventName != lineage[j].EventName {
			return lineage[i].EventName < lineage[j].EventName
		}
		return lineage[i].SourceEventID < lineage[j].SourceEventID
	})
	return out, lineage
}

func contractFrontierPubsubDefinitions(table *runtimebus.RouteTable, source semanticview.Source, runID string, name events.EventType, routing events.RoutingSource, instances []runtimeflowidentity.Instance) ([]runtimebus.Subscriber, error) {
	keys := runtimebus.SourceEventRouteKeys(name, routing)
	var out []runtimebus.Subscriber
	for _, scope := range semanticview.FlowScopes(source) {
		// Static/root roles are source-only, non-executing description, chosen
		// before construction reads. They are never a missing-header fallback.
		declarationRole, err := selectedContractPubsubDeclarationRole(source, scope.ID)
		if err != nil {
			return nil, err
		}
		if !declarationRole {
			continue
		}
		definitions, err := table.PubsubDeclarationDefinitions(scope.ID, keys)
		if err != nil {
			return nil, err
		}
		out = append(out, definitions...)
	}
	for _, instance := range instances {
		declarationRole, err := selectedContractPubsubDeclarationRole(source, instance.TemplateID)
		if err != nil {
			return nil, err
		}
		if declarationRole {
			continue
		}
		definitions, err := table.PubsubReceiverDefinitions(runID, instance, keys)
		if err != nil {
			return nil, err
		}
		out = append(out, definitions...)
	}
	return out, nil
}

func selectedContractPubsubDeclarationRole(source semanticview.Source, flowID string) (bool, error) {
	if flowID == semanticview.RootExecutionFlowID(source) {
		return true, nil
	}
	return runtimepipeline.StandingConstructionIsKeyless(source, flowID)
}

func contractFrontierExactFlowInstances(runID string, item runfork.RunForkPendingWork) ([]string, error) {
	candidates := []string{
		item.RoutingSource.Route().FlowInstance,
		item.FlowInstance,
		item.DeliveryRoute.Target.Route().FlowInstance,
	}
	agentIdentity := item.DeliveryRoute.AgentIdentity.Normalize()
	if !agentIdentity.IsZero() {
		if err := agentIdentity.Validate(); err != nil {
			return nil, fmt.Errorf("selected-contract pending agent delivery has invalid identity: %w", err)
		}
		if agentIdentity.RunID != strings.TrimSpace(runID) {
			return nil, fmt.Errorf(
				"selected-contract pending agent delivery run_id %s disagrees with source run_id %s",
				agentIdentity.RunID,
				strings.TrimSpace(runID),
			)
		}
		candidates = append(candidates, agentIdentity.FlowInstance())
	}
	seen := make(map[string]struct{}, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, candidate := range candidates {
		candidate = strings.Trim(strings.TrimSpace(candidate), "/")
		if candidate == "" {
			continue
		}
		if _, exists := seen[candidate]; exists {
			continue
		}
		seen[candidate] = struct{}{}
		out = append(out, candidate)
	}
	sort.Strings(out)
	return out, nil
}

func contractFrontierRoutingSource(pending []runfork.RunForkPendingWork, eventID string) events.RoutingSource {
	eventID = strings.TrimSpace(eventID)
	for _, item := range pending {
		if strings.TrimSpace(item.EventID) == eventID {
			return item.RoutingSource
		}
	}
	return events.NoRoutingSource()
}

type contractFrontierEvaluatedRoute struct {
	connectMatched            bool
	requiresRuntimeResolution bool
	recipients                []runfork.RunForkContractFrontierRecipient
	nodeIDs                   []string
}

// A finished event isn't delivered again. An edge of the selected files that it
// can't be routed on gives no recipient; it doesn't refuse the fork.
func contractFrontierRouteEvaluation(routeTable *runtimebus.RouteTable, selectedSource semanticview.Source, graph runtimepinrouting.CompiledConnectGraph, cut runfork.RunForkPlan, constructors fixedCutConstructionIndex, eventID, eventName string, source events.RoutingSource, instances []runtimeflowidentity.Instance, reply *replycontext.Record, finished bool) (contractFrontierEvaluatedRoute, error) {
	runID := strings.TrimSpace(cut.SourceRunID)
	eventName = strings.Trim(strings.TrimSpace(eventName), "/")
	if routeTable == nil || runID == "" || eventName == "" {
		return contractFrontierEvaluatedRoute{}, fmt.Errorf("selected frontier requires route table, exact run and event")
	}
	if source.Empty() {
		// Absence grants no connect authority. Exact local receiver evidence is
		// admitted separately; event-name parsing must not manufacture a source.
		return contractFrontierEvaluatedRoute{}, nil
	}
	if selector, found, err := cut.HistoricalRouteSelector(eventID); err != nil {
		return contractFrontierEvaluatedRoute{}, err
	} else if found && (selector.Type() != events.EventType(eventName) || selector.RoutingSource() != source) {
		return contractFrontierEvaluatedRoute{}, fmt.Errorf("selected connect source contradicts its captured selector")
	}
	sourceEvent, err := runtimepinrouting.AdmitSourceEvent(events.EventType(eventName), source)
	if err != nil {
		return contractFrontierEvaluatedRoute{}, err
	}
	out := contractFrontierEvaluatedRoute{}
	seenNodes := map[string]struct{}{}
	plans := graph.MatchingSourceEvent(sourceEvent)
	runtimepinrouting.SortConnectPlansAncestorFirst(plans)
	selected := make(fixedCutConnectSelection)
	for _, plan := range plans {
		targets, matched, err := contractFrontierPlanTargets(selectedSource, cut, constructors, selected, eventID, source, plan, reply)
		if err != nil && finished {
			continue
		}
		if err != nil {
			return contractFrontierEvaluatedRoute{}, err
		}
		if !matched {
			continue
		}
		out.connectMatched = true
		definitions, err := selectedContractConnectDefinitions(routeTable, plan, runID, instances)
		if err != nil {
			return contractFrontierEvaluatedRoute{}, err
		}
		evaluation := graph.EvaluateMaterializedRecipients(plan, targets, definitions)
		if _, err := evaluation.Ledger(); err != nil {
			return contractFrontierEvaluatedRoute{}, err
		}
		out.requiresRuntimeResolution = out.requiresRuntimeResolution || evaluation.RequiresRuntimeResolution()
		for _, association := range evaluation.Associations() {
			recipient := association.Recipient()
			var typedRecipient events.DeliveryRecipient
			if recipient.Kind() == runtimepinrouting.ConnectRecipientAgent {
				typedRecipient = events.MustAgentDeliveryRecipient(recipient.ID())
			} else {
				typedRecipient = events.MustNodeDeliveryRecipient(recipient.Handler().Node())
				seenNodes[typedRecipient.ID()] = struct{}{}
			}
			projected, err := forkrecipient.NewConnect(forkrecipient.Input{
				Recipient: typedRecipient, Path: recipient.Path(), AgentPlan: recipient.AgentPlan(),
				HandlerNode: recipient.Handler().Node(), HandlerEvent: recipient.HandlerEvent(), RouteSource: "connect_route_plan",
			}, association.PlanIdentity(), association.ReceiverIdentity())
			if err != nil {
				return contractFrontierEvaluatedRoute{}, err
			}
			out.recipients = append(out.recipients, projected)
		}
	}
	out.nodeIDs = sortedSet(seenNodes)
	out.recipients, err = forkrecipient.CanonicalSet(out.recipients)
	return out, err
}

func selectedContractConnectDefinitions(table *runtimebus.RouteTable, plan runtimepinrouting.ConnectRoutePlan, runID string, instances []runtimeflowidentity.Instance) ([]runtimepinrouting.ConnectRecipientRegistration, error) {
	flowID := plan.ReceiverEndpoint().Readback().FlowID
	if plan.ReceiverEndpoint().IsRoot() {
		// Non-executing selected-contract projection describes static roles.
		// It neither observes construction nor authorizes their execution.
		return table.ConnectDeclarationDefinitions(flowID), nil
	}
	var definitions []runtimepinrouting.ConnectRecipientRegistration
	for _, instance := range instances {
		if instance.TemplateID != flowID {
			continue
		}
		bound, err := table.ConnectReceiverDefinitions(runID, instance)
		if err != nil {
			return nil, err
		}
		definitions = append(definitions, bound...)
	}
	if len(definitions) == 0 && !plan.RequiresRuntimeResolution() {
		return table.ConnectDeclarationDefinitions(flowID), nil
	}
	return definitions, nil
}

func contractFrontierPlanTargets(source semanticview.Source, cut runfork.RunForkPlan, constructors fixedCutConstructionIndex, selected fixedCutConnectSelection, eventID string, routingSource events.RoutingSource, plan runtimepinrouting.ConnectRoutePlan, reply *replycontext.Record) ([]events.RouteIdentity, bool, error) {
	runID := cut.SourceRunID
	if plan.ReplyRole() == runtimepinrouting.ConnectReplyRoleResponse {
		if reply == nil {
			return nil, true, nil
		}
		if !plan.MatchesReplyRecord(*reply) {
			return nil, false, nil
		}
		return []events.RouteIdentity{reply.Origin}, true, nil
	}
	if plan.ReceiverEndpoint().IsRoot() {
		coordinate, err := semanticview.AdmitRootExecutionCoordinate(source, runID)
		if err != nil {
			return nil, false, err
		}
		// A selection coordinate, not persisted entity ownership. The evaluator
		// retains root declaration paths and runless agent plans.
		return []events.RouteIdentity{{FlowID: coordinate.FlowID(), FlowInstance: coordinate.RunID()}}, true, nil
	}
	if plan.RequiresRuntimeResolution() {
		return fixedCutConnectTargets(source, cut, constructors, selected, eventID, routingSource, plan)
	}
	if selector, found, err := cut.HistoricalRouteSelector(eventID); err != nil {
		return nil, false, err
	} else if found && len(cut.Entities) != 0 && plan.ReceiverEndpoint().Readback().FlowID != plan.Readback().FlowPath {
		parent, err := fixedCutConnectParent(source, cut, constructors, selected, selector, plan)
		if err != nil {
			return nil, false, err
		}
		instance, err := runtimeflowidentity.KeylessChild(source, parent, plan.ReceiverEndpoint().Readback().FlowID)
		if err != nil {
			return nil, false, err
		}
		stored, found := constructors.byPath[instance.InstancePath]
		if !found || stored.instance != instance {
			return nil, false, fmt.Errorf("selected static receiver lacks its exact captured constructor")
		}
		return []events.RouteIdentity{plan.ReceiverRoute(instance.InstancePath, instance.EntityID)}, true, nil
	}
	materialized := runtimepinrouting.MaterializeConnectRoutePlan(plan)
	if !materialized.Failure.Empty() {
		return nil, false, fmt.Errorf("selected static connect materialization: %s", materialized.Failure.Code())
	}
	targets := append([]events.RouteIdentity(nil), materialized.TargetSet...)
	if !materialized.Target.Empty() {
		targets = append(targets, materialized.Target)
	}
	return targets, true, nil
}

func workflowNodeSubscribers(nodes []runtimepipeline.WorkflowNode, eventNames ...string) []string {
	wanted := map[string]struct{}{}
	for _, eventName := range eventNames {
		addString(wanted, eventName)
	}
	if len(wanted) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	for _, node := range nodes {
		for _, subscription := range node.Subscriptions {
			if _, ok := wanted[strings.TrimSpace(string(subscription))]; !ok {
				continue
			}
			addString(seen, node.Node.Key())
		}
	}
	return sortedSet(seen)
}

func contractFrontierRecipients(in []runtimebus.Subscriber, eventType events.EventType) ([]runfork.RunForkContractFrontierRecipient, error) {
	out := make([]runfork.RunForkContractFrontierRecipient, 0, len(in))
	for _, subscriber := range in {
		recipient, err := subscriber.SelectedRecipient(eventType)
		if err != nil {
			return nil, err
		}
		out = append(out, recipient)
	}
	return forkrecipient.CanonicalSet(out)
}

func appendRunForkBlocker(blockers []runfork.RunForkUnsupportedBlocker, blocker runfork.RunForkUnsupportedBlocker) []runfork.RunForkUnsupportedBlocker {
	code := strings.TrimSpace(blocker.Code)
	if code == "" {
		return blockers
	}
	for _, existing := range blockers {
		if strings.TrimSpace(existing.Code) == code {
			return blockers
		}
	}
	blocker.Code = code
	blocker.Message = strings.TrimSpace(blocker.Message)
	return append(blockers, blocker)
}

func sortedUnique(values []string) []string {
	seen := map[string]struct{}{}
	for _, value := range values {
		addString(seen, value)
	}
	return sortedSet(seen)
}

func sortedSet(values map[string]struct{}) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func addString(values map[string]struct{}, value string) {
	value = strings.TrimSpace(value)
	if value != "" {
		values[value] = struct{}{}
	}
}
