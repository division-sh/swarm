package runbundle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/actors"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	"github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	"github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeengine "github.com/division-sh/swarm/internal/runtime/engine"
	"github.com/division-sh/swarm/internal/runtime/entityruntime"
	"github.com/division-sh/swarm/internal/runtime/eventschema"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/fanoutbarrier"
	"github.com/division-sh/swarm/internal/runtime/gateruntime"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/division-sh/swarm/internal/sourceartifact"
)

type UpgradeReader interface {
	ActiveAvailabilityReader
	ReadBundleUpgradeState(context.Context, string, semanticview.Source) (UpgradeState, error)
	ReadBundleUpgradeActivities(context.Context, string, semanticview.Source, bool) ([]UpgradeActivity, error)
}

// Sources retain declarations, not an admission result. The transition rereads
// domain state and derives the affected runs before performing any mutation.
type UpgradePlan struct {
	RecoveryDisabled bool `json:"-"`
	recoveryRun      string
	BundleHash       string                         `json:"bundle_hash"`
	Runs             map[string]string              `json:"runs"`
	Sources          map[string]semanticview.Source `json:"-"`
	CardCadence      decisioncard.CadencePolicy     `json:"card_cadence"`
}

func AdmitPinnedSources(ctx context.Context, reader UpgradeReader, candidate semanticview.Source, load func(context.Context, sourceartifact.RootAdmissionReference) (semanticview.Source, error)) (*UpgradePlan, error) {
	return admitPinnedSources(ctx, reader, candidate, load, true)
}

func AdmitStartupPinnedSources(ctx context.Context, reader UpgradeReader, candidate semanticview.Source, load func(context.Context, sourceartifact.RootAdmissionReference) (semanticview.Source, error)) (*UpgradePlan, error) {
	return admitPinnedSources(ctx, reader, candidate, load, false)
}

func admitPinnedSources(ctx context.Context, reader UpgradeReader, candidate semanticview.Source, load func(context.Context, sourceartifact.RootAdmissionReference) (semanticview.Source, error), observeOpen bool) (*UpgradePlan, error) {
	if ctx == nil {
		return nil, errors.New("bundle upgrade context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reader == nil || candidate == nil || load == nil {
		return nil, runtimefailures.New(runtimefailures.ClassDependencyUnavailable, "pinned_source_reader_unavailable", "run-bundle", "admit_sources", nil)
	}
	root, err := upgradeSourceReference(candidate)
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, "pinned_source_hash_invalid", "run-bundle", "admit_sources", nil, err)
	}
	hash := root.BundleHash
	plan := &UpgradePlan{BundleHash: hash, Runs: map[string]string{}, Sources: map[string]semanticview.Source{hash: candidate}}
	landingScopes := make(map[string]bool)
	for _, flow := range candidate.FlowScopes() {
		landingScopes[flowidentity.ScopeKey(candidate, flow.ID)] = true
	}
	availabilities, err := reader.ActiveNonStandingRunBundleAvailabilities(ctx)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "pinned_source_reader_unavailable", "run-bundle", "admit_sources", nil, err)
	}
	var blockers []UpgradeBlocker
	for _, available := range availabilities {
		stranded, err := plan.inspectRun(ctx, reader, candidate, load, available, landingScopes[available.LandingFlowPath], observeOpen)
		if err != nil {
			return nil, err
		}
		blockers = append(blockers, stranded...)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(blockers) != 0 {
		return nil, &UpgradeConflictError{Blockers: blockers}
	}
	return plan, nil
}

// A configured preview still sees the predecessor stamp. Check the projected
// work before installing the source, then repeat against the locked reread.
func (p *UpgradePlan) CheckDeliveryRecovery(disabled bool) error {
	p.RecoveryDisabled = disabled
	if disabled && p.recoveryRun != "" {
		return fmt.Errorf("runtime.recovery_on_startup=false but persisted runtime-owned work exists: deliveries for run %s", p.recoveryRun)
	}
	return nil
}

func checkRunUpgrade(ctx context.Context, reader UpgradeReader, current, candidate semanticview.Source, runID, hash string, moved, observeOpen bool, plan *UpgradePlan) ([]UpgradeBlocker, error) {
	activities, err := reader.ReadBundleUpgradeActivities(ctx, runID, current, moved)
	if err != nil {
		return nil, err
	}
	blockers, err := checkUpgradeActivities(current, candidate, runID, hash, activities, moved, observeOpen)
	if err != nil || !moved {
		return blockers, err
	}
	state, err := reader.ReadBundleUpgradeState(ctx, runID, current)
	if err != nil {
		return nil, runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "pinned_source_reader_unavailable", "run-bundle", "admit_sources", nil, err)
	}
	if state.NonStanding && plan.recoveryRun == "" {
		for _, delivery := range state.Deliveries {
			if delivery.Authority.Kind() == deliverylifecycle.ExecutionAuthorityNormalRuntime && AwaitingAdoption(delivery) {
				plan.recoveryRun = runID
				break
			}
		}
	}
	stranded, err := CheckUpgrade(ctx, current, candidate, state)
	if err != nil {
		return nil, err
	}
	return append(blockers, stranded...), nil
}

// A claimed agent is owned by turn recovery, not by the successor pass.
func AwaitingAdoption(delivery deliverylifecycle.Snapshot) bool {
	return delivery.Status == deliverylifecycle.StatusPending || delivery.Status == deliverylifecycle.StatusFailed ||
		(delivery.Status == deliverylifecycle.StatusInProgress && delivery.SubscriberClass == deliverylifecycle.SubscriberNode)
}

func upgradeSourceReference(source semanticview.Source) (sourceartifact.RootAdmissionReference, error) {
	bundle, ok := semanticview.Bundle(source)
	if !ok || bundle == nil || bundle.SourceArtifact == nil {
		return sourceartifact.RootAdmissionReference{}, errors.New("bundle upgrade requires an admitted artifact")
	}
	identity, err := contracts.BootBundleIdentity(bundle)
	if err != nil {
		return sourceartifact.RootAdmissionReference{}, err
	}
	rooted, err := bundle.RootedSource()
	if err != nil {
		return sourceartifact.RootAdmissionReference{}, err
	}
	if rooted.Admission().BundleHash() != identity.BundleHash {
		return sourceartifact.RootAdmissionReference{}, errors.New("bundle upgrade root differs from its compiled identity")
	}
	return rooted.Admission().Reference(), nil
}

// UpgradeState contains ordinary domain readbacks from one selected-store cut.
// It grants neither mutation authority nor permission to change a run's source.
type UpgradeState struct {
	NonStanding        bool
	RunID              string
	Instances          []UpgradeInstance
	Deliveries         []deliverylifecycle.Snapshot
	OpenTurnActors     []agentidentity.Identity
	Cards              []decisioncard.ListItem
	CommittedGateCards []decisioncard.Card
	Barriers           []fanoutbarrier.Barrier
	Events             []events.Event
	PublicationEvents  map[string]bool
	OpenFeeds          []UpgradeFeed
}

type UpgradeFeed struct {
	ID, BundleHash string
	Cursor, Total  int
}

func (p *UpgradePlan) inspectRun(ctx context.Context, reader UpgradeReader, candidate semanticview.Source, load func(context.Context, sourceartifact.RootAdmissionReference) (semanticview.Source, error), available Availability, servesLanding, observeOpen bool) ([]UpgradeBlocker, error) {
	if !available.Available() {
		return nil, fmt.Errorf("bundle upgrade source unavailable: %s", available.DetailString())
	}
	// Serve moves a paused run only when the candidate serves its landing scope.
	if available.Status == string(runlifecycle.StatePaused) && (available.LandingFlowPath == "" || !servesLanding) {
		return nil, nil
	}
	current := p.Sources[available.BundleHash]
	if current == nil {
		var err error
		current, err = load(ctx, available.RootReference)
		if err != nil {
			return nil, runtimefailures.Wrap(runtimefailures.ClassDependencyUnavailable, "pinned_source_reader_unavailable", "run-bundle", "admit_sources", nil, err)
		}
	}
	before, err := upgradeSourceReference(current)
	if err != nil || before != available.RootReference {
		return nil, runtimefailures.Wrap(runtimefailures.ClassSchemaInvalid, "pinned_source_hash_invalid", "run-bundle", "admit_sources", nil, errors.Join(fmt.Errorf("bundle upgrade source differs from run %s", available.RunID), err))
	}
	p.Sources[available.BundleHash] = current
	moved := available.BundleHash != p.BundleHash
	blockers, err := checkRunUpgrade(ctx, reader, current, candidate, available.RunID, p.BundleHash, moved, observeOpen, p)
	if moved && err == nil {
		p.Runs[available.RunID] = available.BundleHash
	}
	return blockers, err
}

// UpgradeInstance avoids a dependency on the pipeline executor, which itself
// consumes runbundle. Its fields come from the canonical instance decoder.
type UpgradeInstance struct {
	Route        flowidentity.Route
	EntityID     string
	FlowID       string
	Status       string
	Terminated   bool
	Stage        string
	Fields       map[string]any
	StateBuckets map[string]any
}

type UpgradeBlocker struct {
	RunID        string
	FlowInstance string
	EntityID     string
	Kind         string
	Detail       string
	Location     string
	treeMessage  string
}

// UpgradeConflictError reports all stranded obligations without changing them.
type UpgradeConflictError struct {
	Blockers []UpgradeBlocker
}

func (e *UpgradeConflictError) Error() string {
	details := make([]string, 0, len(e.Blockers))
	for _, blocker := range e.Blockers {
		if blocker.treeMessage != "" {
			details = append(details, blocker.treeMessage)
			continue
		}
		if blocker.Kind == "feed_open" {
			details = append(details, blocker.Detail)
			continue
		}
		details = append(details, fmt.Sprintf("run %s instance %s entity %s: %s (%s) at %s",
			blocker.RunID, blocker.FlowInstance, blocker.EntityID, blocker.Kind, blocker.Detail, blocker.Location))
	}
	return "bundle upgrade would strand retained work: " + strings.Join(details, "; ")
}

func (e *UpgradeConflictError) Unwrap() error {
	return runtimefailures.New(runtimefailures.ClassLifecycleConflict, "bundle_upgrade_blocked", "run-bundle", "upgrade", nil)
}

// CheckUpgrade is shared by verify and serve. The native transition owner must
// reread at its fenced commit boundary; this result is not a reusable admission.
func CheckUpgrade(ctx context.Context, current, candidate semanticview.Source, state UpgradeState) ([]UpgradeBlocker, error) {
	if ctx == nil || current == nil || candidate == nil || strings.TrimSpace(state.RunID) == "" {
		return nil, errors.New("bundle upgrade requires context, both sources and the exact run")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	before, _ := semanticview.Bundle(current)
	after, _ := semanticview.Bundle(candidate)
	if before == nil || after == nil {
		return nil, errors.New("bundle upgrade requires both admitted declarations")
	}
	if before == after || (before.SourceArtifact != nil && after.SourceArtifact != nil && before.SourceArtifact.BundleHash() == after.SourceArtifact.BundleHash()) {
		return nil, nil
	}
	check := upgradeCheck{current: current, candidate: candidate, runID: state.RunID}
	if before.SourceArtifact != nil {
		check.openFeeds(state.OpenFeeds, before.SourceArtifact.BundleHash())
	}
	if err := check.instances(ctx, state.Instances, state.CommittedGateCards); err != nil {
		return nil, err
	}
	if err := check.waitingWork(state); err != nil {
		return nil, err
	}
	for _, actor := range state.OpenTurnActors {
		if err := check.openTurn(actor, state.Instances); err != nil {
			return nil, err
		}
	}
	for _, card := range state.Cards {
		if err := check.card(card); err != nil {
			return nil, err
		}
	}
	for _, barrier := range state.Barriers {
		if err := check.barrier(barrier); err != nil {
			return nil, err
		}
	}
	return check.blockers, ctx.Err()
}

func (check *upgradeCheck) waitingWork(state UpgradeState) error {
	byEvent := make(map[string]events.Event, len(state.Events))
	for _, event := range state.Events {
		if event.RunID() != state.RunID || event.ID() == "" {
			return errors.New("bundle upgrade event belongs to another run or lacks identity")
		}
		byEvent[event.ID()] = event
		if !state.PublicationEvents[event.ID()] {
			continue
		}
		changed, err := upgradeEventSchemaChanged(check.current, check.candidate, event)
		if err != nil {
			return err
		}
		if changed {
			route := event.RoutingSource().Route()
			check.add(route.FlowInstance, event.EntityID(), route.FlowID, "queued_event_schema_changed", string(event.Type()), "events", string(event.Type()))
		}
	}
	for _, delivery := range state.Deliveries {
		if err := check.delivery(delivery, byEvent); err != nil {
			return err
		}
	}
	return nil
}

func (c *upgradeCheck) instances(ctx context.Context, instances []UpgradeInstance, cards []decisioncard.Card) error {
	removed, err := c.tree(ctx, instances)
	if err != nil {
		return err
	}
	for _, instance := range instances {
		if err := c.instance(instance, removed[instance.FlowID]); err != nil {
			return err
		}
		if err := c.committedGate(instance, cards); err != nil {
			return err
		}
	}
	return nil
}

func (c *upgradeCheck) committedGate(instance UpgradeInstance, cards []decisioncard.Card) error {
	carrier, err := runtimeengine.StateCarrierFromPersisted(nil, nil, instance.StateBuckets)
	if err != nil {
		return err
	}
	activations, err := gateruntime.List(carrier.StateBuckets)
	if err != nil {
		return err
	}
	for _, activation := range activations {
		if activation.Status != gateruntime.StatusDecisionCommitted {
			continue
		}
		var matches []decisioncard.Card
		for _, card := range cards {
			if card.CardID == activation.CardID {
				matches = append(matches, card)
			}
		}
		if len(matches) != 1 {
			return errors.New("committed gate requires its singular decided card")
		}
		card := matches[0]
		anchor, err := card.Anchor.StageGate()
		if err != nil {
			return err
		}
		if card.RunID != c.runID || card.Status != decisioncard.StatusDecided || card.DecisionEventID != activation.DecisionEventID || anchor.Route != instance.Route || anchor.EntityID != instance.EntityID || anchor.FlowID != instance.FlowID || instance.Stage != activation.Stage {
			return errors.New("committed gate contradicts its exact instance or decision")
		}
		issued, err := decisioncard.IssuedGateOffer(card, activation)
		if err != nil {
			return err
		}
		prior, err := decisioncard.CompileGateOffer(c.current, activation.FlowID, activation.Stage)
		if err != nil || !issued.Equal(prior) {
			return errors.Join(errors.New("committed gate differs from the current source contract"), err)
		}
		if _, found := c.candidate.WorkflowGateForStage(activation.FlowID, activation.Stage); !found {
			c.add(anchor.Route.InstancePath, anchor.EntityID, anchor.FlowID, "committed_gate_contract_changed", activation.DecisionID, "schema", "stages")
			continue
		}
		next, err := decisioncard.CompileGateOffer(c.candidate, activation.FlowID, activation.Stage)
		if err != nil {
			return err
		}
		if !issued.Equal(next) {
			c.add(anchor.Route.InstancePath, anchor.EntityID, anchor.FlowID, "committed_gate_contract_changed", activation.DecisionID, "schema", "stages")
		}
	}
	return nil
}

type upgradeCheck struct {
	current, candidate semanticview.Source
	runID              string
	blockers           []UpgradeBlocker
}

func (c *upgradeCheck) add(instance, entity, flow, kind, detail, family, member string) {
	c.blockers = append(c.blockers, UpgradeBlocker{
		RunID: c.runID, FlowInstance: instance, EntityID: entity, Kind: kind,
		Detail: detail, Location: upgradeLocation(c.candidate, flow, family, member),
	})
}

func (c *upgradeCheck) instance(instance UpgradeInstance, removed bool) error {
	if !instance.Route.Valid() || instance.EntityID == "" || instance.FlowID == "" {
		return errors.New("bundle upgrade instance readback is incomplete")
	}
	if _, exists := c.current.FlowSchemaByID(instance.FlowID); !exists {
		return errors.New("bundle upgrade instance has no admitted source declaration")
	}
	if instance.Status != "active" {
		return nil
	}
	if !removed && instance.Stage != "" {
		topology, exists := semanticview.WorkflowStageTopology(c.candidate, instance.FlowID)
		if _, err := topology.ResolveStoredStage(instance.Stage); !exists || err != nil {
			c.add(instance.Route.InstancePath, instance.EntityID, instance.FlowID, "stage_removed", instance.Stage, "schema", "stages")
		}
	}
	if !removed {
		if err := checkUpgradeFields(c.candidate, instance); err != nil {
			c.add(instance.Route.InstancePath, instance.EntityID, instance.FlowID, "field_value_incompatible", err.Error(), "state", "")
		}
	}
	buckets, err := joinruntime.PersistedBuckets(instance.StateBuckets)
	if err != nil {
		return err
	}
	joins, err := joinruntime.List(buckets)
	if err != nil {
		return err
	}
	for _, join := range joins {
		if join.Status == joinruntime.StatusOpen || join.OutcomePending {
			c.add(instance.Route.InstancePath, instance.EntityID, instance.FlowID, "join_in_flight", join.JoinRef().Declaration().Key(), "nodes", "")
		}
	}
	return nil
}

func (c *upgradeCheck) delivery(delivery deliverylifecycle.Snapshot, byEvent map[string]events.Event) error {
	if delivery.RunID != c.runID {
		return errors.New("bundle upgrade delivery belongs to another run")
	}
	if delivery.Terminal() {
		return nil
	}
	event, found := byEvent[delivery.EventID]
	if !found {
		return errors.New("bundle upgrade delivery lacks its exact event readback")
	}
	if reason, err := DeliveryAdoptionReason(c.current, delivery, event); err != nil || reason != "" {
		return err
	}
	route := delivery.Route.Target.Route()
	if !upgradeDeliveryTargetPresent(c.candidate, delivery, event) {
		if delivery.Route.Recipient.IsAgent() {
			detail := fmt.Sprintf("agent %s has a %s delivery for %s. Put the previous files back, start and let it finish before taking the agent out.", delivery.SubscriberID, delivery.Status, event.Type())
			c.blockers = append(c.blockers, UpgradeBlocker{RunID: c.runID, FlowInstance: route.FlowInstance, EntityID: route.EntityID,
				Kind: "delivery_target_removed", Detail: detail, Location: upgradeLocation(c.current, route.FlowID, "agents", "["+strconv.Quote(delivery.SubscriberID)+"]")})
			return nil
		}
		c.add(route.FlowInstance, route.EntityID, route.FlowID, "delivery_target_removed", delivery.SubscriberID+"/"+string(event.Type()), "nodes", "")
		return nil
	}
	if reason, err := DeliveryAdoptionReason(c.candidate, delivery, event); err != nil {
		return err
	} else if reason != "" {
		c.add(route.FlowInstance, route.EntityID, route.FlowID, "queued_event_schema_changed", delivery.SubscriberID+"/"+string(event.Type()), "events", string(event.Type()))
	}
	return nil
}

func (c *upgradeCheck) openFeeds(feeds []UpgradeFeed, currentHash string) {
	var first UpgradeFeed
	count := 0
	for _, feed := range feeds {
		if feed.BundleHash == currentHash {
			if count == 0 {
				first = feed
			}
			count++
		}
	}
	if count == 0 {
		return
	}
	text := fmt.Sprintf("Run %s is still sending feed %s (%d of %d).", c.runID, first.ID, first.Cursor, first.Total)
	if count == 2 {
		text += " There is 1 more open feed."
	} else if count > 2 {
		text += fmt.Sprintf(" There are %d more open feeds.", count-1)
	}
	text += fmt.Sprintf(" Swarm can't finish it with changed files yet. Put the previous files back and start again. If the run is paused, continue it with `swarm control continue %s`. When `swarm run fan-out list %s --status open` shows no feed any more, change the files.", c.runID, c.runID)
	c.blockers = append(c.blockers, UpgradeBlocker{RunID: c.runID, Kind: "feed_open", Detail: text})
}

func (c *upgradeCheck) openTurn(actor agentidentity.Identity, instances []UpgradeInstance) error {
	if actor.RunID != c.runID || actor.Validate() != nil {
		return errors.New("bundle upgrade turn lacks its exact run and actor")
	}
	for _, instance := range instances {
		flow := flowidentity.RunScopedFlowInstance{RunID: c.runID, Route: instance.Route}
		if !flow.MatchesAgentRoute(actor) {
			continue
		}
		route := events.RouteIdentity{FlowID: instance.FlowID, FlowInstance: instance.Route.InstancePath, EntityID: instance.EntityID}
		c.removedAgent(actors.AgentConfig{ID: actor.AgentID(), FlowID: instance.FlowID, Identity: actor}, route,
			"unfinished turn or provider call", "let it finish")
		return nil
	}
	return errors.New("bundle upgrade turn lacks its exact stored instance")
}

func (c *upgradeCheck) removedAgent(agent actors.AgentConfig, route events.RouteIdentity, work, advice string) {
	local, _, present := semanticview.ResolveAgentRegistryEntry(c.current, agent)
	if !present {
		return
	}
	if _, _, survives := semanticview.ResolveAgentRegistryEntry(c.candidate, agent); survives {
		return
	}
	detail := fmt.Sprintf("agent %s has an %s. Put the previous files back, start and %s before taking the agent out.", agent.ID, work, advice)
	c.blockers = append(c.blockers, UpgradeBlocker{RunID: c.runID, FlowInstance: route.FlowInstance, EntityID: route.EntityID,
		Kind: "agent_work_open", Detail: detail, Location: upgradeLocation(c.current, route.FlowID, "agents", "["+strconv.Quote(local)+"]")})
}

func (c *upgradeCheck) card(card decisioncard.ListItem) error {
	if card.RunID != c.runID {
		return errors.New("bundle upgrade decision card belongs to another run")
	}
	if card.Status != "pending" {
		return nil
	}
	if card.Anchor.Kind() == decisioncard.AnchorKindHumanTask {
		task, err := card.Anchor.HumanTask()
		if err != nil {
			return err
		}
		route := task.Source.Route()
		if task.Source.Kind() == events.RoutingSourceRoot {
			route.FlowID, route.FlowInstance = semanticview.RootExecutionFlowID(c.current), c.runID
		}
		c.removedAgent(actors.AgentConfig{ID: task.RequesterAgentID, FlowID: route.FlowID}, route,
			"open question "+card.CardID, "answer the question")
		return nil
	}
	if card.Anchor.Kind() != decisioncard.AnchorKindStageGate {
		return nil
	}
	anchor, err := card.Anchor.StageGate()
	if err != nil {
		return err
	}
	if _, exists := c.candidate.WorkflowGateForStage(anchor.FlowID, anchor.Stage); !exists {
		c.add(anchor.Route.InstancePath, anchor.EntityID, anchor.FlowID, "gate_removed", anchor.Stage, "schema", "stages")
	}
	return nil
}

func (c *upgradeCheck) barrier(barrier fanoutbarrier.Barrier) error {
	if barrier.Registration.IntentKey.RunID != c.runID {
		return errors.New("bundle upgrade barrier belongs to another run")
	}
	if barrier.Status.BlocksCompletion() {
		registration := barrier.Registration
		c.add(registration.Route.InstancePath, registration.EntityID, registration.IntentKey.ElementRef.FlowPath, "join_in_flight", registration.IntentKey.String(), "nodes", "")
	}
	return nil
}

func checkUpgradeFields(candidate semanticview.Source, instance UpgradeInstance) error {
	if len(instance.Fields) == 0 {
		return nil
	}
	contract, found := entityruntime.ResolveForFlow(candidate, instance.FlowID)
	if !found && len(instance.Fields) != 0 {
		return errors.New("held entity fields have no candidate declaration")
	}
	normalized, err := entityruntime.NormalizeState(contract, instance.Fields)
	if err != nil {
		return err
	}
	before, err := canonicaljson.Bytes(instance.Fields)
	if err != nil {
		return err
	}
	after, err := canonicaljson.Bytes(normalized)
	if err != nil {
		return err
	}
	if string(before) != string(after) {
		return errors.New("held fields would require a value migration")
	}
	return nil
}

func upgradeDeliveryTargetPresent(candidate semanticview.Source, delivery deliverylifecycle.Snapshot, event events.Event) bool {
	if node, isNode := delivery.Route.Recipient.Node(); isNode {
		handlerEvent := event.Type()
		if !delivery.Route.ConnectClaim.Empty() {
			selected, found := delivery.Route.ConnectClaim.NodeHandlerEvent(node)
			return found && semanticview.ResolveExecutableNodeSubscriptionHandler(candidate, node, string(selected)).Matched
		}
		_, exists := candidate.ExecutableNodeEventHandler(node, string(handlerEvent))
		return exists || semanticview.ResolveExecutableNodeDirectDeliveryHandler(candidate, node, string(handlerEvent), delivery.Route.Target.Route()).Matched
	}
	if delivery.Route.Recipient.IsAgent() {
		flow := delivery.Route.Target.Route().FlowID
		_, _, exists := semanticview.ResolveAgentRegistryEntry(candidate, actors.AgentConfig{ID: delivery.SubscriberID, FlowID: flow, Identity: delivery.Route.AgentIdentity})
		return exists
	}
	return false
}

// DeliveryAdoptionReason judges retained delivery facts against one source. A
// nonempty reason means this source cannot execute the exact delivery.
func DeliveryAdoptionReason(source semanticview.Source, delivery deliverylifecycle.Snapshot, event events.Event) (string, error) {
	if !upgradeDeliveryTargetPresent(source, delivery, event) {
		return "receiver or handler is missing", nil
	}
	admission, ok := event.PayloadAdmission()
	if !ok {
		return "", errors.New("queued delivery lacks its admitted payload")
	}
	binding := admission.Binding()
	producer := binding.Producer()
	if producer.IsAuthored() {
		if _, present := source.FlowScopeByID(binding.FlowID()); !present {
			return "event producer is missing", nil
		}
	}
	resolved, err := semanticview.ResolveProducerEventSchema(source, producer, event)
	if err != nil {
		return "", err
	}
	if err := resolved.UnresolvedTypeError(); err != nil {
		return "", err
	}
	key, class := string(event.Type()), events.PayloadSchemaSchemaLess
	digest := canonicaljson.HashBytes([]byte("{}"))
	if resolved.HasSchema {
		key, class = resolved.EventKey, events.PayloadSchemaClass(resolved.Classification)
		if resolved.HasCompiled {
			digest = resolved.CompiledSchema.AcceptanceSchemaDigest()
		} else {
			raw, err := canonicaljson.Bytes(eventschema.CanonicalAcceptanceSchema(resolved.Schema.Schema))
			if err != nil {
				return "", err
			}
			digest = canonicaljson.HashBytes(raw)
		}
	} else if resolved.Reference.Digest() != "" {
		class, digest = events.PayloadSchemaPlatform, resolved.Reference.Digest()
	}
	if key != binding.EventKey() || class != binding.SchemaClass() || digest != binding.SchemaDigest() {
		return "event shape has changed", nil
	}
	if !pinrouting.StoredConnectReceiverPresent(source, delivery.Route) {
		return "connection receiver or its input shape has changed", nil
	}
	return "", nil
}

func upgradeEventSchemaChanged(current, candidate semanticview.Source, event events.Event) (bool, error) {
	flow := event.RoutingSource().Route().FlowID
	if flow == "" {
		flow = "."
	}
	before, found, err := upgradeEventSchema(current, flow, string(event.Type()))
	if err != nil || !found {
		return false, errors.Join(errors.New("queued event has no admitted source schema"), err)
	}
	after, found, err := upgradeEventSchema(candidate, flow, string(event.Type()))
	return !found || !bytes.Equal(before, after), err
}

func upgradeEventSchema(source semanticview.Source, flow, event string) ([]byte, bool, error) {
	resolved := semanticview.ResolveEventSchema(source, flow, event)
	if resolved.HasSchema {
		if err := resolved.UnresolvedTypeError(); err != nil {
			return nil, true, err
		}
		value, err := canonicaljson.Bytes(eventschema.CanonicalAcceptanceSchema(resolved.Schema.Schema))
		return value, true, err
	}
	// Reference-only platform entries retain their subtype owner; do not invent
	// an empty payload schema for them during bundle compatibility checks.
	proof := semanticview.ResolveFlowEventProof(source, flow, event)
	if !proof.HasSchema || !contracts.PlatformEventCatalogContains(source.PlatformSpec(), proof.CatalogKey) {
		return nil, false, nil
	}
	value, err := canonicaljson.Bytes(proof.Entry)
	return value, true, err
}

func upgradeLocation(source semanticview.Source, flow, family, member string) string {
	bundle, _ := semanticview.Bundle(source)
	if bundle == nil {
		return ""
	}
	if flow == "" {
		flow = "."
	}
	declaration, found := bundle.FlowSources[flow]
	if !found {
		flow, declaration, member = ".", bundle.FlowSources["."], ""
	}
	file := map[string]string{"schema": declaration.Schema, "state": declaration.State, "events": declaration.Events, "nodes": declaration.Nodes, "tools": declaration.Tools, "agents": declaration.Agents}[family]
	if file == "" {
		file, member = declaration.Schema, ""
	}
	if family == "events" && member != "" {
		proof := semanticview.ResolveFlowEventProof(source, flow, member)
		if proof.Local != "" {
			member = "[" + strconv.Quote(proof.Local) + "]"
		}
	}
	if location, found := bundle.IntroductionLocation(file, member, false); found {
		return fmt.Sprintf("%s:%d:%d", file, location.Line, location.Column)
	}
	if location, found := bundle.IntroductionLocation(file, "", false); found {
		return fmt.Sprintf("%s:%d:%d", file, location.Line, location.Column)
	}
	return file
}
