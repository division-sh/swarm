package runfork

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/core/forkrecipient"
)

type historicalRouteSelectors struct {
	runID            string
	point            RunForkPoint
	events           map[string]events.Event
	inherited        *InheritedConstructionWitness
	pendingInherited map[events.RouteIdentity]func() (InheritedConstructionWitness, bool, error)
	ordinaryAncestor map[string]func() ([]AncestorDeliveryCompletion, error)
}

// AncestorDeliveryCompletion is a negative fact for one replay publication,
// not a delivery in the immediate source or authority to issue a new one.
type AncestorDeliveryCompletion struct {
	SourceRunID string
	Point       RunForkPoint
	EventID     string
	DeliveryID  string
	Route       events.DeliveryRoute
}

func (p RunForkPlan) WithOrdinaryReplayAncestorCompletions(readers map[string]func() ([]AncestorDeliveryCompletion, error)) RunForkPlan {
	if len(readers) == 0 || p.historicalRouteSelectors == nil {
		return p
	}
	copy := *p.historicalRouteSelectors
	copy.ordinaryAncestor = maps.Clone(readers)
	p.historicalRouteSelectors = &copy
	return p
}

func (p RunForkPlan) OrdinaryReplayAncestorCompletions(eventID string) ([]AncestorDeliveryCompletion, error) {
	bound := p.historicalRouteSelectors
	if bound == nil || bound.ordinaryAncestor[eventID] == nil {
		return nil, nil
	}
	ids, known := p.HistoricalEventIDs(p.ForkPoint.Revision)
	if bound.runID != p.SourceRunID || bound.point != p.ForkPoint || !known || !slices.Contains(ids, eventID) {
		return nil, fmt.Errorf("ancestor delivery evidence is outside its fixed replay publication")
	}
	rows, err := bound.ordinaryAncestor[eventID]()
	if err != nil {
		return nil, err
	}
	out := slices.Clone(rows)
	for i := range out {
		if out[i].SourceRunID == "" || out[i].SourceRunID == p.SourceRunID || out[i].Point.Validate() != nil ||
			out[i].EventID == "" || out[i].DeliveryID == "" || out[i].Route.Recipient.Empty() {
			return nil, fmt.Errorf("ancestor delivery evidence contradicts its fixed replay publication")
		}
		out[i].Route = out[i].Route.Normalized()
	}
	slices.SortFunc(out, func(a, b AncestorDeliveryCompletion) int { return strings.Compare(a.DeliveryID, b.DeliveryID) })
	return out, nil
}

// InheritedConstructionWitness is not physical membership in the child's cut.
// The native planner detaches the exact ancestor snapshot before deriving routes.
type InheritedConstructionWitness struct {
	Ancestor                                             RunForkPlan
	Lineage                                              []InheritedConstructionHop
	CreatingEventID, OriginalEntityID, ProjectedEntityID string
}

type InheritedConstructionHop struct {
	ChildRunID, SourceRunID string
	SourceCut               RunForkPoint
}

func (p RunForkPlan) WithInheritedConstructionWitness(w InheritedConstructionWitness) (RunForkPlan, error) {
	bound := p.historicalRouteSelectors
	if bound == nil || bound.inherited != nil || bound.runID != p.SourceRunID || bound.point != p.ForkPoint ||
		p.ForkPoint.RoutingSource.Route().EntityID != w.ProjectedEntityID {
		return p, fmt.Errorf("inherited constructor witness is outside its fixed producer cut")
	}
	if err := p.validateInheritedConstructionLineage(w); err != nil {
		return p, err
	}
	w.Lineage = slices.Clone(w.Lineage)
	copy := *bound
	copy.inherited = &w
	p.historicalRouteSelectors = &copy
	return p, nil
}

func (p RunForkPlan) validateInheritedConstructionLineage(w InheritedConstructionWitness) error {
	if len(w.Lineage) == 0 {
		return fmt.Errorf("inherited constructor witness is outside its fixed producer cut")
	}
	current := p.SourceRunID
	seen := map[string]bool{current: true}
	for _, hop := range w.Lineage {
		if hop.ChildRunID != current || hop.SourceRunID == "" || seen[hop.SourceRunID] || hop.SourceCut.Validate() != nil {
			return fmt.Errorf("inherited constructor witness crosses its fixed lineage")
		}
		current = hop.SourceRunID
		seen[current] = true
	}
	if current != w.Ancestor.SourceRunID || w.Lineage[len(w.Lineage)-1].SourceCut != w.Ancestor.ForkPoint {
		return fmt.Errorf("inherited constructor witness lacks its exact ancestor cut")
	}
	return nil
}

func (p RunForkPlan) InheritedConstructionWitness() (InheritedConstructionWitness, bool) {
	bound := p.historicalRouteSelectors
	if bound == nil || bound.inherited == nil || bound.runID != p.SourceRunID || bound.point != p.ForkPoint {
		return InheritedConstructionWitness{}, false
	}
	return cloneInheritedConstructionWitness(*bound.inherited), true
}

func cloneInheritedConstructionWitness(w InheritedConstructionWitness) InheritedConstructionWitness {
	w.Lineage = slices.Clone(w.Lineage)
	w.Ancestor.Entities = slices.Clone(w.Ancestor.Entities)
	w.Ancestor.PendingWork = slices.Clone(w.Ancestor.PendingWork)
	return w
}

func (p RunForkPlan) inheritedConstructionDigest() (string, error) {
	w, found := p.InheritedConstructionWitness()
	if !found {
		return "", nil
	}
	return p.constructionWitnessDigest(w)
}

func (p RunForkPlan) constructionWitnessDigest(w InheritedConstructionWitness) (string, error) {
	event, found, err := w.Ancestor.HistoricalRouteSelector(w.CreatingEventID)
	if err != nil || !found {
		return "", fmt.Errorf("inherited constructor witness lacks its admitted ancestor publication: %v", err)
	}
	admission, _ := event.PayloadAdmission()
	binding := admission.Binding()
	raw, err := json.Marshal(struct {
		ChildRun string
		ChildCut RunForkPoint
		Witness  InheritedConstructionWitness
		Event    events.Event
		Source   events.RoutingSource
		Schema   events.PayloadSchemaBindingInput
	}{p.SourceRunID, p.ForkPoint, w, event, event.RoutingSource(), events.PayloadSchemaBindingInput{
		BundleHash: binding.BundleHash(), FlowID: binding.FlowID(), EventKey: binding.EventKey(), SchemaDigest: binding.SchemaDigest(), SchemaClass: binding.SchemaClass(),
	}})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// The native planner supplies detached fixed-cut readers. Do not open them
// until the typed producer actually belongs to the admitted frontier.
func (p RunForkPlan) WithPendingProducerWitnessReaders(readers map[events.RouteIdentity]func() (InheritedConstructionWitness, bool, error)) RunForkPlan {
	if len(readers) == 0 || p.historicalRouteSelectors == nil {
		return p
	}
	copy := *p.historicalRouteSelectors
	copy.pendingInherited = maps.Clone(readers)
	p.historicalRouteSelectors = &copy
	return p
}

func (p RunForkPlan) pendingProducerEvents(frontier RunForkContractFrontierAdmission) map[events.RouteIdentity][]string {
	bound := p.historicalRouteSelectors
	if bound == nil || len(bound.pendingInherited) == 0 || bound.runID != p.SourceRunID || bound.point != p.ForkPoint {
		return nil
	}
	admitted := make(map[string]RunForkContractFrontierEvent, len(frontier.FrontierEvents))
	for _, event := range frontier.FrontierEvents {
		admitted[event.SourceEventID] = event
	}
	byProducer := make(map[events.RouteIdentity][]string)
	for _, work := range p.PendingWork {
		producer := work.RoutingSource.Route()
		event, present := admitted[work.EventID]
		if bound.pendingInherited[producer] == nil || !present || event.EventName != work.EventName || !slices.Contains(event.SourceFlowInstances, producer.FlowInstance) {
			continue
		}
		if !UnfinishedConstructionProducerWork(work) {
			continue
		}
		// A timer's message selects no receiver, so it isn't among the retained selectors.
		selector, retained := bound.events[work.EventID]
		if !retained && work.RoutingSource.Kind() == events.RoutingSourceFlowOwnedControl ||
			retained && selector.RoutingSource() == work.RoutingSource && string(selector.Type()) == work.EventName {
			byProducer[producer] = append(byProducer[producer], work.EventID)
		}
	}
	for producer, ids := range byProducer {
		slices.Sort(ids)
		byProducer[producer] = slices.Compact(ids)
	}
	return byProducer
}

func UnfinishedConstructionProducerWork(work RunForkPendingWork) bool {
	switch work.Classification {
	case RunForkPendingClassificationPending, RunForkPendingClassificationInProgress, RunForkPendingClassificationFailedRetryable:
		// A flow instance's stage timer sends as flow-owned control.
		kind := work.RoutingSource.Kind()
		return (kind == events.RoutingSourceConcreteTemplateInstance || kind == events.RoutingSourceFlowOwnedControl) && !work.RetainsTerminalBarrierHistory()
	default:
		return false
	}
}

func (p RunForkPlan) readPendingProducerWitness(producer events.RouteIdentity, ids []string) (InheritedConstructionWitness, bool, error) {
	if len(ids) == 0 {
		return InheritedConstructionWitness{}, false, nil
	}
	w, found, err := p.historicalRouteSelectors.pendingInherited[producer]()
	if err != nil || !found {
		return w, false, err
	}
	if w.ProjectedEntityID != producer.EntityID {
		return InheritedConstructionWitness{}, false, fmt.Errorf("inherited constructor witness crosses the pending producer entity")
	}
	err = p.validateInheritedConstructionLineage(w)
	return cloneInheritedConstructionWitness(w), err == nil, err
}

func (p RunForkPlan) PendingProducerConstructionWitness(producer events.RouteIdentity, frontier RunForkContractFrontierAdmission) (InheritedConstructionWitness, bool, error) {
	if p.historicalRouteSelectors == nil || p.historicalRouteSelectors.pendingInherited[producer] == nil {
		return InheritedConstructionWitness{}, false, nil
	}
	return p.readPendingProducerWitness(producer, p.pendingProducerEvents(frontier)[producer])
}

func (p RunForkPlan) pendingProducerWitnessDigest(w InheritedConstructionWitness, producer events.RouteIdentity, ids []string) (string, error) {
	witness, err := p.constructionWitnessDigest(w)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(struct {
		Witness      string
		Producer     events.RouteIdentity
		Publications []string
	}{witness, producer, ids})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// HistoricalRouteSelectorRequired narrows this optional projection using the
// existing event/schema classes. Invalid declared business facts still require
// canonical decoding; absence is not a way to repair their admission.
func HistoricalRouteSelectorRequired(class events.EventAdmissionClass, schemaClass events.PayloadSchemaClass, source events.RoutingSource) bool {
	if source.Empty() || source.Kind() == events.RoutingSourcePlatformControl || schemaClass == events.PayloadSchemaPlatform || schemaClass == events.PayloadSchemaSchemaLess {
		return false
	}
	switch class {
	case events.EventAdmissionRootIngress, events.EventAdmissionOperatorInjected,
		events.EventAdmissionChild, events.EventAdmissionInstancePublication,
		events.EventAdmissionReplay, events.EventAdmissionSelectedForkReplay, events.EventAdmissionInheritedFanOut:
		return true
	default:
		return false
	}
}

// WithHistoricalRouteSelectors retains decoded fixed-cut publications for
// selector evaluation only. It conveys neither source recipients nor replay work.
func (p RunForkPlan) WithHistoricalRouteSelectors(revision int64, publications []events.Event) (RunForkPlan, error) {
	ids, known := p.HistoricalEventIDs(revision)
	if !known || revision != p.ForkPoint.Revision || p.ForkPoint.Validate() != nil {
		return RunForkPlan{}, fmt.Errorf("route selectors require the exact fixed cut")
	}
	members := make(map[string]bool, len(ids))
	for _, id := range ids {
		members[id] = true
	}
	bound := &historicalRouteSelectors{runID: p.SourceRunID, point: p.ForkPoint, events: make(map[string]events.Event, len(publications))}
	for _, event := range publications {
		admission, admitted := event.PayloadAdmission()
		if !HistoricalRouteSelectorRequired(event.AdmissionClass(), admission.Binding().SchemaClass(), event.RoutingSource()) {
			continue
		}
		if event.RunID() != p.SourceRunID || !members[event.ID()] || event.ID() == "" || !admitted || !admission.Valid() {
			return RunForkPlan{}, fmt.Errorf("route selector publication is outside admitted fixed source history")
		}
		if err := events.ValidatePersistentEvent(event); err != nil {
			return RunForkPlan{}, fmt.Errorf("route selector publication %s: %w", event.ID(), err)
		}
		if _, duplicate := bound.events[event.ID()]; duplicate {
			return RunForkPlan{}, fmt.Errorf("duplicate route selector publication %s", event.ID())
		}
		bound.events[event.ID()] = event.Clone()
	}
	p.historicalRouteSelectors = bound
	return p, nil
}

func (p RunForkPlan) HistoricalRouteSelector(eventID string) (events.Event, bool, error) {
	var absent events.Event
	bound := p.historicalRouteSelectors
	if bound == nil {
		return absent, false, nil
	}
	if bound.runID != p.SourceRunID || bound.point != p.ForkPoint || bound.point.Revision != p.historicalRevision {
		return absent, false, fmt.Errorf("route selectors do not belong to this fixed cut")
	}
	event, found := bound.events[eventID]
	if !found {
		return absent, false, nil
	}
	ids, known := p.HistoricalEventIDs(bound.point.Revision)
	if !known || !slices.Contains(ids, eventID) || event.RunID() != p.SourceRunID {
		return absent, false, fmt.Errorf("route selector is outside fixed source history")
	}
	return event.Clone(), true, nil
}

// ConstructedRouteEvidence is an invocation-private binding, not an executable
// recipient grant. Only the route owner derives recipients before binding them.
type ConstructedRouteEvidence struct {
	proof               RunForkSelectedContractDynamicTopologyProof
	frontierFingerprint string
	selection           RunForkContractSelection
	completedRoutes     []string
	inherited           *inheritedConstructedRouteBinding
}

type inheritedConstructedRouteBinding struct {
	witnessDigest string
	event         RunForkSelectedContractRouteEvent
}

// BindInheritedConstructedRouteEvidence seals only the ancestor result derived
// by the fixed-cut owner, after it has matched the retained completed routes.
func (p RunForkPlan) BindInheritedConstructedRouteEvidence(event RunForkSelectedContractRouteEvent, frontier RunForkContractFrontierAdmission) (ConstructedRouteEvidence, error) {
	w, found := p.InheritedConstructionWitness()
	if !found {
		return ConstructedRouteEvidence{}, fmt.Errorf("inherited construction binding lacks its exact ancestor event: <nil>")
	}
	return p.bindInheritedConstructedRouteEvidence(w, p.ForkPoint.RoutingSource.Route(), nil, event, frontier)
}

func (p RunForkPlan) BindPendingProducerConstructedRouteEvidence(producer events.RouteIdentity, event RunForkSelectedContractRouteEvent, frontier RunForkContractFrontierAdmission) (ConstructedRouteEvidence, error) {
	ids := p.pendingProducerEvents(frontier)[producer]
	w, found, err := p.readPendingProducerWitness(producer, ids)
	if err != nil || !found {
		return ConstructedRouteEvidence{}, fmt.Errorf("inherited construction binding lacks its admitted pending producer: %v", err)
	}
	return p.bindInheritedConstructedRouteEvidence(w, producer, ids, event, frontier)
}

func (p RunForkPlan) bindInheritedConstructedRouteEvidence(w InheritedConstructionWitness, producer events.RouteIdentity, publications []string, event RunForkSelectedContractRouteEvent, frontier RunForkContractFrontierAdmission) (ConstructedRouteEvidence, error) {
	selector, selected, err := w.Ancestor.HistoricalRouteSelector(w.CreatingEventID)
	if err != nil || !selected || event.SourceEventID != selector.ID() ||
		event.EventName != string(selector.Type()) || event.Disposition != RunForkSelectedContractDispositionEvidenceOnly {
		return ConstructedRouteEvidence{}, fmt.Errorf("inherited construction binding lacks its exact ancestor event: %v", err)
	}
	_, _, frontierFingerprint, err := RunForkContractFrontierEvidenceBinding(frontier)
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	ancestor, err := w.Ancestor.BindConstructedRouteEvidence(w.OriginalEntityID, event.SourceEventID, event.DerivedRecipients, frontier)
	if err != nil {
		return ConstructedRouteEvidence{}, fmt.Errorf("inherited construction binding lacks exact recipients: %w", err)
	}
	if ancestor.proof.FlowInstance != producer.FlowInstance {
		return ConstructedRouteEvidence{}, fmt.Errorf("inherited construction binding crosses the producer path")
	}
	recipients := ancestor.proof.DerivedRecipients
	var digest string
	if len(publications) == 0 {
		digest, err = p.constructionWitnessDigest(w)
	} else {
		digest, err = p.pendingProducerWitnessDigest(w, producer, publications)
	}
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	event.DerivedRecipients = slices.Clone(recipients)
	event.HistoricalDeliveryRoutes = slices.Clone(event.HistoricalDeliveryRoutes)
	bound := &inheritedConstructedRouteBinding{witnessDigest: digest, event: event}
	fingerprint, err := bound.fingerprint(frontierFingerprint, frontier.ContractSelection)
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	return ConstructedRouteEvidence{proof: RunForkSelectedContractDynamicTopologyProof{
		FlowInstance: producer.FlowInstance, SourceEventIDs: []string{event.SourceEventID}, EventNames: []string{event.EventName},
		DerivedRecipients: recipients, FixedCutEvidenceFingerprint: fingerprint, Disposition: RunForkSelectedContractDispositionForkLocalTruth,
	}, frontierFingerprint: frontierFingerprint, selection: frontier.ContractSelection, inherited: bound}, nil
}

func (b *inheritedConstructedRouteBinding) fingerprint(frontier string, selection RunForkContractSelection) (string, error) {
	raw, err := json.Marshal(struct {
		Witness, Frontier string
		Event             RunForkSelectedContractRouteEvent
		Selection         RunForkContractSelection
	}{b.witnessDigest, frontier, b.event, selection})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// BindEagerChildRouteEvidence seals the completed edge checked by the fixed-cut
// admission owner. The keyed constructor binding is unchanged.
func (p RunForkPlan) BindEagerChildRouteEvidence(entityID, parentID, eventID string, recipients []RunForkContractFrontierRecipient, routes []events.DeliveryRoute, frontier RunForkContractFrontierAdmission) (ConstructedRouteEvidence, error) {
	bound, err := p.BindConstructedRouteEvidence(entityID, eventID, recipients, frontier)
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	var parent *RunForkMaterializedEntitySnapshotMetadata
	for _, entity := range p.Entities {
		if entity.EntityID == parentID {
			parent = entity.MaterializationMetadata
		}
	}
	path := bound.proof.FlowInstance
	observed, err := completedConstructedRouteKeys(path, routes)
	if err != nil || parent == nil || len(observed) == 0 {
		return ConstructedRouteEvidence{}, fmt.Errorf("eager child topology lacks exact parent or completed edge: %v", err)
	}
	var cutRoutes []events.DeliveryRoute
	for _, work := range p.PendingWork {
		if work.EventID == eventID && work.Classification == RunForkPendingClassificationDeliveredCompleted {
			cutRoutes = append(cutRoutes, work.DeliveryRoute)
		}
	}
	retained, err := completedConstructedRouteKeys(path, cutRoutes)
	if err != nil || !slices.Equal(observed, retained) {
		return ConstructedRouteEvidence{}, fmt.Errorf("eager child route differs from the completed fixed-cut edge: %v", err)
	}
	raw, err := json.Marshal(struct {
		Binding string
		Parent  *RunForkMaterializedEntitySnapshotMetadata
		Routes  []string
	}{bound.proof.FixedCutEvidenceFingerprint, parent, retained})
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	digest := sha256.Sum256(raw)
	bound.proof.FixedCutEvidenceFingerprint = hex.EncodeToString(digest[:])
	bound.completedRoutes = retained
	return bound, nil
}

func completedConstructedRouteKeys(path string, routes []events.DeliveryRoute) ([]string, error) {
	var keys []string
	for _, route := range routes {
		if route.Target.Route().FlowInstance != path {
			continue
		}
		id, err := route.Identity()
		if err != nil {
			return nil, err
		}
		keys = append(keys, events.EncodeDeliveryRouteIdentity(id))
	}
	slices.Sort(keys)
	return keys, nil
}

func (p RunForkPlan) BindConstructedRouteEvidence(entityID, eventID string, recipients []RunForkContractFrontierRecipient, frontier RunForkContractFrontierAdmission) (ConstructedRouteEvidence, error) {
	_, _, frontierFingerprint, err := RunForkContractFrontierEvidenceBinding(frontier)
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	event, found, err := p.HistoricalRouteSelector(eventID)
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	if !found {
		return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology requires its retained selector")
	}
	var entity *RunForkEntityState
	for i := range p.Entities {
		if p.Entities[i].EntityID == entityID {
			if entity != nil {
				return ConstructedRouteEvidence{}, fmt.Errorf("duplicate constructor evidence")
			}
			entity = &p.Entities[i]
		}
	}
	if entity == nil || entity.MaterializationMetadata == nil {
		return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology requires its captured constructor")
	}
	meta := entity.MaterializationMetadata
	native := len(bytes.TrimSpace(meta.InitialMaterialization)) != 0 && !bytes.Equal(bytes.TrimSpace(meta.InitialMaterialization), []byte("null"))
	historical := meta.HistoricalConstruction
	if meta.Owner != RunForkMaterializedEntitySnapshotMetadataOwner || meta.Source != RunForkMaterializedEntitySnapshotMetadataSourceFlowInstance ||
		meta.FlowInstance == "" || len(meta.FlowConfig) == 0 || native == (historical != nil) {
		return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology has incomplete fixed header")
	}
	// The route owner has admitted the complete captured chain before deriving
	// recipients. Bind that unchanged provenance, never a synthetic native receipt.
	if historical != nil && (historical.SourceRunID == "" || historical.SourceRunID == p.SourceRunID || historical.SourceRevision <= 0 || historical.SourceEntity.MaterializationMetadata == nil) {
		return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology lacks its exact historical cut")
	}
	canonical, err := forkrecipient.CanonicalSet(recipients)
	if err != nil || len(canonical) == 0 {
		return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology lacks derived recipients")
	}
	for _, recipient := range canonical {
		if recipient.Path != meta.FlowInstance {
			return ConstructedRouteEvidence{}, fmt.Errorf("constructed topology recipient has foreign instance")
		}
	}
	admission, _ := event.PayloadAdmission()
	binding := admission.Binding()
	raw, err := json.Marshal(struct {
		RunID               string
		Point               RunForkPoint
		EntityID            string
		Metadata            *RunForkMaterializedEntitySnapshotMetadata
		Event               events.Event
		Payload             json.RawMessage
		RoutingSource       events.RoutingSource
		Schema              events.PayloadSchemaBindingInput
		Recipients          []RunForkContractFrontierRecipient
		FrontierFingerprint string
		Selection           RunForkContractSelection
	}{p.SourceRunID, p.ForkPoint, entityID, meta, event, event.Payload(), event.RoutingSource(), events.PayloadSchemaBindingInput{
		BundleHash: binding.BundleHash(), FlowID: binding.FlowID(), EventKey: binding.EventKey(), SchemaDigest: binding.SchemaDigest(), SchemaClass: binding.SchemaClass()}, canonical, frontierFingerprint, frontier.ContractSelection})
	if err != nil {
		return ConstructedRouteEvidence{}, err
	}
	digest := sha256.Sum256(raw)
	return ConstructedRouteEvidence{proof: RunForkSelectedContractDynamicTopologyProof{
		FlowInstance: meta.FlowInstance, SourceEventIDs: []string{eventID}, EventNames: []string{string(event.Type())},
		DerivedRecipients: canonical, Disposition: RunForkSelectedContractDispositionForkLocalTruth,
		FixedCutEvidenceFingerprint: hex.EncodeToString(digest[:]),
	}, frontierFingerprint: frontierFingerprint, selection: frontier.ContractSelection}, nil
}

func (e ConstructedRouteEvidence) ProofFor(instance string, admission RunForkSelectedContractRouteAdmission) (RunForkSelectedContractDynamicTopologyProof, bool, error) {
	proof := e.proof
	if proof.FlowInstance != instance || proof.FixedCutEvidenceFingerprint == "" {
		return RunForkSelectedContractDynamicTopologyProof{}, false, nil
	}
	if e.frontierFingerprint != admission.FrontierEvidenceFingerprint || e.selection != admission.ContractSelection {
		return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("constructed route binding belongs to another frontier/selection")
	}
	if len(proof.SourceEventIDs) != 1 || len(proof.EventNames) != 1 {
		return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("invalid constructed route binding")
	}
	if e.inherited != nil {
		return e.inherited.proofFor(proof, admission)
	}
	for _, event := range admission.SelectedRouteEvents {
		if event.SourceEventID != proof.SourceEventIDs[0] || event.EventName != proof.EventNames[0] || event.Disposition == RunForkSelectedContractDispositionFailClosed {
			continue
		}
		var recipients []RunForkContractFrontierRecipient
		for _, recipient := range event.DerivedRecipients {
			if recipient.Path == instance {
				recipients = append(recipients, recipient)
			}
		}
		left, err := selectedContractModelRecipientKeys(recipients)
		if err != nil {
			return RunForkSelectedContractDynamicTopologyProof{}, false, err
		}
		right, err := selectedContractModelRecipientKeys(proof.DerivedRecipients)
		if err != nil {
			return RunForkSelectedContractDynamicTopologyProof{}, false, err
		}
		if !slices.Equal(left, right) {
			return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("constructed route recipients changed after selector admission")
		}
		if len(e.completedRoutes) != 0 {
			routes, err := completedConstructedRouteKeys(instance, event.HistoricalDeliveryRoutes)
			if err != nil || !slices.Equal(routes, e.completedRoutes) {
				return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("eager child completed routes changed after selector admission: %v", err)
			}
		}
		proof.SourceEventIDs = slices.Clone(proof.SourceEventIDs)
		proof.EventNames = slices.Clone(proof.EventNames)
		proof.DerivedRecipients = slices.Clone(proof.DerivedRecipients)
		return proof, true, nil
	}
	return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("constructed route lost its retained selector event")
}

func (witness *inheritedConstructedRouteBinding) proofFor(proof RunForkSelectedContractDynamicTopologyProof, admission RunForkSelectedContractRouteAdmission) (RunForkSelectedContractDynamicTopologyProof, bool, error) {
	fingerprint, err := witness.fingerprint(admission.FrontierEvidenceFingerprint, admission.ContractSelection)
	if err != nil || fingerprint != proof.FixedCutEvidenceFingerprint ||
		witness.event.SourceEventID != proof.SourceEventIDs[0] || witness.event.EventName != proof.EventNames[0] ||
		!slices.Equal(witness.event.DerivedRecipients, proof.DerivedRecipients) {
		return RunForkSelectedContractDynamicTopologyProof{}, false, fmt.Errorf("inherited construction proof differs from its bound ancestor witness: %v", err)
	}
	proof.SourceEventIDs = slices.Clone(proof.SourceEventIDs)
	proof.EventNames = slices.Clone(proof.EventNames)
	proof.DerivedRecipients = slices.Clone(proof.DerivedRecipients)
	return proof, true, nil
}
