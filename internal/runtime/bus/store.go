package bus

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	"github.com/division-sh/swarm/internal/runtime/core/agentidentity"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimepinrouting "github.com/division-sh/swarm/internal/runtime/core/pinrouting"
	"github.com/division-sh/swarm/internal/runtime/core/provideroutput"
	runtimedeadletters "github.com/division-sh/swarm/internal/runtime/deadletters"
	runtimedelivery "github.com/division-sh/swarm/internal/runtime/deliverylifecycle"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	runtimereplycontext "github.com/division-sh/swarm/internal/runtime/replycontext"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
)

var (
	ErrAuthoritativeRecipientManifestUnavailable = errors.New("authoritative delivery recipient manifest is unavailable for non-persistent event stores")
	ErrExactDirectRecipientUnavailable           = errors.New("exact direct delivery recipient is unavailable")
)

type EventStore interface {
	ListEventDeliveryRecipients(ctx context.Context, eventID string) ([]string, error)
}

// CommitPublicationOwner owns the closed selected-store publication
// operation. Runtime supplies immutable semantic facts and receives immutable
// commit evidence; no callback or transaction capability crosses this port.
type CommitPublicationOwner interface {
	CommitPublication(context.Context, PublicationCommand) (CommittedPublication, error)
}

// APIEventPublicationCommitOwner owns the event.publish-specific atomic
// operation. The selected store commits publication facts and the deterministic
// API completion together without exposing its transaction to the API layer.
type APIEventPublicationCommitOwner interface {
	LookupAPIEventPublication(context.Context, apiidempotency.Request) (apiidempotency.Completion, bool, error)
	CommitAPIEventPublication(context.Context, APIEventPublicationCommand) (CommittedAPIEventPublication, error)
}

// DeploymentRunCreationCommitOwner commits an eventless run and its selected
// feeds and constructed root tree without a synthetic publication.
type DeploymentRunCreationCommitOwner interface {
	CommitDeploymentRunCreation(context.Context, DeploymentRunCreationCommand) (CommittedDeploymentRunCreation, error)
}

type DeploymentRunCreationCommand struct {
	RunCreation   durabledata.RunCreationCommand
	RunPrice      runlifecycle.RunPriceDecision `json:"-"`
	PublicationID string
	LiveRun       *runlifecycle.LiveRun
	Idempotency   apiidempotency.Request
	Root          FlowInstanceActivationCommand
}

type CommittedDeploymentRunCreation struct {
	Record       durabledata.RunCreationOperationRecord
	Completion   apiidempotency.Completion
	Activations  []runtimepipeline.CommittedFlowInstanceActivation
	Acknowledged bool
	Replay       bool
}

type APIEventPublicationCommand struct {
	Publication PublicationCommand
	Idempotency apiidempotency.Request
	Completion  apiidempotency.Completion
	RunCreation *durabledata.RunCreationCommand
	LiveRun     *runlifecycle.LiveRun
}

var ErrAPIEventLiveRunChanged = runlifecycle.ErrLiveRunChanged

func (c APIEventPublicationCommand) Validate() error {
	if err := c.Publication.Validate(); err != nil {
		return err
	}
	if err := c.validateLiveRunSelection(); err != nil {
		return err
	}
	return c.validateCompletion()
}

func (c APIEventPublicationCommand) validateLiveRunSelection() error {
	if live := c.LiveRun; live != nil {
		if err := live.Scope.Validate(); err != nil {
			return err
		}
		if (c.Idempotency.Method != "event.publish" && c.Idempotency.Method != "run.start") ||
			(c.RunCreation != nil && c.RunCreation.PublicationID == "") || live.RunID != c.Publication.Commit.Event.Event().RunID() ||
			!c.Publication.HasAuthorScope || live.Source.BundleHash() != c.Publication.AuthorScope.BundleHash {
			return fmt.Errorf("live publication selection does not match its event and source")
		}
	}
	return nil
}

func (c APIEventPublicationCommand) validateCompletion() error {
	if method := strings.TrimSpace(c.Idempotency.Method); method != "event.publish" && method != "run.start" {
		return fmt.Errorf("API event publication requires event.publish or run.start method authority")
	}
	expectedResourceID := strings.TrimSpace(c.Publication.Commit.Event.ID())
	if strings.TrimSpace(c.Idempotency.Method) == "run.start" && c.RunCreation != nil && c.RunCreation.PublicationID == "" {
		expectedResourceID = strings.TrimSpace(c.RunCreation.RunID)
	}
	if strings.TrimSpace(c.Completion.ResourceID) != expectedResourceID {
		return fmt.Errorf("API event publication completion resource does not match the method result")
	}
	if len(c.Completion.Response) == 0 {
		return fmt.Errorf("API event publication completion response is required")
	}
	if strings.TrimSpace(c.Idempotency.IdempotencyKey) != "" &&
		(c.Idempotency.Actor.ValidateMethod(c.Idempotency.Method) != nil || strings.TrimSpace(c.Idempotency.RequestHash) == "") {
		return fmt.Errorf("API event publication actor token and request hash are required for idempotency")
	}
	creating := c.Publication.Commit.Event.RunDisposition() == events.AdmittedRunCreateAuthorized
	if creating != (c.RunCreation != nil && c.RunCreation.PublicationID == "") {
		return fmt.Errorf("API create-new-run publication and durable run-creation command must be present together")
	}
	if c.RunCreation != nil && c.RunCreation.PublicationID != "" && (c.LiveRun == nil || c.Idempotency.Method != "run.start" || c.RunCreation.RunID != c.LiveRun.RunID) {
		return fmt.Errorf("rows publication requires exact existing-run run.start authority")
	}
	if c.RunCreation != nil && c.RunCreation.PublicationID != "" && (c.RunCreation.Actor != c.Idempotency.Actor.ID || c.RunCreation.EventID != c.Publication.Commit.Event.ID()) {
		return fmt.Errorf("rows publication differs from its exact actor or event")
	}
	return nil
}

type CommittedAPIEventPublication struct {
	Publication CommittedPublication
	Completion  apiidempotency.Completion
	RunCreation *durabledata.RunCreationOperationRecord
	Replay      bool
	// Acknowledged is set only after the selected-store mutation result confirms commit.
	Acknowledged bool
}

func (r CommittedAPIEventPublication) Validate() error {
	if r.RunCreation != nil {
		if err := r.RunCreation.Validate(); err != nil {
			return fmt.Errorf("committed run creation is contradictory: %w", err)
		}
	}
	if r.RunCreation != nil && r.RunCreation.Summary.Outcome != "created" {
		if r.RunCreation.Summary.Outcome != "data_rejected" && r.RunCreation.Summary.Outcome != "head_conflict" {
			return fmt.Errorf("committed run creation has invalid outcome %q", r.RunCreation.Summary.Outcome)
		}
		if strings.TrimSpace(r.Completion.ResourceID) != "" || len(r.Completion.Response) != 0 {
			return fmt.Errorf("failed run creation cannot expose an API success completion")
		}
		return nil
	}
	if strings.TrimSpace(r.Completion.ResourceID) == "" || len(r.Completion.Response) == 0 {
		return fmt.Errorf("committed API event publication completion is incomplete")
	}
	if r.Replay {
		return nil
	}
	return r.Publication.Validate()
}

type FlowInstanceActivationCommand struct {
	Plan runtimepipeline.FlowInstanceActivationPlan
}

func (c FlowInstanceActivationCommand) Validate() error {
	return c.Plan.Validate()
}

type FlowInstanceActivationCommitOwner interface {
	CommitFlowInstanceActivation(context.Context, FlowInstanceActivationCommand) (runtimepipeline.CommittedFlowInstanceActivation, error)
}

// PublicationCommand is the complete durable publication command after event
// admission and route planning. Activation plans are semantic facts derived by
// the runtime; selected-store adapters persist them atomically with the event.
type PublicationCommand struct {
	prospective         runtimepipeline.PreparedWorkflowPublicationState
	Commit              CommitPublishRequest
	RunPrice            runlifecycle.RunPriceDecision `json:"-"`
	Activations         []runtimepipeline.FlowInstanceActivationPlan
	DynamicFlowCreation *runtimepipeline.DynamicFlowRuntimeCreationOccurrenceRequest
	AuthorScope         runtimeauthoractivity.Scope
	HasAuthorScope      bool
	AuthorDescriptor    runtimeauthoractivity.EventDescriptor
	HasAuthorDescriptor bool
	StageFeedback       *runtimepipeline.WorkflowPublicationStageRequest
}

func (c PublicationCommand) Validate() error {
	event := c.Commit.Event.Event()
	if c.Commit.inbound != nil || event.RoutingSource().Kind() == events.RoutingSourceExternalIngress && event.AdmissionClass() != events.EventAdmissionReplay {
		return fmt.Errorf("provider ingress publication requires its exact inbound transaction")
	}
	if !c.prospective.Empty() {
		return fmt.Errorf("prospective receiver publication requires its exact engine mutation transaction")
	}
	if err := events.ValidateGenericPublishEvent(c.Commit.Event.Event()); err != nil {
		return err
	}
	return c.validatePublicationFacts()
}

func (c PublicationCommand) ValidateInbound(admission providertriggers.PublicationAdmission) error {
	prepared := c.Commit.inbound
	if prepared == nil || !prepared.admission.SameOwner(admission) || !c.prospective.Empty() || c.Commit.Event.ID() != prepared.eventID {
		return fmt.Errorf("provider ingress publication requires its original prepared output seal")
	}
	event := c.Commit.Event.Event()
	if event.Type() != prepared.normalized.Type() || event.RunID() != prepared.normalized.RunID() ||
		event.RoutingSource() != prepared.normalized.RoutingSource() || !slices.Equal(event.Payload(), prepared.normalized.Payload()) {
		return fmt.Errorf("provider publication changed its schema-admitted output")
	}
	// Check the original authenticated payload with the current receiver facts;
	// canonical optional-null lowering is bound above, not a new provider output.
	authenticated, err := events.ResolveEnvelope(prepared.authenticated, event.NormalizedEnvelope())
	if err != nil {
		return err
	}
	if err := admission.ValidateCommitOutput(context.Background(), prepared.bundleHash, prepared.provider,
		prepared.ordinal, prepared.count, authenticated, prepared.kind, prepared.authorization); err != nil {
		return err
	}
	if err := events.ValidateGenericPublishEvent(c.Commit.Event.Event()); err != nil {
		return err
	}
	return c.validatePublicationFacts()
}

// ValidateFanOut checks the prepared command's shape, not its write authority.
// Only the named chunk transaction may admit an inherited origin against its
// locked intent and the exact source-run lineage.
func (c PublicationCommand) ValidateFanOut() error {
	if !c.prospective.Empty() {
		return fmt.Errorf("prospective receiver publication requires its exact engine mutation transaction")
	}
	if c.Commit.Event.Event().AdmissionClass() != events.EventAdmissionInheritedFanOut {
		return c.Validate()
	}
	return c.validatePublicationFacts()
}

func (c PublicationCommand) validatePublicationFacts() error {
	if c.StageFeedback != nil {
		if err := c.StageFeedback.ValidateEvent(c.Commit.Event.Event()); err != nil {
			return err
		}
	}
	if err := events.ValidatePersistentEvent(c.Commit.Event.Event()); err != nil {
		return err
	}
	if err := c.Commit.ValidatePreparedEvent(); err != nil {
		return err
	}
	if c.Commit.RouteSettlement.WriteClass() != events.EventWriteNormalPublication {
		return fmt.Errorf("publication command requires normal publication settlement")
	}
	if err := c.validatePublicationAuthor(); err != nil {
		return err
	}
	for index, activation := range c.Activations {
		if err := activation.Validate(); err != nil {
			return fmt.Errorf("publication activation %d: %w", index, err)
		}
	}
	if c.DynamicFlowCreation != nil {
		if err := c.DynamicFlowCreation.Validate(); err != nil {
			return err
		}
		if c.DynamicFlowCreation.Event.ID() != c.Commit.Event.ID() {
			return fmt.Errorf("dynamic flow creation event does not match publication event")
		}
		if len(c.Activations) != 0 {
			return fmt.Errorf("dynamic flow creation publication cannot activate another flow instance")
		}
	}
	return nil
}

func (c PublicationCommand) validatePublicationAuthor() error {
	if c.HasAuthorScope {
		if c.AuthorScope.Kind != runtimeauthoractivity.ScopeBundle || strings.TrimSpace(c.AuthorScope.RuntimeInstanceID) == "" || strings.TrimSpace(c.AuthorScope.BundleHash) == "" {
			return fmt.Errorf("publication author scope requires exact runtime and bundle identity")
		}
	} else if c.AuthorScope.Kind != "" || strings.TrimSpace(c.AuthorScope.RuntimeInstanceID) != "" || strings.TrimSpace(c.AuthorScope.BundleHash) != "" {
		return fmt.Errorf("publication author scope facts require explicit presence")
	}
	if c.HasAuthorDescriptor {
		if !c.HasAuthorScope {
			return fmt.Errorf("publication author descriptor requires exact author scope")
		}
		if strings.TrimSpace(c.AuthorDescriptor.EventType) != strings.TrimSpace(string(c.Commit.Event.Event().Type())) {
			return fmt.Errorf("publication author descriptor does not match event type")
		}
		if strings.TrimSpace(string(c.AuthorDescriptor.Disposition)) == "" {
			return fmt.Errorf("publication author descriptor requires disposition")
		}
	}
	return nil
}

// CommittedPublication is exact post-commit evidence. Delivery handoffs are
// transferred to the process-local generation owner only after this value is
// returned.
type CommittedPublication struct {
	AppendOutcome    EventAppendOutcome
	DeliveryHandoffs []runtimedelivery.DurableHandoffProof
	Activations      []CommittedFlowInstanceActivation
	AcceptedStage    *runtimepipelineobligation.CommittedStageReceipt
	// Acknowledged is false for transaction-local publication evidence.
	Acknowledged bool
	// RolledBackConstruction is present only on an unacknowledged result whose
	// transaction ended in one isolated constructor conflict before COMMIT.
	RolledBackConstruction *runtimeflowidentity.RunScopedFlowInstance
}

func (r CommittedPublication) ChannelCardsChanged() bool {
	return runtimepipeline.ChannelCardsChanged(r.Activations)
}

func (r CommittedPublication) WithCommitAcknowledgment() CommittedPublication {
	r.Acknowledged = true
	if r.AcceptedStage != nil {
		stage := *r.AcceptedStage
		r.AcceptedStage = &stage
	}
	activations := make([]CommittedFlowInstanceActivation, len(r.Activations))
	for index, activation := range r.Activations {
		activations[index] = activation.WithCommitAcknowledgment()
	}
	r.Activations = activations
	return r
}

func (r CommittedPublication) Validate() error {
	if r.AcceptedStage != nil {
		if err := r.AcceptedStage.Validate(); err != nil {
			return fmt.Errorf("committed publication stage: %w", err)
		}
	}
	if err := validateEventAppendOutcome(r.AppendOutcome); err != nil {
		return err
	}
	for index, handoff := range r.DeliveryHandoffs {
		if err := handoff.Validate(); err != nil {
			return fmt.Errorf("committed delivery handoff %d: %w", index, err)
		}
	}
	for index, activation := range r.Activations {
		if err := activation.Validate(); err != nil {
			return fmt.Errorf("committed flow activation %d: %w", index, err)
		}
	}
	return nil
}

type CommittedFlowInstanceActivation = runtimepipeline.CommittedFlowInstanceActivation

// PreparedPublishEventReader exposes canonical persisted event facts without
// exposing a query handle. It exists so duplicate planning can reuse stamped
// route identity instead of consulting changed topology.
type PreparedPublishEventReader interface {
	LoadPreparedPublishEvent(context.Context, string) (PreparedPublishEvent, bool, error)
}

// PreparedPublishEventIdentityVerifier delegates exact duplicate identity to
// the selected store's event-record owner rather than reinterpreting it in routing.
type PreparedPublishEventIdentityVerifier interface {
	VerifyPreparedPublishEventIdentity(events.AdmittedEvent, PreparedPublishEvent) error
}

type PreparedPublishEvent struct {
	Event          events.AdmittedEvent
	Settlement     events.RouteSettlement
	DeliveryRoutes []events.DeliveryRoute
}

func (p PreparedPublishEvent) Validate() error {
	if strings.TrimSpace(p.Event.ID()) == "" {
		return errors.New("prepared publication event identity is required")
	}
	if err := events.ValidateDeliveryRoutes(p.DeliveryRoutes); err != nil {
		return fmt.Errorf("prepared publication delivery routes: %w", err)
	}
	for _, route := range p.DeliveryRoutes {
		for _, receipt := range route.Context.Joins {
			if entry := receipt.Ref.StageEntry(); !entry.Empty() && entry.RunID != p.Event.Event().RunID() {
				return fmt.Errorf("prepared publication join admission belongs to another run")
			}
		}
	}
	if err := events.ValidateReceiverMaterializations(p.Event.Event(), p.DeliveryRoutes); err != nil {
		return fmt.Errorf("prepared publication receiver dependencies: %w", err)
	}
	if err := p.Settlement.Validate(p.DeliveryRoutes); err != nil {
		return fmt.Errorf("prepared publication route settlement: %w", err)
	}
	if err := preparedEventTargetProjectionForRoutes(p.DeliveryRoutes).Validate(p.Event.Event()); err != nil {
		return fmt.Errorf("prepared publication event target projection: %w", err)
	}
	return nil
}

type preparedEventTargetProjectionKind uint8

const (
	preparedEventTargetProjectionNone preparedEventTargetProjectionKind = iota
	preparedEventTargetProjectionSingular
	preparedEventTargetProjectionSet
)

type preparedEventTargetProjection struct {
	kind    preparedEventTargetProjectionKind
	target  events.RouteIdentity
	targets []events.RouteIdentity
}

func preparedEventTargetProjectionForRoutes(routes []events.DeliveryRoute) preparedEventTargetProjection {
	targets := make([]events.RouteIdentity, 0, len(routes))
	hasTargetlessRoute := false
	for _, route := range events.NormalizeDeliveryRoutes(routes) {
		target := route.Target.Route()
		if target.Empty() {
			hasTargetlessRoute = true
			continue
		}
		targets = append(targets, target)
	}
	targets = canonicalPreparedEventTargetSet(targets)
	switch {
	case len(targets) == 0:
		return preparedEventTargetProjection{kind: preparedEventTargetProjectionNone}
	case len(targets) == 1 && !hasTargetlessRoute:
		return preparedEventTargetProjection{kind: preparedEventTargetProjectionSingular, target: targets[0]}
	default:
		return preparedEventTargetProjection{kind: preparedEventTargetProjectionSet, targets: targets}
	}
}

func canonicalPreparedEventTargetSet(targets []events.RouteIdentity) []events.RouteIdentity {
	targets = uniqueRouteIdentities(targets)
	slices.SortFunc(targets, func(left, right events.RouteIdentity) int {
		left = left.Normalized()
		right = right.Normalized()
		if order := strings.Compare(left.FlowInstance, right.FlowInstance); order != 0 {
			return order
		}
		if order := strings.Compare(left.FlowID, right.FlowID); order != 0 {
			return order
		}
		return strings.Compare(left.EntityID, right.EntityID)
	})
	return targets
}

func (p preparedEventTargetProjection) Validate(event events.Event) error {
	envelope := event.NormalizedEnvelope()
	switch p.kind {
	case preparedEventTargetProjectionNone:
		if !envelope.Target.Empty() || len(envelope.TargetSet) != 0 {
			return fmt.Errorf("targetless durable routes require absent target and target_set")
		}
	case preparedEventTargetProjectionSingular:
		if !events.SameRouteIdentity(envelope.Target, p.target) || len(envelope.TargetSet) != 0 {
			return fmt.Errorf("one targeted durable route requires singular target %#v", p.target)
		}
	case preparedEventTargetProjectionSet:
		if !envelope.Target.Empty() || !sameRouteIdentities(envelope.TargetSet, p.targets) {
			return fmt.Errorf("mixed or multiple targeted durable routes require exact target_set %#v", p.targets)
		}
	default:
		return fmt.Errorf("target projection kind %d is invalid", p.kind)
	}
	return nil
}

func (p preparedEventTargetProjection) Envelope(base events.EventEnvelope) events.EventEnvelope {
	switch p.kind {
	case preparedEventTargetProjectionSingular:
		return events.EnvelopeForTargetRoute(base, p.target)
	case preparedEventTargetProjectionSet:
		return events.EnvelopeForTargetSet(base, p.targets)
	default:
		base = base.Normalized()
		base.Target = events.RouteIdentity{}
		base.TargetSet = nil
		return base.Normalized()
	}
}

// ResolvePreparedPublishEventTargetProjection applies the one-way event
// projection owned by exact durable routes. Durable producers outside EventBus
// use it before admitting their event record; consumers still call Validate.
func ResolvePreparedPublishEventTargetProjection(
	event events.Event,
	routes []events.DeliveryRoute,
) (events.Event, bool, error) {
	projection := preparedEventTargetProjectionForRoutes(routes)
	resolved, err := events.ResolveEnvelope(event, projection.Envelope(event.NormalizedEnvelope()))
	if err != nil {
		return event, false, fmt.Errorf("resolve prepared publication event target projection: %w", err)
	}
	return resolved, !sameEventTargetProjection(event, resolved), nil
}

type EventAppendOutcome uint8

const (
	EventAppendOutcomeUnknown EventAppendOutcome = iota
	EventAppendInserted
	EventAppendExactDuplicate
)

// CommitPublishRequest is the closed journal operation for event classes whose
// mandatory initial side effects are the delivery manifest, replay scope, and
// optional failure evidence declared here.
type CommitPublishRequest struct {
	recordedReplay      operatorread.ReplaySelection
	ConnectPlans        []runtimepinrouting.ConnectRoutePlan
	inbound             *preparedInboundPublication
	Event               events.AdmittedEvent
	RouteSettlement     events.RouteSettlement
	DeliveryRoutes      []events.DeliveryRoute
	DeliveryAuthority   runtimedelivery.ExecutionAuthority
	ReplayScope         runtimepipelineobligation.CommittedScope
	PipelineClaim       runtimepipelineobligation.Claim
	Disposition         *runtimepipelineobligation.Disposition
	DeadLetter          *runtimedeadletters.Record
	ReplyCreations      []runtimereplycontext.Record
	ReplyContinuations  []runtimepinrouting.ReplyRequestContinuation
	ReplyReturns        []runtimepinrouting.ReplyReturnContinuation
	ReplyClaims         []runtimereplycontext.ClaimCommand
	CompletionAwait     *runtimeeffects.CompletionAwaitPublication
	JoinAdmissionFences []runtimepipeline.WorkflowJoinAdmissionFence
}

// The canonical prepared commit retains its exact provider seal. Exported
// command projections cannot erase this responsibility: ingress source facts
// require this capability for fresh input. Replay retains recorded provenance
// under its distinct causal admission rather than repeating input admission.
type preparedInboundPublication struct {
	admission     providertriggers.PublicationAdmission
	authenticated events.Event
	normalized    events.Event
	eventID       string
	bundleHash    string
	provider      string
	ordinal       int
	count         int
	kind          provideroutput.Kind
	authorization provideroutput.Authorization
}

func (r CommitPublishRequest) ReplayOriginals() []runtimedelivery.Snapshot {
	return r.recordedReplay.Originals()
}

func (r CommitPublishRequest) ValidatePreparedEvent() error {
	// The platform audit uses replay lineage but never replaces a delivery.
	event := r.Event.Event()
	audit := isReplayAuditEvent(event)
	if r.Event.Class() == events.EventAdmissionReplay && (!audit || !r.recordedReplay.Empty()) {
		// The initial replay envelope was validated before route resolution.
		// The resolved publication must still name that exact parent and routes.
		if r.recordedReplay.Empty() || r.Event.Event().ParentEventID() != r.recordedReplay.OriginalEventID() {
			return fmt.Errorf("replay publication changed its original event")
		}
		if len(r.DeliveryRoutes) != len(r.recordedReplay.Routes()) {
			return fmt.Errorf("replay publication changed its selected routes")
		}
		if err := r.recordedReplay.ValidateRoutes(r.DeliveryRoutes); err != nil {
			return err
		}
	} else if !r.recordedReplay.Empty() {
		return fmt.Errorf("original delivery selection requires a replay publication")
	}
	if err := r.validateCompletionAwait(); err != nil {
		return err
	}
	if err := r.validateReplyReturns(); err != nil {
		return err
	}
	if err := r.validateReplyContinuations(); err != nil {
		return err
	}
	for _, fence := range r.JoinAdmissionFences {
		if err := fence.Validate(); err != nil {
			return err
		}
		if fence.Owner.RunID != r.Event.Event().RunID() {
			return fmt.Errorf("join admission fence contradicts publication run")
		}
	}
	return (PreparedPublishEvent{
		Event:          r.Event,
		Settlement:     r.RouteSettlement,
		DeliveryRoutes: r.DeliveryRoutes,
	}).Validate()
}

func isReplayAuditEvent(event events.Event) bool {
	return event.AdmissionClass() == events.EventAdmissionReplay && event.Type() == "event.replayed" && event.ProducerType() == events.EventProducerPlatform
}

func (r CommitPublishRequest) validateCompletionAwait() error {
	if err := r.validateFreshCompletionAwait(); err != nil {
		return err
	}
	for _, claim := range r.ReplyClaims {
		if claim.Expected.Await == nil {
			continue
		}
		if err := r.validateAwaitReplyDeliveries(claim.Expected); err != nil {
			return err
		}
	}
	return nil
}

func (r CommitPublishRequest) validateFreshCompletionAwait() error {
	if r.CompletionAwait == nil {
		return nil
	}
	if len(r.ReplyCreations) != 1 || len(r.ReplyClaims) != 0 || len(r.ReplyContinuations) != 0 || len(r.ReplyReturns) != 0 ||
		r.ReplyCreations[0].Await != nil || r.ReplyCreations[0].RequestEventID != r.Event.ID() || r.ReplyCreations[0].RunID != r.Event.Event().RunID() {
		return fmt.Errorf("completion await requires one exact fresh request obligation")
	}
	attempt, record := r.CompletionAwait.Attempt, r.ReplyCreations[0]
	if r.Event.Event().ProducerType() != events.EventProducerAgent || r.Event.Event().SourceAgent() != attempt.Authority.Target.AgentID ||
		r.Event.Event().SourceRoute() != record.Origin {
		return fmt.Errorf("completion await publication differs from its concrete actor and source route")
	}
	return nil
}

func (r CommitPublishRequest) validateAwaitReplyDeliveries(record runtimereplycontext.Record) error {
	pairedPlan := false
	compiledDeliveries := make([]bool, len(r.DeliveryRoutes))
	for _, plan := range r.ConnectPlans {
		paired := runtimepinrouting.ReplyReturnContinuation{Record: record, Plan: plan}
		pairedPlan = pairedPlan || (plan.ReplyRole() == runtimepinrouting.ConnectReplyRoleResponse && plan.MatchesReplyRecord(record))
		for i, route := range r.DeliveryRoutes {
			if paired.MatchesResponseRecipient(route) {
				return fmt.Errorf("await reply records readiness without a paired requester delivery")
			}
			compiled, err := plan.ClaimForRetainedDelivery(route)
			compiledDeliveries[i] = compiledDeliveries[i] || (err == nil && compiled.Equal(route.ConnectClaim))
		}
	}
	if !pairedPlan && len(r.DeliveryRoutes) != 0 {
		return fmt.Errorf("await reply cannot admit deliveries without its exact paired response plan")
	}
	for _, compiled := range compiledDeliveries {
		if !compiled {
			return fmt.Errorf("await reply delivery lacks its exact compiled connection membership")
		}
	}
	return nil
}

func (r CommitPublishRequest) validateReplyReturns() error {
	if len(r.ReplyReturns) == 0 {
		return nil
	}
	if r.Event.Class() != events.EventAdmissionSelectedForkReplay || len(r.ReplyCreations) != 0 || len(r.ReplyClaims) != 0 || len(r.ReplyContinuations) != 0 || len(r.ReplyReturns) != 1 {
		return fmt.Errorf("retained return requires one selected terminal obligation without a new claim")
	}
	continuation := r.ReplyReturns[0]
	if err := continuation.Validate(); err != nil {
		return err
	}
	if continuation.Record.RunID != r.Event.Event().RunID() {
		return fmt.Errorf("retained return has foreign context ownership")
	}
	for _, route := range r.DeliveryRoutes {
		if continuation.MatchesResponseRecipient(route) {
			claim, err := continuation.ClaimForDelivery(route)
			if err != nil || !claim.Equal(route.ConnectClaim) {
				return fmt.Errorf("retained return changed its compiled recipient claim: %v", err)
			}
			return nil
		}
	}
	return fmt.Errorf("retained return lacks its context-owned recipient")
}

func (r CommitPublishRequest) validateReplyContinuations() error {
	if len(r.ReplyContinuations) == 0 {
		return nil
	}
	if r.Event.Class() != events.EventAdmissionSelectedForkReplay || len(r.ReplyCreations) != 0 {
		return fmt.Errorf("reply continuation requires selected publication without fresh reply creation")
	}
	seen := make(map[string]bool, len(r.ReplyContinuations))
	for _, continuation := range r.ReplyContinuations {
		if err := continuation.Validate(); err != nil {
			return err
		}
		record := continuation.Record
		if record.RunID != r.Event.Event().RunID() || record.State != runtimereplycontext.StateOpen || seen[record.ID] {
			return fmt.Errorf("reply continuation requires distinct open child obligations")
		}
		seen[record.ID] = true
		matched := false
		for _, route := range r.DeliveryRoutes {
			matched = matched || route.Context.ReplyContextID() == record.ID
		}
		if !matched {
			return fmt.Errorf("reply continuation lacks its executable recipient")
		}
	}
	return nil
}

type CommitSelectedForkEventRequest struct {
	Commit              CommitPublishRequest
	Lineage             runfork.RunForkSelectedContractExecutionLineage
	AuthorScope         runtimeauthoractivity.Scope
	HasAuthorScope      bool
	AuthorDescriptor    runtimeauthoractivity.EventDescriptor
	HasAuthorDescriptor bool
}

type CommittedSelectedForkEvent struct {
	AppendOutcome    EventAppendOutcome
	DeliveryHandoffs []runtimedelivery.DurableHandoffProof
}

func (r CommittedSelectedForkEvent) Validate() error {
	if err := validateEventAppendOutcome(r.AppendOutcome); err != nil {
		return err
	}
	for index, handoff := range r.DeliveryHandoffs {
		if err := handoff.Validate(); err != nil {
			return fmt.Errorf("committed selected-fork delivery handoff %d: %w", index, err)
		}
	}
	return nil
}

type ActiveAgentDescriptor struct {
	Identity agentidentity.Identity
	EntityID string
}

func (d ActiveAgentDescriptor) Normalized() ActiveAgentDescriptor {
	return ActiveAgentDescriptor{
		Identity: d.Identity.Normalize(),
		EntityID: strings.TrimSpace(d.EntityID),
	}
}

// ActiveAgentDescriptorLister is an optional capability for runtime delivery
// planning. PostgresStore implements this; InMemoryEventStore does not.
type ActiveAgentDescriptorLister interface {
	ListActiveAgentDescriptors(ctx context.Context, runID string) ([]ActiveAgentDescriptor, error)
}

type RunLifecycleSnapshot struct {
	RunID       string
	Status      string
	EventCount  int
	EntityCount int
	Failure     *runtimefailures.Envelope
	StartedAt   time.Time
	EndedAt     *time.Time
}

type RunLifecycleReadPersistence interface {
	LoadRunLifecycleSnapshot(ctx context.Context, runID string) (RunLifecycleSnapshot, error)
}

type InMemoryEventStore struct{}

func (InMemoryEventStore) CommitPublication(_ context.Context, command PublicationCommand) (CommittedPublication, error) {
	if err := command.Validate(); err != nil {
		return CommittedPublication{}, err
	}
	if command.DynamicFlowCreation != nil {
		return CommittedPublication{}, errors.New("dynamic flow creation requires a durable selected store")
	}
	if len(command.Activations) != 0 {
		return CommittedPublication{}, errors.New("flow instance activation requires a durable selected store")
	}
	result := CommittedPublication{
		AppendOutcome: EventAppendInserted,
	}
	result = result.WithCommitAcknowledgment()
	return result, result.Validate()
}

func (InMemoryEventStore) ListEventDeliveryRecipients(context.Context, string) ([]string, error) {
	return nil, ErrAuthoritativeRecipientManifestUnavailable
}
