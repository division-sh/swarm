package semanticview

import (
	"fmt"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	runtimeidentity "github.com/division-sh/swarm/internal/runtime/core/identity"
)

type AuthoredSubscriptionConsumerKind string

const (
	AuthoredSubscriptionConsumerNode  AuthoredSubscriptionConsumerKind = "node"
	AuthoredSubscriptionConsumerAgent AuthoredSubscriptionConsumerKind = "agent"
	AuthoredSubscriptionConsumerTimer AuthoredSubscriptionConsumerKind = "timer"
)

type AuthoredSubscriptionAdmissionClass string

const (
	AuthoredSubscriptionLocalExact          AuthoredSubscriptionAdmissionClass = "local_exact"
	AuthoredSubscriptionSameScopeAgentExact AuthoredSubscriptionAdmissionClass = "same_scope_agent_exact"
	AuthoredSubscriptionLocalPattern        AuthoredSubscriptionAdmissionClass = "local_pattern"
)

type AuthoredSubscriptionFailure string

const (
	AuthoredSubscriptionFailureQualifiedExact        AuthoredSubscriptionFailure = "qualified_exact_forbidden"
	AuthoredSubscriptionFailureReceiverEventMissing  AuthoredSubscriptionFailure = "receiver_event_undeclared"
	AuthoredSubscriptionFailurePatternUnauthorized   AuthoredSubscriptionFailure = "pattern_unauthorized"
	AuthoredSubscriptionFailureTimerPatternForbidden AuthoredSubscriptionFailure = "timer_pattern_forbidden"
	AuthoredSubscriptionFailureSemanticScopeInvalid  AuthoredSubscriptionFailure = "semantic_scope_invalid"
)

// AuthoredSubscriptionRequest carries the complete scope needed to classify
// one authored subscription before it may become validation or route authority.
type AuthoredSubscriptionRequest struct {
	ConsumerKind AuthoredSubscriptionConsumerKind
	ConsumerID   string
	FlowID       string
	FlowPath     string
	LocalEvents  map[string]struct{}
	InputEvents  []string
	Authored     string
}

// AuthoredSubscriptionAdmission is the closed result consumed by validation,
// typed relation, route materialization, and handler execution. Route patterns
// remain private so raw authored strings cannot bypass classification.
type AuthoredSubscriptionAdmission struct {
	consumerKind    AuthoredSubscriptionConsumerKind
	consumerID      string
	authored        string
	localEvent      string
	persistedValue  string
	routePatterns   []string
	localizedEvents []string
	class           AuthoredSubscriptionAdmissionClass
	failure         AuthoredSubscriptionFailure
	message         string
}

func (a AuthoredSubscriptionAdmission) Admitted() bool {
	return a.failure == "" && a.class != ""
}

func (a AuthoredSubscriptionAdmission) Authored() string {
	return a.authored
}

func (a AuthoredSubscriptionAdmission) LocalEvent() string {
	return a.localEvent
}

func (a AuthoredSubscriptionAdmission) PersistedValue() string {
	return a.persistedValue
}

// PersistedValueAt keeps wildcard grammar local across configuration readback;
// concrete route patterns are execution evidence, not authored subscriptions.
func (a AuthoredSubscriptionAdmission) PersistedValueAt(flowPath string) string {
	if !a.Admitted() {
		return ""
	}
	if a.Pattern() || a.consumerKind != AuthoredSubscriptionConsumerAgent {
		return a.persistedValue
	}
	return a.RoutePatternsAt(flowPath)[0]
}

func (a AuthoredSubscriptionAdmission) RoutePatterns() []string {
	return append([]string(nil), a.routePatterns...)
}

// RoutePatternsAt projects an admitted declaration onto an already selected
// execution path. This is receiver subscription materialization, not publication
// renaming or admission of an otherwise unknown execution path.
func (a AuthoredSubscriptionAdmission) RoutePatternsAt(flowPath string) []string {
	if !a.Admitted() {
		return nil
	}
	local := a.localEvent
	if a.Pattern() {
		local = a.authored
	}
	if local == "" {
		return nil
	}
	if path := runtimeidentity.NormalizeEventName(flowPath); path != "" && path != "." {
		return []string{path + "/" + local}
	}
	return []string{local}
}

// LocalEventAt projects an actual match through the same admitted execution
// pattern. A concrete instance is never inferred from the publication name.
func (a AuthoredSubscriptionAdmission) LocalEventAt(flowPath, eventType string) (string, bool) {
	if !runtimeidentity.IsCanonicalEventName(eventType) {
		return "", false
	}
	for _, pattern := range a.RoutePatternsAt(flowPath) {
		if !runtimeidentity.MatchEventPattern(pattern, eventType) {
			continue
		}
		local := eventType
		if path := runtimeidentity.NormalizeEventName(flowPath); path != "" && path != "." {
			var matched bool
			local, matched = strings.CutPrefix(eventType, path+"/")
			if !matched {
				return "", false
			}
		}
		if local == "" || strings.Contains(local, "/") {
			return "", false
		}
		return local, true
	}
	return "", false
}

func (a AuthoredSubscriptionAdmission) Class() AuthoredSubscriptionAdmissionClass {
	return a.class
}

func (a AuthoredSubscriptionAdmission) Failure() AuthoredSubscriptionFailure {
	return a.failure
}

func (a AuthoredSubscriptionAdmission) Message() string {
	return a.message
}

func (a AuthoredSubscriptionAdmission) Pattern() bool {
	return a.class == AuthoredSubscriptionLocalPattern
}

func (a AuthoredSubscriptionAdmission) Matches(eventType string) bool {
	if !a.Admitted() {
		return false
	}
	eventType = runtimeidentity.NormalizeEventName(eventType)
	if eventType == "" {
		return false
	}
	for _, localized := range a.localizedEvents {
		if runtimeidentity.NormalizeEventName(localized) == eventType {
			return true
		}
	}
	candidates := a.routePatterns
	if !a.Pattern() {
		candidates = append([]string{a.authored, a.localEvent}, candidates...)
	}
	for _, candidate := range candidates {
		candidate = runtimeidentity.NormalizeEventName(candidate)
		if candidate == "" {
			continue
		}
		if a.Pattern() {
			if runtimeidentity.MatchEventPattern(candidate, eventType) {
				return true
			}
			continue
		}
		if candidate == eventType {
			return true
		}
	}
	return false
}

func (a AuthoredSubscriptionAdmission) MatchesReceiverInput(eventType, flowPath string, inputEvents []string) bool {
	if !a.Admitted() {
		return false
	}
	localized := runtimeidentity.LocalizeEventForFlow(flowPath, inputEvents, eventType)
	if localized == "" {
		return false
	}
	declaredInput := false
	for _, input := range inputEvents {
		if runtimeidentity.NormalizeEventName(input) == localized {
			declaredInput = true
			break
		}
	}
	if !declaredInput {
		return false
	}
	if a.Pattern() {
		return runtimeidentity.MatchEventPattern(a.authored, localized)
	}
	return localized == a.localEvent
}

func ClassifyAuthoredSubscription(source Source, req AuthoredSubscriptionRequest) AuthoredSubscriptionAdmission {
	req.ConsumerID = strings.TrimSpace(req.ConsumerID)
	req.FlowPath = runtimeidentity.NormalizeEventName(req.FlowPath)
	req.Authored = runtimeidentity.NormalizeEventName(req.Authored)
	result := AuthoredSubscriptionAdmission{
		consumerKind: req.ConsumerKind,
		consumerID:   req.ConsumerID,
		authored:     req.Authored,
	}
	if req.Authored == "" {
		return result
	}
	if _, found := FlowScopeByID(source, req.FlowID); source != nil && !found {
		return failedAuthoredSubscription(result, AuthoredSubscriptionFailureSemanticScopeInvalid,
			fmt.Sprintf("%s %q flow selector %q must identify an exact admitted flow; use . for the selected root without whitespace", req.ConsumerKind, req.ConsumerID, req.FlowID))
	}
	fillAuthoredSubscriptionScope(source, &req)

	if strings.Contains(req.Authored, "*") {
		if req.ConsumerKind == AuthoredSubscriptionConsumerTimer {
			return failedAuthoredSubscription(result, AuthoredSubscriptionFailureTimerPatternForbidden,
				fmt.Sprintf("timer %q event reference %q must be an exact local event name", req.ConsumerID, req.Authored))
		}
		if strings.Contains(req.Authored, "/") {
			return failedAuthoredSubscription(result, AuthoredSubscriptionFailurePatternUnauthorized,
				fmt.Sprintf("%s %q wildcard subscription %q must use a flow-local event pattern; declare output/input pins and connect in the nearest common ancestor schema.yaml for cross-flow delivery", req.ConsumerKind, req.ConsumerID, req.Authored))
		}
		pattern := ""
		if req.ConsumerKind == AuthoredSubscriptionConsumerAgent {
			resolved, err := admitNonImportAgentPattern(req.FlowPath, req.Authored)
			if err != nil {
				return failedAuthoredSubscription(result, AuthoredSubscriptionFailurePatternUnauthorized,
					fmt.Sprintf("agent %q subscription %q: %v", req.ConsumerID, req.Authored, err))
			}
			pattern = resolved
		} else {
			pattern = admitNonImportNodePattern(req)
		}
		if pattern == "" {
			return failedAuthoredSubscription(result, AuthoredSubscriptionFailurePatternUnauthorized,
				fmt.Sprintf("%s %q subscription %q cannot be resolved in its declaring scope", req.ConsumerKind, req.ConsumerID, req.Authored))
		}
		result.class = AuthoredSubscriptionLocalPattern
		result.persistedValue = req.Authored
		result.routePatterns = []string{pattern}
		return result
	}

	if req.ConsumerKind == AuthoredSubscriptionConsumerAgent {
		resolved, err := admitSameScopeAgentExact(req.FlowPath, req.Authored)
		if err != nil {
			return failedAuthoredSubscription(result, AuthoredSubscriptionFailureQualifiedExact,
				fmt.Sprintf("agent %q subscription %q: %v", req.ConsumerID, req.Authored, err))
		}
		result.class = AuthoredSubscriptionLocalExact
		if strings.Contains(req.Authored, "/") {
			result.class = AuthoredSubscriptionSameScopeAgentExact
		}
		result.localEvent = req.Authored
		if req.FlowPath != "" && strings.HasPrefix(resolved, req.FlowPath+"/") {
			result.localEvent = strings.TrimPrefix(resolved, req.FlowPath+"/")
		}
		if !receiverDeclaresSubscriptionEvent(source, req, result.localEvent) {
			return failedAuthoredSubscription(result, AuthoredSubscriptionFailureReceiverEventMissing,
				missingReceiverEventMessage(req, result.localEvent))
		}
		result.persistedValue = resolved
		result.routePatterns = []string{resolved}
		return result
	}

	if strings.Contains(req.Authored, "/") {
		return failedAuthoredSubscription(result, AuthoredSubscriptionFailureQualifiedExact,
			fmt.Sprintf("%s %q exact subscription %q must use a local event name", req.ConsumerKind, req.ConsumerID, req.Authored))
	}
	resolved := req.Authored
	if req.FlowPath != "" {
		resolved = req.FlowPath + "/" + req.Authored
	}
	result.class = AuthoredSubscriptionLocalExact
	result.localEvent = req.Authored
	if !receiverDeclaresSubscriptionEvent(source, req, result.localEvent) {
		return failedAuthoredSubscription(result, AuthoredSubscriptionFailureReceiverEventMissing,
			missingReceiverEventMessage(req, result.localEvent))
	}
	result.persistedValue = req.Authored
	result.routePatterns = []string{resolved}
	return result
}

func receiverDeclaresSubscriptionEvent(source Source, req AuthoredSubscriptionRequest, localEvent string) bool {
	localEvent = runtimeidentity.NormalizeEventName(localEvent)
	if localEvent == "" {
		return false
	}
	if runtimecontracts.IsIntrinsicWorkflowRuntimeEvent(localEvent) {
		return true
	}
	if source != nil {
		if _, found, err := source.ResolveEffectiveCompiledFlowEventSchema(req.FlowID, localEvent); err == nil && found {
			return true
		}
		return runtimecontracts.PlatformEventCatalogContains(source.PlatformSpec(), localEvent)
	}
	// Source-free grammar classification accepts the caller's declaration set.
	// An admitted runtime source above never takes authority from these maps.
	for eventType := range req.LocalEvents {
		if runtimeidentity.NormalizeEventName(eventType) == localEvent {
			return true
		}
	}
	for _, eventType := range req.InputEvents {
		if runtimeidentity.NormalizeEventName(eventType) == localEvent {
			return true
		}
	}
	return false
}

func missingReceiverEventMessage(req AuthoredSubscriptionRequest, localEvent string) string {
	return fmt.Sprintf("%s %q exact subscription %q does not resolve to receiver-local event %q; declare that event in this flow, or declare an input pin and connect it in the nearest common ancestor schema.yaml",
		req.ConsumerKind, req.ConsumerID, req.Authored, localEvent)
}

func admitNonImportNodePattern(req AuthoredSubscriptionRequest) string {
	if req.FlowPath != "" {
		return req.FlowPath + "/" + req.Authored
	}
	return req.Authored
}

func ClassifyExecutableNodeSubscription(source Source, node runtimeidentity.ExecutableNode, authored string) AuthoredSubscriptionAdmission {
	if source == nil || !node.Valid() {
		return AuthoredSubscriptionAdmission{}
	}
	flowPath := ""
	semanticScope, scopeErr := ResolveExecutableNodeSemanticScope(source, node)
	if scopeErr != nil {
		return failedAuthoredSubscription(AuthoredSubscriptionAdmission{}, AuthoredSubscriptionFailureSemanticScopeInvalid,
			fmt.Sprintf("node %q semantic scope is invalid: %v", node.Key(), scopeErr))
	}
	if _, ok := semanticScope.OwningFlow(); ok {
		flowPath = sourceFlowPath(source, node.FlowPath())
	}
	return ClassifyAuthoredSubscription(source, AuthoredSubscriptionRequest{
		ConsumerKind: AuthoredSubscriptionConsumerNode,
		ConsumerID:   node.Key(),
		FlowID:       node.FlowPath(),
		FlowPath:     flowPath,
		Authored:     authored,
	})
}

func ClassifyTimerSubscription(source Source, timerID, flowID, authored string) AuthoredSubscriptionAdmission {
	return ClassifyAuthoredSubscription(source, AuthoredSubscriptionRequest{
		ConsumerKind: AuthoredSubscriptionConsumerTimer,
		ConsumerID:   strings.TrimSpace(timerID),
		FlowID:       flowID,
		FlowPath:     sourceFlowPath(source, flowID),
		Authored:     authored,
	})
}

type NodeSubscriptionHandlerResolution struct {
	Handler         runtimecontracts.SystemNodeEventHandler
	HandlerEventKey string
	Admission       AuthoredSubscriptionAdmission
	Matched         bool
}

func ResolveExecutableNodeSubscriptionHandler(source Source, node runtimeidentity.ExecutableNode, eventType string) NodeSubscriptionHandlerResolution {
	if source == nil || !node.Valid() {
		return NodeSubscriptionHandlerResolution{}
	}
	handlers := source.ExecutableNodeEventHandlers(node)
	return resolveExecutableNodeSubscriptionHandler(source, node, eventType, handlers)
}

// ResolveExecutableNodeDirectDeliveryHandler uses only the exact target route to resolve a local event name.
func ResolveExecutableNodeDirectDeliveryHandler(source Source, node runtimeidentity.ExecutableNode, eventType string, target events.RouteIdentity) NodeSubscriptionHandlerResolution {
	target = target.Normalized()
	flow := node.FlowPath()
	if flow == "" {
		flow = RootExecutionFlowID(source)
	}
	if target.FlowID == "" || target.FlowID != flow {
		return NodeSubscriptionHandlerResolution{}
	}
	eventType = runtimeidentity.NormalizeEventName(eventType)
	if resolved := ResolveExecutableNodeSubscriptionHandler(source, node, eventType); resolved.Matched {
		return resolved
	}
	prefix := runtimeidentity.NormalizeEventName(target.FlowInstance) + "/"
	local, found := strings.CutPrefix(eventType, prefix)
	if prefix == "/" || !found {
		return NodeSubscriptionHandlerResolution{}
	}
	return ResolveExecutableNodeSubscriptionHandler(source, node, local)
}

func resolveExecutableNodeSubscriptionHandler(source Source, node runtimeidentity.ExecutableNode, eventType string, handlers map[string]runtimecontracts.SystemNodeEventHandler) NodeSubscriptionHandlerResolution {
	flowPath := ""
	var inputEvents []string
	if semanticScope, err := ResolveExecutableNodeSemanticScope(source, node); err == nil {
		if _, ok := semanticScope.OwningFlow(); ok {
			flowPath = sourceFlowPath(source, node.FlowPath())
			inputEvents = authoredSubscriptionInputEvents(source, node.FlowPath())
		}
	}
	var untilResolution NodeSubscriptionHandlerResolution
	for _, plan := range WorkflowJoinUntilPlansForNode(source, node) {
		admission := ClassifyExecutableNodeSubscription(source, node, plan.Spec.Until)
		if !admission.Admitted() || (!admission.Matches(eventType) && !admission.MatchesReceiverInput(eventType, flowPath, inputEvents)) {
			continue
		}
		untilResolution = NodeSubscriptionHandlerResolution{
			Handler:         runtimecontracts.SystemNodeEventHandler{JoinUntilPlans: WorkflowJoinUntilPlansForEvent(source, node, plan.UntilEvent)},
			HandlerEventKey: eventType,
			Admission:       admission,
			Matched:         true,
		}
		break
	}
	withUntil := func(handler runtimecontracts.SystemNodeEventHandler) runtimecontracts.SystemNodeEventHandler {
		handler.JoinUntilPlans = untilResolution.Handler.JoinUntilPlans
		return handler
	}
	keys := make([]string, 0, len(handlers))
	for key := range handlers {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	type handlerCandidate struct {
		key       string
		admission AuthoredSubscriptionAdmission
	}
	exact := make([]handlerCandidate, 0, len(keys))
	patterns := make([]handlerCandidate, 0, len(keys))
	for _, key := range keys {
		admission := ClassifyExecutableNodeSubscription(source, node, key)
		if !admission.Admitted() {
			continue
		}
		candidate := handlerCandidate{key: key, admission: admission}
		if admission.Pattern() {
			patterns = append(patterns, candidate)
		} else {
			exact = append(exact, candidate)
		}
	}
	for _, candidate := range append(exact, patterns...) {
		admission := candidate.admission
		if admission.Pattern() && candidate.key == eventType {
			return NodeSubscriptionHandlerResolution{
				Handler: withUntil(handlers[candidate.key]), HandlerEventKey: strings.TrimSpace(candidate.key),
				Admission: admission, Matched: true,
			}
		}
		_, localMatch := admission.LocalEventAt("", eventType)
		if !localMatch &&
			!admission.Matches(eventType) && !admission.MatchesReceiverInput(eventType, flowPath, inputEvents) {
			continue
		}
		return NodeSubscriptionHandlerResolution{
			Handler: withUntil(handlers[candidate.key]), HandlerEventKey: strings.TrimSpace(candidate.key),
			Admission: admission, Matched: true,
		}
	}
	return untilResolution
}

func failedAuthoredSubscription(result AuthoredSubscriptionAdmission, failure AuthoredSubscriptionFailure, message string) AuthoredSubscriptionAdmission {
	result.failure = failure
	result.message = strings.TrimSpace(message)
	return result
}

func fillAuthoredSubscriptionScope(source Source, req *AuthoredSubscriptionRequest) {
	if req == nil || source == nil {
		return
	}
	if req.FlowPath == "" && strings.TrimSpace(req.FlowID) != "." {
		req.FlowPath = runtimeidentity.NormalizeEventName(source.FlowPath(req.FlowID))
	}
}

func authoredSubscriptionInputEvents(source Source, flowID string) []string {
	if source == nil {
		return nil
	}
	pins := source.FlowInputEventPins(strings.TrimSpace(flowID))
	inputs := make([]string, 0, len(pins))
	for _, pin := range pins {
		inputs = append(inputs, pin.EventType())
	}
	return inputs
}

func sourceFlowPath(source Source, flowID string) string {
	flowID = strings.TrimSpace(flowID)
	if source == nil || flowID == "." {
		return ""
	}
	return source.FlowPath(flowID)
}
