package runtime

import (
	"context"
	"fmt"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/eventreceiver"
	worklifetime "github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/deadletters"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimeeventpayload "github.com/division-sh/swarm/internal/runtime/eventpayload"
	runtimeeventschema "github.com/division-sh/swarm/internal/runtime/eventschema"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimelifecycleprobe "github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	runtimepipelineobligation "github.com/division-sh/swarm/internal/runtime/pipelineobligation"
	"github.com/division-sh/swarm/internal/runtime/runlifecycle"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	runtimesharedjson "github.com/division-sh/swarm/internal/runtime/sharedjson"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	runtimetools "github.com/division-sh/swarm/internal/runtime/tools"
	"github.com/division-sh/swarm/internal/runtime/workflowexpr"
)

func newRuntimeEventBus(store runtimebus.EventStore, durable runtimebus.DurableDependencies, pipelineObligations runtimepipelineobligation.Store, logger *RuntimeLogger, source semanticview.Source, posture executionposture.Posture, sourceArtifactFact runtimecorrelation.SourceArtifactFact, runtimeInstanceID string, workOwner *worklifetime.RuntimeOccurrence, interceptorProvider func() []runtimebus.EventInterceptor, payloadAdmitter runtimebus.PayloadAdmitter, templateInstancePlanner runtimepipeline.FlowInstanceActivationPlanner, flowActivationFinalizer runtimepipeline.CommittedFlowInstanceActivationFinalizer, providerOutputVerifier runtimebus.ProviderOutputAuthorizationVerifier, testLifecycleProbe runtimelifecycleprobe.Observer, mutationContext func(context.Context) (context.Context, error), sourcePrices *runlifecycle.SourcePriceFact) (*runtimebus.EventBus, error) {
	var hook runtimebus.LoggerHook
	if logger != nil {
		hook = runtimeLoggerHook{logger: logger}
	}
	opts := runtimebus.EventBusOptions{
		ExecutionPosture:        posture,
		Logger:                  hook,
		InterceptorProvider:     interceptorProvider,
		ContractBundle:          source,
		TemplateInstancePlanner: templateInstancePlanner,
		FlowActivationFinalizer: flowActivationFinalizer,
		PayloadAdmitter:         payloadAdmitter,
		SourceArtifactFact:      sourceArtifactFact,
		SourcePrices:            sourcePrices,
		RuntimeInstanceID:       strings.TrimSpace(runtimeInstanceID),
		MutationContext:         mutationContext,
		CarryMutationContext:    startupownership.CarryMutationAuthority,
		WorkOwner:               workOwner,
		ReceiverExecution:       eventreceiver.NormalExecution(),
		TestLifecycleProbe:      testLifecycleProbe,
		ProviderOutputVerifier:  providerOutputVerifier,
		PipelineObligations:     pipelineObligations,
		Durable:                 durable,
	}
	if pipelineObligations == nil {
		return runtimebus.NewEphemeralEventBusWithOptions(store, opts)
	}
	return runtimebus.NewEventBusWithOptions(store, opts)
}

// NewRuntimePayloadAdmitter is the single event payload admission owner. It
// resolves only against the runtime's pinned semantic source and returns the
// normalized bytes together with immutable schema provenance.
func NewRuntimePayloadAdmitter(logger *RuntimeLogger, source semanticview.Source, bundleFact runtimecorrelation.SourceArtifactFact) runtimebus.PayloadAdmitter {
	bundleHash := bundleFact.BundleHash()
	return func(ctx context.Context, event events.Event, producer events.PayloadProducer) (events.PayloadAdmission, error) {
		eventType := strings.TrimSpace(string(event.Type()))
		if eventType == "" {
			return events.PayloadAdmission{}, fmt.Errorf("event type is required for payload admission")
		}
		if err := producer.ValidateForEvent(event); err != nil {
			return events.PayloadAdmission{}, err
		}
		flowID := producer.FlowID()
		payload := event.Payload()
		if len(payload) == 0 {
			if event.AdmissionClass() == events.EventAdmissionSelectedForkReplay {
				return events.PayloadAdmission{}, fmt.Errorf("selected-fork replay payload bytes are required")
			}
			payload = []byte("{}")
		}
		// Strict admission examines the original bytes, before any transport decoder
		// can discard duplicate keys or normalize an invalid numeric spelling.
		var admittedObject map[string]any
		if err := canonicaljson.DecodeInto(payload, &admittedObject); err != nil {
			if logger != nil {
				handleRuntimeLogPersistenceError("event-bus", "payload_validation_json_invalid", logger.Warn(ctx, "event-bus", "payload_validation_json_invalid", map[string]any{
					"event_type": eventType,
				}, err))
			}
			return events.PayloadAdmission{}, err
		}
		admission, found, err := runtimepipeline.ResolveWorkflowStageTimerPayloadAdmission(source, event, bundleHash)
		if err != nil || found {
			return admission, err
		}
		admission, found, err = runtimepipeline.ResolveWorkflowJoinOccurrencePayloadAdmission(source, event, bundleHash)
		if err != nil || found {
			return admission, err
		}
		resolution, err := semanticview.ResolveProducerEventSchema(source, producer, event)
		if err != nil {
			return events.PayloadAdmission{}, err
		}
		var executionObject map[string]any
		if err := canonicaljson.DecodePreservingNumberLexemes(payload, &executionObject); err != nil {
			return events.PayloadAdmission{}, err
		}
		projected, err := workflowexpr.ProjectCELValue(executionObject)
		if err != nil {
			return events.PayloadAdmission{}, err
		}
		decoded, ok := projected.(map[string]any)
		if !ok || admittedObject == nil {
			return events.PayloadAdmission{}, fmt.Errorf("event payload must be a JSON object")
		}

		schema := map[string]any(nil)
		bindingClass := events.PayloadSchemaSchemaLess
		eventKey := eventType
		schemaDigest := canonicaljson.HashBytes([]byte("{}"))
		if resolution.Reference.Digest() != "" {
			switch resolution.Reference.Reference() {
			case events.RuntimeLogSchemaReference:
				if _, err := DecodeCanonicalRuntimeLogPayload(payload); err != nil {
					return events.PayloadAdmission{}, err
				}
			case events.DeadLetterSchemaReference:
				if err := deadletters.ValidatePayload(payload); err != nil {
					return events.PayloadAdmission{}, err
				}
			default:
				return events.PayloadAdmission{}, fmt.Errorf("unsupported platform payload reference")
			}
			bindingClass, schemaDigest = events.PayloadSchemaPlatform, resolution.Reference.Digest()
		}
		if resolution.HasSchema {
			if err := resolution.UnresolvedTypeError(); err != nil {
				return events.PayloadAdmission{}, err
			}
			schema = resolution.Schema.Schema
			if key := strings.TrimSpace(resolution.EventKey); key != "" {
				eventKey = key
			}
			acceptanceBytes, err := canonicaljson.Bytes(runtimeeventschema.CanonicalAcceptanceSchema(schema))
			if err != nil {
				return events.PayloadAdmission{}, fmt.Errorf("canonical event acceptance schema: %w", err)
			}
			schemaDigest = canonicaljson.HashBytes(acceptanceBytes)
			if !resolution.HasClassification {
				return events.PayloadAdmission{}, fmt.Errorf("event %s payload schema has no canonical source classification", eventType)
			}
			if resolution.HasCompiled {
				schemaDigest = resolution.CompiledSchema.AcceptanceSchemaDigest()
			}
			switch resolution.Classification {
			case runtimecontracts.CompiledEventSchemaAuthored:
				bindingClass = events.PayloadSchemaAuthored
			case runtimecontracts.CompiledEventSchemaImported:
				bindingClass = events.PayloadSchemaImported
			case runtimecontracts.CompiledEventSchemaGenerated:
				bindingClass = events.PayloadSchemaGenerated
			case runtimecontracts.CompiledEventSchemaPattern:
				bindingClass = events.PayloadSchemaPattern
			case runtimecontracts.CompiledEventSchemaPlatform:
				bindingClass = events.PayloadSchemaPlatform
			default:
				return events.PayloadAdmission{}, fmt.Errorf("event %s payload schema has unsupported source classification %q", eventType, resolution.Classification)
			}
		}

		preservePayloadBytes := event.AdmissionClass() == events.EventAdmissionSelectedForkReplay
		if schema != nil && !preservePayloadBytes {
			normalized, err := runtimeeventschema.NormalizeOptionalFieldNulls(schema, decoded)
			if err != nil {
				return events.PayloadAdmission{}, err
			}
			decoded = normalized
		}
		if err := runtimetools.ValidatePayloadAgainstSchema(schema, payloadForCanonicalEventValidation(decoded, schema)); err != nil {
			logPayloadValidationRejection(ctx, logger, event, err)
			return events.PayloadAdmission{}, err
		}
		normalizedBytes := payload
		if !preservePayloadBytes {
			var err error
			normalizedBytes, err = canonicaljson.MarshalPreservingNumberKinds(decoded)
			if err != nil {
				return events.PayloadAdmission{}, fmt.Errorf("canonical event payload: %w", err)
			}
		}
		binding, err := events.NewPayloadSchemaBinding(events.PayloadSchemaBindingInput{
			BundleHash: bundleHash, FlowID: flowID,
			EventKey: eventKey, SchemaDigest: schemaDigest, SchemaClass: bindingClass,
		})
		if err != nil {
			return events.PayloadAdmission{}, err
		}
		if producer.IsPlatform() {
			binding, err = events.NewPlatformPayloadSchemaBinding(events.PayloadSchemaBindingInput{
				BundleHash: bundleHash, EventKey: eventKey, SchemaDigest: schemaDigest, SchemaClass: bindingClass,
			}, producer, resolution.Reference.Reference())
			if err != nil {
				return events.PayloadAdmission{}, err
			}
		}
		admission, err = events.NewPayloadAdmission(normalizedBytes, binding)
		if err != nil {
			return events.PayloadAdmission{}, err
		}
		return admission, nil
	}
}

type inboundPayloadDiagnosticKey struct{}

type inboundPayloadDiagnostic struct {
	active    bool
	ctx       context.Context
	logger    *RuntimeLogger
	eventType string
	cause     error
}

func (d *inboundPayloadDiagnostic) emit() {
	if d.logger != nil {
		handleRuntimeLogPersistenceError("event-bus", "payload_validation_rejected", d.logger.Warn(d.ctx, "event-bus", "payload_validation_rejected", map[string]any{
			"event_type": d.eventType,
		}, d.cause))
	}
}

func logPayloadValidationRejection(ctx context.Context, logger *RuntimeLogger, event events.Event, err error) {
	if logger == nil {
		return
	}
	diagnostic := inboundPayloadDiagnostic{ctx: ctx, logger: logger, eventType: strings.TrimSpace(string(event.Type())), cause: err}
	if pending, ok := ctx.Value(inboundPayloadDiagnosticKey{}).(*inboundPayloadDiagnostic); ok && pending != nil && pending.active && runtimebus.IsSubmittedInboundEvent(ctx, event) {
		*pending = diagnostic
		pending.active = true
		return
	}
	diagnostic.emit()
}

// payloadForCanonicalEventValidation validates only the event payload contract.
// Runtime-owned canonical context is envelope/admission metadata unless the
// target event schema explicitly declares the same field as payload.
func payloadForCanonicalEventValidation(payload map[string]any, schema map[string]any) map[string]any {
	if len(payload) == 0 || schema == nil {
		return payload
	}
	return runtimeeventpayload.StripUndeclaredRuntimeOwnedCanonicalContext(payload, schemaPropertyNames(schema))
}

func schemaPropertyNames(schema map[string]any) map[string]struct{} {
	props := runtimesharedjson.SchemaProperties(schema["properties"])
	out := make(map[string]struct{}, len(props))
	for key := range props {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		out[key] = struct{}{}
	}
	return out
}

type runtimeLoggerHook struct {
	logger *RuntimeLogger
}

func (h runtimeLoggerHook) ProjectLifecycleDiagnostic(ctx context.Context, item diaglog.LifecycleDiagnostic) error {
	return h.logger.ProjectLifecycleDiagnostic(ctx, item)
}

func (h runtimeLoggerHook) Log(ctx context.Context, level diaglog.Level, message, component, action, eventID, eventType, agentID, entityID, sessionID string, correlation map[string]string, detail any, failure *runtimefailures.Envelope, durationUS int) error {
	if h.logger == nil {
		return nil
	}
	return h.logger.Log(ctx, RuntimeLogEntry{
		Level:       level,
		Message:     message,
		Component:   component,
		Action:      action,
		EventID:     eventID,
		EventType:   eventType,
		AgentID:     agentID,
		EntityID:    strings.TrimSpace(entityID),
		SessionID:   sessionID,
		Correlation: correlation,
		Detail:      detail,
		Failure:     runtimefailures.CloneEnvelope(failure),
		DurationUS:  durationUS,
	})
}
