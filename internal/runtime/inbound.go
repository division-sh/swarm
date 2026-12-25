package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packs"
	"github.com/division-sh/swarm/internal/providertriggers"
	runtimeauthoractivity "github.com/division-sh/swarm/internal/runtime/authoractivity"
	runtimebus "github.com/division-sh/swarm/internal/runtime/bus"
	runtimeflowidentity "github.com/division-sh/swarm/internal/runtime/core/flowidentity"
	runtimecorrelation "github.com/division-sh/swarm/internal/runtime/correlation"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	"github.com/division-sh/swarm/internal/runtime/executionposture"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	runtimeinbound "github.com/division-sh/swarm/internal/runtime/inboundpublication"
	runtimeingress "github.com/division-sh/swarm/internal/runtime/ingress"
	runtimepipeline "github.com/division-sh/swarm/internal/runtime/pipeline"
	"github.com/division-sh/swarm/internal/runtime/publicingress"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
)

const inboundWebhookMaxBodyBytes = 1 << 20

type InboundPersistence = runtimeinbound.Runner

type InboundTarget struct {
	BundleHash            string
	FlowPath              string
	RunID                 string
	Alias                 string
	Provider              string
	SigningSecret         string
	RegisteredOperationID string
	AdmissionPlan         providertriggers.InboundAdmissionPlan
	registrationAdmission func(context.Context) error
	storeOnly             bool
	stored                func()
}

type InboundGateway struct {
	bus                     *runtimebus.EventBus
	store                   InboundPersistence
	logger                  *RuntimeLogger
	shutdownAdmissionClosed func() bool
	beginAdmission          func(context.Context) (context.Context, func(), bool)
	runtimeIngress          *runtimeingress.Controller
	admitCredentials        func(context.Context, InboundTarget) (runtimecredentials.SecretBinding, func(context.Context) error, error)
	publicationMu           sync.Mutex
	publicationFlights      map[string]chan struct{}
	executionPosture        executionposture.Posture
	channelPlans            []packs.SatisfactionPlan
}

func (g *InboundGateway) claimPublicationFlight(key string) (<-chan struct{}, bool, func()) {
	g.publicationMu.Lock()
	defer g.publicationMu.Unlock()
	if g.publicationFlights == nil {
		g.publicationFlights = make(map[string]chan struct{})
	}
	if done := g.publicationFlights[key]; done != nil {
		return done, false, func() {}
	}
	done := make(chan struct{})
	g.publicationFlights[key] = done
	return done, true, func() {
		g.publicationMu.Lock()
		if g.publicationFlights[key] == done {
			delete(g.publicationFlights, key)
			close(done)
		}
		g.publicationMu.Unlock()
	}
}

func (g *InboundGateway) SetAdmissionGuard(begin func(context.Context) (context.Context, func(), bool)) {
	if g != nil {
		g.beginAdmission = begin
	}
}

func NewInboundGateway(bus *runtimebus.EventBus, logger *RuntimeLogger, shutdownAdmissionClosed func() bool, posture executionposture.Posture, stores ...InboundPersistence) *InboundGateway {
	var store InboundPersistence
	if len(stores) > 0 {
		store = stores[0]
	}
	g := &InboundGateway{
		bus:                     bus,
		store:                   store,
		logger:                  logger,
		shutdownAdmissionClosed: shutdownAdmissionClosed,
		executionPosture:        posture,
	}
	return g
}

func (g *InboundGateway) SetCredentialAdmission(admit func(context.Context, InboundTarget) (runtimecredentials.SecretBinding, func(context.Context) error, error)) {
	if g != nil {
		g.admitCredentials = admit
	}
}

func (g *InboundGateway) SetRuntimeIngress(controller *runtimeingress.Controller) {
	if g == nil {
		return
	}
	g.runtimeIngress = controller
}

func (g *InboundGateway) SetChannelPlans(plans []packs.SatisfactionPlan) {
	if g == nil {
		return
	}
	g.channelPlans = append([]packs.SatisfactionPlan(nil), plans...)
}

func (g *InboundGateway) HandleResolvedWebhook(w http.ResponseWriter, r *http.Request, target InboundTarget, source semanticview.Source) {
	if g == nil {
		http.Error(w, "runtime ingress unavailable", http.StatusServiceUnavailable)
		return
	}
	g.handleResolvedWebhook(w, r, target, source)
}

func (g *InboundGateway) handleResolvedWebhook(w http.ResponseWriter, r *http.Request, target InboundTarget, source semanticview.Source) {
	if target.storeOnly {
		if err := r.Context().Err(); err != nil {
			http.Error(w, "runtime shutting down", http.StatusServiceUnavailable)
			return
		}
	} else if g.beginAdmission != nil {
		admissionCtx, release, admitted := g.beginAdmission(r.Context())
		if !admitted {
			http.Error(w, "runtime shutting down", http.StatusServiceUnavailable)
			return
		}
		defer release()
		r = r.WithContext(admissionCtx)
	} else if g.shutdownAdmissionClosed != nil && g.shutdownAdmissionClosed() {
		http.Error(w, "runtime shutting down", http.StatusServiceUnavailable)
		return
	}
	if g.runtimeIngress != nil {
		if err := g.runtimeIngress.AdmitQueueableIngress(r.Context(), "inbound.webhook"); err != nil {
			http.Error(w, "runtime ingress unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	provider := target.Provider
	if provider == "" {
		_, provider, _ = parseWebhookPath(r.URL.Path)
	}
	if provider == "" {
		http.Error(w, "provider is required", http.StatusBadRequest)
		return
	}
	if !target.AdmissionPlan.Valid() {
		http.Error(w, fmt.Sprintf("ingress target %q provider %q has no compiled admission plan; request rejected before provider admission", target.Alias, provider), http.StatusServiceUnavailable)
		return
	}
	if target.AdmissionPlan.Transport() != packs.ChannelTransportWebhook {
		http.Error(w, "session ingress cannot accept webhook requests", http.StatusServiceUnavailable)
		return
	}
	if g.admitCredentials == nil {
		http.Error(w, "standing ingress credential admission unavailable", http.StatusServiceUnavailable)
		return
	}
	binding, validateCredentials, err := g.admitCredentials(r.Context(), target)
	if err != nil || validateCredentials == nil {
		http.Error(w, "standing ingress credential admission unavailable; restart or explicitly admit fresh credentials", http.StatusServiceUnavailable)
		return
	}
	validate := func() bool {
		if target.registrationAdmission != nil {
			if err := target.registrationAdmission(r.Context()); err != nil {
				http.Error(w, "ingress registration admission became stale", http.StatusServiceUnavailable)
				return false
			}
		}
		if err := validateCredentials(r.Context()); err != nil {
			http.Error(w, "standing ingress credential admission became stale; restart or explicitly admit fresh credentials", http.StatusServiceUnavailable)
			return false
		}
		return true
	}

	transport, refusal := readInboundWebhookTransport(r)
	if refusal != nil {
		http.Error(w, refusal.Message, refusal.Status)
		return
	}

	signingValue := ""
	if target.AdmissionPlan.RequiresSecret() {
		if target.SigningSecret == "" {
			http.Error(w, fmt.Sprintf("ingress alias %q provider %q requires a signing secret for %s request authentication", target.Alias, provider, target.AdmissionPlan.RequestAuthentication()), http.StatusServiceUnavailable)
			return
		}
		if !binding.Bound() {
			http.Error(w, fmt.Sprintf("signing secret %s is UNBOUND; run `swarm secrets set %s`", target.SigningSecret, target.SigningSecret), http.StatusServiceUnavailable)
			return
		}
		signingValue = binding.CredentialValue()
	}
	if !validate() {
		return
	}
	request := transport.providerRequest(r)
	request.Provider = provider
	request.Target = providertriggers.Target{WebhookSecret: signingValue}
	now := request.Received
	admitted, err := target.AdmissionPlan.AdmitRequest(request)
	if err != nil {
		status := http.StatusBadRequest
		if providerErr, ok := err.(providertriggers.Error); ok {
			status = providerErr.Status
		}
		http.Error(w, err.Error(), status)
		return
	}
	if response := admitted.Response(); response != nil {
		if !validate() {
			return
		}
		status := response.Status
		if status == 0 {
			status = http.StatusOK
		}
		contentType := strings.TrimSpace(response.ContentType)
		if contentType == "" {
			contentType = "text/plain; charset=utf-8"
		}
		w.Header().Set("content-type", contentType)
		w.WriteHeader(status)
		_, _ = w.Write(response.Body)
		return
	}
	admitted, err = publicingress.BindReceivingAccount(r.Context(), target.AdmissionPlan, admitted)
	if err != nil {
		http.Error(w, "receiving account is no longer current", http.StatusServiceUnavailable)
		return
	}
	providerEventID := admitted.ProviderEventID()
	requestCtx := r.Context()
	if strings.TrimSpace(target.RunID) != "" {
		requestCtx = runtimecorrelation.WithRunID(requestCtx, target.RunID)
	}

	if g.store == nil || g.bus == nil {
		http.Error(w, "inbound publication owner unavailable", http.StatusServiceUnavailable)
		return
	}
	fingerprint, err := runtimeinbound.SemanticFingerprint(struct {
		ProjectionVersion string `json:"projection_version"`
		Provider          string `json:"provider"`
		ProviderEventID   string `json:"provider_event_id"`
		ProviderEventType string `json:"provider_event_type"`
		SemanticDigest    string `json:"semantic_content_digest"`
		FlowPath          string `json:"flow_path"`
	}{
		ProjectionVersion: runtimeinbound.RequestSemanticProjectionVersion,
		Provider:          provider, ProviderEventID: providerEventID,
		ProviderEventType: admitted.ProviderEventType(), SemanticDigest: admitted.SemanticContentDigest(),
		FlowPath: target.FlowPath,
	})
	if err != nil {
		http.Error(w, "derive inbound request fingerprint failed", http.StatusInternalServerError)
		return
	}
	identity := runtimeinbound.Identity{RunID: target.RunID, Provider: provider, ProviderEventID: providerEventID}
	publicationID, markerEventID, err := runtimeinbound.DeterministicIDs(identity)
	if err != nil {
		http.Error(w, "inbound binding generation is not admitted", http.StatusServiceUnavailable)
		return
	}
	ackMode := runtimeinbound.AcknowledgementAfterPublish
	if admitted.AcknowledgeBeforeDispatch() {
		ackMode = runtimeinbound.AcknowledgementDurableBeforeDispatch
	}
	publicationRequest := runtimeinbound.Request{
		PublicationID: publicationID, Provider: provider, ProviderEventID: providerEventID,
		RequestFingerprint: fingerprint, RequestProjectionVersion: runtimeinbound.RequestSemanticProjectionVersion,
		FlowPath:      target.FlowPath,
		TargetAlias:   target.Alias,
		ResolvedRunID: target.RunID,
		MarkerEventID: markerEventID, AcknowledgementMode: ackMode,
		OriginalReceivedAt: now, OriginalUserAgent: r.UserAgent(),
		OriginalTransportMetadata: mustJSON(map[string]any{"method": r.Method, "content_type": r.Header.Get("Content-Type")}),
	}
	publicationFlightKey := publicationID
	for {
		done, owner, releaseFlight := g.claimPublicationFlight(publicationFlightKey)
		if owner {
			defer releaseFlight()
			break
		}
		select {
		case <-r.Context().Done():
			http.Error(w, "publish inbound canceled", http.StatusServiceUnavailable)
			return
		case <-done:
		}
		if !validate() {
			return
		}
		if existing, found, loadErr := g.store.LoadInboundPublicationByIdentity(requestCtx, identity); loadErr != nil {
			http.Error(w, "read inbound publication failed", http.StatusServiceUnavailable)
			return
		} else if found {
			if !validate() {
				return
			}
			if existing.RequestProjectionVersion != publicationRequest.RequestProjectionVersion || existing.RequestFingerprint != publicationRequest.RequestFingerprint {
				http.Error(w, "inbound provider identity conflicts with the committed semantic request", http.StatusConflict)
				return
			}
			writeJSON(w, http.StatusOK, inboundPublicationResponse("duplicate", existing, admitted.ProviderEventType()))
			return
		}
	}
	pubCtx := runtimebus.WithCurrentRuntimeEpoch(requestCtx)
	pubCtx, err = g.bus.AdmitSourceArtifactFact(pubCtx)
	if err != nil {
		http.Error(w, "inbound bundle source admission failed", http.StatusConflict)
		return
	}
	if !validate() {
		return
	}
	if existing, found, loadErr := g.store.LoadInboundPublicationByIdentity(pubCtx, identity); loadErr != nil {
		http.Error(w, "read inbound publication failed", http.StatusServiceUnavailable)
		return
	} else if found {
		if !validate() {
			return
		}
		if existing.RequestProjectionVersion != publicationRequest.RequestProjectionVersion || existing.RequestFingerprint != publicationRequest.RequestFingerprint {
			http.Error(w, "inbound provider identity conflicts with the committed semantic request", http.StatusConflict)
			return
		}
		writeJSON(w, http.StatusOK, inboundPublicationResponse("duplicate", existing, admitted.ProviderEventType()))
		return
	}

	bareSelector := func(text operatorchannel.InboundText) (bool, error) {
		owner, ok := g.store.(interface {
			HasCurrentChannelInputDraft(context.Context, operatorchannel.InboundText, time.Time) (bool, error)
		})
		if !ok {
			return false, fmt.Errorf("selected store lacks channel input draft classification")
		}
		return owner.HasCurrentChannelInputDraft(pubCtx, text, now)
	}
	delivery, publicationAdmission, projectionErr := target.AdmissionPlan.ProjectPublication(admitted, target.BundleHash, target.FlowPath)
	if projectionErr != nil {
		writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, projectionErr)
		return
	}
	published, evidence, authorProjection, operatorEvent, projectionErr := projectInboundPublication(target, delivery, admitted, publicationRequest, now, g.executionPosture, g.channelPlans, bareSelector)
	if projectionErr != nil {
		writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, projectionErr)
		return
	}
	evidence, projectionErr = g.bus.PrepareInboundEvidence(pubCtx, evidence)
	if projectionErr != nil {
		writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, projectionErr)
		return
	}
	if operatorEvent != nil && operatorEvent.BareCandidate == nil {
		if !validate() {
			return
		}
		command, err := runtimeinbound.NewOperatorCommit(pubCtx, publicationAdmission, publicationRequest, evidence, operatorEvent)
		if err != nil {
			writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
			return
		}
		commitResult, err := g.store.CommitInboundPublication(pubCtx, command)
		if !commitResult.Acknowledged {
			if err == nil {
				err = errors.New("inbound operator claim commit acknowledgement missing")
			}
			writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
			return
		}
		if recordErr := validateInboundCommittedResultRecord(publicationRequest, commitResult.Record); recordErr != nil {
			writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, errors.Join(err, recordErr))
			return
		}
		status := "accepted"
		if !commitResult.Record.Created {
			status = "duplicate"
		}
		response := inboundPublicationResponse(status, commitResult.Record, admitted.ProviderEventType())
		if commitResult.OperatorChannelClaim != nil {
			response["operator_channel_claim_disposition"] = commitResult.OperatorChannelClaim.Disposition
			response["operator_channel_operation_id"] = commitResult.OperatorChannelClaim.Operation.OperationID
		}
		if operatorEvent.Action != nil {
			response["operator_channel_action_disposition"] = "pending"
		}
		if operatorEvent.Text != nil {
			response["operator_channel_text_disposition"] = "pending"
		}
		if err != nil {
			reportInboundCommittedCleanup(g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
		}
		logInboundRequiredFieldOmissions(g.logger, requestCtx, provider, delivery, commitResult.Record.Created)
		writeJSON(w, http.StatusAccepted, response)
		return
	}
	batch := runtimebus.InboundDeliveryBatch{
		Provider:          provider,
		Admission:         publicationAdmission,
		AuthorSubjectType: authorProjection.SubjectType,
		AuthorSubjectID:   authorProjection.SubjectID,
		Events:            published,
	}
	var batchPlan runtimebus.InboundDeliveryPlan
	var commitResult runtimeinbound.CommitResult
	var elections runtimepipeline.ConstructionElections
	for {
		batchPlan, err = g.prepareInboundDeliveryBatch(pubCtx, batch, target.storeOnly)
		if err != nil {
			writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
			return
		}
		prepared := batchPlan.PreparedPublications()
		plannedEvents := batchPlan.Events()
		finalization := runtimeinbound.Finalization{EvidenceEvent: evidence, Events: make([]runtimeinbound.EventFinalization, len(prepared))}
		for index := range prepared {
			manifest, _, _, manifestErr := runtimeinbound.CanonicalRecipientManifest(prepared[index].DeliveryRoutes())
			if manifestErr != nil {
				cleanupErr := g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan)
				writeInboundPublicationError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, errors.Join(manifestErr, cleanupErr))
				return
			}
			finalization.Events[index] = runtimeinbound.EventFinalization{
				Ordinal: index, Event: prepared[index].Event, Kind: plannedEvents[index].Kind,
				Authorization: plannedEvents[index].Authorization, RecipientManifest: manifest,
			}
		}
		var bareCandidate *operatorchannel.InboundText
		if operatorEvent != nil {
			bareCandidate = operatorEvent.BareCandidate
		}
		if !validate() {
			_ = g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan)
			return
		}
		commitResult, err = g.store.CommitInboundPublication(pubCtx, runtimeinbound.CommitCommand{
			Admission: batchPlan.Admission(),
			Request:   publicationRequest, Finalization: finalization,
			Publications: batchPlan.CommitCommands(), AuthorProjection: authorProjection,
			PotentialBareText: bareCandidate,
		})
		if !commitResult.CanReconcileConstruction(err) {
			break
		}
		err = errors.Join(err, g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan))
		again, electionErr := elections.Next(commitResult.RolledBackConstruction, err, func(owner runtimeflowidentity.RunScopedFlowInstance) error {
			return g.bus.ReconcileInboundConstruction(pubCtx, batchPlan, owner)
		})
		if !again {
			writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, electionErr)
			return
		}
	}
	prepared := batchPlan.PreparedPublications()
	commitErr := err
	record := commitResult.Record
	if !commitResult.Acknowledged {
		if err == nil {
			err = errors.New("inbound publication commit acknowledgement missing")
		}
		err = errors.Join(err, g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan))
		writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
		return
	}
	if recordErr := validateInboundCommittedResultRecord(publicationRequest, record); recordErr != nil {
		err = errors.Join(commitErr, recordErr, g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan))
		writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
		return
	}
	if !record.Created {
		commitErr = errors.Join(commitErr, g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan))
		if commitErr != nil {
			reportInboundCommittedCleanup(g.logger, requestCtx, provider, target.FlowPath, providerEventID, commitErr)
		}
		writeJSON(w, http.StatusOK, inboundPublicationResponse("duplicate", record, admitted.ProviderEventType()))
		return
	}
	if target.storeOnly {
		if len(prepared) != len(record.Events) {
			_ = g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan)
			http.Error(w, "committed inbound publication does not match prepared batch", http.StatusServiceUnavailable)
			return
		}
		for index, event := range record.Events {
			if prepared[index].Event.ID() != event.EventID || string(prepared[index].Event.Type()) != event.EventName {
				_ = g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan)
				http.Error(w, "committed inbound publication does not match prepared batch", http.StatusServiceUnavailable)
				return
			}
		}
		valid, cleanupErr := g.bus.CompleteStoredInboundDeliveryCommit(pubCtx, batchPlan, commitResult.Publications)
		if !valid {
			writeInboundCommitError(w, g.logger, requestCtx, provider, target.FlowPath, providerEventID, errors.Join(commitErr, cleanupErr))
			return
		}
		if err := errors.Join(commitErr, cleanupErr); err != nil {
			reportInboundCommittedCleanup(g.logger, requestCtx, provider, target.FlowPath, providerEventID, err)
		}
		logInboundRequiredFieldOmissions(g.logger, requestCtx, provider, delivery, record.Created)
		writeJSON(w, http.StatusAccepted, inboundPublicationResponse("accepted", record, admitted.ProviderEventType()))
		return
	}
	// A fork and a new customer of another flow don't wait for each other.
	if target.stored != nil {
		target.stored()
	}
	handoffCtx := pubCtx
	if commitErr != nil {
		handoffCtx = context.WithoutCancel(pubCtx)
	}
	prepared, err = g.bus.ApplyInboundDeliveryCommit(handoffCtx, batchPlan, commitResult.Publications)
	if err != nil {
		_ = g.bus.AbandonInboundDeliveryPlan(context.WithoutCancel(pubCtx), batchPlan)
		if _, typed := runtimefailures.As(err); !typed {
			err = runtimefailures.Wrap(runtimefailures.ClassInternalFailure, "invalid_commit_evidence", "inbound-gateway", "apply_commit", map[string]any{"reason": err.Error()}, err)
		}
		err = errors.Join(commitErr, err)
		if g.logger != nil {
			handleRuntimeLogPersistenceError("inbound-gateway", "invalid_commit_evidence", g.logger.Error(requestCtx, "inbound-gateway", "invalid_commit_evidence", map[string]any{
				"provider": provider, "flow_path": target.FlowPath, "provider_event_id": providerEventID,
			}, err))
		}
		http.Error(w, "committed inbound publication evidence is invalid", http.StatusServiceUnavailable)
		return
	}
	if len(prepared) != len(record.Events) {
		http.Error(w, "committed inbound publication does not match prepared batch", http.StatusServiceUnavailable)
		return
	}
	for index := range prepared {
		if prepared[index].Event.ID() != record.Events[index].EventID || string(prepared[index].Event.Type()) != record.Events[index].EventName {
			http.Error(w, "committed inbound publication does not match prepared batch", http.StatusServiceUnavailable)
			return
		}
	}
	if record.AcknowledgementMode == runtimeinbound.AcknowledgementDurableBeforeDispatch {
		for index, item := range prepared {
			if err := g.bus.DispatchPreparedPublishAsync(handoffCtx, item); err != nil {
				err = errors.Join(commitErr, err)
				for _, pending := range prepared[index+1:] {
					err = errors.Join(err, g.bus.AbandonPreparedPublish(context.WithoutCancel(pubCtx), pending))
				}
				if g.logger != nil {
					handleRuntimeLogPersistenceError("inbound-gateway", "dispatch_failed", g.logger.Error(requestCtx, "inbound-gateway", "dispatch_failed", map[string]any{
						"provider": provider, "flow_path": target.FlowPath, "provider_event_id": providerEventID,
					}, err))
				}
				http.Error(w, "publish inbound failed", http.StatusServiceUnavailable)
				return
			}
		}
	} else {
		for index, item := range prepared {
			if err := g.bus.DispatchPreparedPublish(handoffCtx, item); err != nil {
				err = errors.Join(commitErr, err)
				for _, pending := range prepared[index+1:] {
					err = errors.Join(err, g.bus.AbandonPreparedPublish(context.WithoutCancel(pubCtx), pending))
				}
				if g.logger != nil {
					handleRuntimeLogPersistenceError("inbound-gateway", "dispatch_failed", g.logger.Error(requestCtx, "inbound-gateway", "dispatch_failed", map[string]any{
						"provider": provider, "flow_path": target.FlowPath, "provider_event_id": providerEventID,
					}, err))
				}
				http.Error(w, "publish inbound failed", http.StatusServiceUnavailable)
				return
			}
		}
	}
	if commitErr != nil {
		reportInboundCommittedCleanup(g.logger, requestCtx, provider, target.FlowPath, providerEventID, commitErr)
	}
	logInboundRequiredFieldOmissions(g.logger, requestCtx, provider, delivery, record.Created)
	writeJSON(w, http.StatusAccepted, inboundPublicationResponse("accepted", record, admitted.ProviderEventType()))
}

func projectInboundPublication(target InboundTarget, delivery providertriggers.Delivery, admitted providertriggers.AdmittedRequest, request runtimeinbound.Request, now time.Time, posture executionposture.Posture, channelPlans []packs.SatisfactionPlan, selectBare func(operatorchannel.InboundText) (bool, error)) ([]runtimebus.InboundDeliveryEvent, events.Event, runtimeauthoractivity.InboundProjection, *runtimeinbound.OperatorProjection, error) {
	var noEvidence events.Event
	if delivery.ProviderEventID != admitted.ProviderEventID() || delivery.ProviderEventType != admitted.ProviderEventType() {
		return nil, noEvidence, runtimeauthoractivity.InboundProjection{}, nil, fmt.Errorf("compiled provider projection changed admitted request identity")
	}
	if target.FlowPath != request.FlowPath {
		return nil, noEvidence, runtimeauthoractivity.InboundProjection{}, nil, fmt.Errorf("inbound request changed its admitted declaring flow")
	}
	var err error
	published := make([]runtimebus.InboundDeliveryEvent, 0, len(delivery.Events))
	eventIDs := make([]string, 0, len(delivery.Events))
	eventNames := make([]string, 0, len(delivery.Events))
	authorProjection := runtimeauthoractivity.InboundProjection{}
	var operatorEvent *runtimeinbound.OperatorProjection
	for ordinal, output := range delivery.Events {
		operatorEvent, err = runtimeinbound.ProjectOperatorOutput(output, request, channelPlans, selectBare, operatorEvent)
		if err != nil {
			return nil, noEvidence, runtimeauthoractivity.InboundProjection{}, nil, err
		}
		item, err := runtimeinbound.ProjectOutputEvent(request, ordinal, output, posture)
		if err != nil {
			return nil, noEvidence, runtimeauthoractivity.InboundProjection{}, nil, err
		}
		published = append(published, item)
		eventIDs = append(eventIDs, item.Event.ID())
		eventNames = append(eventNames, string(output.Name))
		if output.Kind == providertriggers.OutputKindNormalized {
			authorProjection = runtimeauthoractivity.InboundProjection{
				SubjectType: output.AuthorSubjectType,
				SubjectID:   output.AuthorSubjectID,
			}
		}
	}
	if operatorEvent != nil && operatorEvent.BareCandidate == nil {
		published = nil
		eventIDs = nil
		eventNames = nil
		authorProjection = runtimeauthoractivity.InboundProjection{}
	}
	evidence, err := runtimeinbound.ProjectEvidence(request, eventIDs, eventNames, posture)
	if err != nil {
		return nil, noEvidence, runtimeauthoractivity.InboundProjection{}, nil, err
	}
	return published, evidence, authorProjection, operatorEvent, nil
}

func writeInboundCommitError(w http.ResponseWriter, logger *RuntimeLogger, requestCtx context.Context, provider, flowPath, providerEventID string, err error) {
	logInboundPublicationFailure(logger, requestCtx, provider, flowPath, providerEventID, err)
	status := http.StatusServiceUnavailable
	message := "publish inbound failed"
	if runtimefailures.OnlyBranches(err, func(cause error) bool {
		return errors.Is(cause, runtimeinbound.ErrRequestIdentityConflict) || errors.Is(cause, operatorchannel.ErrConflict) || errors.Is(cause, operatorchannel.ErrRevisionConflict)
	}) {
		status = http.StatusConflict
	} else if providerErr, onlyProvider := inboundProviderError(err); onlyProvider {
		status = providerErr.Status
		message = providerErr.Error()
	}
	http.Error(w, message, status)
}

func (g *InboundGateway) prepareInboundDeliveryBatch(ctx context.Context, batch runtimebus.InboundDeliveryBatch, storeOnly bool) (plan runtimebus.InboundDeliveryPlan, err error) {
	diagnostic := inboundPayloadDiagnostic{active: true}
	defer func() {
		diagnostic.active = false
		if _, rejected := runtimebus.SubmittedInboundValidationPath(err); !rejected {
			diagnostic.emit()
		}
	}()
	ctx = context.WithValue(ctx, inboundPayloadDiagnosticKey{}, &diagnostic)
	if storeOnly {
		return g.bus.PrepareStoredInboundDeliveryBatch(ctx, batch)
	}
	return g.bus.PrepareInboundDeliveryBatch(ctx, batch)
}

func logInboundPublicationFailure(logger *RuntimeLogger, requestCtx context.Context, provider, flowPath, providerEventID string, err error) {
	if path, rejected := runtimebus.SubmittedInboundValidationPath(err); rejected {
		logInboundPayloadRejection(logger, requestCtx, provider, flowPath, providerEventID, path)
		return
	}
	if path, rejected := providertriggers.NormalizedInputValidationPath(err); rejected {
		logInboundPayloadRejection(logger, requestCtx, provider, flowPath, providerEventID, path)
		return
	}
	// Durable failure envelopes normalize unknown errors; retain joined causes in
	// the existing process diagnostic channel without exposing them over HTTP.
	diaglog.ProcessLog(diaglog.LevelError, "inbound-gateway", "inbound publication failed",
		"provider", provider, "flow_path", flowPath, "provider_event_id", providerEventID,
		"error", err.Error(), "causes", inboundPublicationDiagnosticCauses(err))
	if logger != nil {
		handleRuntimeLogPersistenceError("inbound-gateway", "publish_failed", logger.Error(requestCtx, "inbound-gateway", "publish_failed", map[string]any{
			"provider": provider, "flow_path": flowPath, "provider_event_id": providerEventID,
		}, err))
	}
}

func inboundPublicationDiagnosticCauses(err error) []string {
	if err == nil {
		return nil
	}
	causes := []string{err.Error()}
	switch err := err.(type) {
	case interface{ Unwrap() []error }:
		for _, cause := range err.Unwrap() {
			causes = append(causes, inboundPublicationDiagnosticCauses(cause)...)
		}
	case interface{ Unwrap() error }:
		causes = append(causes, inboundPublicationDiagnosticCauses(err.Unwrap())...)
	}
	return causes
}

func validateInboundCommittedResultRecord(request runtimeinbound.Request, record runtimeinbound.Record) error {
	if err := record.Request.Validate(); err != nil {
		return fmt.Errorf("acknowledged inbound receipt is invalid: %w", err)
	}
	want, got := request.Normalized(), record.Request.Normalized()
	if record.State != "committed" || got.PublicationID != want.PublicationID || got.MarkerEventID != want.MarkerEventID ||
		got.Identity() != want.Identity() ||
		got.FlowPath != want.FlowPath ||
		got.RequestFingerprint != want.RequestFingerprint || got.RequestProjectionVersion != want.RequestProjectionVersion {
		return errors.New("acknowledged inbound publication does not match the committed request")
	}
	if !record.Created {
		return nil // The store's canonical retry rule admits the original committed record without redispatch.
	}
	if got.ResolvedRunID != want.ResolvedRunID || got.AcknowledgementMode != want.AcknowledgementMode {
		return errors.New("acknowledged inbound publication changed committed execution authority")
	}
	return nil
}

func reportInboundCommittedCleanup(logger *RuntimeLogger, requestCtx context.Context, provider, flowPath, providerEventID string, err error) {
	diaglog.ProcessLog(diaglog.LevelWarn, "inbound-gateway", "committed inbound publication cleanup failed",
		"provider", provider, "flow_path", flowPath, "provider_event_id", providerEventID, "error", err.Error())
	if logger != nil {
		handleRuntimeLogPersistenceError("inbound-gateway", "publish_post_commit_cleanup_failed", logger.Error(requestCtx, "inbound-gateway", "publish_post_commit_cleanup_failed", map[string]any{
			"provider": provider, "flow_path": flowPath, "provider_event_id": providerEventID,
		}, err))
	}
}

func inboundPublicationResponse(status string, record runtimeinbound.Record, providerEventType string) map[string]any {
	return map[string]any{
		"status": status, "run_id": record.ResolvedRunID, "flow_path": record.FlowPath,
		"provider": record.Provider, "provider_event_id": record.ProviderEventID,
		"provider_event_type": providerEventType, "publication_id": record.PublicationID,
		"event_ids": record.EventIDs(), "event_names": record.EventNames(),
	}
}

func parseWebhookPath(path string) (entityID, provider string, ok bool) {
	p := strings.Trim(path, "/")
	parts := strings.Split(p, "/")
	if len(parts) != 3 || parts[0] != "webhooks" {
		return "", "", false
	}
	entityID = parts[1]
	provider = parts[2]
	if entityID == "" || provider == "" {
		return "", "", false
	}
	return entityID, provider, true
}

func inboundRequestURL(r *http.Request) string {
	if r == nil || r.URL == nil || strings.TrimSpace(r.URL.Fragment) != "" {
		return ""
	}
	scheme := "http"
	host := strings.TrimSpace(r.Host)
	if r.URL.IsAbs() {
		if strings.TrimSpace(r.URL.Scheme) == "" {
			return ""
		}
		scheme = strings.TrimSpace(r.URL.Scheme)
		if host == "" {
			host = strings.TrimSpace(r.URL.Host)
		}
	} else if r.TLS != nil {
		scheme = "https"
	}
	if host == "" {
		return ""
	}
	uri := r.URL.RequestURI()
	if strings.TrimSpace(uri) == "" {
		uri = "/"
	}
	return scheme + "://" + host + uri
}

func inboundQueryValues(r *http.Request) (url.Values, string) {
	if r == nil || r.URL == nil || strings.TrimSpace(r.URL.RawQuery) == "" {
		return nil, ""
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err.Error()
	}
	return values, ""
}

func inboundFormValues(contentType string, body []byte) (url.Values, bool, string) {
	contentType = strings.TrimSpace(contentType)
	if contentType == "" {
		return nil, false, ""
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, false, err.Error()
	}
	if !strings.EqualFold(mediaType, "application/x-www-form-urlencoded") {
		return nil, false, ""
	}
	values, err := url.ParseQuery(string(body))
	if err != nil {
		return nil, true, err.Error()
	}
	return values, true, ""
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
