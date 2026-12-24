package apiv1

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/division-sh/swarm/internal/apispec"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/platform"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/core/worklifetime"
	"github.com/division-sh/swarm/internal/runtime/diaglog"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	runtimesharedjson "github.com/division-sh/swarm/internal/runtime/sharedjson"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	jsonRPCVersion = "2.0"

	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
	codeInternalError  = -32603

	transportHTTP      = "http"
	transportWebSocket = "websocket"
)

const (
	DefaultLoopbackAPIToken = "swarm-dev-loopback-api-token"
)

type AuthTokenSource string

const (
	AuthTokenSourceBuiltInLoopbackToken AuthTokenSource = "built-in-loopback-default"
)

type AuthTokenResolution struct {
	Tokens    []string
	Source    AuthTokenSource
	Explicit  bool
	TokenFile string
}

func (r AuthTokenResolution) UsesDefaultLoopbackToken() bool {
	return !r.Explicit && r.Source == AuthTokenSourceBuiltInLoopbackToken
}

type Handler struct {
	registry            *Registry
	tokens              map[string]struct{}
	operatorPrincipalID string
	handlers            map[string]MethodHandler
	upgrader            websocket.Upgrader
	subs                *SubscriptionRuntime
	workOwner           *worklifetime.Process
	verboseErrors       bool
}

type MethodHandler func(context.Context, Request) (any, error)

type Options struct {
	Registry            *Registry
	AuthTokens          []string
	Handlers            map[string]MethodHandler
	Subscriptions       *SubscriptionRuntime
	ProcessWorkOwner    *worklifetime.Process
	OperatorPrincipalID string
	VerboseErrors       bool
}

type Request struct {
	ID                  any
	Method              string
	Params              map[string]any
	SemanticParams      semanticvalue.Value
	CorrelationID       string
	Transport           string
	ActorTokenID        string
	OperatorPrincipalID string
	RequestHash         string
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type outboundMessage struct {
	value      semanticvalue.Value
	closeAfter bool
	closeCode  int
}

type standardErrorData struct {
	CorrelationID string `json:"correlation_id"`
	Details       any    `json:"details,omitempty"`
}

type applicationErrorData struct {
	Code          string `json:"code"`
	Details       any    `json:"details"`
	Retryable     bool   `json:"retryable"`
	CorrelationID string `json:"correlation_id"`
}

func NewHandler(opts Options) (*Handler, error) {
	operatorPrincipalID := strings.TrimSpace(opts.OperatorPrincipalID)
	if operatorPrincipalID != "" {
		if _, err := uuid.Parse(operatorPrincipalID); err != nil {
			return nil, fmt.Errorf("operator principal id must be a UUID: %w", err)
		}
	}
	registry := opts.Registry
	if registry == nil {
		specPath, err := platform.MaterializePlatformSpecFile()
		if err != nil {
			return nil, err
		}
		registry, err = LoadRegistry(specPath)
		if err != nil {
			return nil, err
		}
	}
	handlers := map[string]MethodHandler{
		"rpc.unsubscribe": func(context.Context, Request) (any, error) {
			return map[string]any{"ok": true}, nil
		},
	}
	for name, handler := range opts.Handlers {
		clean := strings.TrimSpace(name)
		if clean == "" {
			return nil, errors.New("api handler method name is empty")
		}
		if _, ok := registry.Method(clean); !ok {
			return nil, fmt.Errorf("api handler %s is not in the canonical method catalog", clean)
		}
		if handler == nil {
			return nil, fmt.Errorf("api handler %s is nil", clean)
		}
		handlers[clean] = handler
	}
	handler := &Handler{
		registry:            registry,
		tokens:              tokenSet(opts.AuthTokens),
		operatorPrincipalID: operatorPrincipalID,
		handlers:            handlers,
		upgrader:            websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }},
		subs:                opts.Subscriptions.withDefaults(),
		workOwner:           opts.ProcessWorkOwner,
		verboseErrors:       opts.VerboseErrors,
	}
	if handler.subs != nil {
		handler.subs.workOwner = opts.ProcessWorkOwner
	}
	return handler, nil
}

func DefaultLoopbackAPITokenAllowedHost(host string) bool {
	host = strings.TrimSpace(strings.Trim(host, "[]"))
	if host == "" {
		return false
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.IsLoopback()
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL != nil && r.URL.Path == "/v1/rpc":
		h.handleRPC(w, r)
	case r.Method == http.MethodGet && r.URL != nil && r.URL.Path == "/v1/ws":
		h.handleWS(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) handleRPC(w http.ResponseWriter, r *http.Request) {
	correlationID := requestCorrelationID(r, nil)
	w.Header().Set("X-Correlation-ID", correlationID)
	token, failure := h.authorize(r)
	if failure != nil {
		writeAuthFailure(w, failure)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, durabledata.MaxRPCMessageBytes+1))
	if err != nil {
		writeRPC(w, rpcResponse{JSONRPC: jsonRPCVersion, ID: nil, Error: h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"reason": "read body failed"})}, h)
		return
	}
	if len(raw) > durabledata.MaxRPCMessageBytes {
		id, method := rpcBudgetIdentity(raw)
		writeRPC(w, h.rpcMessageBudgetResponse(id, correlationID, method, len(raw)), h)
		return
	}
	resp := h.dispatch(r.Context(), raw, transportHTTP, correlationID, actorTokenID(token))
	writeRPC(w, resp, h)
}

func (h *Handler) handleWS(w http.ResponseWriter, r *http.Request) {
	token, failure := h.authorize(r)
	if failure != nil {
		writeAuthFailure(w, failure)
		return
	}
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	session := newWebSocketSession(h, conn, r.Context(), requestCorrelationID(r, nil), actorTokenID(token))
	session.run()
}

func (h *Handler) dispatch(ctx context.Context, raw []byte, transport, fallbackCorrelationID, actorTokenID string) rpcResponse {
	ctx = worklifetime.WithProcess(ctx, h.workOwner)
	req, failure := h.prepareRequest(raw, transport, fallbackCorrelationID, actorTokenID)
	if failure != nil {
		return *failure
	}
	return h.dispatchPrepared(ctx, req)
}

func (h *Handler) prepareRequest(raw []byte, transport, fallbackCorrelationID, actorTokenID string) (Request, *rpcResponse) {
	req, id, correlationID, rpcErr := h.parseRequest(raw, fallbackCorrelationID)
	if rpcErr != nil {
		return Request{}, &rpcResponse{JSONRPC: jsonRPCVersion, ID: id, Error: rpcErr}
	}
	req.Transport = transport
	req.ActorTokenID = strings.TrimSpace(actorTokenID)
	req.OperatorPrincipalID = h.operatorPrincipalID
	req.RequestHash = requestBodyHash(req.Method, requestHashParams(req.Method, req.SemanticParams))
	if method, ok := h.registry.Method(req.Method); ok {
		if rpcErr := h.admitMethodTransport(req.Method, method, transport, correlationID); rpcErr != nil {
			return Request{}, &rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Error: rpcErr}
		}
		if rpcErr := validateParams(method, req.Params, req.CorrelationID); rpcErr != nil {
			if notice.reasons != nil {
				withForkUnpausedValidation(rpcErr)
			}
			return Request{}, &rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Error: rpcErr}
		}
	} else {
		return Request{}, &rpcResponse{
			JSONRPC: jsonRPCVersion,
			ID:      req.ID,
			Error:   h.standardError(codeMethodNotFound, "method not found", correlationID, map[string]any{"method": req.Method}),
		}
	}
	return req, nil
}

func withForkUnpausedValidation(err *rpcError) {
	data, _ := err.Data.(standardErrorData)
	if details, ok := data.Details.(map[string]any); ok {
		details["remediation"] = err.Message + "\n" + noRunPausedByFork
		details["reasons"] = []string{"unlisted"}
	}
}

func (h *Handler) admitMethodTransport(methodName string, method apispec.Method, transport, correlationID string) *rpcError {
	expected := runtimeMethodTransport(methodName, method)
	if strings.TrimSpace(transport) == expected {
		return nil
	}
	return h.standardError(codeMethodNotFound, "method not found", correlationID, map[string]any{
		"method":    strings.TrimSpace(methodName),
		"transport": strings.TrimSpace(transport),
	})
}

func runtimeMethodTransport(methodName string, method apispec.Method) string {
	if strings.TrimSpace(methodName) == "rpc.unsubscribe" || method.NotificationSchema != nil {
		return transportWebSocket
	}
	return transportHTTP
}

func (h *Handler) dispatchPrepared(ctx context.Context, req Request) rpcResponse {
	ctx, uses := beginRuntimeUseCollection(ctx)
	defer uses.done()
	handler := h.handlers[req.Method]
	if handler == nil {
		return rpcResponse{
			JSONRPC: jsonRPCVersion,
			ID:      req.ID,
			Error: h.applicationError(MethodUnavailableCode, req.CorrelationID, false, map[string]any{
				"method": req.Method,
			}),
		}
	}
	result, err := handler(ctx, req)
	return h.responseFromResult(req, result, err)
}

func (h *Handler) responseFromResult(req Request, result any, err error) rpcResponse {
	if err != nil {
		notice, _ := err.(*runForkReportedRefusal)
		if notice == nil {
			var appErr *ApplicationError
			if errors.As(err, &appErr) && appErr != nil {
				response := h.applicationError(appErr.Code, req.CorrelationID, appErr.Retryable, appErr.Details)
				if appErr.decisionTakeover && response.Code != codeInternalError {
					response.Message = runfork.DecisionTakeoverMessage
				}
				return rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Error: response}
			}
			var paramsErr *InvalidParamsError
			if errors.As(err, &paramsErr) && paramsErr != nil {
				return rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Error: invalidParams(req.CorrelationID, paramsErr.Details)}
			}
		}
		failure := runtimefailures.Normalize(err, "api", strings.TrimSpace(req.Method))
		h.logInternalFallback(req, failure, err)
		details := map[string]any{"failure": failure}
		if notice != nil && notice.remediation != "" {
			details["remediation"] = notice.remediation
			if req.Method == "run.fork" {
				details["reasons"] = notice.reasons
			}
		}
		return rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Error: h.standardError(codeInternalError, "internal error", req.CorrelationID, details)}
	}
	return rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Result: result}
}

func (h *Handler) logInternalFallback(req Request, failure runtimefailures.Envelope, cause error) {
	fields := []any{
		"method", strings.TrimSpace(req.Method),
		"correlation_id", strings.TrimSpace(req.CorrelationID),
		"transport", strings.TrimSpace(req.Transport),
		"request_hash", strings.TrimSpace(req.RequestHash),
		"failure", failure,
	}
	if req.ID != nil {
		fields = append(fields, "request_id", fmt.Sprint(req.ID))
	}
	fields = append(fields, safeRequestIdentifierFields(req.Params)...)
	if h.verboseErrors && failure.Class == runtimefailures.ClassInternalFailure &&
		(failure.Detail.Code == "unclassified_runtime_error" || failure.Detail.Code == "run_fork_failed" && req.Method == "run.fork") {
		fields = append(fields, "error_diagnostics", renderInternalFailureDiagnostics(cause))
	}
	diaglog.ProcessLog(diaglog.LevelError, "api", "json-rpc internal error", fields...)
}

func safeRequestIdentifierFields(params map[string]any) []any {
	if len(params) == 0 {
		return nil
	}
	fields := make([]any, 0, 16)
	for _, key := range []string{
		"run_id",
		"event_name",
		"event_id",
		"source_event_id",
		"bundle_hash",
		"agent_id",
		"session_id",
		"fork_id",
		"conversation_id",
		"turn_index",
	} {
		if value := safeRequestIdentifierValue(params[key]); value != "" {
			fields = append(fields, key, value)
		}
	}
	if payload := asStringMap(params["payload"]); payload != nil {
		if entityID := safeRequestIdentifierValue(payload["entity_id"]); entityID != "" {
			fields = append(fields, "entity_id", entityID)
		}
	}
	return fields
}

func safeRequestIdentifierValue(value any) string {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed)
	case json.Number:
		return strings.TrimSpace(typed.String())
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(typed), 'f', -1, 32)
	case int:
		return strconv.Itoa(typed)
	case int64:
		return strconv.FormatInt(typed, 10)
	case int32:
		return strconv.FormatInt(int64(typed), 10)
	case uint:
		return strconv.FormatUint(uint64(typed), 10)
	case uint64:
		return strconv.FormatUint(typed, 10)
	case uint32:
		return strconv.FormatUint(uint64(typed), 10)
	default:
		return ""
	}
}

type webSocketSession struct {
	handler               *Handler
	conn                  *websocket.Conn
	ctx                   context.Context
	cancel                context.CancelFunc
	out                   chan outboundMessage
	fallbackCorrelationID string
	actorTokenID          string
	mu                    sync.Mutex
	subs                  map[string]context.CancelFunc
}

func newWebSocketSession(handler *Handler, conn *websocket.Conn, parent context.Context, fallbackCorrelationID, actorTokenID string) *webSocketSession {
	ctx, cancel := context.WithCancel(parent)
	queueSize := defaultSubscriptionQueueSize
	if handler != nil && handler.subs != nil && handler.subs.queueSize > 0 {
		queueSize = handler.subs.queueSize
	}
	return &webSocketSession{
		handler:               handler,
		conn:                  conn,
		ctx:                   ctx,
		cancel:                cancel,
		out:                   make(chan outboundMessage, queueSize),
		fallbackCorrelationID: strings.TrimSpace(fallbackCorrelationID),
		actorTokenID:          strings.TrimSpace(actorTokenID),
		subs:                  map[string]context.CancelFunc{},
	}
}

func (s *webSocketSession) run() {
	if s == nil || s.handler == nil || s.handler.workOwner == nil {
		s.close()
		return
	}
	sessionLease, err := s.handler.workOwner.Begin(s.ctx)
	if err != nil {
		s.close()
		return
	}
	defer func() { _ = sessionLease.Done() }()
	stopRetirementClose := context.AfterFunc(sessionLease.Context(), s.close)
	defer stopRetirementClose()
	writeLease, err := s.handler.workOwner.Begin(sessionLease.Context())
	if err != nil {
		s.close()
		return
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() { _ = writeLease.Done() }()
		s.writeLoop()
	}()
	defer func() {
		s.cancel()
		s.cancelAllSubscriptions()
		_ = s.conn.Close()
		wg.Wait()
	}()
	s.conn.SetReadLimit(durabledata.MaxRPCMessageBytes + 1)
	for {
		_, raw, err := s.conn.ReadMessage()
		if err != nil {
			return
		}
		if len(raw) > durabledata.MaxRPCMessageBytes {
			id, method := rpcBudgetIdentity(raw)
			_ = s.enqueueWithClose(s.handler.rpcMessageBudgetResponse(id, s.fallbackCorrelationID, method, len(raw)), websocket.CloseMessageTooBig)
			return
		}
		if !s.handleRaw(raw) {
			return
		}
	}
}

func (s *webSocketSession) writeLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case msg := <-s.out:
			raw, err := canonicaljson.Encode(msg.value)
			if err != nil {
				s.close()
				return
			}
			if err := s.conn.WriteMessage(websocket.TextMessage, raw); err != nil {
				s.close()
				return
			}
			if msg.closeAfter {
				if msg.closeCode != 0 {
					_ = s.conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(msg.closeCode, "message budget exceeded"), time.Now().Add(time.Second))
				}
				s.close()
				return
			}
		}
	}
}

func (s *webSocketSession) handleRaw(raw []byte) bool {
	req, failure := s.handler.prepareRequest(raw, transportWebSocket, s.fallbackCorrelationID, s.actorTokenID)
	if failure != nil {
		return s.enqueue(*failure)
	}
	switch req.Method {
	case "health.subscribe", "event.subscribe", "run.subscribe_trace", "runtime.subscribe_logs", "mailbox.subscribe":
		if s.handler.subs == nil {
			return s.enqueue(s.handler.dispatchPrepared(s.ctx, req))
		}
		plan, err := s.handler.subs.prepare(s, req)
		resp := s.handler.responseFromResult(req, plan.Result, err)
		if !s.enqueue(resp) {
			if plan.Cancel != nil {
				plan.Cancel()
			}
			return false
		}
		if err == nil && plan.Start != nil {
			plan.Start()
		}
		return true
	case "rpc.unsubscribe":
		subscriptionID := stringParam(req.Params, "subscription_id")
		s.cancelSubscription(subscriptionID)
		return s.enqueue(rpcResponse{JSONRPC: jsonRPCVersion, ID: req.ID, Result: map[string]any{"ok": true}})
	default:
		return s.enqueue(s.handler.dispatchPrepared(s.ctx, req))
	}
}

func (s *webSocketSession) enqueue(msg any) bool {
	admitted, err := admitRPCMessage(msg)
	closeAfter := false
	closeCode := 0
	if err != nil {
		requestID := any(nil)
		if response, ok := msg.(rpcResponse); ok {
			requestID = response.ID
		} else {
			closeAfter = true
		}
		diaglog.ProcessLog(diaglog.LevelError, "api", "json-rpc websocket output admission failed",
			"correlation_id", s.fallbackCorrelationID, "error", err.Error(), "connection_closing", closeAfter)
		admitted = safeOutputFailureValue(requestID)
	}
	if raw, encodeErr := canonicaljson.Encode(admitted); encodeErr == nil && len(raw) > durabledata.MaxRPCMessageBytes {
		requestID := any(nil)
		if response, ok := msg.(rpcResponse); ok {
			requestID = response.ID
		}
		admitted, _ = admitRPCMessage(s.handler.rpcMessageBudgetResponse(requestID, s.fallbackCorrelationID, "unknown", len(raw)))
		closeAfter = true
		closeCode = websocket.CloseMessageTooBig
	}
	select {
	case <-s.ctx.Done():
		return false
	case s.out <- outboundMessage{value: admitted, closeAfter: closeAfter, closeCode: closeCode}:
		return true
	default:
		s.close()
		return false
	}
}

func (s *webSocketSession) enqueueWithClose(msg any, closeCode int) bool {
	admitted, err := admitRPCMessage(msg)
	if err != nil {
		admitted = safeOutputFailureValue(nil)
	}
	select {
	case <-s.ctx.Done():
		return false
	case s.out <- outboundMessage{value: admitted, closeAfter: true, closeCode: closeCode}:
		return true
	default:
		s.close()
		return false
	}
}

func (s *webSocketSession) close() {
	if s == nil {
		return
	}
	s.cancel()
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

func (s *webSocketSession) notify(subscriptionID string, result any) bool {
	return s.enqueue(rpcSubscriptionNotification{
		JSONRPC: jsonRPCVersion,
		Method:  "rpc.subscription",
		Params: rpcSubscriptionParams{
			Subscription: subscriptionID,
			Result:       result,
		},
	})
}

func (s *webSocketSession) registerSubscription(subscriptionID string, cancel context.CancelFunc) {
	if s == nil || cancel == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs[subscriptionID] = cancel
}

func (s *webSocketSession) cancelSubscription(subscriptionID string) {
	subscriptionID = strings.TrimSpace(subscriptionID)
	s.mu.Lock()
	cancel := s.subs[subscriptionID]
	delete(s.subs, subscriptionID)
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *webSocketSession) cancelAllSubscriptions() {
	s.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(s.subs))
	for subscriptionID, cancel := range s.subs {
		delete(s.subs, subscriptionID)
		cancels = append(cancels, cancel)
	}
	s.mu.Unlock()
	for _, cancel := range cancels {
		if cancel != nil {
			cancel()
		}
	}
}

func (h *Handler) parseRequest(raw []byte, fallbackCorrelationID string) (Request, any, string, *rpcError) {
	correlationID := strings.TrimSpace(fallbackCorrelationID)
	if correlationID == "" {
		correlationID = uuid.NewString()
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return Request{}, nil, correlationID, h.standardError(codeParseError, "parse error", correlationID, map[string]any{"reason": "empty request body"})
	}
	admitted, err := canonicaljson.Decode(raw)
	if err != nil {
		if canonicaljson.IsAdmissionError(err) {
			return Request{}, nil, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"error": err.Error()})
		}
		return Request{}, nil, correlationID, h.standardError(codeParseError, "parse error", correlationID, map[string]any{"error": err.Error()})
	}
	object, ok := admitted.ObjectMap()
	if !ok {
		return Request{}, nil, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"reason": "request must be an object"})
	}
	var req rpcRequest
	if err := canonicaljson.ValueInto(admitted, &req); err != nil {
		return Request{}, nil, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"error": err.Error()})
	}
	_, hasID := object["id"]
	if !hasID {
		return Request{}, nil, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"reason": "id is required"})
	}
	if strings.TrimSpace(req.JSONRPC) != jsonRPCVersion {
		return Request{}, req.ID, requestCorrelationID(nil, req.ID, correlationID), h.standardError(codeInvalidRequest, "invalid request", requestCorrelationID(nil, req.ID, correlationID), map[string]any{"reason": "jsonrpc must be 2.0"})
	}
	if !validJSONRPCID(req.ID) {
		correlationID = requestCorrelationID(nil, req.ID, correlationID)
		return Request{}, req.ID, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"reason": "id must be a string, number, or null"})
	}
	correlationID = requestCorrelationID(nil, req.ID, correlationID)
	method := strings.TrimSpace(req.Method)
	if method == "" {
		return Request{}, req.ID, correlationID, h.standardError(codeInvalidRequest, "invalid request", correlationID, map[string]any{"reason": "method is required"})
	}
	paramsValue := semanticvalue.EmptyObject()
	if value, exists := object["params"]; exists && value.Kind() != semanticvalue.KindNull {
		paramsValue = value
	}
	params, rpcErr := decodeParams(paramsValue, correlationID)
	if rpcErr != nil {
		return Request{}, req.ID, correlationID, rpcErr
	}
	return Request{
		ID:             req.ID,
		Method:         method,
		Params:         params,
		SemanticParams: paramsValue,
		CorrelationID:  correlationID,
	}, req.ID, correlationID, nil
}

func decodeParams(value semanticvalue.Value, correlationID string) (map[string]any, *rpcError) {
	params, ok := value.Interface().(map[string]any)
	if !ok {
		return nil, &rpcError{
			Code:    codeInvalidParams,
			Message: "invalid params",
			Data:    standardErrorData{CorrelationID: correlationID, Details: map[string]any{"reason": "params must be an object"}},
		}
	}
	return params, nil
}

func validJSONRPCID(id any) bool {
	switch id.(type) {
	case nil, string, float64, json.Number:
		return true
	default:
		return false
	}
}

var opaqueIDPattern = regexp.MustCompile(`^[A-Za-z0-9_:.-]+$`)

func validateParams(method apispec.Method, params map[string]any, correlationID string) *rpcError {
	if params == nil {
		params = map[string]any{}
	}
	declared := make(map[string]apispec.ContentDescriptor, len(method.Params))
	for _, descriptor := range method.Params {
		declared[descriptor.Name] = descriptor
		value, exists := params[descriptor.Name]
		if descriptor.Required && (!exists || isEmptyParam(value)) {
			return invalidParams(correlationID, map[string]any{
				"field":  descriptor.Name,
				"reason": "required parameter is missing",
			})
		}
		if exists && !isEmptyParam(value) {
			if reason := validateParamValue(descriptor, value); reason != "" {
				return invalidParams(correlationID, map[string]any{
					"field":  descriptor.Name,
					"reason": reason,
				})
			}
		}
	}
	for name := range params {
		if _, ok := declared[name]; !ok {
			return invalidParams(correlationID, map[string]any{
				"field":  name,
				"reason": "unknown parameter",
			})
		}
	}
	return nil
}

func validateParamValue(descriptor apispec.ContentDescriptor, value any) string {
	schema := asStringMap(descriptor.Schema)
	ref, _ := schema["$ref"].(string)
	switch ref {
	case "#/components/schemas/OpaqueId":
		text, ok := value.(string)
		if !ok {
			return "must be a string"
		}
		if strings.TrimSpace(text) == "" {
			return "must not be empty"
		}
		if len(text) > 256 {
			return "must be at most 256 characters"
		}
		if !opaqueIDPattern.MatchString(text) {
			return "must match OpaqueId pattern"
		}
		return ""
	}
	if typ, _ := schema["type"].(string); typ != "" {
		switch typ {
		case "string":
			if _, ok := value.(string); !ok {
				return "must be a string"
			}
		case "object":
			if _, ok := value.(map[string]any); !ok {
				return "must be an object"
			}
		case "array":
			if _, ok := value.([]any); !ok {
				return "must be an array"
			}
		case "boolean":
			if _, ok := value.(bool); !ok {
				return "must be a boolean"
			}
		case "number", "integer":
			if !isJSONNumber(value) {
				return "must be a number"
			}
			if typ == "integer" && !isJSONInteger(value) {
				return "must be an integer"
			}
		}
	}
	return ""
}

func isJSONNumber(value any) bool {
	return runtimesharedjson.IsNumeric(value)
}

func isJSONInteger(value any) bool {
	return runtimesharedjson.IsInteger(value)
}

func invalidParams(correlationID string, details any) *rpcError {
	return &rpcError{
		Code:    codeInvalidParams,
		Message: "invalid params",
		Data:    standardErrorData{CorrelationID: correlationID, Details: details},
	}
}

func isEmptyParam(value any) bool {
	switch typed := value.(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(typed) == ""
	default:
		return false
	}
}

func asStringMap(value any) map[string]any {
	switch typed := value.(type) {
	case map[string]any:
		return typed
	case map[interface{}]interface{}:
		out := make(map[string]any, len(typed))
		for key, value := range typed {
			out[fmt.Sprint(key)] = value
		}
		return out
	default:
		return nil
	}
}

func (h *Handler) standardError(code int, message, correlationID string, details any) *rpcError {
	return &rpcError{
		Code:    code,
		Message: message,
		Data: standardErrorData{
			CorrelationID: strings.TrimSpace(correlationID),
			Details:       details,
		},
	}
}

func (h *Handler) applicationError(code, correlationID string, retryable bool, details any) *rpcError {
	numeric, ok := h.registry.ApplicationErrorCode(code)
	if !ok {
		return h.standardError(codeInternalError, "internal error", correlationID, map[string]any{"missing_application_error": code})
	}
	return &rpcError{
		Code:    numeric,
		Message: applicationErrorMessage(code),
		Data: applicationErrorData{
			Code:          code,
			Details:       details,
			Retryable:     retryable,
			CorrelationID: correlationID,
		},
	}
}

func applicationErrorMessage(code string) string { return "Application error: " + code }

type authFailure struct {
	status  int
	message string
}

func (h *Handler) authorize(r *http.Request) (string, *authFailure) {
	if len(h.tokens) == 0 {
		return "", &authFailure{status: http.StatusServiceUnavailable, message: "v1 API auth is not configured"}
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if authz == "" {
		return "", &authFailure{status: http.StatusUnauthorized, message: "missing authorization bearer token"}
	}
	const prefix = "bearer "
	if !strings.HasPrefix(strings.ToLower(authz), prefix) {
		return "", &authFailure{status: http.StatusUnauthorized, message: "invalid authorization header"}
	}
	token := strings.TrimSpace(authz[len(prefix):])
	if _, ok := h.tokens[token]; !ok {
		return "", &authFailure{status: http.StatusUnauthorized, message: "invalid bearer token"}
	}
	return token, nil
}

func writeAuthFailure(w http.ResponseWriter, failure *authFailure) {
	if failure == nil {
		return
	}
	if failure.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer realm="swarm-api"`)
	}
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(failure.status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": failure.message})
}

func writeRPC(w http.ResponseWriter, resp rpcResponse, handlers ...*Handler) {
	value, err := admitRPCMessage(resp)
	if err != nil {
		diaglog.ProcessLog(diaglog.LevelError, "api", "json-rpc http output admission failed", "error", err.Error())
		value = safeOutputFailureValue(resp.ID)
	}
	raw, err := canonicaljson.Encode(value)
	if err != nil {
		raw = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"internal error"}}`)
	}
	if len(raw) > durabledata.MaxRPCMessageBytes {
		if len(handlers) > 0 && handlers[0] != nil {
			value, _ = admitRPCMessage(handlers[0].rpcMessageBudgetResponse(resp.ID, "", "unknown", len(raw)))
			raw, _ = canonicaljson.Encode(value)
		} else {
			raw, _ = canonicaljson.Encode(safeOutputFailureValue(resp.ID))
		}
	}
	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (h *Handler) rpcMessageBudgetResponse(id any, correlationID, method string, observed int) rpcResponse {
	method = strings.TrimSpace(method)
	if method == "" {
		method = "unknown"
	}
	return rpcResponse{JSONRPC: jsonRPCVersion, ID: id, Error: h.applicationError("MESSAGE_BUDGET_EXCEEDED", correlationID, false, map[string]any{
		"boundary": "rpc_message", "method": method, "limit_bytes": durabledata.MaxRPCMessageBytes,
		"observed_bytes": observed, "receipt_created": false,
	})}
}

func rpcBudgetIdentity(raw []byte) (any, string) {
	admitted, err := canonicaljson.Decode(raw)
	if err != nil {
		return nil, "unknown"
	}
	object, ok := admitted.ObjectMap()
	if !ok {
		return nil, "unknown"
	}
	id := any(nil)
	if value, exists := object["id"]; exists {
		candidate := value.Interface()
		if validJSONRPCID(candidate) {
			id = candidate
		}
	}
	method := "unknown"
	if value, exists := object["method"]; exists {
		if candidate, ok := value.String(); ok && strings.TrimSpace(candidate) != "" {
			method = strings.TrimSpace(candidate)
		}
	}
	return id, method
}

func admitRPCMessage(message any) (semanticvalue.Value, error) {
	switch typed := message.(type) {
	case rpcResponse:
		return rpcResponseValue(typed)
	case rpcSubscriptionNotification:
		result, err := admitProgrammaticResult(typed.Params.Result)
		if err != nil {
			return semanticvalue.Value{}, err
		}
		subscription, err := semanticvalue.String(typed.Params.Subscription)
		if err != nil {
			return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC subscription id: %w", err)
		}
		version, err := semanticvalue.String(typed.JSONRPC)
		if err != nil {
			return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC notification version: %w", err)
		}
		method, err := semanticvalue.String(typed.Method)
		if err != nil {
			return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC notification method: %w", err)
		}
		params, err := semanticvalue.ObjectFromMap(map[string]semanticvalue.Value{
			"subscription": subscription,
			"result":       result,
		})
		if err != nil {
			return semanticvalue.Value{}, err
		}
		return semanticvalue.ObjectFromMap(map[string]semanticvalue.Value{
			"jsonrpc": version,
			"method":  method,
			"params":  params,
		})
	default:
		return canonicaljson.FromGo(message)
	}
}

func rpcResponseValue(response rpcResponse) (semanticvalue.Value, error) {
	id, err := canonicaljson.FromGo(response.ID)
	if err != nil {
		return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC response id: %w", err)
	}
	version, err := semanticvalue.String(response.JSONRPC)
	if err != nil {
		return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC response version: %w", err)
	}
	fields := map[string]semanticvalue.Value{
		"jsonrpc": version,
		"id":      id,
	}
	if response.Error != nil {
		failure, err := canonicaljson.FromGo(response.Error)
		if err != nil {
			return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC error: %w", err)
		}
		fields["error"] = failure
	} else {
		result, err := admitProgrammaticResult(response.Result)
		if err != nil {
			return semanticvalue.Value{}, fmt.Errorf("admit JSON-RPC result: %w", err)
		}
		fields["result"] = result
	}
	return semanticvalue.ObjectFromMap(fields)
}

func admitProgrammaticResult(result any) (semanticvalue.Value, error) {
	if value, ok := result.(semanticvalue.Value); ok {
		return value, nil
	}
	return canonicaljson.FromGo(result)
}

func safeOutputFailureValue(id any) semanticvalue.Value {
	safeID, err := canonicaljson.FromGo(id)
	if err != nil {
		safeID = semanticvalue.Null()
	}
	failureErr := runtimefailures.New(
		runtimefailures.ClassInternalFailure,
		"typed_read_result_marshal_failed",
		"api",
		"serialize_json_rpc",
		map[string]any{"reason": "programmatic result is outside the admitted semantic value domain"},
	)
	failure := runtimefailures.Normalize(failureErr, "api", "serialize_json_rpc")
	value, err := rpcResponseValue(rpcResponse{
		JSONRPC: jsonRPCVersion,
		ID:      safeID.Interface(),
		Error: &rpcError{
			Code: codeInternalError, Message: "internal error",
			Data: standardErrorData{Details: map[string]any{"failure": failure}},
		},
	})
	if err != nil {
		return semanticvalue.MustObject(map[string]semanticvalue.Value{
			"jsonrpc": semanticvalue.MustString(jsonRPCVersion),
			"id":      semanticvalue.Null(),
			"error": semanticvalue.MustObject(map[string]semanticvalue.Value{
				"code":    mustSemanticNumber(codeInternalError),
				"message": semanticvalue.MustString("internal error"),
			}),
		})
	}
	return value
}

func mustSemanticNumber(value int) semanticvalue.Value {
	out, err := semanticvalue.Number(float64(value))
	if err != nil {
		panic(err)
	}
	return out
}

func requestCorrelationID(r *http.Request, id any, fallback ...string) string {
	if r != nil {
		for _, header := range []string{"X-Correlation-ID", "X-Request-ID"} {
			if value := strings.TrimSpace(r.Header.Get(header)); value != "" {
				return value
			}
		}
	}
	switch typed := id.(type) {
	case string:
		if strings.TrimSpace(typed) != "" {
			return strings.TrimSpace(typed)
		}
	case json.Number:
		if strings.TrimSpace(typed.String()) != "" {
			return strings.TrimSpace(typed.String())
		}
	case float64:
		return fmt.Sprintf("%v", typed)
	}
	for _, value := range fallback {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return uuid.NewString()
}

func tokenSet(tokens []string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, token := range tokens {
		if token = strings.TrimSpace(token); token != "" {
			out[token] = struct{}{}
		}
	}
	return out
}

func actorTokenID(token string) string {
	token = strings.TrimSpace(token)
	if token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func requestBodyHash(method string, params semanticvalue.Value) string {
	methodValue, err := semanticvalue.String(strings.TrimSpace(method))
	if err != nil {
		methodValue = semanticvalue.Null()
	}
	body, err := semanticvalue.ObjectFromMap(map[string]semanticvalue.Value{
		"method": methodValue,
		"params": params,
	})
	if err != nil {
		body = methodValue
	}
	raw, err := canonicaljson.Encode(body)
	if err != nil {
		raw = []byte(strings.TrimSpace(method))
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func requestHashParams(method string, params semanticvalue.Value) semanticvalue.Value {
	switch strings.TrimSpace(method) {
	case "channel.onboarding_start", "channel.onboarding_retry":
		if _, present := params.Lookup("provider_credential"); !present {
			return params
		}
		redacted, err := params.With("provider_credential", semanticvalue.MustString("credential-present"))
		if err == nil {
			return redacted
		}
	}
	return params
}
