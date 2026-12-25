package telegramapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// Double implements the Telegram API operations used by connected-channel
// onboarding and records every externally visible effect.
type Double struct {
	mu                            sync.Mutex
	callbackURL                   string
	signingSecret                 string
	registrations                 map[string]registration
	resourceIDs                   map[string]int64
	commands                      map[string][]map[string]any
	launchers                     map[string]string
	commandWrites                 []map[string]any
	commandReadbacks              int
	commandReadbackFailures       int
	registrationRequests          []map[string]any
	deliveries                    []map[string]any
	edits                         []map[string]any
	acknowledgments               []map[string]any
	rejectNextCredential          bool
	loseNextRegistrationResponse  bool
	loseNextDeliveryResponse      bool
	loseNextEditResponse          bool
	loseNextAckResponse           bool
	loseNextCommandWriteResponse  bool
	failCommandReadbackAfterWrite bool
	registrationResponseBarrier   *responseBarrier
	deliveryResponseBarrier       *responseBarrier
	refuseDelivery                func(map[string]any) bool
	refuseStatus                  int
	editResponseBarrier           *responseBarrier
	ackResponseBarrier            *responseBarrier
	delayedLostEdit               *responseBarrier
	commandApplyBarrier           *responseBarrier
	updates                       map[string][]map[string]any
}

type registration struct {
	callbackURL   string
	signingSecret string
}

// Caller holds mu. Rotated/aliased credentials address the same bot's settings;
// SetResourceID is the explicit way to model a genuinely different physical bot.
func (p *Double) physicalResourceKey(credential string) string {
	id := p.resourceIDs[strings.TrimSpace(credential)]
	if id == 0 {
		id = 420079
	}
	return fmt.Sprint(id)
}

type responseBarrier struct {
	arrived chan struct{}
	release chan struct{}
	once    sync.Once
	match   func(map[string]any) bool
	message chan int
}

func (p *Double) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	credential := credentialFromPath(request.URL.Path)
	p.mu.Lock()
	physical := p.physicalResourceKey(credential)
	p.mu.Unlock()
	switch {
	case strings.HasSuffix(request.URL.Path, "/getMe"):
		p.serveIdentity(w, request, credential)
	case strings.HasSuffix(request.URL.Path, "/getUpdates"):
		p.serveUpdates(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/setMyCommands"):
		p.serveCommandWrite(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/getMyCommands"):
		p.serveCommandRead(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/getChatMenuButton"):
		p.serveLauncherRead(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/setWebhook"):
		p.serveRegistrationWrite(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/getWebhookInfo"):
		p.serveRegistrationRead(w, request, physical)
	case strings.HasSuffix(request.URL.Path, "/sendMessage"):
		p.serveDelivery(w, request)
	case strings.HasSuffix(request.URL.Path, "/editMessageText"):
		p.serveEdit(w, request)
	case strings.HasSuffix(request.URL.Path, "/answerCallbackQuery"):
		p.serveAcknowledgment(w, request)
	default:
		http.Error(w, `{"ok":false}`, http.StatusNotFound)
	}
}

// QueueUpdate supplies a provider update; getUpdates retains it until the
// consumer confirms its exact update_id with a greater offset.
func (p *Double) QueueUpdate(credential string, update map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.updates == nil {
		p.updates = make(map[string][]map[string]any)
	}
	key := p.physicalResourceKey(credential)
	p.updates[key] = append(p.updates[key], update)
}

func (p *Double) serveUpdates(w http.ResponseWriter, request *http.Request, physical string) {
	offset, err := strconv.ParseInt(request.URL.Query().Get("offset"), 10, 64)
	if err != nil {
		http.Error(w, "invalid update offset", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	if p.updates == nil {
		p.updates = make(map[string][]map[string]any)
	}
	retained := make([]map[string]any, 0)
	for _, update := range p.updates[physical] {
		id, err := strconv.ParseInt(fmt.Sprint(update["update_id"]), 10, 64)
		if err == nil && id >= offset {
			retained = append(retained, update)
		}
	}
	p.updates[physical] = retained
	p.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": retained})
}

func (p *Double) serveIdentity(w http.ResponseWriter, request *http.Request, credential string) {
	p.mu.Lock()
	reject := p.rejectNextCredential
	p.rejectNextCredential = false
	resourceID := p.resourceIDs[credential]
	p.mu.Unlock()
	if reject {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"ok":false,"error_code":401,"description":"Unauthorized"}`))
		return
	}
	if resourceID == 0 {
		resourceID = 420079
	}
	_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"id":%d,"username":"SwarmTestBot"}}`, resourceID)
}

func (p *Double) serveCommandWrite(w http.ResponseWriter, request *http.Request, physical string) {
	var payload struct {
		Scope        map[string]any   `json:"scope"`
		LanguageCode string           `json:"language_code"`
		Commands     []map[string]any `json:"commands"`
	}
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	key, err := commandScopeKey(physical, payload.Scope, payload.LanguageCode)
	if err != nil || len(payload.Commands) > 100 {
		http.Error(w, "invalid command scope", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	barrier := p.commandApplyBarrier
	p.commandApplyBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		close(barrier.arrived)
		<-barrier.release
	}
	p.mu.Lock()
	if p.commands == nil {
		p.commands = map[string][]map[string]any{}
	}
	p.commands[key] = payload.Commands
	p.commandWrites = append(p.commandWrites, map[string]any{"scope": payload.Scope, "commands": payload.Commands, "language_code": payload.LanguageCode})
	loseResponse := p.loseNextCommandWriteResponse
	p.loseNextCommandWriteResponse = false
	p.mu.Unlock()
	if loseResponse {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "provider response-loss injection requires HTTP hijacking", http.StatusInternalServerError)
			return
		}
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close()
		}
		return
	}
	_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
}

func (p *Double) serveCommandRead(w http.ResponseWriter, request *http.Request, physical string) {
	var payload struct {
		Scope        map[string]any `json:"scope"`
		LanguageCode string         `json:"language_code"`
	}
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	key, err := commandScopeKey(physical, payload.Scope, payload.LanguageCode)
	if err != nil {
		http.Error(w, "invalid command scope", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	commands := append([]map[string]any(nil), p.commands[key]...)
	p.commandReadbacks++
	failReadback := p.failCommandReadbackAfterWrite && len(p.commandWrites) > 0
	if failReadback {
		p.commandReadbackFailures++
	}
	p.mu.Unlock()
	if failReadback {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"ok":false,"description":"readback unavailable"}`))
		return
	}
	if commands == nil {
		commands = []map[string]any{}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": commands})
}

func (p *Double) serveLauncherRead(w http.ResponseWriter, request *http.Request, physical string) {
	var payload map[string]any
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	chat := ""
	if raw, supplied := payload["chat_id"]; supplied {
		chat = fmt.Sprint(raw)
	}
	p.mu.Lock()
	launcher := p.launchers[physical+":"+chat]
	p.mu.Unlock()
	if launcher == "" {
		launcher = "default"
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"type": launcher}})
}

func (p *Double) serveRegistrationWrite(w http.ResponseWriter, request *http.Request, physical string) {
	var payload map[string]any
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	p.callbackURL = strings.TrimSpace(fmt.Sprint(payload["url"]))
	p.signingSecret = strings.TrimSpace(fmt.Sprint(payload["secret_token"]))
	if p.registrations == nil {
		p.registrations = map[string]registration{}
	}
	p.registrations[physical] = registration{callbackURL: p.callbackURL, signingSecret: p.signingSecret}
	p.registrationRequests = append(p.registrationRequests, clonePayload(payload))
	loseResponse := p.loseNextRegistrationResponse
	p.loseNextRegistrationResponse = false
	barrier := p.registrationResponseBarrier
	p.registrationResponseBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		close(barrier.arrived)
		<-barrier.release
	}
	if loseResponse {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "provider response-loss injection requires HTTP hijacking", http.StatusInternalServerError)
			return
		}
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close()
		}
		return
	}
	_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
}

func (p *Double) serveRegistrationRead(w http.ResponseWriter, request *http.Request, physical string) {
	p.mu.Lock()
	callbackURL := p.registrations[physical].callbackURL
	p.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"url": callbackURL}})
}

func (p *Double) serveDelivery(w http.ResponseWriter, request *http.Request) {
	var payload map[string]any
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	p.deliveries = append(p.deliveries, clonePayload(payload))
	messageID := len(p.deliveries)
	loseResponse := p.loseNextDeliveryResponse
	p.loseNextDeliveryResponse = false
	refused, status := p.refuseDelivery != nil && p.refuseDelivery(payload), p.refuseStatus
	barrier := p.deliveryResponseBarrier
	if barrier != nil && barrier.match == nil {
		p.deliveryResponseBarrier = nil
	}
	p.mu.Unlock()
	if barrier != nil && barrier.match != nil {
		if barrier.match(payload) {
			p.mu.Lock()
			if p.deliveryResponseBarrier == barrier {
				p.deliveryResponseBarrier = nil
			} else {
				barrier = nil
			}
			p.mu.Unlock()
		} else {
			barrier = nil
		}
	}
	if barrier != nil {
		if barrier.message != nil {
			barrier.message <- messageID
		}
		close(barrier.arrived)
		<-barrier.release
	}
	if loseResponse || refused && status == 0 {
		loseProviderResponse(w)
		return
	}
	if refused {
		http.Error(w, "private provider text", status)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": messageID}})
}

func (p *Double) serveEdit(w http.ResponseWriter, request *http.Request) {
	var payload map[string]any
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	messageID, ok := payload["message_id"].(float64)
	p.mu.Lock()
	if !ok || messageID < 1 || int(messageID) > len(p.deliveries) ||
		payload["chat_id"] != p.deliveries[int(messageID)-1]["chat_id"] {
		p.mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"ok":false,"description":"message not found"}`))
		return
	}
	delayed := p.delayedLostEdit
	p.delayedLostEdit = nil
	if delayed != nil {
		p.mu.Unlock()
		loseProviderResponse(w)
		close(delayed.arrived)
		<-delayed.release
		p.mu.Lock()
		p.edits = append(p.edits, clonePayload(payload))
		p.mu.Unlock()
		return
	}
	p.edits = append(p.edits, clonePayload(payload))
	loseResponse := p.loseNextEditResponse
	p.loseNextEditResponse = false
	barrier := p.editResponseBarrier
	p.editResponseBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		close(barrier.arrived)
		<-barrier.release
	}
	if loseResponse {
		loseProviderResponse(w)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"message_id": int(messageID)}})
}

func (p *Double) serveAcknowledgment(w http.ResponseWriter, request *http.Request) {
	var payload map[string]any
	if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if payload["callback_query_id"] == nil {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"ok":false,"description":"callback query required"}`))
		return
	}
	p.mu.Lock()
	p.acknowledgments = append(p.acknowledgments, clonePayload(payload))
	loseResponse := p.loseNextAckResponse
	p.loseNextAckResponse = false
	barrier := p.ackResponseBarrier
	p.ackResponseBarrier = nil
	p.mu.Unlock()
	if barrier != nil {
		close(barrier.arrived)
		<-barrier.release
	}
	if loseResponse {
		loseProviderResponse(w)
		return
	}
	_, _ = w.Write([]byte(`{"ok":true,"result":true}`))
}

func loseProviderResponse(w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "provider response-loss injection requires HTTP hijacking", http.StatusInternalServerError)
		return
	}
	connection, _, err := hijacker.Hijack()
	if err == nil {
		_ = connection.Close()
	}
}

func commandScopeKey(credential string, scope map[string]any, language string) (string, error) {
	if scope == nil {
		return "", fmt.Errorf("command scope is required")
	}
	typeName, ok := scope["type"].(string)
	if !ok || (typeName != "chat" && typeName != "chat_member") {
		return "", fmt.Errorf("unsupported command scope")
	}
	chat, ok := scope["chat_id"].(string)
	if !ok || chat == "" {
		return "", fmt.Errorf("command chat is required")
	}
	member := ""
	if typeName == "chat_member" {
		member, ok = scope["user_id"].(string)
		if !ok || member == "" {
			return "", fmt.Errorf("command member is required")
		}
	}
	return credential + "\x00" + typeName + "\x00" + chat + "\x00" + member + "\x00" + language, nil
}

func (p *Double) CommandWrites() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]map[string]any, len(p.commandWrites))
	for index, write := range p.commandWrites {
		out[index] = clonePayload(write)
	}
	return out
}

func (p *Double) CommandReadbackCounts() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.commandReadbacks, p.commandReadbackFailures
}

func (p *Double) LoseNextCommandWriteAcknowledgment() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNextCommandWriteResponse = true
}

func (p *Double) FailCommandReadbackAfterWrite() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failCommandReadbackAfterWrite = true
}

func (p *Double) PauseNextCommandApply() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.commandApplyBarrier = barrier
	return barrier.arrived, barrier.releaseResponse
}

func (p *Double) SeedCommands(credential string, scope map[string]any, language string, commands []map[string]any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	key, err := commandScopeKey(p.physicalResourceKey(credential), scope, language)
	if err != nil {
		return err
	}
	if p.commands == nil {
		p.commands = map[string][]map[string]any{}
	}
	p.commands[key] = append([]map[string]any(nil), commands...)
	return nil
}

func (p *Double) SeedLauncher(credential, chat, launcher string) error {
	if credential == "" || (launcher != "commands" && launcher != "default" && launcher != "web_app") {
		return fmt.Errorf("invalid launcher fixture")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.launchers == nil {
		p.launchers = map[string]string{}
	}
	p.launchers[p.physicalResourceKey(credential)+":"+chat] = launcher
	return nil
}

// SetResourceID makes one credential represent a distinct provider resource.
func (p *Double) SetResourceID(credential string, resourceID int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.resourceIDs == nil {
		p.resourceIDs = map[string]int64{}
	}
	p.resourceIDs[strings.TrimSpace(credential)] = resourceID
}

// RegistrationForCredential returns the current provider registration for one
// exact credential and the total number of registration effects.
func (p *Double) RegistrationForCredential(credential string) (string, string, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	current := p.registrations[p.physicalResourceKey(credential)]
	return current.callbackURL, current.signingSecret, len(p.registrationRequests)
}

func (p *Double) Registration() (string, string, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.callbackURL, p.signingSecret, len(p.registrationRequests)
}

// ActiveRegistrationCount counts physical resources, not registration writes.
func (p *Double) ActiveRegistrationCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	for _, current := range p.registrations {
		if current.callbackURL != "" {
			count++
		}
	}
	return count
}

func (p *Double) Delivery(index int) map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	if index < 0 || index >= len(p.deliveries) {
		return nil
	}
	return clonePayload(p.deliveries[index])
}

func (p *Double) Edits() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]map[string]any, len(p.edits))
	for index, edit := range p.edits {
		out[index] = clonePayload(edit)
	}
	return out
}

func (p *Double) Acknowledgments() []map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]map[string]any, len(p.acknowledgments))
	for index, ack := range p.acknowledgments {
		out[index] = clonePayload(ack)
	}
	return out
}

func (p *Double) LoseNextEditAcknowledgment() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNextEditResponse = true
}

func (p *Double) LoseNextDeliveryAcknowledgment() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNextDeliveryResponse = true
}

func (p *Double) LoseNextCallbackAcknowledgment() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNextAckResponse = true
}

func (p *Double) PauseNextCallbackResponse() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.ackResponseBarrier = barrier
	return barrier.arrived, barrier.releaseResponse
}

func (p *Double) PauseNextEditResponse() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.editResponseBarrier = barrier
	return barrier.arrived, barrier.releaseResponse
}

// LoseNextEditAcknowledgmentBeforeApply models a lost connection with the
// provider still owning a write that may apply after a successor has progressed.
func (p *Double) LoseNextEditAcknowledgmentBeforeApply() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.delayedLostEdit = barrier
	return barrier.arrived, barrier.releaseResponse
}

func (p *Double) Confirmation(index int) map[string]any {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, delivery := range p.deliveries {
		text, _ := delivery["text"].(string)
		if !strings.HasPrefix(text, "Swarm channel connected.") {
			continue
		}
		if index == 0 {
			return clonePayload(delivery)
		}
		index--
	}
	return nil
}

func (p *Double) OnboardingCounts() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	confirmations := 0
	for _, delivery := range p.deliveries {
		text, _ := delivery["text"].(string)
		if strings.HasPrefix(text, "Swarm channel connected.") {
			confirmations++
		}
	}
	return len(p.registrationRequests), confirmations
}

func (p *Double) Counts() (int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.registrationRequests), len(p.deliveries)
}

func (p *Double) RejectNextCredentialPreflight() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rejectNextCredential = true
}

func (p *Double) LoseNextRegistrationAcknowledgment() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.loseNextRegistrationResponse = true
}

func (p *Double) PauseNextRegistrationResponse() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.registrationResponseBarrier = barrier
	return barrier.arrived, barrier.releaseResponse
}

func (p *Double) PauseNextDeliveryResponse() (<-chan struct{}, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	p.deliveryResponseBarrier = barrier
	return barrier.arrived, barrier.releaseResponse
}

// AnswerDeliveriesMatching answers these messages with the HTTP status after it
// has them. Status 0 drops the connection.
func (p *Double) AnswerDeliveriesMatching(match func(map[string]any) bool, status int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.refuseDelivery, p.refuseStatus = match, status
}

func (p *Double) PauseDeliveryResponseMatching(match func(map[string]any) bool) (<-chan int, func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	barrier := newResponseBarrier()
	barrier.match = match
	barrier.message = make(chan int, 1)
	p.deliveryResponseBarrier = barrier
	return barrier.message, barrier.releaseResponse
}

func newResponseBarrier() *responseBarrier {
	return &responseBarrier{arrived: make(chan struct{}), release: make(chan struct{})}
}

func (b *responseBarrier) releaseResponse() {
	if b == nil {
		return
	}
	b.once.Do(func() { close(b.release) })
}

func clonePayload(payload map[string]any) map[string]any {
	cloned := make(map[string]any, len(payload))
	for key, value := range payload {
		cloned[key] = value
	}
	return cloned
}

func credentialFromPath(path string) string {
	return strings.SplitN(strings.TrimPrefix(path, "/bot"), "/", 2)[0]
}
