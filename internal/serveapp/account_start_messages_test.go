//go:build linux || darwin

package serveapp

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/llmapi"
	"github.com/division-sh/swarm/tests/support/testutil/whatsappfixture"
)

// Invariant: what customers write from before the login of a start until after it
// is ready is answered once, each customer's in their order, and the first start
// works; both stores.
func TestMessagesWrittenWhileServerDownBothStores(t *testing.T) {
	for _, required := range servedparity.RequiredBackends {
		backend := "sqlite"
		if required == servedparity.BackendExplicitPostgres {
			backend = "postgres"
		}
		for _, mode := range []string{"stopped", "killed", "changed_files", "live_fork", "owed_reply",
			"stopped_while_starting", "refused_start", "approval", "named_in_changed_files", "named_after_connecting"} {
			t.Run(backend+"/"+mode, func(t *testing.T) { proveMessagesWrittenWhileServerDown(t, backend, mode) })
		}
		t.Run(backend+"/account_of_no_flow", func(t *testing.T) { proveStartCountsForAccountOfNoFlow(t, backend) })
		t.Run(backend+"/older_message_first", func(t *testing.T) { proveOlderMessageIsAnsweredFirst(t, backend) })
	}
}

func proveMessagesWrittenWhileServerDown(t *testing.T, backend, mode string) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	source := t.TempDir()
	if mode == "approval" {
		source = whatsAppReviewSource(t, opts.SourceRoot)
	} else if err := os.CopyFS(source, os.DirFS(opts.SourceRoot)); err != nil {
		t.Fatal(err)
	}
	opts.SourceRoot = source
	// The files name the account before it is connected; in named_after_connecting only afterwards.
	named, prompt, policy := strings.HasPrefix(mode, "named_"), filepath.Join(source, "prompts", "listener.md"), filepath.Join(source, "policy.yaml")
	if named {
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "schema.yaml"), "stages: []\ninputs: [inbound.whatsapp.message]\noutputs: [inbound.whatsapp.message]\n")
	}
	if mode == "named_in_changed_files" {
		addWhatsAppListener(t, opts, prompt)
	} else if mode == "named_after_connecting" {
		writeWorkflowValidationFixtureFile(t, policy, fmt.Sprintf("operator_account: '+%d'\n", otherWhatsAppAccount))
	}
	var account channelonboarding.Operation
	var operator whatsAppCustomer
	if mode == "approval" {
		operator = registerWhatsAppOperator(t, opts, peer, whatsAppAccount)
	} else {
		account = issue3011RegisterForSend(t, opts, peer)
	}

	// Before the server goes away two of three customers have written. In some
	// modes their message is stored then, and its reply is still owed.
	release := filepath.Join(t.TempDir(), "release")
	hold := map[string]string{"owed_reply": "event_persisted inbound.whatsapp.message",
		"stopped_while_starting": "event_persisted inbound.whatsapp.message", "refused_start": "event_persisted inbound.whatsapp.message"}[mode]
	process := launchHeldWhatsAppServer(t, opts, peer, hold, release)
	endpoint := process.endpoint(t) + "/v1/rpc"
	peer.awaitPostLogin()
	var card servedNativeMessage
	if mode == "approval" {
		card = operator.awaitSent(process, "\nReference: ")
	}
	customers := newWritingCustomers(t, peer)
	changed := mode == "changed_files" || named
	if hold != "" {
		if mode == "stopped_while_starting" { // Its reply can get lost at that stop; with #3293 this becomes customers.write(0).
			newWhatsAppCustomer(t, peer, whatsAppAccount, 1).write("stored before")
		} else {
			customers.write(0)
		}
		awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, 1)
	} else if !changed { // Changed files are refused once a reply has a result, #3286.
		customers.write(0)
		customers.write(1)
		customers.requireAnswers()
	}
	if mode == "live_fork" {
		bundle := servedEventPublishFixtureBundleHash(t, source)
		var fork struct {
			RunID string `json:"fork_run_id"`
		}
		requireServedJSONRPCResult(t, endpoint, "run.fork", map[string]any{
			"source_run_id": requireServedNativePairingRun(t, endpoint, bundle), "bundle_hash": bundle, "idempotency_key": "fork"}, &fork)
		// A message right after the fork waits for #3243.
	}
	var delivery string
	if mode == "refused_start" {
		delivery = readWaitingWhatsAppDelivery(t, endpoint, servedEventPublishFixtureBundleHash(t, source))
	}
	var err error
	if mode == "stopped" || mode == "approval" || named {
		err = process.stop()
	} else {
		err = process.kill()
	}
	if err != nil {
		t.Fatal(err, process.output.String())
	}
	requireServedNativeDisconnect(t, peer)
	if mode == "named_after_connecting" {
		writeWorkflowValidationFixtureFile(t, policy, fmt.Sprintf("operator_account: '+%d'\n", whatsAppAccount))
	} else if changed {
		writeWorkflowValidationFixtureFile(t, filepath.Join(source, "README.md"), "Another text.\n")
	}

	keepWriting := customers.keepWriting()
	switch mode {
	case "approval":
		customers.mu.Lock()
		customers.queue = append(customers.queue, operator.sender.EncryptReply(t, "approve", "APPROVE", card.ID, card.Body.GetConversation()))
		customers.mu.Unlock()
		for customer := range customers.senders {
			customers.write(customer)
		}
	case "refused_start":
		// Other files have to take over the waiting message, and that is refused.
		readme := filepath.Join(source, "README.md")
		before, err := os.ReadFile(readme)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		writeWorkflowValidationFixtureFile(t, readme, "Another text.\n")
		fault := func(enabled bool) {
			if err := storetest.SetAdoptionWriteFault(t.Context(), backend, location, delivery, enabled); err != nil {
				t.Fatal(err)
			}
		}
		fault(true)
		refused := launchHeldWhatsAppServer(t, opts, peer, "", "")
		requireWhatsAppServerExit(t, refused)
		t.Log("the refused start:", refused.output.String())
		if refused.waitError() == nil || serveOutputIsReady(refused.output.String()) {
			t.Fatal("set-up: the start was not refused")
		}
		fault(false)
		if before == nil {
			err = os.Remove(readme)
		} else {
			err = os.WriteFile(readme, before, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	case "stopped_while_starting":
		// The start works off the stored message when it is stopped.
		stopped := launchHeldWhatsAppServer(t, opts, peer, "handler_started inbound.whatsapp.message", release)
		awaitWhatsAppServerOutput(t, stopped, heldWhatsAppServer, 1)
		if err := stopped.cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		writeWorkflowValidationFixtureFile(t, release, "")
		requireWhatsAppServerExit(t, stopped)
		output := stopped.output.String()
		if strings.Count(output, "arrived during the start and was not stored") != 1 || strings.Contains(output, "customer-") || strings.Contains(output, "1555123457") {
			t.Fatal("the lost message has not exactly one line, or the line names the customer", output)
		}
		requireServedNativeDisconnect(t, peer)
		customers.forgetFirst()
	}
	process = launchHeldWhatsAppServer(t, opts, peer, "", "")
	endpoint = process.endpoint(t) + "/v1/rpc"
	keepWriting()
	for customer := range customers.senders {
		customers.write(customer)
	}
	customers.requireAnswers()
	if mode == "named_in_changed_files" { // The same once more, now with another prompt.
		awaitWhatsAppRepliesTakenUp(t, endpoint, servedEventPublishFixtureBundleHash(t, source))
		if err := process.stop(); err != nil {
			t.Fatal(err, process.output.String())
		}
		requireServedNativeDisconnect(t, peer)
		writeWorkflowValidationFixtureFile(t, prompt, "Read each message twice.\n")
		keepWriting = customers.keepWriting()
		process = launchHeldWhatsAppServer(t, opts, peer, "", "")
		endpoint = process.endpoint(t)
		keepWriting()
		customers.requireAnswers()
	}
	if mode == "approval" {
		requireOneWhatsAppApproval(t, endpoint, source)
	} else if status := issue3011RegisteredStatus(t, opts, endpoint, account).Status; status.Unclaimed != nil && *status.Unclaimed != 0 {
		t.Errorf("%d messages were counted as unclaimed", *status.Unclaimed)
	}
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
}

// A message to an account that no flow holds waits for the release like any
// other, and is then confirmed and counted, not stored.
func proveStartCountsForAccountOfNoFlow(t *testing.T, backend string) {
	opts, _, peer := prepareHeldWhatsAppServer(t, backend)
	account, lid := peer.account, peer.lid
	peer.account.User, peer.lid.User = fmt.Sprint(otherWhatsAppAccount), "100000000004"
	registration := issue3011RegisterForSend(t, opts, peer)
	writer := newWhatsAppCustomer(t, peer, otherWhatsAppAccount, 1)
	peer.account, peer.lid = account, lid
	issue3011RegisterForSend(t, opts, peer, 1)
	before := writer.wire()
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	writer.awaitNewLogin(process, before)
	writer.write("nobody")
	writer.awaitConfirmed(process, "nobody")
	endpoint := process.endpoint(t) + "/v1/rpc"
	if status := issue3011RegisteredStatus(t, opts, endpoint, registration).Status; status.Unclaimed == nil || *status.Unclaimed != 1 {
		t.Errorf("the message was not counted once: %+v", status)
	}
	if stored := countWhatsAppRunEvents(t, endpoint, servedEventPublishFixtureBundleHash(t, opts.SourceRoot), "inbound.whatsapp.message"); stored != 0 {
		t.Errorf("%d messages were stored", stored)
	}
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
}

// writingCustomers writes to the account through a stand-in for WhatsApp's own
// queue: it hands over in order what isn't confirmed yet, again after each login.
type writingCustomers struct {
	t        *testing.T
	peer     *serveNativeProtocolPeer
	senders  []*whatsappfixture.SignalSender
	mu       sync.Mutex
	queue    []waBinary.Node
	received map[string]bool
	written  [][]string
	count    int
	replies  [][]string
}

func newWritingCustomers(t *testing.T, peer *serveNativeProtocolPeer) *writingCustomers {
	c := &writingCustomers{t: t, peer: peer, received: map[string]bool{}}
	for n := range 3 {
		sender, _, _ := peer.senderFrom(types.NewJID(fmt.Sprintf("1555123457%d", n+1), types.DefaultUserServer), types.NewJID(fmt.Sprintf("10000000003%d", n), types.HiddenUserServer))
		c.senders = append(c.senders, sender)
	}
	c.written, c.replies = make([][]string, len(c.senders)), make([][]string, len(c.senders))
	go c.handOver()
	go c.collect()
	return c
}

func (c *writingCustomers) write(customer int) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	text := fmt.Sprintf("customer-%d message %d", customer, c.count)
	c.count++
	c.written[customer] = append(c.written[customer], text)
	c.queue = append(c.queue, c.senders[customer].EncryptText(c.t, text, strings.ReplaceAll(text, " ", "_")))
}

// keepWriting has each customer write twice at once, and one go on until the
// returned function is called.
func (c *writingCustomers) keepWriting() func() {
	for range 2 {
		for customer := range c.senders {
			c.write(customer)
		}
	}
	ready, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ready:
				return
			case <-c.peer.ctx.Done():
				return
			case <-time.After(200 * time.Millisecond):
				c.write(0)
			}
		}
	}()
	return func() { close(ready); <-done }
}

func (c *writingCustomers) handOver() {
	login, sent := -1, 0
	for ; c.peer.ctx.Err() == nil; time.Sleep(time.Millisecond) {
		logins, _, current := c.peer.postLoginObservation()
		if !current {
			continue
		}
		c.mu.Lock()
		if logins != login {
			login, sent = logins, 0
			c.queue = slices.DeleteFunc(c.queue, func(node waBinary.Node) bool { return c.received[fmt.Sprint(node.Attrs["id"])] })
		}
		pending := slices.Clone(c.queue[sent:])
		c.mu.Unlock()
		c.peer.mu.Lock()
		wire := c.peer.wire
		c.peer.mu.Unlock()
		for _, node := range pending {
			if wire.Send(c.peer.ctx, node) != nil {
				break // The next login gets it again.
			}
			sent++
		}
	}
}

func (c *writingCustomers) collect() {
	for {
		select {
		case node := <-c.peer.receipts:
			c.mu.Lock()
			c.received[fmt.Sprint(node.Attrs["id"])] = true
			c.mu.Unlock()
		case sent := <-c.peer.sent:
			text := strings.TrimSpace(sent.Body.GetConversation())
			var customer int
			if _, err := fmt.Sscanf(text, "customer-%d ", &customer); err == nil {
				c.mu.Lock()
				c.replies[customer] = append(c.replies[customer], text)
				c.mu.Unlock()
			}
		case <-c.peer.ctx.Done():
			return
		}
	}
}

// forgetFirst drops the message that the stopped start had in hand.
func (c *writingCustomers) forgetFirst() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.written[0] = slices.Delete(c.written[0], 0, 1)
}

// requireAnswers ends when nobody was answered any more for the time limit.
func (c *writingCustomers) requireAnswers() {
	c.t.Helper()
	began, answered := time.Now(), 0
	for deadline := began.Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
		c.mu.Lock()
		complete, count := true, 0
		for customer := range c.written {
			complete = complete && len(c.replies[customer]) >= len(c.written[customer])
			count += len(c.replies[customer])
		}
		if count > answered {
			answered, deadline = count, time.Now().Add(servedProofPollDeadline)
		}
		if complete || time.Now().After(deadline) {
			for customer := range c.written {
				if !slices.Equal(c.replies[customer], c.written[customer]) {
					c.t.Errorf("customer %d wrote\n%q\nand was answered\n%q", customer, c.written[customer], c.replies[customer])
				}
			}
			c.mu.Unlock()
			c.t.Logf("%d answers, waited %s", answered, time.Since(began).Round(time.Millisecond))
			if c.t.Failed() {
				c.t.FailNow()
			}
			return
		}
		c.mu.Unlock()
	}
}

// An older message that wasn't stored yet is handed on before a newer one of the
// same customer, and doesn't hold up another customer: the start still has it in
// hand when both write.
func proveOlderMessageIsAnsweredFirst(t *testing.T, backend string) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	issue3011RegisterForSend(t, opts, peer)
	first, second := newWhatsAppCustomer(t, peer, whatsAppAccount, 1), newWhatsAppCustomer(t, peer, whatsAppAccount, 2)
	fault := func(enabled bool) {
		if err := storetest.SetServedSessionPublicationFault(t.Context(), backend, location, false, enabled); err != nil {
			t.Fatal(err)
		}
	}
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	process.endpoint(t)
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	requireServedNativeDisconnect(t, peer)
	fault(true)
	before := first.wire()
	process = launchHeldWhatsAppServer(t, opts, peer, "", "")
	first.awaitNewLogin(process, before)
	first.write("older")
	awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
	_ = process.stop() // The refusal can have ended this start before.
	requireServedNativeDisconnect(t, peer)
	fault(false)

	release := filepath.Join(t.TempDir(), "release")
	before = first.wire()
	process = launchHeldWhatsAppServer(t, opts, peer, "first_event_persisted inbound.whatsapp.message", release)
	first.awaitNewLogin(process, before)
	awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, 1)
	second.write("other")
	first.write("newer")
	var answers []string
	var newer time.Time
	for deadline := time.Now().Add(servedProofPollDeadline); len(answers) < 3; {
		select {
		case sent := <-peer.sent:
			answers = append(answers, strings.TrimSpace(sent.Body.GetConversation()))
			if answers[0] == "other" && newer.IsZero() {
				newer = time.Now().Add(time.Second) // The newer message has this long to overtake.
			}
		case <-time.After(10 * time.Millisecond):
		}
		if !newer.IsZero() && time.Now().After(newer) || len(answers) == 2 {
			writeWorkflowValidationFixtureFile(t, release, "")
		}
		if time.Now().After(deadline) {
			t.Fatalf("answers %q: %s", answers, process.output.String())
		}
	}
	if !slices.Equal(answers, []string{"other", "older", "newer"}) {
		t.Fatalf("the answers came as %q: %s", answers, process.output.String())
	}
	process.endpoint(t)
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	first.requireNoMoreAnswers()
}

// addWhatsAppListener gives the project an agent that reads every message; the
// flow itself answers.
func addWhatsAppListener(t *testing.T, opts cliapp.ServeOptions, prompt string) {
	t.Helper()
	const key = "listener-key"
	model := llmapi.New(t, llmapi.OpenAICompatible, "/v1/chat/completions", key, func(request llmapi.Request) (llmapi.Reply, error) {
		return llmapi.Reply{ID: fmt.Sprintf("reply-%d", request.Number), Model: "resume-model", Text: "Read.", InputTokens: 1, OutputTokens: 1, TotalTokens: 2}, nil
	})
	configureProviderResume(t, opts.ConfigPath, "openai_compatible", model.URL)
	secrets, err := cliapp.CredentialFileStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := secrets.Set(t.Context(), "OPENAI_COMPATIBLE_API_KEY", key); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Dir(prompt), 0o700); err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, prompt, "Read each message.\n")
	writeWorkflowValidationFixtureFile(t, filepath.Join(opts.SourceRoot, "agents.yaml"), "listener:\n  role: listener\n  intent: prompts/listener.md\n  model: resume-model\n  subscriptions: [inbound.whatsapp.message]\n")
}

// awaitWhatsAppRepliesTakenUp waits until nothing is left over from the answered
// messages: changed files are refused while a reply's result waits, #3286.
func awaitWhatsAppRepliesTakenUp(t *testing.T, endpoint, bundle string) {
	t.Helper()
	run := requireServedNativePairingRun(t, endpoint, bundle)
	for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
		counts, open := map[string]int{}, 0
		for _, name := range []string{"inbound.whatsapp.message", "customer_reply.succeeded"} {
			var list operatorread.OperatorEventListResult
			requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run, "event_name": name}, "limit": 100}, &list)
			counts[name] = len(list.Events)
			for _, event := range list.Events {
				for _, delivery := range event.Deliveries {
					if !delivery.Terminal {
						open++
					}
				}
			}
		}
		if open == 0 && counts["inbound.whatsapp.message"] > 0 && counts["inbound.whatsapp.message"] == counts["customer_reply.succeeded"] {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("set-up: the replies are not taken up: %v, %d deliveries open", counts, open)
		}
	}
}

func readWaitingWhatsAppDelivery(t *testing.T, endpoint, bundle string) string {
	t.Helper()
	var list operatorread.OperatorEventListResult
	requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{
		"run_id": requireServedNativePairingRun(t, endpoint, bundle), "event_name": "inbound.whatsapp.message"}, "limit": 100}, &list)
	if len(list.Events) != 1 {
		t.Fatalf("set-up: %d messages are stored, not one", len(list.Events))
	}
	var event operatorread.OperatorEventFull
	requireServedJSONRPCResult(t, endpoint, "event.get", map[string]any{"event_id": list.Events[0].EventID}, &event)
	if len(event.Deliveries) != 1 {
		t.Fatalf("set-up: the message has %d deliveries, not one", len(event.Deliveries))
	}
	return event.Deliveries[0].DeliveryID
}

func requireWhatsAppServerExit(t *testing.T, process *channelOnboardingCrashServeProcess) {
	t.Helper()
	select {
	case <-process.exited:
	case <-time.After(servedProofPollDeadline):
		t.Fatal("the server did not end", process.output.String())
	}
}
