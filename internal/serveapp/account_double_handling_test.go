//go:build linux || darwin

package serveapp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/cliapp"
	"github.com/division-sh/swarm/internal/operatorread"
	"github.com/division-sh/swarm/internal/runtime/lifecycleprobe"
	"github.com/division-sh/swarm/internal/servedparity"
	"github.com/division-sh/swarm/internal/store/storetest"
	"github.com/division-sh/swarm/tests/support/testutil/whatsappfixture"
)

// Invariant: a stored message that its own handling and the clean-up of a
// connection both take up is answered once, closes no account and ends no start.
func TestMessageHandledTwiceIsAnsweredOnceBothStores(t *testing.T) {
	for _, required := range servedparity.RequiredBackends {
		backend := "sqlite"
		if required == servedparity.BackendExplicitPostgres {
			backend = "postgres"
		}
		for _, cleanUp := range []string{"other_account_reconnects", "own_reconnect", "first_look_after_start"} {
			t.Run(backend+"/"+cleanUp, func(t *testing.T) { proveOwnHandlingIsSlower(t, backend, cleanUp) })
		}
		t.Run(backend+"/slow_reply", func(t *testing.T) { proveSlowReplyHoldsNobody(t, backend) })
		t.Run(backend+"/slow_reply_of_start", func(t *testing.T) { proveSlowReplyOfStartHoldsNobody(t, backend) })
		t.Run(backend+"/start_cleans_up", func(t *testing.T) { proveStartCleansUp(t, backend) })
		for _, killed := range []bool{false, true} {
			name := "/approval_meets_clean_up"
			if killed {
				name = "/approval_left_by_kill"
			}
			t.Run(backend+name, func(t *testing.T) { proveApprovalCountsOnce(t, backend, killed) })
		}
		for _, foreign := range []bool{false, true} {
			name := "/stored_copy_missing"
			if foreign {
				name = "/stored_copy_of_other_account"
			}
			t.Run(backend+name, func(t *testing.T) { proveMissingCopyFails(t, backend, foreign) })
		}
	}
}

const (
	whatsAppAccount      = 15551234567
	otherWhatsAppAccount = 15551234570
	// The line follows the clean-up of all accounts.
	whatsAppReconnected = "WhatsApp: reconnected ("
)

// registerOtherWhatsAppAccount comes before the registration of the account that
// the flow holds.
func registerOtherWhatsAppAccount(t *testing.T, opts cliapp.ServeOptions, peer *serveNativeProtocolPeer, operator bool) whatsAppCustomer {
	t.Helper()
	account, lid := peer.account, peer.lid
	peer.account.User, peer.lid.User = fmt.Sprint(otherWhatsAppAccount), "100000000004"
	own := servedNativeReceiver{lid: peer.lid.ToNonAD()} // WhatsApp knows this account's own devices as well.
	peer.mu.Lock()
	peer.receivers[peer.account.ToNonAD()], peer.receivers[peer.lid.ToNonAD()] = own, own
	peer.mu.Unlock()
	defer func() { peer.account, peer.lid = account, lid }()
	if operator {
		return registerWhatsAppOperator(t, opts, peer, otherWhatsAppAccount)
	}
	issue3011RegisterForSend(t, opts, peer)
	return newWhatsAppCustomer(t, peer, otherWhatsAppAccount, 1)
}

// The message's own handling is held right after it is stored, and a clean-up
// finishes it meanwhile. That clean-up only begins once the message is held.
func proveOwnHandlingIsSlower(t *testing.T, backend, cleanUp string) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	accounts := 1
	var other whatsAppCustomer
	if cleanUp == "other_account_reconnects" {
		other, accounts = registerOtherWhatsAppAccount(t, opts, peer, false), 2
	}
	issue3011RegisterForSend(t, opts, peer, accounts-1)
	customer := newWhatsAppCustomer(t, peer, whatsAppAccount, 1)
	if cleanUp == "first_look_after_start" {
		leaveWhatsAppMessage(t, backend, location, opts, peer)
	}

	release := filepath.Join(t.TempDir(), "release")
	process := launchHeldWhatsAppServer(t, opts, peer, "event_persisted inbound.whatsapp.message", release)
	cleanUps, held := accounts, 1
	if cleanUp != "first_look_after_start" {
		process.endpoint(t)
		awaitWhatsAppServerOutput(t, process, whatsAppReconnected, accounts)
		cleanUps++
	}
	var begin func()
	switch cleanUp {
	case "other_account_reconnects":
		begin = func() {
			if err := other.wire().Close(); err != nil {
				t.Fatal(err)
			}
		}
	case "own_reconnect":
		// The clean-up follows the end of the login, and messages come before it.
		begin = peer.holdEndOfNextLogin(func() {
			if err := customer.wire().Close(); err != nil {
				t.Fatal(err)
			}
		})
	case "first_look_after_start":
		// The start is held at the message left over, before it looks again.
		awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, held)
		held++
		begin = func() { writeWorkflowValidationFixtureFile(t, release+".1", "") }
	}
	customer.write("first")
	awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, held)
	if strings.Count(process.output.String(), whatsAppReconnected) >= cleanUps {
		t.Fatal("set-up: the clean-up was over before the message was held", process.output.String())
	}
	begin()
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, cleanUps)
	writeWorkflowValidationFixtureFile(t, release, "")
	customer.requireAnswers(process, "first")
	customer.write("second")
	customer.requireAnswers(process, "second")
	// The row is about one answer, not about a stop while a reply is being sent.
	awaitWhatsAppRepliesTakenUp(t, process.endpoint(t)+"/v1/rpc", servedEventPublishFixtureBundleHash(t, opts.SourceRoot))
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	customer.requireNoMoreAnswers()
}

// leaveWhatsAppMessage has the store refuse another customer's message once, so
// that the next start finds it left over.
func leaveWhatsAppMessage(t *testing.T, backend, location string, opts cliapp.ServeOptions, peer *serveNativeProtocolPeer) {
	t.Helper()
	fault := func(enabled bool) {
		if err := storetest.SetServedSessionPublicationFault(context.Background(), backend, location, false, enabled); err != nil {
			t.Fatal(err)
		}
	}
	fault(true)
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	process.endpoint(t)
	peer.awaitPostLogin()
	newWhatsAppCustomer(t, peer, whatsAppAccount, 2).write("left over")
	awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	requireServedNativeDisconnect(t, peer)
	fault(false)
}

// holdEndOfNextLogin breaks the connection and returns once the next login waits
// for WhatsApp's last answer. The returned function gives that answer.
func (p *serveNativeProtocolPeer) holdEndOfNextLogin(breakConnection func()) func() {
	p.t.Helper()
	gate := &servedNativeLoginGate{held: make(chan struct{}), release: make(chan bool, 1)}
	p.mu.Lock()
	p.nextLoginEnd = gate
	p.mu.Unlock()
	breakConnection()
	select {
	case <-gate.held:
	case <-time.After(servedProofPollDeadline):
		p.t.Fatal("the account did not connect again")
	}
	return func() { gate.release <- true }
}

// Guard: the clean-up finished the message, but its stored copy is gone or
// another account's when the message's own handling looks for it. That is no
// proof, so WhatsApp gets no confirmation.
func proveMissingCopyFails(t *testing.T, backend string, foreign bool) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	other := registerOtherWhatsAppAccount(t, opts, peer, false)
	issue3011RegisterForSend(t, opts, peer, 1)
	if err := storetest.LoseServedSessionPublication(context.Background(), backend, location, foreign); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(t.TempDir(), "release")
	process := launchHeldWhatsAppServer(t, opts, peer, "event_persisted inbound.whatsapp.message", release)
	process.endpoint(t)
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, 2)
	customer := newWhatsAppCustomer(t, peer, whatsAppAccount, 1)
	customer.write("first")
	awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, 1)
	if err := other.wire().Close(); err != nil {
		t.Fatal(err)
	}
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, 3)
	writeWorkflowValidationFixtureFile(t, release, "")
	awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	for len(peer.receipts) > 0 {
		if receipt := <-peer.receipts; receipt.Attrs["id"] == "first" {
			t.Fatal("a message without its stored copy was confirmed", receipt.Attrs)
		}
	}
}

// WhatsApp takes its time to accept a reply of one account. The other account's
// break, its clean-up of all accounts and a decision do not wait for it. The
// next message of the same account does: the library hands over one at a time.
func proveSlowReplyHoldsNobody(t *testing.T, backend string) {
	opts, _, peer := prepareHeldWhatsAppServer(t, backend)
	opts.SourceRoot = whatsAppReviewSource(t, opts.SourceRoot)
	operator := registerOtherWhatsAppAccount(t, opts, peer, true)
	issue3011RegisterForSend(t, opts, peer, 1)
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	customer := newWhatsAppCustomer(t, peer, whatsAppAccount, 1)
	endpoint := process.endpoint(t) + "/v1/rpc"
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, 2)
	card := operator.awaitSent(process, "\nReference: ")
	accept := peer.withholdWhatsAppReply("slow")
	customer.write("slow")
	reply := customer.awaitSent(process, "slow")
	before := operator.wire()
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, 3)
	operator.send(operator.sender.EncryptReply(t, "approve", "APPROVE", card.ID, card.Body.GetConversation()))
	requireOneWhatsAppApproval(t, endpoint, opts.SourceRoot)
	accept(customer, reply)
	customer.write("second")
	customer.requireAnswers(process, "second")
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	customer.requireNoMoreAnswers()
}

// The clean-up of a start sends the slow reply. Meanwhile the operator's approval
// and the message of another customer of the account are stored, and the other
// account is connected. That customer's answer comes after the slow one: the
// library sends one message at a time for each account.
func proveSlowReplyOfStartHoldsNobody(t *testing.T, backend string) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	opts.SourceRoot = whatsAppReviewSource(t, opts.SourceRoot)
	other := registerOtherWhatsAppAccount(t, opts, peer, false)
	operator := registerWhatsAppOperator(t, opts, peer, whatsAppAccount)
	slow, quick := newWhatsAppCustomer(t, peer, whatsAppAccount, 1), newWhatsAppCustomer(t, peer, whatsAppAccount, 2)
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	process.endpoint(t)
	card := operator.awaitSent(process, "\nReference: ")
	released := filepath.Join(t.TempDir(), "released")
	writeWorkflowValidationFixtureFile(t, released, "")
	restart := func(fault bool) {
		beforeOther, before := other.wire(), slow.wire()
		if err := process.stop(); err != nil {
			t.Fatal(err, process.output.String())
		}
		requireServedNativeDisconnect(t, peer)
		if err := storetest.SetServedSessionPublicationFault(context.Background(), backend, location, false, fault); err != nil {
			t.Fatal(err)
		}
		process = launchHeldWhatsAppServer(t, opts, peer, "event_persisted inbound.whatsapp.message", released)
		other.awaitNewLogin(process, beforeOther)
		slow.awaitNewLogin(process, before)
	}
	restart(true)
	process.endpoint(t)
	slow.write("slow")
	awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
	accept := peer.withholdWhatsAppReply("slow")
	restart(false)
	reply := slow.awaitSent(process, "slow")
	operator.send(operator.sender.EncryptReply(t, "approve", "APPROVE", card.ID, card.Body.GetConversation()))
	other.write("other")
	other.awaitConfirmed(process, "APPROVE", "other")
	quick.write("quick")
	awaitWhatsAppServerOutput(t, process, whatsAppServerReached, 2)
	if serveOutputIsReady(process.output.String()) {
		t.Fatal("set-up: the start did not wait for the slow reply", process.output.String())
	}
	accept(slow, reply)
	quick.requireAnswers(process, "quick")
	requireOneWhatsAppApproval(t, process.endpoint(t)+"/v1/rpc", opts.SourceRoot)
	slow.write("second")
	slow.requireAnswers(process, "second")
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	slow.requireNoMoreAnswers()
}

// withholdWhatsAppReply leaves a reply without WhatsApp's answer until the
// returned function gives it.
func (p *serveNativeProtocolPeer) withholdWhatsAppReply(prefix string) func(whatsAppCustomer, servedNativeMessage) {
	p.mu.Lock()
	p.withholdAck = prefix
	p.mu.Unlock()
	return func(customer whatsAppCustomer, reply servedNativeMessage) {
		p.t.Helper()
		if err := customer.wire().Send(p.ctx, waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{
			"id": reply.ID, "class": "message", "t": time.Now().Unix()}}); err != nil {
			p.t.Fatal(err)
		}
	}
}

// The clean-up of the start is held right after it stored a message that was
// left over, and the handling of another customer's message finishes it meanwhile.
func proveStartCleansUp(t *testing.T, backend string) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	issue3011RegisterForSend(t, opts, peer)
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	process.endpoint(t)
	peer.awaitPostLogin()
	customer, other := newWhatsAppCustomer(t, peer, whatsAppAccount, 1), newWhatsAppCustomer(t, peer, whatsAppAccount, 2)
	customer.write("before")
	customer.requireAnswers(process, "before")
	restart := func(fault bool, hold, release string) *channelOnboardingCrashServeProcess {
		if err := process.stop(); err != nil {
			t.Fatal(err, process.output.String())
		}
		requireServedNativeDisconnect(t, peer)
		if err := storetest.SetServedSessionPublicationFault(context.Background(), backend, location, false, fault); err != nil {
			t.Fatal(err)
		}
		return launchHeldWhatsAppServer(t, opts, peer, hold, release)
	}
	// The store refuses the message once, so that the next start has to clean up.
	process = restart(true, "", "")
	process.endpoint(t)
	peer.awaitPostLogin()
	customer.write("left over")
	awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
	release := filepath.Join(t.TempDir(), "release")
	process = restart(false, "first_event_persisted inbound.whatsapp.message", release)
	awaitWhatsAppServerOutput(t, process, heldWhatsAppServer, 1)
	other.write("new")
	other.requireAnswers(process, "new")
	other.awaitConfirmed(process, "new") // Its handling finished the one left over.
	writeWorkflowValidationFixtureFile(t, release, "")
	process.endpoint(t)
	customer.requireAnswers(process, "left over")
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	customer.requireNoMoreAnswers()
}

// The operator answers a card in the chat while the other account's reconnect
// cleans up, or a kill left the answer behind and the next start takes it up.
func proveApprovalCountsOnce(t *testing.T, backend string, killed bool) {
	opts, location, peer := prepareHeldWhatsAppServer(t, backend)
	opts.SourceRoot = whatsAppReviewSource(t, opts.SourceRoot)
	accounts := 1
	var other whatsAppCustomer
	if !killed {
		other, accounts = registerOtherWhatsAppAccount(t, opts, peer, false), 2
	}
	operator := registerWhatsAppOperator(t, opts, peer, whatsAppAccount)
	customer := newWhatsAppCustomer(t, peer, whatsAppAccount, 1)
	process := launchHeldWhatsAppServer(t, opts, peer, "", "")
	process.endpoint(t)
	awaitWhatsAppServerOutput(t, process, whatsAppReconnected, accounts)
	card := operator.awaitSent(process, "\nReference: ")
	approve := operator.sender.EncryptReply(t, "approve", "APPROVE", card.ID, card.Body.GetConversation())
	if killed {
		restart := func(end func() error, fault bool) {
			if err := end(); err != nil {
				t.Fatal(err, process.output.String())
			}
			requireServedNativeDisconnect(t, peer)
			if err := storetest.SetServedSessionPublicationFault(context.Background(), backend, location, true, fault); err != nil {
				t.Fatal(err)
			}
			process = launchHeldWhatsAppServer(t, opts, peer, "", "")
		}
		restart(process.stop, true)
		process.endpoint(t)
		peer.awaitPostLogin()
		operator.send(approve)
		awaitWhatsAppServerOutput(t, process, "incoming callback failed", 1)
		restart(process.kill, false)
		peer.awaitPostLogin()
	} else {
		before := other.wire()
		if err := before.Close(); err != nil {
			t.Fatal(err)
		}
		other.awaitNewLogin(process, before)
		operator.send(approve)
	}
	endpoint := process.endpoint(t) + "/v1/rpc"
	customer.write("first")
	customer.requireAnswers(process, "first")
	if !killed {
		awaitWhatsAppServerOutput(t, process, whatsAppReconnected, 3)
	}
	requireOneWhatsAppApproval(t, endpoint, opts.SourceRoot)
	customer.write("second")
	customer.requireAnswers(process, "second")
	operator.write("/inbox")
	operator.awaitSent(process, "Inbox")
	requireOneWhatsAppApproval(t, endpoint, opts.SourceRoot)
	if err := process.stop(); err != nil {
		t.Fatal(err, process.output.String())
	}
	customer.requireNoMoreAnswers()
}

// whatsAppReviewSource is the flow with a decision that waits from the start.
func whatsAppReviewSource(t *testing.T, original string) string {
	t.Helper()
	source := t.TempDir()
	if err := os.CopyFS(source, os.DirFS(original)); err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(source, "schema.yaml"), `stages:
  active: {}
inputs: [inbound.whatsapp.message]
outputs: [inbound.whatsapp.message]
`)
	if err := os.Mkdir(filepath.Join(source, "review"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeWorkflowValidationFixtureFile(t, filepath.Join(source, "review", "manifest.yaml"), "version: 1.0.0\nplatform_version: '*'\n")
	writeWorkflowValidationFixtureFile(t, filepath.Join(source, "review", "schema.yaml"), `stages:
  review:
    gate:
      decision: review_decision
      outcomes:
        approve: {advances_to: done}
  done: {final: true}
`)
	return source
}

func requireOneWhatsAppApproval(t *testing.T, endpoint, source string) {
	t.Helper()
	bundle := servedEventPublishFixtureBundleHash(t, source)
	for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(10 * time.Millisecond) {
		decided := countWhatsAppRunEvents(t, endpoint, bundle, "mailbox.card_decided")
		if decided == 1 {
			return
		}
		if decided > 1 || time.Now().After(deadline) {
			t.Fatalf("the approval counted %d times", decided)
		}
	}
}

// countWhatsAppRunEvents counts over all runs of the files.
func countWhatsAppRunEvents(t *testing.T, endpoint, bundle, name string) (count int) {
	t.Helper()
	var runs struct {
		Runs []operatorread.RunHeader `json:"runs"`
	}
	requireServedJSONRPCResult(t, endpoint, "run.list", map[string]any{"bundle_hash": bundle, "limit": 500}, &runs)
	for _, run := range runs.Runs {
		var events operatorread.OperatorEventListResult
		requireServedJSONRPCResult(t, endpoint, "event.list", map[string]any{"filter": map[string]any{"run_id": run.RunID, "event_name": name}, "limit": 10}, &events)
		count += len(events.Events)
	}
	return count
}

// registerWhatsAppOperator registers the account together with its decision chat.
func registerWhatsAppOperator(t *testing.T, opts cliapp.ServeOptions, peer *serveNativeProtocolPeer, account uint64) whatsAppCustomer {
	t.Helper()
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	writeStandingCandidateFile(t, opts.ConfigPath, string(config)+fmt.Sprintf("\nchannels:\n  hitl:\n    provider: whatsapp\n    account: \"+%d\"\n", account))
	var paired sync.Once
	factory := func(ctx context.Context, options cliapp.ChannelRegistrationOptions) (cliapp.ChannelRegistrationSession, error) {
		session, err := OpenChannelRegistration(ctx, options)
		if err != nil {
			return nil, err
		}
		return firstConnectPairingObserver{ChannelRegistrationSession: session, principal: options.Principal, observe: func(result channelonboarding.Result, _ bool) {
			if result.Pairing != nil && result.Pairing.Code != "" {
				paired.Do(func() { peer.pair(result.Pairing.Code) })
			}
		}}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), servedProofPollDeadline)
	defer cancel()
	out, errOut := &lockedBuffer{}, &lockedBuffer{}
	done, progress := make(chan int, 1), make(chan int, 1)
	go func() {
		code := cliapp.Execute(ctx, channelFixtureArguments(opts.ConfigPath, "channel", "connect", "whatsapp", "--yes"), out, errOut, nil, nil, factory)
		done <- code
		progress <- code
	}()
	peer.claimMessage(waitChannelOnboardingChallenge(t, out, errOut, progress), "OPERATOR_CLAIM")
	if code := <-done; code != 0 {
		t.Fatalf("registration failed: %d %s", code, errOut.String())
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	return whatsAppCustomer{t: t, peer: peer, sender: peer.sender, account: account, jids: []types.JID{peer.from.ToNonAD(), peer.fromLID.ToNonAD()}}
}

func prepareHeldWhatsAppServer(t *testing.T, backend string) (cliapp.ServeOptions, string, *serveNativeProtocolPeer) {
	t.Helper()
	isolateCLIAPIConfigEnv(t)
	t.Setenv("SWARM_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials.json"))
	peer := newServeNativeProtocolPeer(t)
	opts, location := servedNativeProcessOptions(t, backend)
	config, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	writeStandingCandidateFile(t, opts.ConfigPath, string(config)+fmt.Sprintf("\npaths:\n  swarm_dir: %q\n", opts.SwarmDir))
	enableChannelOnboardingRecoveryOnStartup(t, opts.ConfigPath)
	return opts, location, peer
}

type whatsAppCustomer struct {
	t       *testing.T
	peer    *serveNativeProtocolPeer
	sender  *whatsappfixture.SignalSender
	account uint64
	jids    []types.JID
}

// newWhatsAppCustomer writes to the account that was registered last.
func newWhatsAppCustomer(t *testing.T, peer *serveNativeProtocolPeer, account, number uint64) whatsAppCustomer {
	number += account * 10
	sender, from, lid := peer.senderFrom(types.NewJID(fmt.Sprint(number), types.DefaultUserServer), types.NewJID(fmt.Sprint("1000", number), types.HiddenUserServer))
	return whatsAppCustomer{t: t, peer: peer, sender: sender, account: account, jids: []types.JID{from, lid}}
}

func (c whatsAppCustomer) wire() *whatsappfixture.Transport {
	c.peer.mu.Lock()
	defer c.peer.mu.Unlock()
	return c.peer.accountWires[c.account]
}

func (c whatsAppCustomer) write(text string) {
	c.t.Helper()
	c.send(c.sender.EncryptText(c.t, text, strings.ReplaceAll(text, " ", "_")))
}

func (c whatsAppCustomer) send(message waBinary.Node) {
	c.t.Helper()
	if err := c.wire().Send(c.peer.ctx, message); err != nil {
		c.t.Fatal(err)
	}
}

func (c whatsAppCustomer) awaitNewLogin(process *channelOnboardingCrashServeProcess, before *whatsappfixture.Transport) {
	c.t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); ; time.Sleep(time.Millisecond) {
		if _, _, current := c.peer.postLoginObservation(); current && c.wire() != before {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatal("the account did not connect again", process.output.String())
		}
	}
}

func (c whatsAppCustomer) awaitConfirmed(process *channelOnboardingCrashServeProcess, ids ...string) {
	c.t.Helper()
	for deadline := time.After(servedProofPollDeadline); len(ids) != 0; {
		select {
		case receipt := <-c.peer.receipts:
			ids = slices.DeleteFunc(ids, func(id string) bool { return id == fmt.Sprint(receipt.Attrs["id"]) })
		case <-deadline:
			c.t.Fatalf("%q were not confirmed: %s", ids, process.output.String())
		}
	}
}

func (c whatsAppCustomer) awaitSent(process *channelOnboardingCrashServeProcess, fragment string) servedNativeMessage {
	c.t.Helper()
	for deadline := time.After(servedProofPollDeadline); ; {
		select {
		case sent := <-c.peer.sent:
			if slices.Contains(c.jids, sent.To.ToNonAD()) && strings.Contains(sent.Body.GetConversation(), fragment) {
				return sent
			}
		case <-process.exited:
			c.t.Fatal("the server ended", process.output.String())
		case <-deadline:
			c.t.Fatalf("nothing with %q was sent: %s", fragment, process.output.String())
		}
	}
}

func (c whatsAppCustomer) requireAnswers(process *channelOnboardingCrashServeProcess, want ...string) {
	c.t.Helper()
	if answers := c.awaitAnswers(process, len(want)); !slices.Equal(answers, want) {
		c.t.Fatalf("answers %q instead of %q: %s", answers, want, process.output.String())
	}
}

func (c whatsAppCustomer) awaitAnswers(process *channelOnboardingCrashServeProcess, count int) (answers []string) {
	c.t.Helper()
	for deadline := time.After(servedProofPollDeadline); len(answers) < count; {
		select {
		case sent := <-c.peer.sent:
			if slices.Contains(c.jids, sent.To.ToNonAD()) {
				answers = append(answers, strings.TrimSpace(sent.Body.GetConversation()))
			}
		case <-process.exited:
			c.t.Fatalf("the server ended, answers so far %q: %s", answers, process.output.String())
		case <-deadline:
			c.t.Fatalf("answers %q instead of %d: %s", answers, count, process.output.String())
		}
	}
	return answers
}

// requireNoMoreAnswers is for a stopped server.
func (c whatsAppCustomer) requireNoMoreAnswers() {
	c.t.Helper()
	for len(c.peer.sent) > 0 {
		if sent := <-c.peer.sent; slices.Contains(c.jids, sent.To.ToNonAD()) {
			c.t.Fatalf("the customer was answered once more: %q", sent.Body.GetConversation())
		}
	}
}

const (
	heldWhatsAppServerEnv = "TEST_SERVED_WHATSAPP_HOLD"
	heldWhatsAppServer    = "the server is held at"
	whatsAppServerReached = "the server has reached"
)

// heldServer holds a served process at one kind of runtime signal until the
// named file exists: "<kind> <event type> <file>". The file "<file>.<n>" lets
// only the nth signal go on. The kind "first_<kind>" holds the first signal only.
type heldServer struct {
	kind, event, release string
	count                *atomic.Int32
}

func newHeldServer(t *testing.T) lifecycleprobe.Observer {
	held := heldServer{count: new(atomic.Int32)}
	if setting := os.Getenv(heldWhatsAppServerEnv); setting == "" {
		return nil
	} else if _, err := fmt.Sscan(setting, &held.kind, &held.event, &held.release); err != nil {
		t.Fatal(err)
	}
	return held
}

func (h heldServer) NotifyLifecycle(ctx context.Context, signal lifecycleprobe.Signal) {
	kind, first := strings.CutPrefix(h.kind, "first_")
	if string(signal.Kind) != kind || signal.EventType != h.event {
		return
	}
	fmt.Println(whatsAppServerReached, h.kind)
	number := h.count.Add(1)
	if first && number > 1 || h.released(number) {
		return
	}
	fmt.Println(heldWhatsAppServer, h.kind)
	for ctx.Err() == nil && !h.released(number) {
		time.Sleep(10 * time.Millisecond)
	}
}

func (h heldServer) released(number int32) bool {
	_, all := os.Stat(h.release)
	_, one := os.Stat(fmt.Sprintf("%s.%d", h.release, number))
	return all == nil || one == nil
}

func launchHeldWhatsAppServer(t *testing.T, opts cliapp.ServeOptions, peer *serveNativeProtocolPeer, hold, release string) *channelOnboardingCrashServeProcess {
	t.Helper()
	config, err := json.Marshal(servedNativeProcessConfig{ConfigPath: opts.ConfigPath, SourceRoot: opts.SourceRoot,
		SwarmDir: opts.SwarmDir, StoreMode: opts.StoreMode, Trust: peer.clientTrust})
	if err != nil {
		t.Fatal(err)
	}
	environment := []string{servedNativeProcessEnv + "=" + string(config)}
	if hold != "" {
		environment = append(environment, heldWhatsAppServerEnv+"="+hold+" "+release)
	}
	process := startServedCrashProcessBeforeReadiness(t, "TestServedWhatsAppSDKProcessHelper", environment)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(process.output.String())
		}
	})
	return process
}

func awaitWhatsAppServerOutput(t *testing.T, process *channelOnboardingCrashServeProcess, text string, times int) {
	t.Helper()
	for deadline := time.Now().Add(servedProofPollDeadline); strings.Count(process.output.String(), text) < times; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the server did not write %q %d times: %s", text, times, process.output.String())
		}
	}
}
