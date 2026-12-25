//go:build linux || darwin

package serveapp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/division-sh/swarm/tests/support/testutil/whatsappfixture"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWa6"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Only the external TLS/Noise peer is replaced. RunServe constructs the real
// SDK, selected persistence, capture, identity and target owners.
type serveNativeProtocolPeer struct {
	t                   *testing.T
	ctx                 context.Context
	account             types.JID
	lid                 types.JID
	accountWires        map[uint64]*whatsappfixture.Transport
	accountLIDs         map[uint64]types.JID
	mu                  sync.Mutex
	wire                *whatsappfixture.Transport
	postLoginWire       *whatsappfixture.Transport
	registration        *waWa6.ClientPayload_DevicePairingRegistrationData
	prekeys             []waBinary.Node
	prekeyUploads       int
	postLogins          int
	connections         int
	disconnected        int
	paired              chan struct{}
	receipts            chan waBinary.Node
	sender              *whatsappfixture.SignalSender
	receivers           map[types.JID]servedNativeReceiver
	ownedSenders        []*whatsappfixture.SignalSender
	from                types.JID
	fromLID             types.JID
	sent                chan servedNativeMessage
	acceptedSends       int
	logouts             chan waBinary.Node
	withholdLogout      bool
	malformedAck        string
	withholdAck         string
	clientTrust         servedNativeClientTrust
	disconnect          func()
	onACKTimeout        func(string)
	replacementQR       *servedReplacementQRBatchCut
	loginHandoff        bool
	loginHandoffRelease <-chan struct{}
	nextLogin           *servedNativeLoginGate
	nextLoginEnd        *servedNativeLoginGate
	failNextDial        bool
	permanentLogin      string
	rejectNextLogin     bool
	pairSuccessGate     *servedPairSuccessGate
	closeReason         string
}

type servedPairSuccessGate struct {
	ctx         context.Context
	held        chan struct{}
	release     chan struct{}
	heldOnce    sync.Once
	releaseOnce sync.Once
}

func (g *servedPairSuccessGate) complete() {
	g.releaseOnce.Do(func() { close(g.release) })
}

type servedPairSuccessLogger struct {
	waLog.Logger
	gate *servedPairSuccessGate
}

func (l servedPairSuccessLogger) Infof(message string, args ...any) {
	if message == "Successfully paired %s" {
		// The pinned SDK logs after the signed acknowledgement, immediately
		// before dispatching PairSuccess. Hold only this permitted schedule.
		l.gate.heldOnce.Do(func() { close(l.gate.held) })
		select {
		case <-l.gate.release:
		case <-l.gate.ctx.Done():
		}
	}
	l.Logger.Infof(message, args...)
}

func (p *serveNativeProtocolPeer) holdPairSuccess(t *testing.T) *servedPairSuccessGate {
	t.Helper()
	gate := &servedPairSuccessGate{ctx: p.ctx, held: make(chan struct{}), release: make(chan struct{})}
	previous := waLog.Noop
	waLog.Noop = servedPairSuccessLogger{Logger: previous, gate: gate}
	p.mu.Lock()
	p.pairSuccessGate = gate
	p.mu.Unlock()
	t.Cleanup(func() {
		gate.complete()
		p.mu.Lock()
		p.pairSuccessGate = nil
		p.mu.Unlock()
		waLog.Noop = previous
	})
	return gate
}

type servedNativeLoginGate struct {
	held    chan struct{}
	release chan bool
}

type servedNativeMessage struct {
	ID   string
	To   types.JID
	Body *waE2E.Message
}

type servedNativeReceiver struct {
	sender *whatsappfixture.SignalSender
	lid    types.JID
}

func newServeNativeProtocolPeer(t *testing.T, telegramHandler ...http.Handler) *serveNativeProtocolPeer {
	t.Helper()
	noise := whatsappfixture.NewNoiseServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	peer := &serveNativeProtocolPeer{t: t, ctx: ctx,
		account: types.NewJID("15551234567", types.DefaultUserServer),
		lid:     types.NewJID("100000000001", types.HiddenUserServer), paired: make(chan struct{}, 4),
		receipts: make(chan waBinary.Node, 16), sent: make(chan servedNativeMessage, 16), logouts: make(chan waBinary.Node, 4), receivers: map[types.JID]servedNativeReceiver{}}
	peer.account.Device, peer.lid.Device = 1, 1
	peer.accountWires, peer.accountLIDs = map[uint64]*whatsappfixture.Transport{}, map[uint64]types.JID{}
	var mu sync.Mutex
	var sockets []*websocket.Conn
	var workers sync.WaitGroup
	closing := false
	peer.disconnect = func() {
		mu.Lock()
		owned := append([]*websocket.Conn(nil), sockets...)
		mu.Unlock()
		peer.mu.Lock()
		reason := peer.closeReason
		peer.mu.Unlock()
		for _, conn := range owned {
			if reason == "" {
				_ = conn.CloseNow()
			} else {
				_ = conn.Close(websocket.StatusNormalClosure, reason)
			}
		}
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if closing {
			mu.Unlock()
			http.Error(w, "closed", http.StatusServiceUnavailable)
			return
		}
		workers.Add(1)
		mu.Unlock()
		defer workers.Done()
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: []string{"web.whatsapp.com"}})
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.CloseNow()
		conn.SetReadLimit(socket.FrameMaxSize)
		mu.Lock()
		sockets = append(sockets, conn)
		mu.Unlock()
		wire, err := noise.Handshake(ctx, conn)
		if err != nil {
			if ctx.Err() == nil {
				t.Error(err)
			}
			return
		}
		peer.serve(wire)
	}))
	peer.clientTrust = servedNativeClientTrust{Address: server.Listener.Addr().String(),
		Certificate: append([]byte(nil), server.Certificate().Raw...), NoiseRoot: whatsmeow.WACertPubKey}
	base := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.TLSClientConfig.ServerName = "example.com"
	var telegram *httptest.Server
	if len(telegramHandler) > 0 {
		telegram = httptest.NewTLSServer(telegramHandler[0])
		t.Cleanup(telegram.Close)
		transport.TLSClientConfig.RootCAs.AddCert(telegram.Certificate())
	}
	dial := &net.Dialer{}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if telegram != nil && (address == "api.telegram.org:443" || address == "hooks.channel-onboarding.test:443") {
			return dial.DialContext(ctx, network, telegram.Listener.Addr().String())
		}
		if address == "web.whatsapp.com:443" {
			peer.mu.Lock()
			fail := peer.failNextDial
			peer.failNextDial = false
			peer.mu.Unlock()
			if fail {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					return nil, err
				}
				closedAddress := listener.Addr().String()
				if err := listener.Close(); err != nil {
					return nil, err
				}
				return dial.DialContext(ctx, network, closedAddress)
			}
			return dial.DialContext(ctx, network, server.Listener.Addr().String())
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			return nil, fmt.Errorf("native served peer refuses external destination %q", address)
		}
		return dial.DialContext(ctx, network, address)
	}
	http.DefaultTransport = transport
	// Register this before RunServe: its LIFO cleanup joins SDK work first.
	t.Cleanup(func() {
		mu.Lock()
		closing = true
		owned := append([]*websocket.Conn(nil), sockets...)
		mu.Unlock()
		cancel()
		for _, conn := range owned {
			_ = conn.CloseNow()
		}
		server.Close()
		workers.Wait()
		for _, sender := range peer.ownedSenders {
			if err := sender.Close(); err != nil {
				t.Error(err)
			}
		}
		transport.CloseIdleConnections()
		http.DefaultTransport = base
	})
	return peer
}

func (p *serveNativeProtocolPeer) serve(wire *whatsappfixture.Transport) {
	var connection int
	var replacement *servedReplacementQRBatchCut
	var login *servedNativeLoginGate
	var rejectLogin bool
	var permanent string
	defer func() {
		p.mu.Lock()
		p.disconnected++
		if p.postLoginWire == wire {
			p.postLoginWire = nil
		}
		p.mu.Unlock()
		if replacement != nil && connection == 1 {
			close(replacement.originalJoined)
		}
	}()
	payload := wire.ClientPayload()
	p.mu.Lock()
	p.wire = wire
	p.connections++
	connection, replacement = p.connections, p.replacementQR
	if payload.DevicePairingData != nil {
		p.registration = payload.DevicePairingData
	} else {
		p.accountWires[payload.GetUsername()] = wire
		login, p.nextLogin = p.nextLogin, nil
		rejectLogin, p.rejectNextLogin = p.rejectNextLogin, false
		permanent, p.permanentLogin = p.permanentLogin, ""
	}
	p.mu.Unlock()
	if payload.DevicePairingData != nil {
		if replacement != nil && connection == 2 {
			close(replacement.held)
			select {
			case <-replacement.release:
			case <-p.ctx.Done():
				return
			}
		}
		if err := wire.Send(p.ctx, whatsappfixture.PairingRequest("SERVED_PAIR")); err != nil {
			p.t.Error(err)
			return
		}
	} else {
		if login != nil {
			close(login.held)
			select {
			case proceed := <-login.release:
				if !proceed {
					return
				}
			case <-p.ctx.Done():
				return
			}
		}
		if rejectLogin || permanent != "" {
			node := waBinary.Node{Tag: "failure", Attrs: waBinary.Attrs{"reason": "401"}}
			if permanent == "logout" || permanent == "replacement" {
				conflict := "device_removed"
				if permanent == "replacement" {
					conflict = "replaced"
				}
				node = waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "401"}, Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": conflict}}}}
			} else if permanent == "ban" {
				node = waBinary.Node{Tag: "failure", Attrs: waBinary.Attrs{"reason": "402", "code": "101", "expire": "60"}}
			}
			if err := wire.Send(p.ctx, node); err != nil {
				p.t.Error(err)
				return
			}
			// Let the SDK observe rejection and close, rather than racing it with
			// a peer-side network disconnect that can discard queued frames.
			for {
				if _, err := wire.Read(p.ctx); err != nil {
					return
				}
			}
		}
		if err := p.success(wire); err != nil {
			p.t.Error(err)
			return
		}
	}
	for {
		node, err := wire.Read(p.ctx)
		if err != nil {
			if errors.Is(err, whatsappfixture.ErrMalformedNode) {
				p.t.Error(err)
			}
			return
		}
		if node.Tag != "iq" {
			if node.Tag == "message" {
				if err := p.acceptMessage(wire, node); err != nil {
					p.t.Error(err)
					return
				}
			}
			if node.Tag == "receipt" {
				select {
				case p.receipts <- *node:
				default:
					p.t.Error("served peer receipt evidence overflow")
					return
				}
			}
			continue
		}
		if node.Attrs["id"] == "PAIR_NATIVE" && node.Attrs["type"] == "result" {
			signature := node.GetChildByTag("pair-device-sign")
			if len(signature.GetChildren()) != 1 {
				p.t.Error("SDK did not complete signed pairing")
				return
			}
			select {
			case p.paired <- struct{}{}:
			default:
				p.t.Error("served peer pairing evidence overflow")
				return
			}
			p.mu.Lock()
			loginHandoff := p.loginHandoff
			loginRelease := p.loginHandoffRelease
			pairSuccessGate := p.pairSuccessGate
			p.mu.Unlock()
			if loginHandoff {
				if loginRelease != nil {
					select {
					case <-loginRelease:
					case <-p.ctx.Done():
						return
					}
				}
				if pairSuccessGate != nil {
					select {
					case <-pairSuccessGate.held:
					case <-p.ctx.Done():
						return
					}
					p.t.Log("provider sends 515 after signed acknowledgement with PairSuccess dispatch held")
				}
				if err := wire.Send(p.ctx, waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}}); err != nil {
					p.t.Error(err)
					return
				}
				// The explicit resume must observe the handoff before it joins this
				// socket; do not race the frame with an unrelated peer disconnect.
				for {
					if _, err := wire.Read(p.ctx); err != nil {
						return
					}
				}
			}
			if err := p.success(wire); err != nil {
				p.t.Error(err)
				return
			}
			continue
		}
		if node.Attrs["type"] == "result" {
			continue
		}
		if node.Attrs["xmlns"] == "md" && node.Attrs["type"] == "set" {
			unlink := node.GetChildByTag("remove-companion-device")
			if unlink.Attrs["jid"] != p.account || unlink.Attrs["reason"] != "user_initiated" {
				p.t.Error("logout did not select the exact linked SDK account", node)
				return
			}
			select {
			case p.logouts <- *node:
			default:
				p.t.Error("served peer logout evidence overflow")
				return
			}
			p.mu.Lock()
			withheld := p.withholdLogout
			p.mu.Unlock()
			if withheld {
				continue
			}
		}
		if node.Attrs["xmlns"] == "encrypt" && node.Attrs["type"] == "set" {
			list := node.GetChildByTag("list")
			keys := list.GetChildren()
			if len(keys) != 0 {
				p.mu.Lock()
				p.prekeys = keys
				p.prekeyUploads++
				p.mu.Unlock()
			}
		}
		response := waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"id": node.Attrs["id"], "type": "result"}}
		if node.Attrs["xmlns"] == "usync" {
			content, err := p.deviceList(node)
			if err != nil {
				p.t.Error(err)
				return
			}
			response.Content = content
		}
		if node.Attrs["xmlns"] == "encrypt" && node.Attrs["type"] == "get" {
			if key, requested := node.GetOptionalChildByTag("key"); requested {
				var users []waBinary.Node
				for _, user := range key.GetChildren() {
					jid, ok := user.Attrs["jid"].(types.JID)
					receiver, owned := p.receiver(jid)
					if !owned || !ok {
						p.t.Error("SDK requested an unowned public prekey")
						return
					}
					bundle, err := receiver.sender.PublicPreKey(p.ctx, jid)
					if err != nil {
						p.t.Error(err)
						return
					}
					users = append(users, bundle)
				}
				response.Content = []waBinary.Node{{Tag: "list", Content: users}}
			} else {
				p.mu.Lock()
				count := len(p.prekeys)
				p.mu.Unlock()
				response.Content = []waBinary.Node{{Tag: "count", Attrs: waBinary.Attrs{"value": strconv.Itoa(count)}}}
			}
		}
		if node.Attrs["xmlns"] == "passive" {
			p.mu.Lock()
			end := p.nextLoginEnd
			p.nextLoginEnd = nil
			p.mu.Unlock()
			if end != nil {
				close(end.held)
				select {
				case <-end.release:
				case <-p.ctx.Done():
					return
				}
			}
		}
		if err := wire.Send(p.ctx, response); err != nil {
			if p.ctx.Err() == nil {
				p.t.Error(err)
			}
			return
		}
		if node.Attrs["xmlns"] == "passive" && node.Attrs["type"] == "set" {
			if _, active := node.GetOptionalChildByTag("active"); active {
				p.mu.Lock()
				p.postLogins++
				p.postLoginWire = wire
				p.mu.Unlock()
			}
		}
	}
}

func (p *serveNativeProtocolPeer) awaitPostLogin() (int, int) {
	p.t.Helper()
	deadline := time.Now().Add(serveRuntimeReadyTimeout)
	for time.Now().Before(deadline) {
		completed, uploads, currentCompleted := p.postLoginObservation()
		if currentCompleted && uploads > 0 {
			return completed, uploads
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.t.Fatal("SDK did not complete its genuine prekey upload/post-login before the planned restart")
	return 0, 0
}

func (p *serveNativeProtocolPeer) postLoginObservation() (int, int, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.postLogins, p.prekeyUploads, p.wire != nil && p.postLoginWire == p.wire
}

func TestServedNativePeerPostLoginUsesCurrentOccurrence(t *testing.T) {
	current, retired := &whatsappfixture.Transport{}, &whatsappfixture.Transport{}
	for _, test := range []struct {
		name     string
		observed *whatsappfixture.Transport
		ready    bool
	}{
		{"retired_unpaired_predecessor", current, true},
		{"previous_login_is_not_current", retired, false},
		{"disconnected_login_is_not_current", nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			peer := &serveNativeProtocolPeer{wire: current, postLoginWire: test.observed, connections: 2, postLogins: 1, prekeyUploads: 1}
			completed, uploads, ready := peer.postLoginObservation()
			if completed != 1 || uploads != 1 || ready != test.ready {
				t.Fatal("post-login observation confused history with current occurrence", completed, uploads, ready)
			}
		})
	}
}

func (p *serveNativeProtocolPeer) success(wire *whatsappfixture.Transport) error {
	p.mu.Lock()
	lid := p.lid
	if selected, found := p.accountLIDs[wire.ClientPayload().GetUsername()]; found {
		lid = selected
	}
	p.mu.Unlock()
	return wire.Send(p.ctx, waBinary.Node{Tag: "success", Attrs: waBinary.Attrs{"lid": lid, "t": time.Now().Unix()}})
}

func (p *serveNativeProtocolPeer) pair(qr string) {
	p.t.Helper()
	p.mu.Lock()
	wire := p.wire
	account := p.account.UserInt()
	p.accountLIDs[account] = p.lid
	p.mu.Unlock()
	if account == 0 {
		p.t.Fatal("synthetic linked account is not a normal numeric user")
	}
	if wire == nil {
		p.t.Fatal("RunServe did not connect the actual SDK")
	}
	if err := wire.Send(p.ctx, whatsappfixture.SignedPairingResponse(p.t, qr, p.account, p.lid)); err != nil {
		p.t.Fatal(err)
	}
	select {
	case <-p.paired:
	case <-time.After(5 * time.Second):
		p.t.Fatal("real SDK did not verify and persist signed pairing")
	}
}

func (p *serveNativeProtocolPeer) claim(challenge string) types.JID {
	p.t.Helper()
	return p.claimMessage(challenge, "SERVED_CLAIM")
}

func (p *serveNativeProtocolPeer) claimMessage(challenge, messageID string) types.JID {
	p.t.Helper()
	return p.claimMessageFrom(challenge, messageID,
		types.NewJID("15551234568", types.DefaultUserServer), types.NewJID("100000000002", types.HiddenUserServer))
}

func (p *serveNativeProtocolPeer) claimMessageFrom(challenge, messageID string, from, fromLID types.JID) types.JID {
	p.t.Helper()
	p.mu.Lock()
	registration := p.registration
	p.mu.Unlock()
	from.Device = 1
	fromLID.Device = 1
	sender := whatsappfixture.NewPairingSender(p.t, registration, p.account, from, fromLID)
	p.mu.Lock()
	p.sender, p.from, p.fromLID = sender, from, fromLID
	p.receivers[from.ToNonAD()] = servedNativeReceiver{sender: sender, lid: fromLID.ToNonAD()}
	p.receivers[fromLID.ToNonAD()] = servedNativeReceiver{sender: sender, lid: fromLID.ToNonAD()}
	p.ownedSenders = append(p.ownedSenders, sender)
	p.mu.Unlock()
	p.text(challenge, messageID)
	return from.ToNonAD()
}

func (p *serveNativeProtocolPeer) receiver(jid types.JID) (servedNativeReceiver, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	receiver, found := p.receivers[jid.ToNonAD()]
	return receiver, found
}

func (p *serveNativeProtocolPeer) customer(text, id string) (types.JID, types.JID) {
	p.t.Helper()
	message, from, lid := p.customerMessage(text, id)
	p.sendEncrypted(message, id)
	return from, lid
}

func (p *serveNativeProtocolPeer) customerMessage(text, id string) (waBinary.Node, types.JID, types.JID) {
	p.t.Helper()
	sender, from, lid := p.customerSender()
	return sender.EncryptText(p.t, text, id), from, lid
}

func (p *serveNativeProtocolPeer) customerReply(text, id string, original servedNativeMessage) types.JID {
	p.t.Helper()
	sender, from, _ := p.customerSender()
	p.sendEncrypted(sender.EncryptReply(p.t, text, id, original.ID, original.Body.GetConversation()), id)
	return from
}

func (p *serveNativeProtocolPeer) customerSender() (*whatsappfixture.SignalSender, types.JID, types.JID) {
	p.t.Helper()
	return p.senderFrom(types.NewJID("15551234571", types.DefaultUserServer), types.NewJID("100000000003", types.HiddenUserServer))
}

func (p *serveNativeProtocolPeer) replyFrom(text, id string, original servedNativeMessage, from, lid types.JID) {
	p.t.Helper()
	sender, _, _ := p.senderFrom(from, lid)
	p.sendEncrypted(sender.EncryptReply(p.t, text, id, original.ID, original.Body.GetConversation()), id)
}

func (p *serveNativeProtocolPeer) senderFrom(from, lid types.JID) (*whatsappfixture.SignalSender, types.JID, types.JID) {
	p.t.Helper()
	p.mu.Lock()
	registration := p.registration
	p.mu.Unlock()
	from.Device, lid.Device = 1, 1
	sender := whatsappfixture.NewPairingSender(p.t, registration, p.account, from, lid)
	p.mu.Lock()
	p.receivers[from.ToNonAD()] = servedNativeReceiver{sender: sender, lid: lid.ToNonAD()}
	p.receivers[lid.ToNonAD()] = servedNativeReceiver{sender: sender, lid: lid.ToNonAD()}
	p.ownedSenders = append(p.ownedSenders, sender)
	p.mu.Unlock()
	return sender, from.ToNonAD(), lid.ToNonAD()
}

func (p *serveNativeProtocolPeer) text(text, id string) {
	p.t.Helper()
	p.mu.Lock()
	wire, sender := p.wire, p.sender
	p.mu.Unlock()
	if wire == nil || sender == nil {
		p.t.Fatal("encrypted input requires the original connected sender")
	}
	message := sender.EncryptText(p.t, text, id)
	p.sendEncrypted(message, id)
}

func (p *serveNativeProtocolPeer) reply(text, id string, original servedNativeMessage) {
	p.t.Helper()
	p.mu.Lock()
	sender := p.sender
	p.mu.Unlock()
	if sender == nil {
		p.t.Fatal("encrypted reply requires the original sender")
	}
	p.sendEncrypted(sender.EncryptReply(p.t, text, id, original.ID, original.Body.GetConversation()), id)
}

func (p *serveNativeProtocolPeer) sendEncrypted(message waBinary.Node, id string) {
	p.t.Helper()
	p.sendEncryptedFrame(message)
	p.awaitEncryptedReceipt(id)
}

func (p *serveNativeProtocolPeer) sendEncryptedFrame(message waBinary.Node) {
	p.t.Helper()
	p.mu.Lock()
	wire := p.wire
	connections, logins, uploads := p.connections, p.postLogins, p.prekeyUploads
	p.mu.Unlock()
	p.t.Logf("encrypted input id=%v connections=%d post_logins=%d uploads=%d", message.Attrs["id"], connections, logins, uploads)
	if wire == nil {
		p.t.Fatal("encrypted input requires the original connected wire")
	}
	if err := wire.Send(p.ctx, message); err != nil {
		p.t.Fatal(err)
	}
}

func (p *serveNativeProtocolPeer) awaitEncryptedReceipt(id string) {
	p.t.Helper()
	select {
	case receipt := <-p.receipts:
		if receipt.Attrs["id"] != id || receipt.Attrs["type"] == "retry" {
			p.t.Fatal("SDK acknowledged a different durable input", receipt)
		}
	case <-time.After(5 * time.Second):
		if p.onACKTimeout != nil {
			p.onACKTimeout(id)
		}
		p.t.Fatal("SDK did not acknowledge the durable encrypted input", id)
	}
}

func (p *serveNativeProtocolPeer) deviceList(request *waBinary.Node) ([]waBinary.Node, error) {
	list, found := request.GetOptionalChildByTag("usync", "list")
	if !found {
		return nil, fmt.Errorf("SDK device query has no requested users")
	}
	var users []waBinary.Node
	for _, user := range list.GetChildren() {
		jid, ok := user.Attrs["jid"].(types.JID)
		receiver, owned := p.receiver(jid)
		if user.Tag != "user" || !ok || !owned && jid != p.account.ToNonAD() && jid != p.lid.ToNonAD() {
			return nil, fmt.Errorf("SDK requested an unowned external device list: %v", user.Attrs)
		}
		lid := p.lid.ToNonAD()
		if owned {
			lid = receiver.lid
		}
		users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: []waBinary.Node{
			{Tag: "lid", Attrs: waBinary.Attrs{"val": lid}},
			{Tag: "devices", Content: []waBinary.Node{{Tag: "device-list", Content: []waBinary.Node{
				{Tag: "device", Attrs: waBinary.Attrs{"id": "1"}},
			}}}},
		}})
	}
	return []waBinary.Node{{Tag: "usync", Content: []waBinary.Node{{Tag: "list", Content: users}}}}, nil
}

func (p *serveNativeProtocolPeer) acceptMessage(wire *whatsappfixture.Transport, node *waBinary.Node) error {
	to, valid := node.Attrs["to"].(types.JID)
	receiver, owned := p.receiver(to)
	if !valid || !owned {
		return fmt.Errorf("SDK sent to an unowned recipient")
	}
	message, err := receiver.sender.DecryptOutbound(p.ctx, node)
	if err != nil {
		return err
	}
	id, ok := node.Attrs["id"].(string)
	if !ok || id == "" {
		return fmt.Errorf("SDK sent without an exact message identity")
	}
	select {
	case p.sent <- servedNativeMessage{ID: id, To: to, Body: message}:
	default:
		return fmt.Errorf("outbound plaintext evidence overflow")
	}
	p.mu.Lock()
	p.acceptedSends++
	malformed := message.GetConversation() == p.malformedAck && p.malformedAck != ""
	withheld := p.withholdAck != "" && strings.HasPrefix(message.GetConversation(), p.withholdAck)
	p.mu.Unlock()
	if withheld {
		return nil
	}
	timestamp := time.Now().Unix()
	if malformed {
		timestamp = 0
	}
	return wire.Send(p.ctx, waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": id, "class": "message", "t": timestamp}})
}
