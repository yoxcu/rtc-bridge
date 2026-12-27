package sig

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/yoxcu/rtc-bridge/pkg/media"
)

// The FSM tests run the real Endpoint and Call over a fake connection and an in-memory
// signalling log: no network, short timers.

const (
	aliceACI = "a11ce000-0000-4000-8000-000000000001" // the caller
	bobACI   = "b0b00000-0000-4000-8000-000000000002" // us
	eveACI   = "e5e00000-0000-4000-8000-000000000003" // another caller
	ourDev   = DeviceID(2)
)

var alice = Peer{ACI: aliceACI, Identity: ident(1)}

// fakeConn records what the call asks of it; the test plays its events.
type fakeConn struct {
	cc     connConfig
	mu     sync.Mutex
	calls  []string
	peer   IdentityKey // start's
	closed chan struct{}
}

func (f *fakeConn) record(s string) {
	f.mu.Lock()
	f.calls = append(f.calls, s)
	f.mu.Unlock()
}

func (f *fakeConn) history() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func (f *fakeConn) local() ConnParams {
	return ConnParams{PublicKey: make([]byte, 32), Ufrag: "ufrg", Pwd: "pwd-pwd-pwd-pwd-pwd-pwd-", Codecs: []VideoCodec{VP8}, MaxBitrate: 2_000_000}
}
func (f *fakeConn) start(remote ConnParams, peer IdentityKey) error {
	f.mu.Lock()
	f.peer = peer
	f.mu.Unlock()
	f.record("start " + remote.Ufrag)
	return nil
}
func (f *fakeConn) startPeer() IdentityKey {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peer
}
func (f *fakeConn) addRemote(c Candidate) error { f.record("add " + c.Type); return nil }
func (f *fakeConn) accept() error               { f.record("accept"); return nil }
func (f *fakeConn) startMedia()                 { f.record("media") }
func (f *fakeConn) setCamera(on bool)           { f.record(fmt.Sprintf("camera %v", on)) }
func (f *fakeConn) sendVideo(media.VideoFrame) error {
	f.record("video")
	return nil
}
func (f *fakeConn) requestKeyframe() { f.record("keyframe") }
func (f *fakeConn) hangup(t HangupType, d DeviceID) {
	f.record(fmt.Sprintf("hangup %s %d", t, d))
}
func (f *fakeConn) close()       { f.record("close"); close(f.closed) }
func (f *fakeConn) stats() Stats { return Stats{TxPackets: 1} }

func (f *fakeConn) emit(ev connEvent) { f.cc.events(ev) }

// sent is the signalling the endpoint sent, in order.
type sent struct {
	mu    sync.Mutex
	msgs  []Message
	to    []Peer
	delay time.Duration // each Send takes this long
	hold  chan struct{} // if set, a hangup's Send waits until it is closed
	ch    chan Message
}

func (s *sent) send(ctx context.Context, to Peer, m Message) error {
	if s.hold != nil && m.Kind == KindHangup {
		select {
		case <-s.hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	s.msgs = append(s.msgs, m)
	s.to = append(s.to, to)
	s.mu.Unlock()
	select {
	case s.ch <- m:
	default:
	}
	return nil
}

func (s *sent) all() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Message(nil), s.msgs...)
}

func (s *sent) kinds() string {
	var k []string
	for _, m := range s.all() {
		k = append(k, m.Kind.String())
	}
	return strings.Join(k, ",")
}

type harness struct {
	t     *testing.T
	ep    *Endpoint
	net   *sent
	conns chan *fakeConn
	calls chan *Call
}

var testTimers = timers{
	offerMaxAge:     60 * time.Second,
	ring:            2 * time.Second,
	dataResend:      50 * time.Millisecond,
	iceDisconnected: 200 * time.Millisecond,
	iceFailed:       300 * time.Millisecond,
	pending:         400 * time.Millisecond,
	send:            time.Second,
	rtcpInterval:    100 * time.Millisecond,
}

func newHarness(t *testing.T, tm timers) *harness {
	t.Helper()
	return newHarnessLog(t, tm, zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.DebugLevel))
}

func newHarnessLog(t *testing.T, tm timers, log zerolog.Logger) *harness {
	t.Helper()
	return newHarnessCfg(t, tm, log, nil)
}

// newHarnessCfg lets edit change the endpoint's Config before it starts.
func newHarnessCfg(t *testing.T, tm timers, log zerolog.Logger, edit func(*Config)) *harness {
	t.Helper()
	h := &harness{t: t, net: &sent{ch: make(chan Message, 64)}, conns: make(chan *fakeConn, 4), calls: make(chan *Call, 4)}
	cfg := Config{
		Device: ourDev, Identity: ident(100), Send: h.net.send,
		Log:    log,
		timers: tm,
		newConn: func(cc connConfig) (connection, error) {
			f := &fakeConn{cc: cc, closed: make(chan struct{})}
			h.conns <- f
			return f, nil
		},
	}
	if edit != nil {
		edit(&cfg)
	}
	ep, err := NewEndpoint(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ep.OnIncoming(func(c *Call) { h.calls <- c })
	h.ep = ep
	t.Cleanup(ep.Close)
	return h
}

func offerMsg(id CallID) Message {
	return Message{Kind: KindOffer, CallID: id, Opaque: encodeOfferAnswer(ConnParams{PublicKey: make([]byte, 32), Ufrag: "remo", Pwd: "x"})}
}

func fromAlice(dev DeviceID) Envelope {
	return Envelope{From: alice, FromDevice: dev, Age: time.Second}
}

func iceMsg(id CallID, lines ...string) Message {
	m := Message{Kind: KindICE, CallID: id}
	for _, l := range lines {
		m.ICE = append(m.ICE, encodeICEUpdate(iceUpdate{sdp: ptr(l)}))
	}
	return m
}

const (
	hostLine  = "candidate:1 1 udp 2122260223 192.168.1.20 50000 typ host"
	relayLine = "candidate:4 1 udp 41885439 198.51.100.1 3478 typ relay raddr 203.0.113.7 rport 50000"
)

func hangupMsg(id CallID, t HangupType, dev DeviceID) Message {
	return Message{Kind: KindHangup, CallID: id, Hangup: t, HangupDevice: dev}
}

func (h *harness) incoming() *Call {
	h.t.Helper()
	select {
	case c := <-h.calls:
		return c
	case <-time.After(2 * time.Second):
		h.t.Fatal("no incoming call")
		return nil
	}
}

func (h *harness) noIncoming() {
	h.t.Helper()
	select {
	case c := <-h.calls:
		h.t.Fatalf("unexpected incoming call %s", c.ID())
	case <-time.After(100 * time.Millisecond):
	}
}

func (h *harness) conn() *fakeConn {
	h.t.Helper()
	select {
	case f := <-h.conns:
		return f
	case <-time.After(2 * time.Second):
		h.t.Fatal("no connection")
		return nil
	}
}

// answered offers call id from alice's device 1, proceeds and returns the call and its
// connection, after the answer went out.
func (h *harness) answered(id CallID) (*Call, *fakeConn) {
	h.t.Helper()
	h.ep.Receive(fromAlice(1), offerMsg(id))
	c := h.incoming()
	if err := c.Proceed(); err != nil {
		h.t.Fatal(err)
	}
	f := h.conn()
	h.waitSent(KindAnswer)
	return c, f
}

func (h *harness) waitSent(k Kind) Message {
	h.t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case m := <-h.net.ch:
			if m.Kind == k {
				return m
			}
		case <-deadline:
			h.t.Fatalf("no %s sent (sent: %s)", k, h.net.kinds())
			return Message{}
		}
	}
}

func waitDone(t *testing.T, c *Call) End {
	t.Helper()
	select {
	case <-c.Done():
		return c.End()
	case <-time.After(3 * time.Second):
		t.Fatal("call not done")
		return End{}
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s not closed", what)
	}
}

// connected plays ICE connecting.
func connected(t *testing.T, c *Call, f *fakeConn) {
	t.Helper()
	f.emit(connEvent{kind: evICE, state: iceConnected})
	waitClosed(t, c.Connected(), "Connected")
}

func accepted(t *testing.T, c *Call, f *fakeConn) {
	t.Helper()
	connected(t, c, f)
	if err := c.Accept(); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, c.Accepted(), "Accepted")
}

func TestAnswerAndAccept(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(0x5f1e)
	if c.ID() != 0x5f1e || c.Peer().ACI != aliceACI || c.PeerDevice() != 1 || c.Remote().Ufrag != "remo" {
		t.Fatalf("%v %v %v %+v", c.ID(), c.Peer(), c.PeerDevice(), c.Remote())
	}
	ans := h.net.all()[0]
	if ans.Destination != 1 || ans.CallID != 0x5f1e {
		t.Fatalf("answer %+v", ans)
	}
	if p, err := ParseAnswer(ans.Opaque); err != nil || p.Ufrag != "ufrg" {
		t.Fatalf("%+v %v", p, err)
	}
	// The KDF's caller is the offer's sender, its callee us (rr/core/connection.rs:770-772).
	if f.cc.role != roleCallee || f.startPeer() != alice.Identity || f.cc.identity != ident(100) || f.cc.device != 1 || f.cc.local != nil {
		t.Fatalf("conn config %+v", f.cc)
	}
	// Accept before ICE is queued; the connect releases it.
	if err := c.Accept(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Accepted():
		t.Fatal("accepted before ICE connected")
	case <-time.After(50 * time.Millisecond):
	}
	connected(t, c, f)
	waitClosed(t, c.Accepted(), "Accepted")
	if h := f.history(); strings.Join(h, ";") != "start remo;accept" {
		t.Fatalf("conn calls %q", h)
	}
	if err := c.Accept(); err != nil {
		t.Fatalf("a second Accept: %v", err)
	}
	if err := c.Proceed(); err != ErrProceeded {
		t.Fatalf("a second Proceed: %v", err)
	}
	in := c.Info()
	if in.Offered.IsZero() || in.Proceeded.IsZero() || in.Connected.IsZero() || in.Accepted.Before(in.Connected) ||
		in.OfferAge != time.Second {
		t.Fatalf("%+v", in)
	}
	if s := c.Stats(); s.TxPackets != 1 {
		t.Fatalf("stats %+v", s)
	}
	// After the accept, Hangup sends NORMAL by RTP data and by broadcast signalling.
	c.Hangup("bye")
	e := waitDone(t, c)
	if e.Kind != EndLocal || e.Reason != "bye" || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if got := strings.Join(f.history(), ";"); got != "start remo;accept;hangup normal 0;close" {
		t.Fatalf("conn calls %q", got)
	}
	msgs := h.net.all()
	last := msgs[len(msgs)-1]
	if last.Kind != KindHangup || last.Hangup != HangupNormal || last.Destination != 0 || last.CallID != 0x5f1e {
		t.Fatalf("last sent %+v", last)
	}
	if err := c.Accept(); err != ErrEnded {
		t.Fatalf("Accept after the end: %v", err)
	}
	if err := c.Proceed(); err != ErrEnded {
		t.Fatalf("Proceed after the end: %v", err)
	}
	c.Hangup("again")
	c.Drop("again")
	if c.End() != e {
		t.Fatal("End changed")
	}
}

func TestAcceptBeforeProceed(t *testing.T) {
	h := newHarness(t, testTimers)
	h.ep.Receive(fromAlice(1), offerMsg(1))
	c := h.incoming()
	if err := c.Accept(); err != ErrNotProceeded {
		t.Fatal(err)
	}
	c.Drop("test")
	if e := waitDone(t, c); e.Kind != EndDropped || e.SentHangup || len(h.net.all()) != 0 {
		t.Fatalf("%+v, sent %s", e, h.net.kinds())
	}
}

// SD8 before the accept: Hangup declines (NORMAL everywhere), Drop is silent.
func TestEndsBeforeAccept(t *testing.T) {
	for _, c := range []struct {
		name      string
		connect   bool
		end       func(*Call)
		kind      EndKind
		hangup    bool
		rtpHangup bool
	}{
		{"hangup connecting", false, func(c *Call) { c.Hangup("declined") }, EndLocal, true, false},
		{"hangup connected", true, func(c *Call) { c.Hangup("declined") }, EndLocal, true, true},
		{"drop connecting", false, func(c *Call) { c.Drop("error") }, EndDropped, false, false},
		{"drop connected", true, func(c *Call) { c.Drop("error") }, EndDropped, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, testTimers)
			call, f := h.answered(1)
			if c.connect {
				connected(t, call, f)
			}
			c.end(call)
			e := waitDone(t, call)
			if e.Kind != c.kind || e.SentHangup != c.hangup {
				t.Fatalf("%+v", e)
			}
			kinds := h.net.kinds()
			if want := map[bool]string{true: "answer,hangup", false: "answer"}[c.hangup]; kinds != want {
				t.Fatalf("sent %s, want %s", kinds, want)
			}
			if got := strings.Contains(strings.Join(f.history(), ";"), "hangup normal"); got != c.rtpHangup {
				t.Fatalf("RTP data hangup %v: %q", got, f.history())
			}
			waitClosed(t, f.closed, "conn")
		})
	}
}

func TestDropAfterAccept(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(1)
	accepted(t, c, f)
	c.Drop("shutdown")
	if e := waitDone(t, c); e.Kind != EndDropped || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if h.net.kinds() != "answer,hangup" || !strings.Contains(strings.Join(f.history(), ";"), "hangup normal 0") {
		t.Fatalf("%s %q", h.net.kinds(), f.history())
	}
}

// SD9, both vias.
func TestReceivedHangups(t *testing.T) {
	type row struct {
		name     string
		from     DeviceID
		typ      HangupType
		device   DeviceID
		accepted bool
		want     EndKind // 0 = ignored
	}
	rows := []row{
		{"normal from the caller", 1, HangupNormal, 0, false, EndRemote},
		{"normal after accept", 1, HangupNormal, 0, true, EndRemote},
		{"accepted on our primary", 1, HangupAccepted, 1, false, EndAcceptedElsewhere},
		{"declined on our primary", 1, HangupDeclined, 1, false, EndDeclinedElsewhere},
		{"busy on our primary", 1, HangupBusy, 3, false, EndBusyElsewhere},
		{"accepted by us, echoed", 1, HangupAccepted, ourDev, true, 0},
		{"declined by us, echoed", 1, HangupDeclined, ourDev, false, 0},
		{"from another device of the peer", 4, HangupNormal, 0, false, 0},
		{"need permission", 1, HangupNeedPermission, 0, false, EndRemote},
	}
	for _, via := range []string{"signalling", "rtp data"} {
		for _, r := range rows {
			if via == "rtp data" && r.from != 1 {
				continue // RTP data comes from the connected device only
			}
			t.Run(via+"/"+r.name, func(t *testing.T) {
				h := newHarness(t, testTimers)
				c, f := h.answered(7)
				if r.accepted || via == "rtp data" {
					connected(t, c, f)
				}
				if r.accepted {
					if err := c.Accept(); err != nil {
						t.Fatal(err)
					}
					waitClosed(t, c.Accepted(), "Accepted")
				}
				if via == "signalling" {
					h.ep.Receive(fromAlice(r.from), hangupMsg(7, r.typ, r.device))
				} else {
					hh := &dataHangup{id: ptr[uint64](7), typ: ptr(int32(r.typ))}
					if r.typ != HangupNormal {
						hh.device = ptr(uint32(r.device))
					}
					f.emit(connEvent{kind: evData, data: dataMessage{hangup: hh, seqnum: ptr[uint64](5)}})
				}
				if r.want == 0 {
					select {
					case <-c.Done():
						t.Fatalf("ended: %+v", c.End())
					case <-time.After(100 * time.Millisecond):
					}
					c.Drop("test over")
					waitDone(t, c)
					return
				}
				e := waitDone(t, c)
				if e.Kind != r.want || e.Via != via || e.SentHangup {
					t.Fatalf("%+v", e)
				}
				if r.want >= EndAcceptedElsewhere && r.want <= EndBusyElsewhere && e.Device != r.device {
					t.Fatalf("device %d", e.Device)
				}
				if h.net.kinds() != "answer" {
					t.Fatalf("sent %s", h.net.kinds())
				}
			})
		}
	}
}

func TestRTPDataRules(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(7)
	connected(t, c, f)
	// A hangup for another call id is ignored; an accepted is a protocol error.
	f.emit(connEvent{kind: evData, data: dataMessage{hangup: &dataHangup{id: ptr[uint64](8), typ: ptr[int32](0)}}})
	f.emit(connEvent{kind: evData, data: dataMessage{accepted: &dataAccepted{id: ptr[uint64](7)}}})
	// Statuses: only with a seqnum, only later ones, only our call.
	status := func(seq uint64, id uint64, audio bool) {
		f.emit(connEvent{kind: evData, data: dataMessage{
			senderStatus: &senderStatus{id: ptr(id), audio: ptr(audio), video: ptr(false)}, seqnum: ptr(seq)}})
	}
	status(3, 7, true)
	status(2, 7, false)                                                                                                    // older
	status(4, 8, false)                                                                                                    // another call
	f.emit(connEvent{kind: evData, data: dataMessage{senderStatus: &senderStatus{id: ptr[uint64](7), audio: ptr(false)}}}) // no seqnum
	// An unknown hangup type by RTP data is NORMAL (RingRTC).
	time.Sleep(50 * time.Millisecond)
	if in := c.Info(); in.PeerStatus != "audio=on video=off screen=-" {
		t.Fatalf("peer status %q", in.PeerStatus)
	}
	if s := c.Stats(); s.DataErrors != 1 {
		t.Fatalf("%+v", s)
	}
	f.emit(connEvent{kind: evData, data: dataMessage{hangup: &dataHangup{id: ptr[uint64](7), typ: ptr[int32](9), device: ptr[uint32](1)}}})
	if e := waitDone(t, c); e.Kind != EndRemote || e.Via != "rtp data" {
		t.Fatalf("%+v", e)
	}
}

func TestRingTimeoutSilent(t *testing.T) {
	tm := testTimers
	tm.ring = 150 * time.Millisecond
	h := newHarness(t, tm)
	// Never proceeded: forgotten, nothing sent.
	h.ep.Receive(fromAlice(1), offerMsg(1))
	c := h.incoming()
	if e := waitDone(t, c); e.Kind != EndTimeout || e.SentHangup || len(h.net.all()) != 0 {
		t.Fatalf("%+v %s", e, h.net.kinds())
	}
	// Proceeded and connected but not accepted: silent too.
	c, f := h.answered(2)
	connected(t, c, f)
	if e := waitDone(t, c); e.Kind != EndTimeout || e.SentHangup || h.net.kinds() != "answer" {
		t.Fatalf("%+v %s", e, h.net.kinds())
	}
	// Accepted: the ring timer is off.
	c, f = h.answered(3)
	accepted(t, c, f)
	select {
	case <-c.Done():
		t.Fatalf("an accepted call ended: %+v", c.End())
	case <-time.After(300 * time.Millisecond):
	}
}

func TestICEFailure(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(1)
	f.emit(connEvent{kind: evICE, state: iceFailed})
	if e := waitDone(t, c); e.Kind != EndICEFailed || e.SentHangup || h.net.kinds() != "answer" {
		t.Fatalf("%+v %s", e, h.net.kinds())
	}
	// After the accept the peer is told; a disconnect alone ends nothing.
	c, f = h.answered(2)
	accepted(t, c, f)
	f.emit(connEvent{kind: evICE, state: iceDisconnected})
	f.emit(connEvent{kind: evICE, state: iceConnected})
	f.emit(connEvent{kind: evICE, state: iceFailed})
	if e := waitDone(t, c); e.Kind != EndICEFailed || !e.SentHangup {
		t.Fatalf("%+v", e)
	}
}

func TestOfferFilters(t *testing.T) {
	h := newHarness(t, testTimers)
	old := fromAlice(1)
	old.Age = 61 * time.Second
	h.ep.Receive(old, offerMsg(1))
	pni := fromAlice(1)
	pni.ToPNI = true
	h.ep.Receive(pni, offerMsg(2))
	other := offerMsg(3)
	other.Destination = 1 // our primary
	h.ep.Receive(fromAlice(1), other)
	h.ep.Receive(fromAlice(1), Message{Kind: KindOffer, CallID: 4, Opaque: []byte{0xff}})
	h.noIncoming()
	// Ours by destination is fine.
	mine := offerMsg(5)
	mine.Destination = ourDev
	h.ep.Receive(fromAlice(1), mine)
	if c := h.incoming(); c.ID() != 5 {
		t.Fatal(c.ID())
	}
	// A repeated offer is not reported again.
	h.ep.Receive(fromAlice(1), mine)
	h.noIncoming()
	if len(h.net.all()) != 0 {
		t.Fatal(h.net.kinds())
	}
}

// A PNI offer is dropped at Warn, so an SG0 call routed to the PNI is visible (review
// PF2), and nothing is sent.
func TestPNIOfferWarns(t *testing.T) {
	var buf strings.Builder // read only after Close: the endpoint's goroutine has ended
	h := newHarnessLog(t, testTimers, zerolog.New(&buf).Level(zerolog.DebugLevel))
	pni := fromAlice(1)
	pni.ToPNI = true
	h.ep.Receive(pni, offerMsg(2))
	h.ep.Receive(fromAlice(1), offerMsg(3)) // processed in order: once it rings, the PNI offer was seen
	if c := h.incoming(); c.ID() != 3 {
		t.Fatal(c.ID())
	}
	h.ep.Close()
	out := buf.String()
	if !strings.Contains(out, `"level":"warn"`) || !strings.Contains(out, `"why":"to our PNI"`) {
		t.Fatalf("no warn line for the PNI offer: %s", out)
	}
	if len(h.net.all()) != 0 {
		t.Fatal(h.net.kinds())
	}
}

func TestPendingBeforeOffer(t *testing.T) {
	h := newHarness(t, testTimers)
	// ICE first, in two messages, then the offer: replayed in order once proceeded.
	h.ep.Receive(fromAlice(1), iceMsg(9, hostLine))
	h.ep.Receive(fromAlice(1), iceMsg(9, relayLine, "candidate:broken"))
	h.ep.Receive(Envelope{From: Peer{ACI: eveACI}, FromDevice: 1}, iceMsg(9, hostLine)) // another account
	h.ep.Receive(fromAlice(1), offerMsg(9))
	c := h.incoming()
	time.Sleep(20 * time.Millisecond)
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	f := h.conn()
	h.ep.Receive(fromAlice(1), iceMsg(9, hostLine))
	time.Sleep(50 * time.Millisecond)
	if got := strings.Join(f.history(), ";"); got != "start remo;add host;add relay;add host" {
		t.Fatalf("%q", got)
	}
	if s := c.Stats(); s.BadLines != 1 {
		t.Fatalf("%+v", s)
	}
	// ICE from another device of the peer is not ours.
	h.ep.Receive(fromAlice(3), iceMsg(9, hostLine))
	time.Sleep(30 * time.Millisecond)
	if len(f.history()) != 4 {
		t.Fatalf("%q", f.history())
	}

	// A hangup before its offer drops the offer.
	h.ep.Receive(fromAlice(1), hangupMsg(10, HangupNormal, 0))
	h.ep.Receive(fromAlice(1), offerMsg(10))
	h.noIncoming()

	// Pending messages expire.
	h.ep.Receive(fromAlice(1), hangupMsg(11, HangupNormal, 0))
	time.Sleep(testTimers.pending + 300*time.Millisecond)
	h.ep.Receive(fromAlice(1), offerMsg(11))
	h.incoming()
}

func TestReplacedAndOtherPeer(t *testing.T) {
	h := newHarness(t, testTimers)
	c1, f1 := h.answered(1)
	connected(t, c1, f1)
	// The same device calls again with a new id: the old call ends silently.
	h.ep.Receive(fromAlice(1), offerMsg(2))
	c2 := h.incoming()
	if e := waitDone(t, c1); e.Kind != EndReplaced || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	// Another account calls meanwhile: reported, nothing sent, the call goes on.
	eve := Envelope{From: Peer{ACI: eveACI, Identity: ident(50)}, FromDevice: 1}
	h.ep.Receive(eve, offerMsg(3))
	c3 := h.incoming()
	if c3.Peer().ACI != eveACI {
		t.Fatal(c3.Peer())
	}
	// A hangup of call 2 from eve's account is not taken.
	h.ep.Receive(Envelope{From: Peer{ACI: eveACI}, FromDevice: 1}, hangupMsg(2, HangupNormal, 0))
	select {
	case <-c2.Done():
		t.Fatal("eve hung up alice's call")
	case <-time.After(100 * time.Millisecond):
	}
	if h.net.kinds() != "answer" {
		t.Fatal(h.net.kinds())
	}
	h.ep.Close()
	for _, c := range []*Call{c2, c3} {
		if e := waitDone(t, c); e.Kind != EndDropped || e.Reason != "shutdown" || e.SentHangup {
			t.Fatalf("%+v", e)
		}
	}
	// After Close, Receive is a no-op.
	h.ep.Receive(fromAlice(1), offerMsg(4))
	h.noIncoming()
}

// SD18: the answer first; candidates gathered while a send waits go as one batch.
func TestSignallingOrder(t *testing.T) {
	h := newHarness(t, testTimers)
	h.net.delay = 100 * time.Millisecond
	h.ep.Receive(fromAlice(1), offerMsg(1))
	c := h.incoming()
	if err := c.Proceed(); err != nil {
		t.Fatal(err)
	}
	f := h.conn()
	cand := func(l string) { f.emit(connEvent{kind: evCandidate, opaque: encodeICEUpdate(iceUpdate{sdp: ptr(l)})}) }
	cand(hostLine) // the answer is in flight: these three batch
	cand(relayLine)
	cand(hostLine)
	h.waitSent(KindICE)
	cand(relayLine) // after the batch went: its own message
	h.waitSent(KindICE)
	msgs := h.net.all()
	if h.net.kinds() != "answer,ice,ice" || len(msgs[1].ICE) != 3 || len(msgs[2].ICE) != 1 {
		t.Fatalf("%s %d", h.net.kinds(), len(msgs[1].ICE))
	}
	for _, m := range msgs {
		if m.Destination != 1 {
			t.Fatalf("%s not targeted: %d", m.Kind, m.Destination)
		}
	}
	// Candidates queued when the call ends are dropped; the hangup still goes.
	cand(hostLine)
	c.Hangup("decline")
	waitDone(t, c)
	if h.net.kinds() != "answer,ice,ice,hangup" && h.net.kinds() != "answer,ice,ice,ice,hangup" {
		t.Fatal(h.net.kinds())
	}
	if to := h.net.to[0]; to.ACI != aliceACI {
		t.Fatal(to)
	}
}

func TestReadyAndPair(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(1)
	accepted(t, c, f)
	f.emit(connEvent{kind: evPair, local: "host udp4", remote: "srflx udp4"})
	f.emit(connEvent{kind: evReady})
	f.emit(connEvent{kind: evReady})
	f.emit(connEvent{kind: evDiagnosis, text: diagIdentitiesSwapped})
	waitClosed(t, c.Ready(), "Ready")
	time.Sleep(20 * time.Millisecond)
	in := c.Info()
	if in.Local != "host udp4" || in.Remote != "srflx udp4" || in.KeyDiagnosis != diagIdentitiesSwapped {
		t.Fatalf("%+v", in)
	}
}

// holdTimers keep a held hangup send from timing out during a test.
func holdTimers() timers {
	tm := testTimers
	tm.send = 5 * time.Second
	return tm
}

// holdHangups makes the hangup's send wait until release, which a failed test's cleanup
// also calls, before the endpoint's Close.
func (h *harness) holdHangups() (release func()) {
	h.net.hold = make(chan struct{})
	release = sync.OnceFunc(func() { close(h.net.hold) })
	h.t.Cleanup(release)
	return release
}

// SD45.1: Ended closes in the loop pass that decided the end; Done only once the last
// signalling message went out.
func TestEndedBeforeDone(t *testing.T) {
	for _, accept := range []bool{false, true} {
		t.Run(map[bool]string{false: "before the accept", true: "after the accept"}[accept], func(t *testing.T) {
			h := newHarness(t, holdTimers())
			release := h.holdHangups()
			c, f := h.answered(1)
			if accept {
				accepted(t, c, f)
			}
			c.Hangup("bye")
			waitClosed(t, c.Ended(), "Ended")
			if e := c.End(); e.Kind != EndLocal || e.Reason != "bye" || !e.SentHangup {
				t.Fatalf("%+v", e)
			}
			select {
			case <-c.Done():
				t.Fatal("Done before the hangup went out")
			case <-time.After(200 * time.Millisecond):
			}
			if h.net.kinds() != "answer" {
				t.Fatalf("sent %s while the hangup is held", h.net.kinds())
			}
			release()
			waitClosed(t, c.Done(), "Done")
			if h.net.kinds() != "answer,hangup" {
				t.Fatalf("sent %s", h.net.kinds())
			}
		})
	}
}

// SD45.2: Hangup returns once finish has run, in every state; on an ended call at once,
// without waiting for Done.
func TestHangupReturnsAfterFinish(t *testing.T) {
	for _, st := range []string{"offered", "connecting", "connected", "accepted"} {
		t.Run(st, func(t *testing.T) {
			h := newHarness(t, holdTimers())
			release := h.holdHangups()
			var c *Call
			if st == "offered" {
				h.ep.Receive(fromAlice(1), offerMsg(1))
				c = h.incoming()
			} else {
				var f *fakeConn
				c, f = h.answered(1)
				switch st {
				case "connected":
					connected(t, c, f)
				case "accepted":
					accepted(t, c, f)
				}
			}
			c.Hangup("declined")
			if e := c.End(); e.Kind != EndLocal || e.Reason != "declined" || !e.SentHangup {
				t.Fatalf("on return: %+v", e)
			}
			waitClosed(t, c.Ended(), "Ended")
			// The call is in its cleanup, held at the hangup's send: a second Hangup or a
			// Drop returns at once and changes nothing.
			returned := make(chan struct{})
			go func() {
				c.Hangup("again")
				c.Drop("again")
				close(returned)
			}()
			waitClosed(t, returned, "Hangup and Drop on an ended call")
			select {
			case <-c.Done():
				t.Fatal("Done before the held hangup went out")
			default:
			}
			if e := c.End(); e.Reason != "declined" {
				t.Fatalf("End changed: %+v", e)
			}
			release()
			waitDone(t, c)
			c.Hangup("after done")
			if e := c.End(); e.Reason != "declined" {
				t.Fatalf("End changed: %+v", e)
			}
		})
	}
}

// SD45.2 for Drop: on an ended call it returns at once and sends nothing; on a live one
// it returns with the end decided.
func TestDropAfterEnd(t *testing.T) {
	h := newHarness(t, testTimers)
	c, f := h.answered(1)
	connected(t, c, f)
	h.ep.Receive(fromAlice(1), hangupMsg(1, HangupNormal, 0))
	waitClosed(t, c.Ended(), "Ended")
	c.Drop("late")
	if e := c.End(); e.Kind != EndRemote || e.Reason != "" || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	waitDone(t, c)
	c.Drop("later")
	if e := c.End(); e.Kind != EndRemote || e.SentHangup {
		t.Fatalf("%+v", e)
	}
	if h.net.kinds() != "answer" || strings.Contains(strings.Join(f.history(), ";"), "hangup") {
		t.Fatalf("sent %s, conn %q", h.net.kinds(), f.history())
	}

	c, f = h.answered(2)
	accepted(t, c, f)
	c.Drop("error")
	if e := c.End(); e.Kind != EndDropped || e.Reason != "error" || !e.SentHangup {
		t.Fatalf("on return: %+v", e)
	}
	waitDone(t, c)
	c.Drop("again")
	if e := c.End(); e.Reason != "error" {
		t.Fatalf("End changed: %+v", e)
	}
}

// SD45.4: a call keeps the servers of its offer; SetICEServers changes them for later
// offers only. Under -race, SetICEServers runs while a call is between its offer and
// its Proceed, which reads the servers on the call's goroutine.
func TestSetICEServers(t *testing.T) {
	old := []ICEServer{{URLs: []string{"turn:old.example:3478"}, Username: "u1", Credential: "c1"}}
	fresh := []ICEServer{{URLs: []string{"turn:new.example:3478"}, Username: "u2", Credential: "c2"}}
	h := newHarnessCfg(t, testTimers, zerolog.New(zerolog.NewTestWriter(t)).Level(zerolog.DebugLevel),
		func(cfg *Config) { cfg.ICEServers = slices.Clone(old) })
	h.ep.Receive(fromAlice(1), offerMsg(1))
	c1 := h.incoming()
	arg := []ICEServer{{URLs: []string{"turn:new.example:3478"}, Username: "u2", Credential: "c2"}} // shares nothing with fresh
	set := make(chan struct{})
	go func() {
		h.ep.SetICEServers(arg)
		close(set)
	}()
	if err := c1.Proceed(); err != nil {
		t.Fatal(err)
	}
	f1 := h.conn()
	waitClosed(t, set, "SetICEServers")
	arg[0].Username = "changed" // the endpoint keeps its own copy, down to the URLs
	arg[0].URLs[0] = "turn:changed.example:3478"
	h.ep.Receive(fromAlice(2), offerMsg(2))
	c2 := h.incoming()
	if err := c2.Proceed(); err != nil {
		t.Fatal(err)
	}
	f2 := h.conn()
	if !reflect.DeepEqual(f1.cc.servers, old) {
		t.Fatalf("offered before: %+v, want %+v", f1.cc.servers, old)
	}
	if !reflect.DeepEqual(f2.cc.servers, fresh) {
		t.Fatalf("offered after: %+v, want %+v", f2.cc.servers, fresh)
	}
}
